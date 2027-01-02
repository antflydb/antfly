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

//! Ordered desired artifact catalog and independently checked local materialization.
//! The expected bytes are replicated; replica-local readiness never influences
//! the deterministic result of applying the command. All records live in the
//! primary store, so native snapshots carry the complete authority together.
const std = @import("std");
const stable_sort = @import("../../common/stable_sort.zig");
const record_reader = @import("antfly-json").records;
pub const index_key = "\x00\x00__metadata__:indexes";
pub const enrichment_key = "\x00\x00__metadata__:enrichments";
pub const resolver_key = "\x00\x00__metadata__:resolvers";
pub const ordered_key = "\x00\x00__metadata__:ordered_artifact_catalog";
pub const local_key = "\x00\x00__metadata__:artifact_inventory";

pub fn isCatalogKey(key: []const u8) bool {
    return std.mem.eql(u8, key, index_key) or std.mem.eql(u8, key, enrichment_key) or std.mem.eql(u8, key, resolver_key);
}

/// The common DocStore writer refreshes this identity atomically with every
/// catalog put/delete. Readiness and restore audits still use `local`, which
/// independently checks all bytes. Publication reads only this bounded record.
pub fn publicationIdentity(txn: anytype) !?LocalBinding {
    const raw = try get(txn, local_key);
    if (raw.len == 0) return null;
    if (raw.len != 40) return error.ArtifactCatalogCorrupt;
    const epoch = std.mem.readInt(u64, raw[0..8], .little);
    if (epoch == 0) return error.ArtifactCatalogCorrupt;
    return .{ .epoch = epoch, .digest = raw[8..40].* };
}

pub fn requirePublicationDigest(txn: anytype, expected: [32]u8) !void {
    if (try publicationIdentity(txn)) |identity| {
        if (!std.mem.eql(u8, &identity.digest, &expected)) return error.EnrichmentSourceChanged;
    } else {
        // Older stores install the witness only after checking current bytes
        // under the writer. No format migration or repeated catalog scan.
        if (!std.mem.eql(u8, &(try catalogs(txn)).digest(), &expected)) return error.EnrichmentSourceChanged;
        try refresh(txn);
    }
}

pub const dense_artifact_flags_protocol: u16 = 19;
/// One revision-bound scalar replacement may also retire its prior windows.
pub const scalar_window_retirement_protocol: u16 = 20;
pub const artifact_seed_protocol: u16 = 21;
pub const document_reader_provenance_protocol: u16 = 22;
/// Reserve the same number across release lines. Floors 21 and 22 were
/// assigned to seeds and reader proofs on main.
pub const ocr_recovery_protocol: u16 = 23;
/// Every applying member must understand visual recipes and attributed PDF units.
pub const visual_description_protocol: u16 = 24;
/// Earlier readers reject the additional page and region selection fields.
pub const caption_selection_protocol: u16 = 25;
pub const content_aware_ocr_protocol: u16 = 26;
pub const retained_literal_protocol: u16 = 27;
pub const multi_literal_protocol: u16 = 28;
pub const model_rotation_protocol: u16 = 29;
/// A page repair uses the same ordered acceptance on all applying replicas.
/// This floor is demand-driven and independent of the producer definition.
pub const ordered_repair_protocol: u16 = 30;
pub const max_effect_protocol: u16 = ordered_repair_protocol;
const catalog_feature_ceiling = model_rotation_protocol;

pub const Binding = struct {
    epoch: u64,
    digest: [32]u8,
    semantic_digest: [32]u8,
    /// Part of the immutable transfer identity, not a replica-local feature
    /// flag. Protocol 14 captures direct vectors; 15 captures producer effects.
    effect_protocol: u16 = 14,

    pub fn valid(self: Binding) bool {
        return self.epoch != 0 and (self.effect_protocol >= 14 and self.effect_protocol <= max_effect_protocol);
    }

    /// Protocol 16 extends protocol 15's receipt-backed stream witnesses.
    /// Keep this a capability check so compatible extensions retain them.
    pub fn supportsProducerWitnesses(self: Binding) bool {
        return self.valid() and self.effect_protocol >= 15;
    }
    /// The ordered writer installs publication authority in the same commit.
    pub fn activatesWithCatalog(self: Binding) bool {
        return self.valid() and self.effect_protocol >= 16;
    }

    // Installing a decoder for an unchanged, already receipt-backed
    // catalog must not retire its machine outputs or caller-owned seeds.
    // The complete previous binding is still compared at ordered apply.
    fn canUpgradeReader(self: Binding, next: Binding) bool {
        return self.supportsProducerWitnesses() and self.effect_protocol < next.effect_protocol and
            (next.effect_protocol == model_rotation_protocol or next.effect_protocol == ordered_repair_protocol) and
            self.epoch == next.epoch and
            std.meta.eql(self.digest, next.digest) and std.meta.eql(self.semantic_digest, next.semantic_digest);
    }

    pub fn compatible(a: Binding, b: Binding) bool {
        return a.valid() and b.valid() and a.effect_protocol == b.effect_protocol and std.mem.eql(u8, &a.semantic_digest, &b.semantic_digest);
    }
};
pub const Catalogs = struct {
    indexes: []const u8 = "",
    enrichments: []const u8 = "",
    resolvers: []const u8 = "",

    // Inspect the decoded mode, including escaped JSON. Only catalog changes
    // need discovery. SemanticDigestCache retains the result for readiness.
    pub fn requiresRetainedReplay(a: std.mem.Allocator, raw: []const u8) !bool {
        if (std.mem.indexOf(u8, raw, "preserve_from") == null and std.mem.indexOf(u8, raw, "compare_with") == null and std.mem.indexOf(u8, raw, "recovery_render") == null and std.mem.indexOfScalar(u8, raw, '\\') == null) return false;
        return (try visualProtocol(a, raw)) >= retained_literal_protocol;
    }

    fn visualProtocol(alloc: std.mem.Allocator, raw: []const u8) !u16 {
        if (raw.len == 0) return 0;
        const parsed = std.json.parseFromSlice(std.json.Value, alloc, raw, .{}) catch |err| {
            if (err == error.OutOfMemory) return err;
            return 0;
        };
        defer parsed.deinit();
        const root = parsed.value;
        if (root != .object) return 0;
        const kind = root.object.get("type") orelse return 0;
        if (kind != .string or !std.mem.eql(u8, kind.string, "document_extraction")) return 0;
        const config = root.object.get("config") orelse return 0;
        if (config != .object) return 0;
        const ocr = config.object.get("ocr") orelse return 0;
        if (ocr != .object) return 0;
        if (ocr.object.contains("compare_with")) return multi_literal_protocol;
        if (ocr.object.contains("preserve_from") or ocr.object.contains("recovery_render")) return retained_literal_protocol;
        if (ocr.object.contains("content_aware") or ocr.object.contains("detector")) return content_aware_ocr_protocol;
        const mode = ocr.object.get("mode") orelse return 0;
        if (mode != .string or !std.mem.eql(u8, mode.string, "visual_descriptions")) return 0;
        if (ocr.object.contains("caption_selection") or ocr.object.contains("caption_regions") or ocr.object.contains("caption_pages")) return caption_selection_protocol;
        return visual_description_protocol;
    }

    /// Select capabilities from this immutable definition cut, independently
    /// of the database's monotonic reader floor. Resolver/producer receipts
    /// need protocol 15; grouped producer ownership needs protocol 16.
    /// Base vectors need protocol 17 and scoped chunk vectors need protocol 18.
    pub fn requiredEffectProtocol(self: Catalogs, alloc: std.mem.Allocator) !u16 {
        const enrichments = @import("catalog/enrichment_catalog.zig");
        const producers = if (self.enrichments.len != 0)
            try enrichments.deserializeCatalog(alloc, self.enrichments)
        else
            try alloc.alloc(enrichments.EnrichmentConfig, 0);
        defer {
            for (producers) |*cfg| cfg.deinit(alloc);
            alloc.free(producers);
        }
        var visual_floor: u16 = 0;
        for (producers) |cfg| if (cfg.kind == .asset) {
            // Replacement models live in the execution policy. The immutable
            // producer alone cannot tell an older replica to use them.
            if (cfg.execution_json.len != 0) {
                const policy = try @import("enrichment/execution_policy.zig").parseExecutionPolicyJson(alloc, cfg.execution_json);
                if (policy.ocr_reader_model != null or policy.ocr_recovery_model != null or policy.ocr_detector_model != null or policy.invocation_model != null or policy.model_generation != null) return model_rotation_protocol;
            }
            visual_floor = @max(visual_floor, try visualProtocol(alloc, cfg.producer_json));
            if (visual_floor == catalog_feature_ceiling) return visual_floor;
        };
        if (visual_floor != 0) return visual_floor;
        for (producers) |cfg| if (cfg.seed_json.len != 0 or enrichments.externallyMaintained(cfg)) return artifact_seed_protocol;
        var required: u16 = if (producers.len != 0) 15 else 14;
        for (producers) |cfg| if (cfg.group_source_json.len != 0 or cfg.prior_context_json.len != 0) {
            required = 16;
        };
        // Context-source assets publish with an execution identity bound to
        // their rendered context, admitted from protocol 17.
        for (producers) |cfg| if (cfg.kind == .asset and cfg.context_sources_json.len != 0) {
            required = @max(required, 17);
        };
        if (self.indexes.len != 0) {
            const indexes = @import("catalog/index_manager.zig");
            const configs = try indexes.deserializeCatalog(alloc, self.indexes);
            defer @import("types.zig").freeIndexConfigs(alloc, configs);
            for (configs) |cfg| {
                if (cfg.kind == .graph) {
                    required = @max(required, 15);
                    var graph = try indexes.parseGraphConfig(alloc, cfg.config_json);
                    defer graph.deinit(alloc);
                    for (graph.edge_type_configs) |edge| {
                        if (edge.topology == .dag) {
                            required = @max(required, 16);
                            break;
                        }
                    }
                }
                if (try indexes.denseArtifactFlagsRequired(alloc, cfg)) return dense_artifact_flags_protocol;
                if (try indexes.onlineGeneratedChunkVectorConfig(alloc, cfg, producers)) required = @max(required, 18);
                if (try indexes.onlineBaseGeneratedVectorConfig(alloc, cfg, producers)) required = @max(required, 17);
            }
        }
        if (self.resolvers.len != 0) {
            const configs = try @import("catalog/resolver_catalog.zig").deserializeCatalog(alloc, self.resolvers);
            defer {
                for (configs) |*cfg| cfg.deinit(alloc);
                alloc.free(configs);
            }
            if (configs.len != 0) required = @max(required, 15);
        }
        return required;
    }

    /// Protocol requirements and the installed reader floor are independent.
    /// An activation may raise either, but must never lower an installed floor.
    pub fn effectProtocolFor(self: Catalogs, alloc: std.mem.Allocator, previous: ?Binding, minimum: u16) !u16 {
        const floor = @max(minimum, if (previous) |binding| binding.effect_protocol else 14);
        // The model reader already covers every catalog-defined feature.
        // Ordinary readiness polling must not deserialize all index/producer
        // definitions once that floor is installed. Catalog validation remains
        // owned by admission, semantic binding and materialization.
        if (floor >= catalog_feature_ceiling and floor <= max_effect_protocol) return floor;
        return @max(try self.requiredEffectProtocol(alloc), floor);
    }

    pub fn jsonStringify(self: Catalogs, stream: anytype) @TypeOf(stream.*).Error!void {
        // AIDX contains arbitrary generation/count bytes, not UTF-8. Catalog
        // control messages are bounded and occur once per schema/copy epoch.
        try @import("relational/integrity/json.zig").write(self, stream);
    }

    pub fn hasGraph(self: Catalogs) !bool {
        if (self.indexes.len == 0) return false;
        var indexes = try @import("artifact_catalog_view.zig").Iterator.init(self.indexes);
        while (try indexes.next()) |index| {
            if (index.kind == 3) return true;
        }
        return false;
    }

    pub fn graphConfig(self: Catalogs, name: []const u8, generation: u64) ![]const u8 {
        var indexes = try @import("artifact_catalog_view.zig").Iterator.init(self.indexes);
        while (try indexes.next()) |index| {
            if (index.kind == 3 and index.generation == generation and std.mem.eql(u8, index.name, name)) return index.config;
        }
        return error.InvalidDagDomain;
    }

    /// Compatibility is about definitions, not owner-local physical generation
    /// numbers or catalog insertion order. Exact `digest` still binds all bytes.
    pub fn semanticDigest(self: Catalogs, alloc: std.mem.Allocator) ![32]u8 {
        return @import("artifact_semantics.zig").digest(alloc, self.indexes, self.enrichments, self.resolvers);
    }

    pub fn matchesSemanticDigest(self: Catalogs, alloc: std.mem.Allocator, expected: [32]u8) !bool {
        if (std.meta.eql(expected, try self.semanticDigest(alloc))) return true;
        return std.meta.eql(expected, try @import("artifact_semantics.zig").legacyDigest(alloc, self.indexes, self.enrichments, self.resolvers));
    }

    pub fn digest(self: Catalogs) [32]u8 {
        var hash = std.crypto.hash.sha2.Sha256.init(.{});
        hash.update("antfly-artifact-catalog-v1");
        inline for (.{ self.indexes, self.enrichments, self.resolvers }) |bytes| {
            var size: [8]u8 = undefined;
            std.mem.writeInt(u64, &size, bytes.len, .little);
            hash.update(&size);
            hash.update(bytes);
        }
        return hash.finalResult();
    }

    pub fn clone(self: Catalogs, alloc: std.mem.Allocator) !Catalogs {
        const indexes = try alloc.dupe(u8, self.indexes);
        errdefer alloc.free(indexes);
        const enrichments = try alloc.dupe(u8, self.enrichments);
        errdefer alloc.free(enrichments);
        return .{ .indexes = indexes, .enrichments = enrichments, .resolvers = try alloc.dupe(u8, self.resolvers) };
    }

    pub fn deinit(self: *Catalogs, alloc: std.mem.Allocator) void {
        alloc.free(self.indexes);
        alloc.free(self.enrichments);
        alloc.free(self.resolvers);
        self.* = undefined;
    }
};
/// The ordered source generation is read under the same cut as its rows.
pub fn sourceGraphGeneration(scratch: std.mem.Allocator, txn: anytype, namespace: [24]u8, name: []const u8) !?u64 {
    const catalog = (try load(scratch, txn)) orelse return null;
    defer catalog.deinit();
    if (!std.mem.eql(u8, &catalog.value.command.namespace, &namespace)) return error.GraphConstraintRevisionChanged;
    return declaredGraphGeneration(catalog.value.command.catalogs.indexes, name);
}

/// A declaration may be installed before the producer activation. A replica
/// can project edges only from the generation covered by both at this cut.
pub fn activeSourceGraphGeneration(scratch: std.mem.Allocator, txn: anytype, active: @import("artifact_publication.zig").Authority, name: []const u8) !?u64 {
    const catalog = (try load(scratch, txn)) orelse return null;
    defer catalog.deinit();
    const command = catalog.value.command;
    if (!std.meta.eql(command.namespace, active.namespace) or command.binding.epoch != active.epoch or
        !std.meta.eql(command.binding.digest, active.catalog_digest)) return null;
    return declaredGraphGeneration(command.catalogs.indexes, name);
}

fn declaredGraphGeneration(indexes: []const u8, name: []const u8) !?u64 {
    if (indexes.len == 0) return null;
    var entries = try @import("artifact_catalog_view.zig").Iterator.init(indexes);
    var generation: ?u64 = null;
    while (try entries.next()) |entry| {
        if (!std.mem.eql(u8, entry.name, name)) continue;
        if (entry.kind != 3 or generation != null) return error.GraphConstraintRevisionChanged;
        generation = entry.generation;
    }
    return generation;
}

/// The cleanup tombstone reserves the physical name. Reclamation requires
/// an installed withdrawal or its exact ordered reconciliation intent.
pub const GraphWithdrawal = struct {
    ordered: Binding,
    intent: ?@import("artifact_reconcile_intent.zig").Context = null,
};

pub fn requireRetiredGraph(scratch: std.mem.Allocator, txn: anytype, active: @import("artifact_publication.zig").Authority, name: []const u8, generation: u64) !GraphWithdrawal {
    if (try findIndex(try get(txn, index_key), name) != null) return error.IndexArtifactCleanupPending;
    const catalog = (try load(scratch, txn)) orelse return error.IndexArtifactCleanupPending;
    defer catalog.deinit();
    const command = catalog.value.command;
    // Publication activation follows local materialization. Waiting for that
    // activation here deadlocks name reuse. The ordered binding already
    // fences older producers at apply. Pin both authorities across the scan.
    if (!std.meta.eql(command.namespace, active.namespace) or command.binding.epoch < active.epoch or
        (command.binding.epoch == active.epoch and !std.meta.eql(command.binding.digest, active.catalog_digest)))
        return error.IndexArtifactCleanupPending;
    const previous = (try findIndex(command.catalogs.indexes, name)) orelse return .{ .ordered = command.binding };

    // Compound admissions publish the catalog only after local materialization.
    // Their durable intent fences writes and producer publication during that
    // interval. A replacement can reserve the same name at a new generation.
    const intent = (try @import("artifact_reconcile_intent.zig").load(scratch, txn)) orelse return error.IndexArtifactCleanupPending;
    defer intent.deinit();
    const next = intent.value.command;
    if (!std.meta.eql(next.namespace, active.namespace) or !std.meta.eql(next.previous, @as(?Binding, command.binding)))
        return error.IndexArtifactCleanupPending;
    if (try findIndex(next.catalogs.indexes, name)) |replacement| {
        // Replica-local generations can differ from the ordered catalog.
        // A same-name graph successor must differ from both identities.
        if (replacement.kind == 3 and (replacement.generation == generation or
            (previous.kind == 3 and replacement.generation == previous.generation))) return error.IndexArtifactCleanupPending;
    }
    return .{ .ordered = command.binding, .intent = .{ .token = intent.value.token } };
}

fn findIndex(indexes: []const u8, name: []const u8) !?@import("artifact_catalog_view.zig").Entry {
    if (indexes.len == 0) return null;
    var entries = try @import("artifact_catalog_view.zig").Iterator.init(indexes);
    while (try entries.next()) |entry| {
        if (std.mem.eql(u8, entry.name, name)) return entry;
    }
    return null;
}

/// Missing generations have no ordered contributors. The fenced scan still
/// visits all primary rows and artifacts for the proposed generation.
pub fn requireScanGeneration(scratch: std.mem.Allocator, txn: anytype, namespace: [24]u8, name: []const u8, generation: u64) !void {
    if (try sourceGraphGeneration(scratch, txn, namespace, name)) |existing| {
        if (generation != existing) return error.GraphConstraintRevisionChanged;
    }
    const local_indexes = try get(txn, index_key);
    if (local_indexes.len == 0) return;
    var installed = try @import("artifact_catalog_view.zig").Iterator.init(local_indexes);
    while (try installed.next()) |entry| {
        if (std.mem.eql(u8, entry.name, name) and (entry.kind != 3 or entry.generation != generation))
            return error.GraphConstraintRevisionChanged;
    }
}

fn dagResolverEnvelope(a: std.mem.Allocator, raw: []const u8) ![]const u8 {
    return resolverEnvelope(a, raw, @import("catalog/resolver_catalog.zig").dag_constraint_reader_version);
}

fn resolverEnvelope(a: std.mem.Allocator, raw: []const u8, floor: u32) ![]const u8 {
    const resolver = @import("catalog/resolver_catalog.zig");
    const catalog = if (raw.len == 0) "[]" else raw;
    if (try resolver.catalogReaderVersion(a, catalog) >= floor) return raw;
    return resolver.versionedCatalog(a, catalog, floor);
}

/// A database opened by an earlier binary must not admit writes while a DAG
/// source cut or a certified domain is present. Persist the permanent floor
/// alongside the fence, including the baseline of a pending format reservation.
pub fn stageDagReaderFloor(scratch: std.mem.Allocator, txn: anytype) !void {
    return stageReaderFloor(scratch, txn, @import("catalog/resolver_catalog.zig").dag_constraint_reader_version);
}

/// Permanent format changes must advance the same floor in the active
/// catalog and in any pending replacement's rollback state.
pub fn stageReaderFloor(scratch: std.mem.Allocator, txn: anytype, floor: u32) !void {
    const resolver = @import("catalog/resolver_catalog.zig");
    const previous = try resolver.readAuthoritativeReaderVersion(txn, resolver.supported_reader_version);
    if (previous >= floor) return;
    const effective = try resolver.readMinimumReaderVersion(txn, resolver.supported_reader_version);
    if ((try get(txn, resolver.replacement_reader_base_key)).len != 0)
        try txn.put(resolver.replacement_reader_base_key, try resolver.readerVersionBytes(floor));
    try txn.put(resolver.minimum_reader_key, try resolver.readerVersionBytes(@max(floor, effective)));
    const raw = try get(txn, resolver_key);
    const envelope = try resolverEnvelope(scratch, raw, floor);
    if (!std.mem.eql(u8, raw, envelope)) {
        try @import("relational/integrity/topology.zig").requireUnfencedOrUnchanged(txn, resolver_key, envelope);
        try txn.put(resolver_key, envelope);
        try refresh(txn);
    }
}

/// Plan the authority catalog while the requested graph is still hidden.
pub fn activationCandidate(scratch: std.mem.Allocator, txn: anytype, request: @import("dag_activation_contract.zig").CandidateRequest) !?Command {
    // A fresh root persists its configured namespace at the ordered acquire.
    // The routed reader verifies that configuration even before the first row.
    if (try @import("doc_identity.zig").loadNamespaceTxn(txn)) |stored| {
        if (!std.mem.eql(u8, &@import("online_source_contract.zig").namespaceBytes(stored), &request.namespace))
            return error.GraphConstraintOwnerChanged;
    }
    if (request.preflight_source) {
        try requireScanGeneration(scratch, txn, request.namespace, request.index_name, request.generation);
        return null;
    }
    const manager = @import("catalog/index_manager.zig");
    var config = try manager.parseGraphActivationConfig(scratch, request.config_json);
    defer config.deinit(scratch);
    for (config.edge_type_configs) |edge| {
        if (edge.topology == .dag) break;
    } else return error.InvalidDagDomain;
    const binding = @import("artifact_publication.zig").LocalDagBinding;
    if (binding.requireDeclaredForProducer(scratch, txn, request.namespace, request.index_name, request.generation, request.config_json)) |_| {
        return null;
    } else |err| if (err != error.GraphConstraintNotReady) return err;
    try requireScanGeneration(scratch, txn, request.namespace, request.index_name, request.generation);
    // Copy all borrowed catalog values before the next store operation.
    var candidate = try copyCatalogs(scratch, txn);
    candidate.resolvers = try dagResolverEnvelope(scratch, candidate.resolvers);
    candidate.indexes = try manager.catalogWithGraphDeclaration(scratch, candidate.indexes, .{
        .kind = .graph,
        .name = request.index_name,
        .coverage_generation = request.generation,
        .config_json = request.config_json,
    });
    var observed = try status(scratch, txn, request.namespace);
    observed.ready = observed.ready and std.mem.eql(u8, &candidate.digest(), &observed.local.digest);
    return try desiredCommand(scratch, txn, request.namespace, candidate, observed, 16);
}

pub const DagActivation = struct {
    source_group: ?u64 = null,
    index_name: []const u8,
    table_identity: [16]u8,
    proofs: []const @import("artifact_publication.zig").LocalDagBinding.Activation,
};

pub const DagActivationTarget = struct {
    index_name: []const u8,
    table_identity: [16]u8,
    edge_types: []const []const u8,
};

/// Derive the exact terminal proofs from the pinned manifest and destination
/// catalog. The ordered writer checks those proofs against durable progress.
/// All generated storage belongs to the caller's scratch arena.
pub fn planDagActivationPublication(
    alloc: std.mem.Allocator,
    manifest: @import("dag_activation_contract.zig").ScanManifest,
    command: Command,
    targets: []const DagActivationTarget,
    owner_epoch: u64,
) !Command {
    if (command.dag_activations != null or owner_epoch == 0 or
        !std.mem.eql(u8, &command.namespace, &manifest.authority_namespace))
        return error.InvalidArtifactCatalogCommand;

    var remaining: std.AutoHashMapUnmanaged([32]u8, []const @import("dag_activation_contract.zig").ScanRoot) = .empty;
    defer remaining.deinit(alloc);
    for (manifest.domains) |domain| try remaining.put(alloc, domain.id, domain.roots);
    const activations = try alloc.alloc(DagActivation, targets.len);
    for (targets, activations) |target, *activation| {
        var entries = try @import("artifact_catalog_view.zig").Iterator.init(command.catalogs.indexes);
        const declaration = while (try entries.next()) |entry| {
            if (entry.kind == 3 and std.mem.eql(u8, entry.name, target.index_name)) break entry;
        } else return error.InvalidArtifactCatalogCommand;
        const config = record_reader.parseFromSlice(struct {
            edge_types: []const struct { name: []const u8, topology: ?[]const u8 = null, field: ?[]const u8 = null },
        }, alloc, declaration.config, .{ .ignore_unknown_fields = true }) catch |err| switch (err) {
            error.OutOfMemory => return err,
            else => return error.InvalidArtifactCatalogCommand,
        };
        defer config.deinit();
        var dag_types: usize = 0;
        for (config.value.edge_types) |edge| {
            if (std.mem.eql(u8, edge.topology orelse "", "dag")) dag_types += 1;
        }
        if (dag_types != target.edge_types.len) return error.InvalidArtifactCatalogCommand;
        const proofs = try alloc.alloc(@import("artifact_publication.zig").LocalDagBinding.Activation, target.edge_types.len);
        for (target.edge_types, proofs, 0..) |edge_type, *proof, index| {
            if (index != 0 and std.mem.order(u8, target.edge_types[index - 1], edge_type) != .lt)
                return error.InvalidArtifactCatalogCommand;
            const field = for (config.value.edge_types) |edge| {
                if (std.mem.eql(u8, edge.name, edge_type) and std.mem.eql(u8, edge.topology orelse "", "dag")) break edge.field;
            } else return error.InvalidArtifactCatalogCommand;
            const id = try @import("../../graph/dag_authority.zig").domain(target.table_identity, declaration.generation, target.index_name, edge_type);
            const source = remaining.fetchRemove(id) orelse return error.InvalidArtifactCatalogCommand;
            for (source.value) |root| {
                if (root.generation != declaration.generation or (root.field_name == null) != (field == null) or
                    (field != null and !std.mem.eql(u8, root.field_name.?, field.?)) or
                    !std.mem.eql(u8, root.index_name, target.index_name) or !std.mem.eql(u8, root.edge_type, edge_type))
                    return error.InvalidArtifactCatalogCommand;
            }
            const cursor = try manifest.terminalCursor(id);
            proof.* = .{
                .edge_type = edge_type,
                .owner_epoch = owner_epoch,
                .proof = .{ .scanned = .{ .snapshot = manifest.fence.snapshot, .after = try alloc.dupe(u8, &cursor) } },
            };
        }
        activation.* = .{ .source_group = manifest.authority_group, .index_name = target.index_name, .table_identity = target.table_identity, .proofs = proofs };
    }
    if (remaining.count() != 0) return error.InvalidArtifactCatalogCommand;
    var result = command;
    result.dag_activations = activations;
    try result.validate();
    return result;
}

pub const Command = struct {
    namespace: [24]u8,
    previous: ?Binding = null,
    binding: Binding,
    catalogs: Catalogs,
    dag_activations: ?[]const DagActivation = null,

    pub fn nativeJsonSkipField(self: Command, name: []const u8) bool {
        return std.mem.eql(u8, name, "dag_activations") and self.dag_activations == null;
    }

    pub fn jsonStringify(self: Command, stream: anytype) @TypeOf(stream.*).Error!void {
        try stream.beginObject();
        inline for (comptime std.meta.fieldNames(Command)) |name| {
            if (!self.nativeJsonSkipField(name)) {
                try stream.objectField(name);
                if (comptime std.mem.eql(u8, name, "dag_activations")) {
                    try @import("relational/integrity/json.zig").writeCompact(self.dag_activations, stream);
                } else try stream.write(@field(self, name));
            }
        }
        try stream.endObject();
    }

    pub fn validate(self: Command) !void {
        if (self.dag_activations) |activations| {
            if (self.binding.effect_protocol < 16 or activations.len == 0 or activations.len > 64)
                return error.InvalidArtifactCatalogCommand;
            for (activations, 0..) |activation, i| {
                @import("../../graph/dag_authority.zig").SourceIdentity.validate(self.namespace, activation.source_group) catch return error.InvalidArtifactCatalogCommand;
                if (activation.source_group != activations[0].source_group or activation.index_name.len == 0 or activation.proofs.len == 0 or activation.proofs.len > 64 or
                    (i != 0 and std.mem.order(u8, activations[i - 1].index_name, activation.index_name) != .lt))
                    return error.InvalidArtifactCatalogCommand;
            }
        }
        const previous_epoch = if (self.previous) |p| p.epoch else 0;
        const reader_upgrade = if (self.previous) |previous| self.dag_activations == null and previous.canUpgradeReader(self.binding) else false;
        if (!self.binding.valid() or (!reader_upgrade and (previous_epoch == std.math.maxInt(u64) or self.binding.epoch != previous_epoch + 1)) or
            !std.mem.eql(u8, &self.binding.digest, &self.catalogs.digest()) or
            self.catalogs.indexes.len > 1024 * 1024 or self.catalogs.enrichments.len > 1024 * 1024 or self.catalogs.resolvers.len > 1024 * 1024 or
            self.catalogs.indexes.len + self.catalogs.enrichments.len + self.catalogs.resolvers.len > 1024 * 1024)
            return error.InvalidArtifactCatalogCommand;
        {
            const semantic = self.binding.semantic_digest;
            const valid = self.catalogs.matchesSemanticDigest(std.heap.page_allocator, semantic) catch |err| switch (err) {
                error.OutOfMemory => return err,
                else => return error.InvalidArtifactCatalogCommand,
            };
            if (!valid) return error.InvalidArtifactCatalogCommand;
        }
    }
};
pub const Ordered = struct { command: Command, applied_index: u64 };

fn activationPlansEqual(a: []const DagActivation, b: []const DagActivation) bool {
    if (a.len != b.len) return false;
    for (a, b) |left, right| {
        if (left.source_group != right.source_group or !std.mem.eql(u8, left.index_name, right.index_name) or
            !std.mem.eql(u8, &left.table_identity, &right.table_identity) or
            left.proofs.len != right.proofs.len) return false;
        for (left.proofs, right.proofs) |x, y| {
            if (!std.mem.eql(u8, x.edge_type, y.edge_type) or x.owner_epoch != y.owner_epoch or
                std.meta.activeTag(x.proof) != std.meta.activeTag(y.proof)) return false;
            if (x.proof == .scanned and (!std.mem.eql(u8, &x.proof.scanned.snapshot, &y.proof.scanned.snapshot) or
                !std.mem.eql(u8, x.proof.scanned.after, y.proof.scanned.after))) return false;
        }
    }
    return true;
}

pub const LocalBinding = struct { epoch: u64, digest: [32]u8 };
pub const Status = struct { ordered: ?Binding, applied_index: u64, local: LocalBinding, ready: bool };

/// Plan against one immutable catalog observation. Catalog bytes are borrowed
/// from the caller; this function never changes their ownership.
pub fn desiredCommand(alloc: std.mem.Allocator, txn: anytype, namespace: [24]u8, catalogs_value: Catalogs, observed: Status, minimum: u16) !Command {
    const effect_protocol = try catalogs_value.effectProtocolFor(alloc, observed.ordered, minimum);
    if (observed.ready and observed.ordered.?.effect_protocol == effect_protocol) {
        var installed = (try load(alloc, txn)).?;
        defer installed.deinit();
        var command = installed.value.command;
        command.catalogs = catalogs_value;
        command.dag_activations = null;
        return command;
    }
    if (observed.ready) {
        const previous = observed.ordered.?;
        var next = previous;
        next.effect_protocol = effect_protocol;
        if (previous.canUpgradeReader(next) and std.meta.eql(next.digest, catalogs_value.digest()))
            return .{ .namespace = namespace, .previous = previous, .binding = next, .catalogs = catalogs_value };
    }
    return .{ .namespace = namespace, .previous = observed.ordered, .binding = .{
        .epoch = try std.math.add(u64, if (observed.ordered) |binding| binding.epoch else 0, 1),
        .digest = catalogs_value.digest(),
        .semantic_digest = try catalogs_value.semanticDigest(alloc),
        .effect_protocol = effect_protocol,
    }, .catalogs = catalogs_value };
}

test "ordered artifact inventory reader upgrades preserve only the exact catalog epoch" {
    const a = std.testing.allocator;
    const catalogs_value = Catalogs{ .enrichments = "[]" };
    const old: Binding = .{ .epoch = 2, .digest = catalogs_value.digest(), .semantic_digest = try catalogs_value.semanticDigest(a), .effect_protocol = 15 };
    var command: Command = .{ .namespace = @splat(1), .catalogs = catalogs_value, .binding = old, .previous = old };
    try std.testing.expectError(error.InvalidArtifactCatalogCommand, command.validate());
    command.binding.effect_protocol = model_rotation_protocol;
    try command.validate();
    var txn = TestTxn.init();
    defer txn.deinit();
    const upgraded = try desiredCommand(a, &txn, command.namespace, catalogs_value, .{
        .ready = true,
        .ordered = command.binding,
        .local = .{ .epoch = old.epoch, .digest = old.digest },
        .applied_index = 14,
    }, ordered_repair_protocol);
    try upgraded.validate();
    try std.testing.expectEqual(old.epoch, upgraded.binding.epoch);
    try std.testing.expectEqual(ordered_repair_protocol, upgraded.binding.effect_protocol);
    try std.testing.expectEqual(ordered_repair_protocol, try catalogs_value.effectProtocolFor(a, upgraded.binding, model_rotation_protocol));
    command.previous = upgraded.binding;
    try std.testing.expectError(error.InvalidArtifactCatalogCommand, command.validate());
    command.previous.?.effect_protocol = 14;
    try std.testing.expectError(error.InvalidArtifactCatalogCommand, command.validate());
    command.previous = old;
    command.previous.?.semantic_digest[0] ^= 1;
    try std.testing.expectError(error.InvalidArtifactCatalogCommand, command.validate());
    command.previous = old;
    command.catalogs.enrichments = " [ ] ";
    command.binding.digest = command.catalogs.digest();
    try std.testing.expectError(error.InvalidArtifactCatalogCommand, command.validate());
    command.binding.epoch += 1;
    try command.validate();
}

test "grouped sources production ordered artifact inventory compatibility binds the complete effect protocol" {
    const direct: Binding = .{ .epoch = 1, .digest = @splat(2), .semantic_digest = @splat(3) };
    var extended = direct;
    extended.effect_protocol = 15;
    try std.testing.expect(direct.valid() and extended.valid());
    try std.testing.expect(!direct.compatible(extended));
    try std.testing.expect(extended.compatible(extended));
    try std.testing.expect(!direct.supportsProducerWitnesses());
    try std.testing.expect(extended.supportsProducerWitnesses());
    try std.testing.expect(!extended.activatesWithCatalog());
    extended.effect_protocol = 16;
    try std.testing.expect(extended.activatesWithCatalog());
    try std.testing.expect(extended.supportsProducerWitnesses());
    try std.testing.expect(!direct.compatible(extended));
    extended.effect_protocol = 17;
    try std.testing.expect(extended.supportsProducerWitnesses());
    extended.effect_protocol = 18;
    try std.testing.expect(extended.supportsProducerWitnesses());
    extended.effect_protocol = 19;
    try std.testing.expect(extended.supportsProducerWitnesses());
    extended.effect_protocol = scalar_window_retirement_protocol;
    try std.testing.expect(extended.supportsProducerWitnesses());
    extended.effect_protocol = max_effect_protocol + 1;
    try std.testing.expect(!extended.supportsProducerWitnesses());
    try std.testing.expect(!extended.valid() and !extended.compatible(extended));
}

test "ordered artifact inventory catalog JSON preserves arbitrary binary layout bytes" {
    const original: Catalogs = .{ .indexes = "AIDX\x00\xff\xc0\x80", .enrichments = "[\x80]", .resolvers = "\x00\xfe" };
    const alloc = std.testing.allocator;
    const encoded = try std.json.Stringify.valueAlloc(alloc, original, .{});
    defer alloc.free(encoded);
    var parsed = try std.json.parseFromSlice(Catalogs, alloc, encoded, .{ .allocate = .alloc_always });
    defer parsed.deinit();
    try std.testing.expectEqualDeep(original, parsed.value);
}

pub fn validateRequest(req: anytype) !void {
    const command = req.artifact_catalog orelse return;
    try command.validate();
    if (command.dag_activations != null and (req.online_source != null or req.merge_checkpoint != null or req.merge_replication != null))
        return error.InvalidArtifactCatalogCommand;
    const empty: @TypeOf(req) = .{};
    inline for (@typeInfo(@TypeOf(req)).@"struct".field_names, @typeInfo(@TypeOf(req)).@"struct".field_types) |reflected_name, field_type| {
        if (comptime !std.mem.eql(u8, reflected_name, "artifact_catalog") and !std.mem.eql(u8, reflected_name, "sync_level") and !std.mem.eql(u8, reflected_name, "online_source") and !std.mem.eql(u8, reflected_name, "merge_checkpoint") and !std.mem.eql(u8, reflected_name, "merge_replication")) {
            if (comptime @typeInfo(field_type) == .pointer and @typeInfo(field_type).pointer.size == .slice) {
                if (@field(req, reflected_name).len != 0) return error.InvalidArtifactCatalogCommand;
            } else if (!@import("../control_field_defaults.zig").isolatedFieldMatchesDefault(reflected_name, @field(req, reflected_name), @field(empty, reflected_name))) return error.InvalidArtifactCatalogCommand;
        }
    }
    if (req.online_source) |source| if (source != .admit or req.merge_checkpoint != null or req.merge_replication != null or !std.meta.eql(source.admit.artifact_catalog, @as(?Binding, command.binding))) return error.InvalidArtifactCatalogCommand;
    if (req.merge_checkpoint) |checkpoint| if (checkpoint.kind != .accept and checkpoint.kind != .begin_copy) return error.InvalidArtifactCatalogCommand;
    if (req.merge_replication) |context| {
        const checkpoint = req.merge_checkpoint orelse return error.InvalidArtifactCatalogCommand;
        if (checkpoint.transition_id != context.transition_id or checkpoint.donor_group_id != context.donor_group_id or checkpoint.receiver_group_id != context.receiver_group_id or !std.meta.eql(checkpoint.copy_attempt, context.copy_attempt)) return error.InvalidArtifactCatalogCommand;
        var namespace: [24]u8 = undefined;
        std.mem.writeInt(u64, namespace[0..8], context.identity_namespace.table_id, .big);
        std.mem.writeInt(u64, namespace[8..16], context.identity_namespace.shard_id, .big);
        std.mem.writeInt(u64, namespace[16..24], context.identity_namespace.range_id, .big);
        if (!std.mem.eql(u8, &namespace, &command.namespace)) return error.InvalidArtifactCatalogCommand;
    }
}

fn get(txn: anytype, key: []const u8) ![]const u8 {
    return txn.get(key) catch |err| {
        if (err == error.NotFound) return "";
        return err;
    };
}
/// Content identity fences this scalar cache across publication, rollback and
/// restored histories. No cached value borrows a transaction or catalog buffer.
pub const SemanticDigestCache = struct {
    mutex: std.atomic.Mutex = .unlocked,
    entry: ?struct { catalog: [32]u8, semantic: [32]u8 } = null,
    protocol_entry: ?struct { catalog: [32]u8, required: u16 } = null,

    /// Reader floors below the latest capability still need feature discovery.
    /// Cache that discovery by immutable catalog content so an upgrade does not
    /// add catalog parsing to every ordinary readiness poll.
    pub fn effectProtocolFor(self: *SemanticDigestCache, alloc: std.mem.Allocator, value: Catalogs, previous: ?Binding, minimum: u16) !u16 {
        const floor = @max(minimum, if (previous) |binding| binding.effect_protocol else 14);
        if (floor >= catalog_feature_ceiling and floor <= max_effect_protocol) return floor;
        const identity = value.digest();
        {
            while (!self.mutex.tryLock()) std.atomic.spinLoopHint();
            defer self.mutex.unlock();
            if (self.protocol_entry) |cached| if (std.mem.eql(u8, &cached.catalog, &identity)) return @max(floor, cached.required);
        }
        var arena = std.heap.ArenaAllocator.init(alloc);
        defer arena.deinit();
        const required = try value.requiredEffectProtocol(arena.allocator());
        while (!self.mutex.tryLock()) std.atomic.spinLoopHint();
        defer self.mutex.unlock();
        self.protocol_entry = .{ .catalog = identity, .required = required };
        return @max(floor, required);
    }

    pub fn get(self: *SemanticDigestCache, alloc: std.mem.Allocator, value: Catalogs) ![32]u8 {
        const identity = value.digest();
        {
            while (!self.mutex.tryLock()) std.atomic.spinLoopHint();
            defer self.mutex.unlock();
            if (self.entry) |cached| if (std.mem.eql(u8, &cached.catalog, &identity)) return cached.semantic;
        }
        var arena = std.heap.ArenaAllocator.init(alloc);
        defer arena.deinit();
        const semantic = try value.semanticDigest(arena.allocator());
        while (!self.mutex.tryLock()) std.atomic.spinLoopHint();
        defer self.mutex.unlock();
        self.entry = .{ .catalog = identity, .semantic = semantic };
        return semantic;
    }
};

test "leann protocol readiness caches catalog discovery across floor upgrades" {
    var cache = SemanticDigestCache{};
    const catalogs_value = Catalogs{};
    try std.testing.expectEqual(@as(u16, 18), try cache.effectProtocolFor(std.testing.allocator, catalogs_value, null, 18));
    // A cache hit needs no allocator, including after a semantic-cache lookup.
    _ = try cache.get(std.testing.allocator, catalogs_value);
    try std.testing.expectEqual(@as(u16, 18), try cache.effectProtocolFor(std.testing.failing_allocator, catalogs_value, null, 18));
    // Another immutable catalog cannot inherit that cached requirement.
    if (cache.effectProtocolFor(std.testing.allocator, .{ .enrichments = "[" }, null, 18)) |_| {
        return error.TestUnexpectedResult;
    } else |_| {}
}

pub fn enrichmentDeclarations(alloc: std.mem.Allocator, txn: anytype) ![]const @import("catalog/enrichment_catalog.zig").EnrichmentConfig {
    const bytes = try get(txn, enrichment_key);
    if (bytes.len == 0) return &.{};
    return try @import("catalog/enrichment_catalog.zig").deserializeCatalog(alloc, bytes);
}

pub fn catalogs(txn: anytype) !Catalogs {
    return .{ .indexes = try get(txn, index_key), .enrichments = try get(txn, enrichment_key), .resolvers = try get(txn, resolver_key) };
}
pub fn copyCatalogs(alloc: std.mem.Allocator, txn: anytype) !Catalogs {
    return (try catalogs(txn)).clone(alloc);
}
pub fn local(txn: anytype) !LocalBinding {
    const bytes = try get(txn, local_key);
    const current = (try catalogs(txn)).digest();
    if (bytes.len == 0) return .{ .epoch = 0, .digest = current };
    if (bytes.len != 40) return error.ArtifactCatalogCorrupt;
    // A missed mutation hook or corrupt restore must not authorize readiness.
    if (!std.mem.eql(u8, bytes[8..40], &current)) return error.ArtifactCatalogDrift;
    return .{ .epoch = std.mem.readInt(u64, bytes[0..8], .little), .digest = current };
}
// A certified declaration can precede its physical index. Keep ordinary
// catalog discovery from publishing a removal during that interval.
const pending_projection_key = "\x00\x00__metadata__:dag-projection-pending/v1";
const PendingProjection = struct {
    name: []const u8,
    generation: u64,
    config_digest: ?[32]u8 = null,

    fn digest(config: []const u8) [32]u8 {
        var value: [32]u8 = undefined;
        std.crypto.hash.Blake3.hash(config, &value, .{});
        return value;
    }
};

pub fn awaitingDagProjection(txn: anytype) !bool {
    return (try get(txn, pending_projection_key)).len != 0;
}

fn trackDagProjections(txn: anytype, added: []const PendingProjection) !void {
    const raw = try get(txn, pending_projection_key);
    if (raw.len == 0 and added.len == 0) return;
    if (raw.len > @import("dag_activation_contract.zig").max_source_page_bytes) return error.GraphConstraintCapacity;
    var scratch = std.heap.ArenaAllocator.init(std.heap.page_allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    const previous: []const PendingProjection = if (raw.len == 0) &.{} else try record_reader.parseFromSliceLeaky([]const PendingProjection, a, raw, .{ .allocate = .alloc_always });
    var missing = std.StringHashMap(PendingProjection).init(a);
    for (previous) |item| try missing.put(item.name, item);
    for (added) |item| try missing.put(item.name, item);
    const physical = try get(txn, index_key);
    if (physical.len != 0) {
        var indexes = try @import("artifact_catalog_view.zig").Iterator.init(physical);
        while (try indexes.next()) |entry| {
            const item = missing.get(entry.name) orelse continue;
            if (entry.kind == 3 and item.generation == entry.generation and
                (item.config_digest == null or std.meta.eql(item.config_digest.?, PendingProjection.digest(entry.config))))
                _ = missing.remove(entry.name);
        }
    }
    if (missing.count() == 0) {
        if (previous.len != 0) try txn.put(pending_projection_key, "");
        return;
    }
    if (missing.count() > 64) return error.GraphConstraintCapacity;
    const pending = try a.alloc(PendingProjection, missing.count());
    var items = missing.iterator();
    for (pending) |*item| {
        const entry = items.next().?;
        item.* = entry.value_ptr.*;
    }
    stable_sort.sort(PendingProjection, pending, {}, struct {
        fn less(_: void, lhs: PendingProjection, rhs: PendingProjection) bool {
            return std.mem.lessThan(u8, lhs.name, rhs.name);
        }
    }.less);
    if (pending.len == previous.len) {
        for (previous, pending) |before, after| {
            if (before.generation != after.generation or !std.meta.eql(before.config_digest, after.config_digest) or !std.mem.eql(u8, before.name, after.name)) break;
        } else return;
    }
    const encoded = try std.json.Stringify.valueAlloc(a, pending, .{ .emit_strings_as_arrays = true });
    if (encoded.len > @import("dag_activation_contract.zig").max_source_page_bytes) return error.GraphConstraintCapacity;
    try txn.put(pending_projection_key, encoded);
}

/// Called in the same write transaction as every local catalog mutation.
pub fn refresh(txn: anytype) !void {
    try trackDagProjections(txn, &.{});
    const bytes = try get(txn, local_key);
    if (bytes.len != 0 and bytes.len != 40) return error.ArtifactCatalogCorrupt;
    const current = (try catalogs(txn)).digest();
    if (bytes.len == 40 and std.mem.eql(u8, bytes[8..40], &current)) return;
    const previous = if (bytes.len == 40) std.mem.readInt(u64, bytes[0..8], .little) else 0;
    var encoded: [40]u8 = undefined;
    std.mem.writeInt(u64, encoded[0..8], std.math.add(u64, previous, 1) catch return error.ArtifactCatalogEpochExhausted, .little);
    @memcpy(encoded[8..40], &current);
    try txn.put(local_key, &encoded);
}
pub fn load(alloc: std.mem.Allocator, txn: anytype) !?std.json.Parsed(Ordered) {
    const raw = try get(txn, ordered_key);
    if (raw.len == 0) return null;
    const parsed = record_reader.parseFromSlice(Ordered, alloc, raw, .{ .allocate = .alloc_always }) catch |err| switch (err) {
        error.OutOfMemory => return err,
        else => return error.ArtifactCatalogCorrupt,
    };
    errdefer parsed.deinit();
    parsed.value.command.validate() catch return error.ArtifactCatalogCorrupt;
    if (parsed.value.applied_index == 0) return error.ArtifactCatalogCorrupt;
    return parsed;
}

/// Graph artifacts include keys scoped only by index name. A follower may
/// still be draining a withdrawal when the next catalog reuses that name.
/// Keep the withdrawal authoritative until the last cleanup page commits.
/// Check in the catalog writer so deletion cannot race the admission check.
pub const GraphRetirement = struct { name: []const u8, local_generation: ?u64 = null };

pub fn pendingGraphRetirement(alloc: std.mem.Allocator, txn: anytype, command: Command) !?GraphRetirement {
    if (command.catalogs.indexes.len == 0) return null;
    var entries = try @import("artifact_catalog_view.zig").Iterator.init(command.catalogs.indexes);
    while (try entries.next()) |entry| {
        if (entry.kind != 3) continue;
        const local_index = try findIndex(try get(txn, index_key), entry.name);
        if (local_index) |installed| {
            // A drop followed by a create can reuse the exact descriptor.
            // A different generation still retires name-scoped graph keys.
            // Publishing the replacement first would leave its own authority
            // blocking cleanup of those keys indefinitely.
            if (installed.kind != 3 or installed.generation == entry.generation) continue;
        } else {
            const prefix = try @import("../internal_keys.zig").indexArtifactCleanupIndexPrefixAlloc(alloc, entry.name);
            defer alloc.free(prefix);
            if (!try txn.hasPrefix(prefix)) continue;
        }
        const old = try load(alloc, txn);
        defer if (old) |value| value.deinit();
        if (old) |value| {
            if (try findIndex(value.value.command.catalogs.indexes, entry.name)) |prior| {
                // Retaining the same producer cannot authorize reclamation.
                if (prior.kind != 3 or prior.generation == entry.generation) continue;
                if (local_index) |installed| if (prior.generation != installed.generation) continue;
            }
        } else if (local_index != null) continue;
        return .{ .name = entry.name, .local_generation = if (local_index) |installed| installed.generation else null };
    }
    return null;
}

pub fn stageOrdered(alloc: std.mem.Allocator, txn: anytype, command: Command, applied_index: u64) !void {
    return (try stageOrderedDecision(alloc, txn, command, applied_index)).requireApplied();
}

/// These two decisions come directly from the durable activation records.
/// Errors from readers, local validation or staging are never decisions.
pub const OrderedDecision = enum {
    applied,
    source_fenced,
    activation_changed,

    pub fn requireApplied(self: @This()) !void {
        switch (self) {
            .applied => {},
            .source_fenced => return error.GraphConstraintBusy,
            .activation_changed => return error.GraphConstraintRevisionChanged,
        }
    }
};

pub fn stageOrderedDecision(alloc: std.mem.Allocator, txn: anytype, command: Command, applied_index: u64) !OrderedDecision {
    const raw = try prepareOrdered(alloc, txn, command, applied_index);
    defer if (raw) |value| alloc.free(value);
    if (raw) |value| {
        const SourceFence = @import("../../graph/dag_authority.zig").SourceFence;
        if (command.dag_activations) |activations| {
            const fence = (try SourceFence.read(txn)) orelse return error.InvalidArtifactCatalogCommand;
            for (activations) |activation| {
                for (activation.proofs) |proof| switch (proof.proof) {
                    .empty => return error.InvalidArtifactCatalogCommand,
                    .scanned => |scan| if (!std.mem.eql(u8, &scan.snapshot, &fence.snapshot))
                        return error.InvalidArtifactCatalogCommand,
                };
            }
            // A metadata withdrawal and publication race through the same job
            // CAS. Recovery must always know whether to install remote bindings.
            const Update = @import("../../graph/dag_authority.zig").ActivationJobUpdate;
            if (try Update.read(alloc, txn, fence.activation)) |job| {
                if (job.phase != .publish or !std.meta.eql(job.fence, fence) or
                    job.catalog_epoch != command.binding.epoch or !std.meta.eql(job.catalog_digest, command.binding.digest))
                    return .activation_changed;
                var published = job;
                published.phase = .release;
                try (Update{ .expected = job, .next = published }).stage(alloc, txn, fence);
            }
            try checkDagCatalog(alloc, txn, command, activations, true);
            const pending = try alloc.alloc(PendingProjection, activations.len);
            defer alloc.free(pending);
            for (activations, pending) |activation, *item| {
                var entries = try @import("artifact_catalog_view.zig").Iterator.init(command.catalogs.indexes);
                const declaration = while (try entries.next()) |index| {
                    if (index.kind == 3 and std.mem.eql(u8, index.name, activation.index_name)) break index;
                } else return error.InvalidDagDomain;
                item.* = .{ .name = activation.index_name, .generation = declaration.generation, .config_digest = PendingProjection.digest(declaration.config) };
            }
            try trackDagProjections(txn, pending);
        } else if (try SourceFence.read(txn) != null) return .source_fenced;
        try txn.put(ordered_key, value);
        var scratch = std.heap.ArenaAllocator.init(alloc);
        defer scratch.deinit();
        try @import("dag_graph_effects.zig").stageFieldPlan(scratch.allocator(), txn, command.namespace, command.catalogs.indexes);
    }
    try @import("artifact_catalog_activation.zig").stage(alloc, txn, command);
    return .applied;
}

/// Publish the same declarations on a remote source before reopening its
/// writer. Only previously ordered bytes are used to compute the new catalog,
/// so replay is independent of local projection installation progress.
pub fn stageRemoteDagCatalog(scratch: std.mem.Allocator, txn: anytype, namespace: [24]u8, producers: []const @import("../../graph/dag_authority.zig").SourceFenceCommand.Producer, applied: u64) !void {
    const old = try load(scratch, txn);
    defer if (old) |value| value.deinit();
    var catalog: Catalogs = if (old) |value| value.value.command.catalogs else .{};
    const previous: ?Binding = if (old) |value| value.value.command.binding else null;
    catalog.resolvers = try dagResolverEnvelope(scratch, catalog.resolvers);
    for (producers) |producer| {
        if (producer.config_json) |config| {
            catalog.indexes = try @import("catalog/index_manager.zig").catalogWithGraphDeclaration(scratch, catalog.indexes, .{
                .kind = .graph,
                .name = producer.name,
                .config_json = config,
                .coverage_generation = producer.generation,
            });
        } else if ((try sourceGraphGeneration(scratch, txn, namespace, producer.name)) != producer.generation) return error.GraphConstraintNotReady;
    }
    const pending = try scratch.alloc(PendingProjection, producers.len);
    for (pending, producers) |*item, producer| item.* = .{ .name = producer.name, .generation = producer.generation, .config_digest = if (producer.config_json) |json| PendingProjection.digest(json) else null };
    try trackDagProjections(txn, pending);
    if (previous) |binding| if (std.mem.eql(u8, &binding.digest, &catalog.digest())) {
        try @import("dag_graph_effects.zig").stageFieldPlan(scratch, txn, namespace, catalog.indexes);
        return;
    };
    const desired = try desiredCommand(scratch, txn, namespace, catalog, .{ .ordered = previous, .ready = false, .applied_index = 0, .local = .{ .epoch = 0, .digest = @splat(0) } }, 16);
    try stageOrdered(scratch, txn, desired, applied);
}

const DagHandoff = @import("../../graph/dag_authority.zig").AuthorityHandoff;

pub fn requireDagHandoffCatalog(scratch: std.mem.Allocator, txn: anytype, catalog: Command, namespace: [24]u8, publication: DagHandoff.Publication, expected_authority: [24]u8) !void {
    if (!std.meta.eql(catalog.namespace, namespace) or
        !std.meta.eql(catalog.binding.semantic_digest, publication.catalog_semantics))
        return error.GraphConstraintRevisionChanged;
    try checkDagCatalog(scratch, txn, catalog, &.{}, false);

    const domains = try boundDagDomains(scratch, txn, namespace);
    var next: usize = 0;
    for (domains) |domain| {
        if (!std.meta.eql(domain.authority_namespace, expected_authority)) continue;
        if (next == publication.manifests.len or !std.meta.eql(domain.id, publication.manifests[next].cut.domain))
            return error.GraphConstraintOwnerChanged;
        next += 1;
    }
    if (next != publication.manifests.len) return error.GraphConstraintOwnerChanged;
}

/// A surviving producer must fence the exact published cohort before its
/// field writers can switch authorities.
pub fn requireDagHandoffProducer(alloc: std.mem.Allocator, txn: anytype, command: @import("../../graph/dag_authority.zig").SourceFenceCommand) !void {
    const publication = command.authority_handoff orelse return error.InvalidDagAuthority;
    const ordered = (try load(alloc, txn)) orelse return error.GraphConstraintNotReady;
    defer ordered.deinit();
    try requireDagHandoffCatalog(alloc, txn, ordered.value.command, command.namespace, publication, publication.manifests[0].cut.donor);
}

pub fn readDagHandoffPublication(alloc: std.mem.Allocator, txn: anytype, namespace: [24]u8, publication: DagHandoff.Publication) !DagHandoff.ProducerStatus {
    const dag = @import("../../graph/dag_authority.zig");
    const fence = try publication.fence();
    try publication.validateSource(namespace, fence);
    const command: dag.SourceFenceCommand = .{ .namespace = namespace, .fence = fence, .action = .release };
    if (!try command.alreadyReleased(txn)) {
        if (try dag.SourceFence.read(txn)) |active| {
            if (std.meta.eql(active, fence)) return .fenced;
        }
        return .unbound;
    }
    const receiver = publication.manifests[0].cut.receiver;
    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();
    const scratch = arena.allocator();
    const ordered = (try load(scratch, txn)) orelse return error.GraphConstraintNotReady;
    defer ordered.deinit();
    try requireDagHandoffCatalog(scratch, txn, ordered.value.command, namespace, publication, receiver);
    if (std.meta.eql(namespace, receiver)) {
        for (publication.manifests) |manifest| {
            const installation = try DagHandoff.Receiver.status(txn, manifest);
            if (!installation.activated or !std.meta.eql(installation.progress, manifest.final)) return error.GraphConstraintNotReady;
        }
    }
    return .{ .published = .{ .namespace = namespace, .fence = fence } };
}

/// Publish new authority bindings and the field-write projection in the
/// same replica transaction. The receiver also activates its staged ledgers.
pub fn stageDagAuthorityPublication(alloc: std.mem.Allocator, txn: anytype, command: @import("../../graph/dag_authority.zig").SourceFenceCommand) !void {
    const dag = @import("../../graph/dag_authority.zig");
    const publication = command.authority_handoff orelse return error.InvalidDagAuthority;
    try publication.validateSource(command.namespace, command.fence);
    if (try command.alreadyReleased(txn)) return;
    const current = (try dag.SourceFence.read(txn)) orelse return error.GraphConstraintNotReady;
    if (!std.meta.eql(current, command.fence)) return error.GraphConstraintAttemptConflict;
    const cut = publication.manifests[0].cut;
    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();
    const scratch = arena.allocator();

    const ordered = (try load(scratch, txn)) orelse return error.GraphConstraintNotReady;
    defer ordered.deinit();
    const catalog = ordered.value.command;
    try requireDagHandoffCatalog(scratch, txn, catalog, command.namespace, publication, cut.donor);

    if (std.meta.eql(command.namespace, cut.receiver)) {
        var enrollment = beginDagEnrollment(cut.transition, cut.donor, cut.receiver, cut.donor, publication.catalog_semantics);
        for (publication.manifests) |manifest| {
            try dag.AuthorityHandoff.Receiver.activate(scratch, txn, manifest);
            enrollment.update(&manifest.cut.domain);
        }
        try txn.put(&dagReceiverQualificationKey(cut.transition), &enrollment.finalResult());
    }
    try rebindDagAuthority(scratch, txn, catalog, command.namespace, cut.donor, cut.receiver);
    try command.stageRelease(txn);
}

/// Both online publication and ordered range installation have checked
/// their own fences before changing the exact producer generations.
pub fn rebindDagAuthority(scratch: std.mem.Allocator, txn: anytype, catalog: Command, namespace: [24]u8, donor: [24]u8, receiver: [24]u8) !void {
    if (!std.meta.eql(catalog.namespace, namespace)) return error.GraphConstraintOwnerChanged;
    const BindingRecord = @import("artifact_publication.zig").LocalDagBinding;
    var indexes = try @import("artifact_catalog_view.zig").Iterator.init(catalog.catalogs.indexes);
    while (try indexes.next()) |index| {
        if (index.kind != 3) continue;
        const bound = (try BindingRecord.readForProducer(scratch, txn, namespace, index.name, index.generation)) orelse continue;
        defer bound.deinit();
        if (std.meta.eql(bound.value.authorityKey(namespace), donor)) {
            try bound.value.rebindAuthority(scratch, txn, namespace, index.name, index.generation, donor, receiver);
        }
    }
    try @import("dag_graph_effects.zig").stageFieldPlan(scratch, txn, namespace, catalog.catalogs.indexes);
}

pub fn stageDagHandoffImport(alloc: std.mem.Allocator, txn: anytype, command: @import("../../graph/dag_authority.zig").SourceFenceCommand) !void {
    const dag = @import("../../graph/dag_authority.zig");
    const import = command.handoff_import orelse return error.InvalidDagAuthority;
    if (try command.alreadyReleased(txn)) return;
    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();
    const scratch = arena.allocator();
    try requireDagHandoffReceiverCut(scratch, txn, import);
    const ordered = (try load(scratch, txn)) orelse return error.GraphConstraintNotReady;
    defer ordered.deinit();
    try requireDagHandoffCatalog(scratch, txn, ordered.value.command, command.namespace, import.publication, import.publication.manifests[0].cut.donor);
    if (import.step == .begin) {
        try @import("../transactions.zig").TxnManager.stageDagSourceFence(txn, command.fence);
    } else {
        const fence = (try dag.SourceFence.read(txn)) orelse return error.GraphConstraintNotReady;
        if (!std.meta.eql(fence, command.fence)) return error.GraphConstraintAttemptConflict;
    }
    try stageDagLedger(scratch, txn, import, false);
}

pub fn stageDagLedger(scratch: std.mem.Allocator, txn: anytype, import: DagHandoff.Import, comptime timeline: bool) !void {
    switch (import.step) {
        .begin => {
            for (import.publication.manifests) |manifest| {
                if (timeline)
                    try DagHandoff.Receiver.beginTimeline(scratch, txn, manifest)
                else
                    _ = try DagHandoff.Receiver.begin(scratch, txn, manifest);
            }
        },
        .page => |page| {
            _ = try DagHandoff.Receiver.stage(scratch, txn, import.publication.manifests[page.domain_index], page.expected, page.rows);
        },
        .skip => |skip| {
            try DagHandoff.Receiver.skipExportRows(txn, import.publication.manifests[skip.domain_index], skip.expected, skip.cursor);
        },
        .fragment => |fragment| {
            try DagHandoff.Receiver.stageChunk(scratch, txn, import.publication.manifests[fragment.domain_index], fragment.expected, fragment.chunk);
        },
    }
}

pub fn requireDagHandoffReceiverCut(scratch: std.mem.Allocator, txn: anytype, import: DagHandoff.Import) !void {
    const pages = @import("merge_page_contract.zig");
    const merge = @import("merge_state.zig");
    const cut = import.publication.manifests[0].cut;
    const raw = txn.get(pages.key) catch |err| if (err == error.NotFound) return error.GraphConstraintNotReady else return err;
    const parsed = try pages.decode(scratch, raw);
    defer parsed.deinit();
    const progress = parsed.value;
    const namespaceBytes = @import("online_source_contract.zig").namespaceBytes;
    const catalog = progress.source.artifact_catalog orelse return error.GraphConstraintRevisionChanged;
    if (progress.phase != .complete or progress.transition_id != cut.transition or
        !std.meta.eql(namespaceBytes(progress.source.namespace), cut.donor) or
        !std.meta.eql(namespaceBytes(progress.receiver_namespace), cut.receiver) or
        !std.meta.eql(progress.final_cut_digest, import.final_cut_digest) or
        !std.meta.eql(catalog.semantic_digest, import.publication.catalog_semantics))
        return error.GraphConstraintRevisionChanged;
    const state_raw = txn.get(merge.key) catch |err| if (err == error.NotFound) return error.GraphConstraintNotReady else return err;
    var state = try merge.decodeAlloc(scratch, state_raw);
    defer state.deinit(scratch);
    if (state.phase != .finalized or !state.bootstrap_complete or state.transition_id != progress.transition_id or
        state.donor_group_id != progress.donor_group_id or state.receiver_group_id != progress.receiver_group_id or
        state.bootstrap_applied_index != progress.final_applied_index or !std.meta.eql(state.copy_attempt, progress.attempt))
        return error.GraphConstraintRevisionChanged;
}

pub const ActiveDagDomain = struct {
    id: [32]u8,
    source_group: ?u64 = null,
    owner_epoch: u64,
    revision: u64,
};

pub const BoundDagDomain = struct {
    id: [32]u8,
    authority_namespace: [24]u8,
    source_group: ?u64 = null,

    pub fn local(self: @This(), namespace: [24]u8) bool {
        return std.meta.eql(self.authority_namespace, @import("../../graph/dag_authority.zig").SourceIdentity.key(namespace, self.source_group));
    }
};

/// Resolve domains from the current producer generations and their durable
/// bindings. Catalog refreshes need not repeat the activation certificates.
pub fn boundDagDomains(scratch: std.mem.Allocator, txn: anytype, namespace: [24]u8) ![]BoundDagDomain {
    const binding = @import("artifact_publication.zig").LocalDagBinding;
    if (!try binding.hasBindings(txn)) return &.{};
    const ordered = (try load(scratch, txn)) orelse return error.GraphConstraintNotReady;
    defer ordered.deinit();
    if (!std.mem.eql(u8, &ordered.value.command.namespace, &namespace)) return error.GraphConstraintRevisionChanged;

    if (ordered.value.command.catalogs.indexes.len == 0) return &.{};
    var result: std.ArrayList(BoundDagDomain) = .empty;
    errdefer result.deinit(scratch);
    const dag = @import("../../graph/dag_authority.zig");
    var indexes = try @import("artifact_catalog_view.zig").Iterator.init(ordered.value.command.catalogs.indexes);
    while (try indexes.next()) |index| {
        if (index.kind != 3) continue;
        const producer = (try binding.readForProducer(scratch, txn, namespace, index.name, index.generation)) orelse continue;
        defer producer.deinit();
        if (result.items.len != 0 and producer.value.source_group != result.items[0].source_group) return error.GraphConstraintOwnerChanged;
        const authority_namespace = producer.value.authorityKey(namespace);
        for (producer.value.edge_types) |edge_type| {
            if (result.items.len == 64) return error.GraphConstraintCapacity;
            const id = try dag.domain(producer.value.table_identity, index.generation, index.name, edge_type);
            try result.append(scratch, .{ .id = id, .authority_namespace = authority_namespace, .source_group = producer.value.source_group });
        }
    }
    stable_sort.sort(BoundDagDomain, result.items, {}, struct {
        fn less(_: void, left: BoundDagDomain, right: BoundDagDomain) bool {
            return std.mem.order(u8, &left.id, &right.id) == .lt;
        }
    }.less);
    for (result.items, 0..) |entry, index| {
        if (index != 0 and std.mem.eql(u8, &result.items[index - 1].id, &entry.id)) return error.InvalidDagAuthority;
    }
    return result.toOwnedSlice(scratch);
}

/// Capture only the installed producer generations. A split inherits the
/// parent's ledger, including edges whose source will move to the child.
/// The response borrows the caller's control-read arena.
pub fn splitDagBindings(scratch: std.mem.Allocator, txn: anytype, namespace: [24]u8) !@import("../../graph/dag_authority.zig").SourceFenceCommand.RemoteBindings {
    const dag = @import("../../graph/dag_authority.zig");
    const binding = @import("artifact_publication.zig").LocalDagBinding;
    if (try dag.SourceFence.read(txn) != null or try dag.ActivationJobUpdate.hasPending(txn)) return error.GraphConstraintBusy;
    const ordered = (try load(scratch, txn)) orelse return error.GraphConstraintNotReady;
    const command = ordered.value.command;
    if (!std.meta.eql(command.namespace, namespace) or !command.binding.supportsProducerWitnesses())
        return error.GraphConstraintRevisionChanged;
    try checkDagCatalog(scratch, txn, command, &.{}, false);
    var producers: std.ArrayList(dag.SourceFenceCommand.Producer) = .empty;
    var owner: ?[24]u8 = null;
    var group: ?u64 = null;
    var indexes = try @import("artifact_catalog_view.zig").Iterator.init(command.catalogs.indexes);
    while (try indexes.next()) |index| {
        if (index.kind != 3) continue;
        const installed = (try binding.readForProducer(scratch, txn, namespace, index.name, index.generation)) orelse continue;
        const held = installed.value;
        const authority = held.authorityKey(namespace);
        if (owner) |expected| {
            if (group != held.source_group or !std.meta.eql(expected, authority)) return error.GraphConstraintOwnerChanged;
        }
        if (producers.items.len == 64) return error.GraphConstraintCapacity;
        owner = authority;
        group = held.source_group;
        try producers.append(scratch, .{
            .name = index.name,
            .generation = index.generation,
            .config_json = try command.catalogs.graphConfig(index.name, index.generation),
            .table_identity = held.table_identity,
            .edge_types = held.edge_types,
            .fields = held.fields,
        });
    }
    return .{ .authority_namespace = owner orelse return error.GraphConstraintNotReady, .producers = producers.items, .source_group = group };
}

/// The sealed split keeps the original physical source and its authority.
/// Require an installed, stable roster before narrowing the parent. The
/// paired child checks its private copy against the same transition cut.
pub fn requireSplitDagSource(alloc: std.mem.Allocator, txn: anytype, namespace: [24]u8, marker: @import("range_state.zig").SplitBootstrapMarker) !void {
    if (!try requiresDagCohort(alloc, txn)) return;
    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();
    const roster = try splitDagBindings(arena.allocator(), txn, namespace);
    if (roster.source_group != @import("../../graph/dag_authority.zig").SourceIdentity.override(namespace, marker.source_group_id) or
        std.mem.readInt(u64, roster.authority_namespace[8..16], .big) == marker.destination_group_id)
        return error.GraphConstraintOwnerChanged;
}

/// Install the copied producer declarations and remote bindings in the
/// same transaction as the successor visibility proof. No ledger or vote
/// is copied. Delta replay may advance the marker beyond the baseline.
pub fn installSplitDag(alloc: std.mem.Allocator, txn: anytype, identity: @import("doc_identity_namespace.zig").Namespace, expected: @import("range_state.zig").SplitBootstrapMarker, sequence: u64, applied: u64) !bool {
    const ranges = @import("range_state.zig");
    const scope = @import("types.zig").SplitReplicationContext;
    const raw = (try ranges.pendingSplitDag(txn)) orelse return false;
    if (raw.len > scope.max_dag_bytes) return error.GraphConstraintCapacity;
    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();
    const scratch = arena.allocator();
    const held = try @import("antfly-json").records.parseFromSliceLeaky(scope, scratch, raw, .{ .allocate = .alloc_always });
    if (!held.identity_namespace.eql(identity) or held.sequence > sequence or !expected.bootstrap_complete) return error.StaleSplitBootstrap;
    try held.validateDagCheckpoint(.{
        .kind = .destination_complete,
        .transition_id = expected.transition_id,
        .attempt_epoch = expected.attempt_epoch,
        .source_group_id = expected.source_group_id,
        .destination_group_id = expected.destination_group_id,
        .delta_sequence = held.sequence,
    });
    const roster = held.dag_bindings orelse return error.ConflictingSplitTransition;
    const binding = @import("artifact_publication.zig").LocalDagBinding;
    if (try binding.hasBindings(txn)) return error.GraphConstraintAttemptConflict;
    const doc_identity = @import("doc_identity.zig");
    if (try doc_identity.loadNamespaceTxn(txn)) |prior| {
        if (!prior.eql(identity)) return error.IdentityNamespaceMismatch;
    } else try doc_identity.writeNamespaceTxn(txn, identity);
    const namespace = @import("online_source_contract.zig").namespaceBytes(identity);
    try stageDagReaderFloor(scratch, txn);
    for (roster.producers) |producer| {
        try requireScanGeneration(scratch, txn, namespace, producer.name, producer.generation);
        const installed_binding: binding = .{
            .table_identity = producer.table_identity,
            .edge_types = producer.edge_types,
            .fields = producer.fields,
            .authority_namespace = roster.authority_namespace,
            .source_group = roster.source_group,
        };
        try installed_binding.stageSplitSource(alloc, txn, namespace, producer.name, producer.generation, expected);
    }
    try stageRemoteDagCatalog(scratch, txn, namespace, roster.producers, applied);
    try ranges.finishSplitDag(txn, expected);
    return true;
}

/// Membership of an activated cohort whose cycle authority survives a merge.
/// The same digest is derived independently by the donor and receiver.
/// Graph decisions may advance while the merge copies rows, so the digest
/// binds domain incarnations and definitions rather than decision revisions.
pub const DagMergeEnrollment = struct {
    authority_namespace: [24]u8,
    domain_count: u8,
    digest: [32]u8,

    pub fn authority(self: DagMergeEnrollment) @import("doc_identity_namespace.zig").Namespace {
        return .{
            .table_id = std.mem.readInt(u64, self.authority_namespace[0..8], .big),
            .shard_id = std.mem.readInt(u64, self.authority_namespace[8..16], .big),
            .range_id = std.mem.readInt(u64, self.authority_namespace[16..24], .big),
        };
    }

    pub fn survives(self: DagMergeEnrollment, donor: @import("doc_identity_namespace.zig").Namespace, receiver: @import("doc_identity_namespace.zig").Namespace) bool {
        const owner = self.authority();
        return self.valid() and owner.table_id == donor.table_id and owner.table_id == receiver.table_id and
            owner.shard_id != donor.shard_id and (owner.shard_id != receiver.shard_id or owner.eql(receiver));
    }

    pub fn matchesMerge(self: DagMergeEnrollment, donor: @import("doc_identity_namespace.zig").Namespace, receiver: @import("doc_identity_namespace.zig").Namespace) bool {
        return self.survives(donor, receiver) or
            (self.valid() and self.authority().eql(donor) and donor.table_id == receiver.table_id and donor.shard_id != receiver.shard_id);
    }

    pub fn valid(self: DagMergeEnrollment) bool {
        return self.domain_count > 0 and self.domain_count <= 64 and
            !std.mem.allEqual(u8, &self.digest, 0) and
            !std.mem.allEqual(u8, self.authority_namespace[0..8], 0) and
            !std.mem.allEqual(u8, self.authority_namespace[8..16], 0) and
            !std.mem.allEqual(u8, self.authority_namespace[16..24], 0);
    }
};

/// Speculative reconciliation checks the ordered authority. Discovery and
/// apply also require the follower-local materialization to have caught up.
pub const DagMergeCatalogCheck = enum { materialized, ordered };

/// Read one immutable owner transaction. Missing, partially activated or
/// pending source bindings cannot certify an authority. A donor-owned
/// enrollment preserves the old owner until the ordered ledger handoff.
pub fn dagMergeEnrollment(alloc: std.mem.Allocator, txn: anytype, namespace: [24]u8, scope: @import("online_source_contract.zig").Scope, check: DagMergeCatalogCheck) !?DagMergeEnrollment {
    const contract = @import("online_source_contract.zig");
    const donor = scope.namespace();
    const receiver = contract.namespaceBytes(scope.receiver_namespace);
    if (scope.authority != .raft or scope.fence.role != .merge_source or scope.fence.transition_id == 0 or
        std.mem.eql(u8, &donor, &receiver) or
        (!std.mem.eql(u8, &namespace, &donor) and !std.mem.eql(u8, &namespace, &receiver))) return error.InvalidOnlineSourceCommand;
    return dagMergeEnrollmentForTransition(alloc, txn, namespace, scope.fence.transition_id, donor, receiver, check);
}

pub fn dagMergeEnrollmentForTransition(alloc: std.mem.Allocator, txn: anytype, namespace: [24]u8, transition_id: u64, donor: [24]u8, receiver: [24]u8, check: DagMergeCatalogCheck) !?DagMergeEnrollment {
    const source = try dagMergeSourceForTransition(alloc, txn, namespace, transition_id, donor, receiver, check) orelse return null;
    // The older online copy contract has no physical producer identity.
    if (!std.meta.eql(source.key, namespace)) return error.GraphConstraintOwnerChanged;
    return source.enrollment;
}

pub const DagMergeSource = struct {
    key: [24]u8,
    enrollment: DagMergeEnrollment,
};

pub fn dagMergeSourceForTransition(alloc: std.mem.Allocator, txn: anytype, namespace: [24]u8, transition_id: u64, donor: [24]u8, receiver: [24]u8, check: DagMergeCatalogCheck) !?DagMergeSource {
    if (!try @import("artifact_publication.zig").LocalDagBinding.hasBindings(txn)) return null;
    const dag = @import("../../graph/dag_authority.zig");
    if (try dag.SourceFence.read(txn) != null or try dag.ActivationJobUpdate.hasPending(txn)) return error.GraphConstraintBusy;
    if (check == .materialized and try awaitingDagProjection(txn)) return error.ArtifactCatalogDrift;
    const ordered = (try load(alloc, txn)) orelse return error.GraphConstraintNotReady;
    defer ordered.deinit();
    const command = ordered.value.command;
    if (!std.mem.eql(u8, &namespace, &command.namespace)) return error.GraphConstraintRevisionChanged;

    // Check every declaration, including generations that currently have no
    // artifacts. Iterating only the present bindings could certify a partial
    // activation by silently skipping another declared edge type.
    try checkDagCatalog(alloc, txn, command, &.{}, false);
    const domains = try boundDagDomains(alloc, txn, namespace);
    defer if (domains.len != 0) alloc.free(domains);
    if (domains.len == 0) return null;
    if (check == .materialized) try requireReady(alloc, txn, namespace, command.binding);
    if (!command.binding.supportsProducerWitnesses()) return error.GraphConstraintNotReady;

    const owner = domains[0].authority_namespace;
    if (!std.mem.eql(u8, owner[0..8], donor[0..8]) or
        !std.mem.eql(u8, owner[0..8], receiver[0..8]) or
        (std.mem.eql(u8, owner[8..16], donor[8..16]) and !std.mem.eql(u8, &owner, &donor)) or
        (std.mem.eql(u8, owner[8..16], receiver[8..16]) and !std.mem.eql(u8, &owner, &receiver)))
        return error.GraphConstraintOwnerChanged;
    var hash = beginDagEnrollment(transition_id, donor, receiver, owner, command.binding.semantic_digest);
    for (domains) |domain| {
        if (!std.meta.eql(domain.authority_namespace, owner)) return error.GraphConstraintOwnerChanged;
        if (domain.local(namespace)) _ = try dag.Storage.requireActive(txn, domain.id);
        hash.update(&domain.id);
    }
    return .{
        .key = dag.SourceIdentity.key(namespace, domains[0].source_group),
        .enrollment = .{ .authority_namespace = owner, .domain_count = @intCast(domains.len), .digest = hash.finalResult() },
    };
}

fn beginDagEnrollment(transition_id: u64, donor: [24]u8, receiver: [24]u8, owner: [24]u8, semantics: [32]u8) std.crypto.hash.sha2.Sha256 {
    var hash = std.crypto.hash.sha2.Sha256.init(.{});
    const on_receiver = std.meta.eql(owner, receiver);
    hash.update(if (on_receiver) "antfly/dag-merge-enrollment/v1" else if (std.meta.eql(owner, donor))
        "antfly/dag-merge-enrollment/v3"
    else
        "antfly/dag-merge-enrollment/v2");
    var transition: [8]u8 = undefined;
    std.mem.writeInt(u64, &transition, transition_id, .big);
    hash.update(&transition);
    hash.update(&donor);
    hash.update(&receiver);
    if (!on_receiver) hash.update(&owner);
    hash.update(&semantics);
    return hash;
}

const dag_receiver_qualification_prefix = "\x00\x00__metadata__:dag-merge-receiver-qualified:";

fn dagReceiverQualificationKey(transition: u64) [dag_receiver_qualification_prefix.len + 8]u8 {
    var encoded: [8]u8 = undefined;
    std.mem.writeInt(u64, &encoded, transition, .big);
    return dag_receiver_qualification_prefix.* ++ encoded;
}

pub fn requireDagReceiverPublication(txn: anytype, transition_id: u64, expected: DagMergeEnrollment) !void {
    const saved = txn.get(&dagReceiverQualificationKey(transition_id)) catch |err|
        if (err == error.NotFound) return error.OnlineSourceScopeChanged else return err;
    if (!std.mem.eql(u8, saved, &expected.digest)) return error.OnlineSourceScopeChanged;
}

/// Independent historical imports cannot restore other roots at the same cut.
pub fn requiresDagCohort(alloc: std.mem.Allocator, txn: anytype) !bool {
    const dag = @import("../../graph/dag_authority.zig");
    // The authority installs the job before it acquires the first source
    // fence. Its pinned root roster is already recovery state at that cut.
    if (try dag.SourceFence.read(txn) != null or try dag.ActivationJobUpdate.hasPending(txn)) return true;
    if (!try @import("artifact_publication.zig").LocalDagBinding.hasBindings(txn)) return false;
    const namespace = (try @import("doc_identity.zig").loadNamespaceTxn(txn)) orelse return error.IdentityNamespaceMismatch;
    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();
    const domains = try boundDagDomains(arena.allocator(), txn, @import("online_source_contract.zig").namespaceBytes(namespace));
    return domains.len != 0;
}

pub fn activeDagDomains(scratch: std.mem.Allocator, txn: anytype, namespace: [24]u8) ![]ActiveDagDomain {
    const bindings = try boundDagDomains(scratch, txn, namespace);
    defer scratch.free(bindings);
    var result: std.ArrayList(ActiveDagDomain) = .empty;
    errdefer result.deinit(scratch);
    const dag = @import("../../graph/dag_authority.zig");
    for (bindings) |binding| {
        if (!binding.local(namespace)) continue;
        const state = try dag.Storage.requireActive(txn, binding.id);
        try result.append(scratch, .{ .id = binding.id, .source_group = binding.source_group, .owner_epoch = state.owner_epoch, .revision = state.revision });
    }
    return result.toOwnedSlice(scratch);
}

fn checkDagCatalog(alloc: std.mem.Allocator, txn: anytype, command: Command, activations: []const DagActivation, comptime install: bool) !void {
    if (command.catalogs.indexes.len == 0) {
        if (activations.len != 0) return error.InvalidArtifactCatalogCommand;
        return;
    }
    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();
    const publication = @import("artifact_publication.zig");
    const indexes = try @import("catalog/index_manager.zig").deserializeCatalog(arena.allocator(), command.catalogs.indexes);
    if (install) for (activations) |activation| {
        const index = for (indexes) |index| {
            if (std.mem.eql(u8, index.name, activation.index_name)) break index;
        } else return error.InvalidArtifactCatalogCommand;
        if (index.kind != .graph) return error.InvalidArtifactCatalogCommand;
        const producer = dagProducer(command, index.name, index.coverage_generation);
        publication.LocalDagBinding.stageForSource(alloc, txn, producer, activation.table_identity, index.config_json, activation.proofs, activation.source_group) catch |err| switch (err) {
            error.InvalidIndexConfig,
            error.InvalidDagDomain,
            error.InvalidDagMutation,
            error.GraphConstraintNotReady,
            error.GraphConstraintOwnerChanged,
            error.GraphConstraintRevisionChanged,
            error.GraphConstraintAttemptConflict,
            error.GraphConstraintCapacity,
            error.NotFound,
            => return error.InvalidArtifactCatalogCommand,
            else => return err,
        };
    };
    for (indexes) |index| {
        if (index.kind != .graph) continue;
        publication.LocalDagBinding.requireDeclared(alloc, txn, dagProducer(command, index.name, index.coverage_generation), index.config_json) catch |err| switch (err) {
            error.GraphConstraintNotReady, error.InvalidDagDomain, error.InvalidIndexConfig => return error.InvalidArtifactCatalogCommand,
            else => return err,
        };
    }
}

fn dagProducer(command: Command, name: []const u8, generation: u64) @import("artifact_publication.zig").Command {
    return .{
        .producer_kind = .graph,
        .namespace = command.namespace,
        .authority_epoch = command.binding.epoch,
        .catalog_digest = command.binding.digest,
        .producer_name = name,
        .producer_generation = generation,
        .sources = &.{},
        .mutations = &.{},
        .publication_digest = @splat(0),
    };
}

pub fn prepareOrdered(alloc: std.mem.Allocator, txn: anytype, command: Command, applied_index: u64) !?[]u8 {
    try command.validate();
    if (applied_index == 0) return error.InvalidArtifactCatalogCommand;
    const old = try load(alloc, txn);
    defer if (old) |value| value.deinit();
    if (old) |value| {
        if (!std.mem.eql(u8, &value.value.command.namespace, &command.namespace)) return error.ArtifactCatalogScopeChanged;
        if (std.meta.eql(value.value.command.binding, command.binding)) {
            if (command.dag_activations) |activations| {
                const previous = value.value.command.dag_activations orelse return error.ArtifactCatalogEpochChanged;
                if (!activationPlansEqual(previous, activations)) return error.ArtifactCatalogEpochChanged;
            }
            return null;
        }
        if (!std.meta.eql(command.previous, @as(?Binding, value.value.command.binding)) or applied_index <= value.value.applied_index)
            return error.ArtifactCatalogEpochChanged;
    } else if (command.previous != null) return error.ArtifactCatalogEpochChanged;
    if (command.dag_activations == null) try checkDagCatalog(alloc, txn, command, &.{}, false);
    return try std.json.Stringify.valueAlloc(alloc, Ordered{ .command = command, .applied_index = applied_index }, .{});
}
pub fn status(alloc: std.mem.Allocator, txn: anytype, namespace: [24]u8) !Status {
    const current = try local(txn);
    const ordered = try load(alloc, txn);
    defer if (ordered) |value| value.deinit();
    const value = ordered orelse return .{ .ordered = null, .applied_index = 0, .local = current, .ready = false };
    return .{ .ordered = value.value.command.binding, .applied_index = value.value.applied_index, .local = current, .ready = std.mem.eql(u8, &value.value.command.namespace, &namespace) and std.mem.eql(u8, &value.value.command.binding.digest, &current.digest) };
}
/// Check the producer again when its queued control reaches proposal admission.
/// A newer physical plan can be installed before its ordered declaration.
/// Do not put an old census ahead of the command needed to close that gap.
/// This read-only check never decides an already ordered command.
pub fn preflightPlanAuthority(txn: anytype, namespace: [24]u8, expected: @import("artifact_publication.zig").Authority) !void {
    if (!std.meta.eql(expected.namespace, namespace)) return error.IdentityNamespaceMismatch;
    const active = (try @import("artifact_publication.zig").authority(txn)) orelse return error.ArtifactCatalogDrift;
    if (!std.meta.eql(expected, active)) return error.ArtifactCatalogDrift;
    const digest = if (try publicationIdentity(txn)) |seal| seal.digest else (try catalogs(txn)).digest();
    if (!std.meta.eql(digest, expected.catalog_digest)) return error.ArtifactCatalogDrift;
}

/// Only a producer may defer while the sealed local materialization and
/// ordered declaration converge. Never use this as a readiness or apply proof.
pub fn producerCatalogPending(alloc: std.mem.Allocator, txn: anytype, active: @import("artifact_publication.zig").Authority, plan: anytype) !bool {
    const seal = (try publicationIdentity(txn)) orelse return false;
    if (std.meta.eql(seal.digest, active.catalog_digest)) return false;
    const materialized = try catalogs(txn);
    if (!std.meta.eql(materialized.digest(), seal.digest) or !plan.matchesArtifactInventory(materialized)) return false;
    const ordered = (try load(alloc, txn)) orelse return false;
    defer ordered.deinit();
    const command = ordered.value.command;
    return std.meta.eql(command.namespace, active.namespace) and command.binding.epoch == active.epoch and
        std.meta.eql(command.binding.digest, active.catalog_digest);
}

pub fn requireReady(alloc: std.mem.Allocator, txn: anytype, namespace: [24]u8, expected: Binding) !void {
    const observed = try status(alloc, txn, namespace);
    if (!observed.ready or !std.meta.eql(observed.ordered, @as(?Binding, expected))) return error.ArtifactCatalogDrift;
}

pub fn requireCompatibleReady(alloc: std.mem.Allocator, txn: anytype, namespace: [24]u8, expected: Binding) !void {
    const observed = try status(alloc, txn, namespace);
    if (!observed.ready or observed.ordered == null or !expected.valid() or !observed.ordered.?.valid() or observed.ordered.?.effect_protocol != expected.effect_protocol) return error.ArtifactCatalogDrift;
    if (observed.ordered.?.compatible(expected)) return;
    // An existing ordered command may carry the pre-policy digest. Validate
    // against its exact current catalogs rather than accepting an arbitrary
    // mismatched digest or rewriting immutable proof bytes.
    if (!(try (try catalogs(txn)).matchesSemanticDigest(alloc, expected.semantic_digest))) return error.ArtifactCatalogDrift;
}

/// A new owner must establish its own ordering. Copying a source's seal into a
/// split or restore target would incorrectly inherit that source's Raft cut.
pub fn invalidateOrdered(txn: anytype) !void {
    txn.delete(ordered_key) catch |err| switch (err) {
        error.NotFound => {},
        else => return err,
    };
    txn.delete("__metadata__:artifact_reconcile_intent") catch |err| switch (err) {
        error.NotFound => {},
        else => return err,
    };
    txn.delete("__metadata__:artifact_reconcile_resolver_cursor") catch |err| switch (err) {
        error.NotFound => {},
        else => return err,
    };
}

const TestTxn = struct {
    values: std.StringHashMap([]u8),
    fn init() TestTxn {
        return .{ .values = std.StringHashMap([]u8).init(std.testing.allocator) };
    }
    pub fn deinit(self: *TestTxn) void {
        var it = self.values.iterator();
        while (it.next()) |entry| {
            std.testing.allocator.free(entry.key_ptr.*);
            std.testing.allocator.free(entry.value_ptr.*);
        }
        self.values.deinit();
    }
    pub fn get(self: *TestTxn, key: []const u8) anyerror![]const u8 {
        return self.values.get(key) orelse error.NotFound;
    }
    pub fn put(self: *TestTxn, key: []const u8, value: []const u8) !void {
        const copy = try std.testing.allocator.dupe(u8, value);
        errdefer std.testing.allocator.free(copy);
        if (self.values.getPtr(key)) |old| {
            std.testing.allocator.free(old.*);
            old.* = copy;
        } else {
            const owned_key = try std.testing.allocator.dupe(u8, key);
            errdefer std.testing.allocator.free(owned_key);
            try self.values.put(owned_key, copy);
        }
    }
    pub fn delete(self: *TestTxn, key: []const u8) anyerror!void {
        const old = self.values.fetchRemove(key) orelse return error.NotFound;
        std.testing.allocator.free(old.key);
        std.testing.allocator.free(old.value);
    }
    pub fn openPhysicalCursorAdapter(self: *TestTxn) !Cursor {
        return .{ .txn = self };
    }
    const Cursor = struct {
        txn: *TestTxn,
        const Item = struct { key: []const u8, value: []const u8 };
        pub fn seekAtOrAfter(self: *Cursor, key: []const u8) !?Item {
            var found: ?Item = null;
            var it = self.txn.values.iterator();
            while (it.next()) |entry| {
                const candidate = entry.key_ptr.*;
                if (std.mem.order(u8, candidate, key) == .lt) continue;
                if (found) |previous| if (std.mem.order(u8, candidate, previous.key) != .lt) continue;
                found = .{ .key = candidate, .value = entry.value_ptr.* };
            }
            return found;
        }
        pub fn close(_: *Cursor) void {}
    };
};

test "ordered artifact inventory semantic compatibility ignores history order and owner generations" {
    const alloc = std.testing.allocator;
    const empty: Catalogs = .{};
    const historical: Catalogs = .{ .indexes = "AIDX\x02\x00\x00\x00\x00\x00\x00\x00", .enrichments = " [ ] ", .resolvers = "[]" };
    try std.testing.expectEqual(try empty.semanticDigest(alloc), try historical.semanticDigest(alloc));
    const header = "AIDX\x02\x00\x00\x00\x02\x00\x00\x00";
    const a = "\x01\x00\x00\x00a\x00\x02\x00\x00\x00{}";
    const b = "\x01\x00\x00\x00b\x00\x02\x00\x00\x00{}";
    const one = "\x01\x00\x00\x00\x00\x00\x00\x00";
    const two = "\x02\x00\x00\x00\x00\x00\x00\x00";
    const first: Catalogs = .{ .indexes = header ++ a ++ one ++ b ++ two };
    const second: Catalogs = .{ .indexes = header ++ b ++ one ++ a ++ two, .enrichments = "[]" };
    const left: Binding = .{ .epoch = 1, .digest = first.digest(), .semantic_digest = try first.semanticDigest(alloc) };
    const right: Binding = .{ .epoch = 9, .digest = second.digest(), .semantic_digest = try second.semanticDigest(alloc) };
    try std.testing.expect(!std.mem.eql(u8, &left.digest, &right.digest));
    try std.testing.expect(left.compatible(right));
    const json_prefix = "AIDX\x02\x00\x00\x00\x01\x00\x00\x00\x01\x00\x00\x00a\x00\x0d\x00\x00\x00";
    const json_left: Catalogs = .{ .indexes = json_prefix ++ "{\"a\":1,\"b\":2}" ++ one };
    const json_right: Catalogs = .{ .indexes = json_prefix ++ "{\"b\":2,\"a\":1}" ++ two };
    const json_changed: Catalogs = .{ .indexes = json_prefix ++ "{\"b\":3,\"a\":1}" ++ two };
    try std.testing.expectEqual(try json_left.semanticDigest(alloc), try json_right.semanticDigest(alloc));
    try std.testing.expect(!std.mem.eql(u8, &try json_left.semanticDigest(alloc), &try json_changed.semanticDigest(alloc)));
    const changed: Catalogs = .{ .indexes = header ++ a ++ one ++ a ++ two };
    try std.testing.expectError(error.InvalidArtifactCatalogCommand, changed.semanticDigest(alloc));
    const renamed: Catalogs = .{ .indexes = header ++ a ++ one ++ "\x01\x00\x00\x00c\x00\x02\x00\x00\x00{}" ++ two };
    try std.testing.expect(!std.mem.eql(u8, &left.semantic_digest, &try renamed.semanticDigest(alloc)));
    var forged: Command = .{ .namespace = @splat(1), .binding = left, .catalogs = first };
    forged.binding.semantic_digest[0] ^= 1;
    try std.testing.expectError(error.InvalidArtifactCatalogCommand, forged.validate());
}

test "ordered artifact inventory rejects queued plan commands across catalog changes" {
    const publication = @import("artifact_publication.zig");
    var txn = TestTxn.init();
    defer txn.deinit();
    const namespace: [24]u8 = @splat(7);
    var command: publication.Command = .{
        .mode = .activate,
        .namespace = namespace,
        .authority_epoch = 3,
        .catalog_digest = (try catalogs(&txn)).digest(),
        .producer_name = "semantic",
        .producer_generation = 1,
        .sources = &.{},
        .mutations = &.{},
        .publication_digest = @splat(0),
    };
    try publication.stageAuthority(&txn, command);
    command.mode = .census;
    try preflightPlanAuthority(&txn, namespace, command.planAuthority());
    try std.testing.expect(try publicationIdentity(&txn) == null);
    try refresh(&txn);
    try preflightPlanAuthority(&txn, namespace, command.planAuthority());
    try std.testing.expectError(error.IdentityNamespaceMismatch, preflightPlanAuthority(&txn, @splat(9), command.planAuthority()));
    command.authority_epoch -= 1;
    try std.testing.expectError(error.ArtifactCatalogDrift, preflightPlanAuthority(&txn, namespace, command.planAuthority()));
    command.authority_epoch += 1;
    try txn.put(enrichment_key, "[]");
    try refresh(&txn);
    inline for (.{ .census, .complete_streams, .reconcile_units }) |mode| {
        command.mode = mode;
        try std.testing.expect(command.requiresLocalPlan());
        try std.testing.expectError(error.ArtifactCatalogDrift, preflightPlanAuthority(&txn, namespace, command.planAuthority()));
    }
    command.mode = .activate;
    try std.testing.expect(!command.requiresLocalPlan());
}

test "ordered artifact inventory defers producers only for a sealed local plan awaiting convergence" {
    const Plan = struct {
        expected: [32]u8,
        pub fn matchesArtifactInventory(self: @This(), materialized: Catalogs) bool {
            return std.meta.eql(self.expected, materialized.digest());
        }
    };
    const a = std.testing.allocator;
    var txn = TestTxn.init();
    defer txn.deinit();
    const declared: Catalogs = .{};
    const command: Command = .{ .namespace = @splat(1), .binding = .{ .epoch = 1, .digest = declared.digest(), .semantic_digest = try declared.semanticDigest(a) }, .catalogs = declared };
    try stageOrdered(a, &txn, command, 7);
    const active: @import("artifact_publication.zig").Authority = .{ .namespace = command.namespace, .epoch = 1, .catalog_digest = command.binding.digest };
    try txn.put(enrichment_key, "[]");
    const plan = Plan{ .expected = (try catalogs(&txn)).digest() };
    try std.testing.expect(!try producerCatalogPending(a, &txn, active, plan));
    try refresh(&txn);
    try std.testing.expect(try producerCatalogPending(a, &txn, active, plan));
    try std.testing.expectError(error.ArtifactCatalogDrift, requireReady(a, &txn, command.namespace, command.binding));
    try std.testing.expect(!try producerCatalogPending(a, &txn, active, Plan{ .expected = declared.digest() }));
    var wrong = active;
    wrong.namespace[0] ^= 1;
    try std.testing.expect(!try producerCatalogPending(a, &txn, wrong, plan));
    wrong = active;
    wrong.epoch += 1;
    try std.testing.expect(!try producerCatalogPending(a, &txn, wrong, plan));
    wrong = active;
    wrong.catalog_digest[0] ^= 1;
    try std.testing.expect(!try producerCatalogPending(a, &txn, wrong, plan));
    try txn.put(resolver_key, "[]");
    try std.testing.expect(!try producerCatalogPending(a, &txn, active, Plan{ .expected = (try catalogs(&txn)).digest() }));
    try txn.delete(resolver_key);
    try txn.delete(enrichment_key);
    try refresh(&txn);
    try std.testing.expect(!try producerCatalogPending(a, &txn, active, plan));
    try requireReady(a, &txn, command.namespace, command.binding);
}

test "ordered artifact inventory is deterministic despite local drift and recovers after reconciliation" {
    const alloc = std.testing.allocator;
    var leader = TestTxn.init();
    defer leader.deinit();
    var follower = TestTxn.init();
    defer follower.deinit();
    const expected: Catalogs = .{ .indexes = "AIDX\x02\x00\x00\x00\x00\x00\x00\x00", .resolvers = "[]", .enrichments = "[]" };
    const command: Command = .{ .namespace = @splat(1), .binding = .{ .epoch = 1, .digest = expected.digest(), .semantic_digest = try expected.semanticDigest(alloc) }, .catalogs = expected };
    try leader.put(index_key, expected.indexes);
    try leader.put(resolver_key, expected.resolvers);
    try leader.put(enrichment_key, expected.enrichments);
    try refresh(&leader);
    try follower.put(index_key, "different-local-index");
    try refresh(&follower);
    try stageOrdered(alloc, &leader, command, 7);
    try stageOrdered(alloc, &follower, command, 7);
    try std.testing.expectEqualSlices(u8, try leader.get(ordered_key), try follower.get(ordered_key));
    try requireReady(alloc, &leader, command.namespace, command.binding);
    try std.testing.expectError(error.ArtifactCatalogDrift, requireReady(alloc, &follower, command.namespace, command.binding));
    try follower.put(index_key, expected.indexes);
    try follower.put(resolver_key, expected.resolvers);
    try follower.put(enrichment_key, expected.enrichments);
    try refresh(&follower);
    try requireReady(alloc, &follower, command.namespace, command.binding);
    const restored = (try load(alloc, &follower)).?;
    defer restored.deinit();
    try std.testing.expectEqualSlices(u8, expected.indexes, restored.value.command.catalogs.indexes);
    try std.testing.expect(!(try status(alloc, &follower, @splat(2))).ready);
    try invalidateOrdered(&follower);
    try std.testing.expect(!(try status(alloc, &follower, command.namespace)).ready);
}

test "ordered artifact inventory covers every config generation and rejects stale ordering" {
    const alloc = std.testing.allocator;
    var txn = TestTxn.init();
    defer txn.deinit();
    const initial = try catalogs(&txn);
    const command: Command = .{ .namespace = @splat(1), .binding = .{ .epoch = 1, .digest = initial.digest(), .semantic_digest = try initial.semanticDigest(alloc) }, .catalogs = initial };
    try stageOrdered(alloc, &txn, command, 9);
    try stageOrdered(alloc, &txn, command, 9);
    inline for (.{ index_key, enrichment_key, resolver_key }) |key| {
        try txn.put(key, "config-or-generation-change");
        try refresh(&txn);
        try std.testing.expectError(error.ArtifactCatalogDrift, requireReady(alloc, &txn, command.namespace, command.binding));
        try txn.delete(key);
        try refresh(&txn);
    }
    var next = command;
    next.binding.epoch = 2;
    next.previous = command.binding;
    try std.testing.expectError(error.ArtifactCatalogEpochChanged, stageOrdered(alloc, &txn, next, 8));
    try stageOrdered(alloc, &txn, next, 10);
    try std.testing.expectError(error.ArtifactCatalogEpochChanged, stageOrdered(alloc, &txn, command, 11));
    try txn.put(index_key, "untracked-corruption");
    try std.testing.expectError(error.ArtifactCatalogDrift, local(&txn));
}

test "resolver curation semantic cache fences content generations and rollback without allocations" {
    var cache: SemanticDigestCache = .{};
    var old: Catalogs = .{ .resolvers = "[{\"name\":\"r\",\"config_generation\":1}]" };
    const first = try cache.get(std.testing.allocator, old);
    var empty: [0]u8 = .{};
    var bounded = std.heap.FixedBufferAllocator.init(&empty);
    try std.testing.expectEqualDeep(first, try cache.get(bounded.allocator(), old));
    var next = old;
    next.resolvers = "[{\"name\":\"r\",\"config_generation\":2}]";
    try std.testing.expectError(error.OutOfMemory, cache.get(bounded.allocator(), next));
    const second = try cache.get(std.testing.allocator, next);
    try std.testing.expect(!std.mem.eql(u8, &first, &second));
    try std.testing.expectEqualDeep(first, try cache.get(std.testing.allocator, old));
    old.resolvers = "[{\"name\":\"different\",\"config_generation\":1}]";
    try std.testing.expectError(error.OutOfMemory, cache.get(bounded.allocator(), old));
}

test "context-source asset enrichments require the execution identity protocol" {
    const alloc = std.testing.allocator;
    const producer_catalog = @import("catalog/enrichment_catalog.zig");
    const generator = "{\"type\":\"generator\",\"config\":{\"provider\":\"antfly\",\"model\":\"test-generator\"}}";
    const plain = try producer_catalog.serializeCatalog(alloc, &.{.{ .name = "brief", .kind = .asset, .source_field = "body", .content_type = "text/plain", .producer_json = generator }});
    defer alloc.free(plain);
    try std.testing.expectEqual(@as(u16, 15), try (Catalogs{ .enrichments = plain }).requiredEffectProtocol(alloc));
    try std.testing.expect(std.mem.indexOf(u8, plain, "seed_json") == null);
    const mapped = try producer_catalog.serializeCatalog(alloc, &.{.{ .name = "brief", .kind = .asset, .source_field = "body", .producer_json = generator, .seed_json = "{\"field\":\"legacy\"}" }});
    defer alloc.free(mapped);
    try std.testing.expectEqual(artifact_seed_protocol, try (Catalogs{ .enrichments = mapped }).requiredEffectProtocol(alloc));
    const with_context = try producer_catalog.serializeCatalog(alloc, &.{.{ .name = "brief", .kind = .asset, .source_field = "body", .content_type = "text/plain", .producer_json = generator, .context_sources_json = "{\"sources\":{}}" }});
    defer alloc.free(with_context);
    try std.testing.expectEqual(@as(u16, 17), try (Catalogs{ .enrichments = with_context }).requiredEffectProtocol(alloc));
}

test "content aware OCR requires a compatible catalog reader even for explicit false" {
    try std.testing.expectEqual(content_aware_ocr_protocol, try Catalogs.visualProtocol(std.testing.allocator,
        \\{"type":"document_extraction","config":{"ocr":{"content_aware":false}}}
    ));
}

test "content aware OCR rotations require capable replicas for the same producer" {
    const a = std.testing.allocator;
    const catalog = @import("catalog/enrichment_catalog.zig");
    const raw = try catalog.serializeCatalog(a, &.{.{
        .name = "literal",
        .kind = .asset,
        .source_field = "pdf",
        .producer_json = "{\"type\":\"document_extraction\",\"config\":{\"ocr\":{\"content_aware\":true}}}",
        .execution_json = "{\"ocr_reader_model\":\"owner/next@aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa\"}",
    }});
    defer a.free(raw);
    const cut = Catalogs{ .enrichments = raw };
    try std.testing.expectEqual(model_rotation_protocol, try cut.requiredEffectProtocol(a));
}
