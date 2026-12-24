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

//! Entity-resolution stage core (see zig/RESOLUTION.md).
//!
//! This is the transform the managed resolution worker runs per changed
//! extraction artifact: given the shard's configured resolvers and the bytes of
//! a changed extraction artifact, find the resolver that consumes it, build its
//! engine from the durable catalog config, resolve the mentions, and produce
//! the resolution artifact bytes. The worker that wraps this owns the store I/O
//! (reading the extraction artifact, persisting the resolution artifact through
//! a DerivedBatch) and candidate blocking; keeping the transform separate makes
//! it pure and unit-testable.

const std = @import("std");
const builtin = @import("builtin");
const AtomicU64 = @import("antfly_platform").atomic.Value(u64);
const resolver_lib = @import("antfly_resolver");
pub const replay_read_set = @import("replay_read_set.zig");
const matcher = @import("antfly_matcher");
const resolver_catalog = @import("catalog/resolver_catalog.zig");
const resolution_handoff = @import("resolution_handoff.zig");
const internal_keys = @import("../internal_keys.zig");
const relational_store = @import("relational/rows/store.zig");
const artifact_ids = @import("artifact_ids.zig");
const derived_types = @import("derived/derived_types.zig");
const change_journal_mod = @import("derived/change_journal.zig");
const replay_source_mod = @import("derived/replay_source.zig");
const enrichment_state = @import("enrichment/enrichment_state.zig");
const embedder_mod = @import("enrichment/embedder.zig");
const index_manager_mod = @import("catalog/index_manager.zig");
const backend_erased = @import("../backend_erased.zig");
const background_runtime_mod = @import("../background_runtime.zig");
const types = @import("types.zig");
const runtime_callbacks = @import("runtime_callbacks.zig");

const Allocator = std.mem.Allocator;
const Io = std.Io;

pub const ResolverConfig = resolver_catalog.ResolverConfig;
const SourceArtifactKind = resolver_catalog.ResolverSourceArtifactKind;

/// applied-sequence checkpoint scope; also used by the replay prune watermark
/// so resolution records survive until the worker consumes them.
pub const scope_name = "resolution";

const replay_progress_key = "\x00\x00__metadata__:resolution_replay_progress";
const ReplayProgress = struct {
    base_applied_sequence: u64,
    sequence: u64,
    next_key: usize,
};
const PendingReplayRecord = struct {
    sequence: u64,
    raw: []u8,
    decoded: change_journal_mod.DecodedRecord,

    fn deinit(self: *@This(), alloc: Allocator) void {
        self.decoded.deinit();
        alloc.free(self.raw);
    }
};

// One clock domain with DB wait deadlines; injectable for deterministic yield tests.
pub var test_replay_now_ns: ?*const fn () u64 = null;
fn replayNowNs() u64 {
    if (builtin.is_test) if (test_replay_now_ns) |now| return now();
    return @import("antfly_platform").time.monotonicNs();
}

fn loadReplayProgress(alloc: Allocator, store: *backend_erased.Store, applied: u64) !?ReplayProgress {
    var read = try store.beginRead();
    defer read.abort();
    const raw = read.get(replay_progress_key) catch |err| switch (err) {
        error.NotFound => return null,
        else => return err,
    };
    var parsed = try std.json.parseFromSlice(ReplayProgress, alloc, raw, .{});
    defer parsed.deinit();
    const progress = parsed.value;
    // Completion and cursor cleanup can straddle a crash. An older applied
    // cut is authoritative only until the enclosing record is acknowledged.
    if (progress.base_applied_sequence != applied or progress.sequence <= applied) return null;
    return progress;
}

pub const ArtifactWrite = struct {
    key: []const u8,
    value: []const u8,
};

/// One resolution-stage commit. Artifact mutations and their replay record are
/// one durability boundary; `target_hints` is null for hints inferred from the
/// batch and explicit for a narrower reconciliation such as graph-only replay.
pub const RecordWrite = struct {
    inputs: ?replay_read_set.View = null,
    /// Both phases derive from the same input view. Detached publication must
    /// admit them together so phase one's own writes cannot invalidate phase
    /// two. Each phase retains its replay hints and durable handoff semantics.
    graph_reconciliation: ?struct {
        keys: []const []const u8,
        writes: []const ArtifactWrite,
    } = null,
    batch: derived_types.DerivedBatch,
    artifact_writes: []const ArtifactWrite = &.{},
    artifact_deletes: []const []const u8 = &.{},
    target_hints: ?[]const change_journal_mod.TargetHint = null,
    /// Publish completion metadata only after the writer finishes the primary,
    /// split-delta, and HA handoff. The DB writer batches this metadata while
    /// it still owns the hot-standby mutation/fencing boundary.
    publish_resolution_handoff: bool = false,

    pub fn graphReconciliationWrite(self: RecordWrite) ?RecordWrite {
        const graph = self.graph_reconciliation orelse return null;
        return .{
            .inputs = self.inputs,
            .batch = .{ .changed_artifact_keys = graph.keys },
            .artifact_writes = graph.writes,
            .publish_resolution_handoff = graph.writes.len > 0,
            .target_hints = &.{.graph},
        };
    }
};

pub const DerivedRecordWriter = *const fn (ptr: *anyopaque, write: RecordWrite) anyerror!u64;

/// Source of candidate entities for blocking, abstracted over locality. The
/// storage worker calls this; a local source reads the worker's own store
/// (`localCandidateSource`), while the api layer implements a cross-shard source
/// over the cluster transport (topology lookup + group routing +
/// fetchGroupLookup / vector-worker). Unlike the in-store seam this works at the
/// logical entity-key level (the cross-shard impl decodes keys on each shard).
pub const CandidateSource = runtime_callbacks.CandidateSource;

pub const ResolutionOutput = struct {
    /// Name of the resolution artifact to write (borrows the matched config).
    resolution_artifact: []const u8,
    /// Serialized resolution artifact; owned by the caller.
    bytes: []u8,
};

/// Returns the first resolver whose `source_artifact` matches `artifact_name`,
/// or null. Production replay fans a source artifact out to every matching
/// resolver; this helper remains for single-output tests and compatibility
/// paths.
pub fn resolverForArtifact(
    resolvers: []const ResolverConfig,
    artifact_name: []const u8,
) ?*const ResolverConfig {
    return resolverForArtifactKind(resolvers, .asset, artifact_name);
}

pub fn resolverForArtifactKind(
    resolvers: []const ResolverConfig,
    source_artifact_kind: SourceArtifactKind,
    artifact_name: []const u8,
) ?*const ResolverConfig {
    for (resolvers) |*cfg| {
        if (resolverMatchesArtifact(cfg, source_artifact_kind, artifact_name)) return cfg;
    }
    return null;
}

pub fn resolverMatchesArtifact(cfg: *const ResolverConfig, source_artifact_kind: SourceArtifactKind, artifact_name: []const u8) bool {
    return cfg.source_artifact_kind.matches(source_artifact_kind) and std.mem.eql(u8, cfg.source_artifact, artifact_name);
}

fn resolverConsumesArtifact(resolvers: []const ResolverConfig, source_artifact_kind: SourceArtifactKind, artifact_name: []const u8) bool {
    return resolverForArtifactKind(resolvers, source_artifact_kind, artifact_name) != null;
}

/// Labels claimed by sibling resolvers on the same source artifact. A
/// catch-all resolver (empty `labels`) must skip these so each mention is
/// resolved exactly once while extraction labels stay open-vocabulary. Only
/// the returned outer slice is allocated (label strings are borrowed from the
/// sibling configs); free it with `gpa`. Labeled resolvers need no exclusions
/// (admission keeps sibling label sets disjoint), so this returns empty for
/// them without allocating.
pub fn siblingClaimedLabelsAlloc(
    gpa: std.mem.Allocator,
    resolvers: []const ResolverConfig,
    cfg: *const ResolverConfig,
) ![]const []const u8 {
    if (cfg.labels.len > 0) return &.{};
    var claimed = std.ArrayListUnmanaged([]const u8).empty;
    errdefer claimed.deinit(gpa);
    for (resolvers) |*sibling| {
        if (sibling == cfg or !cfg.sharesRoutingDomain(sibling.*)) continue;
        if (!std.mem.eql(u8, sibling.source_artifact, cfg.source_artifact)) continue;
        if (!sibling.source_artifact_kind.overlaps(cfg.source_artifact_kind)) continue;
        for (sibling.labels) |label| try claimed.append(gpa, label);
    }
    return try claimed.toOwnedSlice(gpa);
}

pub fn freeSiblingClaimedLabels(gpa: std.mem.Allocator, labels: []const []const u8) void {
    if (labels.len > 0) gpa.free(labels);
}

pub const ParsedSourceArtifactKey = struct {
    doc_key: []u8,
    artifact_name: []u8,
    source_artifact_kind: SourceArtifactKind,
    resolution_scope_key: []u8,

    pub fn deinit(self: *ParsedSourceArtifactKey, alloc: std.mem.Allocator) void {
        alloc.free(self.doc_key);
        alloc.free(self.artifact_name);
        alloc.free(self.resolution_scope_key);
        self.* = undefined;
    }
};

pub fn parseSourceArtifactKeyAlloc(alloc: std.mem.Allocator, key: []const u8) !?ParsedSourceArtifactKey {
    var artifact_ref = (artifact_ids.decodeArtifactRefAlloc(alloc, key) catch |err| switch (err) {
        error.InvalidInternalUserKey => return null,
        else => return err,
    }) orelse return null;
    defer artifact_ref.deinit(alloc);
    if (artifact_ref.kind != .asset and artifact_ref.kind != .chunk) return null;

    const doc_key = try alloc.dupe(u8, artifact_ref.document_id);
    errdefer alloc.free(doc_key);
    const artifact_name = try alloc.dupe(u8, artifact_ref.name);
    errdefer alloc.free(artifact_name);
    const resolution_scope_key = if (artifact_ref.kind == .chunk or artifact_ref.unit_id != null) try alloc.dupe(u8, key) else try alloc.dupe(u8, artifact_ref.document_id);
    errdefer alloc.free(resolution_scope_key);

    return .{
        .doc_key = doc_key,
        .artifact_name = artifact_name,
        .source_artifact_kind = switch (artifact_ref.kind) {
            .asset => .asset,
            .chunk => .chunk,
            else => unreachable,
        },
        .resolution_scope_key = resolution_scope_key,
    };
}

pub fn resolverForResolutionArtifact(
    resolvers: []const ResolverConfig,
    resolution_artifact: []const u8,
) ?*const ResolverConfig {
    for (resolvers) |*cfg| {
        if (std.mem.eql(u8, cfg.resolution_artifact, resolution_artifact)) return cfg;
    }
    return null;
}

/// Resolve a changed extraction artifact into resolution artifact bytes.
/// Returns null when no configured resolver consumes `artifact_name`.
/// `candidates` supplies blocking candidates per entity (empty = deterministic
/// minting only); the worker fills this from the entity table.
pub fn resolveExtraction(
    gpa: std.mem.Allocator,
    resolvers: []const ResolverConfig,
    artifact_name: []const u8,
    extraction_bytes: []const u8,
    candidates: []const []const resolver_lib.Candidate,
) !?ResolutionOutput {
    const cfg = resolverForArtifact(resolvers, artifact_name) orelse return null;
    // This convenience entry point has no trusted primary document.
    if (@import("resolver_domain.zig").isShared(cfg.candidate_key_prefix)) return error.InvalidResolverConfig;
    const sibling_excludes = try siblingClaimedLabelsAlloc(gpa, resolvers, cfg);
    defer freeSiblingClaimedLabels(gpa, sibling_excludes);

    var resolver = try resolver_lib.Resolver.initFromParts(
        gpa,
        cfg.table,
        cfg.key_template,
        .{ .labels = cfg.labels, .exclude_labels = sibling_excludes, .min_confidence = cfg.min_confidence orelse 0 },
        cfg.type_must_match,
        cfg.scorer_json,
    );
    defer resolver.deinit();
    resolver.candidate_key_prefix = cfg.candidate_key_prefix;
    const compiled_policy = try resolver_lib.policy_cache.acquire(cfg.aliases, cfg.merges, cfg.suppress_json, cfg.curation_json);
    defer compiled_policy.release();
    resolver.aliases = compiled_policy.aliases();
    resolver.alias_index = compiled_policy.redirects();
    resolver.curation_enabled = cfg.suppress_json.len > 0 or cfg.curation_json.len > 0;
    resolver.curation_index = compiled_policy.index();

    var parsed = try resolver_lib.parseExtractionEntities(gpa, extraction_bytes);
    defer parsed.deinit();
    parsed.entities = resolver.filterEntitiesByLabel(parsed.entities);

    var resolution = try resolver.resolve(gpa, cfg.effectiveGeneration(), parsed.entities, candidates);
    defer resolution.deinit();

    const bytes = try resolution.toJson(gpa);
    return .{ .resolution_artifact = cfg.resolution_artifact, .bytes = bytes };
}

pub const ProcessOutcome = struct {
    result: resolver_lib.RunResult,
    /// The resolution artifact key the stage acted on; owned by the caller.
    resolution_key: []u8,
    /// Deferred artifact bytes for an atomic artifact + replay commit.
    resolution_value: ?[]u8 = null,
    /// Revision/cache-only refresh: reconcile graph confidence/config, but do
    /// not republish unchanged canonical documents to the entity sink.
    graph_only: bool = false,
};

pub const PersistenceMode = enum { immediate, deferred };

/// Process a changed extraction (asset) artifact key: look up the resolver that
/// consumes it and run the resolution stage to idempotently (re)persist the
/// resolution artifact through `store`. Returns null when `changed_key` is not
/// an asset artifact or no configured resolver consumes it. `provider` supplies
/// blocking candidates (null = deterministic minting only). This immediate
/// helper persists the artifact itself; the managed replay path below uses a
/// deferred outcome so artifact mutation and downstream replay commit together.
/// The returned `resolution_key` is owned by the caller.
pub fn processChangedExtraction(
    gpa: std.mem.Allocator,
    resolvers: []const ResolverConfig,
    store: resolver_lib.ArtifactStore,
    provider: ?resolver_lib.CandidateProvider,
    changed_key: []const u8,
    candidate_source: ?CandidateSource,
    embedder: ?embedder_mod.DenseEmbedder,
) !?ProcessOutcome {
    var parsed = (try parseSourceArtifactKeyAlloc(gpa, changed_key)) orelse return null;
    defer parsed.deinit(gpa);

    const cfg = resolverForArtifactKind(resolvers, parsed.source_artifact_kind, parsed.artifact_name) orelse return null;
    return try processChangedExtractionWithConfig(gpa, resolvers, cfg, store, provider, changed_key, candidate_source, embedder, .immediate, &.{});
}

/// Serialized `_entities`-shaped map (local id -> {"key","table"}) built from
/// the canonical decisions of every OTHER resolver's resolution artifact over
/// the same source artifact. Compositional event identity composes these
/// canonical keys, so the event resolver must see the sibling entity
/// resolutions. `pending_overlay` exposes resolution artifacts computed
/// earlier in the same replay batch but not yet committed, keeping a
/// catalog-ordered entity->event pair convergent within one pass.
fn siblingResolutionsJsonAlloc(
    gpa: std.mem.Allocator,
    resolvers: []const ResolverConfig,
    cfg: *const ResolverConfig,
    store: resolver_lib.ArtifactStore,
    parsed: ParsedSourceArtifactKey,
    pending_overlay: []const ArtifactWrite,
) !?[]u8 {
    var arena = std.heap.ArenaAllocator.init(gpa);
    defer arena.deinit();
    const a = arena.allocator();

    var map: std.json.ObjectMap = .empty;
    for (resolvers) |*sibling| {
        if (sibling == cfg or !cfg.sharesRoutingDomain(sibling.*)) continue;
        if (!resolverMatchesArtifact(sibling, parsed.source_artifact_kind, parsed.artifact_name)) continue;
        // Event identities only compose non-event participants. Reading an
        // event-only sibling cannot change that identity, but would introduce
        // a reverse causal dependency: events consume entity resolutions,
        // whose proofs would then consume the events they are meant to drive.
        // Keep these irrelevant outputs out of the recorded read set entirely.
        if (sibling.labels.len != 0) {
            for (sibling.labels) |label| {
                if (!std.ascii.eqlIgnoreCase(label, "event")) break;
            } else continue;
        }
        const resolution_key = try internal_keys.resolutionArtifactKeyAlloc(a, parsed.resolution_scope_key, sibling.resolution_artifact);
        const raw: ?[]const u8 = overlay: {
            var i = pending_overlay.len;
            while (i > 0) {
                i -= 1;
                if (std.mem.eql(u8, pending_overlay[i].key, resolution_key)) break :overlay pending_overlay[i].value;
            }
            break :overlay try store.get(a, resolution_key);
        };
        var resolution = resolver_lib.parseResolution(gpa, raw orelse continue) catch continue;
        defer resolution.deinit();
        for (resolution.entities) |entity| {
            if (entity.decision == .review or entity.decision == .suppressed) continue;
            if (entity.doc_ref.key.len == 0) continue;
            var ref: std.json.ObjectMap = .empty;
            try ref.put(a, "key", .{ .string = try a.dupe(u8, entity.doc_ref.key) });
            try ref.put(a, "table", .{ .string = try a.dupe(u8, entity.doc_ref.table) });
            try map.put(a, try a.dupe(u8, entity.local_id), .{ .object = ref });
        }
    }
    if (map.count() == 0) return null;
    return try std.json.Stringify.valueAlloc(gpa, std.json.Value{ .object = map }, .{});
}

/// Resolve ephemeral mentions with the same candidates, embeddings and scorer as
/// ingestion. The store has no writable backing and cannot publish artifacts.
pub fn resolveQueryExtractionAlloc(
    gpa: Allocator,
    resolvers: []const ResolverConfig,
    cfg: *const ResolverConfig,
    extraction: []const u8,
    candidate_source: ?CandidateSource,
    embedder: ?embedder_mod.DenseEmbedder,
) ![]u8 {
    return resolveQueryExtractionWithPolicyAlloc(gpa, resolvers, cfg, extraction, candidate_source, embedder, null);
}

pub const QueryPolicy = struct {
    /// Complete adapters install both configured and live policy themselves.
    /// Augmenting callbacks retain the established configured baseline.
    replaces_configured_policy: bool = false,
    ptr: *anyopaque,
    prepare: *const fn (*anyopaque, *const ResolverConfig, Allocator, *resolver_lib.Resolver, []const resolver_lib.ExtractedEntity, ?[]const []const resolver_lib.Candidate) anyerror!void,
};

pub fn resolveQueryExtractionWithPolicyAlloc(
    gpa: Allocator,
    resolvers: []const ResolverConfig,
    cfg: *const ResolverConfig,
    extraction: []const u8,
    candidate_source: ?CandidateSource,
    embedder: ?embedder_mod.DenseEmbedder,
    policy: ?QueryPolicy,
) ![]u8 {
    if (cfg.source_artifact_kind == .chunk) return error.InvalidArgument;
    const key = try internal_keys.artifactNamedPrefixAlloc(gpa, "query", "asset", cfg.source_artifact);
    defer gpa.free(key);
    const QueryStore = struct {
        key: []const u8,
        value: []const u8,
        fn get(ptr: *anyopaque, a: Allocator, requested: []const u8) anyerror!?[]u8 {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            return if (std.mem.eql(u8, requested, self.key)) try a.dupe(u8, self.value) else null;
        }
        fn put(_: *anyopaque, _: []const u8, _: []const u8) anyerror!void {
            return error.QueryResolutionWriteAttempt;
        }
        fn delete(_: *anyopaque, _: []const u8) anyerror!void {
            return error.QueryResolutionWriteAttempt;
        }
    };
    var memory = QueryStore{ .key = key, .value = extraction };
    const store: resolver_lib.ArtifactStore = .{ .ptr = &memory, .vtable = &.{ .get = QueryStore.get, .put = QueryStore.put, .delete = QueryStore.delete } };
    var overlay: std.ArrayList(ArtifactWrite) = .empty;
    defer {
        for (overlay.items) |write| {
            gpa.free(write.key);
            gpa.free(write.value);
        }
        overlay.deinit(gpa);
    }
    // Resolve siblings first so identity templates can refer to their entities,
    // while retaining the durable catalog's label-routing rules.
    for (resolvers) |*sibling| {
        if (std.mem.eql(u8, sibling.name, cfg.name) or !cfg.sharesRoutingDomain(sibling.*)) continue;
        const outcome = (try processChangedExtractionWithConfigOptions(gpa, resolvers, sibling, store, null, key, candidate_source, embedder, .deferred, overlay.items, false, policy)) orelse continue;
        if (outcome.resolution_value) |value| {
            overlay.append(gpa, .{ .key = outcome.resolution_key, .value = value }) catch |err| {
                gpa.free(outcome.resolution_key);
                gpa.free(value);
                return err;
            };
        } else gpa.free(outcome.resolution_key);
    }
    const outcome = (try processChangedExtractionWithConfigOptions(gpa, resolvers, cfg, store, null, key, candidate_source, embedder, .deferred, overlay.items, false, policy)) orelse return error.InvalidArgument;
    defer gpa.free(outcome.resolution_key);
    return outcome.resolution_value orelse error.InvalidArgument;
}

pub fn processChangedExtractionWithConfig(
    gpa: std.mem.Allocator,
    resolvers: []const ResolverConfig,
    cfg: *const ResolverConfig,
    store: resolver_lib.ArtifactStore,
    provider: ?resolver_lib.CandidateProvider,
    changed_key: []const u8,
    candidate_source: ?CandidateSource,
    embedder: ?embedder_mod.DenseEmbedder,
    persistence: PersistenceMode,
    pending_overlay: []const ArtifactWrite,
) !?ProcessOutcome {
    return processChangedExtractionWithConfigOptions(gpa, resolvers, cfg, store, provider, changed_key, candidate_source, embedder, persistence, pending_overlay, true, null);
}

fn processChangedExtractionWithConfigOptions(
    gpa: std.mem.Allocator,
    resolvers: []const ResolverConfig,
    cfg: *const ResolverConfig,
    store: resolver_lib.ArtifactStore,
    provider: ?resolver_lib.CandidateProvider,
    changed_key: []const u8,
    candidate_source: ?CandidateSource,
    embedder: ?embedder_mod.DenseEmbedder,
    persistence: PersistenceMode,
    pending_overlay: []const ArtifactWrite,
    retain_work: bool,
    query_policy: ?QueryPolicy,
) !?ProcessOutcome {
    var parsed = (try parseSourceArtifactKeyAlloc(gpa, changed_key)) orelse return null;
    defer parsed.deinit(gpa);
    if (!resolverMatchesArtifact(cfg, parsed.source_artifact_kind, parsed.artifact_name)) return null;

    var binding_arena = std.heap.ArenaAllocator.init(gpa);
    defer binding_arena.deinit();
    const binding = try @import("resolver_domain.zig").bind(binding_arena.allocator(), cfg.candidate_key_prefix, cfg.key_template, parsed.doc_key);
    const candidate_batch = if (candidate_source) |source| try source.beginBatch(gpa, &.{cfg.table}) else null;
    defer if (candidate_batch) |batch| batch.deinit(gpa);
    var receiving_source = if (candidate_batch) |batch| batch.source.receive() else null;
    const batch_source = if (receiving_source) |*receiver| receiver.sourceView() else null;

    const sibling_excludes = try siblingClaimedLabelsAlloc(gpa, resolvers, cfg);
    defer freeSiblingClaimedLabels(gpa, sibling_excludes);
    var resolver = try resolver_lib.Resolver.initFromParts(
        gpa,
        cfg.table,
        binding.template,
        .{ .labels = cfg.labels, .exclude_labels = sibling_excludes, .min_confidence = cfg.min_confidence orelse 0 },
        cfg.type_must_match,
        cfg.scorer_json,
    );
    defer resolver.deinit();
    resolver.candidate_key_prefix = binding.prefix;
    const compiled_policy = if (query_policy == null or !query_policy.?.replaces_configured_policy) try resolver_lib.policy_cache.acquire(cfg.aliases, cfg.merges, cfg.suppress_json, cfg.curation_json) else null;
    defer if (compiled_policy) |lease| lease.release();
    if (compiled_policy) |lease| {
        resolver.aliases = lease.aliases();
        resolver.alias_index = lease.redirects();
        resolver.curation_enabled = cfg.suppress_json.len > 0 or cfg.curation_json.len > 0;
        resolver.curation_index = lease.index();
    }

    const resolution_key = try internal_keys.resolutionArtifactKeyAlloc(gpa, parsed.resolution_scope_key, cfg.resolution_artifact);
    errdefer gpa.free(resolution_key);

    // Candidate blocking: if configured and the caller didn't supply a provider,
    // look up the rendered canonical key as a candidate so the scorer can link
    // to an existing entity instead of always minting.
    var exact_provider = ExactKeyCandidateProvider{ .store = store, .resolver = &resolver, .table = cfg.table, .key_prefix = binding.prefix };
    var prefix_provider = PrefixCandidateProvider{ .store = store, .resolver = &resolver, .table = cfg.table, .candidate_limit = candidateLimit(cfg), .key_prefix = binding.prefix };
    var source_provider: SourceCandidateProvider = undefined;
    const effective_strategy = if (resolver.scorer == null) "exact_key" else cfg.candidate_search;
    const blocked_provider = provider orelse blk: {
        // A cross-shard source (injected by the api layer) wins over the local
        // in-store providers when the resolver declares a candidate search mode.
        if (batch_source) |src| {
            if (candidateModeFromConfig(effective_strategy)) |mode| {
                source_provider = .{
                    .source = src,
                    .resolver = &resolver,
                    .table = cfg.table,
                    .mode = mode,
                    .ann_index_name = annIndexName(cfg),
                    .candidate_limit = candidateLimit(cfg),
                    .key_prefix = binding.prefix,
                    .cache_vectors = retain_work and cfg.retain_work == .full,
                };
                break :blk source_provider.provider();
            }
            break :blk null;
        }
        if (resolver.scorer == null or std.mem.eql(u8, cfg.candidate_search, "exact_key")) break :blk exact_provider.provider();
        if (std.mem.eql(u8, cfg.candidate_search, "prefix")) break :blk prefix_provider.provider();
        break :blk null;
    };

    // Explicit minted-key redirects are independent of fuzzy blocking/top-k.
    // Keep both providers bulk-capable so aliases do not turn document batches
    // into a per-mention ANN or prefix scan.
    var alias_source: SourceCandidateProvider = undefined;
    const alias_provider = if (batch_source) |src| blk: {
        alias_source = .{ .source = src, .resolver = &resolver, .table = cfg.table, .mode = .exact_key, .ann_index_name = "", .candidate_limit = 1, .key_prefix = binding.prefix };
        break :blk alias_source.provider();
    } else exact_provider.provider();
    const needs_ann = std.mem.eql(u8, effective_strategy, "ann");
    var alias_first = AliasFirstCandidateProvider{ .exact = alias_provider, .blocked = blocked_provider, .requires_ann = needs_ann };
    const effective_provider = if (resolver.scorer != null and !std.mem.eql(u8, cfg.candidate_search, "exact_key")) alias_first.provider() else blocked_provider;

    // Name-embedding backfill: when the resolver declares a `name_embedding`
    // model and the runtime has an embedder, mentions without a vector get one
    // from their text so cosine/ann blocking has a query vector.
    const require_embedding = provider == null and batch_source != null and needs_ann;
    var mention_embedder = DenseMentionEmbedder{
        .required = require_embedding,
        .embedder = embedder,
        .source = batch_source,
        .table = cfg.table,
        .embedding_name = cfg.name_embedding,
        .dims = cfg.name_embedding_dims,
    };
    const stage_embedder: ?resolver_lib.MentionEmbedder = if (cfg.name_embedding.len > 0) blk: {
        if (needs_ann and blocked_provider == null) break :blk null;
        if (embedder == null and (batch_source == null or (batch_source.?.vtable.embed_mention == null and batch_source.?.vtable.embed_mentions == null))) break :blk null;
        break :blk mention_embedder.mentionEmbedder();
    } else null;

    // Human-curation overrides recorded for this document take precedence over
    // the scorer, and survive re-resolution (replay-stable curation).
    const override_key = try reviewOverrideArtifactKeyAlloc(gpa, parsed.resolution_scope_key, cfg.source_artifact, cfg.resolution_artifact);
    defer gpa.free(override_key);
    const override_raw = try store.get(gpa, override_key);
    defer if (override_raw) |r| gpa.free(r);
    var override_holder: StoreOverrideProvider = undefined;
    var stage_overrides: ?resolver_lib.OverrideProvider = null;
    if (override_raw) |raw| {
        if (std.json.parseFromSlice(std.json.Value, gpa, raw, .{})) |parsed_overrides| {
            override_holder = .{ .parsed = parsed_overrides };
            stage_overrides = override_holder.provider();
        } else |_| {}
    }
    defer if (stage_overrides != null) override_holder.deinit();

    const sibling_resolutions = try siblingResolutionsJsonAlloc(gpa, resolvers, cfg, store, parsed, pending_overlay);
    defer if (sibling_resolutions) |raw| gpa.free(raw);

    const revisions: CandidateSource.Revisions = if (retain_work and provider == null) revisions: {
        const source = batch_source orelse break :revisions .{};
        const read = source.vtable.revisions orelse break :revisions .{};
        var versions = try read(source.ptr, gpa, cfg.table, annIndexName(cfg), cfg.name_embedding);
        if (versions.candidates) |dense| {
            if (candidateModeFromConfig(effective_strategy) == .ann) if (resolver.scorer.?.blocking) |blocking| {
                const lexical = try read(source.ptr, gpa, cfg.table, blocking.index, "");
                versions.candidates = if (lexical.candidates) |text|
                    try resolver_lib.fingerprint(gpa, .{ dense, blocking, text })
                else
                    null;
            };
        }
        break :revisions versions;
    } else .{};
    const vector_fields = try resolver.candidateVectorFields(gpa);
    defer gpa.free(vector_fields);
    const policy = if (cfg.adjudicate_json.len > 0) try resolver_lib.adjudication.Config.parse(gpa, cfg.adjudicate_json) else null;
    defer if (policy) |parsed_policy| parsed_policy.deinit();
    const execution_dependency = if (policy != null) try std.json.Stringify.valueAlloc(gpa, cfg.*, .{}) else null;
    defer if (execution_dependency) |raw| gpa.free(raw);
    var validation = if (batch_source) |source| AdjudicationCandidateValidator{ .source = source } else undefined;
    const mention_descriptions = if (policy) |parsed_policy| if (parsed_policy.value.description_inputs.mention_artifact) |artifact| blk: {
        const dependency_key = try internal_keys.artifactNamedPrefixAlloc(gpa, parsed.doc_key, "asset", artifact);
        defer gpa.free(dependency_key);
        break :blk try store.get(gpa, dependency_key);
    } else null else null;
    defer if (mention_descriptions) |raw| gpa.free(raw);
    const PolicyBridge = struct {
        policy: QueryPolicy,
        config: *const ResolverConfig,
        fn prepare(ptr: *anyopaque, allocator: Allocator, target: *resolver_lib.Resolver, entities: []const resolver_lib.ExtractedEntity, candidates: ?[]const []const resolver_lib.Candidate) !void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            return self.policy.prepare(self.policy.ptr, self.config, allocator, target, entities, candidates);
        }
    };
    var policy_bridge: PolicyBridge = undefined;
    if (query_policy) |loader| policy_bridge = .{ .policy = loader, .config = cfg };
    const stage = resolver_lib.ResolutionStage{
        .query_policy = if (query_policy != null) .{ .resolver = &resolver, .ptr = &policy_bridge, .prepare = PolicyBridge.prepare } else null,
        .resolver = &resolver,
        .adjudicate = if (policy) |parsed_policy| parsed_policy.value else null,
        .adjudicator = if (batch_source) |source| if (source.vtable.adjudicate) |execute| .{ .ptr = source.ptr, .execute = execute, .execute_batch = source.vtable.adjudicate_batch, .model_revision = source.vtable.adjudicator_model_revision, .get_description = source.vtable.get_description } else null else null,
        .execution_dependency = execution_dependency orelse "",
        .candidate_validator = if (policy != null and batch_source != null) .{ .ptr = &validation, .validate = AdjudicationCandidateValidator.validate } else null,
        .mention_descriptions_json = mention_descriptions,
        .now_ns = replayNowNs,
        .config_generation = cfg.effectiveGeneration(),
        .namespace_curation_generation = cfg.namespace_curation_generation,
        .promotion_enabled = cfg.promote and cfg.replacement_index.len == 0,
        .retain_work = retain_work,
        .work_retention = cfg.retain_work,
        .max_work_bytes = cfg.max_work_bytes,
        .embedding_dependency = if (revisions.embedding) |revision| try resolver_lib.fingerprint(gpa, .{ revision, cfg.name_embedding_dims }) else null,
        .candidate_dependency = if (revisions.candidates) |revision| try resolver_lib.fingerprint(gpa, .{ revision, cfg.table, binding.template, effective_strategy, annIndexName(cfg), candidateLimit(cfg), binding.prefix, vector_fields }) else null,
        .embedder = stage_embedder,
        .require_embedding = require_embedding,
        .embedding_cache = if (batch_source) |source| if (source.vtable.embedding_cache_get != null and source.vtable.embedding_cache_put != null) .{ .ptr = source.ptr, .get = source.vtable.embedding_cache_get.?, .put = source.vtable.embedding_cache_put.? } else null else null,
        .vector_loader = if (batch_source) |source| if (source.vtable.load_vector) |load| .{ .ptr = source.ptr, .load = load } else null else null,
        .overrides = stage_overrides,
        .sibling_resolutions_json = sibling_resolutions,
        .doc_ref_binding = if (batch_source) |source| .{
            .ptr = source.ptr,
            .bind = source.vtable.bound_table orelse struct {
                fn none(_: *anyopaque, _: []const u8) anyerror!?[]const u8 {
                    return null;
                }
            }.none,
        } else null,
    };
    if (persistence == .immediate) {
        const result = try stage.run(gpa, store, effective_provider, changed_key, resolution_key);
        return .{ .result = result, .resolution_key = resolution_key };
    }

    const existing = try store.get(gpa, resolution_key);
    defer if (existing) |bytes| gpa.free(bytes);
    var computed = try stage.computeCachedAlloc(gpa, store, effective_provider, changed_key, existing);
    defer if (computed) |bytes| gpa.free(bytes);

    if (computed == null) {
        const stale_handoff = try resolution_handoff.exists(gpa, store, resolution_key);
        return .{
            // A retained write marker means a prior delete may have committed
            // locally but failed its split/HA handoff. Re-emit the full clear;
            // a successful clear removes the marker instead of retaining a
            // document-identifying tombstone indefinitely.
            .result = if (existing == null and !stale_handoff) .source_missing else .cleared,
            .resolution_key = resolution_key,
        };
    }
    if (existing) |bytes| {
        if (std.mem.eql(u8, bytes, computed.?)) {
            if (try resolution_handoff.matches(gpa, store, resolution_key, computed.?)) {
                return .{ .result = .unchanged, .resolution_key = resolution_key };
            }
            // The bytes exist without proof that their full downstream
            // handoff completed. Rewrite the same value with full replay.
        }
    }

    const graph_only = if (existing) |bytes|
        (try resolution_handoff.matches(gpa, store, resolution_key, bytes)) and
            (try sameResolutionDecisions(gpa, bytes, computed.?))
    else
        false;
    const resolution_value = computed.?;
    computed = null;
    return .{
        .result = .written,
        .resolution_key = resolution_key,
        .resolution_value = resolution_value,
        .graph_only = graph_only,
    };
}

fn sameResolutionDecisions(gpa: Allocator, left: []const u8, right: []const u8) !bool {
    var a = try std.json.parseFromSlice(std.json.Value, gpa, left, .{});
    defer a.deinit();
    var b = try std.json.parseFromSlice(std.json.Value, gpa, right, .{});
    defer b.deinit();
    if (a.value != .object or b.value != .object) return false;
    // The previous generation's queued promotion can be fenced by catalog
    // DDL before it reaches the sink. Its journal handoff does not prove sink
    // completion, so a new generation must carry a promotion hint even when
    // the decisions match. The promotion receipt still suppresses sink writes
    // when those documents were already published.
    const ag = a.value.object.get("config_generation") orelse return false;
    const bg = b.value.object.get("config_generation") orelse return false;
    if (ag != .integer or ag.integer < 0 or bg != .integer or ag.integer != bg.integer) return false;
    const aw = a.value.object.get("_resolution_work") orelse return false;
    const bw = b.value.object.get("_resolution_work") orelse return false;
    if (aw != .object or bw != .object) return false;
    const ap = aw.object.get("promotion_enabled") orelse return false;
    const bp = bw.object.get("promotion_enabled") orelse return false;
    if (ap != .bool or bp != .bool or ap.bool != bp.bool) return false;
    const ae = a.value.object.get("entities") orelse return false;
    const be = b.value.object.get("entities") orelse return false;
    const av = try std.json.Stringify.valueAlloc(gpa, ae, .{});
    defer gpa.free(av);
    const bv = try std.json.Stringify.valueAlloc(gpa, be, .{});
    defer gpa.free(bv);
    return std.mem.eql(u8, av, bv);
}

fn processChangedExtractionForAllResolvers(
    gpa: std.mem.Allocator,
    resolvers: []const ResolverConfig,
    store: resolver_lib.ArtifactStore,
    provider: ?resolver_lib.CandidateProvider,
    changed_key: []const u8,
    candidate_source: ?CandidateSource,
    embedder: ?embedder_mod.DenseEmbedder,
    pending: *PendingRecordCommit,
) !usize {
    var parsed = (try parseSourceArtifactKeyAlloc(gpa, changed_key)) orelse return 0;
    defer parsed.deinit(gpa);

    var processed: usize = 0;
    for (resolvers) |*cfg| {
        if (!resolverMatchesArtifact(cfg, parsed.source_artifact_kind, parsed.artifact_name)) continue;
        const outcome = (try processChangedExtractionWithConfig(gpa, resolvers, cfg, store, provider, changed_key, candidate_source, embedder, .deferred, pending.artifact_writes.items)) orelse continue;
        processed += 1;
        switch (outcome.result) {
            .written => {
                const value = outcome.resolution_value.?;
                const keys = if (outcome.graph_only) &pending.graph_only_keys else &pending.full_keys;
                const writes = if (outcome.graph_only) &pending.refresh_writes else &pending.artifact_writes;
                keys.append(gpa, outcome.resolution_key) catch |err| {
                    gpa.free(outcome.resolution_key);
                    gpa.free(value);
                    return err;
                };
                writes.append(gpa, .{
                    .key = outcome.resolution_key,
                    .value = value,
                }) catch |err| {
                    _ = keys.pop();
                    gpa.free(outcome.resolution_key);
                    gpa.free(value);
                    return err;
                };
            },
            .cleared => {
                pending.full_keys.append(gpa, outcome.resolution_key) catch |err| {
                    gpa.free(outcome.resolution_key);
                    return err;
                };
                pending.artifact_deletes.append(gpa, outcome.resolution_key) catch |err| {
                    _ = pending.full_keys.pop();
                    gpa.free(outcome.resolution_key);
                    return err;
                };
            },
            // The identity decision and promotion payload are unchanged, but
            // graph state can still depend on source extraction metadata such
            // as mention confidence. Reconcile only graph consumers; written
            // and cleared artifacts use the full graph+promotion handoff above.
            .unchanged => pending.graph_only_keys.append(gpa, outcome.resolution_key) catch |err| {
                gpa.free(outcome.resolution_key);
                return err;
            },
            .source_missing => gpa.free(outcome.resolution_key),
        }
    }
    return processed;
}

const PendingRecordCommit = struct {
    full_keys: std.ArrayListUnmanaged([]const u8) = .empty,
    graph_only_keys: std.ArrayListUnmanaged([]const u8) = .empty,
    artifact_writes: std.ArrayListUnmanaged(ArtifactWrite) = .empty,
    artifact_deletes: std.ArrayListUnmanaged([]const u8) = .empty,
    refresh_writes: std.ArrayListUnmanaged(ArtifactWrite) = .empty,

    pub fn deinit(self: *PendingRecordCommit, alloc: Allocator) void {
        for (self.full_keys.items) |key| alloc.free(@constCast(key));
        for (self.graph_only_keys.items) |key| alloc.free(@constCast(key));
        for (self.artifact_writes.items) |write| alloc.free(@constCast(write.value));
        for (self.refresh_writes.items) |write| alloc.free(@constCast(write.value));
        self.refresh_writes.deinit(alloc);
        self.full_keys.deinit(alloc);
        self.graph_only_keys.deinit(alloc);
        self.artifact_writes.deinit(alloc);
        self.artifact_deletes.deinit(alloc);
        self.* = undefined;
    }
};

/// Named asset artifact holding a document's review overrides:
/// `{ "<local_id>": { "decision": "match", "table": "...", "key": "..." } }`.
/// No resolver consumes it, so it never triggers resolution itself.
pub const review_override_artifact = "_resolution_review";

pub fn reviewOverrideArtifactNameAlloc(
    alloc: std.mem.Allocator,
    source_artifact: []const u8,
    resolution_artifact: []const u8,
) ![]u8 {
    return try std.fmt.allocPrint(alloc, "{s}\x1f{s}\x1f{s}", .{ review_override_artifact, source_artifact, resolution_artifact });
}

pub fn reviewOverrideArtifactKeyAlloc(
    alloc: std.mem.Allocator,
    doc_key: []const u8,
    source_artifact: []const u8,
    resolution_artifact: []const u8,
) ![]u8 {
    const artifact_name = try reviewOverrideArtifactNameAlloc(alloc, source_artifact, resolution_artifact);
    defer alloc.free(artifact_name);
    return try internal_keys.artifactNamedPrefixAlloc(alloc, doc_key, "asset", artifact_name);
}

/// Override provider backed by a parsed review-overrides artifact. Borrowed
/// strings live as long as the parse (the resolver copies them into its arena).
const StoreOverrideProvider = struct {
    parsed: std.json.Parsed(std.json.Value),

    pub fn deinit(self: *StoreOverrideProvider) void {
        self.parsed.deinit();
    }
    fn provider(self: *StoreOverrideProvider) resolver_lib.OverrideProvider {
        return .{ .ptr = self, .override_for = overrideFor };
    }
    fn overrideFor(ptr: *anyopaque, local_id: []const u8) ?resolver_lib.Override {
        const self: *StoreOverrideProvider = @ptrCast(@alignCast(ptr));
        if (self.parsed.value != .object) return null;
        const o = self.parsed.value.object.get(local_id) orelse return null;
        if (o != .object) return null;
        const decision = decisionFromName(jsonStr(o.object.get("decision")) orelse return null) orelse return null;
        return .{
            .decision = decision,
            .table = jsonStr(o.object.get("table")) orelse return null,
            .key = jsonStr(o.object.get("key")) orelse return null,
        };
    }
};

fn jsonStr(value: ?std.json.Value) ?[]const u8 {
    const v = value orelse return null;
    return if (v == .string) v.string else null;
}

fn decisionFromName(name: []const u8) ?resolver_lib.Decision {
    if (std.mem.eql(u8, name, "match")) return .match;
    if (std.mem.eql(u8, name, "review")) return .review;
    if (std.mem.eql(u8, name, "new")) return .new;
    if (std.mem.eql(u8, name, "suppressed") or std.mem.eql(u8, name, "reject")) return .suppressed;
    return null;
}

/// Record a curator's decision for one reviewed mention as a durable override
/// (read-modify-write of the document's review-overrides artifact). The next
/// re-resolution of the document honors it. The curated record doubles as a
/// training label for `matcher.fitScorerWeights`.
pub fn recordReviewDecision(
    gpa: std.mem.Allocator,
    store: resolver_lib.ArtifactStore,
    doc_key: []const u8,
    source_artifact: []const u8,
    resolution_artifact: []const u8,
    local_id: []const u8,
    decision: resolver_lib.Decision,
    table: []const u8,
    key: []const u8,
) !void {
    const override_key = try reviewOverrideArtifactKeyAlloc(gpa, doc_key, source_artifact, resolution_artifact);
    defer gpa.free(override_key);
    const existing = try store.get(gpa, override_key);
    defer if (existing) |raw| gpa.free(raw);
    const bytes = try buildReviewDecisionBytesAlloc(gpa, existing, local_id, decision, table, key);
    defer gpa.free(bytes);
    try store.put(override_key, bytes);
}

pub const ReviewDecision = struct {
    local_id: []const u8,
    decision: resolver_lib.Decision,
    table: []const u8,
    key: []const u8,
    origin: ?resolver_lib.curation.Origin = null,
};

pub fn buildReviewDecisionBytesAlloc(
    gpa: std.mem.Allocator,
    existing_raw: ?[]const u8,
    local_id: []const u8,
    decision: resolver_lib.Decision,
    table: []const u8,
    key: []const u8,
) ![]u8 {
    return buildReviewDecisionsBytesAlloc(gpa, existing_raw, &.{.{ .local_id = local_id, .decision = decision, .table = table, .key = key }});
}

/// Apply a curation batch in linear expected time. Preserve unrelated entries
/// while parsing and serializing the override object once, regardless of the
/// number of mentions redirected by a merge.
pub fn buildReviewDecisionsBytesAlloc(gpa: std.mem.Allocator, existing_raw: ?[]const u8, decisions: []const ReviewDecision) ![]u8 {
    var arena = std.heap.ArenaAllocator.init(gpa);
    defer arena.deinit();
    const scratch = arena.allocator();
    var object: std.json.ObjectMap = .empty;
    if (existing_raw) |raw| {
        if (std.json.parseFromSlice(std.json.Value, scratch, raw, .{})) |parsed| {
            if (parsed.value == .object) object = parsed.value.object;
        } else |err| switch (err) {
            error.OutOfMemory => return err,
            else => {},
        }
    }
    for (decisions) |update| {
        var value: std.json.ObjectMap = .empty;
        try value.put(scratch, "decision", .{ .string = @tagName(update.decision) });
        try value.put(scratch, "table", .{ .string = update.table });
        try value.put(scratch, "key", .{ .string = update.key });
        if (update.origin) |origin| {
            try origin.validate();
            try value.put(scratch, "origin", try std.json.parseFromSliceLeaky(std.json.Value, scratch, try std.json.Stringify.valueAlloc(scratch, origin, .{}), .{}));
        }
        try object.put(scratch, update.local_id, .{ .object = value });
    }
    return std.json.Stringify.valueAlloc(gpa, std.json.Value{ .object = object }, .{});
}

test "batched review decisions preserve unrelated overrides and escaped identities" {
    const alloc = testing.allocator;
    const raw = try buildReviewDecisionsBytesAlloc(alloc, "{\"keep\":{\"decision\":\"reject\"},\"replace\":{\"decision\":\"reject\"}}", &.{
        .{ .local_id = "replace", .decision = .match, .table = "entities", .key = "survivor" },
        .{ .local_id = "quoted\"id", .decision = .match, .table = "entities", .key = "survivor" },
    });
    defer alloc.free(raw);
    const parsed = try std.json.parseFromSlice(std.json.Value, alloc, raw, .{});
    defer parsed.deinit();
    try testing.expectEqual(@as(usize, 3), parsed.value.object.count());
    try testing.expectEqualStrings("reject", parsed.value.object.get("keep").?.object.get("decision").?.string);
    try testing.expectEqualStrings("survivor", parsed.value.object.get("replace").?.object.get("key").?.string);
    try testing.expectEqualStrings("survivor", parsed.value.object.get("quoted\"id").?.object.get("key").?.string);
}

/// Adapts the storage `DenseEmbedder` to the resolver's `MentionEmbedder` seam,
/// binding the resolver's embedding model name and dimensionality.
const AliasFirstCandidateProvider = struct {
    requires_ann: bool,
    exact: resolver_lib.CandidateProvider,
    blocked: ?resolver_lib.CandidateProvider,
    fn provider(self: *@This()) resolver_lib.CandidateProvider {
        return .{ .ptr = self, .vtable = &.{ .candidates_for = candidates, .candidates_for_batch = batch } };
    }
    fn candidates(ptr: *anyopaque, a: Allocator, entity: resolver_lib.ExtractedEntity, out: *std.ArrayListUnmanaged(resolver_lib.Candidate)) anyerror!void {
        var lists: [1][]const resolver_lib.Candidate = undefined;
        try batch(ptr, a, &.{entity}, &lists);
        try out.appendSlice(a, lists[0]);
    }
    fn batch(ptr: *anyopaque, a: Allocator, entities: []const resolver_lib.ExtractedEntity, lists: [][]const resolver_lib.Candidate) anyerror!void {
        const self: *@This() = @ptrCast(@alignCast(ptr));
        // Managed stores may attach their source after opening. Fail only
        // when lookup is demanded, so deletes and explicit aliases still work.
        if (self.requires_ann and self.blocked == null) return error.NearestUnsupported;
        try self.exact.candidatesForBatch(a, entities, lists);
        if (self.blocked) |blocked| {
            const fuzzy = try a.alloc([]const resolver_lib.Candidate, entities.len);
            try blocked.candidatesForBatch(a, entities, fuzzy);
            for (lists, fuzzy) |*list, other| {
                const combined = try a.alloc(resolver_lib.Candidate, list.len + other.len);
                @memcpy(combined[0..list.len], list.*);
                @memcpy(combined[list.len..], other);
                list.* = combined;
            }
        }
    }
};

const AdjudicationCandidateValidator = struct {
    source: CandidateSource,
    fn validate(ptr: *anyopaque, a: Allocator, candidate: resolver_lib.Candidate) anyerror!void {
        const self: *@This() = @ptrCast(@alignCast(ptr));
        try self.validateRecord(a, candidate.doc_ref, candidate.record);
        if (candidate.resolved_doc_ref) |target| try self.validateRecord(a, target, candidate.resolved_record orelse return error.Busy);
    }
    fn validateRecord(self: *@This(), a: Allocator, ref: resolver_lib.DocRef, expected: matcher.Record) !void {
        const raw = (try self.source.get(a, ref.table, ref.key)) orelse return error.Busy;
        defer a.free(raw);
        var current: std.ArrayListUnmanaged(resolver_lib.Candidate) = .empty;
        try appendEntityCandidate(a, ref.table, ref.key, raw, &current);
        if (current.items.len != 1) return error.Busy;
        // Embedding hydration may add vector fields absent in the primary JSON.
        // Validate every identity/context string and explicit absence instead.
        for ([_][]const u8{ "canonical_name", "label", "entity_type", "description", "merged_into", "merged_into_table" }) |field| {
            const before = textField(expected, field);
            const after = textField(current.items[0].record, field);
            if ((before == null) != (after == null)) return error.Busy;
            if (before != null and !std.mem.eql(u8, before.?, after.?)) return error.Busy;
        }
    }
    fn textField(record: matcher.Record, name: []const u8) ?[]const u8 {
        for (record.fields) |field| if (std.mem.eql(u8, field.name, name)) return if (field.value == .text) field.value.text else null;
        return null;
    }
};

const DenseMentionEmbedder = struct {
    required: bool,
    embedder: ?embedder_mod.DenseEmbedder,
    source: ?CandidateSource = null,
    table: []const u8 = "",
    embedding_name: []const u8,
    dims: u32,

    fn mentionEmbedder(self: *DenseMentionEmbedder) resolver_lib.MentionEmbedder {
        return .{ .ptr = self, .embed_fn = embed, .embed_batch_fn = embedBatch };
    }
    fn embedBatch(ptr: *anyopaque, a: Allocator, texts: []const []const u8) ![]const ?[]const f32 {
        const self: *DenseMentionEmbedder = @ptrCast(@alignCast(ptr));
        const result = try a.alloc(?[]const f32, texts.len);
        const vectors = if (self.source != null and self.source.?.vtable.embed_mentions != null)
            try self.source.?.embedMentions(a, self.table, self.embedding_name, texts, self.dims)
        else if (self.source != null and self.source.?.vtable.embed_mention != null) {
            for (texts, result) |text, *vector| {
                const values = self.source.?.embedMention(a, self.table, self.embedding_name, text, self.dims) catch |err| {
                    if (self.required) return err;
                    vector.* = null;
                    continue;
                };
                vector.* = self.validVector(values);
            }
            return result;
        } else try (self.embedder orelse return error.MissingMentionEmbedder).embedDenseBatch(a, self.embedding_name, texts, self.dims);
        if (vectors.len != texts.len) return error.InvalidArgument;
        for (vectors, result) |vector, *out| out.* = self.validVector(vector);
        return result;
    }
    fn validVector(self: *const DenseMentionEmbedder, vector: []const f32) ?[]const f32 {
        if (vector.len != self.dims) return null;
        for (vector) |value| if (!std.math.isFinite(value)) return null;
        return vector;
    }
    fn embed(ptr: *anyopaque, alloc: std.mem.Allocator, text: []const u8) anyerror!?[]const f32 {
        const self: *DenseMentionEmbedder = @ptrCast(@alignCast(ptr));
        if (self.source) |source| if (source.vtable.embed_mention) |embed_fn| return try embed_fn(source.ptr, alloc, self.table, self.embedding_name, text, self.dims);
        return try (self.embedder orelse return error.MissingMentionEmbedder).embedDense(alloc, self.embedding_name, text, self.dims);
    }
};

/// Build a candidate from an entity document's JSON (its string fields become
/// the matcher record; "label"/"entity_type" set the candidate label) and
/// append it to `out`. `entity_key` + `table` form the candidate DocRef.
fn appendEntityCandidate(
    allocator: std.mem.Allocator,
    table: []const u8,
    entity_key: []const u8,
    value: []const u8,
    out: *std.ArrayListUnmanaged(resolver_lib.Candidate),
) !void {
    try appendEntityCandidateWithResolved(allocator, table, entity_key, value, null, null, out);
}

fn appendEntityCandidateWithResolved(
    allocator: std.mem.Allocator,
    table: []const u8,
    entity_key: []const u8,
    value: []const u8,
    resolved_key: ?[]const u8,
    resolved_value: ?[]const u8,
    out: *std.ArrayListUnmanaged(resolver_lib.Candidate),
) !void {
    var parsed = std.json.parseFromSlice(std.json.Value, allocator, value, .{}) catch return;
    defer parsed.deinit();
    if (parsed.value != .object) return;

    var fields = std.ArrayListUnmanaged(matcher.Field).empty;
    var label: []const u8 = "";
    var it = parsed.value.object.iterator();
    while (it.next()) |e| {
        switch (e.value_ptr.*) {
            .string => |s| {
                const fname = try allocator.dupe(u8, e.key_ptr.*);
                const fval = try allocator.dupe(u8, s);
                try fields.append(allocator, .{ .name = fname, .value = .{ .text = fval } });
                if (std.mem.eql(u8, e.key_ptr.*, "label") or std.mem.eql(u8, e.key_ptr.*, "entity_type")) label = fval;
            },
            .array => |arr| {
                // A numeric array becomes a vector field (e.g. name_embedding).
                if (arr.items.len == 0) continue;
                const vec = try allocator.alloc(f32, arr.items.len);
                var ok = true;
                for (arr.items, 0..) |item, i| {
                    vec[i] = switch (item) {
                        .float => |f| @floatCast(f),
                        .integer => |n| @floatFromInt(n),
                        .number_string => |ns| std.fmt.parseFloat(f32, ns) catch {
                            ok = false;
                            break;
                        },
                        else => {
                            ok = false;
                            break;
                        },
                    };
                }
                if (ok) {
                    try fields.append(allocator, .{ .name = try allocator.dupe(u8, e.key_ptr.*), .value = .{ .vector = vec } });
                } else allocator.free(vec);
            },
            else => {},
        }
    }

    var resolved_record: ?matcher.Record = null;
    if (resolved_value) |rv| {
        var resolved_parsed = std.json.parseFromSlice(std.json.Value, allocator, rv, .{}) catch return;
        defer resolved_parsed.deinit();
        if (resolved_parsed.value == .object) {
            var resolved_fields = std.ArrayListUnmanaged(matcher.Field).empty;
            var rit = resolved_parsed.value.object.iterator();
            while (rit.next()) |e| {
                switch (e.value_ptr.*) {
                    .string => |s| {
                        try resolved_fields.append(allocator, .{
                            .name = try allocator.dupe(u8, e.key_ptr.*),
                            .value = .{ .text = try allocator.dupe(u8, s) },
                        });
                    },
                    .array => |arr| {
                        if (arr.items.len == 0) continue;
                        const vec = try allocator.alloc(f32, arr.items.len);
                        var ok = true;
                        for (arr.items, 0..) |item, i| {
                            vec[i] = switch (item) {
                                .float => |f| @floatCast(f),
                                .integer => |n| @floatFromInt(n),
                                .number_string => |ns| std.fmt.parseFloat(f32, ns) catch {
                                    ok = false;
                                    break;
                                },
                                else => {
                                    ok = false;
                                    break;
                                },
                            };
                        }
                        if (ok) {
                            try resolved_fields.append(allocator, .{ .name = try allocator.dupe(u8, e.key_ptr.*), .value = .{ .vector = vec } });
                        } else allocator.free(vec);
                    },
                    else => {},
                }
            }
            resolved_record = .{ .fields = try resolved_fields.toOwnedSlice(allocator) };
        }
    }

    try out.append(allocator, .{
        .doc_ref = .{ .table = try allocator.dupe(u8, table), .key = try allocator.dupe(u8, entity_key) },
        .label = label,
        .record = .{ .fields = try fields.toOwnedSlice(allocator) },
        .resolved_doc_ref = if (resolved_key) |rk| .{
            .table = try allocator.dupe(u8, if (parsed.value.object.get("merged_into_table")) |target|
                if (target == .string and target.string.len != 0) target.string else table
            else
                table),
            .key = try allocator.dupe(u8, rk),
        } else null,
        .resolved_record = resolved_record,
        .vector_refs = if (parsed.value.object.get("_resolution_vector_refs")) |refs| try std.json.parseFromValueLeaky([]const resolver_lib.VectorReference, allocator, refs, .{ .allocate = .alloc_always }) else &.{},
    });
}

fn jsonStringFieldAlloc(a: Allocator, value: []const u8, field_name: []const u8) !?[]u8 {
    var fields: [1]?[]const u8 = undefined;
    try @import("antfly-json").objectFields(a, value, &.{field_name}, &fields);
    const raw = fields[0] orelse return null;
    if (raw.len == 0 or raw[0] != '"') return null;
    return std.json.parseFromSliceLeaky(?[]u8, a, raw, .{});
}

pub const CandidateMode = enum { exact_key, prefix, ann };
const default_candidate_limit: usize = 25;

fn candidateModeFromConfig(s: []const u8) ?CandidateMode {
    if (std.mem.eql(u8, s, "exact_key")) return .exact_key;
    if (std.mem.eql(u8, s, "prefix")) return .prefix;
    if (std.mem.eql(u8, s, "ann")) return .ann;
    return null;
}

/// Candidate provider over a (possibly cross-shard) `CandidateSource`: renders
/// the mention's canonical key, then queries the source by exact key, label
/// prefix, or vector nearest-neighbour, building candidates for the scorer.
const SourceCandidateProvider = struct {
    source: CandidateSource,
    resolver: *const resolver_lib.Resolver,
    table: []const u8,
    mode: CandidateMode,
    ann_index_name: []const u8,
    candidate_limit: usize,
    key_prefix: []const u8 = "",
    cache_vectors: bool = false,

    fn provider(self: *SourceCandidateProvider) resolver_lib.CandidateProvider {
        return .{ .ptr = self, .vtable = &vtable };
    }
    const vtable = resolver_lib.CandidateProvider.VTable{ .candidates_for = candidatesFor, .candidates_for_batch = candidatesForBatch };

    const BatchDocuments = struct {
        alloc: std.mem.Allocator,
        docs: std.StringHashMapUnmanaged([]const u8) = .empty,
        keys: std.ArrayListUnmanaged([]const u8) = .empty,
        limit: usize = 0,

        fn consume(ctx: *anyopaque, key: []const u8, value: []const u8) anyerror!void {
            const self: *@This() = @ptrCast(@alignCast(ctx));
            if (self.limit > 0 and self.keys.items.len >= self.limit) return error.CandidateLimitReached;
            const owned_key = try self.alloc.dupe(u8, key);
            try self.docs.put(self.alloc, owned_key, try self.alloc.dupe(u8, value));
            try self.keys.append(self.alloc, owned_key);
        }
    };

    const RedirectBatch = struct {
        requested: std.StringArrayHashMapUnmanaged(void) = .empty,
        found: BatchDocuments,
    };

    fn collectKeys(self: *SourceCandidateProvider, collected: *BatchDocuments, keys: []const []const u8) !void {
        if (keys.len == 0) return;
        if (self.source.vtable.get_many) |get_many| {
            try get_many(self.source.ptr, collected.alloc, self.table, keys, collected, BatchDocuments.consume);
        } else {
            for (keys) |key| if (try self.source.get(collected.alloc, self.table, key)) |raw|
                try BatchDocuments.consume(collected, key, raw);
        }
    }

    fn redirectAllowed(self: *const SourceCandidateProvider, table: ?[]const u8, key: []const u8) bool {
        return self.key_prefix.len == 0 or ((table == null or std.mem.eql(u8, table.?, self.table)) and std.mem.startsWith(u8, key, self.key_prefix));
    }

    fn candidatesForBatch(ptr: *anyopaque, alloc: std.mem.Allocator, entities: []const resolver_lib.ExtractedEntity, lists: [][]const resolver_lib.Candidate) anyerror!void {
        const self: *SourceCandidateProvider = @ptrCast(@alignCast(ptr));
        var scratch = std.heap.ArenaAllocator.init(alloc);
        defer scratch.deinit();
        const a = scratch.allocator();
        const keys = try a.alloc([]const u8, entities.len);
        var unique = std.StringArrayHashMapUnmanaged(void).empty;
        const blocking = if (self.resolver.scorer) |scorer| scorer.blocking else null;
        var lexical: std.ArrayList(CandidateSource.NearestQuery) = .empty;
        var queries: std.ArrayList(CandidateSource.NearestQuery) = .empty;
        const fields = try self.resolver.candidateFields(a);
        const vector_fields = try self.resolver.candidateVectorFields(a);
        for (entities, keys) |entity, *key| {
            if (self.mode == .ann) {
                const vector = entity.embedding orelse {
                    key.* = "";
                    continue;
                };
                key.* = try std.fmt.allocPrint(a, "{x}:{s}", .{ &(try resolver_lib.fingerprint(a, vector)), if (blocking != null) entity.text else "" });
                const slot = try unique.getOrPut(a, key.*);
                if (!slot.found_existing) if (blocking) |b| {
                    try lexical.append(a, .{ .index_name = b.index, .lexical = .{ .field = b.field, .text = entity.text, .vector_index = self.ann_index_name }, .embedding = vector, .k = self.candidate_limit, .key_prefix = self.key_prefix, .vector_fields = vector_fields, .fields = fields, .cache_vectors = self.cache_vectors });
                };
                if (!slot.found_existing) try queries.append(a, .{ .index_name = self.ann_index_name, .embedding = vector, .k = self.candidate_limit, .key_prefix = self.key_prefix, .vector_fields = vector_fields, .fields = fields, .cache_vectors = self.cache_vectors });
            } else {
                const rendered = try self.resolver.renderKeyAlloc(a, entity);
                key.* = if (self.mode == .prefix) candidatePrefix(rendered, self.key_prefix) else rendered;
                try unique.put(a, key.*, {});
            }
        }
        var collected = BatchDocuments{ .alloc = a };
        var prefixes = std.StringHashMapUnmanaged([]const []const u8).empty;
        if (self.mode == .ann) {
            var offset: usize = 0;
            while (offset < queries.items.len) {
                const end = @min(offset + 64, queries.items.len);
                // An unavailable index cannot establish absence of a match.
                const found = try self.source.nearestMany(a, self.table, queries.items[offset..end]);
                if (found.len != end - offset) return error.InvalidArgument;
                const matches = if (blocking != null) try self.source.nearestMany(a, self.table, lexical.items[offset..end]) else null;
                if (matches) |rows| if (rows.len != found.len) return error.InvalidArgument;
                for (found, unique.keys()[offset..end], 0..) |documents, query_key, row| {
                    if (documents.len > self.candidate_limit) return error.InvalidArgument;
                    var selected: std.StringArrayHashMapUnmanaged(void) = .empty;
                    for (documents) |doc| {
                        if (!collected.docs.contains(doc.key)) try BatchDocuments.consume(&collected, doc.key, doc.json);
                        try selected.put(a, doc.key, {});
                    }
                    if (matches) |rows| {
                        if (rows[row].len > self.candidate_limit) return error.InvalidArgument;
                        for (rows[row]) |doc| {
                            if (!collected.docs.contains(doc.key)) try BatchDocuments.consume(&collected, doc.key, doc.json);
                            try selected.put(a, doc.key, {});
                        }
                    }
                    try prefixes.put(a, query_key, try a.dupe([]const u8, selected.keys()));
                }
                offset = end;
            }
        } else if (self.mode == .exact_key) {
            try self.collectKeys(&collected, unique.keys());
        } else {
            collected.limit = self.candidate_limit;
            for (unique.keys()) |prefix| {
                collected.keys = .empty;
                self.source.scanPrefix(a, self.table, prefix, .{ .limit = self.candidate_limit }, &collected, BatchDocuments.consume) catch |err| switch (err) {
                    error.ScanUnsupported, error.CandidateLimitReached => {},
                    else => return err,
                };
                try prefixes.put(a, prefix, collected.keys.items);
            }
        }
        // Hydrate distinct one-hop redirect destinations in a second bulk pass.
        // An absent destination stays absent for this work unit, including when
        // many mentions or aliases point at it.
        var redirects = std.StringArrayHashMapUnmanaged(void).empty;
        var external_redirects = std.StringArrayHashMapUnmanaged(RedirectBatch).empty;
        var documents = collected.docs.valueIterator();
        while (documents.next()) |raw| {
            if (try jsonStringFieldAlloc(a, raw.*, "merged_into")) |key| {
                const target_table = try jsonStringFieldAlloc(a, raw.*, "merged_into_table");
                if (!self.redirectAllowed(target_table, key)) continue;
                if ((target_table == null or std.mem.eql(u8, target_table.?, self.table)) and !collected.docs.contains(key)) {
                    try redirects.put(a, key, {});
                } else if (target_table) |table| {
                    if (!std.mem.eql(u8, table, self.table)) {
                        const batch = try external_redirects.getOrPut(a, table);
                        if (!batch.found_existing) batch.value_ptr.* = .{ .found = .{ .alloc = a } };
                        try batch.value_ptr.requested.put(a, key, {});
                    }
                }
            }
        }
        collected.limit = 0;
        collected.keys = .empty;
        try self.collectKeys(&collected, redirects.keys());
        // Fetch each external survivor once per work unit. Grouping by table
        // keeps cross-table redirects on the bounded bulk read path too.
        for (external_redirects.keys(), external_redirects.values()) |table, *batch| {
            if (self.source.vtable.get_many) |get_many| {
                try get_many(self.source.ptr, a, table, batch.requested.keys(), &batch.found, BatchDocuments.consume);
            } else {
                for (batch.requested.keys()) |key| {
                    if (try self.source.get(a, table, key)) |raw|
                        try BatchDocuments.consume(&batch.found, key, raw);
                }
            }
        }
        var prepared = std.StringHashMapUnmanaged([]const resolver_lib.Candidate).empty;
        for (unique.keys()) |key| {
            var candidates = std.ArrayListUnmanaged(resolver_lib.Candidate).empty;
            const selected: []const []const u8 = if (self.mode == .exact_key) &.{key} else prefixes.get(key).?;
            for (selected) |candidate_key| {
                if (!self.redirectAllowed(null, candidate_key)) continue;
                if (collected.docs.get(candidate_key)) |raw| {
                    const resolved_key = try jsonStringFieldAlloc(a, raw, "merged_into");
                    const target_table = try jsonStringFieldAlloc(a, raw, "merged_into_table");
                    if (resolved_key) |key_ref| if (!self.redirectAllowed(target_table, key_ref)) continue;
                    const resolved_raw = if (resolved_key) |rk|
                        if (target_table) |target|
                            if (!std.mem.eql(u8, target, self.table)) external_redirects.get(target).?.found.docs.get(rk) else collected.docs.get(rk)
                        else
                            collected.docs.get(rk)
                    else
                        null;
                    try appendEntityCandidateWithResolved(alloc, self.table, candidate_key, raw, resolved_key, resolved_raw, &candidates);
                }
            }
            try self.referenceVectors(alloc, candidates.items);
            try prepared.put(a, key, candidates.items);
        }
        // Candidate records are immutable; repeated mentions share decoding and
        // allocation while the scorer still evaluates each mention separately.
        for (keys, lists) |key, *list| list.* = prepared.get(key) orelse &.{};
    }

    fn referenceVectors(self: *SourceCandidateProvider, a: std.mem.Allocator, candidates: []resolver_lib.Candidate) !void {
        if (!self.cache_vectors) return;
        const revisions = self.source.vtable.revisions orelse return;
        const revision = (try revisions(self.source.ptr, a, self.table, self.ann_index_name, "")).candidates orelse return;
        for (candidates) |*candidate| {
            var refs: std.ArrayListUnmanaged(resolver_lib.VectorReference) = .empty;
            try refs.appendSlice(a, candidate.vector_refs);
            for (candidate.record.fields) |field| {
                if (field.value != .vector) continue;
                var found = false;
                for (refs.items) |ref| if (std.mem.eql(u8, ref.field, field.name)) {
                    found = true;
                    break;
                };
                if (!found) try refs.append(a, .{ .field = field.name, .table = candidate.doc_ref.table, .index_name = self.ann_index_name, .key = candidate.doc_ref.key, .index_revision = revision, .dimensions = field.value.vector.len });
            }
            candidate.vector_refs = refs.items;
        }
    }

    const ScanCtx = struct {
        allocator: std.mem.Allocator,
        table: []const u8,
        source: CandidateSource,
        source_provider: *const SourceCandidateProvider,
        out: *std.ArrayListUnmanaged(resolver_lib.Candidate),
        limit: usize,
        seen: usize = 0,
        fn consume(ptr: *anyopaque, entity_key: []const u8, value: []const u8) anyerror!void {
            const self: *ScanCtx = @ptrCast(@alignCast(ptr));
            if (self.limit > 0 and self.seen >= self.limit) return error.CandidateLimitReached;
            const resolved_key = try jsonStringFieldAlloc(self.allocator, value, "merged_into");
            defer if (resolved_key) |rk| self.allocator.free(rk);
            const target_table = try jsonStringFieldAlloc(self.allocator, value, "merged_into_table");
            defer if (target_table) |name| self.allocator.free(name);
            const resolved_raw = if (resolved_key) |rk| if (self.source_provider.redirectAllowed(target_table, rk)) try self.source.get(self.allocator, target_table orelse self.table, rk) else null else null;
            defer if (resolved_raw) |raw| self.allocator.free(raw);
            try appendEntityCandidateWithResolved(self.allocator, self.table, entity_key, value, resolved_key, resolved_raw, self.out);
            self.seen += 1;
        }
    };

    fn candidatesFor(
        ptr: *anyopaque,
        allocator: std.mem.Allocator,
        entity: resolver_lib.ExtractedEntity,
        out: *std.ArrayListUnmanaged(resolver_lib.Candidate),
    ) anyerror!void {
        const self: *SourceCandidateProvider = @ptrCast(@alignCast(ptr));
        switch (self.mode) {
            .exact_key => {
                const key = try self.resolver.renderKeyAlloc(allocator, entity);
                defer allocator.free(@constCast(key));
                const raw = (try self.source.get(allocator, self.table, key)) orelse return;
                defer allocator.free(raw);
                const resolved_key = try jsonStringFieldAlloc(allocator, raw, "merged_into");
                defer if (resolved_key) |rk| allocator.free(rk);
                const target_table = try jsonStringFieldAlloc(allocator, raw, "merged_into_table");
                defer if (target_table) |name| allocator.free(name);
                const resolved_raw = if (resolved_key) |rk| if (self.redirectAllowed(target_table, rk)) try self.source.get(allocator, target_table orelse self.table, rk) else null else null;
                defer if (resolved_raw) |rv| allocator.free(rv);
                try appendEntityCandidateWithResolved(allocator, self.table, key, raw, resolved_key, resolved_raw, out);
            },
            .prefix => {
                const key = try self.resolver.renderKeyAlloc(allocator, entity);
                defer allocator.free(@constCast(key));
                const prefix = candidatePrefix(key, self.key_prefix);
                var ctx = ScanCtx{ .allocator = allocator, .table = self.table, .source = self.source, .source_provider = self, .out = out, .limit = self.candidate_limit };
                self.source.scanPrefix(allocator, self.table, prefix, .{ .limit = self.candidate_limit }, &ctx, ScanCtx.consume) catch |e| switch (e) {
                    error.ScanUnsupported => return,
                    error.CandidateLimitReached => return,
                    else => return e,
                };
            },
            .ann => {
                if (self.resolver.scorer != null and self.resolver.scorer.?.blocking != null) {
                    var lists: [1][]const resolver_lib.Candidate = undefined;
                    try candidatesForBatch(ptr, allocator, &.{entity}, &lists);
                    try out.appendSlice(allocator, lists[0]);
                    return;
                }
                const emb = entity.embedding orelse return;
                var ctx = ScanCtx{ .allocator = allocator, .table = self.table, .source = self.source, .source_provider = self, .out = out, .limit = self.candidate_limit };
                try self.source.nearest(allocator, self.table, .{
                    .index_name = self.ann_index_name,
                    .cache_vectors = self.cache_vectors,
                    .embedding = emb,
                    .k = self.candidate_limit,
                    .key_prefix = self.key_prefix,
                    .vector_fields = try self.resolver.candidateVectorFields(allocator),
                }, &ctx, ScanCtx.consume);
            },
        }
    }
};

fn annIndexName(cfg: *const ResolverConfig) []const u8 {
    if (cfg.candidate_ann_index.len > 0) return cfg.candidate_ann_index;
    return cfg.name_embedding;
}

fn candidateLimit(cfg: *const ResolverConfig) usize {
    return if (cfg.candidate_limit > 0) cfg.candidate_limit else default_candidate_limit;
}

/// "exact_key" blocking: look up the rendered canonical key as an existing
/// entity (by document key through the store seam). Reads whatever the worker's
/// store can see; cross-shard entity tables need distributed reads (phase 2).
const ExactKeyCandidateProvider = struct {
    key_prefix: []const u8 = "",
    store: resolver_lib.ArtifactStore,
    resolver: *const resolver_lib.Resolver,
    table: []const u8,

    fn provider(self: *ExactKeyCandidateProvider) resolver_lib.CandidateProvider {
        return .{ .ptr = self, .vtable = &vtable };
    }
    const vtable = resolver_lib.CandidateProvider.VTable{ .candidates_for = candidatesFor };
    fn candidatesFor(
        ptr: *anyopaque,
        allocator: std.mem.Allocator,
        entity: resolver_lib.ExtractedEntity,
        out: *std.ArrayListUnmanaged(resolver_lib.Candidate),
    ) anyerror!void {
        const self: *ExactKeyCandidateProvider = @ptrCast(@alignCast(ptr));
        const key = try self.resolver.renderKeyAlloc(allocator, entity);
        defer allocator.free(@constCast(key));
        const raw = (try entityRawFromStore(allocator, self.store, key)) orelse return;
        defer allocator.free(raw);
        const resolved_key = try jsonStringFieldAlloc(allocator, raw, "merged_into");
        defer if (resolved_key) |rk| allocator.free(rk);
        const target_table = try jsonStringFieldAlloc(allocator, raw, "merged_into_table");
        defer if (target_table) |name| allocator.free(name);
        const resolved_raw = if (resolved_key) |rk|
            if ((target_table == null or std.mem.eql(u8, target_table.?, self.table)) and (self.key_prefix.len == 0 or std.mem.startsWith(u8, rk, self.key_prefix))) try entityRawFromStore(allocator, self.store, rk) else null
        else
            null;
        defer if (resolved_raw) |rv| allocator.free(rv);
        try appendEntityCandidateWithResolved(allocator, self.table, key, raw, resolved_key, resolved_raw, out);
    }
};

/// "prefix" blocking: scan the entity key range under the rendered key's label
/// namespace and offer every entity as a candidate for the scorer to rank, so a
/// typo'd mention can link to an existing entity with a different key. Suited to
/// modest entity tables; ANN blocking is the large-table successor.
const PrefixCandidateProvider = struct {
    store: resolver_lib.ArtifactStore,
    resolver: *const resolver_lib.Resolver,
    table: []const u8,
    candidate_limit: usize = default_candidate_limit,
    key_prefix: []const u8 = "",

    fn provider(self: *PrefixCandidateProvider) resolver_lib.CandidateProvider {
        return .{ .ptr = self, .vtable = &vtable };
    }
    const vtable = resolver_lib.CandidateProvider.VTable{ .candidates_for = candidatesFor };

    const ScanCtx = struct {
        allocator: std.mem.Allocator,
        table: []const u8,
        store: resolver_lib.ArtifactStore,
        key_prefix: []const u8 = "",
        out: *std.ArrayListUnmanaged(resolver_lib.Candidate),
        limit: usize,
        seen: usize = 0,

        fn consume(ptr: *anyopaque, key: []const u8, value: []const u8) anyerror!void {
            const self: *ScanCtx = @ptrCast(@alignCast(ptr));
            if (self.limit > 0 and self.seen >= self.limit) return error.CandidateLimitReached;
            const entity_key = (try internal_keys.decodeStoredDocumentRowKeyAlloc(self.allocator, key)) orelse return;
            defer self.allocator.free(entity_key);
            const logical_value = try self.store.materializeRow(self.allocator, key, value);
            defer self.allocator.free(logical_value);
            const resolved_key = try jsonStringFieldAlloc(self.allocator, logical_value, "merged_into");
            defer if (resolved_key) |rk| self.allocator.free(rk);
            const target_table = try jsonStringFieldAlloc(self.allocator, logical_value, "merged_into_table");
            defer if (target_table) |name| self.allocator.free(name);
            const resolved_raw = if (resolved_key) |rk|
                if ((target_table == null or std.mem.eql(u8, target_table.?, self.table)) and (self.key_prefix.len == 0 or std.mem.startsWith(u8, rk, self.key_prefix))) try entityRawFromStore(self.allocator, self.store, rk) else null
            else
                null;
            defer if (resolved_raw) |rv| self.allocator.free(rv);
            try appendEntityCandidateWithResolved(self.allocator, self.table, entity_key, logical_value, resolved_key, resolved_raw, self.out);
            self.seen += 1;
        }
    };

    fn candidatesFor(
        ptr: *anyopaque,
        allocator: std.mem.Allocator,
        entity: resolver_lib.ExtractedEntity,
        out: *std.ArrayListUnmanaged(resolver_lib.Candidate),
    ) anyerror!void {
        const self: *PrefixCandidateProvider = @ptrCast(@alignCast(ptr));
        const key = try self.resolver.renderKeyAlloc(allocator, entity);
        defer allocator.free(@constCast(key));
        const prefix = candidatePrefix(key, self.key_prefix);

        const lower = try internal_keys.documentRangeLowerAlloc(allocator, prefix);
        defer allocator.free(lower);
        const upper = (try internal_keys.documentRangeUpperAlloc(allocator, prefix)) orelse return;
        defer allocator.free(upper);

        var ctx = ScanCtx{ .allocator = allocator, .table = self.table, .store = self.store, .key_prefix = self.key_prefix, .out = out, .limit = self.candidate_limit };
        self.store.scanPrefix(lower, upper, &ctx, ScanCtx.consume) catch |e| switch (e) {
            error.ScanUnsupported => return,
            error.CandidateLimitReached => return,
            else => return e,
        };
    }
};

fn entityRawFromStore(allocator: std.mem.Allocator, store: resolver_lib.ArtifactStore, entity_key: []const u8) !?[]u8 {
    const row_store_key = try relational_store.keyAlloc(allocator, entity_key);
    defer allocator.free(row_store_key);
    if (try store.get(allocator, row_store_key)) |packed_row| {
        defer allocator.free(packed_row);
        return try store.materializeRow(allocator, row_store_key, packed_row);
    }
    const doc_store_key = try internal_keys.documentKeyAlloc(allocator, entity_key);
    defer allocator.free(doc_store_key);
    return try store.get(allocator, doc_store_key);
}

/// Shared dependency expansion for local and ordered publication. The caller's
/// arena owns appended extraction keys. Descriptor updates never become sources
/// of their own or wait for another producer during resolution.
pub fn appendDescriptionSources(a: Allocator, resolvers: []const ResolverConfig, key: []const u8, out: *std.ArrayList([]const u8)) !void {
    var dependency = (try parseSourceArtifactKeyAlloc(a, key)) orelse return;
    defer dependency.deinit(a);
    if (dependency.source_artifact_kind != .asset) return;
    for (resolvers) |cfg| {
        if (cfg.adjudicate_json.len == 0) continue;
        const policy = try resolver_lib.adjudication.Config.parse(a, cfg.adjudicate_json);
        defer policy.deinit();
        const artifact = policy.value.description_inputs.mention_artifact orelse continue;
        if (!std.mem.eql(u8, artifact, dependency.artifact_name)) continue;
        const source_key = try internal_keys.artifactNamedPrefixAlloc(a, dependency.doc_key, "asset", cfg.source_artifact);
        try appendUniqueSource(a, out, source_key);
    }
}
fn appendUniqueSource(a: Allocator, out: *std.ArrayList([]const u8), key: []const u8) !void {
    for (out.items) |existing| if (std.mem.eql(u8, existing, key)) return;
    try out.append(a, key);
}

test "resolver adjudication description dependencies redrive owning extraction once" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const scratch = arena.allocator();
    const policy =
        \\{"decider":{"provider":"antfly","model":"fixture"},"template":"{{m.text}} / {{c.canonical_name}}","question":{"type":"choice","name":"same","instructions":"Are these the same entity?","choices":[{"value":"same"},{"value":"different"}]},"accept":{"choice":"same","min_probability":0.9},"description_inputs":{"mention_artifact":"descriptions"}}
    ;
    const config: ResolverConfig = .{ .name = "concepts", .table = "entities", .source_artifact = "kg", .resolution_artifact = "resolved", .key_template = "{{_entity.text}}", .scorer_json = "{\"comparisons\":[]}", .adjudicate_json = policy };
    try config.validate();
    var sources: std.ArrayList([]const u8) = .empty;
    const dependency = try internal_keys.artifactNamedPrefixAlloc(scratch, "source", "asset", "descriptions");
    const expected = try internal_keys.artifactNamedPrefixAlloc(scratch, "source", "asset", "kg");
    try appendDescriptionSources(scratch, &.{config}, dependency, &sources);
    try appendDescriptionSources(scratch, &.{config}, dependency, &sources);
    try testing.expectEqual(@as(usize, 1), sources.items.len);
    try testing.expectEqualStrings(expected, sources.items[0]);
    var invalid = config;
    invalid.source_artifact_kind = .chunk;
    try testing.expectError(error.InvalidResolverConfig, invalid.validate());
}

/// Process every changed extraction artifact in a replay record. Changed
/// resolution artifacts are committed atomically with full graph+promotion
/// replay; unchanged identity decisions emit a graph-only reconciliation for
/// source-dependent metadata without repeating remote entity promotion.
pub fn processRecordKeys(
    gpa: std.mem.Allocator,
    resolvers: []const ResolverConfig,
    source_store: resolver_lib.ArtifactStore,
    provider: ?resolver_lib.CandidateProvider,
    changed_artifact_keys: []const []const u8,
    write_ctx: *anyopaque,
    write_fn: DerivedRecordWriter,
    candidate_source: ?CandidateSource,
    embedder: ?embedder_mod.DenseEmbedder,
) !void {
    var tracked: TrackingStore = .{ .inner = source_store, .reads = .init(gpa) };
    defer tracked.reads.deinit();
    const store = tracked.store();
    var pending: PendingRecordCommit = .{};
    defer pending.deinit(gpa);

    var dependency_arena = std.heap.ArenaAllocator.init(gpa);
    defer dependency_arena.deinit();
    const scratch = dependency_arena.allocator();
    var source_keys: std.ArrayList([]const u8) = .empty;
    for (changed_artifact_keys) |key| {
        try appendDescriptionSources(scratch, resolvers, key, &source_keys);
        try appendUniqueSource(scratch, &source_keys, key);
    }
    for (source_keys.items) |key| {
        _ = try processChangedExtractionForAllResolvers(gpa, resolvers, store, provider, key, candidate_source, embedder, &pending);
    }

    // A changed RESOLUTION artifact re-drives its source extraction for every
    // consuming resolver: compositional event identity composes sibling
    // canonical keys (see siblingResolutionsJsonAlloc), so the event resolver
    // must recompute once the entity resolution lands or merges. The chain
    // terminates because recomputing the writer itself yields identical bytes
    // with a proven handoff (`.unchanged`), which emits no resolution-hinted
    // record.
    var redrive_keys = std.ArrayListUnmanaged([]u8).empty;
    defer {
        for (redrive_keys.items) |key| gpa.free(key);
        redrive_keys.deinit(gpa);
    }
    for (changed_artifact_keys) |key| {
        const source_key = (try sourceExtractionKeyForResolutionKeyAlloc(gpa, resolvers, key)) orelse continue;
        // Only a LIVE resolution artifact re-drives. A deleted one is
        // resolver retirement: recomputing would resurrect the artifacts the
        // retirement fence just deleted and spin the catalog-removal gate on
        // WriterLocked forever.
        const live = blk: {
            const bytes = (try store.get(gpa, key)) orelse break :blk false;
            gpa.free(bytes);
            break :blk true;
        };
        if (!live) {
            gpa.free(source_key);
            continue;
        }
        var duplicate = false;
        for (changed_artifact_keys) |other| {
            if (std.mem.eql(u8, other, source_key)) {
                duplicate = true;
                break;
            }
        }
        if (!duplicate) for (redrive_keys.items) |other| {
            if (std.mem.eql(u8, other, source_key)) {
                duplicate = true;
                break;
            }
        };
        if (duplicate) {
            gpa.free(source_key);
            continue;
        }
        try redrive_keys.append(gpa, source_key);
    }
    for (redrive_keys.items) |key| {
        _ = try processChangedExtractionForAllResolvers(gpa, resolvers, store, provider, key, candidate_source, embedder, &pending);
    }

    if (pending.full_keys.items.len > 0) {
        _ = try write_fn(write_ctx, .{
            .inputs = tracked.reads.view(),
            .batch = .{ .changed_artifact_keys = pending.full_keys.items },
            .artifact_writes = pending.artifact_writes.items,
            .artifact_deletes = pending.artifact_deletes.items,
            .publish_resolution_handoff = true,
            .graph_reconciliation = if (pending.graph_only_keys.items.len > 0) .{
                .keys = pending.graph_only_keys.items,
                .writes = pending.refresh_writes.items,
            } else null,
        });
        return;
    }
    if (pending.graph_only_keys.items.len > 0) {
        _ = try write_fn(write_ctx, .{
            .inputs = tracked.reads.view(),
            .batch = .{ .changed_artifact_keys = pending.graph_only_keys.items },
            .artifact_writes = pending.refresh_writes.items,
            .publish_resolution_handoff = pending.refresh_writes.items.len > 0,
            .target_hints = &.{.graph},
        });
    }
}

/// Records local inputs actually observed by the resolver, including negative
/// reads and candidate ranges. Never retain the caller's temporary key/value.
const TrackingStore = struct {
    inner: resolver_lib.ArtifactStore,
    reads: replay_read_set.Capture,
    fn store(self: *@This()) resolver_lib.ArtifactStore {
        return .{ .ptr = self, .vtable = &.{ .get = get, .put = put, .delete = delete, .scan_prefix = scan, .materialize_row = materialize } };
    }
    fn get(ptr: *anyopaque, a: Allocator, key: []const u8) anyerror!?[]u8 {
        const self: *@This() = @ptrCast(@alignCast(ptr));
        const value = try self.inner.get(a, key);
        errdefer if (value) |bytes| a.free(bytes);
        try self.reads.notePoint(key, value);
        return value;
    }
    fn put(_: *anyopaque, _: []const u8, _: []const u8) anyerror!void {
        return error.ReadOnly;
    }
    fn delete(_: *anyopaque, _: []const u8) anyerror!void {
        return error.ReadOnly;
    }
    fn materialize(ptr: *anyopaque, a: Allocator, key: []const u8, value: []const u8) anyerror![]u8 {
        const self: *@This() = @ptrCast(@alignCast(ptr));
        return self.inner.materializeRow(a, key, value);
    }
    fn scan(ptr: *anyopaque, lower: []const u8, upper: []const u8, ctx: *anyopaque, consume: *const fn (*anyopaque, []const u8, []const u8) anyerror!void) anyerror!void {
        const self: *@This() = @ptrCast(@alignCast(ptr));
        const Scan = struct {
            hash: std.crypto.hash.Blake3 = .init(.{}),
            last: std.ArrayList(u8) = .empty,
            alloc: Allocator,
            ctx: *anyopaque,
            consume: *const fn (*anyopaque, []const u8, []const u8) anyerror!void,
            fn visit(raw: *anyopaque, key: []const u8, value: []const u8) anyerror!void {
                const scan_ctx: *@This() = @ptrCast(@alignCast(raw));
                replay_read_set.hashEntry(&scan_ctx.hash, key, value);
                scan_ctx.last.clearRetainingCapacity();
                try scan_ctx.last.appendSlice(scan_ctx.alloc, key);
                try scan_ctx.consume(scan_ctx.ctx, key, value);
            }
        };
        const a = self.reads.arena.allocator();
        var scan_ctx: Scan = .{ .alloc = a, .ctx = ctx, .consume = consume };
        self.inner.scanPrefix(lower, upper, &scan_ctx, Scan.visit) catch |err| {
            // A candidate limit can stop the scan early. Validate only its
            // observed prefix, including the entry that stopped the callback.
            if (scan_ctx.last.items.len > 0) {
                try scan_ctx.last.append(a, 0);
                try self.reads.noteRange(lower, scan_ctx.last.items, replay_read_set.finish(&scan_ctx.hash));
            }
            return err;
        };
        try self.reads.noteRange(lower, upper, replay_read_set.finish(&scan_ctx.hash));
    }
};

/// Native admission regression: negative reads, range phantoms and early-stop
/// bounds must survive the erased store used by production resolution.
pub fn testReplayReadTracking(source: backend_erased.Store) !void {
    var store = source;
    const a = std.testing.allocator;
    const Writer = struct {
        fn put(s: backend_erased.Store, key: []const u8, value: []const u8) !void {
            var borrowed_store = s;
            var txn = try borrowed_store.beginWrite();
            errdefer txn.abort();
            try txn.put(key, value);
            try txn.commit();
        }
    };
    var borrowed = store;
    var adapter: DbArtifactStore(backend_erased.Store) = .{ .store = &borrowed };
    var tracked: TrackingStore = .{ .inner = adapter.artifactStore(), .reads = .init(a) };
    defer tracked.reads.deinit();
    try Writer.put(store, "read-range/a", "one");
    try Writer.put(store, "read-range/c", "three");
    const value = (try tracked.store().get(a, "read-range/a")).?;
    defer a.free(value);
    try std.testing.expect((try tracked.store().get(a, "read-missing")) == null);
    {
        var read = try store.beginRead();
        defer read.abort();
        try tracked.reads.view().validate(&read);
    }
    try Writer.put(store, "unrelated", "ok");
    {
        var read = try store.beginRead();
        defer read.abort();
        try tracked.reads.view().validate(&read);
    }
    try Writer.put(store, "read-missing", "appeared");
    {
        var read = try store.beginRead();
        defer read.abort();
        try std.testing.expectError(error.EnrichmentWaitCanceled, tracked.reads.view().validate(&read));
    }
    const Consume = struct {
        fn all(_: *anyopaque, _: []const u8, _: []const u8) anyerror!void {}
        fn first(_: *anyopaque, _: []const u8, _: []const u8) anyerror!void {
            return error.TestScanDone;
        }
    };
    var dummy: u8 = 0;
    var full: TrackingStore = .{ .inner = adapter.artifactStore(), .reads = .init(a) };
    defer full.reads.deinit();
    try full.store().scanPrefix("read-range/", "read-range0", &dummy, Consume.all);
    {
        var read = try store.beginRead();
        defer read.abort();
        try full.reads.view().validate(&read);
    }
    try Writer.put(store, "read-range/b", "phantom");
    {
        var read = try store.beginRead();
        defer read.abort();
        try std.testing.expectError(error.EnrichmentWaitCanceled, full.reads.view().validate(&read));
    }
    var limited: TrackingStore = .{ .inner = adapter.artifactStore(), .reads = .init(a) };
    defer limited.reads.deinit();
    try std.testing.expectError(error.TestScanDone, limited.store().scanPrefix("read-range/", "read-range0", &dummy, Consume.first));
    try Writer.put(store, "read-range/z", "outside observed prefix");
    {
        var read = try store.beginRead();
        defer read.abort();
        try limited.reads.view().validate(&read);
    }
    try Writer.put(store, "read-range/0", "new earlier candidate");
    {
        var read = try store.beginRead();
        defer read.abort();
        try std.testing.expectError(error.EnrichmentWaitCanceled, limited.reads.view().validate(&read));
    }
}

/// Map a changed resolution-artifact key back to the source extraction
/// artifact it was resolved from, or null when the key is not a resolution
/// artifact of any configured resolver. A chunk- or unit-scoped resolution
/// embeds the full source artifact key as its scope; a document-scoped one
/// rebuilds the asset key from the owning resolver's source artifact name.
pub fn sourceExtractionKeyForResolutionKeyAlloc(
    gpa: std.mem.Allocator,
    resolvers: []const ResolverConfig,
    changed_key: []const u8,
) !?[]u8 {
    const parsed = (try internal_keys.parseResolutionArtifactKeyAlloc(gpa, changed_key)) orelse return null;
    defer {
        gpa.free(parsed.doc_key);
        gpa.free(parsed.artifact_name);
    }
    const cfg = resolverForResolutionArtifact(resolvers, parsed.artifact_name) orelse return null;
    if (try parseSourceArtifactKeyAlloc(gpa, parsed.doc_key)) |scoped| {
        var owned = scoped;
        owned.deinit(gpa);
        return try gpa.dupe(u8, parsed.doc_key);
    }
    return try internal_keys.artifactNamedPrefixAlloc(gpa, parsed.doc_key, "asset", cfg.source_artifact);
}

pub const ReresolveEnqueueResult = struct {
    queued: usize = 0,
    sequence: u64 = 0,
    complete: bool = true,
    /// Last source-index marker key scanned; caller owns it and may persist it
    /// as the exclusive resume point for the next bounded marker-index window.
    resume_after: ?[]u8 = null,
    /// Last primary-store key scanned by the source-index repair cursor.
    repair_resume_after: ?[]u8 = null,
    source_index_complete: bool = true,
    repair_complete: bool = true,

    pub fn deinit(self: *ReresolveEnqueueResult, alloc: std.mem.Allocator) void {
        if (self.resume_after) |key| alloc.free(key);
        if (self.repair_resume_after) |key| alloc.free(key);
        self.* = undefined;
    }
};

pub const default_max_reresolve_records_per_window: usize = 256;

fn appendUniqueBorrowedString(alloc: std.mem.Allocator, list: *std.ArrayListUnmanaged([]const u8), value: []const u8) !void {
    if (value.len == 0) return;
    for (list.items) |existing| {
        if (std.mem.eql(u8, existing, value)) return;
    }
    try list.append(alloc, value);
}

const SourceSubscription = struct {
    kind: SourceArtifactKind,
    artifact_name: []const u8,

    fn matches(self: SourceSubscription, parsed: ParsedSourceArtifactKey) bool {
        return self.kind.matches(parsed.source_artifact_kind) and std.mem.eql(u8, self.artifact_name, parsed.artifact_name);
    }
};

fn appendUniqueSourceSubscription(
    alloc: std.mem.Allocator,
    list: *std.ArrayListUnmanaged(SourceSubscription),
    value: SourceSubscription,
) !void {
    if (value.artifact_name.len == 0) return;
    for (list.items) |existing| {
        if (existing.kind == value.kind and std.mem.eql(u8, existing.artifact_name, value.artifact_name)) return;
    }
    try list.append(alloc, value);
}

fn sourceArtifactInSet(source_artifacts: []const SourceSubscription, parsed: ParsedSourceArtifactKey) bool {
    for (source_artifacts) |source_artifact| {
        if (source_artifact.matches(parsed)) return true;
    }
    return false;
}

fn assetSourceIndexMarkerKeyForAssetKeyAlloc(alloc: std.mem.Allocator, artifact_key: []const u8) !?[]u8 {
    var parsed = (try parseSourceArtifactKeyAlloc(alloc, artifact_key)) orelse return null;
    defer parsed.deinit(alloc);
    if (!std.mem.eql(u8, parsed.resolution_scope_key, parsed.doc_key)) return null;
    return try internal_keys.assetArtifactSourceIndexKeyAlloc(alloc, parsed.artifact_name, parsed.doc_key);
}

fn enqueueChangedArtifactKeys(
    keys: *std.ArrayListUnmanaged([]const u8),
    write_ctx: *anyopaque,
    write_fn: DerivedRecordWriter,
) !u64 {
    if (keys.items.len == 0) return 0;
    return try write_fn(write_ctx, .{ .batch = .{ .changed_artifact_keys = keys.items } });
}

/// Record a review decision and enqueue the source extraction artifact(s) for
/// normal replay-driven re-resolution. This keeps human curation durable without
/// doing resolver/promotion work inline with the curation write.
pub fn recordReviewDecisionAndEnqueue(
    gpa: std.mem.Allocator,
    store: resolver_lib.ArtifactStore,
    doc_key: []const u8,
    source_artifact: []const u8,
    resolution_artifact: []const u8,
    local_id: []const u8,
    decision: resolver_lib.Decision,
    table: []const u8,
    key: []const u8,
    write_ctx: *anyopaque,
    write_fn: DerivedRecordWriter,
) !u64 {
    try recordReviewDecision(gpa, store, doc_key, source_artifact, resolution_artifact, local_id, decision, table, key);

    var journal_keys = std.ArrayListUnmanaged([]const u8).empty;
    defer {
        for (journal_keys.items) |k| gpa.free(@constCast(k));
        journal_keys.deinit(gpa);
    }
    try journal_keys.append(gpa, try internal_keys.artifactNamedPrefixAlloc(gpa, doc_key, "asset", source_artifact));
    return try enqueueChangedArtifactKeys(&journal_keys, write_ctx, write_fn);
}

/// Legacy unit-test helper for direct full-corpus re-resolution. Production
/// config-generation backfills must use `enqueueReresolveBacklogWindow` so work
/// stays bounded and flows through the replay pipeline.
fn reresolveAll(
    gpa: std.mem.Allocator,
    store: resolver_lib.ArtifactStore,
    resolvers: []const ResolverConfig,
    candidate_source: ?CandidateSource,
    embedder: ?embedder_mod.DenseEmbedder,
    write_ctx: *anyopaque,
    write_fn: DerivedRecordWriter,
) !usize {
    var asset_keys = std.ArrayListUnmanaged([]const u8).empty;
    defer {
        for (asset_keys.items) |k| gpa.free(@constCast(k));
        asset_keys.deinit(gpa);
    }

    const Collector = struct {
        gpa: std.mem.Allocator,
        resolvers: []const ResolverConfig,
        out: *std.ArrayListUnmanaged([]const u8),

        fn consume(ptr: *anyopaque, key: []const u8, value: []const u8) anyerror!void {
            _ = value;
            const self: *@This() = @ptrCast(@alignCast(ptr));
            var parsed = (try parseSourceArtifactKeyAlloc(self.gpa, key)) orelse return;
            defer parsed.deinit(self.gpa);
            if (!resolverConsumesArtifact(self.resolvers, parsed.source_artifact_kind, parsed.artifact_name)) return;
            try self.out.append(self.gpa, try self.gpa.dupe(u8, key));
        }
    };
    var collector = Collector{ .gpa = gpa, .resolvers = resolvers, .out = &asset_keys };
    // All user keys live in [user_namespace, user_namespace+1); asset artifacts
    // are a subset filtered by the collector.
    const lower = [_]u8{internal_keys.user_namespace};
    const upper = [_]u8{internal_keys.user_namespace + 1};
    store.scanPrefix(lower[0..], upper[0..], &collector, Collector.consume) catch |err| switch (err) {
        error.ScanUnsupported => return 0,
        else => return err,
    };

    if (asset_keys.items.len == 0) return 0;
    try processRecordKeys(
        gpa,
        resolvers,
        store,
        null,
        asset_keys.items,
        write_ctx,
        write_fn,
        candidate_source,
        embedder,
    );
    return asset_keys.items.len;
}

/// Enqueue one bounded window of existing extraction artifacts for re-resolution.
/// The actual resolver work then flows through the normal replay stage, preserving
/// ordering, checkpointing, promotion, and graph materialization semantics.
fn repairAssetSourceIndexWindow(
    gpa: std.mem.Allocator,
    store: resolver_lib.ArtifactStore,
    source_artifacts: []const SourceSubscription,
    resume_after: ?[]const u8,
    max_records: usize,
    out: *std.ArrayListUnmanaged([]const u8),
    resolvers: []const ResolverConfig,
    deadline_ns: ?u64,
    marker_repairs: *std.ArrayListUnmanaged(ArtifactWrite),
) !ReresolveEnqueueResult {
    const limit = if (max_records > 0) max_records else default_max_reresolve_records_per_window;
    var candidate_keys = std.ArrayListUnmanaged([]const u8).empty;
    defer {
        for (candidate_keys.items) |key| gpa.free(@constCast(key));
        candidate_keys.deinit(gpa);
    }

    const Collector = struct {
        gpa: std.mem.Allocator,
        source_artifacts: []const SourceSubscription,
        resume_after: ?[]const u8,
        limit: usize,
        deadline_ns: ?u64,
        scanned: usize = 0,
        candidates: *std.ArrayListUnmanaged([]const u8),
        last_scan_key: ?[]u8 = null,
        limit_reached: bool = false,

        fn consume(ptr: *anyopaque, key: []const u8, value: []const u8) anyerror!void {
            _ = value;
            const self: *@This() = @ptrCast(@alignCast(ptr));
            if (self.resume_after) |resume_key_value| {
                if (std.mem.order(u8, key, resume_key_value) != .gt) return;
            }
            if (self.scanned >= self.limit or backfillDeadlineReached(self.deadline_ns)) {
                self.limit_reached = true;
                return error.ReresolveWindowFull;
            }
            self.scanned += 1;
            if (self.last_scan_key) |previous| self.gpa.free(previous);
            self.last_scan_key = null;
            self.last_scan_key = try self.gpa.dupe(u8, key);

            var parsed = (try parseSourceArtifactKeyAlloc(self.gpa, key)) orelse return;
            defer parsed.deinit(self.gpa);
            if (!sourceArtifactInSet(self.source_artifacts, parsed)) return;
            try appendOwnedKey(self.gpa, self.candidates, key);
        }
    };

    var collector = Collector{
        .gpa = gpa,
        .source_artifacts = source_artifacts,
        .resume_after = resume_after,
        .limit = limit,
        .deadline_ns = deadline_ns,
        .candidates = &candidate_keys,
    };
    errdefer if (collector.last_scan_key) |key| gpa.free(key);

    const root_lower = [_]u8{internal_keys.user_namespace};
    const lower: []const u8 = if (resume_after) |resume_key_value| resume_key_value else root_lower[0..];
    const upper = [_]u8{internal_keys.user_namespace + 1};
    store.scanPrefix(lower, upper[0..], &collector, Collector.consume) catch |err| switch (err) {
        error.ScanUnsupported => return .{ .repair_complete = true },
        error.ReresolveWindowFull => {},
        else => return err,
    };

    var queued: usize = 0;
    for (candidate_keys.items, 0..) |asset_key, i| {
        // Discovery and the first candidate form one cooperative unit. Always
        // finish that unit so a short deadline cannot repeatedly discover the
        // same source without making progress. Later candidates remain behind
        // the durable cursor, including any not yet queued or repaired.
        if (i > 0 and backfillDeadlineReached(deadline_ns)) {
            if (collector.last_scan_key) |key| gpa.free(key);
            collector.last_scan_key = null;
            collector.last_scan_key = try gpa.dupe(u8, candidate_keys.items[i - 1]);
            collector.limit_reached = true;
            break;
        }
        var parsed = (try parseSourceArtifactKeyAlloc(gpa, asset_key)) orelse continue;
        defer parsed.deinit(gpa);
        if (parsed.source_artifact_kind == .asset) {
            const marker_key = (try assetSourceIndexMarkerKeyForAssetKeyAlloc(gpa, asset_key)) orelse {
                if (try sourceNeedsReresolve(gpa, store, resolvers, asset_key)) {
                    try appendOwnedKey(gpa, out, asset_key);
                    queued += 1;
                }
                continue;
            };
            defer gpa.free(marker_key);
            const existing = try store.get(gpa, marker_key);
            defer if (existing) |raw| gpa.free(raw);
            if (existing) |raw| {
                if (std.mem.eql(u8, raw, asset_key)) continue;
            }
            try marker_repairs.ensureUnusedCapacity(gpa, 1);
            const repair: ArtifactWrite = blk: {
                const owned_key = try gpa.dupe(u8, marker_key);
                errdefer gpa.free(owned_key);
                break :blk .{ .key = owned_key, .value = try gpa.dupe(u8, asset_key) };
            };
            marker_repairs.appendAssumeCapacity(repair);
        }
        if (try sourceNeedsReresolve(gpa, store, resolvers, asset_key)) {
            try appendOwnedKey(gpa, out, asset_key);
            queued += 1;
        }
    }

    const repair_complete = !collector.limit_reached;
    return .{
        .queued = queued,
        .complete = repair_complete,
        .repair_complete = repair_complete,
        .repair_resume_after = collector.last_scan_key,
    };
}

/// Backfill scans may visit unrelated source streams. Avoid journal writes,
/// candidate searches and inference when every subscriber is already current.
fn sourceNeedsReresolve(gpa: std.mem.Allocator, store: resolver_lib.ArtifactStore, resolvers: []const ResolverConfig, key: []const u8) !bool {
    var source = (try parseSourceArtifactKeyAlloc(gpa, key)) orelse return false;
    defer source.deinit(gpa);
    for (resolvers) |*cfg| {
        if (!resolverMatchesArtifact(cfg, source.source_artifact_kind, source.artifact_name)) continue;
        // Legacy resolvers require a caller-owned config_generation bump.
        // Without a combined revision clock, an equal generation alone cannot
        // prove that a changed config has already been replayed.
        if (cfg.merge_generation == 0 and cfg.resolution_generation == 0) return true;
        const resolution_key = try internal_keys.resolutionArtifactKeyAlloc(gpa, source.resolution_scope_key, cfg.resolution_artifact);
        defer gpa.free(resolution_key);
        const bytes = (try store.get(gpa, resolution_key)) orelse return true;
        defer gpa.free(bytes);
        var parsed = std.json.parseFromSlice(std.json.Value, gpa, bytes, .{}) catch |err| switch (err) {
            error.OutOfMemory => return err,
            else => return true,
        };
        defer parsed.deinit();
        if (parsed.value != .object) return true;
        const revision = parsed.value.object.get("config_generation") orelse return true;
        if (revision == .integer and revision.integer >= 0 and @as(u64, @intCast(revision.integer)) == cfg.effectiveGeneration()) continue;
        // A changed scorer/template cannot affect a source with no routed
        // mentions and no previous decisions to retire. Inspect the immutable
        // extraction, avoiding embeddings, candidates and derived writes.
        const previous = parsed.value.object.get("entities") orelse return true;
        if (previous != .array or previous.array.items.len > 0) return true;
        const extraction = (try store.get(gpa, key)) orelse return true;
        defer gpa.free(extraction);
        var mentions = resolver_lib.parseExtractionEntities(gpa, extraction) catch |err| switch (err) {
            error.OutOfMemory => return err,
            else => return true,
        };
        defer mentions.deinit();
        const excluded = try siblingClaimedLabelsAlloc(gpa, resolvers, cfg);
        defer freeSiblingClaimedLabels(gpa, excluded);
        for (mentions.entities) |mention| {
            if (!cfg.resolvesLabel(mention.label)) continue;
            var sibling_claims = false;
            for (excluded) |label| if (std.mem.eql(u8, label, mention.label)) {
                sibling_claims = true;
                break;
            };
            if (!sibling_claims) return true;
        }
    }
    return false;
}

fn backfillDeadlineReached(deadline_ns: ?u64) bool {
    return if (deadline_ns) |deadline| replayNowNs() >= deadline else false;
}

fn appendOwnedKey(gpa: Allocator, out: *std.ArrayListUnmanaged([]const u8), key: []const u8) !void {
    try out.ensureUnusedCapacity(gpa, 1);
    out.appendAssumeCapacity(try gpa.dupe(u8, key));
}

pub fn enqueueReresolveBacklogWindow(
    gpa: std.mem.Allocator,
    store: resolver_lib.ArtifactStore,
    resolvers: []const ResolverConfig,
    resume_after: ?[]const u8,
    repair_resume_after: ?[]const u8,
    max_records: usize,
    write_ctx: *anyopaque,
    write_fn: DerivedRecordWriter,
) !ReresolveEnqueueResult {
    return enqueueReresolveBacklogWindowUntil(gpa, store, resolvers, resume_after, repair_resume_after, max_records, write_ctx, write_fn, null);
}

fn enqueueReresolveBacklogWindowUntil(
    gpa: std.mem.Allocator,
    store: resolver_lib.ArtifactStore,
    resolvers: []const ResolverConfig,
    resume_after: ?[]const u8,
    repair_resume_after: ?[]const u8,
    max_records: usize,
    write_ctx: *anyopaque,
    write_fn: DerivedRecordWriter,
    deadline_ns: ?u64,
) !ReresolveEnqueueResult {
    const limit = if (max_records > 0) max_records else default_max_reresolve_records_per_window;
    var asset_keys = std.ArrayListUnmanaged([]const u8).empty;
    defer {
        for (asset_keys.items) |k| gpa.free(@constCast(k));
        asset_keys.deinit(gpa);
    }
    var source_subscriptions = std.ArrayListUnmanaged(SourceSubscription).empty;
    defer source_subscriptions.deinit(gpa);
    var asset_source_artifacts = std.ArrayListUnmanaged([]const u8).empty;
    defer asset_source_artifacts.deinit(gpa);
    for (resolvers) |cfg| {
        try appendUniqueSourceSubscription(gpa, &source_subscriptions, .{
            .kind = cfg.source_artifact_kind,
            .artifact_name = cfg.source_artifact,
        });
        if (cfg.source_artifact_kind != .chunk) {
            try appendUniqueBorrowedString(gpa, &asset_source_artifacts, cfg.source_artifact);
        }
    }
    std.mem.sort([]const u8, asset_source_artifacts.items, {}, struct {
        fn lessThan(_: void, a: []const u8, b: []const u8) bool {
            return std.mem.order(u8, a, b) == .lt;
        }
    }.lessThan);

    const Collector = struct {
        gpa: std.mem.Allocator,
        resume_after: ?[]const u8,
        limit: usize,
        scanned: usize = 0,
        store: resolver_lib.ArtifactStore,
        resolvers: []const ResolverConfig,
        deadline_ns: ?u64,
        out: *std.ArrayListUnmanaged([]const u8),
        last_index_key: ?[]u8 = null,
        limit_reached: bool = false,

        fn consume(ptr: *anyopaque, key: []const u8, value: []const u8) anyerror!void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            if (self.resume_after) |resume_key_value| {
                if (std.mem.order(u8, key, resume_key_value) != .gt) return;
            }
            if (self.scanned >= self.limit or backfillDeadlineReached(self.deadline_ns)) {
                self.limit_reached = true;
                return error.ReresolveWindowFull;
            }
            self.scanned += 1;
            if (try parseSourceArtifactKeyAlloc(self.gpa, value)) |source| {
                var parsed = source;
                defer parsed.deinit(self.gpa);
                if (try sourceNeedsReresolve(self.gpa, self.store, self.resolvers, value))
                    try appendOwnedKey(self.gpa, self.out, value);
            }
            // Advance only after checking/queuing this source. Include stale
            // marker rows in the physical scan budget and cursor.
            if (self.last_index_key) |previous| self.gpa.free(previous);
            self.last_index_key = null;
            self.last_index_key = try self.gpa.dupe(u8, key);
        }
    };

    var collector = Collector{
        .gpa = gpa,
        .resume_after = resume_after,
        .limit = limit,
        .store = store,
        .resolvers = resolvers,
        .deadline_ns = deadline_ns,
        .out = &asset_keys,
    };
    errdefer if (collector.last_index_key) |key| gpa.free(key);
    var source_index_complete = true;
    if (resume_after != null) {
        for (asset_source_artifacts.items) |source_artifact| {
            if (backfillDeadlineReached(deadline_ns)) {
                collector.limit_reached = true;
                break;
            }
            const prefix = try internal_keys.assetArtifactSourceIndexPrefixAlloc(gpa, source_artifact);
            defer gpa.free(prefix);
            const upper = (try internal_keys.nextPrefixAlloc(gpa, prefix)) orelse continue;
            defer gpa.free(upper);
            if (resume_after) |resume_key_value| {
                if (std.mem.order(u8, resume_key_value, upper) != .lt) continue;
            }
            const lower = if (resume_after) |resume_key_value|
                if (std.mem.order(u8, resume_key_value, prefix) == .gt and std.mem.order(u8, resume_key_value, upper) == .lt)
                    resume_key_value
                else
                    prefix
            else
                prefix;
            store.scanPrefix(lower, upper, &collector, Collector.consume) catch |err| switch (err) {
                error.ScanUnsupported => return .{},
                error.ReresolveWindowFull => {},
                else => return err,
            };
            if (collector.limit_reached) break;
        }
        source_index_complete = !collector.limit_reached and collector.scanned < limit;
    }

    var marker_repairs: std.ArrayListUnmanaged(ArtifactWrite) = .empty;
    defer {
        for (marker_repairs.items) |write| {
            gpa.free(write.key);
            gpa.free(write.value);
        }
        marker_repairs.deinit(gpa);
    }
    const remaining = limit -| collector.scanned;
    var repair_result: ReresolveEnqueueResult = if (repair_resume_after != null and remaining > 0 and !backfillDeadlineReached(deadline_ns))
        try repairAssetSourceIndexWindow(gpa, store, source_subscriptions.items, repair_resume_after, remaining, &asset_keys, resolvers, deadline_ns, &marker_repairs)
    else
        .{ .repair_complete = repair_resume_after == null };
    errdefer repair_result.deinit(gpa);

    const sequence = try enqueueChangedArtifactKeys(&asset_keys, write_ctx, write_fn);
    // Publish replay before repairing discovery metadata. A failed append must
    // never leave a marker that makes the repair retry skip unqueued work.
    // Markers are an accelerator: if time runs out, the next corpus backfill
    // can repair them, while this window's source work is already durable.
    for (marker_repairs.items) |write| {
        if (backfillDeadlineReached(deadline_ns)) break;
        try store.put(write.key, write.value);
    }
    const complete = source_index_complete and repair_result.repair_complete;
    const repair_cursor = repair_result.repair_resume_after;
    repair_result.repair_resume_after = null;
    return .{
        .queued = asset_keys.items.len,
        .sequence = sequence,
        .complete = complete,
        .resume_after = collector.last_index_key,
        .repair_resume_after = repair_cursor,
        .source_index_complete = source_index_complete,
        .repair_complete = repair_result.repair_complete,
    };
}

/// A mention whose resolution landed in the review band, awaiting human
/// curation. The minted `key` is the provisional canonical key (phase 1 mints
/// for review); a curator confirms it, links to another entity, or rejects it,
/// and that decision becomes a training label.
pub const PendingReview = struct {
    doc_key: []u8 = &.{},
    source_artifact: []u8 = &.{},
    resolution_artifact: []u8 = &.{},
    local_id: []u8 = &.{},
    table: []u8 = &.{},
    key: []u8 = &.{},
    confidence: f64,

    alternatives: []const resolver_lib.DocRef = &.{},

    pub fn deinit(self: *PendingReview, alloc: std.mem.Allocator) void {
        alloc.free(self.doc_key);
        alloc.free(self.source_artifact);
        alloc.free(self.resolution_artifact);
        alloc.free(self.local_id);
        alloc.free(self.table);
        for (self.alternatives) |ref| {
            alloc.free(ref.table);
            alloc.free(ref.key);
        }
        alloc.free(self.alternatives);
        alloc.free(self.key);
        self.* = undefined;
    }
};

pub fn freePendingReviews(alloc: std.mem.Allocator, reviews: []PendingReview) void {
    for (reviews) |*r| r.deinit(alloc);
    if (reviews.len > 0) alloc.free(reviews);
}

/// Scan the stored resolution artifacts and collect every mention whose decision
/// is `review` -- the review queue a human curation workflow drains. Caller owns
/// the returned slice (`freePendingReviews`).
pub fn listPendingReviews(
    gpa: std.mem.Allocator,
    store: resolver_lib.ArtifactStore,
    resolvers: []const ResolverConfig,
) ![]PendingReview {
    var out = std.ArrayListUnmanaged(PendingReview).empty;
    errdefer {
        for (out.items) |*review| review.deinit(gpa);
        out.deinit(gpa);
    }

    const Ctx = struct {
        gpa: std.mem.Allocator,
        resolvers: []const ResolverConfig,
        out: *std.ArrayListUnmanaged(PendingReview),

        fn consume(ptr: *anyopaque, key: []const u8, value: []const u8) anyerror!void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            if (!internal_keys.isResolutionArtifactKey(key)) return;
            const parsed_key = (try internal_keys.parseResolutionArtifactKeyAlloc(self.gpa, key)) orelse return;
            defer self.gpa.free(parsed_key.doc_key);
            defer self.gpa.free(parsed_key.artifact_name);
            const cfg = resolverForResolutionArtifact(self.resolvers, parsed_key.artifact_name) orelse return;

            var parsed = resolver_lib.parseResolution(self.gpa, value) catch |err| return if (err == error.OutOfMemory) err else {};
            defer parsed.deinit();
            for (parsed.entities) |e| {
                if (e.decision != .review) continue;
                var review = PendingReview{ .confidence = e.confidence };
                errdefer review.deinit(self.gpa);
                review.doc_key = try self.gpa.dupe(u8, parsed_key.doc_key);
                review.source_artifact = try self.gpa.dupe(u8, cfg.source_artifact);
                review.resolution_artifact = try self.gpa.dupe(u8, parsed_key.artifact_name);
                review.local_id = try self.gpa.dupe(u8, e.local_id);
                review.table = try self.gpa.dupe(u8, e.doc_ref.table);
                review.key = try self.gpa.dupe(u8, e.doc_ref.key);
                const refs = try self.gpa.alloc(resolver_lib.DocRef, e.alternatives.len);
                @memset(refs, .{ .table = "", .key = "" });
                review.alternatives = refs;
                for (refs, e.alternatives) |*copy, ref| {
                    copy.table = try self.gpa.dupe(u8, ref.table);
                    copy.key = try self.gpa.dupe(u8, ref.key);
                }
                try self.out.append(self.gpa, review);
            }
        }
    };
    var ctx = Ctx{ .gpa = gpa, .resolvers = resolvers, .out = &out };
    const lower = [_]u8{internal_keys.user_namespace};
    const upper = [_]u8{internal_keys.user_namespace + 1};
    store.scanPrefix(lower[0..], upper[0..], &ctx, Ctx.consume) catch |err| switch (err) {
        error.ScanUnsupported => {},
        else => return err,
    };
    return try out.toOwnedSlice(gpa);
}

pub const default_max_records_per_window: usize = 1024;

/// Optional ordered owner writer. False means no ordered producer authority
/// exists and the native legacy path remains applicable. True means every
/// required output has a durable local receipt, never merely queue admission.
pub const OrderedWriter = struct {
    ptr: *anyopaque,
    process: *const fn (*anyopaque, Allocator, []const ResolverConfig, resolver_lib.ArtifactStore, ?resolver_lib.CandidateProvider, []const []const u8, ?CandidateSource, ?embedder_mod.DenseEmbedder) anyerror!bool,
};

/// Iterate replay records matching the resolution hint from `from_sequence`,
/// resolve each record's changed extraction artifacts, and journal the
/// resolution writes via `write_fn`. Returns the highest sequence processed, or
/// `from_sequence` when none match, which the caller persists as applied. Pure
/// of the runtime's threading/state so it is unit-testable.
pub fn catchUpWindow(
    gpa: Allocator,
    replay_source: replay_source_mod.Source,
    resolvers: []const ResolverConfig,
    store: resolver_lib.ArtifactStore,
    provider: ?resolver_lib.CandidateProvider,
    from_sequence: u64,
    max_records: usize,
    write_ctx: *anyopaque,
    write_fn: DerivedRecordWriter,
    candidate_source: ?CandidateSource,
    embedder: ?embedder_mod.DenseEmbedder,
) !u64 {
    return catchUpWindowWithOrdered(gpa, replay_source, resolvers, store, provider, from_sequence, max_records, write_ctx, write_fn, candidate_source, embedder, null);
}

fn catchUpWindowWithOrdered(
    gpa: Allocator,
    replay_source: replay_source_mod.Source,
    resolvers: []const ResolverConfig,
    store: resolver_lib.ArtifactStore,
    provider: ?resolver_lib.CandidateProvider,
    from_sequence: u64,
    max_records: usize,
    write_ctx: *anyopaque,
    write_fn: DerivedRecordWriter,
    candidate_source: ?CandidateSource,
    embedder: ?embedder_mod.DenseEmbedder,
    ordered: ?OrderedWriter,
) !u64 {
    const Ctx = struct {
        gpa: Allocator,
        resolvers: []const ResolverConfig,
        store: resolver_lib.ArtifactStore,
        provider: ?resolver_lib.CandidateProvider,
        write_ctx: *anyopaque,
        write_fn: DerivedRecordWriter,
        candidate_source: ?CandidateSource,
        embedder: ?embedder_mod.DenseEmbedder,
        ordered: ?OrderedWriter,
        seen_sequences: *std.AutoHashMapUnmanaged(u64, void),
        max_seen: u64,
        pending_sequence: ?u64 = null,

        fn consume(ptr: *anyopaque, sequence: u64, payload: []const u8) anyerror!void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            const seen = try self.seen_sequences.getOrPut(self.gpa, sequence);
            if (seen.found_existing) return;
            var decoded = try change_journal_mod.decodeRecord(self.gpa, payload);
            defer decoded.deinit();
            if (self.ordered) |writer| {
                if (writer.process(writer.ptr, self.gpa, self.resolvers, self.store, self.provider, decoded.record.changed_artifact_keys, self.candidate_source, self.embedder) catch |err| {
                    if (err == error.ArtifactPublicationPending) self.pending_sequence = sequence;
                    return err;
                }) {
                    self.max_seen = @max(self.max_seen, sequence);
                    return;
                }
            }
            try processRecordKeys(
                self.gpa,
                self.resolvers,
                self.store,
                self.provider,
                decoded.record.changed_artifact_keys,
                self.write_ctx,
                self.write_fn,
                self.candidate_source,
                self.embedder,
            );
            if (sequence > self.max_seen) self.max_seen = sequence;
        }
    };

    var ctx = Ctx{
        .gpa = gpa,
        .resolvers = resolvers,
        .store = store,
        .provider = provider,
        .write_ctx = write_ctx,
        .write_fn = write_fn,
        .candidate_source = candidate_source,
        .embedder = embedder,
        .ordered = ordered,
        .seen_sequences = undefined,
        // from_sequence is exclusive; with no records, return it unchanged.
        .max_seen = from_sequence,
    };
    var seen_sequences = std.AutoHashMapUnmanaged(u64, void).empty;
    defer seen_sequences.deinit(gpa);
    ctx.seen_sequences = &seen_sequences;
    const stats = replay_source.forEachMatchingRecord(gpa, from_sequence, .resolution, max_records, &ctx, Ctx.consume) catch |err| {
        // A later publication may wait for several consensus rounds. Expose
        // the complete prefix to the caller for durable checkpointing. Never
        // include the pending record, even if some of its keys were accepted.
        if (err == error.ArtifactPublicationPending and ctx.max_seen > from_sequence and
            ctx.max_seen < (ctx.pending_sequence orelse 0)) return ctx.max_seen;
        return err;
    };
    // A batch bounded by scanned work can end on records without this hint;
    // they need nothing, so progress covers them too.
    return @max(ctx.max_seen, stats.last_sequence);
}

/// Erased shard store + ownership, shared with the promotion runtime so both
/// stages adapt a concrete shard store to the erased store the same way.
pub const RuntimeStoreHandle = struct {
    store: backend_erased.Store,
    owned: bool,

    pub fn deinit(self: *RuntimeStoreHandle) void {
        if (self.owned) self.store.deinit();
    }
};

fn loadReresolveCursor(alloc: Allocator, store: *backend_erased.Store, key: []const u8) !?[]u8 {
    var txn = try store.beginRead();
    defer txn.abort();
    const raw = txn.get(key) catch |err| switch (err) {
        error.NotFound => return null,
        else => return err,
    };
    return try alloc.dupe(u8, raw);
}

// §3.2a's "Catch-up progress" ride-along entry: as the ResolutionRuntime
// doc comment below notes, crash recovery here is ordinary replay and the
// stage is idempotent, so a reresolve cursor lost on crash just means a
// larger (still correct) backfill window next time. Ride along instead of
// paying a dedicated fsync.
fn saveReresolveCursor(store: *backend_erased.Store, cursor_key: []const u8, value: []const u8) !void {
    var txn = try store.beginBatchWithOptions(.{ .durability = .ride_along });
    errdefer txn.abort();
    try txn.put(cursor_key, value);
    try txn.commit();
}

fn clearReresolveCursor(store: *backend_erased.Store, key: []const u8) !void {
    var txn = try store.beginBatchWithOptions(.{ .durability = .ride_along });
    errdefer txn.abort();
    txn.delete(key) catch |err| switch (err) {
        error.NotFound => {},
        else => return err,
    };
    try txn.commit();
}

/// Check both durable backfill namespaces in one committed view. Cold startup
/// must observe cursor-only debt without constructing workers or scanning the
/// document corpus, even when the replay watermarks already match.
pub fn hasDurableReresolveBacklog(store: anytype) !bool {
    // getManySorted requires lexical order (repair precedes resume).
    const keys = [_][]const u8{ resolver_catalog.reresolve_repair_resume_key, resolver_catalog.reresolve_resume_key };
    var values: [keys.len]?[]const u8 = @splat(null);
    if (comptime @hasDecl(@typeInfo(@TypeOf(store)).pointer.child, "readManyConsistent")) {
        var txn = try store.readManyConsistent(&keys, &values);
        defer txn.abort();
        return values[0] != null or values[1] != null;
    } else {
        var probe = try store.beginProbe();
        if (probe.vtable.get_many_sorted_is_atomic) {
            defer probe.abort();
            try probe.getManySorted(&keys, &values);
        } else {
            probe.abort();
            var txn = try store.beginRead();
            defer txn.abort();
            try txn.getManySorted(&keys, &values);
        }
        return values[0] != null or values[1] != null;
    }
}

pub fn initRuntimeStore(alloc: Allocator, store: anytype) !RuntimeStoreHandle {
    const T = @TypeOf(store);
    if (T == backend_erased.Store) return .{ .store = store, .owned = false };
    if (T == *backend_erased.Store) return .{ .store = store.*, .owned = false };
    if (T == resolver_lib.ArtifactStore) {
        @compileError("initRuntimeStore requires a shard backend store; resolver ArtifactStore is already the derived-artifact seam");
    }
    switch (@typeInfo(T)) {
        .pointer => |ptr| {
            if (@hasDecl(ptr.child, "backendStore")) {
                return .{ .store = try backend_erased.storeFrom(alloc, store.backendStore()), .owned = true };
            }
        },
        else => {
            if (@hasDecl(T, "backendStore")) {
                return .{ .store = try backend_erased.storeFrom(alloc, store.backendStore()), .owned = true };
            }
        },
    }
    return .{ .store = try backend_erased.storeFrom(alloc, store), .owned = true };
}

pub const publication_limit_retry_ms = std.time.ms_per_min;

/// Managed worker that catches the resolution stage up on changed extraction
/// artifacts. Mirrors `EnrichmentRuntime`'s lifecycle: it wraps the shard store
/// into the erased store and runs a background loop on the `backend_runtime` io
/// that drains applied -> target. Crash recovery is ordinary replay --
/// `applied_sequence` is persisted only after a window's resolution writes are
/// durable, and the stage is idempotent.
pub const ResolutionRuntime = struct {
    alloc: Allocator,
    store_handle: RuntimeStoreHandle,
    replay_source: replay_source_mod.Source,
    index_manager: *index_manager_mod.IndexManager,
    write_ctx: *anyopaque,
    write_fn: DerivedRecordWriter,
    ordered_writer: ?OrderedWriter = null,
    io: ?Io,
    /// Optional cross-shard candidate source injected by the api/serving layer;
    /// null means local-only blocking (the worker's own store). Must outlive the
    /// runtime.
    candidate_source: ?CandidateSource,
    /// Optional name embedder, injected by the db from the enrichment config;
    /// used to backfill mention name embeddings for cosine/ann blocking.
    embedder: ?embedder_mod.DenseEmbedder,
    applied_sequence: @import("antfly_platform").atomic.Value(u64),
    /// The applied sequence last written durably. With no resolvers there
    /// is nothing to replay, so the durable watermark only bounds journal
    /// retention and may trail the in-memory one by a bounded window
    /// instead of costing a commit on every catch-up.
    persisted_applied: u64 = 0,
    target_sequence: @import("antfly_platform").atomic.Value(u64),
    shutdown_flag: std.atomic.Value(bool),
    catch_up_mutex: std.atomic.Mutex = .unlocked,
    replay_progress: ?ReplayProgress = null,
    // Retain one decoded record across quanta: repeated small waits must not
    // reparse an archive-sized batch for every source artifact.
    pending_replay_record: ?PendingReplayRecord = null,
    /// The catalog transaction owns durability; this flag is only a wake hint.
    /// Catalog changes and cursor advancement share catch_up_mutex so an older
    /// window cannot clear a newer configuration's restart cursor.
    backfill_pending: std.atomic.Value(bool) = .init(false),
    publication_limit_blocked: std.atomic.Value(bool) = .init(false),
    worker_started: std.atomic.Value(bool),
    worker_mutex: Io.Mutex = .init,
    worker_cond: Io.Condition = .init,
    future: ?background_runtime_mod.MaintenanceScheduler.Handle,
    backend_runtime: ?*background_runtime_mod.BackendRuntime = null,

    pub fn init(
        alloc: Allocator,
        store: anytype,
        replay_source: replay_source_mod.Source,
        index_manager: *index_manager_mod.IndexManager,
        write_ctx: *anyopaque,
        write_fn: DerivedRecordWriter,
        backend_runtime: *background_runtime_mod.BackendRuntime,
        candidate_source: ?CandidateSource,
        embedder: ?embedder_mod.DenseEmbedder,
    ) !ResolutionRuntime {
        var store_handle = try initRuntimeStore(alloc, store);
        errdefer store_handle.deinit();
        const applied = try enrichment_state.loadAppliedSequence(alloc, store_handle.store, scope_name);
        // Notifications are volatile. Recover durable work even when the
        // graph has caught up and no new write will wake this reopened owner.
        const target = @max(applied, try replay_source.latestMatchingSequence(alloc, applied, .resolution));
        return .{
            .alloc = alloc,
            .store_handle = store_handle,
            .replay_source = replay_source,
            .index_manager = index_manager,
            .write_ctx = write_ctx,
            .write_fn = write_fn,
            .io = backend_runtime.io(),
            .backend_runtime = backend_runtime,
            .candidate_source = candidate_source,
            .embedder = embedder,
            .applied_sequence = .init(applied),
            .persisted_applied = applied,
            .replay_progress = try loadReplayProgress(alloc, &store_handle.store, applied),
            .target_sequence = .init(target),
            .shutdown_flag = .init(false),
            .backfill_pending = .init(try hasDurableReresolveBacklog(&store_handle.store)),
            .worker_started = .init(false),
            .future = null,
        };
    }

    pub fn deinit(self: *ResolutionRuntime) void {
        if (comptime @import("../engine_selection.zig").enabled) return @import("antfly_source_root").antfly_sources.storage_engine.call("resolutionDeinit", .{self}) catch @panic("incompatible storage owner");
        self.stop();
        self.clearPendingReplayRecord();
        self.store_handle.deinit();
        self.* = undefined;
    }

    /// Raise the catch-up target; the worker loop drains toward it.
    pub fn notifySequence(self: *ResolutionRuntime, sequence: u64) void {
        var advanced = false;
        var cur = self.target_sequence.load(.monotonic);
        while (sequence > cur) {
            cur = self.target_sequence.cmpxchgWeak(cur, sequence, .monotonic, .monotonic) orelse {
                advanced = true;
                break;
            };
        }
        if (advanced) self.wakeWorker();
    }

    /// Called while catalog mutation is serialized with catch-up. The catalog
    /// already wrote both cursors atomically; never reacquire catch_up_mutex or
    /// execute callbacks from the metadata refresh activity.
    pub fn notifyBackfill(self: *ResolutionRuntime) void {
        self.notePublicationLimit(false);
        self.backfill_pending.store(true, .release);
        self.wakeWorker();
    }

    pub fn stats(self: *ResolutionRuntime) types.ReplayStageStats {
        const target = self.target_sequence.load(.acquire);
        const applied = self.applied_sequence.load(.acquire);
        const blocked = self.publication_limit_blocked.load(.acquire);
        return .{
            .enabled = target > 0 or applied < target or self.backfill_pending.load(.acquire),
            .target_sequence = target,
            .applied_sequence = applied,
            .catch_up_required = applied < target or self.backfill_pending.load(.acquire),
            .blocked = blocked,
            .blocked_reason = if (blocked) "resolver_publication_working_set_limit" else "",
        };
    }

    pub fn notePublicationLimit(self: *ResolutionRuntime, blocked: bool) void {
        const previous = self.publication_limit_blocked.swap(blocked, .acq_rel);
        if (blocked and !previous)
            std.log.warn("resolution replay blocked by the publication working-set limit", .{});
    }

    /// Inject (or clear) the cross-shard candidate source after construction.
    /// The serving layer uses this when it cannot pass the source through
    /// `OpenOptions` (managed DBs open lazily through the write cache). Taken
    /// under `catch_up_mutex` so it cannot tear against an in-flight catch-up;
    /// the next catch-up window then blocks against the new source.
    pub fn setCandidateSource(self: *ResolutionRuntime, src: ?CandidateSource) void {
        lockMutex(&self.catch_up_mutex);
        defer self.catch_up_mutex.unlock();
        self.candidate_source = src;
        self.wakeWorker();
    }

    pub fn start(self: *ResolutionRuntime) !void {
        if (comptime @import("../engine_selection.zig").enabled) return @import("antfly_source_root").antfly_sources.storage_engine.call("resolutionStart", .{self});
        // Without io there is no background thread; the stage is then driven
        // synchronously via catchUp (e.g. from runUntilIdle).
        const io = self.io orelse return;
        self.worker_mutex.lockUncancelable(io);
        defer self.worker_mutex.unlock(io);
        if (self.worker_started.load(.acquire)) return;
        self.shutdown_flag.store(false, .release);
        self.future = try (try self.backend_runtime.?.maintenanceScheduler()).registerClass(.propagation, self, workerStep);
        self.worker_started.store(true, .release);
        self.worker_cond.broadcast(io);
    }

    pub fn stop(self: *ResolutionRuntime) void {
        if (comptime @import("../engine_selection.zig").enabled) return @import("antfly_source_root").antfly_sources.storage_engine.call("resolutionStop", .{self}) catch @panic("incompatible storage owner");
        self.shutdown_flag.store(true, .release);
        if (self.io) |io| {
            self.worker_mutex.lockUncancelable(io);
            self.worker_cond.broadcast(io);
            self.worker_mutex.unlock(io);
        }
        if (self.future) |*future| {
            if (self.io) |io| {
                _ = future.await(io);
            }
            self.future = null;
        }
        self.worker_started.store(false, .release);
    }

    fn wakeWorker(self: *ResolutionRuntime) void {
        if (self.backend_runtime) |backend| backend.wakeMaintenance(self);
        if (!self.worker_started.load(.acquire)) return;
        const io = self.io orelse return;
        self.worker_mutex.lockUncancelable(io);
        self.worker_cond.broadcast(io);
        self.worker_mutex.unlock(io);
    }

    /// Drain applied -> target. Serialized so the background worker and a
    /// synchronous driver (runUntilIdle) cannot process the same records at
    /// once. Artifact mutation and full downstream replay share one commit;
    /// unchanged decisions use graph-only reconciliation. `applied_sequence`
    /// advances only after those durable writes.
    pub fn catchUp(self: *ResolutionRuntime) !void {
        if (comptime @import("../engine_selection.zig").enabled) return @import("antfly_source_root").antfly_sources.storage_engine.call("resolutionCatchUp", .{self});
        lockMutex(&self.catch_up_mutex);
        defer self.catch_up_mutex.unlock();
        return self.catchUpLocked(false, default_max_records_per_window);
    }

    /// Cooperative maintenance checks the caller deadline between source
    /// artifacts, preserving all sibling resolver decisions for each source.
    pub fn catchUpOnce(self: *ResolutionRuntime, deadline_ns: u64) !void {
        if (comptime @import("../engine_selection.zig").enabled) return @import("antfly_source_root").antfly_sources.storage_engine.call("resolutionCatchUpOnce", .{ self, deadline_ns });
        if (!self.catch_up_mutex.tryLock()) return;
        defer self.catch_up_mutex.unlock();
        if (replayNowNs() >= deadline_ns) return;
        const applied = self.applied_sequence.load(.acquire);
        if (applied >= self.target_sequence.load(.acquire)) {
            if (self.backfill_pending.load(.acquire)) {
                var tick = try self.runReresolveBacklogWindowLocked(deadline_ns);
                tick.deinit(self.alloc);
            }
            return;
        }
        try self.catchUpRecordPageLocked(deadline_ns);
    }

    fn clearPendingReplayRecord(self: *ResolutionRuntime) void {
        if (self.pending_replay_record) |*record| record.deinit(self.alloc);
        self.pending_replay_record = null;
    }

    // Within-window preparation progress, same ride-along category as
    // saveReresolveCursor above (§3.2a): lost on crash, replay restarts the
    // window from applied_sequence and redoing it is idempotent.
    fn saveReplayProgress(self: *ResolutionRuntime, progress: ?ReplayProgress) !void {
        var write = try self.store_handle.store.beginBatchWithOptions(.{ .durability = .ride_along });
        errdefer write.abort();
        if (progress) |value| {
            const raw = try std.json.Stringify.valueAlloc(self.alloc, value, .{});
            defer self.alloc.free(raw);
            try write.put(replay_progress_key, raw);
        } else write.delete(replay_progress_key) catch |err| switch (err) {
            error.NotFound => {},
            else => return err,
        };
        try write.commit();
        self.replay_progress = progress;
    }

    fn catchUpRecordPageLocked(self: *ResolutionRuntime, deadline_ns: ?u64) !void {
        // Capture before reading replay: a later notification must never be
        // acknowledged by an earlier empty scan.
        const target = self.target_sequence.load(.acquire);
        const applied = self.applied_sequence.load(.acquire);
        var scan: replay_source_mod.MatchingRecordStats = .{};
        if (self.pending_replay_record == null) {
            const Capture = struct {
                fn consume(ptr: *anyopaque, sequence: u64, payload: []const u8) anyerror!void {
                    const runtime: *ResolutionRuntime = @ptrCast(@alignCast(ptr));
                    if (runtime.pending_replay_record != null) return;
                    const raw = try runtime.alloc.dupe(u8, payload);
                    errdefer runtime.alloc.free(raw);
                    const decoded = try change_journal_mod.decodeRecord(runtime.alloc, raw);
                    runtime.pending_replay_record = .{ .sequence = sequence, .raw = raw, .decoded = decoded };
                }
            };
            scan = try self.replay_source.forEachMatchingRecord(self.alloc, applied, .resolution, 1, self, Capture.consume);
        }
        const record = if (self.pending_replay_record) |*value| value else {
            if (self.replay_progress != null) return error.InvalidResolutionReplayCursor;
            self.notePublicationLimit(false);
            // A scan that stopped at its entry cap examined only a prefix:
            // advance through what it verified holds no resolution work, not
            // to the target.
            if (scan.scan_budget_exhausted) {
                if (scan.last_sequence > applied) {
                    try enrichment_state.saveAppliedSequence(self.store_handle.store, scope_name, scan.last_sequence);
                    self.applied_sequence.store(scan.last_sequence, .release);
                }
                return;
            }
            try enrichment_state.saveAppliedSequence(self.store_handle.store, scope_name, target);
            self.applied_sequence.store(target, .release);
            return;
        };
        const keys = record.decoded.record.changed_artifact_keys;
        var next: usize = 0;
        if (self.replay_progress) |progress| {
            if (progress.base_applied_sequence != applied or progress.sequence != record.sequence or progress.next_key > keys.len)
                return error.InvalidResolutionReplayCursor;
            next = progress.next_key;
        }
        const resolvers = try self.index_manager.listResolvers(self.alloc);
        defer {
            for (resolvers) |*cfg| cfg.deinit(self.alloc);
            self.alloc.free(resolvers);
        }
        var das = DbArtifactStore(backend_erased.Store){ .store = &self.store_handle.store, .index_manager = self.index_manager };
        const store = das.artifactStore();
        const end = @min(keys.len, next +| 32);
        const initial = next;
        if (deadline_ns == null) {
            // Ordinary drains keep batched publication throughput when taking
            // over a manual owner's partial record.
            if (next < end) try self.processReplayKeys(resolvers, store, keys[next..end]);
            next = end;
        } else while (next < end) {
            if (replayNowNs() >= deadline_ns.?) break;
            // A source is the atomic unit, including label routing and sibling
            // dependencies. Ordered publication keeps its read-set validation.
            try self.processReplayKeys(resolvers, store, keys[next .. next + 1]);
            next += 1;
        }
        if (next == keys.len) {
            try enrichment_state.saveAppliedSequence(self.store_handle.store, scope_name, record.sequence);
            self.applied_sequence.store(record.sequence, .release);
            const had_progress = self.replay_progress != null;
            self.replay_progress = null;
            self.clearPendingReplayRecord();
            // A stale checkpoint after a crash or failed cleanup is ignored
            // using its base cut, including by this still-resident runtime.
            if (had_progress) try self.saveReplayProgress(null);
        } else if (next > initial) {
            // Checkpoint only after the source outputs and handoff are durable.
            // A failure can repeat this small page, but cannot skip work.
            try self.saveReplayProgress(.{ .base_applied_sequence = applied, .sequence = record.sequence, .next_key = next });
        }
    }

    fn processReplayKeys(self: *ResolutionRuntime, resolvers: []const ResolverConfig, store: resolver_lib.ArtifactStore, keys: []const []const u8) !void {
        if (self.ordered_writer) |writer| {
            if (try writer.process(writer.ptr, self.alloc, resolvers, store, null, keys, self.candidate_source, self.embedder)) return;
        }
        try processRecordKeys(self.alloc, resolvers, store, null, keys, self.write_ctx, self.write_fn, self.candidate_source, self.embedder);
    }

    const no_resolver_persist_window: u64 = 1024;

    fn catchUpLocked(self: *ResolutionRuntime, single_window: bool, max_records: usize) !void {
        while (true) {
            const target = self.target_sequence.load(.acquire);
            const applied = self.applied_sequence.load(.acquire);
            if (self.replay_progress != null or self.pending_replay_record != null) {
                try self.catchUpRecordPageLocked(null);
                if (single_window) return;
                continue;
            }
            if (applied >= target) {
                if (!self.backfill_pending.load(.acquire)) return;
                var tick = try self.runReresolveBacklogWindowLocked(null);
                tick.deinit(self.alloc);
                if (single_window) return;
                continue;
            }

            const resolvers = try self.index_manager.listResolvers(self.alloc);
            defer {
                for (resolvers) |*cfg| cfg.deinit(self.alloc);
                self.alloc.free(resolvers);
            }
            if (resolvers.len == 0) {
                self.notePublicationLimit(false);
                // No resolver configured; advance so the hint does not
                // rescan. Persist only once the durable watermark trails by
                // a whole window: this would otherwise be a background
                // commit on every primary write.
                if (target -| self.persisted_applied >= no_resolver_persist_window) {
                    try enrichment_state.saveAppliedSequence(self.store_handle.store, scope_name, target);
                    self.persisted_applied = target;
                }
                self.applied_sequence.store(target, .release);
                return;
            }

            var das = DbArtifactStore(backend_erased.Store){
                .store = &self.store_handle.store,
                .index_manager = self.index_manager,
            };
            const max_seen = try catchUpWindowWithOrdered(
                self.alloc,
                self.replay_source,
                resolvers,
                das.artifactStore(),
                null,
                // from_sequence is exclusive (records with seq > from), matching
                // the derived workers, which pass their applied_sequence.
                applied,
                max_records,
                self.write_ctx,
                self.write_fn,
                self.candidate_source,
                self.embedder,
                self.ordered_writer,
            );
            if (max_seen <= applied) {
                self.notePublicationLimit(false);
                // No matching records in (applied, target]; advance to target.
                try enrichment_state.saveAppliedSequence(self.store_handle.store, scope_name, target);
                self.persisted_applied = target;
                self.applied_sequence.store(target, .release);
                return;
            }
            try enrichment_state.saveAppliedSequence(self.store_handle.store, scope_name, max_seen);
            self.persisted_applied = max_seen;
            self.applied_sequence.store(max_seen, .release);
            if (single_window) return;
            // Loop to process the next window if max_seen is still below target.
        }
    }

    /// Mark the resolver backfill dirty. `runReresolveBacklogWindow` then enqueues
    /// extraction artifacts in bounded windows into the normal replay pipeline.
    pub fn requestReresolveBacklog(self: *ResolutionRuntime) !void {
        if (comptime @import("../engine_selection.zig").enabled) return @import("antfly_source_root").antfly_sources.storage_engine.call("resolutionRequestReresolveBacklog", .{self});
        lockMutex(&self.catch_up_mutex);
        defer self.catch_up_mutex.unlock();
        defer self.notifyBackfill();
        const existing = try loadReresolveCursor(self.alloc, &self.store_handle.store, resolver_catalog.reresolve_resume_key);
        defer if (existing) |key| self.alloc.free(key);
        if (existing == null) {
            try saveReresolveCursor(&self.store_handle.store, resolver_catalog.reresolve_resume_key, "");
        }
        const repair_existing = try loadReresolveCursor(self.alloc, &self.store_handle.store, resolver_catalog.reresolve_repair_resume_key);
        defer if (repair_existing) |key| self.alloc.free(key);
        if (repair_existing == null) {
            try saveReresolveCursor(&self.store_handle.store, resolver_catalog.reresolve_repair_resume_key, "");
        }
    }

    /// True when a prior resolver catalog mutation has durably marked corpus
    /// backfill dirty but the bounded reresolve backlog has not fully drained.
    pub fn hasReresolveBacklog(self: *ResolutionRuntime) !bool {
        if (comptime @import("../engine_selection.zig").enabled) return @import("antfly_source_root").antfly_sources.storage_engine.call("resolutionHasReresolveBacklog", .{self});
        lockMutex(&self.catch_up_mutex);
        defer self.catch_up_mutex.unlock();
        return try hasDurableReresolveBacklog(&self.store_handle.store);
    }

    /// Enqueue one bounded window of existing extraction artifacts for
    /// re-resolution. This does not run resolver work inline; it appends a replay
    /// record and lets `catchUp` process it through the normal stage.
    pub fn runReresolveBacklogWindow(self: *ResolutionRuntime) !ReresolveEnqueueResult {
        if (comptime @import("../engine_selection.zig").enabled) return @import("antfly_source_root").antfly_sources.storage_engine.call("resolutionRunReresolveBacklogWindow", .{self});
        lockMutex(&self.catch_up_mutex);
        defer self.catch_up_mutex.unlock();
        return self.runReresolveBacklogWindowLocked(null);
    }

    fn runReresolveBacklogWindowLocked(self: *ResolutionRuntime, deadline_ns: ?u64) !ReresolveEnqueueResult {
        const resume_key_value = try loadReresolveCursor(self.alloc, &self.store_handle.store, resolver_catalog.reresolve_resume_key);
        defer if (resume_key_value) |key| self.alloc.free(key);
        const repair_resume_key_value = try loadReresolveCursor(self.alloc, &self.store_handle.store, resolver_catalog.reresolve_repair_resume_key);
        defer if (repair_resume_key_value) |key| self.alloc.free(key);
        if (resume_key_value == null and repair_resume_key_value == null) {
            self.backfill_pending.store(false, .release);
            return .{};
        }

        const resolvers = try self.index_manager.listResolverBackfillDescriptors(self.alloc);
        defer {
            for (resolvers) |*cfg| cfg.deinit(self.alloc);
            self.alloc.free(resolvers);
        }
        if (resolvers.len == 0) {
            try clearReresolveCursor(&self.store_handle.store, resolver_catalog.reresolve_resume_key);
            try clearReresolveCursor(&self.store_handle.store, resolver_catalog.reresolve_repair_resume_key);
            self.backfill_pending.store(false, .release);
            return .{};
        }

        var das = DbArtifactStore(backend_erased.Store){
            .store = &self.store_handle.store,
            .index_manager = self.index_manager,
        };
        var result = try enqueueReresolveBacklogWindowUntil(
            self.alloc,
            das.artifactStore(),
            resolvers,
            resume_key_value,
            repair_resume_key_value,
            default_max_reresolve_records_per_window,
            self.write_ctx,
            self.write_fn,
            deadline_ns,
        );
        errdefer result.deinit(self.alloc);
        if (result.source_index_complete) {
            try clearReresolveCursor(&self.store_handle.store, resolver_catalog.reresolve_resume_key);
        } else if (result.resume_after) |key| {
            try saveReresolveCursor(&self.store_handle.store, resolver_catalog.reresolve_resume_key, key);
        }
        if (result.repair_complete) {
            try clearReresolveCursor(&self.store_handle.store, resolver_catalog.reresolve_repair_resume_key);
        } else if (result.repair_resume_after) |key| {
            try saveReresolveCursor(&self.store_handle.store, resolver_catalog.reresolve_repair_resume_key, key);
        }
        if (result.sequence > 0) self.notifySequence(result.sequence);
        self.backfill_pending.store(!result.complete, .release);
        return result;
    }

    /// Compatibility wrapper for callers that need to synchronously enqueue the
    /// full backlog. Work is still queued as bounded replay windows.
    fn reresolveBacklog(self: *ResolutionRuntime) !usize {
        try self.requestReresolveBacklog();
        var total: usize = 0;
        while (true) {
            var tick = try self.runReresolveBacklogWindow();
            defer tick.deinit(self.alloc);
            total += tick.queued;
            if (tick.complete) return total;
        }
    }

    /// The review queue: every stored review-band mention awaiting curation.
    /// Caller owns the result (`freePendingReviews`).
    pub fn pendingReviews(self: *ResolutionRuntime, alloc: std.mem.Allocator) ![]PendingReview {
        if (comptime @import("../engine_selection.zig").enabled) return @import("antfly_source_root").antfly_sources.storage_engine.call("resolutionPendingReviews", .{ self, alloc });
        lockMutex(&self.catch_up_mutex);
        defer self.catch_up_mutex.unlock();
        const resolvers = try self.index_manager.listResolvers(self.alloc);
        defer {
            for (resolvers) |*cfg| cfg.deinit(self.alloc);
            self.alloc.free(resolvers);
        }
        var das = DbArtifactStore(backend_erased.Store){
            .store = &self.store_handle.store,
            .index_manager = self.index_manager,
        };
        return listPendingReviews(alloc, das.artifactStore(), resolvers);
    }

    fn workerStep(self: *ResolutionRuntime) ?u64 {
        if (self.shutdown_flag.load(.acquire)) return null;
        if (self.applied_sequence.load(.acquire) >= self.target_sequence.load(.acquire) and
            !self.backfill_pending.load(.acquire)) return null;
        if (!self.catch_up_mutex.tryLock()) return 25;
        defer self.catch_up_mutex.unlock();
        self.catchUpLocked(true, default_max_records_per_window) catch |err| {
            // Accepted queue admission is not a completed publication. These
            // states keep the replay cursor pending and retry without turning
            // normal Raft/catalog convergence into a warning on every poll.
            if (self.publication_limit_blocked.load(.acquire)) return publication_limit_retry_ms;
            switch (err) {
                error.ResourceTemporarilyUnavailable => return 250,
                error.ArtifactPublicationPending,
                error.ArtifactCatalogDrift,
                error.EnrichmentSourceChanged,
                error.Timeout,
                error.DeadlineExceeded,
                => {},
                else => std.log.warn("resolution catch-up failed: {s}", .{@errorName(err)}),
            }
            return 50;
        };
        return 0;
    }
};

fn lockMutex(mutex: *std.atomic.Mutex) void {
    @import("antfly_platform").sync.lockYielding(mutex);
}

const testing = std.testing;

/// Adapts any shard store (the erased backend store: `beginRead/get`,
/// `beginWrite/put/delete/commit/abort`) to the resolver's `ArtifactStore`
/// seam. Generic over the store type so it works with the production erased
/// store and is unit-testable with a fake. The worker holds one of these and
/// passes `artifactStore()` to `processChangedExtraction`.
pub fn DbArtifactStore(comptime Store: type) type {
    return struct {
        store: *Store,
        index_manager: ?*index_manager_mod.IndexManager = null,

        const Self = @This();

        pub fn artifactStore(self: *Self) resolver_lib.ArtifactStore {
            return .{ .ptr = self, .vtable = &vtable };
        }

        // Range scan is only wired for the production erased store; fake stores
        // used to compile-check the runtime do not provide a cursor.
        const vtable = resolver_lib.ArtifactStore.VTable{
            .get = getFn,
            .put = putFn,
            .delete = deleteFn,
            .scan_prefix = if (Store == backend_erased.Store) scanPrefixFn else null,
            .materialize_row = materializeRowFn,
        };

        fn materializeRowFn(
            ptr: *anyopaque,
            allocator: std.mem.Allocator,
            key: []const u8,
            value: []const u8,
        ) anyerror![]u8 {
            const self: *Self = @ptrCast(@alignCast(ptr));
            if (self.index_manager) |manager| return manager.materializeStoredValueAlloc(allocator, key, value);
            return relational_store.materializeStoredValueAlloc(allocator, key, value);
        }

        fn scanPrefixFn(
            ptr: *anyopaque,
            lower: []const u8,
            upper: []const u8,
            ctx: *anyopaque,
            consume: *const fn (ctx: *anyopaque, key: []const u8, value: []const u8) anyerror!void,
        ) anyerror!void {
            const self: *Self = @ptrCast(@alignCast(ptr));
            var txn = try self.store.beginRead();
            defer txn.abort();
            var cursor = try txn.openCursor();
            defer cursor.close();
            cursor.setUpperBound(upper);
            var entry = try cursor.seekAtOrAfter(lower);
            while (entry) |e| {
                try consume(ctx, e.key, e.value);
                entry = try cursor.next();
            }
        }

        fn getFn(ptr: *anyopaque, allocator: std.mem.Allocator, key: []const u8) anyerror!?[]u8 {
            const self: *Self = @ptrCast(@alignCast(ptr));
            var txn = try self.store.beginRead();
            defer txn.abort();
            const raw = txn.get(key) catch |err| {
                if (err == error.NotFound) return null;
                return err;
            };
            return try allocator.dupe(u8, raw);
        }

        fn putFn(ptr: *anyopaque, key: []const u8, value: []const u8) anyerror!void {
            const self: *Self = @ptrCast(@alignCast(ptr));
            var txn = try self.store.beginWrite();
            errdefer txn.abort();
            try txn.put(key, value);
            try txn.commit();
        }

        fn deleteFn(ptr: *anyopaque, key: []const u8) anyerror!void {
            const self: *Self = @ptrCast(@alignCast(ptr));
            var txn = try self.store.beginWrite();
            errdefer txn.abort();
            txn.delete(key) catch |err| {
                if (err != error.NotFound) return err;
            };
            try txn.commit();
        }
    };
}

const test_extraction =
    \\{ "entities": [
    \\    { "id": "e0", "label": "Person", "text": "Ada Lovelace" },
    \\    { "id": "e1", "label": "Org", "text": "Antfly" }
    \\  ] }
;

test "resolveExtraction produces a resolution artifact for the matching resolver" {
    const alloc = testing.allocator;
    const resolvers = [_]ResolverConfig{.{
        .name = "knowledge_graph",
        .table = "entities",
        .source_artifact = "relations_v1",
        .resolution_artifact = "resolution_v1",
        .key_template = "{{ lower _entity.label }}/{{ slug _entity.text }}",
        .config_generation = 2,
    }};

    const out = (try resolveExtraction(alloc, &resolvers, "relations_v1", test_extraction, &.{})).?;
    defer alloc.free(out.bytes);
    try testing.expectEqualStrings("resolution_v1", out.resolution_artifact);

    var parsed = try std.json.parseFromSlice(std.json.Value, alloc, out.bytes, .{});
    defer parsed.deinit();
    try testing.expectEqual(@as(i64, 2), parsed.value.object.get("config_generation").?.integer);
    const entities = parsed.value.object.get("entities").?.array.items;
    try testing.expectEqual(@as(usize, 2), entities.len);
    try testing.expectEqualStrings(
        "person/ada_lovelace",
        entities[0].object.get("doc_ref").?.object.get("key").?.string,
    );
    try testing.expectEqualStrings(
        "org/antfly",
        entities[1].object.get("doc_ref").?.object.get("key").?.string,
    );
}

/// In-memory ArtifactStore for tests.
const MapStore = struct {
    alloc: std.mem.Allocator,
    map: std.StringHashMapUnmanaged([]u8) = .empty,

    pub fn deinit(self: *MapStore) void {
        var it = self.map.iterator();
        while (it.next()) |e| {
            self.alloc.free(e.key_ptr.*);
            self.alloc.free(e.value_ptr.*);
        }
        self.map.deinit(self.alloc);
    }

    fn store(self: *MapStore) resolver_lib.ArtifactStore {
        return .{ .ptr = self, .vtable = &vtable };
    }

    const vtable = resolver_lib.ArtifactStore.VTable{ .get = get, .put = put, .delete = delete, .scan_prefix = scanPrefix };

    fn get(ptr: *anyopaque, allocator: std.mem.Allocator, key: []const u8) anyerror!?[]u8 {
        const self: *MapStore = @ptrCast(@alignCast(ptr));
        const v = self.map.get(key) orelse return null;
        return try allocator.dupe(u8, v);
    }
    fn scanPrefix(
        ptr: *anyopaque,
        lower: []const u8,
        upper: []const u8,
        ctx: *anyopaque,
        consume: *const fn (ctx: *anyopaque, key: []const u8, value: []const u8) anyerror!void,
    ) anyerror!void {
        const self: *MapStore = @ptrCast(@alignCast(ptr));
        var keys = std.ArrayListUnmanaged([]const u8).empty;
        defer keys.deinit(self.alloc);
        var it = self.map.iterator();
        while (it.next()) |e| {
            const k = e.key_ptr.*;
            if (std.mem.order(u8, k, lower) == .lt) continue;
            if (std.mem.order(u8, k, upper) != .lt) continue;
            try keys.append(self.alloc, k);
        }
        std.mem.sort([]const u8, keys.items, {}, struct {
            fn lessThan(_: void, a: []const u8, b: []const u8) bool {
                return std.mem.order(u8, a, b) == .lt;
            }
        }.lessThan);
        for (keys.items) |k| {
            const value = self.map.get(k) orelse continue;
            try consume(ctx, k, value);
        }
    }
    fn put(ptr: *anyopaque, key: []const u8, value: []const u8) anyerror!void {
        const self: *MapStore = @ptrCast(@alignCast(ptr));
        const owned_value = try self.alloc.dupe(u8, value);
        errdefer self.alloc.free(owned_value);
        const gop = try self.map.getOrPut(self.alloc, key);
        if (gop.found_existing) {
            self.alloc.free(gop.value_ptr.*);
        } else {
            gop.key_ptr.* = try self.alloc.dupe(u8, key);
        }
        gop.value_ptr.* = owned_value;
    }
    fn delete(ptr: *anyopaque, key: []const u8) anyerror!void {
        const self: *MapStore = @ptrCast(@alignCast(ptr));
        if (self.map.fetchRemove(key)) |kv| {
            self.alloc.free(kv.key);
            self.alloc.free(kv.value);
        }
    }
};

test "processChangedExtraction resolves and persists the resolution artifact" {
    const alloc = testing.allocator;
    const resolvers = [_]ResolverConfig{.{
        .name = "knowledge_graph",
        .table = "entities",
        .source_artifact = "relations_v1",
        .resolution_artifact = "resolution_v1",
        .key_template = "{{ lower _entity.label }}/{{ slug _entity.text }}",
        .config_generation = 4,
    }};

    var map = MapStore{ .alloc = alloc };
    defer map.deinit();

    const extraction_key = try internal_keys.artifactNamedPrefixAlloc(alloc, "doc:a1", "asset", "relations_v1");
    defer alloc.free(extraction_key);
    try map.store().put(extraction_key, test_extraction);

    {
        const outcome = (try processChangedExtraction(alloc, &resolvers, map.store(), null, extraction_key, null, null)).?;
        defer alloc.free(outcome.resolution_key);
        try testing.expectEqual(resolver_lib.RunResult.written, outcome.result);
    }
    // Replay is idempotent.
    {
        const outcome = (try processChangedExtraction(alloc, &resolvers, map.store(), null, extraction_key, null, null)).?;
        defer alloc.free(outcome.resolution_key);
        try testing.expectEqual(resolver_lib.RunResult.unchanged, outcome.result);
    }

    // The resolution artifact landed at the expected key with the resolved entities.
    const resolution_key = try internal_keys.resolutionArtifactKeyAlloc(alloc, "doc:a1", "resolution_v1");
    defer alloc.free(resolution_key);
    const stored = (try map.store().get(alloc, resolution_key)).?;
    defer alloc.free(stored);
    var parsed = try std.json.parseFromSlice(std.json.Value, alloc, stored, .{});
    defer parsed.deinit();
    try testing.expectEqual(@as(i64, 4), parsed.value.object.get("config_generation").?.integer);
    const entities = parsed.value.object.get("entities").?.array.items;
    try testing.expectEqualStrings("person/ada_lovelace", entities[0].object.get("doc_ref").?.object.get("key").?.string);

    // A non-asset key is ignored.
    try testing.expect((try processChangedExtraction(alloc, &resolvers, map.store(), null, "not-an-artifact-key", null, null)) == null);
}

test "processChangedExtraction accepts a dedicated mention artifact" {
    const alloc = testing.allocator;
    const resolvers = [_]ResolverConfig{.{
        .name = "kg",
        .table = "entities",
        .source_artifact = "entity_mentions_v1",
        .resolution_artifact = "resolution_v1",
        .key_template = "{{ lower _entity.label }}/{{ slug _entity.text }}",
        .config_generation = 1,
    }};

    var map = MapStore{ .alloc = alloc };
    defer map.deinit();

    const mention_key = try internal_keys.artifactNamedPrefixAlloc(alloc, "doc:a", "asset", "entity_mentions_v1");
    defer alloc.free(mention_key);
    try map.store().put(mention_key,
        \\{
        \\  "_schema": "antfly.entity_mention.v1",
        \\  "local_id": "m0",
        \\  "label": "person",
        \\  "text": "Ada Lovelace",
        \\  "confidence": 0.84
        \\}
    );

    const outcome = (try processChangedExtraction(alloc, &resolvers, map.store(), null, mention_key, null, null)).?;
    defer alloc.free(outcome.resolution_key);
    try testing.expectEqual(resolver_lib.RunResult.written, outcome.result);

    const resolution_key = try internal_keys.resolutionArtifactKeyAlloc(alloc, "doc:a", "resolution_v1");
    defer alloc.free(resolution_key);
    try testing.expectEqualStrings(resolution_key, outcome.resolution_key);

    const stored = (try map.store().get(alloc, resolution_key)).?;
    defer alloc.free(stored);
    try testing.expect(std.mem.indexOf(u8, stored, "\"local_id\":\"m0\"") != null);
    try testing.expect(std.mem.indexOf(u8, stored, "\"person/ada_lovelace\"") != null);
}

test "processChangedExtraction scopes unit asset resolution under the source artifact key" {
    const alloc = testing.allocator;
    const resolvers = [_]ResolverConfig{.{
        .name = "kg",
        .table = "entities",
        .source_artifact = "document_units_v1",
        .resolution_artifact = "unit_resolution_v1",
        .key_template = "{{ lower _entity.label }}/{{ slug _entity.text }}",
        .config_generation = 1,
    }};

    var map = MapStore{ .alloc = alloc };
    defer map.deinit();

    const unit_key = try internal_keys.documentUnitArtifactKeyAlloc(alloc, "doc:a", "document_units_v1", "page:000001");
    defer alloc.free(unit_key);
    try map.store().put(unit_key,
        \\{ "entities": [ { "id": "e0", "label": "person", "text": "Ada Lovelace" } ] }
    );

    const outcome = (try processChangedExtraction(alloc, &resolvers, map.store(), null, unit_key, null, null)).?;
    defer alloc.free(outcome.resolution_key);

    const expected_resolution_key = try internal_keys.resolutionArtifactKeyAlloc(alloc, unit_key, "unit_resolution_v1");
    defer alloc.free(expected_resolution_key);
    try testing.expectEqualStrings(expected_resolution_key, outcome.resolution_key);

    const stored = (try map.store().get(alloc, expected_resolution_key)).?;
    defer alloc.free(stored);
    try testing.expect(std.mem.indexOf(u8, stored, "\"person/ada_lovelace\"") != null);
}

test "processChangedExtraction scopes chunk artifact resolution under the source artifact key" {
    const alloc = testing.allocator;
    const resolvers = [_]ResolverConfig{.{
        .name = "kg",
        .table = "entities",
        .source_artifact = "document_chunks_v1",
        .source_artifact_kind = .chunk,
        .resolution_artifact = "chunk_resolution_v1",
        .key_template = "{{ lower _entity.label }}/{{ slug _entity.text }}",
        .config_generation = 1,
    }};

    var map = MapStore{ .alloc = alloc };
    defer map.deinit();

    const chunk_key = try internal_keys.documentUnitChunkArtifactKeyAlloc(alloc, "doc:a", "document_chunks_v1", "page:000001", 0);
    defer alloc.free(chunk_key);
    try map.store().put(chunk_key,
        \\{ "entities": [ { "id": "e0", "label": "person", "text": "Ada Lovelace" } ] }
    );

    const outcome = (try processChangedExtraction(alloc, &resolvers, map.store(), null, chunk_key, null, null)).?;
    defer alloc.free(outcome.resolution_key);

    const expected_resolution_key = try internal_keys.resolutionArtifactKeyAlloc(alloc, chunk_key, "chunk_resolution_v1");
    defer alloc.free(expected_resolution_key);
    try testing.expectEqualStrings(expected_resolution_key, outcome.resolution_key);

    const stored = (try map.store().get(alloc, expected_resolution_key)).?;
    defer alloc.free(stored);
    try testing.expect(std.mem.indexOf(u8, stored, "\"person/ada_lovelace\"") != null);
}

test "processChangedExtraction ignores chunk artifacts without a chunk subscription" {
    const alloc = testing.allocator;
    const resolvers = [_]ResolverConfig{.{
        .name = "kg",
        .table = "entities",
        .source_artifact = "document_chunks_v1",
        .resolution_artifact = "chunk_resolution_v1",
        .key_template = "{{ lower _entity.label }}/{{ slug _entity.text }}",
        .config_generation = 1,
    }};

    var map = MapStore{ .alloc = alloc };
    defer map.deinit();

    const chunk_key = try internal_keys.documentUnitChunkArtifactKeyAlloc(alloc, "doc:a", "document_chunks_v1", "page:000001", 0);
    defer alloc.free(chunk_key);
    try map.store().put(chunk_key,
        \\{ "entities": [ { "id": "e0", "label": "person", "text": "Ada Lovelace" } ] }
    );

    try testing.expect((try processChangedExtraction(alloc, &resolvers, map.store(), null, chunk_key, null, null)) == null);
}

test "resolveExtraction returns null when no resolver consumes the artifact" {
    const alloc = testing.allocator;
    const resolvers = [_]ResolverConfig{.{
        .name = "knowledge_graph",
        .table = "entities",
        .source_artifact = "relations_v1",
        .resolution_artifact = "resolution_v1",
        .key_template = "{{ slug _entity.text }}",
    }};
    try testing.expect((try resolveExtraction(alloc, &resolvers, "other_artifact", test_extraction, &.{})) == null);
    try testing.expect(resolverForArtifact(&resolvers, "relations_v1") != null);
    try testing.expect(resolverForArtifact(&resolvers, "nope") == null);
    try testing.expect(resolverForArtifactKind(&resolvers, .chunk, "relations_v1") == null);
}

/// In-memory store with the erased-store txn shape, for testing DbArtifactStore.
const FakeStore = struct {
    alloc: std.mem.Allocator,
    map: std.StringHashMapUnmanaged([]u8) = .empty,

    pub fn deinit(self: *FakeStore) void {
        var it = self.map.iterator();
        while (it.next()) |e| {
            self.alloc.free(e.key_ptr.*);
            self.alloc.free(e.value_ptr.*);
        }
        self.map.deinit(self.alloc);
    }

    fn beginRead(self: *FakeStore) !ReadTxn {
        return .{ .s = self };
    }
    fn beginWrite(self: *FakeStore) !WriteTxn {
        return .{ .s = self };
    }

    const ReadTxn = struct {
        s: *FakeStore,
        fn abort(self: *ReadTxn) void {
            _ = self;
        }
        fn get(self: *ReadTxn, key: []const u8) ![]const u8 {
            return self.s.map.get(key) orelse error.NotFound;
        }
    };

    const WriteTxn = struct {
        s: *FakeStore,
        fn abort(self: *WriteTxn) void {
            _ = self;
        }
        fn commit(self: *WriteTxn) !void {
            _ = self;
        }
        fn put(self: *WriteTxn, key: []const u8, value: []const u8) !void {
            const owned_value = try self.s.alloc.dupe(u8, value);
            errdefer self.s.alloc.free(owned_value);
            const gop = try self.s.map.getOrPut(self.s.alloc, key);
            if (gop.found_existing) {
                self.s.alloc.free(gop.value_ptr.*);
            } else {
                gop.key_ptr.* = try self.s.alloc.dupe(u8, key);
            }
            gop.value_ptr.* = owned_value;
        }
        fn delete(self: *WriteTxn, key: []const u8) !void {
            if (self.s.map.fetchRemove(key)) |kv| {
                self.s.alloc.free(kv.key);
                self.s.alloc.free(kv.value);
            } else return error.NotFound;
        }
    };
};

test "DbArtifactStore adapts a shard store to the ArtifactStore seam" {
    const alloc = testing.allocator;
    var fake = FakeStore{ .alloc = alloc };
    defer fake.deinit();

    var das = DbArtifactStore(FakeStore){ .store = &fake };
    const store = das.artifactStore();

    try testing.expect((try store.get(alloc, "k")) == null);
    try store.put("k", "v1");
    {
        const got = (try store.get(alloc, "k")).?;
        defer alloc.free(got);
        try testing.expectEqualStrings("v1", got);
    }
    try store.put("k", "v2");
    {
        const got = (try store.get(alloc, "k")).?;
        defer alloc.free(got);
        try testing.expectEqualStrings("v2", got);
    }
    try store.delete("k");
    try testing.expect((try store.get(alloc, "k")) == null);
    try store.delete("k"); // delete of a missing key is a no-op
}

test "processChangedExtraction runs over a DbArtifactStore" {
    const alloc = testing.allocator;
    const resolvers = [_]ResolverConfig{.{
        .name = "kg",
        .table = "entities",
        .source_artifact = "relations_v1",
        .resolution_artifact = "resolution_v1",
        .key_template = "{{ slug _entity.text }}",
        .config_generation = 1,
    }};

    var fake = FakeStore{ .alloc = alloc };
    defer fake.deinit();
    var das = DbArtifactStore(FakeStore){ .store = &fake };
    const store = das.artifactStore();

    const extraction_key = try internal_keys.artifactNamedPrefixAlloc(alloc, "doc:z", "asset", "relations_v1");
    defer alloc.free(extraction_key);
    try store.put(extraction_key, test_extraction);

    {
        const outcome = (try processChangedExtraction(alloc, &resolvers, store, null, extraction_key, null, null)).?;
        defer alloc.free(outcome.resolution_key);
        try testing.expectEqual(resolver_lib.RunResult.written, outcome.result);
    }

    const resolution_key = try internal_keys.resolutionArtifactKeyAlloc(alloc, "doc:z", "resolution_v1");
    defer alloc.free(resolution_key);
    const stored = (try store.get(alloc, resolution_key)).?;
    defer alloc.free(stored);
    try testing.expect(std.mem.indexOf(u8, stored, "ada_lovelace") != null);
}

/// Capturing DerivedRecordWriter for tests.
const CaptureWriter = struct {
    alloc: std.mem.Allocator,
    store: ?resolver_lib.ArtifactStore = null,
    keys: std.ArrayListUnmanaged([]u8) = .empty,
    calls: u64 = 0,
    inferred_calls: u64 = 0,
    graph_only_calls: u64 = 0,
    handoff_calls: u64 = 0,

    pub fn deinit(self: *CaptureWriter) void {
        for (self.keys.items) |k| self.alloc.free(k);
        self.keys.deinit(self.alloc);
    }

    fn writeFn(ptr: *anyopaque, write: RecordWrite) anyerror!u64 {
        const self: *CaptureWriter = @ptrCast(@alignCast(ptr));
        if (self.store) |store| {
            for (write.artifact_writes) |artifact| try store.put(artifact.key, artifact.value);
            for (write.artifact_deletes) |key| try store.delete(key);
        }
        for (write.batch.changed_artifact_keys) |k| {
            try self.keys.append(self.alloc, try self.alloc.dupe(u8, k));
        }
        if (write.target_hints) |hints| {
            if (hints.len == 1 and hints[0] == .graph) self.graph_only_calls += 1;
        } else {
            self.inferred_calls += 1;
        }
        if (write.publish_resolution_handoff) {
            self.handoff_calls += 1;
            const store = self.store orelse return error.MissingTestArtifactStore;
            for (write.artifact_writes) |artifact| {
                try resolution_handoff.save(self.alloc, store, artifact.key, artifact.value);
            }
            for (write.artifact_deletes) |key| {
                try resolution_handoff.delete(self.alloc, store, key);
            }
        }
        self.calls += 1;
        if (write.graphReconciliationWrite()) |graph| return writeFn(ptr, graph);
        return self.calls;
    }
};

const FailingWriter = struct {
    fn writeFn(_: *anyopaque, _: RecordWrite) anyerror!u64 {
        return error.InjectedRecordWriteFailure;
    }
};

const CommitThenFailWriter = struct {
    store: resolver_lib.ArtifactStore,

    fn writeFn(ptr: *anyopaque, write: RecordWrite) anyerror!u64 {
        const self: *CommitThenFailWriter = @ptrCast(@alignCast(ptr));
        for (write.artifact_writes) |artifact| try self.store.put(artifact.key, artifact.value);
        for (write.artifact_deletes) |key| try self.store.delete(key);
        return error.InjectedPostCommitHandoffFailure;
    }
};

test "processRecordKeys leaves resolution mutation uncommitted when replay handoff fails" {
    const alloc = testing.allocator;
    const resolvers = [_]ResolverConfig{.{
        .name = "kg",
        .table = "entities",
        .source_artifact = "relations_v1",
        .resolution_artifact = "resolution_v1",
        .key_template = "{{ slug _entity.text }}",
        .config_generation = 1,
    }};

    var fake = FakeStore{ .alloc = alloc };
    defer fake.deinit();
    var das = DbArtifactStore(FakeStore){ .store = &fake };
    const store = das.artifactStore();
    const extraction_key = try internal_keys.artifactNamedPrefixAlloc(alloc, "doc:atomic", "asset", "relations_v1");
    defer alloc.free(extraction_key);
    try store.put(extraction_key, test_extraction);

    const changed = [_][]const u8{extraction_key};
    var unused: u8 = 0;
    try testing.expectError(
        error.InjectedRecordWriteFailure,
        processRecordKeys(alloc, &resolvers, store, null, &changed, &unused, FailingWriter.writeFn, null, null),
    );

    const resolution_key = try internal_keys.resolutionArtifactKeyAlloc(alloc, "doc:atomic", "resolution_v1");
    defer alloc.free(resolution_key);
    const uncommitted = try store.get(alloc, resolution_key);
    defer if (uncommitted) |value| alloc.free(value);
    try testing.expect(uncommitted == null);

    var writer = CaptureWriter{ .alloc = alloc, .store = store };
    defer writer.deinit();
    try processRecordKeys(alloc, &resolvers, store, null, &changed, &writer, CaptureWriter.writeFn, null, null);
    const committed = (try store.get(alloc, resolution_key)).?;
    defer alloc.free(committed);
    try testing.expectEqual(@as(u64, 1), writer.inferred_calls);
    try testing.expectEqual(@as(u64, 0), writer.graph_only_calls);
}

test "processRecordKeys retries full handoff after a post-commit failure" {
    const alloc = testing.allocator;
    const resolvers = [_]ResolverConfig{.{
        .name = "kg",
        .table = "entities",
        .source_artifact = "relations_v1",
        .resolution_artifact = "resolution_v1",
        .key_template = "{{ slug _entity.text }}",
        .config_generation = 1,
    }};

    var fake = FakeStore{ .alloc = alloc };
    defer fake.deinit();
    var das = DbArtifactStore(FakeStore){ .store = &fake };
    const store = das.artifactStore();
    const extraction_key = try internal_keys.artifactNamedPrefixAlloc(alloc, "doc:post-commit", "asset", "relations_v1");
    defer alloc.free(extraction_key);
    try store.put(extraction_key, test_extraction);
    const changed = [_][]const u8{extraction_key};

    var commit_then_fail = CommitThenFailWriter{ .store = store };
    try testing.expectError(
        error.InjectedPostCommitHandoffFailure,
        processRecordKeys(alloc, &resolvers, store, null, &changed, &commit_then_fail, CommitThenFailWriter.writeFn, null, null),
    );

    const resolution_key = try internal_keys.resolutionArtifactKeyAlloc(alloc, "doc:post-commit", "resolution_v1");
    defer alloc.free(resolution_key);
    const locally_committed = (try store.get(alloc, resolution_key)).?;
    defer alloc.free(locally_committed);

    var retry = CaptureWriter{ .alloc = alloc, .store = store };
    defer retry.deinit();
    try processRecordKeys(alloc, &resolvers, store, null, &changed, &retry, CaptureWriter.writeFn, null, null);
    try testing.expectEqual(@as(u64, 1), retry.inferred_calls);
    try testing.expectEqual(@as(u64, 0), retry.graph_only_calls);

    retry.calls = 0;
    try processRecordKeys(alloc, &resolvers, store, null, &changed, &retry, CaptureWriter.writeFn, null, null);
    try testing.expectEqual(@as(u64, 1), retry.calls);
    try testing.expectEqual(@as(u64, 1), retry.inferred_calls);
    try testing.expectEqual(@as(u64, 1), retry.graph_only_calls);
}

test "processRecordKeys retries a locally committed clear until its handoff completes" {
    const alloc = testing.allocator;
    const resolvers = [_]ResolverConfig{.{
        .name = "kg",
        .table = "entities",
        .source_artifact = "relations_v1",
        .resolution_artifact = "resolution_v1",
        .key_template = "{{ slug _entity.text }}",
        .config_generation = 1,
    }};

    var fake = FakeStore{ .alloc = alloc };
    defer fake.deinit();
    var das = DbArtifactStore(FakeStore){ .store = &fake };
    const store = das.artifactStore();
    const extraction_key = try internal_keys.artifactNamedPrefixAlloc(alloc, "doc:clear-retry", "asset", "relations_v1");
    defer alloc.free(extraction_key);
    try store.put(extraction_key, test_extraction);
    const changed = [_][]const u8{extraction_key};

    var initial = CaptureWriter{ .alloc = alloc, .store = store };
    defer initial.deinit();
    try processRecordKeys(alloc, &resolvers, store, null, &changed, &initial, CaptureWriter.writeFn, null, null);
    try testing.expectEqual(@as(u64, 1), initial.inferred_calls);

    try store.delete(extraction_key);
    var commit_then_fail = CommitThenFailWriter{ .store = store };
    try testing.expectError(
        error.InjectedPostCommitHandoffFailure,
        processRecordKeys(alloc, &resolvers, store, null, &changed, &commit_then_fail, CommitThenFailWriter.writeFn, null, null),
    );

    const resolution_key = try internal_keys.resolutionArtifactKeyAlloc(alloc, "doc:clear-retry", "resolution_v1");
    defer alloc.free(resolution_key);
    const locally_cleared = try store.get(alloc, resolution_key);
    defer if (locally_cleared) |value| alloc.free(value);
    try testing.expect(locally_cleared == null);

    var retry = CaptureWriter{ .alloc = alloc, .store = store };
    defer retry.deinit();
    try processRecordKeys(alloc, &resolvers, store, null, &changed, &retry, CaptureWriter.writeFn, null, null);
    try testing.expectEqual(@as(u64, 1), retry.inferred_calls);
    try testing.expectEqual(@as(u64, 0), retry.graph_only_calls);

    retry.calls = 0;
    try processRecordKeys(alloc, &resolvers, store, null, &changed, &retry, CaptureWriter.writeFn, null, null);
    try testing.expectEqual(@as(u64, 0), retry.calls);
}

test "processRecordKeys resolves changed asset keys and journals resolution keys" {
    const alloc = testing.allocator;
    const resolvers = [_]ResolverConfig{.{
        .name = "kg",
        .table = "entities",
        .source_artifact = "relations_v1",
        .resolution_artifact = "resolution_v1",
        .key_template = "{{ slug _entity.text }}",
        .config_generation = 1,
    }};

    var fake = FakeStore{ .alloc = alloc };
    defer fake.deinit();
    var das = DbArtifactStore(FakeStore){ .store = &fake };
    const store = das.artifactStore();

    const extraction_key = try internal_keys.artifactNamedPrefixAlloc(alloc, "doc:r", "asset", "relations_v1");
    defer alloc.free(extraction_key);
    try store.put(extraction_key, test_extraction);

    var writer = CaptureWriter{ .alloc = alloc, .store = store };
    defer writer.deinit();

    // A record carrying the extraction key plus a non-asset key (ignored).
    const changed = [_][]const u8{ extraction_key, "not-an-artifact" };
    try processRecordKeys(alloc, &resolvers, store, null, &changed, &writer, CaptureWriter.writeFn, null, null);

    const resolution_key = try internal_keys.resolutionArtifactKeyAlloc(alloc, "doc:r", "resolution_v1");
    defer alloc.free(resolution_key);
    try testing.expectEqual(@as(usize, 1), writer.keys.items.len);
    try testing.expectEqualSlices(u8, resolution_key, writer.keys.items[0]);
    try testing.expectEqual(@as(u64, 1), writer.calls);
    try testing.expectEqual(@as(u64, 1), writer.inferred_calls);
    try testing.expectEqual(@as(u64, 0), writer.graph_only_calls);

    // Idempotent resolution re-emits only graph reconciliation: source
    // metadata may have changed, but the entity promotion payload did not.
    writer.calls = 0;
    try processRecordKeys(alloc, &resolvers, store, null, &changed, &writer, CaptureWriter.writeFn, null, null);
    try testing.expectEqual(@as(usize, 2), writer.keys.items.len);
    try testing.expectEqualSlices(u8, resolution_key, writer.keys.items[1]);
    try testing.expectEqual(@as(u64, 1), writer.calls);
    try testing.expectEqual(@as(u64, 1), writer.inferred_calls);
    try testing.expectEqual(@as(u64, 1), writer.graph_only_calls);
}

test "processRecordKeys fans one source artifact out to all consuming resolvers" {
    const alloc = testing.allocator;
    const resolvers = [_]ResolverConfig{
        .{
            .name = "people",
            .table = "entities",
            .source_artifact = "relations_v1",
            .resolution_artifact = "people_resolution_v1",
            .key_template = "people/{{ slug _entity.text }}",
            .config_generation = 1,
        },
        .{
            .name = "orgs",
            .table = "entities",
            .source_artifact = "relations_v1",
            .resolution_artifact = "org_resolution_v1",
            .key_template = "orgs/{{ slug _entity.text }}",
            .config_generation = 1,
        },
    };

    var fake = FakeStore{ .alloc = alloc };
    defer fake.deinit();
    var das = DbArtifactStore(FakeStore){ .store = &fake };
    const store = das.artifactStore();

    const extraction_key = try internal_keys.artifactNamedPrefixAlloc(alloc, "doc:fanout", "asset", "relations_v1");
    defer alloc.free(extraction_key);
    try store.put(extraction_key, test_extraction);

    var writer = CaptureWriter{ .alloc = alloc, .store = store };
    defer writer.deinit();
    const changed = [_][]const u8{extraction_key};
    try processRecordKeys(alloc, &resolvers, store, null, &changed, &writer, CaptureWriter.writeFn, null, null);

    const people_key = try internal_keys.resolutionArtifactKeyAlloc(alloc, "doc:fanout", "people_resolution_v1");
    defer alloc.free(people_key);
    const org_key = try internal_keys.resolutionArtifactKeyAlloc(alloc, "doc:fanout", "org_resolution_v1");
    defer alloc.free(org_key);
    try testing.expectEqual(@as(usize, 2), writer.keys.items.len);
    try testing.expectEqualSlices(u8, people_key, writer.keys.items[0]);
    try testing.expectEqualSlices(u8, org_key, writer.keys.items[1]);
    // Both resolver outputs share one writer handoff; production publishes all
    // completion markers in one follow-up metadata transaction.
    try testing.expectEqual(@as(u64, 1), writer.handoff_calls);
}

test "event identity sibling inputs exclude event-only reverse dependencies" {
    const Probe = struct {
        reads: usize = 0,
        fn get(ptr: *anyopaque, _: std.mem.Allocator, _: []const u8) anyerror!?[]u8 {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.reads += 1;
            return error.TestUnexpectedResult;
        }
        fn put(_: *anyopaque, _: []const u8, _: []const u8) anyerror!void {
            return error.TestUnexpectedResult;
        }
        fn delete(_: *anyopaque, _: []const u8) anyerror!void {
            return error.TestUnexpectedResult;
        }
    };
    const a = testing.allocator;
    var configs = [_]ResolverConfig{
        .{ .name = "events", .table = "events", .source_artifact = "kg", .resolution_artifact = "events_resolved", .key_template = "event/{{ hash _entity.event_identity }}", .labels = &.{ "event", "Event" } },
        .{ .name = "entities", .table = "entities", .source_artifact = "kg", .resolution_artifact = "entities_resolved", .key_template = "entity/{{ slug _entity.text }}" },
    };
    var probe: Probe = .{};
    const store: resolver_lib.ArtifactStore = .{ .ptr = &probe, .vtable = &.{ .get = Probe.get, .put = Probe.put, .delete = Probe.delete } };
    const key = try internal_keys.artifactNamedPrefixAlloc(a, "doc", "asset", "kg");
    defer a.free(key);
    var source = (try parseSourceArtifactKeyAlloc(a, key)).?;
    defer source.deinit(a);
    try testing.expect(try siblingResolutionsJsonAlloc(a, &configs, &configs[1], store, source, &.{}) == null);
    try testing.expectEqual(@as(usize, 0), probe.reads);
    // A mixed or catch-all sibling can contain non-event participants and
    // still must be read and fenced; do not weaken those causal dependencies.
    configs[0].labels = &.{ "event", "person" };
    try testing.expectError(error.TestUnexpectedResult, siblingResolutionsJsonAlloc(a, &configs, &configs[1], store, source, &.{}));
    configs[0].labels = &.{};
    try testing.expectError(error.TestUnexpectedResult, siblingResolutionsJsonAlloc(a, &configs, &configs[1], store, source, &.{}));
    try testing.expectEqual(@as(usize, 2), probe.reads);
}

test "changed sibling resolution re-drives event identity onto canonical participant keys" {
    const alloc = testing.allocator;
    // Events resolver FIRST so the initial pass computes event identity
    // before the entity resolution exists (raw mention slug), proving the
    // re-drive — not catalog order — converges it onto the canonical key.
    // The static entity key template stands in for a matcher-scorer merge:
    // the canonical key's segment differs from the raw slug.
    const resolvers = [_]ResolverConfig{
        .{
            .name = "events",
            .table = "events",
            .source_artifact = "relations_v1",
            .resolution_artifact = "events_resolution_v1",
            .key_template = "event/{{ hash _entity.event_identity }}",
            .labels = &.{"event"},
            .config_generation = 1,
        },
        .{
            .name = "entities",
            .table = "entities",
            .source_artifact = "relations_v1",
            .resolution_artifact = "entities_resolution_v1",
            .key_template = "entity/merged_survivor",
            .config_generation = 1,
        },
    };
    const extraction =
        \\{
        \\  "entities": [
        \\    {"id": "e0", "label": "person", "text": "A. Lovelace"},
        \\    {"id": "v0", "label": "event", "text": "A. Lovelace spoke.", "predicate": "speak"}
        \\  ],
        \\  "relations": [{"type": "participates_in", "source": "e0", "target": "v0"}]
        \\}
    ;

    var fake = FakeStore{ .alloc = alloc };
    defer fake.deinit();
    var das = DbArtifactStore(FakeStore){ .store = &fake };
    const store = das.artifactStore();

    const extraction_key = try internal_keys.artifactNamedPrefixAlloc(alloc, "doc:merge", "asset", "relations_v1");
    defer alloc.free(extraction_key);
    try store.put(extraction_key, extraction);

    var writer = CaptureWriter{ .alloc = alloc, .store = store };
    defer writer.deinit();

    const changed = [_][]const u8{extraction_key};
    try processRecordKeys(alloc, &resolvers, store, null, &changed, &writer, CaptureWriter.writeFn, null, null);
    try testing.expectEqual(@as(u64, 1), writer.handoff_calls);

    const events_resolution_key = try internal_keys.resolutionArtifactKeyAlloc(alloc, "doc:merge", "events_resolution_v1");
    defer alloc.free(events_resolution_key);
    const entities_resolution_key = try internal_keys.resolutionArtifactKeyAlloc(alloc, "doc:merge", "entities_resolution_v1");
    defer alloc.free(entities_resolution_key);
    const provisional = (try store.get(alloc, events_resolution_key)).?;
    defer alloc.free(provisional);

    // The committed entity resolution re-drives the source: the event
    // resolution is rewritten with the canonical-key identity while the
    // entity recompute is byte-stable (graph-only reconciliation).
    const resolution_changed = [_][]const u8{entities_resolution_key};
    try processRecordKeys(alloc, &resolvers, store, null, &resolution_changed, &writer, CaptureWriter.writeFn, null, null);
    try testing.expectEqual(@as(u64, 2), writer.handoff_calls);
    const canonical = (try store.get(alloc, events_resolution_key)).?;
    defer alloc.free(canonical);
    try testing.expect(!std.mem.eql(u8, provisional, canonical));

    // The fan-back terminates: re-driving from the event resolution finds
    // every recompute byte-stable and commits nothing new.
    const settled = [_][]const u8{events_resolution_key};
    try processRecordKeys(alloc, &resolvers, store, null, &settled, &writer, CaptureWriter.writeFn, null, null);
    try testing.expectEqual(@as(u64, 2), writer.handoff_calls);
}

/// Minimal replay Source for tests: replays a fixed list of encoded records.
const FakeSource = struct {
    const Rec = struct { sequence: u64, payload: []const u8 };
    records: []const Rec,

    fn source(self: *FakeSource) replay_source_mod.Source {
        return .{ .ptr = self, .vtable = &vtable };
    }

    const vtable = replay_source_mod.Source.VTable{
        .open_matching_cursor = openCursor,
        .for_each_matching_record = forEach,
        .latest_matching_sequence = latest,
        .collect_enrichment_document_groups = collectGroups,
        .is_sequence_visible = isVisible,
    };

    fn forEach(
        ptr: *anyopaque,
        alloc: Allocator,
        from_sequence: u64,
        hint: replay_source_mod.TargetHint,
        max_matched_entries: usize,
        ctx: *anyopaque,
        consume: *const fn (ctx: *anyopaque, sequence: u64, payload: []const u8) anyerror!void,
    ) anyerror!replay_source_mod.MatchingRecordStats {
        _ = alloc;
        _ = hint;
        const self: *FakeSource = @ptrCast(@alignCast(ptr));
        var matched: usize = 0;
        var last: u64 = 0;
        for (self.records) |rec| {
            if (rec.sequence <= from_sequence) continue; // exclusive, matching the real source
            if (max_matched_entries != 0 and matched >= max_matched_entries) break;
            try consume(ctx, rec.sequence, rec.payload);
            matched += 1;
            last = rec.sequence;
        }
        return .{ .matched_entries = matched, .last_sequence = last };
    }

    pub fn openCursor(_: *anyopaque, _: Allocator, _: u64, _: replay_source_mod.TargetHint) anyerror!replay_source_mod.MatchingCursor {
        return error.Unsupported;
    }
    fn latest(_: *anyopaque, _: Allocator, _: u64, _: replay_source_mod.TargetHint) anyerror!u64 {
        return error.Unsupported;
    }
    fn collectGroups(_: *anyopaque, _: Allocator, _: u64) anyerror![]replay_source_mod.PendingDocumentGroup {
        return error.Unsupported;
    }
    fn isVisible(_: *anyopaque, _: u64) anyerror!bool {
        return error.Unsupported;
    }
};

test "catchUpWindow resolves matching records and journals resolution writes" {
    const alloc = testing.allocator;
    const resolvers = [_]ResolverConfig{.{
        .name = "kg",
        .table = "entities",
        .source_artifact = "relations_v1",
        .resolution_artifact = "resolution_v1",
        .key_template = "{{ slug _entity.text }}",
        .config_generation = 1,
    }};

    var fake = FakeStore{ .alloc = alloc };
    defer fake.deinit();
    var das = DbArtifactStore(FakeStore){ .store = &fake };
    const store = das.artifactStore();

    const extraction_key = try internal_keys.artifactNamedPrefixAlloc(alloc, "doc:w", "asset", "relations_v1");
    defer alloc.free(extraction_key);
    try store.put(extraction_key, test_extraction);

    const payload = try change_journal_mod.encodeRecord(alloc, .{
        .sequence = 7,
        .changed_artifact_keys = &.{extraction_key},
        .target_hints = &.{.resolution},
    });
    defer alloc.free(payload);

    var fake_source = FakeSource{ .records = &.{.{ .sequence = 7, .payload = payload }} };
    var writer = CaptureWriter{ .alloc = alloc, .store = store };
    defer writer.deinit();

    const max_seen = try catchUpWindow(
        alloc,
        fake_source.source(),
        &resolvers,
        store,
        null,
        1,
        0,
        &writer,
        CaptureWriter.writeFn,
        null,
        null,
    );
    try testing.expectEqual(@as(u64, 7), max_seen);

    const resolution_key = try internal_keys.resolutionArtifactKeyAlloc(alloc, "doc:w", "resolution_v1");
    defer alloc.free(resolution_key);
    try testing.expect(fake.map.contains(resolution_key));
    try testing.expectEqual(@as(usize, 1), writer.keys.items.len);
    try testing.expectEqualSlices(u8, resolution_key, writer.keys.items[0]);
}

test "catchUpWindow with no matching records returns from_sequence" {
    const alloc = testing.allocator;
    const resolvers = [_]ResolverConfig{};
    var fake = FakeStore{ .alloc = alloc };
    defer fake.deinit();
    var das = DbArtifactStore(FakeStore){ .store = &fake };
    var fake_source = FakeSource{ .records = &.{} };
    var writer = CaptureWriter{ .alloc = alloc };
    defer writer.deinit();

    const max_seen = try catchUpWindow(alloc, fake_source.source(), &resolvers, das.artifactStore(), null, 5, 0, &writer, CaptureWriter.writeFn, null, null);
    try testing.expectEqual(@as(u64, 5), max_seen);
    try testing.expectEqual(@as(u64, 0), writer.calls);
}

test "ResolutionRuntime compiles end-to-end" {
    testing.refAllDecls(ResolutionRuntime);
}

test "processChangedExtraction with exact_key blocking links to an existing entity" {
    const alloc = testing.allocator;
    const resolvers = [_]ResolverConfig{.{
        .name = "kg",
        .table = "entities",
        .source_artifact = "relations_v1",
        .resolution_artifact = "resolution_v1",
        .key_template = "{{ lower _entity.label }}/{{ slug _entity.text }}",
        .candidate_search = "exact_key",
        .scorer_json =
        \\{ "comparisons": [ { "name": "n", "left": "canonical_text", "right": "canonical_name",
        \\  "levels": [ { "when": "exact", "weight": 8.0 }, { "else": true, "weight": -6.0 } ] } ],
        \\  "combine": { "bias": -3.0 }, "decision": { "match": 0.9 } }
        ,
        .config_generation = 1,
    }};

    var map = MapStore{ .alloc = alloc };
    defer map.deinit();
    const store = map.store();

    const extraction_key = try internal_keys.artifactNamedPrefixAlloc(alloc, "doc:a", "asset", "relations_v1");
    defer alloc.free(extraction_key);
    try store.put(extraction_key,
        \\{ "entities": [ { "id": "e0", "label": "person", "text": "Ada Lovelace" } ] }
    );
    // An existing canonical entity at the key the resolver would mint.
    const entity_doc_key = try internal_keys.documentKeyAlloc(alloc, "person/ada_lovelace");
    defer alloc.free(entity_doc_key);
    try store.put(entity_doc_key,
        \\{ "canonical_name": "Ada Lovelace", "label": "person" }
    );

    const outcome = (try processChangedExtraction(alloc, &resolvers, store, null, extraction_key, null, null)).?;
    defer alloc.free(outcome.resolution_key);
    try testing.expectEqual(resolver_lib.RunResult.written, outcome.result);

    const resolution_key = try internal_keys.resolutionArtifactKeyAlloc(alloc, "doc:a", "resolution_v1");
    defer alloc.free(resolution_key);
    const stored = (try store.get(alloc, resolution_key)).?;
    defer alloc.free(stored);
    var parsed = try std.json.parseFromSlice(std.json.Value, alloc, stored, .{});
    defer parsed.deinit();
    const ent = parsed.value.object.get("entities").?.array.items[0].object;
    // Linked to the existing entity (decision=match), not minted as new.
    try testing.expectEqualStrings("match", ent.get("decision").?.string);
    try testing.expectEqualStrings("person/ada_lovelace", ent.get("doc_ref").?.object.get("key").?.string);
}

test "prefix blocking links a typo'd mention to an existing entity with a different key" {
    const alloc = testing.allocator;
    const resolvers = [_]ResolverConfig{.{
        .name = "kg",
        .table = "entities",
        .source_artifact = "relations_v1",
        .resolution_artifact = "resolution_v1",
        .key_template = "{{ lower _entity.label }}/{{ slug _entity.text }}",
        .candidate_search = "prefix",
        .candidate_limit = 3,
        .scorer_json =
        \\{ "comparisons": [ { "name": "n", "left": "canonical_text", "right": "canonical_name",
        \\  "levels": [ { "when": "jaro_winkler > 0.9", "weight": 8.0 }, { "else": true, "weight": -6.0 } ] } ],
        \\  "combine": { "bias": -3.0 }, "decision": { "match": 0.9 } }
        ,
        .config_generation = 1,
    }};

    var map = MapStore{ .alloc = alloc };
    defer map.deinit();
    const store = map.store();

    // The mention has a typo and would mint "person/ada_lovlace".
    const extraction_key = try internal_keys.artifactNamedPrefixAlloc(alloc, "doc:a", "asset", "relations_v1");
    defer alloc.free(extraction_key);
    try store.put(extraction_key,
        \\{ "entities": [ { "id": "e0", "label": "person", "text": "Ada Lovlace" } ] }
    );
    // An existing entity under the correct (different) key.
    const entity_doc_key = try internal_keys.documentKeyAlloc(alloc, "person/ada_lovelace");
    defer alloc.free(entity_doc_key);
    try store.put(entity_doc_key,
        \\{ "canonical_name": "Ada Lovelace", "label": "person" }
    );

    const outcome = (try processChangedExtraction(alloc, &resolvers, store, null, extraction_key, null, null)).?;
    defer alloc.free(outcome.resolution_key);

    const resolution_key = try internal_keys.resolutionArtifactKeyAlloc(alloc, "doc:a", "resolution_v1");
    defer alloc.free(resolution_key);
    const stored = (try store.get(alloc, resolution_key)).?;
    defer alloc.free(stored);
    var parsed = try std.json.parseFromSlice(std.json.Value, alloc, stored, .{});
    defer parsed.deinit();
    const ent = parsed.value.object.get("entities").?.array.items[0].object;
    try testing.expectEqualStrings("match", ent.get("decision").?.string);
    // Linked to the existing entity (prefix scan + scorer), not the typo'd mint.
    try testing.expectEqualStrings("person/ada_lovelace", ent.get("doc_ref").?.object.get("key").?.string);
}

test "reresolveAll re-resolves the corpus when a resolver config generation bumps" {
    const alloc = testing.allocator;
    var map = MapStore{ .alloc = alloc };
    defer map.deinit();
    const store = map.store();

    const extraction_key = try internal_keys.artifactNamedPrefixAlloc(alloc, "doc:a", "asset", "relations_v1");
    defer alloc.free(extraction_key);
    try store.put(extraction_key,
        \\{ "entities": [ { "id": "e0", "label": "person", "text": "Ada Lovelace" } ] }
    );

    const resolution_key = try internal_keys.resolutionArtifactKeyAlloc(alloc, "doc:a", "resolution_v1");
    defer alloc.free(resolution_key);

    // Resolve at config_generation 1.
    {
        const resolvers = [_]ResolverConfig{.{
            .name = "kg",
            .table = "entities",
            .source_artifact = "relations_v1",
            .resolution_artifact = "resolution_v1",
            .key_template = "{{ slug _entity.text }}",
            .config_generation = 1,
        }};
        const outcome = (try processChangedExtraction(alloc, &resolvers, store, null, extraction_key, null, null)).?;
        alloc.free(outcome.resolution_key);
    }
    {
        const stored = (try store.get(alloc, resolution_key)).?;
        defer alloc.free(stored);
        try testing.expect(std.mem.indexOf(u8, stored, "\"config_generation\":1") != null);
    }

    // Bump to config_generation 2: the extraction artifact is unchanged, so the
    // incremental hint never fires; the backfill re-resolves the corpus.
    const bumped = [_]ResolverConfig{.{
        .name = "kg",
        .table = "entities",
        .source_artifact = "relations_v1",
        .resolution_artifact = "resolution_v1",
        .key_template = "{{ slug _entity.text }}",
        .config_generation = 2,
    }};
    var writer = CaptureWriter{ .alloc = alloc, .store = store };
    defer writer.deinit();
    const reresolved = try reresolveAll(alloc, store, &bumped, null, null, &writer, CaptureWriter.writeFn);
    try testing.expectEqual(@as(usize, 1), reresolved);
    // The re-resolution changed the artifact (new generation) and was journaled.
    try testing.expectEqual(@as(usize, 1), writer.keys.items.len);
    try testing.expectEqualSlices(u8, resolution_key, writer.keys.items[0]);

    const restored = (try store.get(alloc, resolution_key)).?;
    defer alloc.free(restored);
    try testing.expect(std.mem.indexOf(u8, restored, "\"config_generation\":2") != null);

    // Idempotent: a second backfill at the same generation reconciles graph
    // state without repeating entity promotion.
    writer.calls = 0;
    for (writer.keys.items) |k| alloc.free(k);
    writer.keys.clearRetainingCapacity();
    _ = try reresolveAll(alloc, store, &bumped, null, null, &writer, CaptureWriter.writeFn);
    try testing.expectEqual(@as(u64, 1), writer.calls);
    try testing.expectEqual(@as(u64, 1), writer.inferred_calls);
    try testing.expectEqual(@as(u64, 1), writer.graph_only_calls);
}

test "enqueueReresolveBacklogWindow queues bounded extraction artifact windows" {
    const alloc = testing.allocator;
    const resolvers = [_]ResolverConfig{.{
        .name = "kg",
        .table = "entities",
        .source_artifact = "relations_v1",
        .resolution_artifact = "resolution_v1",
        .key_template = "{{ slug _entity.text }}",
        .config_generation = 2,
    }};

    var map = MapStore{ .alloc = alloc };
    defer map.deinit();
    const store = map.store();

    const extraction_a = try internal_keys.artifactNamedPrefixAlloc(alloc, "doc:a", "asset", "relations_v1");
    defer alloc.free(extraction_a);
    const extraction_b = try internal_keys.artifactNamedPrefixAlloc(alloc, "doc:b", "asset", "relations_v1");
    defer alloc.free(extraction_b);
    const extraction_c = try internal_keys.artifactNamedPrefixAlloc(alloc, "doc:c", "asset", "relations_v1");
    defer alloc.free(extraction_c);
    const unrelated = try internal_keys.artifactNamedPrefixAlloc(alloc, "doc:x", "asset", "other_v1");
    defer alloc.free(unrelated);
    try store.put(extraction_a, "{\"entities\":[]}");
    try store.put(extraction_b, "{\"entities\":[]}");
    try store.put(extraction_c, "{\"entities\":[]}");
    try store.put(unrelated, "{\"entities\":[]}");
    const marker_a = try internal_keys.assetArtifactSourceIndexKeyAlloc(alloc, "relations_v1", "doc:a");
    defer alloc.free(marker_a);
    const marker_b = try internal_keys.assetArtifactSourceIndexKeyAlloc(alloc, "relations_v1", "doc:b");
    defer alloc.free(marker_b);
    const marker_c = try internal_keys.assetArtifactSourceIndexKeyAlloc(alloc, "relations_v1", "doc:c");
    defer alloc.free(marker_c);
    const marker_x = try internal_keys.assetArtifactSourceIndexKeyAlloc(alloc, "other_v1", "doc:x");
    defer alloc.free(marker_x);
    try store.put(marker_a, extraction_a);
    try store.put(marker_b, extraction_b);
    try store.put(marker_c, extraction_c);
    try store.put(marker_x, unrelated);

    var writer = CaptureWriter{ .alloc = alloc };
    defer writer.deinit();

    var first = try enqueueReresolveBacklogWindow(alloc, store, &resolvers, "", null, 2, &writer, CaptureWriter.writeFn);
    defer first.deinit(alloc);
    try testing.expectEqual(@as(usize, 2), first.queued);
    try testing.expect(!first.complete);
    try testing.expect(first.resume_after != null);
    try testing.expectEqual(@as(u64, 1), writer.calls);
    try testing.expectEqual(@as(usize, 2), writer.keys.items.len);
    try testing.expectEqualStrings(extraction_a, writer.keys.items[0]);
    try testing.expectEqualStrings(extraction_b, writer.keys.items[1]);

    var second = try enqueueReresolveBacklogWindow(alloc, store, &resolvers, first.resume_after, null, 2, &writer, CaptureWriter.writeFn);
    defer second.deinit(alloc);
    try testing.expectEqual(@as(usize, 1), second.queued);
    try testing.expect(second.complete);
    try testing.expectEqual(@as(u64, 2), writer.calls);
    try testing.expectEqual(@as(usize, 3), writer.keys.items.len);
    try testing.expectEqualStrings(extraction_c, writer.keys.items[2]);
}

test "enqueueReresolveBacklogWindow repairs legacy asset source index markers" {
    const alloc = testing.allocator;
    const resolvers = [_]ResolverConfig{.{
        .name = "kg",
        .table = "entities",
        .source_artifact = "relations_v1",
        .resolution_artifact = "resolution_v1",
        .key_template = "{{ slug _entity.text }}",
        .config_generation = 1,
    }};

    var map = MapStore{ .alloc = alloc };
    defer map.deinit();
    const store = map.store();

    const extraction_key = try internal_keys.artifactNamedPrefixAlloc(alloc, "doc:legacy", "asset", "relations_v1");
    defer alloc.free(extraction_key);
    try store.put(extraction_key, test_extraction);
    const marker_key = try internal_keys.assetArtifactSourceIndexKeyAlloc(alloc, "relations_v1", "doc:legacy");
    defer alloc.free(marker_key);
    try testing.expect((try store.get(alloc, marker_key)) == null);

    var writer = CaptureWriter{ .alloc = alloc };
    defer writer.deinit();

    var first = try enqueueReresolveBacklogWindow(alloc, store, &resolvers, "", "", 16, &writer, CaptureWriter.writeFn);
    defer first.deinit(alloc);
    try testing.expectEqual(@as(usize, 1), first.queued);
    try testing.expect(first.complete);
    try testing.expect(first.repair_complete);
    try testing.expectEqual(@as(u64, 1), writer.calls);
    try testing.expectEqual(@as(usize, 1), writer.keys.items.len);
    try testing.expectEqualStrings(extraction_key, writer.keys.items[0]);

    const repaired_marker = (try store.get(alloc, marker_key)).?;
    defer alloc.free(repaired_marker);
    try testing.expectEqualStrings(extraction_key, repaired_marker);
}

test "enqueueReresolveBacklogWindow queues chunk source subscriptions from repair scans" {
    const alloc = testing.allocator;
    const resolvers = [_]ResolverConfig{.{
        .name = "kg",
        .table = "entities",
        .source_artifact = "document_chunks_v1",
        .source_artifact_kind = .chunk,
        .resolution_artifact = "chunk_resolution_v1",
        .key_template = "{{ slug _entity.text }}",
        .config_generation = 1,
    }};

    var map = MapStore{ .alloc = alloc };
    defer map.deinit();
    const store = map.store();

    const chunk_key = try internal_keys.documentUnitChunkArtifactKeyAlloc(alloc, "doc:a", "document_chunks_v1", "page:000001", 3);
    defer alloc.free(chunk_key);
    const asset_key = try internal_keys.artifactNamedPrefixAlloc(alloc, "doc:a", "asset", "document_chunks_v1");
    defer alloc.free(asset_key);
    try store.put(chunk_key, test_extraction);
    try store.put(asset_key, test_extraction);

    var writer = CaptureWriter{ .alloc = alloc };
    defer writer.deinit();

    var first = try enqueueReresolveBacklogWindow(alloc, store, &resolvers, "", "", 16, &writer, CaptureWriter.writeFn);
    defer first.deinit(alloc);
    try testing.expectEqual(@as(usize, 1), first.queued);
    try testing.expect(first.complete);
    try testing.expect(first.repair_complete);
    try testing.expectEqual(@as(u64, 1), writer.calls);
    try testing.expectEqual(@as(usize, 1), writer.keys.items.len);
    try testing.expectEqualStrings(chunk_key, writer.keys.items[0]);
}

test "recordReviewDecision makes re-resolution honor a curated override" {
    const alloc = testing.allocator;
    const resolvers = [_]ResolverConfig{.{
        .name = "kg",
        .table = "entities",
        .source_artifact = "relations_v1",
        .resolution_artifact = "resolution_v1",
        .key_template = "{{ slug _entity.text }}",
        .config_generation = 1,
    }};

    var map = MapStore{ .alloc = alloc };
    defer map.deinit();
    const store = map.store();

    const extraction_key = try internal_keys.artifactNamedPrefixAlloc(alloc, "doc:a", "asset", "relations_v1");
    defer alloc.free(extraction_key);
    try store.put(extraction_key,
        \\{ "entities": [ { "id": "e0", "label": "person", "text": "Ada Lovelace" } ] }
    );
    const resolution_key = try internal_keys.resolutionArtifactKeyAlloc(alloc, "doc:a", "resolution_v1");
    defer alloc.free(resolution_key);

    // Deterministic first pass mints a new key.
    {
        const outcome = (try processChangedExtraction(alloc, &resolvers, store, null, extraction_key, null, null)).?;
        alloc.free(outcome.resolution_key);
        const stored = (try store.get(alloc, resolution_key)).?;
        defer alloc.free(stored);
        try testing.expect(std.mem.indexOf(u8, stored, "\"decision\":\"new\"") != null);
        try testing.expect(std.mem.indexOf(u8, stored, "\"key\":\"ada_lovelace\"") != null);
    }

    // A curator links the mention to an existing canonical entity.
    var writer = CaptureWriter{ .alloc = alloc };
    defer writer.deinit();
    _ = try recordReviewDecisionAndEnqueue(
        alloc,
        store,
        "doc:a",
        "relations_v1",
        "resolution_v1",
        "e0",
        .match,
        "entities",
        "person/ada_canonical",
        &writer,
        CaptureWriter.writeFn,
    );
    try testing.expectEqual(@as(u64, 1), writer.calls);
    try testing.expectEqual(@as(usize, 1), writer.keys.items.len);
    try testing.expectEqualStrings(extraction_key, writer.keys.items[0]);

    // Re-resolution now honors the override.
    {
        const outcome = (try processChangedExtraction(alloc, &resolvers, store, null, extraction_key, null, null)).?;
        alloc.free(outcome.resolution_key);
        const stored = (try store.get(alloc, resolution_key)).?;
        defer alloc.free(stored);
        var parsed = try std.json.parseFromSlice(std.json.Value, alloc, stored, .{});
        defer parsed.deinit();
        const ent = parsed.value.object.get("entities").?.array.items[0].object;
        try testing.expectEqualStrings("match", ent.get("decision").?.string);
        try testing.expectEqualStrings("person/ada_canonical", ent.get("doc_ref").?.object.get("key").?.string);
    }
}

test "recordReviewDecision scopes overrides to source and resolution artifacts" {
    const alloc = testing.allocator;
    const resolvers = [_]ResolverConfig{
        .{
            .name = "kg_people",
            .table = "entities",
            .source_artifact = "relations_v1",
            .resolution_artifact = "resolution_v1",
            .key_template = "{{ slug _entity.text }}",
            .config_generation = 1,
        },
        .{
            .name = "kg_other",
            .table = "entities",
            .source_artifact = "other_v1",
            .resolution_artifact = "other_resolution_v1",
            .key_template = "{{ slug _entity.text }}",
            .config_generation = 1,
        },
    };

    var map = MapStore{ .alloc = alloc };
    defer map.deinit();
    const store = map.store();

    const extraction_a = try internal_keys.artifactNamedPrefixAlloc(alloc, "doc:a", "asset", "relations_v1");
    defer alloc.free(extraction_a);
    const extraction_b = try internal_keys.artifactNamedPrefixAlloc(alloc, "doc:a", "asset", "other_v1");
    defer alloc.free(extraction_b);
    try store.put(extraction_a,
        \\{ "entities": [ { "id": "e0", "label": "person", "text": "Ada Lovelace" } ] }
    );
    try store.put(extraction_b,
        \\{ "entities": [ { "id": "e0", "label": "person", "text": "Grace Hopper" } ] }
    );

    {
        const outcome = (try processChangedExtraction(alloc, &resolvers, store, null, extraction_a, null, null)).?;
        alloc.free(outcome.resolution_key);
    }
    {
        const outcome = (try processChangedExtraction(alloc, &resolvers, store, null, extraction_b, null, null)).?;
        alloc.free(outcome.resolution_key);
    }

    var writer = CaptureWriter{ .alloc = alloc };
    defer writer.deinit();
    _ = try recordReviewDecisionAndEnqueue(
        alloc,
        store,
        "doc:a",
        "relations_v1",
        "resolution_v1",
        "e0",
        .match,
        "entities",
        "person/ada_canonical",
        &writer,
        CaptureWriter.writeFn,
    );

    {
        const outcome = (try processChangedExtraction(alloc, &resolvers, store, null, extraction_a, null, null)).?;
        alloc.free(outcome.resolution_key);
    }
    {
        const outcome = (try processChangedExtraction(alloc, &resolvers, store, null, extraction_b, null, null)).?;
        alloc.free(outcome.resolution_key);
    }

    const resolution_a = try internal_keys.resolutionArtifactKeyAlloc(alloc, "doc:a", "resolution_v1");
    defer alloc.free(resolution_a);
    const resolution_b = try internal_keys.resolutionArtifactKeyAlloc(alloc, "doc:a", "other_resolution_v1");
    defer alloc.free(resolution_b);
    const stored_a = (try store.get(alloc, resolution_a)).?;
    defer alloc.free(stored_a);
    const stored_b = (try store.get(alloc, resolution_b)).?;
    defer alloc.free(stored_b);

    try testing.expect(std.mem.indexOf(u8, stored_a, "\"decision\":\"match\"") != null);
    try testing.expect(std.mem.indexOf(u8, stored_a, "\"key\":\"person/ada_canonical\"") != null);
    try testing.expect(std.mem.indexOf(u8, stored_b, "\"key\":\"grace_hopper\"") != null);
    try testing.expect(std.mem.indexOf(u8, stored_b, "person/ada_canonical") == null);
}

test "listPendingReviews collects review-band mentions awaiting curation" {
    const alloc = testing.allocator;
    const resolvers = [_]ResolverConfig{.{
        .name = "kg",
        .table = "entities",
        .source_artifact = "relations_v1",
        .resolution_artifact = "resolution_v1",
        .key_template = "{{ slug _entity.text }}",
        .config_generation = 1,
    }};

    var map = MapStore{ .alloc = alloc };
    defer map.deinit();
    const store = map.store();

    // A resolution artifact with one matched and one review-band mention.
    const res_a = try internal_keys.resolutionArtifactKeyAlloc(alloc, "doc:a", "resolution_v1");
    defer alloc.free(res_a);
    try store.put(res_a,
        \\{"config_generation":1,"entities":[
        \\  {"local_id":"e0","doc_ref":{"table":"entities","key":"person/ada_lovelace"},"confidence":0.98,"decision":"match"},
        \\  {"local_id":"e1","doc_ref":{"table":"entities","key":"person/a_lovelace"},"confidence":0.72,"decision":"review","alternatives":[{"table":"entities","key":"person/ada"},{"table":"entities","key":"person/augusta"}]}
        \\]}
    );
    // A second document with a review-band mention.
    const res_b = try internal_keys.resolutionArtifactKeyAlloc(alloc, "doc:b", "resolution_v1");
    defer alloc.free(res_b);
    try store.put(res_b,
        \\{"config_generation":1,"entities":[
        \\  {"local_id":"e0","doc_ref":{"table":"entities","key":"org/antflyish"},"confidence":0.68,"decision":"review"}
        \\]}
    );

    const reviews = try listPendingReviews(alloc, store, &resolvers);
    defer freePendingReviews(alloc, reviews);

    // Only the two review-band mentions appear, not the match.
    try testing.expectEqual(@as(usize, 2), reviews.len);
    var saw_a = false;
    var saw_b = false;
    for (reviews) |r| {
        try testing.expectEqualStrings("entities", r.table);
        try testing.expectEqualStrings("relations_v1", r.source_artifact);
        try testing.expectEqualStrings("resolution_v1", r.resolution_artifact);
        if (std.mem.eql(u8, r.doc_key, "doc:a")) {
            saw_a = true;
            try testing.expectEqualStrings("e1", r.local_id);
            try testing.expectEqualStrings("person/a_lovelace", r.key);
            try testing.expectEqual(2, r.alternatives.len);
            try testing.expectEqualStrings("person/ada", r.alternatives[0].key);
        } else if (std.mem.eql(u8, r.doc_key, "doc:b")) {
            saw_b = true;
            try testing.expectEqualStrings("org/antflyish", r.key);
        }
    }
    try testing.expect(saw_a and saw_b);
}

test "prefix blocking follows a merged_into redirect to the survivor entity" {
    const alloc = testing.allocator;
    const resolvers = [_]ResolverConfig{.{
        .name = "kg",
        .table = "entities",
        .source_artifact = "relations_v1",
        .resolution_artifact = "resolution_v1",
        .key_template = "{{ lower _entity.label }}/{{ slug _entity.text }}",
        .candidate_search = "prefix",
        .scorer_json =
        \\{ "comparisons": [ { "name": "n", "left": "canonical_text", "right": "canonical_name",
        \\  "levels": [ { "when": "exact", "weight": 8.0 }, { "else": true, "weight": -6.0 } ] } ],
        \\  "combine": { "bias": -3.0 }, "decision": { "match": 0.9 } }
        ,
        .config_generation = 1,
    }};

    var map = MapStore{ .alloc = alloc };
    defer map.deinit();
    const store = map.store();

    const extraction_key = try internal_keys.artifactNamedPrefixAlloc(alloc, "doc:a", "asset", "relations_v1");
    defer alloc.free(extraction_key);
    try store.put(extraction_key,
        \\{ "entities": [ { "id": "e0", "label": "person", "text": "Ada Lovelace" } ] }
    );
    // The entity blocked by prefix is a merged-away duplicate pointing at the
    // surviving canonical entity via merged_into.
    const dup_key = try internal_keys.documentKeyAlloc(alloc, "person/ada_lovelace");
    defer alloc.free(dup_key);
    try store.put(dup_key,
        \\{ "canonical_name": "Ada Lovelace", "label": "person", "merged_into": "person/ada_canonical" }
    );
    const survivor_key = try internal_keys.documentKeyAlloc(alloc, "person/ada_canonical");
    defer alloc.free(survivor_key);
    try store.put(survivor_key,
        \\{ "canonical_name": "Augusta Ada King", "label": "person" }
    );

    const outcome = (try processChangedExtraction(alloc, &resolvers, store, null, extraction_key, null, null)).?;
    defer alloc.free(outcome.resolution_key);

    const resolution_key = try internal_keys.resolutionArtifactKeyAlloc(alloc, "doc:a", "resolution_v1");
    defer alloc.free(resolution_key);
    const stored = (try store.get(alloc, resolution_key)).?;
    defer alloc.free(stored);
    var parsed = try std.json.parseFromSlice(std.json.Value, alloc, stored, .{});
    defer parsed.deinit();
    const ent = parsed.value.object.get("entities").?.array.items[0].object;
    try testing.expectEqualStrings("match", ent.get("decision").?.string);
    // Resolved to the survivor named by merged_into, not the matched duplicate.
    try testing.expectEqualStrings("person/ada_canonical", ent.get("doc_ref").?.object.get("key").?.string);
    try testing.expectEqualStrings("Augusta Ada King", ent.get("canonical_name").?.string);
    try testing.expectEqualStrings("Ada Lovelace", ent.get("surface_form").?.string);
}

test "prefix blocking reviews a merged_into redirect when the survivor entity is unavailable" {
    const alloc = testing.allocator;
    const resolvers = [_]ResolverConfig{.{
        .name = "kg",
        .table = "entities",
        .source_artifact = "relations_v1",
        .resolution_artifact = "resolution_v1",
        .key_template = "{{ lower _entity.label }}/{{ slug _entity.text }}",
        .candidate_search = "prefix",
        .scorer_json =
        \\{ "comparisons": [ { "name": "n", "left": "canonical_text", "right": "canonical_name",
        \\  "levels": [ { "when": "exact", "weight": 8.0 }, { "else": true, "weight": -6.0 } ] } ],
        \\  "combine": { "bias": -3.0 }, "decision": { "match": 0.9 } }
        ,
        .config_generation = 1,
    }};

    var map = MapStore{ .alloc = alloc };
    defer map.deinit();
    const store = map.store();

    const extraction_key = try internal_keys.artifactNamedPrefixAlloc(alloc, "doc:a", "asset", "relations_v1");
    defer alloc.free(extraction_key);
    try store.put(extraction_key,
        \\{ "entities": [ { "id": "e0", "label": "person", "text": "Ada Lovelace" } ] }
    );
    const dup_key = try internal_keys.documentKeyAlloc(alloc, "person/ada_lovelace");
    defer alloc.free(dup_key);
    try store.put(dup_key,
        \\{ "canonical_name": "Ada Lovelace", "label": "person", "merged_into": "person/ada_canonical" }
    );

    const outcome = (try processChangedExtraction(alloc, &resolvers, store, null, extraction_key, null, null)).?;
    defer alloc.free(outcome.resolution_key);

    const resolution_key = try internal_keys.resolutionArtifactKeyAlloc(alloc, "doc:a", "resolution_v1");
    defer alloc.free(resolution_key);
    const stored = (try store.get(alloc, resolution_key)).?;
    defer alloc.free(stored);
    var parsed = try std.json.parseFromSlice(std.json.Value, alloc, stored, .{});
    defer parsed.deinit();
    const ent = parsed.value.object.get("entities").?.array.items[0].object;
    try testing.expectEqualStrings("review", ent.get("decision").?.string);
    try testing.expectEqualStrings("person/ada_lovelace", ent.get("doc_ref").?.object.get("key").?.string);
    try testing.expectEqualStrings("Ada Lovelace", ent.get("canonical_name").?.string);
}

test "embedding (cosine) scoring links via prefix blocking" {
    const alloc = testing.allocator;
    const resolvers = [_]ResolverConfig{.{
        .name = "kg",
        .table = "entities",
        .source_artifact = "relations_v1",
        .resolution_artifact = "resolution_v1",
        .key_template = "{{ lower _entity.label }}/{{ slug _entity.text }}",
        .candidate_search = "prefix",
        .scorer_json =
        \\{ "comparisons": [ { "name": "emb", "left": "name_embedding", "right": "name_embedding",
        \\  "levels": [ { "when": "cosine > 0.9", "weight": 8.0 }, { "else": true, "weight": -6.0 } ] } ],
        \\  "combine": { "bias": -3.0 }, "decision": { "match": 0.9 } }
        ,
        .config_generation = 1,
    }};

    var map = MapStore{ .alloc = alloc };
    defer map.deinit();
    const store = map.store();

    // Mention carries a query embedding; its text differs from the entity's.
    const extraction_key = try internal_keys.artifactNamedPrefixAlloc(alloc, "doc:a", "asset", "relations_v1");
    defer alloc.free(extraction_key);
    try store.put(extraction_key,
        \\{ "entities": [ { "id": "e0", "label": "person", "text": "A Lovelace", "embedding": [0.1, 0.2, 0.3, 0.4] } ] }
    );
    const entity_doc_key = try internal_keys.documentKeyAlloc(alloc, "person/ada_lovelace");
    defer alloc.free(entity_doc_key);
    try store.put(entity_doc_key,
        \\{ "canonical_name": "Ada Lovelace", "label": "person", "name_embedding": [0.1, 0.2, 0.3, 0.4] }
    );

    const outcome = (try processChangedExtraction(alloc, &resolvers, store, null, extraction_key, null, null)).?;
    defer alloc.free(outcome.resolution_key);

    const resolution_key = try internal_keys.resolutionArtifactKeyAlloc(alloc, "doc:a", "resolution_v1");
    defer alloc.free(resolution_key);
    const stored = (try store.get(alloc, resolution_key)).?;
    defer alloc.free(stored);
    var parsed = try std.json.parseFromSlice(std.json.Value, alloc, stored, .{});
    defer parsed.deinit();
    const ent = parsed.value.object.get("entities").?.array.items[0].object;
    // Linked by embedding similarity despite differing text.
    try testing.expectEqualStrings("match", ent.get("decision").?.string);
    try testing.expectEqualStrings("person/ada_lovelace", ent.get("doc_ref").?.object.get("key").?.string);
}

/// In-memory CandidateSource for cross-shard blocking tests: maps an entity key
/// to its stored JSON doc. Serves all three blocking modes (exact key, label
/// prefix, vector nearest) so the worker's `SourceCandidateProvider` dispatch
/// can be exercised without a live cluster transport.
const FakeCandidateSource = struct {
    alloc: std.mem.Allocator,
    map: std.StringHashMapUnmanaged([]u8) = .empty,
    /// Records the (table) each mode was queried with, for assertions.
    last_table: []const u8 = "",
    last_ann_index: []const u8 = "",
    last_ann_k: usize = 0,
    last_scan_limit: usize = 0,
    exclude_redirects_from_nearest: bool = false,

    pub fn deinit(self: *FakeCandidateSource) void {
        var it = self.map.iterator();
        while (it.next()) |e| {
            self.alloc.free(e.key_ptr.*);
            self.alloc.free(e.value_ptr.*);
        }
        self.map.deinit(self.alloc);
    }

    fn put(self: *FakeCandidateSource, key: []const u8, value: []const u8) !void {
        const owned_value = try self.alloc.dupe(u8, value);
        errdefer self.alloc.free(owned_value);
        const gop = try self.map.getOrPut(self.alloc, key);
        if (gop.found_existing) {
            self.alloc.free(gop.value_ptr.*);
        } else {
            gop.key_ptr.* = try self.alloc.dupe(u8, key);
        }
        gop.value_ptr.* = owned_value;
    }

    fn candidateSource(self: *FakeCandidateSource) CandidateSource {
        return .{ .ptr = self, .vtable = &vtable };
    }

    const vtable = CandidateSource.VTable{
        .get = getFn,
        .scan_prefix = scanPrefixFn,
        .nearest = nearestFn,
    };

    fn getFn(ptr: *anyopaque, allocator: std.mem.Allocator, table: []const u8, key: []const u8) anyerror!?[]u8 {
        const self: *FakeCandidateSource = @ptrCast(@alignCast(ptr));
        self.last_table = table;
        const v = self.map.get(key) orelse return null;
        return try allocator.dupe(u8, v);
    }

    fn scanPrefixFn(
        ptr: *anyopaque,
        allocator: std.mem.Allocator,
        table: []const u8,
        prefix: []const u8,
        opts: CandidateSource.ScanOptions,
        ctx: *anyopaque,
        consume: CandidateSource.Consume,
    ) anyerror!void {
        _ = allocator;
        const self: *FakeCandidateSource = @ptrCast(@alignCast(ptr));
        self.last_table = table;
        self.last_scan_limit = opts.limit;
        var emitted: usize = 0;
        var it = self.map.iterator();
        while (it.next()) |e| {
            if (!std.mem.startsWith(u8, e.key_ptr.*, prefix)) continue;
            if (opts.limit > 0 and emitted >= opts.limit) return;
            try consume(ctx, e.key_ptr.*, e.value_ptr.*);
            emitted += 1;
        }
    }

    fn nearestFn(
        ptr: *anyopaque,
        allocator: std.mem.Allocator,
        table: []const u8,
        query: CandidateSource.NearestQuery,
        ctx: *anyopaque,
        consume: CandidateSource.Consume,
    ) anyerror!void {
        _ = allocator;
        _ = query.embedding;
        const self: *FakeCandidateSource = @ptrCast(@alignCast(ptr));
        self.last_table = table;
        self.last_ann_index = query.index_name;
        self.last_ann_k = query.k;
        var emitted: usize = 0;
        var it = self.map.iterator();
        while (it.next()) |e| {
            if (self.exclude_redirects_from_nearest and std.mem.indexOf(u8, e.value_ptr.*, "merged_into") != null) continue;
            if (emitted >= query.k) break;
            try consume(ctx, e.key_ptr.*, e.value_ptr.*);
            emitted += 1;
        }
    }
};

test "SourceCandidateProvider bulk exact keys retain duplicates missing candidates and merge destinations" {
    const alloc = testing.allocator;
    const Bulk = struct {
        calls: usize = 0,
        gets: usize = 0,
        fn get(ptr: *anyopaque, a: std.mem.Allocator, _: []const u8, key: []const u8) anyerror!?[]u8 {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.gets += 1;
            try testing.expectEqualStrings("person/canonical", key);
            return try a.dupe(u8, "{\"canonical_name\":\"Canonical\",\"label\":\"person\"}");
        }
        fn getMany(ptr: *anyopaque, _: std.mem.Allocator, _: []const u8, keys: []const []const u8, ctx: *anyopaque, consume: CandidateSource.Consume) anyerror!void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.calls += 1;
            if (self.calls == 1) {
                try testing.expectEqual(@as(usize, 2), keys.len);
                try consume(ctx, "person/ada", "{\"canonical_name\":\"Ada\",\"label\":\"person\",\"merged_into\":\"person/canonical\"}");
            } else {
                try testing.expectEqual(@as(usize, 1), keys.len);
                try testing.expectEqualStrings("person/canonical", keys[0]);
                try consume(ctx, keys[0], "{\"canonical_name\":\"Canonical\",\"label\":\"person\"}");
            }
        }
    };
    var fake: Bulk = .{};
    var resolver = try resolver_lib.Resolver.initFromParts(alloc, "entities", "{{ lower _entity.label }}/{{ slug _entity.text }}", .{}, false, "");
    defer resolver.deinit();
    var provider = SourceCandidateProvider{
        .source = .{ .ptr = &fake, .vtable = &.{ .get = Bulk.get, .get_many = Bulk.getMany } },
        .resolver = &resolver,
        .table = "entities",
        .mode = .exact_key,
        .ann_index_name = "",
        .candidate_limit = 25,
    };
    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();
    const entities = [_]resolver_lib.ExtractedEntity{
        .{ .local_id = "one", .label = "person", .text = "Ada" },
        .{ .local_id = "two", .label = "person", .text = "Missing" },
        .{ .local_id = "three", .label = "person", .text = "Ada" },
    };
    var lists: [3][]const resolver_lib.Candidate = undefined;
    try provider.provider().candidatesForBatch(arena.allocator(), &entities, &lists);
    try testing.expectEqual(@as(usize, 2), fake.calls);
    try testing.expectEqual(@as(usize, 0), fake.gets);
    try testing.expectEqual(@as(usize, 0), lists[1].len);
    for ([_]usize{ 0, 2 }) |i| {
        try testing.expectEqual(@as(usize, 1), lists[i].len);
        try testing.expectEqualStrings("person/ada", lists[i][0].doc_ref.key);
        try testing.expectEqualStrings("person/canonical", lists[i][0].resolved_doc_ref.?.key);
    }
}

test "SourceCandidateProvider follows a redirect into another logical table" {
    const alloc = testing.allocator;
    const Source = struct {
        people_reads: usize = 0,
        curated_reads: usize = 0,
        fn get(_: *anyopaque, _: std.mem.Allocator, _: []const u8, _: []const u8) anyerror!?[]u8 {
            return error.UnexpectedSingleCandidateRead;
        }
        fn getMany(ptr: *anyopaque, _: std.mem.Allocator, table: []const u8, keys: []const []const u8, ctx: *anyopaque, consume: CandidateSource.Consume) anyerror!void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            if (std.mem.eql(u8, table, "people")) {
                self.people_reads += 1;
                try testing.expectEqual(@as(usize, 2), keys.len);
                for (keys) |key| try consume(ctx, key, "{\"canonical_name\":\"Ada\",\"entity_type\":\"person\",\"merged_into\":\"person/ada\",\"merged_into_table\":\"curated\"}");
            } else {
                try testing.expectEqualStrings("curated", table);
                self.curated_reads += 1;
                try testing.expectEqual(@as(usize, 1), keys.len);
                try testing.expectEqualStrings("person/ada", keys[0]);
                try consume(ctx, keys[0], "{\"canonical_name\":\"Ada\",\"entity_type\":\"person\"}");
            }
        }
    };
    var source: Source = .{};
    var resolver = try resolver_lib.Resolver.initFromParts(alloc, "people", "{{ lower _entity.label }}/{{ slug _entity.text }}", .{}, false, "");
    defer resolver.deinit();
    var provider = SourceCandidateProvider{
        .source = .{ .ptr = &source, .vtable = &.{ .get = Source.get, .get_many = Source.getMany } },
        .resolver = &resolver,
        .table = "people",
        .mode = .exact_key,
        .ann_index_name = "",
        .candidate_limit = 25,
    };
    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();
    const entities = [_]resolver_lib.ExtractedEntity{
        .{ .local_id = "e0", .label = "person", .text = "Ada" },
        .{ .local_id = "e1", .label = "person", .text = "Ada Lovelace" },
    };
    var lists: [2][]const resolver_lib.Candidate = undefined;
    try provider.provider().candidatesForBatch(arena.allocator(), &entities, &lists);
    try testing.expectEqual(@as(usize, 1), source.people_reads);
    try testing.expectEqual(@as(usize, 1), source.curated_reads);
    for (lists) |list| {
        try testing.expectEqual(@as(usize, 1), list.len);
        try testing.expectEqualStrings("curated", list[0].resolved_doc_ref.?.table);
        try testing.expectEqualStrings("person/ada", list[0].resolved_doc_ref.?.key);
        try testing.expect(list[0].resolved_record != null);
    }
}

test "SourceCandidateProvider links via an injected cross-shard exact_key source" {
    const alloc = testing.allocator;
    const resolvers = [_]ResolverConfig{.{
        .name = "kg",
        .table = "entities",
        .source_artifact = "relations_v1",
        .resolution_artifact = "resolution_v1",
        .key_template = "{{ lower _entity.label }}/{{ slug _entity.text }}",
        .candidate_search = "exact_key",
        .scorer_json =
        \\{ "comparisons": [ { "name": "n", "left": "canonical_text", "right": "canonical_name",
        \\  "levels": [ { "when": "exact", "weight": 8.0 }, { "else": true, "weight": -6.0 } ] } ],
        \\  "combine": { "bias": -3.0 }, "decision": { "match": 0.9 } }
        ,
        .config_generation = 1,
    }};

    // The worker's own store holds only the extraction; the entity lives on
    // another shard, served by the injected CandidateSource.
    var map = MapStore{ .alloc = alloc };
    defer map.deinit();
    const store = map.store();
    const extraction_key = try internal_keys.artifactNamedPrefixAlloc(alloc, "doc:a", "asset", "relations_v1");
    defer alloc.free(extraction_key);
    try store.put(extraction_key,
        \\{ "entities": [ { "id": "e0", "label": "person", "text": "Ada Lovelace" } ] }
    );

    var remote = FakeCandidateSource{ .alloc = alloc };
    defer remote.deinit();
    try remote.put("person/ada_lovelace",
        \\{ "canonical_name": "Ada Lovelace", "label": "person" }
    );

    const outcome = (try processChangedExtraction(alloc, &resolvers, store, null, extraction_key, remote.candidateSource(), null)).?;
    defer alloc.free(outcome.resolution_key);
    try testing.expectEqual(resolver_lib.RunResult.written, outcome.result);
    try testing.expectEqualStrings("entities", remote.last_table);

    const resolution_key = try internal_keys.resolutionArtifactKeyAlloc(alloc, "doc:a", "resolution_v1");
    defer alloc.free(resolution_key);
    const stored = (try store.get(alloc, resolution_key)).?;
    defer alloc.free(stored);
    var parsed = try std.json.parseFromSlice(std.json.Value, alloc, stored, .{});
    defer parsed.deinit();
    const ent = parsed.value.object.get("entities").?.array.items[0].object;
    // Linked to the cross-shard entity, not minted locally.
    try testing.expectEqualStrings("match", ent.get("decision").?.string);
    try testing.expectEqualStrings("person/ada_lovelace", ent.get("doc_ref").?.object.get("key").?.string);
}

test "SourceCandidateProvider prefix blocking scans a cross-shard label namespace" {
    const alloc = testing.allocator;
    const resolvers = [_]ResolverConfig{.{
        .name = "kg",
        .table = "entities",
        .source_artifact = "relations_v1",
        .resolution_artifact = "resolution_v1",
        .key_template = "{{ lower _entity.label }}/{{ slug _entity.text }}",
        .candidate_search = "prefix",
        .candidate_limit = 3,
        .scorer_json =
        \\{ "comparisons": [ { "name": "n", "left": "canonical_text", "right": "canonical_name",
        \\  "levels": [ { "when": "jaro_winkler > 0.9", "weight": 8.0 }, { "else": true, "weight": -6.0 } ] } ],
        \\  "combine": { "bias": -3.0 }, "decision": { "match": 0.9 } }
        ,
        .config_generation = 1,
    }};

    var map = MapStore{ .alloc = alloc };
    defer map.deinit();
    const store = map.store();
    const extraction_key = try internal_keys.artifactNamedPrefixAlloc(alloc, "doc:a", "asset", "relations_v1");
    defer alloc.free(extraction_key);
    // Typo'd mention would mint "person/ada_lovlace".
    try store.put(extraction_key,
        \\{ "entities": [ { "id": "e0", "label": "person", "text": "Ada Lovlace" } ] }
    );

    var remote = FakeCandidateSource{ .alloc = alloc };
    defer remote.deinit();
    try remote.put("person/ada_lovelace",
        \\{ "canonical_name": "Ada Lovelace", "label": "person" }
    );
    // A different-label entity that must be excluded by the prefix scan.
    try remote.put("org/antfly",
        \\{ "canonical_name": "Antfly", "label": "org" }
    );

    const outcome = (try processChangedExtraction(alloc, &resolvers, store, null, extraction_key, remote.candidateSource(), null)).?;
    defer alloc.free(outcome.resolution_key);

    const resolution_key = try internal_keys.resolutionArtifactKeyAlloc(alloc, "doc:a", "resolution_v1");
    defer alloc.free(resolution_key);
    const stored = (try store.get(alloc, resolution_key)).?;
    defer alloc.free(stored);
    var parsed = try std.json.parseFromSlice(std.json.Value, alloc, stored, .{});
    defer parsed.deinit();
    const ent = parsed.value.object.get("entities").?.array.items[0].object;
    try testing.expectEqualStrings("match", ent.get("decision").?.string);
    try testing.expectEqualStrings("person/ada_lovelace", ent.get("doc_ref").?.object.get("key").?.string);
    try testing.expectEqual(@as(usize, 3), remote.last_scan_limit);
}

test "SourceCandidateProvider ann blocking links via cross-shard nearest neighbours" {
    const alloc = testing.allocator;
    const resolvers = [_]ResolverConfig{.{
        .name = "kg",
        .table = "entities",
        .source_artifact = "relations_v1",
        .resolution_artifact = "resolution_v1",
        .key_template = "{{ lower _entity.label }}/{{ slug _entity.text }}",
        .candidate_search = "ann",
        .candidate_ann_index = "entity_name_embedding",
        .candidate_limit = 7,
        .scorer_json =
        \\{ "comparisons": [ { "name": "emb", "left": "name_embedding", "right": "name_embedding",
        \\  "levels": [ { "when": "cosine > 0.9", "weight": 8.0 }, { "else": true, "weight": -6.0 } ] } ],
        \\  "combine": { "bias": -3.0 }, "decision": { "match": 0.9 } }
        ,
        .config_generation = 1,
    }};

    var map = MapStore{ .alloc = alloc };
    defer map.deinit();
    const store = map.store();
    const extraction_key = try internal_keys.artifactNamedPrefixAlloc(alloc, "doc:a", "asset", "relations_v1");
    defer alloc.free(extraction_key);
    // Mention carries a query embedding; its text differs from the entity's.
    try store.put(extraction_key,
        \\{ "entities": [ { "id": "e0", "label": "person", "text": "A Lovelace", "embedding": [0.1, 0.2, 0.3, 0.4] } ] }
    );

    var remote = FakeCandidateSource{ .alloc = alloc };
    defer remote.deinit();
    try remote.put("person/ada_lovelace",
        \\{ "canonical_name": "Ada Lovelace", "label": "person", "name_embedding": [0.1, 0.2, 0.3, 0.4] }
    );

    try testing.expectError(error.NearestUnsupported, processChangedExtraction(alloc, &resolvers, store, null, extraction_key, null, null));
    const outcome = (try processChangedExtraction(alloc, &resolvers, store, null, extraction_key, remote.candidateSource(), null)).?;
    defer alloc.free(outcome.resolution_key);
    try testing.expectEqualStrings("entities", remote.last_table);
    try testing.expectEqualStrings("entity_name_embedding", remote.last_ann_index);
    try testing.expectEqual(@as(usize, 7), remote.last_ann_k);

    const resolution_key = try internal_keys.resolutionArtifactKeyAlloc(alloc, "doc:a", "resolution_v1");
    defer alloc.free(resolution_key);
    const stored = (try store.get(alloc, resolution_key)).?;
    defer alloc.free(stored);
    var parsed = try std.json.parseFromSlice(std.json.Value, alloc, stored, .{});
    defer parsed.deinit();
    const ent = parsed.value.object.get("entities").?.array.items[0].object;
    // Linked by vector similarity across the shard boundary despite differing text.
    try testing.expectEqualStrings("match", ent.get("decision").?.string);
    try testing.expectEqualStrings("person/ada_lovelace", ent.get("doc_ref").?.object.get("key").?.string);
    // The explicit alias is deliberately absent from ANN results. Its exact
    // minted-key redirect must still override unrelated fuzzy candidates.
    remote.exclude_redirects_from_nearest = true;
    try remote.put("person/curated", "{\"canonical_name\":\"Curated identity\",\"label\":\"person\"}");
    try remote.put("person/a_lovelace", "{\"canonical_name\":\"A Lovelace\",\"label\":\"person\",\"merged_into\":\"person/curated\"}");
    const alias_outcome = (try processChangedExtraction(alloc, &resolvers, store, null, extraction_key, remote.candidateSource(), null)).?;
    defer alloc.free(alias_outcome.resolution_key);
    const alias_raw = (try store.get(alloc, resolution_key)).?;
    defer alloc.free(alias_raw);
    const alias_result = try std.json.parseFromSlice(std.json.Value, alloc, alias_raw, .{});
    defer alias_result.deinit();
    const alias_entity = alias_result.value.object.get("entities").?.array.items[0].object;
    try testing.expectEqualStrings("match", alias_entity.get("decision").?.string);
    try testing.expectEqualStrings("person/curated", alias_entity.get("doc_ref").?.object.get("key").?.string);
}

test "SourceCandidateProvider shares prefix scans and negatively caches redirect destinations across mentions" {
    const alloc = testing.allocator;
    const Fake = struct {
        scans: usize = 0,
        bulk_reads: usize = 0,
        fn get(_: *anyopaque, _: std.mem.Allocator, _: []const u8, _: []const u8) anyerror!?[]u8 {
            return error.UnexpectedPointRead;
        }
        fn scan(ptr: *anyopaque, _: std.mem.Allocator, _: []const u8, prefix: []const u8, opts: CandidateSource.ScanOptions, ctx: *anyopaque, consume: CandidateSource.Consume) anyerror!void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.scans += 1;
            try testing.expectEqualStrings("person/", prefix);
            try testing.expectEqual(@as(usize, 2), opts.limit);
            try consume(ctx, "person/ada", "{\"canonical_name\":\"Ada\",\"label\":\"person\",\"merged_into\":\"person/missing\"}");
            try consume(ctx, "person/grace", "{\"canonical_name\":\"Grace\",\"label\":\"person\",\"merged_into\":\"person/missing\"}");
            // The provider enforces the limit even if a custom source does not.
            try consume(ctx, "person/ignored", "{}");
        }
        fn getMany(ptr: *anyopaque, _: std.mem.Allocator, _: []const u8, keys: []const []const u8, _: *anyopaque, _: CandidateSource.Consume) anyerror!void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.bulk_reads += 1;
            try testing.expectEqual(@as(usize, 1), keys.len);
            try testing.expectEqualStrings("person/missing", keys[0]);
        }
    };
    var fake = Fake{};
    var resolver = try resolver_lib.Resolver.initFromParts(alloc, "entities", "{{ lower _entity.label }}/{{ slug _entity.text }}", .{}, false, "");
    defer resolver.deinit();
    var provider = SourceCandidateProvider{ .source = .{ .ptr = &fake, .vtable = &.{ .get = Fake.get, .get_many = Fake.getMany, .scan_prefix = Fake.scan } }, .resolver = &resolver, .table = "entities", .mode = .prefix, .ann_index_name = "", .candidate_limit = 2 };
    const entities = @as([100]resolver_lib.ExtractedEntity, @splat(.{ .local_id = "one", .label = "person", .text = "Ada" }));
    var lists: [100][]const resolver_lib.Candidate = undefined;
    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();
    try provider.provider().candidatesForBatch(arena.allocator(), &entities, &lists);
    try testing.expectEqual(@as(usize, 1), fake.scans);
    try testing.expectEqual(@as(usize, 1), fake.bulk_reads);
    for (lists) |list| {
        try testing.expectEqual(@as(usize, 2), list.len);
        for (list) |candidate| try testing.expect(candidate.resolved_record == null);
    }
}

test "SourceCandidateProvider ann blocking generates missing mention embeddings" {
    const alloc = testing.allocator;
    const resolvers = [_]ResolverConfig{.{
        .name = "kg",
        .table = "entities",
        .source_artifact = "relations_v1",
        .resolution_artifact = "resolution_v1",
        .key_template = "{{ lower _entity.label }}/{{ slug _entity.text }}",
        .candidate_search = "ann",
        .candidate_ann_index = "entity_name_embedding",
        .candidate_limit = 7,
        .name_embedding = "entity_name_embedding",
        .name_embedding_dims = 4,
        .scorer_json =
        \\{ "comparisons": [ { "name": "emb", "left": "name_embedding", "right": "name_embedding",
        \\  "levels": [ { "when": "cosine > 0.9", "weight": 8.0 }, { "else": true, "weight": -6.0 } ] } ],
        \\  "combine": { "bias": -3.0 }, "decision": { "match": 0.9 } }
        ,
        .config_generation = 1,
    }};

    var map = MapStore{ .alloc = alloc };
    defer map.deinit();
    const store = map.store();
    const extraction_key = try internal_keys.artifactNamedPrefixAlloc(alloc, "doc:a", "asset", "relations_v1");
    defer alloc.free(extraction_key);
    // Mention carries a query embedding; its text differs from the entity's.
    try store.put(extraction_key,
        \\{ "entities": [ { "id": "e0", "label": "person", "text": "A Lovelace" }, { "id": "e1", "label": "person", "text": "A Lovelace" } ] }
    );

    var remote = FakeCandidateSource{ .alloc = alloc };
    defer remote.deinit();
    try remote.put("person/ada_lovelace",
        \\{ "canonical_name": "Ada Lovelace", "label": "person", "name_embedding": [0.1, 0.2, 0.3, 0.4] }
    );

    const Embed = struct {
        var batches: usize = 0;
        fn unavailableSingle(_: *anyopaque, _: Allocator, _: []const u8, _: []const u8, _: []const u8, _: u32) ![]f32 {
            return error.ResourceTemporarilyUnavailable;
        }
        fn unavailable(_: *anyopaque, _: Allocator, _: []const u8, _: []const u8, _: []const []const u8, _: u32) ![]const []const f32 {
            return error.ResourceTemporarilyUnavailable;
        }
        fn batch(ptr: *anyopaque, a: std.mem.Allocator, table: []const u8, name: []const u8, texts: []const []const u8, dims: u32) ![]const []const f32 {
            batches += 1;
            try testing.expectEqual(@as(usize, 1), texts.len);
            const vectors = try a.alloc([]const f32, texts.len);
            for (texts, vectors) |text, *out| out.* = try embed(ptr, a, table, name, text, dims);
            return vectors;
        }
        fn embed(_: *anyopaque, allocator: std.mem.Allocator, table: []const u8, name: []const u8, text: []const u8, dims: u32) ![]f32 {
            try testing.expectEqualStrings("entities", table);
            try testing.expectEqualStrings("entity_name_embedding", name);
            try testing.expectEqualStrings("A Lovelace", text);
            try testing.expectEqual(@as(u32, 4), dims);
            return allocator.dupe(f32, &.{ 0.1, 0.2, 0.3, 0.4 });
        }
    };
    var vtable = FakeCandidateSource.vtable;
    Embed.batches = 0;
    vtable.embed_mention = null;
    vtable.embed_mentions = Embed.unavailable;
    const source: CandidateSource = .{ .ptr = &remote, .vtable = &vtable };
    try testing.expectError(error.ResourceTemporarilyUnavailable, processChangedExtraction(alloc, &resolvers, store, null, extraction_key, source, null));
    vtable.embed_mentions = null;
    vtable.embed_mention = Embed.unavailableSingle;
    try testing.expectError(error.ResourceTemporarilyUnavailable, processChangedExtraction(alloc, &resolvers, store, null, extraction_key, source, null));
    var supplied_only = resolvers;
    supplied_only[0].name_embedding = "";
    supplied_only[0].name_embedding_dims = 0;
    try testing.expectError(error.MissingMentionEmbedding, processChangedExtraction(alloc, &supplied_only, store, null, extraction_key, source, null));
    vtable.embed_mention = null;
    vtable.embed_mentions = Embed.batch;
    vtable.nearest = null;
    try testing.expectError(error.NearestUnsupported, processChangedExtraction(alloc, &resolvers, store, null, extraction_key, source, null));
    vtable.nearest = FakeCandidateSource.vtable.nearest;
    Embed.batches = 0;
    const outcome = (try processChangedExtraction(alloc, &resolvers, store, null, extraction_key, source, null)).?;
    defer alloc.free(outcome.resolution_key);
    try testing.expectEqual(@as(usize, 1), Embed.batches);
    try testing.expectEqualStrings("entities", remote.last_table);
    try testing.expectEqualStrings("entity_name_embedding", remote.last_ann_index);
    try testing.expectEqual(@as(usize, 7), remote.last_ann_k);

    const resolution_key = try internal_keys.resolutionArtifactKeyAlloc(alloc, "doc:a", "resolution_v1");
    defer alloc.free(resolution_key);
    const stored = (try store.get(alloc, resolution_key)).?;
    defer alloc.free(stored);
    var parsed = try std.json.parseFromSlice(std.json.Value, alloc, stored, .{});
    defer parsed.deinit();
    const ent = parsed.value.object.get("entities").?.array.items[0].object;
    // Linked by vector similarity across the shard boundary despite differing text.
    try testing.expectEqualStrings("match", ent.get("decision").?.string);
    try testing.expectEqualStrings("person/ada_lovelace", ent.get("doc_ref").?.object.get("key").?.string);
}

test "resolver backfill skips current revisions and unrelated source streams" {
    const alloc = std.testing.allocator;
    var map = MapStore{ .alloc = alloc };
    defer map.deinit();
    const store = map.store();
    const key = try internal_keys.artifactNamedPrefixAlloc(alloc, "doc:a", "asset", "kg");
    defer alloc.free(key);
    const resolution_key = try internal_keys.resolutionArtifactKeyAlloc(alloc, "doc:a", "resolved");
    defer alloc.free(resolution_key);
    var cfg: ResolverConfig = .{ .name = "r", .table = "default", .source_artifact = "kg", .resolution_artifact = "resolved", .key_template = "{{ slug _entity.text }}", .config_generation = 1, .merge_generation = 3 };
    try std.testing.expect(try sourceNeedsReresolve(alloc, store, &.{cfg}, key));
    try store.put(resolution_key, "{\"config_generation\":3,\"entities\":[]}");
    try std.testing.expect(!try sourceNeedsReresolve(alloc, store, &.{cfg}, key));
    cfg.merge_generation = 4;
    try std.testing.expect(try sourceNeedsReresolve(alloc, store, &.{cfg}, key));
    cfg.merge_generation = 0;
    try store.put(resolution_key, "{\"config_generation\":1,\"entities\":[]}");
    try std.testing.expect(try sourceNeedsReresolve(alloc, store, &.{cfg}, key));
    cfg.merge_generation = 4;
    cfg.source_artifact = "unrelated";
    try std.testing.expect(!try sourceNeedsReresolve(alloc, store, &.{cfg}, key));
    cfg.source_artifact = "kg";
    try store.put(resolution_key, "invalid");
    try std.testing.expect(try sourceNeedsReresolve(alloc, store, &.{cfg}, key));
}

test "resolver backfill skips stale empty resolutions without routed mentions" {
    const alloc = std.testing.allocator;
    var map = MapStore{ .alloc = alloc };
    defer map.deinit();
    const store = map.store();
    const key = try internal_keys.artifactNamedPrefixAlloc(alloc, "doc:a", "asset", "kg");
    defer alloc.free(key);
    const resolution_key = try internal_keys.resolutionArtifactKeyAlloc(alloc, "doc:a", "resolved");
    defer alloc.free(resolution_key);
    var cfg: ResolverConfig = .{ .name = "r", .table = "default", .source_artifact = "kg", .resolution_artifact = "resolved", .key_template = "{{ slug _entity.text }}", .resolution_generation = 4, .labels = &.{"person"} };
    try store.put(key, "{\"entities\":[{\"text\":\"Antfly\",\"label\":\"company\"}]}");
    try store.put(resolution_key, "{\"config_generation\":1,\"entities\":[]}");
    try std.testing.expect(!try sourceNeedsReresolve(alloc, store, &.{cfg}, key));
    cfg.labels = &.{"company"};
    try std.testing.expect(try sourceNeedsReresolve(alloc, store, &.{cfg}, key));
    cfg.labels = &.{"person"};
    try store.put(resolution_key, "{\"config_generation\":1,\"entities\":[{}]}");
    try std.testing.expect(try sourceNeedsReresolve(alloc, store, &.{cfg}, key));
}

test "incremental resolution replay atomically hands off new generations and suppresses same-generation promotion" {
    const a = std.testing.allocator;
    var memory: MapStore = .{ .alloc = a };
    defer memory.deinit();
    const source = try internal_keys.artifactNamedPrefixAlloc(a, "doc", "asset", "kg");
    defer a.free(source);
    const resolved = try internal_keys.resolutionArtifactKeyAlloc(a, "doc", "resolved");
    defer a.free(resolved);
    try memory.store().put(source, "{\"entities\":[{\"id\":\"e\",\"label\":\"person\",\"text\":\"Ada\"}]}");
    var configs = [_]ResolverConfig{.{ .name = "r", .table = "entities", .source_artifact = "kg", .resolution_artifact = "resolved", .key_template = "{{ uslug _entity.text }}", .config_generation = 1 }};
    var writer: CaptureWriter = .{ .alloc = a, .store = memory.store() };
    defer writer.deinit();
    _ = try reresolveAll(a, memory.store(), &configs, null, null, &writer, CaptureWriter.writeFn);
    try std.testing.expectEqual(@as(u64, 1), writer.inferred_calls);
    configs[0].config_generation = 2;
    // Failure before the atomic refresh leaves old work and generation intact.
    try std.testing.expectError(error.InjectedRecordWriteFailure, reresolveAll(a, memory.store(), &configs, null, null, &writer, FailingWriter.writeFn));
    const old = (try memory.store().get(a, resolved)).?;
    defer a.free(old);
    try std.testing.expect(std.mem.indexOf(u8, old, "\"config_generation\":1") != null);
    _ = try reresolveAll(a, memory.store(), &configs, null, null, &writer, CaptureWriter.writeFn);
    try std.testing.expectEqual(@as(u64, 2), writer.inferred_calls);
    try std.testing.expectEqual(@as(u64, 0), writer.graph_only_calls);
    const current = (try memory.store().get(a, resolved)).?;
    defer a.free(current);
    try std.testing.expect(std.mem.indexOf(u8, current, "\"config_generation\":2") != null);
    try std.testing.expect(std.mem.indexOf(u8, current, "_resolution_work") != null);
    try std.testing.expect(try resolution_handoff.matches(a, memory.store(), resolved, current));
    // At the same generation, a retention-only refresh keeps the decisions
    // and their existing promotion work, without another promotion hint.
    configs[0].retain_work = .embeddings;
    _ = try reresolveAll(a, memory.store(), &configs, null, null, &writer, CaptureWriter.writeFn);
    try std.testing.expectEqual(@as(u64, 2), writer.inferred_calls);
    try std.testing.expectEqual(@as(u64, 1), writer.graph_only_calls);
    // A superseding template change uses current extraction and replaces real
    // decisions via the full promotion/graph handoff, never old pending work.
    configs[0].config_generation = 3;
    configs[0].key_template = "person/{{ uslug _entity.text }}";
    _ = try reresolveAll(a, memory.store(), &configs, null, null, &writer, CaptureWriter.writeFn);
    try std.testing.expectEqual(@as(u64, 3), writer.inferred_calls);
    const changed = (try memory.store().get(a, resolved)).?;
    defer a.free(changed);
    var decoded = try resolver_lib.parseResolution(a, changed);
    defer decoded.deinit();
    try std.testing.expectEqualStrings("person/ada", decoded.entities[0].doc_ref.key);
}

test "incremental resolution invalidates effective blocking and cross-table survivors" {
    const a = testing.allocator;
    const Epoch = struct {
        fn revisions(_: *anyopaque, _: Allocator, _: []const u8, _: []const u8, _: []const u8) anyerror!CandidateSource.Revisions {
            // Deliberately unchanged source table while the survivor changes.
            return .{ .candidates = @as([32]u8, @splat(7)) };
        }
    };
    var source: FakeCandidateSource = .{ .alloc = a };
    defer source.deinit();
    const candidates: CandidateSource = .{ .ptr = &source, .vtable = &.{ .get = FakeCandidateSource.getFn, .scan_prefix = FakeCandidateSource.scanPrefixFn, .revisions = Epoch.revisions } };
    var memory: MapStore = .{ .alloc = a };
    defer memory.deinit();
    const extraction = try internal_keys.artifactNamedPrefixAlloc(a, "doc", "asset", "kg");
    defer a.free(extraction);
    try memory.store().put(extraction, "{\"entities\":[{\"id\":\"e\",\"text\":\"Ada\",\"label\":\"person\"}]}");
    var configs = [_]ResolverConfig{.{ .name = "r", .table = "people", .source_artifact = "kg", .resolution_artifact = "resolved", .key_template = "person/{{ uslug _entity.text }}", .candidate_search = "prefix", .config_generation = 1 }};
    try source.put("person/canonical", "{\"canonical_name\":\"Ada\",\"label\":\"person\"}");
    const first = (try processChangedExtraction(a, &configs, memory.store(), null, extraction, candidates, null)).?;
    defer a.free(first.resolution_key);
    // Without a scorer the effective strategy is exact_key, caching no hits.
    configs[0].scorer_json =
        \\{"comparisons":[{"name":"n","left":"text","right":"canonical_name","levels":[{"when":"exact","weight":8},{"else":true,"weight":-8}]}],"combine":{"bias":-3},"decision":{"match":0.9}}
    ;
    configs[0].config_generation += 1;
    const warm = (try processChangedExtraction(a, &configs, memory.store(), null, extraction, candidates, null)).?;
    defer a.free(warm.resolution_key);
    const warm_value = (try memory.store().get(a, warm.resolution_key)).?;
    defer a.free(warm_value);
    var parsed = try resolver_lib.parseResolution(a, warm_value);
    defer parsed.deinit();
    try testing.expectEqual(resolver_lib.Decision.match, parsed.entities[0].decision);
    try testing.expectEqualStrings("person/canonical", parsed.entities[0].doc_ref.key);
    try memory.store().delete(warm.resolution_key);
    const cold = (try processChangedExtraction(a, &configs, memory.store(), null, extraction, candidates, null)).?;
    defer a.free(cold.resolution_key);
    const cold_value = (try memory.store().get(a, cold.resolution_key)).?;
    defer a.free(cold_value);
    try testing.expectEqualStrings(warm_value, cold_value);

    // Add a redirect to a different table and then remove only its survivor.
    // The source-table revision stays unchanged, so cross-table reuse is unsafe.
    try source.put("person/canonical", "{\"canonical_name\":\"Ada\",\"label\":\"person\",\"merged_into\":\"survivor\",\"merged_into_table\":\"curated\"}");
    try source.put("survivor", "{\"canonical_name\":\"Ada\",\"label\":\"person\"}");
    try memory.store().delete(cold.resolution_key);
    const redirected = (try processChangedExtraction(a, &configs, memory.store(), null, extraction, candidates, null)).?;
    defer a.free(redirected.resolution_key);
    const redirected_value = (try memory.store().get(a, redirected.resolution_key)).?;
    defer a.free(redirected_value);
    var redirected_parsed = try resolver_lib.parseResolution(a, redirected_value);
    defer redirected_parsed.deinit();
    try testing.expectEqualStrings("curated", redirected_parsed.entities[0].doc_ref.table);
    const removed = source.map.fetchRemove("survivor").?;
    a.free(removed.key);
    a.free(removed.value);
    const deleted_warm = (try processChangedExtraction(a, &configs, memory.store(), null, extraction, candidates, null)).?;
    defer a.free(deleted_warm.resolution_key);
    const deleted_value = (try memory.store().get(a, deleted_warm.resolution_key)).?;
    defer a.free(deleted_value);
    var deleted = try resolver_lib.parseResolution(a, deleted_value);
    defer deleted.deinit();
    try testing.expect(deleted.entities[0].decision != .match);
    try memory.store().delete(deleted_warm.resolution_key);
    const deleted_cold = (try processChangedExtraction(a, &configs, memory.store(), null, extraction, candidates, null)).?;
    defer a.free(deleted_cold.resolution_key);
    const deleted_cold_value = (try memory.store().get(a, deleted_cold.resolution_key)).?;
    defer a.free(deleted_cold_value);
    try testing.expectEqualStrings(deleted_value, deleted_cold_value);
}

test "inline resolver replacement backfill deadlines retain indexed and repair progress" {
    const a = std.testing.allocator;
    const ClockStore = struct {
        map: *MapStore,
        scan_tick: bool,
        var now: u64 = 0;
        fn clock() u64 {
            return now;
        }
        fn get(ptr: *anyopaque, alloc: Allocator, key: []const u8) anyerror!?[]u8 {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            now += 1;
            return self.map.store().get(alloc, key);
        }
        fn put(ptr: *anyopaque, key: []const u8, value: []const u8) anyerror!void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            return self.map.store().put(key, value);
        }
        fn delete(ptr: *anyopaque, key: []const u8) anyerror!void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            return self.map.store().delete(key);
        }
        fn scan(ptr: *anyopaque, lower: []const u8, upper: []const u8, ctx: *anyopaque, consume: *const fn (*anyopaque, []const u8, []const u8) anyerror!void) anyerror!void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            const Forward = struct {
                ctx: *anyopaque,
                consume: *const fn (*anyopaque, []const u8, []const u8) anyerror!void,
                scan_tick: bool,
                fn visit(raw: *anyopaque, key: []const u8, value: []const u8) anyerror!void {
                    const forward: *@This() = @ptrCast(@alignCast(raw));
                    try forward.consume(forward.ctx, key, value);
                    if (forward.scan_tick) now += 1;
                }
            };
            var forward = Forward{ .ctx = ctx, .consume = consume, .scan_tick = self.scan_tick };
            return self.map.store().scanPrefix(lower, upper, &forward, Forward.visit);
        }
        fn store(self: *@This()) resolver_lib.ArtifactStore {
            return .{ .ptr = self, .vtable = &.{ .get = get, .put = put, .delete = delete, .scan_prefix = scan } };
        }
    };
    test_replay_now_ns = ClockStore.clock;
    defer test_replay_now_ns = null;
    const configs = [_]ResolverConfig{.{ .name = "kg", .table = "entities", .source_artifact = "kg", .resolution_artifact = "resolved", .key_template = "{{ slug _entity.text }}", .resolution_generation = 1 }};
    for ([_]bool{ true, false }) |indexed| for ([_]bool{ true, false }) |scan_tick| {
        var map = MapStore{ .alloc = a };
        defer map.deinit();
        var clock_store = ClockStore{ .map = &map, .scan_tick = scan_tick };
        const store = clock_store.store();
        var arena = std.heap.ArenaAllocator.init(a);
        defer arena.deinit();
        const scratch = arena.allocator();
        var keys: [3][]const u8 = undefined;
        for (&keys, 0..) |*key, i| {
            const doc = try std.fmt.allocPrint(scratch, "doc:{d}", .{i});
            key.* = try internal_keys.artifactNamedPrefixAlloc(scratch, doc, "asset", "kg");
            try store.put(key.*, test_extraction);
            if (indexed) try store.put(try internal_keys.assetArtifactSourceIndexKeyAlloc(scratch, "kg", doc), key.*);
        }
        var writer = CaptureWriter{ .alloc = a };
        defer writer.deinit();
        ClockStore.now = 0;
        var expired = try enqueueReresolveBacklogWindowUntil(a, store, &configs, if (indexed) "" else null, if (indexed) null else "", 256, &writer, CaptureWriter.writeFn, 0);
        defer expired.deinit(a);
        try testing.expect(!expired.complete);
        try testing.expectEqual(@as(u64, 0), writer.calls);
        try testing.expectEqual(@as(u64, 0), ClockStore.now);
        var first = try enqueueReresolveBacklogWindowUntil(a, store, &configs, if (indexed) "" else null, if (indexed) null else "", 256, &writer, CaptureWriter.writeFn, 1);
        defer first.deinit(a);
        try testing.expect(!first.complete);
        try testing.expectEqual(@as(usize, 1), first.queued);
        try testing.expectEqualStrings(keys[0], writer.keys.items[0]);
        if (!indexed) try testing.expectEqualStrings(keys[0], first.repair_resume_after.?);
        // An ordinary drain takes over without repeating or skipping queued keys.
        var rest = try enqueueReresolveBacklogWindow(a, store, &configs, first.resume_after, if (indexed) null else first.repair_resume_after, 256, &writer, CaptureWriter.writeFn);
        defer rest.deinit(a);
        try testing.expect(rest.complete);
        try testing.expectEqual(@as(usize, 3), writer.keys.items.len);
        for (keys, writer.keys.items) |expected, actual| try testing.expectEqualStrings(expected, actual);
    };
}

test "inline resolver replacement backfill append failure cannot hide legacy repair work" {
    const a = std.testing.allocator;
    var map = MapStore{ .alloc = a };
    defer map.deinit();
    const store = map.store();
    const configs = [_]ResolverConfig{.{ .name = "kg", .table = "entities", .source_artifact = "kg", .resolution_artifact = "resolved", .key_template = "{{ slug _entity.text }}" }};
    const key = try internal_keys.artifactNamedPrefixAlloc(a, "doc", "asset", "kg");
    defer a.free(key);
    const marker = try internal_keys.assetArtifactSourceIndexKeyAlloc(a, "kg", "doc");
    defer a.free(marker);
    try store.put(key, test_extraction);
    const Fail = struct {
        fn write(_: *anyopaque, _: RecordWrite) anyerror!u64 {
            return error.TestWriteFailed;
        }
    };
    var writer = CaptureWriter{ .alloc = a };
    defer writer.deinit();
    try testing.expectError(error.TestWriteFailed, enqueueReresolveBacklogWindow(a, store, &configs, null, "", 256, &writer, Fail.write));
    try testing.expect((try store.get(a, marker)) == null);
    var retry = try enqueueReresolveBacklogWindow(a, store, &configs, null, "", 256, &writer, CaptureWriter.writeFn);
    defer retry.deinit(a);
    try testing.expect(retry.complete);
    try testing.expectEqual(@as(usize, 1), retry.queued);
}

test "inline resolver replacement backfill bounds stale marker rows without journaling" {
    const a = std.testing.allocator;
    var map = MapStore{ .alloc = a };
    defer map.deinit();
    const configs = [_]ResolverConfig{.{ .name = "kg", .table = "entities", .source_artifact = "kg", .resolution_artifact = "resolved", .key_template = "{{ slug _entity.text }}" }};
    for (0..5) |i| {
        const doc = try std.fmt.allocPrint(a, "doc:{d}", .{i});
        defer a.free(doc);
        const marker = try internal_keys.assetArtifactSourceIndexKeyAlloc(a, "kg", doc);
        defer a.free(marker);
        try map.store().put(marker, "invalid-artifact-key");
    }
    var writer = CaptureWriter{ .alloc = a };
    defer writer.deinit();
    var scan_resume: ?[]u8 = try a.dupe(u8, "");
    defer if (scan_resume) |key| a.free(key);
    var windows: usize = 0;
    while (true) {
        var window = try enqueueReresolveBacklogWindow(a, map.store(), &configs, scan_resume, null, 2, &writer, CaptureWriter.writeFn);
        defer window.deinit(a);
        windows += 1;
        try testing.expect(windows <= 3);
        try testing.expectEqual(@as(usize, 0), window.queued);
        if (window.complete) break;
        try testing.expect(std.mem.order(u8, window.resume_after.?, scan_resume.?) == .gt);
        a.free(scan_resume.?);
        scan_resume = window.resume_after;
        window.resume_after = null;
    }
    try testing.expectEqual(@as(usize, 3), windows);
    try testing.expectEqual(@as(u64, 0), writer.calls);
}

test "inline resolver replacement isolates sibling labels query routing and canonical dependencies" {
    const a = std.testing.allocator;
    const configs = [_]ResolverConfig{
        .{ .name = "public", .table = "entities", .source_artifact = "kg", .resolution_artifact = "public_resolved", .key_template = "public/{{ slug _entity.text }}", .promote = false },
        .{ .name = "private_catchall", .table = "entities", .source_artifact = "kg", .resolution_artifact = "private_resolved", .key_template = "private/{{ slug _entity.text }}", .replacement_index = "new", .promote = false },
        .{ .name = "private_people", .table = "entities", .source_artifact = "kg", .resolution_artifact = "people_resolved", .key_template = "people/{{ slug _entity.text }}", .labels = &.{"person"}, .replacement_index = "new", .promote = false },
        .{ .name = "foreign_people", .table = "entities", .source_artifact = "kg", .resolution_artifact = "foreign_resolved", .key_template = "foreign/{{ slug _entity.text }}", .labels = &.{"person"}, .replacement_index = "other", .promote = false },
        .{ .name = "retired_people", .table = "entities", .source_artifact = "kg", .resolution_artifact = "retired_resolved", .key_template = "retired/{{ slug _entity.text }}", .labels = &.{"person"}, .retired = true, .promote = false },
    };
    // Model a legacy catalog predating the new admission fence as well. Its
    // private streams must not affect serving even before the job is rejected.
    const labels = try siblingClaimedLabelsAlloc(a, &configs, &configs[0]);
    defer freeSiblingClaimedLabels(a, labels);
    try testing.expectEqual(@as(usize, 0), labels.len);
    const private_labels = try siblingClaimedLabelsAlloc(a, &configs, &configs[1]);
    defer freeSiblingClaimedLabels(a, private_labels);
    try testing.expectEqual(@as(usize, 1), private_labels.len);
    try testing.expectEqualStrings("person", private_labels[0]);
    const extraction = "{\"entities\":[{\"id\":\"a\",\"text\":\"Ada\",\"label\":\"person\"}]}";
    const output = (try resolveExtraction(a, &configs, "kg", extraction, &.{})).?;
    defer a.free(output.bytes);
    var parsed_output = try std.json.parseFromSlice(std.json.Value, a, output.bytes, .{});
    defer parsed_output.deinit();
    try testing.expectEqual(@as(usize, 1), parsed_output.value.object.get("entities").?.array.items.len);
    const query = try resolveQueryExtractionAlloc(a, &configs, &configs[0], extraction, null, null);
    defer a.free(query);
    var parsed_query = try std.json.parseFromSlice(std.json.Value, a, query, .{});
    defer parsed_query.deinit();
    try testing.expectEqual(@as(usize, 1), parsed_query.value.object.get("entities").?.array.items.len);
    var map = MapStore{ .alloc = a };
    defer map.deinit();
    const key = try internal_keys.artifactNamedPrefixAlloc(a, "doc", "asset", "kg");
    defer a.free(key);
    var source = (try parseSourceArtifactKeyAlloc(a, key)).?;
    defer source.deinit(a);
    for (configs, 0..) |cfg, i| {
        const raw = try std.fmt.allocPrint(a, "{{\"entities\":[{{\"id\":\"id_{d}\",\"text\":\"Ada\",\"label\":\"person\"}}]}}", .{i});
        defer a.free(raw);
        // Generate each fixture independently, so all cross-domain artifacts
        // exist and the visibility check cannot pass merely because of misses.
        const value = (try resolveExtraction(a, &.{cfg}, "kg", raw, &.{})).?;
        defer a.free(value.bytes);
        const resolution_key = try internal_keys.resolutionArtifactKeyAlloc(a, "doc", cfg.resolution_artifact);
        defer a.free(resolution_key);
        try map.store().put(resolution_key, value.bytes);
    }
    const serving = try siblingResolutionsJsonAlloc(a, &configs, &configs[0], map.store(), source, &.{});
    try testing.expect(serving == null);
    const private = (try siblingResolutionsJsonAlloc(a, &configs, &configs[1], map.store(), source, &.{})).?;
    defer a.free(private);
    var parsed = try std.json.parseFromSlice(std.json.Value, a, private, .{});
    defer parsed.deinit();
    try testing.expectEqual(@as(usize, 1), parsed.value.object.count());
    try testing.expect(parsed.value.object.contains("id_2"));
}

test "SourceCandidateProvider ANN batches unique vectors and bulk hydrates shared redirects" {
    const Fake = struct {
        batches: usize = 0,
        queries: usize = 0,
        bulk_reads: usize = 0,
        fn get(_: *anyopaque, _: std.mem.Allocator, _: []const u8, _: []const u8) anyerror!?[]u8 {
            return error.UnexpectedPointRead;
        }
        fn nearest(ptr: *anyopaque, a: std.mem.Allocator, _: []const u8, queries: []const CandidateSource.NearestQuery) anyerror![]const []const CandidateSource.CandidateDocument {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.batches += 1;
            self.queries += queries.len;
            try testing.expect(queries.len <= 64);
            const result = try a.alloc([]const CandidateSource.CandidateDocument, queries.len);
            for (queries, result) |query, *row| {
                try testing.expect(query.fields.len > 0);
                row.* = &.{.{ .key = "person/alias", .json = "{\"canonical_name\":\"Ada\",\"label\":\"person\",\"merged_into\":\"person/ada\"}" }};
            }
            return result;
        }
        fn getMany(ptr: *anyopaque, _: std.mem.Allocator, _: []const u8, keys: []const []const u8, ctx: *anyopaque, consume: CandidateSource.Consume) anyerror!void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.bulk_reads += 1;
            try testing.expectEqual(@as(usize, 1), keys.len);
            try testing.expectEqualStrings("person/ada", keys[0]);
            try consume(ctx, keys[0], "{\"canonical_name\":\"Ada Lovelace\",\"label\":\"person\"}");
        }
    };
    var fake: Fake = .{};
    var resolver = try resolver_lib.Resolver.initFromParts(testing.allocator, "entities", "person/{{ slug _entity.text }}", .{}, false, "");
    defer resolver.deinit();
    var provider = SourceCandidateProvider{ .source = .{ .ptr = &fake, .vtable = &.{ .get = Fake.get, .get_many = Fake.getMany, .nearest_many = Fake.nearest } }, .resolver = &resolver, .table = "entities", .mode = .ann, .ann_index_name = "names", .candidate_limit = 2 };
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var entities: [200]resolver_lib.ExtractedEntity = undefined;
    for (&entities, 0..) |*entity, i| entity.* = .{ .local_id = "one", .label = "person", .text = "Ada", .embedding = try a.dupe(f32, &.{ @floatFromInt(i % 70), 1 }) };
    var lists: [200][]const resolver_lib.Candidate = undefined;
    try provider.provider().candidatesForBatch(a, &entities, &lists);
    try testing.expectEqual(@as(usize, 70), fake.queries);
    try testing.expectEqual(@as(usize, 2), fake.batches);
    try testing.expectEqual(@as(usize, 1), fake.bulk_reads);
    for (lists) |list| {
        try testing.expectEqual(@as(usize, 1), list.len);
        try testing.expectEqualStrings("person/ada", list[0].resolved_doc_ref.?.key);
    }
}

// Unscoped native recipes retain their historical label-prefix behavior.
// Scoped recipes include the complete rendered namespace/label, not just the
// first slash in a multi-component key. This bounds the scan before its limit.
fn candidatePrefix(key: []const u8, scope: []const u8) []const u8 {
    const slash = if (scope.len == 0) std.mem.indexOfScalar(u8, key, '/') else std.mem.lastIndexOfScalar(u8, key, '/');
    return if (slash) |i| key[0 .. i + 1] else key;
}

test "SourceCandidateProvider scopes multi-component prefixes before limits and skips foreign redirects" {
    const a = testing.allocator;
    const Fake = struct {
        fn get(_: *anyopaque, _: std.mem.Allocator, _: []const u8, _: []const u8) anyerror!?[]u8 {
            return error.UnexpectedPointRead;
        }
        fn scan(_: *anyopaque, _: std.mem.Allocator, _: []const u8, prefix: []const u8, opts: CandidateSource.ScanOptions, ctx: *anyopaque, consume: CandidateSource.Consume) anyerror!void {
            try testing.expectEqualStrings("source/ours/person/", prefix);
            try testing.expectEqual(@as(usize, 1), opts.limit);
            try consume(ctx, "source/ours/person/alice", "{\"canonical_name\":\"Alice\",\"label\":\"person\",\"merged_into\":\"source/foreign/alice\",\"merged_into_table\":\"foreign\"}");
        }
        fn getMany(_: *anyopaque, _: std.mem.Allocator, _: []const u8, _: []const []const u8, _: *anyopaque, _: CandidateSource.Consume) anyerror!void {
            return error.UnexpectedPointRead;
        }
    };
    var fake: u8 = 0;
    var resolver = try resolver_lib.Resolver.initFromParts(a, "entities", "source/ours/{{ slug _entity.label }}/{{ slug _entity.text }}", .{}, true, "");
    defer resolver.deinit();
    var provider = SourceCandidateProvider{ .source = .{ .ptr = &fake, .vtable = &.{ .get = Fake.get, .get_many = Fake.getMany, .scan_prefix = Fake.scan } }, .resolver = &resolver, .table = "entities", .mode = .prefix, .ann_index_name = "", .candidate_limit = 1, .key_prefix = "source/ours/" };
    var scratch = std.heap.ArenaAllocator.init(a);
    defer scratch.deinit();
    var lists: [1][]const resolver_lib.Candidate = undefined;
    try provider.provider().candidatesForBatch(scratch.allocator(), &.{.{ .local_id = "one", .label = "person", .text = "Alice" }}, &lists);
    try testing.expectEqual(@as(usize, 0), lists[0].len);
}

test "SourceCandidateProvider ann blocking unions lexical candidates before scoring" {
    const Fake = struct {
        fn nearest(_: *anyopaque, _: std.mem.Allocator, _: []const u8, query: CandidateSource.NearestQuery, ctx: *anyopaque, consume: CandidateSource.Consume) anyerror!void {
            try testing.expectEqual(2, query.k);
            try consume(ctx, "person/brooke", "{\"label\":\"person\",\"canonical_name\":\"Brooke\"}");
            if (query.lexical) |l| {
                try testing.expectEqualStrings("vec", l.vector_index);
                try testing.expectEqualStrings("vector", query.vector_fields[0]);
                try testing.expectEqual(2, query.embedding.len);
                try testing.expectEqualStrings("surname", l.field);
                try testing.expectEqualStrings("Brook", l.text);
                try testing.expectEqualStrings("names", query.index_name);
                try consume(ctx, "person/brook", "{\"label\":\"person\",\"canonical_name\":\"Ada Brook\"}");
            }
        }
    };
    const a = testing.allocator;
    var fake = FakeCandidateSource{ .alloc = a };
    defer fake.deinit();
    var resolver = try resolver_lib.Resolver.initFromParts(a, "entities", "person/{{ slug _entity.text }}", .{}, false,
        \\{"comparisons":[{"name":"name","left":"name_embedding","right":"vector","levels":[{"when":"cosine > 0.9","weight":2},{"else":true,"weight":0}]}],"blocking":{"index":"names","field":"surname"}}
    );
    defer resolver.deinit();
    var provider = SourceCandidateProvider{ .source = .{ .ptr = &fake, .vtable = &.{ .get = FakeCandidateSource.getFn, .nearest = Fake.nearest } }, .resolver = &resolver, .table = "entities", .mode = .ann, .ann_index_name = "vec", .candidate_limit = 2 };
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const entity: resolver_lib.ExtractedEntity = .{ .local_id = "one", .label = "person", .text = "Brook", .embedding = &.{ 1, 0 } };
    var lists: [1][]const resolver_lib.Candidate = undefined;
    try SourceCandidateProvider.candidatesForBatch(&provider, arena.allocator(), &.{entity}, &lists);
    try testing.expectEqual(2, lists[0].len);
    try testing.expectEqualStrings("person/brook", lists[0][1].doc_ref.key);
}

test "SourceCandidateProvider refreshes retained candidates on lexical revision changes" {
    const Source = struct {
        epoch: u8 = 1,
        fn revisions(ptr: *anyopaque, _: Allocator, _: []const u8, index: []const u8, _: []const u8) anyerror!CandidateSource.Revisions {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            return .{ .candidates = @as([32]u8, @splat(if (std.mem.eql(u8, index, "names")) self.epoch else 0)) };
        }
        fn nearest(ptr: *anyopaque, _: Allocator, _: []const u8, query: CandidateSource.NearestQuery, ctx: *anyopaque, consume: CandidateSource.Consume) anyerror!void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            if (query.lexical != null and self.epoch > 1) try consume(ctx, "person/ada", "{\"label\":\"person\",\"canonical_name\":\"Ada\"}");
        }
        fn get(_: *anyopaque, _: Allocator, _: []const u8, _: []const u8) anyerror!?[]u8 {
            return null;
        }
    };
    const a = testing.allocator;
    var source = Source{};
    const candidates: CandidateSource = .{ .ptr = &source, .vtable = &.{ .get = Source.get, .nearest = Source.nearest, .revisions = Source.revisions } };
    var map = MapStore{ .alloc = a };
    defer map.deinit();
    const key = try internal_keys.artifactNamedPrefixAlloc(a, "doc", "asset", "kg");
    defer a.free(key);
    try map.store().put(key,
        \\{"entities":[{"id":"e","label":"person","text":"Ada","embedding":[1,0]}]}
    );
    var configs = [_]ResolverConfig{.{
        .name = "r",
        .table = "people",
        .source_artifact = "kg",
        .resolution_artifact = "resolved",
        .key_template = "person/{{uslug _entity.text}}",
        .candidate_search = "ann",
        .candidate_ann_index = "vec",
        .scorer_json =
        \\{"comparisons":[],"blocking":{"index":"names","field":"name"},"combine":{"bias":2}}
        ,
        .config_generation = 1,
    }};
    for ([_]resolver_lib.Decision{ .new, .match }) |expected| {
        const result = (try processChangedExtraction(a, &configs, map.store(), null, key, candidates, null)).?;
        defer a.free(result.resolution_key);
        const raw = (try map.store().get(a, result.resolution_key)).?;
        defer a.free(raw);
        var parsed = try resolver_lib.parseResolution(a, raw);
        defer parsed.deinit();
        try testing.expectEqual(expected, parsed.entities[0].decision);
        source.epoch += 1;
        configs[0].config_generation += 1;
    }
}

test "resolution window checkpoints accepted records before a pending ordered publication" {
    const a = testing.allocator;
    const Worker = struct {
        accepted_calls: usize = 0,
        pending: bool = true,

        fn process(ptr: *anyopaque, _: Allocator, _: []const ResolverConfig, _: resolver_lib.ArtifactStore, _: ?resolver_lib.CandidateProvider, keys: []const []const u8, _: ?CandidateSource, _: ?embedder_mod.DenseEmbedder) anyerror!bool {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            if (std.mem.eql(u8, keys[0], "accepted")) self.accepted_calls += 1 else if (self.pending) return error.ArtifactPublicationPending;
            return true;
        }
    };
    var fake = FakeStore{ .alloc = a };
    defer fake.deinit();
    var das = DbArtifactStore(FakeStore){ .store = &fake };
    const store = das.artifactStore();
    var local = CaptureWriter{ .alloc = a, .store = store };
    defer local.deinit();
    const accepted = try change_journal_mod.encodeRecord(a, .{ .sequence = 16, .changed_artifact_keys = &.{"accepted"}, .target_hints = &.{.resolution} });
    defer a.free(accepted);
    const pending = try change_journal_mod.encodeRecord(a, .{ .sequence = 17, .changed_artifact_keys = &.{"pending"}, .target_hints = &.{.resolution} });
    defer a.free(pending);
    var source = FakeSource{ .records = &.{ .{ .sequence = 16, .payload = accepted }, .{ .sequence = 17, .payload = pending } } };
    var worker = Worker{};
    const ordered = OrderedWriter{ .ptr = &worker, .process = Worker.process };
    const cut = try catchUpWindowWithOrdered(a, source.source(), &.{}, store, null, 14, 0, &local, CaptureWriter.writeFn, null, null, ordered);
    try testing.expectEqual(16, cut);
    try testing.expectError(error.ArtifactPublicationPending, catchUpWindowWithOrdered(a, source.source(), &.{}, store, null, cut, 0, &local, CaptureWriter.writeFn, null, null, ordered));
    worker.pending = false;
    try testing.expectEqual(17, try catchUpWindowWithOrdered(a, source.source(), &.{}, store, null, cut, 0, &local, CaptureWriter.writeFn, null, null, ordered));
    try testing.expectEqual(1, worker.accepted_calls);
}

test "incremental resolution binds shared candidate ranges before top-k for exact prefix and ANN" {
    const tenant = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
    const record = "source://job/11111111-1111-4111-8111-111111111111/records/k1/" ++ tenant ++ "/" ++ tenant;
    const prefix = "knowledge/v1/facts/" ++ tenant ++ "/";
    const recipe = "knowledge/v1/facts/{domain}/";
    const Remote = struct {
        points: usize = 0,
        scans: usize = 0,
        probes: usize = 0,
        fn get(ptr: *anyopaque, _: Allocator, _: []const u8, key: []const u8) anyerror!?[]u8 {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            try testing.expect(std.mem.startsWith(u8, key, prefix));
            self.points += 1;
            return null;
        }
        fn scan(ptr: *anyopaque, _: Allocator, _: []const u8, range: []const u8, opts: CandidateSource.ScanOptions, _: *anyopaque, _: CandidateSource.Consume) anyerror!void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            try testing.expectEqualStrings(prefix ++ "person/", range);
            try testing.expectEqual(1, opts.limit);
            self.scans += 1;
        }
        fn nearest(ptr: *anyopaque, _: Allocator, _: []const u8, q: CandidateSource.NearestQuery, ctx: *anyopaque, consume: CandidateSource.Consume) anyerror!void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            try testing.expectEqualStrings(prefix, q.key_prefix);
            try testing.expectEqual(1, q.k);
            self.probes += 1;
            // Even a misrouted response with a perfect score cannot win.
            try consume(ctx, "knowledge/v1/facts/bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb/person/foreign",
                \\{"label":"person","canonical_name":"Foreign","name_embedding":[1,0]}
            );
        }
    };
    const a = testing.allocator;
    for ([_][]const u8{ "exact_key", "prefix", "ann" }) |strategy| {
        var remote: Remote = .{};
        const candidates: CandidateSource = .{ .ptr = &remote, .vtable = &.{ .get = Remote.get, .scan_prefix = Remote.scan, .nearest = Remote.nearest } };
        const cfg: ResolverConfig = .{ .name = "facts", .table = "entities", .source_artifact = "kg", .resolution_artifact = "out", .candidate_search = strategy, .candidate_limit = 1, .candidate_ann_index = "vec", .candidate_key_prefix = recipe, .key_template = recipe ++ "{{ slug _entity.label }}/{{ slug _entity.text }}", .scorer_json =
            \\{"comparisons":[{"name":"emb","left":"name_embedding","right":"name_embedding","levels":[{"when":"cosine > 0.9","weight":8.0},{"else":true,"weight":-6.0}]}],"decision":{"match":0.9}}
        };
        var map = MapStore{ .alloc = a };
        defer map.deinit();
        const key = try internal_keys.artifactNamedPrefixAlloc(a, record, "asset", "kg");
        defer a.free(key);
        try map.store().put(key,
            \\{"entities":[{"id":"a","label":"person","text":"Alice","embedding":[1,0]}]}
        );
        const result = (try processChangedExtraction(a, &.{cfg}, map.store(), null, key, candidates, null)).?;
        defer a.free(result.resolution_key);
        const raw = (try map.store().get(a, result.resolution_key)).?;
        defer a.free(raw);
        var parsed = try resolver_lib.parseResolution(a, raw);
        defer parsed.deinit();
        try testing.expectEqualStrings(prefix ++ "person/alice", parsed.entities[0].doc_ref.key);
        if (std.mem.eql(u8, strategy, "exact_key")) try testing.expect(remote.points > 0);
        if (std.mem.eql(u8, strategy, "prefix")) try testing.expect(remote.scans > 0);
        if (std.mem.eql(u8, strategy, "ann")) try testing.expect(remote.probes > 0);
    }
}
