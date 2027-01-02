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

//! Deterministic entity resolver core (see zig/RESOLUTION.md).
//!
//! Turns extracted entity mentions into a durable resolution artifact mapping
//! each local id to a canonical `DocRef`. Two paths:
//!
//!   * deterministic: render a canonical key from the mention via `key_template`
//!     ("mint a new entity"); this is pure and needs no global state, so the
//!     resolution artifact can be replayed consistently before the entity
//!     document exists.
//!   * scored: when candidates are supplied (the blocking/candidate-fetch step
//!     lives in the DB integration layer), score the mention against each with
//!     the `matcher` scorer and link to the best MATCH; otherwise fall back to
//!     minting.
//!
//! The decision is recorded in the artifact and is what replay re-applies --
//! resolution is never silently recomputed against a moved-on entity table
//! (the replay-stability invariant in RESOLUTION.md).

const std = @import("std");
const matcher = @import("antfly_matcher");

/// The rule language of `zig/REASONING.md`. It is re-exported here because
/// every build that compiles native memory already imports this module.
pub const rules = @import("datalog");

/// A reference to a document in some table. Phase 1 only hydrates same-table,
/// but threading `DocRef` now keeps cross-table entity graphs from being a
/// later redesign.
pub const adjudication = @import("adjudication.zig");
pub const curation = @import("curation.zig");
pub const policy_cache = @import("policy_cache.zig");

pub const DocRef = struct {
    table: []const u8,
    /// Trusted execution binding persisted for deferred promotion. Logical
    /// table remains the public endpoint and curation identity.
    storage_table: ?[]const u8 = null,
    key: []const u8,
};

/// One extracted mention to resolve. `text` is the surface form; `local_id` is
/// the extraction-local id (e.g. "e0").
pub const ExtractedEntity = struct {
    local_id: []const u8,
    label: []const u8,
    text: []const u8,
    /// Optional query embedding (e.g. a name embedding) for cosine/ANN scoring.
    embedding: ?[]const f32 = null,
    description: ?[]const u8 = null,
    description_embedding: ?[]const f32 = null,
    /// Extractor's asserted confidence in this mention, in [0, 1]. Defaults to
    /// 1.0 when the extractor omits it (legacy mentions are fully trusted). Fed
    /// into provenance-edge confidence fusion.
    confidence: f64 = 1.0,
    /// Optional normalized predicate (main verb lemma) the extractor asserted
    /// for an event mention. Feeds `event_identity`.
    predicate: []const u8 = "",
    /// Compositional event identity computed by `parseExtractionEntities`
    /// from the artifact's relations: the sorted, comma-joined slugs of the
    /// NON-event mentions related to this mention, then `|`, then the
    /// slugged predicate (or the raw text when no predicate was asserted).
    /// Two differently worded sentences about the same participants and
    /// action converge on the same identity; with no related participants it
    /// degrades to the mention text, i.e. exactly the per-sentence identity
    /// a plain `{{ hash _entity.text }}` template produces. Empty when the
    /// mention was constructed without relation context — `_entity.event_identity`
    /// then renders the mention text.
    event_identity: []const u8 = "",
};

/// A resolution candidate fetched by blocking. `record` is scored against the
/// mention; `label` gates `type_must_match`. When blocking finds a merged-away
/// duplicate, `resolved_doc_ref` / `resolved_record` carry the canonical survivor
/// to link/promote after scoring against the duplicate.
/// Cache-only vector locator. Generated vectors reference their dense id;
/// application vectors reference the primary document field instead.
pub const VectorReference = struct {
    field: []const u8,
    table: []const u8,
    index_name: []const u8,
    key: []const u8,
    vector_id: ?u64 = null,
    index_revision: [32]u8,
    dimensions: usize,
};

pub const EmbeddingCache = struct {
    ptr: *anyopaque,
    get: *const fn (*anyopaque, std.mem.Allocator, [32]u8) anyerror!?[]const f32,
    put: *const fn (*anyopaque, [32]u8, []const f32) anyerror!void,
};

pub const VectorLoader = struct {
    ptr: *anyopaque,
    load: *const fn (*anyopaque, std.mem.Allocator, VectorReference) anyerror!?[]const f32,
};

pub const Candidate = struct {
    doc_ref: DocRef,
    label: []const u8,
    record: matcher.Record,
    resolved_doc_ref: ?DocRef = null,
    resolved_record: ?matcher.Record = null,
    /// Validated raw comparison features for this mention/candidate pair.
    features: ?[]const matcher.Feature = null,
    vector_refs: []const VectorReference = &.{},
};

fn hasCrossTableRedirect(candidates: []const Candidate) bool {
    for (candidates) |candidate| {
        if (candidate.resolved_doc_ref) |survivor| {
            if (!std.mem.eql(u8, candidate.doc_ref.table, survivor.table)) return true;
        }
    }
    return false;
}

pub const Decision = enum {
    /// Linked to an existing candidate entity.
    match,
    /// Scored into the review band; phase 1 records it but mints rather than
    /// linking (the human review workflow is phase 2).
    review,
    /// No confident match; a new canonical entity key was minted.
    new,
    suppressed,
};

pub const ResolvedEntity = struct {
    local_id: []const u8,
    doc_ref: DocRef,
    confidence: f64,
    decision: Decision,
    /// Entity label / type carried from the mention so the promoter can build
    /// the canonical entity document without re-reading the extraction artifact.
    label: []const u8 = "",
    /// Canonical entity name to persist on the entity document. For matches this
    /// comes from the matched candidate; for new/review decisions it is the
    /// mention text that minted the entity.
    canonical_name: []const u8 = "",
    /// Original mention text. The promoter unions this as an alias so mention
    /// variants do not clobber an existing entity's canonical name.
    surface_form: []const u8 = "",
    adjudication: ?adjudication.Evidence = null,
    redirected_from: ?[]const u8 = null,
    rendered_key: []const u8 = "",
    suppression_reason: ?curation.Reason = null,
    identity_restored: bool = false,
    alternatives: []const DocRef = &.{},
    /// Transient proposal from the pure scorer; never serialized as evidence.
    review_candidate: ?usize = null,
};

/// The resolution artifact: the durable record of identity decisions for one
/// source document. Owns its strings in an arena.
pub const Resolution = struct {
    arena: std.heap.ArenaAllocator,
    config_generation: u64,
    namespace_curation_generation: u64 = 0,
    /// Base policy/source binding shared by every adjudication receipt. Kept
    /// outside Evidence so legacy strict evidence parsers remain compatible.
    adjudication_execution_hash: ?[]const u8 = null,
    entities: []const ResolvedEntity,
    skipped_mentions: usize = 0,
    work: ?WorkCache = null,
    max_work_bytes: usize = 1024 * 1024,

    pub fn deinit(self: *Resolution) void {
        self.arena.deinit();
        self.* = undefined;
    }

    /// Serialize to the JSON schema documented in RESOLUTION.md. Caller owns the
    /// returned bytes.
    pub fn toJson(self: Resolution, allocator: std.mem.Allocator) ![]u8 {
        var out = std.ArrayListUnmanaged(u8).empty;
        errdefer out.deinit(allocator);

        try out.appendSlice(allocator, "{\"config_generation\":");
        try appendInt(allocator, &out, self.config_generation);
        if (self.namespace_curation_generation != 0) {
            try out.appendSlice(allocator, ",\"namespace_curation_generation\":");
            try appendInt(allocator, &out, self.namespace_curation_generation);
        }
        if (self.adjudication_execution_hash) |hash| {
            try out.appendSlice(allocator, ",\"adjudication_execution_hash\":");
            try writeJsonString(allocator, &out, hash);
        }
        try out.appendSlice(allocator, ",\"skipped_mentions\":");
        try appendInt(allocator, &out, self.skipped_mentions);
        try out.appendSlice(allocator, ",\"entities\":[");
        for (self.entities, 0..) |e, i| {
            if (i > 0) try out.append(allocator, ',');
            try out.appendSlice(allocator, "{\"local_id\":");
            try writeJsonString(allocator, &out, e.local_id);
            try out.appendSlice(allocator, ",\"doc_ref\":{\"table\":");
            try writeJsonString(allocator, &out, e.doc_ref.table);
            try out.appendSlice(allocator, ",\"key\":");
            try writeJsonString(allocator, &out, e.doc_ref.key);
            if (e.doc_ref.storage_table) |physical| {
                try out.appendSlice(allocator, ",\"storage_table\":");
                try writeJsonString(allocator, &out, physical);
            }
            try out.appendSlice(allocator, "},\"confidence\":");
            try appendFloat(allocator, &out, e.confidence);
            try out.appendSlice(allocator, ",\"decision\":");
            try writeJsonString(allocator, &out, @tagName(e.decision));
            if (e.alternatives.len > 0) {
                try out.appendSlice(allocator, ",\"alternatives\":");
                const json = try std.json.Stringify.valueAlloc(allocator, e.alternatives, .{ .emit_null_optional_fields = false });
                defer allocator.free(json);
                try out.appendSlice(allocator, json);
            }
            if (e.label.len > 0) {
                try out.appendSlice(allocator, ",\"label\":");
                try writeJsonString(allocator, &out, e.label);
            }
            if (e.canonical_name.len > 0) {
                try out.appendSlice(allocator, ",\"canonical_name\":");
                try writeJsonString(allocator, &out, e.canonical_name);
            }
            if (e.surface_form.len > 0) {
                try out.appendSlice(allocator, ",\"surface_form\":");
                try writeJsonString(allocator, &out, e.surface_form);
            }
            if (e.adjudication) |evidence| {
                try out.appendSlice(allocator, ",\"adjudication\":");
                const bytes = try std.json.Stringify.valueAlloc(allocator, evidence, .{});
                defer allocator.free(bytes);
                try out.appendSlice(allocator, bytes);
            }
            if (e.redirected_from) |key| {
                try out.appendSlice(allocator, ",\"redirected_from\":");
                try writeJsonString(allocator, &out, key);
            }
            if (e.rendered_key.len > 0) {
                try out.appendSlice(allocator, ",\"rendered_key\":");
                try writeJsonString(allocator, &out, e.rendered_key);
            }
            if (e.suppression_reason) |reason| {
                try out.appendSlice(allocator, ",\"suppressed\":true,\"suppression_reason\":");
                try writeJsonString(allocator, &out, @tagName(reason));
            }
            if (e.identity_restored) try out.appendSlice(allocator, ",\"identity_restored\":true");
            try out.append(allocator, '}');
        }
        try out.append(allocator, ']');
        if (self.work) |work| {
            const encoded = try work.toJson(allocator);
            defer allocator.free(encoded);
            if (encoded.len <= self.max_work_bytes) {
                try out.appendSlice(allocator, ",\"_resolution_work\":");
                try out.appendSlice(allocator, encoded);
            }
        }
        try out.append(allocator, '}');
        return out.toOwnedSlice(allocator);
    }
};

/// A parsed, reusable resolver config. Owns the entity table name, key template,
/// and optional scorer.
/// Explicit redirects between fully rendered keys in the resolver's table.
pub const KeyAlias = curation.Redirect;

pub fn canonicalAliasKey(aliases: []const KeyAlias, key: []const u8) ![]const u8 {
    var current = key;
    for (0..aliases.len + 1) |_| {
        var next: ?[]const u8 = null;
        for (aliases) |alias| {
            if (std.mem.eql(u8, alias.key, current)) {
                next = alias.target;
                break;
            }
        }
        current = next orelse return current;
    }
    return error.InvalidResolverAliasCycle;
}

pub fn validateAliases(aliases: []const KeyAlias) !void {
    if (aliases.len == 0) return;
    var arena = std.heap.ArenaAllocator.init(std.heap.page_allocator);
    defer arena.deinit();
    _ = try curation.RedirectIndex.init(arena.allocator(), aliases);
}

pub const Resolver = struct {
    arena: std.heap.ArenaAllocator,
    table: []const u8,
    key_template: []const u8,
    candidate_key_prefix: []const u8 = "",
    aliases: []const KeyAlias = &.{},
    curation_index: curation.Index = .{},
    curation_enabled: bool = false,
    alias_index: ?curation.RedirectIndex = null,
    query_policy_lease: ?policy_cache.Lease = null,
    /// Mention labels this resolver consumes; empty is a catch-all. Lets
    /// several resolvers partition one extraction artifact by label (e.g.
    /// `event` mentions to an events table, everything else to entities).
    labels: []const []const u8,
    /// Mention labels this resolver must NOT consume. For a catch-all resolver
    /// sharing a source artifact with labeled siblings, the runtime derives
    /// this from the siblings' claimed labels so extraction labels stay
    /// open-vocabulary (unlisted labels fall through to the catch-all instead
    /// of being dropped).
    exclude_labels: []const []const u8,
    type_must_match: bool,
    scorer: ?matcher.Scorer,
    /// Mention admission floor; see LabelRouting.min_confidence.
    min_confidence: f64 = 0,

    pub fn parse(gpa: std.mem.Allocator, json_bytes: []const u8) !Resolver {
        var parsed = try std.json.parseFromSlice(std.json.Value, gpa, json_bytes, .{});
        defer parsed.deinit();
        return parseValue(gpa, parsed.value);
    }

    pub fn parseValue(gpa: std.mem.Allocator, root: std.json.Value) !Resolver {
        if (root != .object) return error.InvalidConfig;
        const obj = root.object;

        var arena = std.heap.ArenaAllocator.init(gpa);
        errdefer arena.deinit();
        const a = arena.allocator();

        const table = try a.dupe(u8, jsonString(obj.get("table") orelse return error.MissingTable) orelse
            return error.MissingTable);
        const key_template = try a.dupe(u8, jsonString(obj.get("key_template") orelse return error.MissingKeyTemplate) orelse
            return error.MissingKeyTemplate);

        const candidate_key_prefix = if (obj.get("candidate_key_prefix")) |v| try a.dupe(u8, jsonString(v) orelse return error.InvalidResolverConfig) else "";
        var type_must_match = true;
        if (obj.get("type_must_match")) |v| {
            if (v == .bool) type_must_match = v.bool;
        }

        var labels: []const []const u8 = &.{};
        if (obj.get("labels")) |lv| {
            if (lv != .array) return error.InvalidConfig;
            const owned = try a.alloc([]const u8, lv.array.items.len);
            for (lv.array.items, 0..) |item, i| {
                owned[i] = try a.dupe(u8, jsonString(item) orelse return error.InvalidConfig);
            }
            labels = owned;
        }
        var exclude_labels: []const []const u8 = &.{};
        if (obj.get("exclude_labels")) |lv| {
            if (lv != .array) return error.InvalidConfig;
            const owned = try a.alloc([]const u8, lv.array.items.len);
            for (lv.array.items, 0..) |item, i| {
                owned[i] = try a.dupe(u8, jsonString(item) orelse return error.InvalidConfig);
            }
            exclude_labels = owned;
        }

        var min_confidence: f64 = 0;
        if (obj.get("min_confidence")) |mv| {
            min_confidence = switch (mv) {
                .float => |f| f,
                .integer => |n| @floatFromInt(n),
                else => return error.InvalidConfig,
            };
            if (!(min_confidence >= 0 and min_confidence <= 1)) return error.InvalidConfig;
        }

        var scorer: ?matcher.Scorer = null;
        errdefer if (scorer) |*s| s.deinit();
        if (obj.get("scorer")) |sv| {
            scorer = try matcher.Scorer.parseValue(gpa, sv);
        }

        const aliases = if (obj.get("aliases")) |value|
            (try std.json.parseFromValue([]KeyAlias, a, value, .{ .allocate = .alloc_always })).value
        else
            &.{};
        try validateAliases(aliases);

        const redirects = try curation.RedirectIndex.init(a, aliases);
        var curation_index = try curation.Index.init(a, if (obj.get("suppress")) |v| try std.json.Stringify.valueAlloc(a, v, .{}) else "", if (obj.get("curation")) |v| try std.json.Stringify.valueAlloc(a, v, .{}) else "");
        try curation_index.bindRedirects(a, redirects);
        return .{
            .arena = arena,
            .table = table,
            .key_template = key_template,
            .candidate_key_prefix = candidate_key_prefix,
            .aliases = aliases,
            .alias_index = redirects,
            .curation_enabled = obj.contains("suppress") or obj.contains("curation"),
            .curation_index = curation_index,
            .labels = labels,
            .exclude_labels = exclude_labels,
            .type_must_match = type_must_match,
            .scorer = scorer,
            .min_confidence = min_confidence,
        };
    }

    /// Build a resolver directly from its parts (the durable catalog config),
    /// parsing `scorer_json` if present. An empty `scorer_json` means a purely
    /// deterministic resolver that mints canonical keys from `key_template`.
    /// Label routing for `initFromParts`: which mention labels this resolver
    /// consumes (`labels` allowlist, empty = catch-all) and which it must skip
    /// (`exclude_labels`, typically the labels claimed by sibling resolvers on
    /// the same source artifact).
    pub const LabelRouting = struct {
        labels: []const []const u8 = &.{},
        exclude_labels: []const []const u8 = &.{},
        /// Mention admission floor: mentions whose extractor-asserted
        /// confidence is below this never resolve — no canonical key, no
        /// mention edge, and (through the canonical-only endpoint rule) no
        /// relation edge endpoint. The cheap post-extraction junk filter for
        /// score-carrying extractors (GLiNER); 0 admits everything.
        min_confidence: f64 = 0,
    };

    pub fn initFromParts(
        gpa: std.mem.Allocator,
        table: []const u8,
        key_template: []const u8,
        routing: LabelRouting,
        type_must_match: bool,
        scorer_json: []const u8,
    ) !Resolver {
        var arena = std.heap.ArenaAllocator.init(gpa);
        errdefer arena.deinit();
        const a = arena.allocator();
        const owned_table = try a.dupe(u8, table);
        const owned_template = try a.dupe(u8, key_template);
        var owned_labels: []const []const u8 = &.{};
        if (routing.labels.len > 0) {
            const out = try a.alloc([]const u8, routing.labels.len);
            for (routing.labels, 0..) |l, i| out[i] = try a.dupe(u8, l);
            owned_labels = out;
        }
        var owned_excludes: []const []const u8 = &.{};
        if (routing.exclude_labels.len > 0) {
            const out = try a.alloc([]const u8, routing.exclude_labels.len);
            for (routing.exclude_labels, 0..) |l, i| out[i] = try a.dupe(u8, l);
            owned_excludes = out;
        }

        var scorer: ?matcher.Scorer = null;
        errdefer if (scorer) |*s| s.deinit();
        if (scorer_json.len > 0) {
            scorer = try matcher.Scorer.parse(gpa, scorer_json);
        }

        return .{
            .arena = arena,
            .table = owned_table,
            .key_template = owned_template,
            .labels = owned_labels,
            .exclude_labels = owned_excludes,
            .type_must_match = type_must_match,
            .scorer = scorer,
            .min_confidence = routing.min_confidence,
        };
    }

    /// Whether this resolver consumes mentions with the given label; exclusions
    /// win, then an empty `labels` set consumes everything else.
    pub fn consumesLabel(self: *const Resolver, label: []const u8) bool {
        for (self.exclude_labels) |l| if (std.mem.eql(u8, l, label)) return false;
        if (self.labels.len == 0) return true;
        for (self.labels) |l| if (std.mem.eql(u8, l, label)) return true;
        return false;
    }

    /// Exact fields needed for scoring, type admission, redirects and live
    /// adjudication validation. Unrelated assets stay outside candidate payloads.
    pub fn candidateFields(self: *const Resolver, a: std.mem.Allocator) ![]const []const u8 {
        var fields: std.StringArrayHashMapUnmanaged(void) = .empty;
        for ([_][]const u8{ "canonical_name", "name", "label", "entity_type", "description", "merged_into", "merged_into_table" }) |name| try fields.put(a, name, {});
        if (self.scorer) |scorer| for (scorer.comparisons) |comparison| try fields.put(a, comparison.right, {});
        return try a.dupe([]const u8, fields.keys());
    }

    /// Caller owns the slice; field names borrow the resolver's scorer.
    pub fn candidateVectorFields(self: *const Resolver, a: std.mem.Allocator) ![]const []const u8 {
        var fields: std.ArrayListUnmanaged([]const u8) = .empty;
        errdefer fields.deinit(a);
        if (self.scorer) |scorer| for (scorer.comparisons) |comparison| {
            // ANN hydrates only its own name-vector space. Description vectors
            // must be supplied separately; never substitute a name vector.
            if (!std.mem.eql(u8, comparison.left, "name_embedding")) continue;
            var duplicate = false;
            for (fields.items) |field| if (std.mem.eql(u8, field, comparison.right)) {
                duplicate = true;
                break;
            };
            if (!duplicate) try fields.append(a, comparison.right);
        };
        return try fields.toOwnedSlice(a);
    }

    /// In-place compaction of `entities` down to the mentions this resolver
    /// consumes. Returns the kept prefix. Used before candidate blocking so
    /// filtered mentions never pay for embedding backfill or candidate search.
    pub fn filterEntitiesByLabel(self: *const Resolver, entities: []ExtractedEntity) []ExtractedEntity {
        if (self.labels.len == 0 and self.exclude_labels.len == 0 and self.min_confidence <= 0) return entities;
        var kept: usize = 0;
        for (entities) |entity| {
            if (!self.consumesLabel(entity.label)) continue;
            // Below-floor mentions never resolve: no canonical key, no
            // mention edge, and relation endpoints referencing them stay
            // unresolvable (the canonical-only rule drops those edges).
            if (entity.confidence < self.min_confidence) continue;
            entities[kept] = entity;
            kept += 1;
        }
        return entities[0..kept];
    }

    pub fn deinit(self: *Resolver) void {
        if (self.query_policy_lease) |lease| lease.release();
        if (self.scorer) |*s| s.deinit();
        self.arena.deinit();
        self.* = undefined;
    }

    /// Render the canonical entity key this resolver would mint for a mention.
    /// Used by candidate blocking to look up an existing entity by key.
    pub fn renderKeyAlloc(self: *const Resolver, gpa: std.mem.Allocator, entity: ExtractedEntity) ![]const u8 {
        return renderKey(gpa, self.key_template, entity);
    }

    pub fn permitsRef(self: *const Resolver, ref: DocRef) bool {
        return self.candidate_key_prefix.len == 0 or (std.mem.eql(u8, ref.table, self.table) and std.mem.startsWith(u8, ref.key, self.candidate_key_prefix));
    }
    pub fn permitsCandidate(self: *const Resolver, candidate: Candidate) bool {
        return self.permitsRef(candidate.doc_ref) and self.permitsRef(candidate.resolved_doc_ref orelse candidate.doc_ref);
    }

    /// Resolve every mention. `candidates[i]` holds candidates for `entities[i]`
    /// (an empty top-level slice means deterministic minting only). The returned
    /// `Resolution` owns its memory; `gpa` is also used as transient scoring
    /// scratch.
    pub fn resolve(
        self: *const Resolver,
        gpa: std.mem.Allocator,
        config_generation: u64,
        entities: []const ExtractedEntity,
        candidates: []const []const Candidate,
    ) !Resolution {
        var arena = std.heap.ArenaAllocator.init(gpa);
        errdefer arena.deinit();
        const a = arena.allocator();

        var resolved: std.ArrayListUnmanaged(ResolvedEntity) = .empty;
        for (entities, 0..) |entity, i| {
            const cands: []const Candidate = if (i < candidates.len) candidates[i] else &.{};
            var value = self.resolveOne(a, gpa, entity, cands) catch |err| switch (err) {
                error.EmptyEntityKey => {
                    std.log.warn("resolver skipped mention {s}: key template produced an empty slug", .{entity.local_id});
                    continue;
                },
                else => return err,
            };
            if (value.decision != .suppressed and std.mem.eql(u8, value.doc_ref.table, self.table)) {
                const before = value.doc_ref.key;
                const canonical = try self.canonicalKey(value.doc_ref.key);
                value.doc_ref.key = try a.dupe(u8, canonical);
                if (!std.mem.eql(u8, before, canonical)) value.redirected_from = before;
            }
            if (value.decision != .suppressed and !self.permitsRef(value.doc_ref)) return error.InvalidResolverConfig;
            if (value.decision != .suppressed and self.curation_enabled) value.rendered_key = try renderKey(a, self.key_template, entity);
            try resolved.append(a, value);
        }

        return .{ .arena = arena, .config_generation = config_generation, .entities = resolved.items, .skipped_mentions = entities.len - resolved.items.len };
    }

    fn resolveOne(
        self: *const Resolver,
        a: std.mem.Allocator,
        scratch: std.mem.Allocator,
        entity: ExtractedEntity,
        candidates: []const Candidate,
    ) !ResolvedEntity {
        const local_id = try a.dupe(u8, entity.local_id);

        if (try self.curation_index.textReason(a, entity.text)) |reason|
            return self.suppressedEntity(a, entity, "", reason);

        // An exact minted-key redirect is an explicit administrator alias,
        // independent of probabilistic scoring. Never infer this from a fuzzy
        // candidate, or link a dangling redirect to an unavailable survivor.
        const minted_key = try renderKey(a, self.key_template, entity);
        if (self.curation_index.keySuppressed(minted_key)) return self.suppressedEntity(a, entity, minted_key, .key);
        const canonical_key = try self.canonicalKey(minted_key);
        if (std.mem.eql(u8, minted_key, canonical_key) and self.curation_index.removed_aliases.contains(minted_key)) return .{
            .local_id = local_id,
            .doc_ref = .{ .table = try a.dupe(u8, self.table), .key = minted_key },
            .confidence = 1,
            .decision = .new,
            .label = try a.dupe(u8, entity.label),
            .canonical_name = try a.dupe(u8, entity.text),
            .surface_form = try a.dupe(u8, entity.text),
            .identity_restored = true,
        };
        if (!std.mem.eql(u8, minted_key, canonical_key)) return .{
            .local_id = local_id,
            .doc_ref = .{ .table = try a.dupe(u8, self.table), .key = try a.dupe(u8, canonical_key) },
            .confidence = 1,
            .decision = .match,
            .redirected_from = try a.dupe(u8, minted_key),
            .identity_restored = self.curation_index.removed_aliases.contains(canonical_key),
            .label = try a.dupe(u8, entity.label),
            .canonical_name = try a.dupe(u8, entity.text),
            .surface_form = try a.dupe(u8, entity.text),
        };
        for (candidates) |candidate| {
            if (!self.permitsCandidate(candidate)) continue;
            if (!std.mem.eql(u8, candidate.doc_ref.table, self.table) or
                !std.mem.eql(u8, candidate.doc_ref.key, minted_key)) continue;
            if (self.type_must_match and !std.mem.eql(u8, candidate.label, entity.label)) continue;
            if (self.curation_index.removed_aliases.contains(minted_key)) continue;
            if (recordTextField(candidate.record, "merged_into") == null) continue;
            const survivor = candidate.resolved_doc_ref orelse continue;
            if (self.curation_index.keySuppressed(survivor.key) or try self.curation_index.pinnedDistinct(a, minted_key, survivor.key)) continue;
            const record = candidate.resolved_record orelse continue;
            return .{
                .local_id = local_id,
                .doc_ref = .{ .table = try a.dupe(u8, survivor.table), .key = try a.dupe(u8, survivor.key) },
                .confidence = 1,
                .decision = .match,
                .label = try a.dupe(u8, entity.label),
                .canonical_name = try a.dupe(u8, recordTextField(record, "canonical_name") orelse entity.text),
                .surface_form = try a.dupe(u8, entity.text),
            };
        }

        if (self.scorer) |*scorer| {
            if (candidates.len > 0) {
                var mention_fields: [6]matcher.Field = undefined;
                const mention = mentionRecord(entity, &mention_fields);
                const scores = try scratch.alloc(f64, candidates.len);
                defer scratch.free(scores);
                @memset(scores, -1);
                var best_prob: f64 = -1;
                var best: ?usize = null;
                var best_outcome: matcher.Outcome = .no_match;
                for (candidates, 0..) |cand, ci| {
                    if (!self.permitsCandidate(cand)) continue;
                    if (self.type_must_match and !std.mem.eql(u8, cand.label, entity.label)) continue;
                    const target = cand.resolved_doc_ref orelse cand.doc_ref;
                    if (self.curation_index.keySuppressed(cand.doc_ref.key) or self.curation_index.keySuppressed(target.key) or
                        try self.curation_index.pinnedDistinct(a, minted_key, target.key)) continue;
                    const r = if (cand.features) |features| scorer.scoreFeatures(features) else scorer.score(scratch, mention, cand.record);
                    scores[ci] = r.probability;
                    if (r.probability > best_prob or (r.probability == best_prob and best != null and candidateBefore(cand, candidates[best.?]))) {
                        best_prob = r.probability;
                        best = ci;
                        best_outcome = r.outcome;
                    }
                }

                if (best) |bi| {
                    // Compare canonical destinations so aliases of a single survivor
                    // cannot force review. Never adjudicate an arbitrary tied pair.
                    var alternatives: []const DocRef = &.{};
                    if (best_outcome == .match and candidates.len > 1) {
                        alternatives = try rankedAlternatives(a, scratch, candidates, scores, best_prob, scorer.ambiguity_margin);
                        if (alternatives.len > 1) best_outcome = .review;
                    }
                    if (best_outcome == .match) {
                        const matched = candidates[bi];
                        if (recordTextField(matched.record, "merged_into") != null and matched.resolved_record == null) {
                            // The duplicate points at a survivor, but blocking
                            // could not read that survivor. Do not promote a
                            // survivor key with duplicate scalar fields; surface
                            // the mention for review/retry instead.
                            return .{
                                .local_id = local_id,
                                .doc_ref = try self.mintRef(a, entity),
                                .confidence = best_prob,
                                .decision = .review,
                                .label = try a.dupe(u8, entity.label),
                                .canonical_name = try a.dupe(u8, entity.text),
                                .surface_form = try a.dupe(u8, entity.text),
                            };
                        }
                        const target_ref = matched.resolved_doc_ref orelse matched.doc_ref;
                        const canonical_record = matched.resolved_record orelse matched.record;
                        const matched_name = recordTextField(canonical_record, "canonical_name") orelse entity.text;
                        return .{
                            .local_id = local_id,
                            .doc_ref = .{
                                .table = try a.dupe(u8, target_ref.table),
                                .key = try a.dupe(u8, target_ref.key),
                            },
                            .confidence = best_prob,
                            .decision = .match,
                            .label = try a.dupe(u8, entity.label),
                            .canonical_name = try a.dupe(u8, matched_name),
                            .surface_form = try a.dupe(u8, entity.text),
                        };
                    }
                    return .{
                        .local_id = local_id,
                        .doc_ref = try self.mintRef(a, entity),
                        .confidence = best_prob,
                        .decision = if (best_outcome == .review) .review else .new,
                        .alternatives = alternatives,
                        .review_candidate = if (alternatives.len == 0 and best_outcome == .review) bi else null,
                        .label = try a.dupe(u8, entity.label),
                        .canonical_name = try a.dupe(u8, entity.text),
                        .surface_form = try a.dupe(u8, entity.text),
                    };
                }
            }
        }

        var decision: Decision = .new;
        if (self.scorer == null) for (candidates) |candidate| {
            if (std.mem.eql(u8, candidate.doc_ref.table, self.table) and std.mem.eql(u8, candidate.doc_ref.key, minted_key) and self.permitsCandidate(candidate)) {
                decision = .match;
                break;
            }
        };
        return .{
            .local_id = local_id,
            .doc_ref = try self.mintRef(a, entity),
            .confidence = 1.0,
            .decision = decision,
            .label = try a.dupe(u8, entity.label),
            .canonical_name = try a.dupe(u8, entity.text),
            .surface_form = try a.dupe(u8, entity.text),
        };
    }

    /// Legacy source-owned policies keep their full semantics without the
    /// native query slice's forward-path bound. The cached value owns its data.
    pub fn installCachedPolicy(self: *Resolver, aliases: []const KeyAlias, merges: []const KeyAlias, suppress: []const u8, state: []const u8) !void {
        const lease = try policy_cache.acquire(aliases, merges, suppress, state);
        if (self.query_policy_lease) |old| old.release();
        self.query_policy_lease = lease;
        self.aliases = lease.aliases();
        self.alias_index = lease.redirects();
        self.curation_index = lease.index();
        self.curation_enabled = suppress.len != 0 or state.len != 0;
    }

    /// Compose only the requested/incident forward paths against one leased
    /// immutable declaration. Admission owns identity; live heads own mutations.
    pub fn installQueryPolicy(self: *Resolver, a: std.mem.Allocator, identity: ?[]const u8, configured_aliases: []const KeyAlias, suppress: []const u8, native_aliases: []const KeyAlias, state: []const u8, seeds: []const []const u8) !void {
        const configured = if (identity) |id| try policy_cache.acquireDeclared(id, configured_aliases, suppress) else try policy_cache.acquire(configured_aliases, &.{}, suppress, "");
        return self.installPreparedQueryPolicy(a, configured, suppress, native_aliases, state, seeds);
    }
    /// A complete native query projection needs no full configured alias index.
    pub fn installQueryProjection(self: *Resolver, a: std.mem.Allocator, identity: ?[]const u8, suppress: []const u8, aliases: []const KeyAlias, state: []const u8, seeds: []const []const u8) !void {
        const configured = try policy_cache.acquireDeclaredNegatives(identity, suppress);
        return self.installPreparedQueryPolicy(a, configured, suppress, aliases, state, seeds);
    }
    fn installPreparedQueryPolicy(self: *Resolver, a: std.mem.Allocator, configured: policy_cache.Lease, suppress: []const u8, native_aliases: []const KeyAlias, state: []const u8, seeds: []const []const u8) !void {
        errdefer configured.release();
        var index = try curation.Index.init(a, "", state);
        var native: std.StringHashMapUnmanaged([]const u8) = .empty;
        for (native_aliases) |edge| {
            const entry = try native.getOrPut(a, edge.key);
            if (entry.found_existing) return error.InvalidResolverAlias;
            entry.value_ptr.* = edge.target;
        }
        var starts: std.ArrayList([]const u8) = .empty;
        try starts.appendSlice(a, seeds);
        var pairs = index.distinct.keyIterator();
        while (pairs.next()) |pair| {
            const split = std.mem.indexOfScalar(u8, pair.*, 0).?;
            try starts.appendSlice(a, &.{ pair.*[0..split], pair.*[split + 1 ..] });
        }
        var seen: std.StringHashMapUnmanaged(void) = .empty;
        var effective: std.ArrayList(KeyAlias) = .empty;
        for (starts.items) |start| {
            var key = start;
            var path_nodes: usize = 0;
            while (true) {
                if ((try seen.getOrPut(a, key)).found_existing) break;
                // Native pages bound discovery independently. Their union may
                // contain arbitrarily many short, disjoint paths; keep the
                // safety bound on each traversal rather than the whole query.
                path_nodes += 1;
                if (path_nodes > 16384) return error.ResolverCurationLimitExceeded;
                const target = native.get(key) orelse if (!index.removed_aliases.contains(key)) configured.target(key) else null;
                const next = target orelse break;
                const edge: KeyAlias = .{ .key = try a.dupe(u8, key), .target = try a.dupe(u8, next) };
                try effective.append(a, edge);
                key = edge.target;
            }
        }
        const redirects = try curation.RedirectIndex.init(a, effective.items);
        index.bindConfigured(configured.index());
        try index.bindRedirects(a, redirects);
        if (self.query_policy_lease) |old| old.release();
        self.query_policy_lease = configured;
        self.aliases = effective.items;
        self.alias_index = redirects;
        self.curation_index = index;
        self.curation_enabled = suppress.len != 0 or state.len != 0;
    }

    pub fn installAliases(self: *Resolver, aliases: []const KeyAlias) !void {
        self.aliases = aliases;
        self.alias_index = try curation.RedirectIndex.init(self.arena.allocator(), aliases);
    }

    fn canonicalKey(self: *const Resolver, key: []const u8) ![]const u8 {
        if (self.alias_index) |index| if (index.source.ptr == self.aliases.ptr and index.source.len == self.aliases.len)
            return index.canonical(key);
        return canonicalAliasKey(self.aliases, key);
    }

    fn suppressedEntity(self: *const Resolver, a: std.mem.Allocator, entity: ExtractedEntity, key: []const u8, reason: curation.Reason) !ResolvedEntity {
        return .{
            .local_id = try a.dupe(u8, entity.local_id),
            .doc_ref = .{ .table = try a.dupe(u8, self.table), .key = try a.dupe(u8, key) },
            .confidence = 1,
            .decision = .suppressed,
            .label = try a.dupe(u8, entity.label),
            .canonical_name = try a.dupe(u8, entity.text),
            .surface_form = try a.dupe(u8, entity.text),
            .rendered_key = try a.dupe(u8, key),
            .suppression_reason = reason,
        };
    }

    fn mintRef(self: *const Resolver, a: std.mem.Allocator, entity: ExtractedEntity) !DocRef {
        return .{
            .table = try a.dupe(u8, self.table),
            .key = try renderKey(a, self.key_template, entity),
        };
    }
};

fn jsonString(value: std.json.Value) ?[]const u8 {
    return switch (value) {
        .string => |s| s,
        else => null,
    };
}

/// Parse a JSON number array into an owned f32 slice, or null (absent / not an
/// array / empty / non-numeric). Used for entity query embeddings.
fn parseEmbedding(a: std.mem.Allocator, value: ?std.json.Value) !?[]const f32 {
    const v = value orelse return null;
    if (v != .array or v.array.items.len == 0) return null;
    const out = try a.alloc(f32, v.array.items.len);
    for (v.array.items, 0..) |item, i| {
        out[i] = switch (item) {
            .float => |f| @floatCast(f),
            .integer => |n| @floatFromInt(n),
            .number_string => |s| std.fmt.parseFloat(f32, s) catch return null,
            else => return null,
        };
    }
    return out;
}

// --- Key template -----------------------------------------------------------

/// Minimal `{{ helper var }}` / `{{ var }}` renderer for canonical keys.
/// Variables: `_entity.label`, `_entity.text` (alias `_entity.canonical_text`),
/// `_entity.local_id` (alias `_entity.id`). Helpers: `lower`, `upper`, `trim`,
/// `slug`. Unknown variables/helpers fail closed. This is deliberately small;
/// it should later align with Antfly's shared template engine.
fn renderKey(a: std.mem.Allocator, template: []const u8, entity: ExtractedEntity) ![]const u8 {
    var out = std.ArrayListUnmanaged(u8).empty;
    errdefer out.deinit(a);

    var i: usize = 0;
    while (i < template.len) {
        if (i + 1 < template.len and template[i] == '{' and template[i + 1] == '{') {
            const end = std.mem.indexOfPos(u8, template, i + 2, "}}") orelse return error.InvalidTemplate;
            try renderExpr(a, &out, std.mem.trim(u8, template[i + 2 .. end], " \t"), entity);
            i = end + 2;
        } else {
            try out.append(a, template[i]);
            i += 1;
        }
    }
    if (out.items.len == 0) return error.EmptyEntityKey;
    return out.toOwnedSlice(a);
}

fn renderExpr(
    a: std.mem.Allocator,
    out: *std.ArrayListUnmanaged(u8),
    expr: []const u8,
    entity: ExtractedEntity,
) !void {
    var it = std.mem.tokenizeAny(u8, expr, " \t");
    const first = it.next() orelse return error.InvalidTemplate;
    const second = it.next();
    if (it.next() != null) return error.InvalidTemplate;

    if (second) |var_name| {
        try applyHelper(a, out, first, try entityVar(entity, var_name));
    } else {
        try out.appendSlice(a, try entityVar(entity, first));
    }
}

fn entityVar(entity: ExtractedEntity, name: []const u8) ![]const u8 {
    if (std.mem.eql(u8, name, "_entity.label")) return entity.label;
    if (std.mem.eql(u8, name, "_entity.text")) return entity.text;
    if (std.mem.eql(u8, name, "_entity.canonical_text")) return entity.text;
    if (std.mem.eql(u8, name, "_entity.local_id")) return entity.local_id;
    if (std.mem.eql(u8, name, "_entity.id")) return entity.local_id;
    if (std.mem.eql(u8, name, "_entity.predicate")) return entity.predicate;
    // Compositional event identity; degrades to the mention text when no
    // relation context was available (see ExtractedEntity.event_identity),
    // so `event/{{ hash _entity.event_identity }}` is never weaker than the
    // per-sentence `event/{{ hash _entity.text }}` it replaces.
    if (std.mem.eql(u8, name, "_entity.event_identity"))
        return if (entity.event_identity.len > 0) entity.event_identity else entity.text;
    return error.InvalidTemplate;
}

fn applyHelper(
    a: std.mem.Allocator,
    out: *std.ArrayListUnmanaged(u8),
    helper: []const u8,
    value: []const u8,
) !void {
    if (std.mem.eql(u8, helper, "lower")) {
        for (value) |c| try out.append(a, std.ascii.toLower(c));
        return;
    }
    if (std.mem.eql(u8, helper, "upper")) {
        for (value) |c| try out.append(a, std.ascii.toUpper(c));
        return;
    }
    if (std.mem.eql(u8, helper, "trim")) {
        try out.appendSlice(a, std.mem.trim(u8, value, " \t\r\n"));
        return;
    }
    if (std.mem.eql(u8, helper, "uslug")) {
        try @import("unicode_slug.zig").append(a, out, value);
        return;
    }
    if (std.mem.eql(u8, helper, "slug")) {
        const start = out.items.len;
        try appendSlug(a, out, value);
        if (out.items.len == start) return error.EmptyEntityKey;
        return;
    }
    if (std.mem.eql(u8, helper, "hash")) {
        try appendStableHash(a, out, value);
        return;
    }
    return error.InvalidTemplate;
}

/// 16 lowercase hex chars of xxhash64 (fixed seed 0) over the raw value.
/// Deterministic across replays and platforms so re-extraction of the same
/// normalized text (e.g. an event sentence) mints the same canonical key.
fn appendStableHash(a: std.mem.Allocator, out: *std.ArrayListUnmanaged(u8), value: []const u8) !void {
    const digest = std.hash.XxHash64.hash(0, value);
    var buf: [16]u8 = undefined;
    const hex = std.fmt.bufPrint(&buf, "{x:0>16}", .{digest}) catch unreachable;
    try out.appendSlice(a, hex);
}

/// lowercased, alphanumeric runs separated by single '_', no leading/trailing
/// separators. "A. Lovelace" -> "a_lovelace". English possessives are
/// stripped ("Epstein's island" -> "epstein_island", not "epstein_s_island"),
/// for both ASCII apostrophe and U+2019, so possessive and bare mentions of
/// the same name converge on one canonical key.
fn appendSlug(a: std.mem.Allocator, out: *std.ArrayListUnmanaged(u8), value: []const u8) !void {
    var wrote = false;
    var pending_sep = false;
    var i: usize = 0;
    while (i < value.len) : (i += 1) {
        const c = value[i];
        const apostrophe_len: usize = if (c == '\'')
            1
        else if (c == 0xE2 and i + 2 < value.len and value[i + 1] == 0x80 and value[i + 2] == 0x99)
            3
        else
            0;
        if (apostrophe_len > 0 and wrote and !pending_sep) {
            const s_index = i + apostrophe_len;
            const after_s = s_index + 1;
            const s_is_possessive = s_index < value.len and
                (value[s_index] == 's' or value[s_index] == 'S') and
                (after_s >= value.len or !std.ascii.isAlphanumeric(value[after_s]));
            if (s_is_possessive) {
                i = s_index; // consume the apostrophe and the trailing s
                continue;
            }
        }
        const lc = std.ascii.toLower(c);
        if (std.ascii.isAlphanumeric(lc)) {
            if (pending_sep and wrote) try out.append(a, '_');
            try out.append(a, lc);
            wrote = true;
            pending_sep = false;
        } else if (wrote) {
            pending_sep = true;
        }
        if (apostrophe_len == 3) i += 2;
    }
}

// --- JSON writing -----------------------------------------------------------

fn appendInt(allocator: std.mem.Allocator, out: *std.ArrayListUnmanaged(u8), n: u64) !void {
    var buf: [20]u8 = undefined;
    try out.appendSlice(allocator, std.fmt.bufPrint(&buf, "{d}", .{n}) catch unreachable);
}

fn appendFloat(allocator: std.mem.Allocator, out: *std.ArrayListUnmanaged(u8), f: f64) !void {
    var buf: [64]u8 = undefined;
    try out.appendSlice(allocator, std.fmt.bufPrint(&buf, "{d}", .{f}) catch unreachable);
}

fn writeJsonString(allocator: std.mem.Allocator, out: *std.ArrayListUnmanaged(u8), s: []const u8) !void {
    try out.append(allocator, '"');
    for (s) |c| {
        switch (c) {
            '"' => try out.appendSlice(allocator, "\\\""),
            '\\' => try out.appendSlice(allocator, "\\\\"),
            '\n' => try out.appendSlice(allocator, "\\n"),
            '\r' => try out.appendSlice(allocator, "\\r"),
            '\t' => try out.appendSlice(allocator, "\\t"),
            else => {
                if (c < 0x20) {
                    var buf: [8]u8 = undefined;
                    try out.appendSlice(allocator, std.fmt.bufPrint(&buf, "\\u{x:0>4}", .{c}) catch unreachable);
                } else {
                    try out.append(allocator, c);
                }
            },
        }
    }
    try out.append(allocator, '"');
}

// --- Extraction parsing -----------------------------------------------------

/// Parsed entities from an extraction artifact, owning their backing memory.
/// Reads a text field's value from a matcher record, or null. Used to follow a
/// candidate entity's `merged_into` redirect and canonical fields.
fn recordTextField(record: matcher.Record, name: []const u8) ?[]const u8 {
    for (record.fields) |field| {
        if (!std.mem.eql(u8, field.name, name)) continue;
        return switch (field.value) {
            .text => |t| if (t.len > 0) t else null,
            else => null,
        };
    }
    return null;
}

pub const ParsedEntities = struct {
    arena: std.heap.ArenaAllocator,
    /// Mutable so the resolution stage can backfill name embeddings in place.
    entities: []ExtractedEntity,

    pub fn deinit(self: *ParsedEntities) void {
        self.arena.deinit();
        self.* = undefined;
    }
};

/// A human curation override for one mention: forces its decision and canonical
/// endpoint regardless of what the scorer would pick. The strings are borrowed
/// for the duration of the stage run (the stage copies them into the resolution
/// arena).
pub const Override = struct {
    decision: Decision,
    table: []const u8,
    key: []const u8,
};

/// Supplies curation overrides keyed by a mention's `local_id` within the
/// document being resolved. A function-pointer seam keeps the resolver library
/// decoupled from the override store; the storage layer constructs one per
/// document from recorded review decisions.
pub const OverrideProvider = struct {
    ptr: *anyopaque,
    override_for: *const fn (ptr: *anyopaque, local_id: []const u8) ?Override,

    pub fn overrideFor(self: OverrideProvider, local_id: []const u8) ?Override {
        return self.override_for(self.ptr, local_id);
    }
};

/// Computes a name embedding for a mention on demand, so ANN/cosine blocking has
/// a query vector even when the extraction artifact carries none. A function-
/// pointer seam keeps the resolver library decoupled from the storage embedder;
/// the returned vector must be owned by `alloc` (the parse arena) so it lives as
/// long as the mention. Returns null to leave the mention un-embedded.
pub const MentionEmbedder = struct {
    ptr: *anyopaque,
    embed_fn: *const fn (ptr: *anyopaque, alloc: std.mem.Allocator, text: []const u8) anyerror!?[]const f32,
    embed_batch_fn: ?*const fn (*anyopaque, std.mem.Allocator, []const []const u8) anyerror![]const ?[]const f32 = null,
    pub fn embedBatch(self: MentionEmbedder, a: std.mem.Allocator, texts: []const []const u8) ![]const ?[]const f32 {
        if (self.embed_batch_fn) |batch| return batch(self.ptr, a, texts);
        const vectors = try a.alloc(?[]const f32, texts.len);
        for (texts, vectors) |text, *vector| vector.* = self.embed(a, text) catch null;
        return vectors;
    }

    pub fn embed(self: MentionEmbedder, alloc: std.mem.Allocator, text: []const u8) anyerror!?[]const f32 {
        return self.embed_fn(self.ptr, alloc, text);
    }
};

/// Owns the parsed entities of a resolution artifact in an arena.
pub const ParsedResolution = struct {
    arena: std.heap.ArenaAllocator,
    config_generation: u64,
    namespace_curation_generation: u64 = 0,
    /// Base policy/source binding shared by every adjudication receipt. Kept
    /// outside Evidence so legacy strict evidence parsers remain compatible.
    adjudication_execution_hash: ?[]const u8 = null,
    /// Legacy fallback may prove a mention changed only when its surface form
    /// was explicitly recorded, rather than synthesized from a candidate name.
    has_surface_forms: bool = true,
    entities: []const ResolvedEntity,

    pub fn deinit(self: *ParsedResolution) void {
        self.arena.deinit();
        self.* = undefined;
    }
};

fn decisionFromTag(tag: []const u8) ?Decision {
    if (std.mem.eql(u8, tag, "match")) return .match;
    if (std.mem.eql(u8, tag, "review")) return .review;
    if (std.mem.eql(u8, tag, "new")) return .new;
    if (std.mem.eql(u8, tag, "suppressed")) return .suppressed;
    return null;
}

/// Parse a resolution artifact (the shape produced by `Resolution.toJson`) back
/// into resolved entities. The promoter reads this to upsert canonical entity
/// documents; carrying `label`/`canonical_name`/`surface_form` keeps it
/// self-contained.
pub fn parseResolution(gpa: std.mem.Allocator, json_bytes: []const u8) !ParsedResolution {
    var parsed = try std.json.parseFromSlice(std.json.Value, gpa, json_bytes, .{});
    defer parsed.deinit();
    if (parsed.value != .object) return error.InvalidResolution;
    const obj = parsed.value.object;

    var arena = std.heap.ArenaAllocator.init(gpa);
    errdefer arena.deinit();
    const a = arena.allocator();

    var config_generation: u64 = 0;
    if (obj.get("config_generation")) |v| {
        if (v == .integer and v.integer >= 0) config_generation = @intCast(v.integer);
    }

    const entities_v = obj.get("entities") orelse return error.InvalidResolution;
    if (entities_v != .array) return error.InvalidResolution;

    const out = try a.alloc(ResolvedEntity, entities_v.array.items.len);
    var has_surface_forms = true;
    for (entities_v.array.items, 0..) |ev, i| {
        if (ev != .object) return error.InvalidResolution;
        const o = ev.object;
        const ref = o.get("doc_ref") orelse return error.InvalidResolution;
        if (ref != .object) return error.InvalidResolution;
        const decision_tag = jsonString(o.get("decision") orelse return error.InvalidResolution) orelse return error.InvalidResolution;
        has_surface_forms = has_surface_forms and if (o.get("surface_form")) |value| value == .string else false;
        const canonical_name = if (o.get("canonical_name")) |v| try a.dupe(u8, jsonString(v) orelse "") else "";
        const surface_form = if (o.get("surface_form")) |v|
            try a.dupe(u8, jsonString(v) orelse "")
        else if (canonical_name.len > 0)
            try a.dupe(u8, canonical_name)
        else
            "";
        out[i] = .{
            .local_id = try a.dupe(u8, jsonString(o.get("local_id") orelse return error.InvalidResolution) orelse return error.InvalidResolution),
            .doc_ref = .{
                .table = try a.dupe(u8, jsonString(ref.object.get("table") orelse return error.InvalidResolution) orelse return error.InvalidResolution),
                .key = try a.dupe(u8, jsonString(ref.object.get("key") orelse return error.InvalidResolution) orelse return error.InvalidResolution),
                .storage_table = if (ref.object.get("storage_table")) |v| try a.dupe(u8, jsonString(v) orelse return error.InvalidResolution) else null,
            },
            .confidence = switch (o.get("confidence") orelse std.json.Value{ .float = 0 }) {
                .float => |f| f,
                .integer => |n| @floatFromInt(n),
                else => 0,
            },
            .alternatives = if (o.get("alternatives")) |v| try std.json.parseFromValueLeaky([]const DocRef, a, v, .{ .allocate = .alloc_always }) else &.{},
            .decision = decisionFromTag(decision_tag) orelse return error.InvalidResolution,
            .label = if (o.get("label")) |v| try a.dupe(u8, jsonString(v) orelse "") else "",
            .canonical_name = canonical_name,
            .surface_form = surface_form,
            .redirected_from = if (o.get("redirected_from")) |v| try a.dupe(u8, jsonString(v) orelse return error.InvalidResolution) else null,
            .rendered_key = if (o.get("rendered_key")) |v| try a.dupe(u8, jsonString(v) orelse return error.InvalidResolution) else "",
            .suppression_reason = if (o.get("suppression_reason")) |v| std.meta.stringToEnum(curation.Reason, jsonString(v) orelse return error.InvalidResolution) orelse return error.InvalidResolution else null,
            .identity_restored = if (o.get("identity_restored")) |v| v == .bool and v.bool else false,
            .adjudication = if (o.get("adjudication")) |value| try std.json.parseFromSliceLeaky(adjudication.Evidence, a, try std.json.Stringify.valueAlloc(a, value, .{}), .{ .allocate = .alloc_always }) else null,
        };
    }
    const namespace_generation = obj.get("namespace_curation_generation");
    const binding: ?[]const u8 = if (obj.get("adjudication_execution_hash")) |value| blk: {
        if (value != .string or value.string.len != 64) return error.InvalidResolution;
        for (value.string) |c| if (!std.ascii.isDigit(c) and (c < 'a' or c > 'f')) return error.InvalidResolution;
        break :blk try a.dupe(u8, value.string);
    } else null;
    return .{ .arena = arena, .has_surface_forms = has_surface_forms, .adjudication_execution_hash = binding, .config_generation = config_generation, .namespace_curation_generation = if (namespace_generation) |value| if (value == .integer and value.integer >= 0) @intCast(value.integer) else return error.InvalidResolution else 0, .entities = out };
}

/// Parse the `entities` array of an extraction artifact (the shape produced by
/// the extractor and documented in RESOLUTION.md / GRAPH.md). Relations are not
/// needed here -- they are consumed by the graph materializer, which reads the
/// extraction artifact plus this resolver's resolution artifact.
pub fn parseExtractionEntities(gpa: std.mem.Allocator, json_bytes: []const u8) !ParsedEntities {
    return try parseExtractionEntitiesWithResolutions(gpa, json_bytes, null);
}

/// `sibling_resolutions_json`, when provided, is a map of mention local id to
/// `{"key": <canonical doc key>, "table": ...}` — the same shape the graph
/// materializer injects into an artifact as `_entities`. Event identity then
/// composes from the participants' CANONICAL keys instead of their raw
/// mention text, so a matcher-scorer merge ("A. Lovelace" into
/// entity/ada_lovelace) re-keys the events it participates in rather than
/// leaving them pinned to the stale surface-form slug.
pub fn parseExtractionEntitiesWithResolutions(
    gpa: std.mem.Allocator,
    json_bytes: []const u8,
    sibling_resolutions_json: ?[]const u8,
) !ParsedEntities {
    var parsed = try std.json.parseFromSlice(std.json.Value, gpa, json_bytes, .{});
    defer parsed.deinit();
    if (parsed.value != .object) return error.InvalidExtraction;

    var arena = std.heap.ArenaAllocator.init(gpa);
    errdefer arena.deinit();
    const a = arena.allocator();

    if (isDedicatedMentionArtifact(parsed.value.object)) {
        const out = try a.alloc(ExtractedEntity, 1);
        out[0] = try parseExtractedEntityObject(a, parsed.value.object, null);
        return .{ .arena = arena, .entities = out };
    }

    const entities_v = parsed.value.object.get("entities") orelse return error.InvalidExtraction;
    if (entities_v != .array) return error.InvalidExtraction;

    const out = try a.alloc(ExtractedEntity, entities_v.array.items.len);
    for (entities_v.array.items, 0..) |ev, i| {
        if (ev != .object) return error.InvalidExtraction;
        out[i] = try parseExtractedEntityObject(a, ev.object, i);
    }
    // An explicit sibling map wins; an artifact that already carries an
    // injected `_entities` map (the materializer's convention) composes from
    // it the same way. Malformed resolutions degrade to raw mention text.
    const resolutions: ?std.json.Value = blk: {
        if (sibling_resolutions_json) |raw| {
            const value = std.json.parseFromSliceLeaky(std.json.Value, a, raw, .{}) catch break :blk null;
            if (value == .object) break :blk value;
            break :blk null;
        }
        break :blk parsed.value.object.get("_entities");
    };
    try computeEventIdentities(a, parsed.value.object, resolutions, out);
    return .{ .arena = arena, .entities = out };
}

/// Compositional event identity (see ExtractedEntity.event_identity): for
/// every mention, gather the OTHER mentions it is related to through the
/// artifact's `relations`, keep the non-"event" ones (an event related to
/// other events would otherwise fold their unstable sentence texts into its
/// own identity), and join their sorted slugs with the mention's asserted
/// predicate (or its text when no predicate was asserted). Two differently
/// worded event sentences with the same participants and predicate then mint
/// the same canonical key, which is what lets `participates_in` mass
/// accumulate on shared event nodes across documents. A participant covered
/// by `resolutions` (the `_entities` map shape) contributes its canonical
/// key's final path segment instead of its raw text, so entity merges re-key
/// the events they touch (see canonicalParticipantSegment). Endpoints are
/// matched the way the graph materializer matches them: local-id strings,
/// `{entity_id|id|local_id}` objects, or positional `{entity_index}` objects.
fn computeEventIdentities(a: std.mem.Allocator, root: std.json.ObjectMap, resolutions: ?std.json.Value, out: []ExtractedEntity) !void {
    if (out.len == 0) return;
    const relations_v = root.get("relations") orelse return;
    if (relations_v != .array) return;

    var related = try a.alloc(std.ArrayListUnmanaged(usize), out.len);
    for (related) |*list| list.* = .empty;

    for (relations_v.array.items) |rv| {
        if (rv != .object) continue;
        const source = resolveRelationEndpointIndex(rv.object.get("source"), out) orelse continue;
        const target = resolveRelationEndpointIndex(rv.object.get("target"), out) orelse continue;
        if (source == target) continue;
        try related[source].append(a, target);
        try related[target].append(a, source);
    }

    for (out, 0..) |*entity, i| {
        var slugs = std.ArrayListUnmanaged([]const u8).empty;
        for (related[i].items) |other| {
            if (std.ascii.eqlIgnoreCase(out[other].label, "event")) continue;
            var slug = std.ArrayListUnmanaged(u8).empty;
            // Prefer the participant's canonical key from the resolution
            // map: its final path segment IS the slug the entity key
            // template minted (`entity/{{ slug _entity.text }}` and
            // friends), so pre- and post-resolution identities agree until
            // a merge actually moves the mention — and then the event
            // re-keys with the survivor instead of staying pinned to the
            // stale surface-form slug.
            if (canonicalParticipantSegment(resolutions, out[other].local_id)) |segment| {
                try appendSlug(a, &slug, segment);
            } else {
                try appendSlug(a, &slug, out[other].text);
            }
            if (slug.items.len == 0) continue;
            try slugs.append(a, try slug.toOwnedSlice(a));
        }
        std.mem.sort([]const u8, slugs.items, {}, struct {
            fn lessThan(_: void, lhs: []const u8, rhs: []const u8) bool {
                return std.mem.order(u8, lhs, rhs) == .lt;
            }
        }.lessThan);

        // The composite identity requires at least one non-event
        // participant. A predicate alone is NOT identifying — "|meet" would
        // merge every participant-less meeting in the corpus into one node
        // (the event-event pass, whose related mentions are all events,
        // would produce exactly that). Without participants the identity
        // stays empty and `_entity.event_identity` degrades to the raw
        // sentence text — uniformly, whether the artifact carried an empty
        // relations array or none at all.
        if (slugs.items.len == 0) continue;

        var identity = std.ArrayListUnmanaged(u8).empty;
        var previous: ?[]const u8 = null;
        for (slugs.items) |slug| {
            if (previous) |seen| if (std.mem.eql(u8, seen, slug)) continue;
            if (identity.items.len > 0) try identity.append(a, ',');
            try identity.appendSlice(a, slug);
            previous = slug;
        }
        try identity.append(a, '|');
        if (entity.predicate.len > 0) {
            try appendSlug(a, &identity, entity.predicate);
        } else {
            try identity.appendSlice(a, entity.text);
        }
        entity.event_identity = try identity.toOwnedSlice(a);
    }
}

/// The canonical-key path segment an event identity composes for a resolved
/// participant: the substring after the key's last '/'. Null when the
/// resolution map is absent, does not cover the mention, or carries no key —
/// the caller then falls back to the raw mention text.
fn canonicalParticipantSegment(resolutions: ?std.json.Value, local_id: []const u8) ?[]const u8 {
    const res = resolutions orelse return null;
    if (res != .object) return null;
    const entry = res.object.get(local_id) orelse return null;
    if (entry != .object) return null;
    const key = entry.object.get("key") orelse return null;
    if (key != .string or key.string.len == 0) return null;
    const segment = if (std.mem.lastIndexOfScalar(u8, key.string, '/')) |idx|
        key.string[idx + 1 ..]
    else
        key.string;
    return if (segment.len > 0) segment else null;
}

fn resolveRelationEndpointIndex(value: ?std.json.Value, out: []ExtractedEntity) ?usize {
    const endpoint = value orelse return null;
    switch (endpoint) {
        .string => |id| return mentionIndexForLocalId(out, id),
        .object => |o| {
            if (o.get("entity_index")) |index_value| {
                if (index_value == .integer and index_value.integer >= 0 and index_value.integer < out.len)
                    return @intCast(index_value.integer);
                return null;
            }
            const id = jsonString(o.get("entity_id") orelse o.get("id") orelse o.get("local_id") orelse return null) orelse return null;
            return mentionIndexForLocalId(out, id);
        },
        else => return null,
    }
}

fn mentionIndexForLocalId(out: []ExtractedEntity, id: []const u8) ?usize {
    for (out, 0..) |entity, i| {
        if (std.mem.eql(u8, entity.local_id, id)) return i;
    }
    return null;
}

fn isDedicatedMentionArtifact(obj: std.json.ObjectMap) bool {
    const schema = jsonString(obj.get("_schema") orelse return false) orelse return false;
    return std.mem.eql(u8, schema, "antfly.entity_mention.v1");
}

fn parseExtractedEntityObject(a: std.mem.Allocator, o: std.json.ObjectMap, array_index: ?usize) !ExtractedEntity {
    // Extractor payloads whose entities carry no local id (GLiNER2.5's
    // boundary responses reference entities positionally, via each relation's
    // `entity_index`) resolve under their decimal array position, the same
    // identity the graph materializer derives for `entity_index` endpoints.
    const local_id = if (o.get("id") orelse o.get("local_id")) |id_value|
        try a.dupe(u8, jsonString(id_value) orelse return error.InvalidExtraction)
    else if (array_index) |index|
        try std.fmt.allocPrint(a, "{d}", .{index})
    else
        return error.InvalidExtraction;
    return .{
        .local_id = local_id,
        .label = try a.dupe(u8, jsonString(o.get("label") orelse return error.InvalidExtraction) orelse return error.InvalidExtraction),
        .text = try a.dupe(u8, jsonString(o.get("text") orelse return error.InvalidExtraction) orelse return error.InvalidExtraction),
        .embedding = try parseEmbedding(a, o.get("embedding")),
        .description = if (o.get("description")) |v| if (jsonString(v)) |text| try a.dupe(u8, text) else null else null,
        .description_embedding = try parseEmbedding(a, o.get("description_embedding")),
        // "score" is the GLiNER extractor's spelling of the same measure.
        .confidence = switch (o.get("confidence") orelse o.get("score") orelse std.json.Value{ .float = 1.0 }) {
            .float => |f| f,
            .integer => |n| @floatFromInt(n),
            else => 1.0,
        },
        .predicate = if (o.get("predicate")) |p| try a.dupe(u8, jsonString(p) orelse "") else "",
    };
}

// --- Resolution replay stage ------------------------------------------------

/// Storage seam for the resolution stage. The DB adapter implements this over
/// the shard's primary store (artifact get/put/delete); tests use an in-memory
/// map. Kept as a vtable so the stage logic stays pure and unit-testable.
pub const ArtifactStore = struct {
    ptr: *anyopaque,
    vtable: *const VTable,

    pub const VTable = struct {
        /// Returns owned bytes (caller frees with the passed allocator) or null.
        get: *const fn (ptr: *anyopaque, allocator: std.mem.Allocator, key: []const u8) anyerror!?[]u8,
        put: *const fn (ptr: *anyopaque, key: []const u8, value: []const u8) anyerror!void,
        delete: *const fn (ptr: *anyopaque, key: []const u8) anyerror!void,
        /// Optional range scan over `[lower, upper)` for prefix candidate
        /// blocking; `consume` borrows the key/value for the call. Null means
        /// the store does not support scanning (blocking yields no candidates).
        scan_prefix: ?*const fn (
            ptr: *anyopaque,
            lower: []const u8,
            upper: []const u8,
            ctx: *anyopaque,
            consume: *const fn (ctx: *anyopaque, key: []const u8, value: []const u8) anyerror!void,
        ) anyerror!void = null,
        /// Optional physical-row decoder supplied by the storage integration.
        /// Keeping this at the seam lets candidate scans pin the row's exact
        /// immutable schema epoch without teaching the resolver about formats.
        materialize_row: ?*const fn (
            ptr: *anyopaque,
            allocator: std.mem.Allocator,
            key: []const u8,
            value: []const u8,
        ) anyerror![]u8 = null,
    };

    pub fn get(self: ArtifactStore, allocator: std.mem.Allocator, key: []const u8) anyerror!?[]u8 {
        return self.vtable.get(self.ptr, allocator, key);
    }
    pub fn put(self: ArtifactStore, key: []const u8, value: []const u8) anyerror!void {
        return self.vtable.put(self.ptr, key, value);
    }
    pub fn delete(self: ArtifactStore, key: []const u8) anyerror!void {
        return self.vtable.delete(self.ptr, key);
    }
    pub fn scanPrefix(
        self: ArtifactStore,
        lower: []const u8,
        upper: []const u8,
        ctx: *anyopaque,
        consume: *const fn (ctx: *anyopaque, key: []const u8, value: []const u8) anyerror!void,
    ) anyerror!void {
        const f = self.vtable.scan_prefix orelse return error.ScanUnsupported;
        return f(self.ptr, lower, upper, ctx, consume);
    }
    pub fn materializeRow(
        self: ArtifactStore,
        allocator: std.mem.Allocator,
        key: []const u8,
        value: []const u8,
    ) anyerror![]u8 {
        const f = self.vtable.materialize_row orelse return allocator.dupe(u8, value);
        return f(self.ptr, allocator, key, value);
    }
};

/// Blocking seam: fetch the ~k candidate entities to score a mention against.
/// The DB adapter implements this over the entity table's indexes
/// (ann/exact/prefix); a null provider means deterministic minting only.
pub const CandidateProvider = struct {
    ptr: *anyopaque,
    vtable: *const VTable,

    pub const VTable = struct {
        /// Optional work-unit bulk path. Candidate lists borrow the caller's
        /// scratch allocator and retain one list per input mention.
        candidates_for_batch: ?*const fn (*anyopaque, std.mem.Allocator, []const ExtractedEntity, [][]const Candidate) anyerror!void = null,
        /// Append candidates for `entity` into `out`, allocating any candidate
        /// memory with `allocator` (valid until the stage finishes one mention).
        candidates_for: *const fn (
            ptr: *anyopaque,
            allocator: std.mem.Allocator,
            entity: ExtractedEntity,
            out: *std.ArrayListUnmanaged(Candidate),
        ) anyerror!void,
    };

    pub fn candidatesForBatch(self: CandidateProvider, alloc: std.mem.Allocator, entities: []const ExtractedEntity, lists: [][]const Candidate) !void {
        if (self.vtable.candidates_for_batch) |f| return f(self.ptr, alloc, entities, lists);
        for (entities, lists) |entity, *list| {
            var candidates = std.ArrayListUnmanaged(Candidate).empty;
            try self.candidatesFor(alloc, entity, &candidates);
            list.* = candidates.items;
        }
    }

    pub fn candidatesFor(
        self: CandidateProvider,
        allocator: std.mem.Allocator,
        entity: ExtractedEntity,
        out: *std.ArrayListUnmanaged(Candidate),
    ) anyerror!void {
        return self.vtable.candidates_for(self.ptr, allocator, entity, out);
    }
};

pub const RunResult = enum {
    /// Resolution artifact was (re)written.
    written,
    /// Recomputed bytes matched the stored artifact; nothing written (the
    /// enrichment-style skip that keeps replay idempotent and cheap).
    unchanged,
    /// Source extraction artifact is gone; the stale resolution artifact was
    /// deleted.
    cleared,
    /// Source extraction artifact is gone and there was nothing to clear.
    source_missing,
};

/// Dependency records live inside the resolution artifact, so the existing
/// atomic artifact/replay commit, deletion and portable backup own them too.
/// Unknown versions and damaged cache data are discarded, never decisions.
pub const WorkRetention = enum { none, embeddings, full };

pub const WorkCache = struct {
    version: u32 = 1,
    promotion_enabled: ?bool = null,
    mentions: []const MentionWork,

    const Use = struct { candidate: usize, features: ?[]const matcher.Feature = null };
    const Mention = struct {
        local_id: []const u8,
        embedding_input: [32]u8,
        embedding_dependency: ?[32]u8 = null,
        embedding: ?[]const f32 = null,
        embedding_key: ?[32]u8 = null,
        candidate_dependency: ?[32]u8 = null,
        candidates: []const Use,
    };
    const Wire = struct {
        version: u32,
        promotion_enabled: ?bool = null,
        mentions: []const Mention,
        candidates: []const Candidate = &.{},
    };

    fn toJson(self: WorkCache, gpa: std.mem.Allocator) ![]u8 {
        var arena = std.heap.ArenaAllocator.init(gpa);
        defer arena.deinit();
        const a = arena.allocator();
        var pool: std.ArrayListUnmanaged(Candidate) = .empty;
        var indices: std.AutoHashMapUnmanaged([32]u8, usize) = .empty;
        const RecordIdentity = struct { fields: usize, len: usize, survivor_fields: usize, survivor_len: usize, endpoint: [32]u8 };
        var digests: std.AutoHashMapUnmanaged(RecordIdentity, [32]u8) = .empty;
        const mentions = try a.alloc(Mention, self.mentions.len);
        for (self.mentions, mentions) |entry, *mention| {
            const uses = try a.alloc(Use, entry.candidates.len);
            for (entry.candidates, uses) |candidate, *use| {
                var row = candidate;
                row.features = null;
                const fields = try a.dupe(matcher.Field, row.record.fields);
                for (fields) |*field| {
                    if (field.value != .vector) continue;
                    var referenced = entry.candidate_dependency == null;
                    for (row.vector_refs) |ref| if (std.mem.eql(u8, ref.field, field.name)) {
                        referenced = true;
                        break;
                    };
                    if (referenced) field.value = .none;
                }
                row.record = .{ .fields = fields };
                if (row.resolved_record) |record| {
                    const survivor_fields = try a.dupe(matcher.Field, record.fields);
                    for (survivor_fields) |*field| if (field.value == .vector) {
                        field.value = .none;
                    };
                    row.resolved_record = .{ .fields = survivor_fields };
                }
                const identity: RecordIdentity = .{
                    .fields = @intFromPtr(candidate.record.fields.ptr),
                    .len = candidate.record.fields.len,
                    .survivor_fields = if (row.resolved_record) |record| @intFromPtr(record.fields.ptr) else 0,
                    .survivor_len = if (row.resolved_record) |record| record.fields.len else 0,
                    .endpoint = try fingerprint(a, .{ row.doc_ref, row.label, row.resolved_doc_ref }),
                };
                const memo = try digests.getOrPut(a, identity);
                if (!memo.found_existing) memo.value_ptr.* = try fingerprint(a, row);
                const slot = try indices.getOrPut(a, memo.value_ptr.*);
                if (!slot.found_existing) {
                    slot.value_ptr.* = pool.items.len;
                    try pool.append(a, row);
                }
                use.* = .{ .candidate = slot.value_ptr.*, .features = candidate.features };
            }
            mention.* = .{ .local_id = entry.local_id, .embedding_input = entry.embedding_input, .embedding_dependency = entry.embedding_dependency, .embedding = if (entry.embedding_key == null) entry.embedding else null, .embedding_key = entry.embedding_key, .candidate_dependency = entry.candidate_dependency, .candidates = uses };
        }
        // Large canonical vectors are stored once per work unit, not once per
        // mention/candidate pair. Each pair retains just its comparison features.
        const raw = try std.json.Stringify.valueAlloc(a, Wire{ .version = self.version, .promotion_enabled = self.promotion_enabled, .mentions = mentions, .candidates = pool.items }, .{});
        var compact = try std.json.parseFromSliceLeaky(std.json.Value, a, raw, .{});
        try transformVectors(a, &compact, true);
        return try std.json.Stringify.valueAlloc(gpa, compact, .{});
    }

    fn transformVectors(a: std.mem.Allocator, value: *std.json.Value, pack: bool) !void {
        switch (value.*) {
            .object => |*object| {
                var it = object.iterator();
                while (it.next()) |entry| {
                    const is_vector = std.mem.eql(u8, entry.key_ptr.*, "vector") or std.mem.eql(u8, entry.key_ptr.*, "embedding");
                    const v = entry.value_ptr;
                    if (pack and is_vector and v.* == .array) {
                        const bytes = try a.alloc(u8, try std.math.mul(usize, v.array.items.len, 4));
                        for (v.array.items, 0..) |item, i| {
                            const n: f32 = switch (item) {
                                .float => |f| @floatCast(f),
                                .integer => |n| @floatFromInt(n),
                                else => return error.InvalidResolutionCache,
                            };
                            std.mem.writeInt(u32, bytes[i * 4 ..][0..4], @bitCast(n), .little);
                        }
                        const codec = std.base64.standard.Encoder;
                        const encoded = try a.alloc(u8, 6 + codec.calcSize(bytes.len));
                        @memcpy(encoded[0..6], "f32le:");
                        _ = codec.encode(encoded[6..], bytes);
                        v.* = .{ .string = encoded };
                    } else if (!pack and is_vector and v.* == .string) {
                        if (!std.mem.startsWith(u8, v.string, "f32le:")) return error.InvalidResolutionCache;
                        const codec = std.base64.standard.Decoder;
                        const bytes = try a.alloc(u8, try codec.calcSizeForSlice(v.string[6..]));
                        try codec.decode(bytes, v.string[6..]);
                        if (bytes.len % 4 != 0) return error.InvalidResolutionCache;
                        var items: std.array_list.Managed(std.json.Value) = .init(a);
                        for (0..bytes.len / 4) |i| {
                            const n: f32 = @bitCast(std.mem.readInt(u32, bytes[i * 4 ..][0..4], .little));
                            if (!std.math.isFinite(n)) return error.InvalidResolutionCache;
                            try items.append(.{ .float = n });
                        }
                        v.* = .{ .array = items };
                    } else try transformVectors(a, v, pack);
                }
            },
            .array => |*items| for (items.items) |*item| {
                try transformVectors(a, item, pack);
            },
            else => {},
        }
    }

    fn parseValue(a: std.mem.Allocator, value: std.json.Value) !?WorkCache {
        var expanded = value;
        try transformVectors(a, &expanded, false);
        const wire = try std.json.parseFromValueLeaky(Wire, a, expanded, .{ .ignore_unknown_fields = true });
        if (wire.version != 1) return null;
        const mentions = try a.alloc(MentionWork, wire.mentions.len);
        for (wire.mentions, mentions) |entry, *mention| {
            const candidates = try a.alloc(Candidate, entry.candidates.len);
            for (entry.candidates, candidates) |use, *candidate| {
                if (use.candidate >= wire.candidates.len) return error.InvalidResolutionCache;
                candidate.* = wire.candidates[use.candidate];
                candidate.features = use.features;
            }
            mention.* = .{ .local_id = entry.local_id, .embedding_input = entry.embedding_input, .embedding_dependency = entry.embedding_dependency, .embedding = entry.embedding, .embedding_key = entry.embedding_key, .candidate_dependency = entry.candidate_dependency, .candidates = candidates };
        }
        return .{ .version = wire.version, .promotion_enabled = wire.promotion_enabled, .mentions = mentions };
    }
};

pub const MentionWork = struct {
    local_id: []const u8,
    embedding_input: [32]u8,
    embedding_dependency: ?[32]u8 = null,
    embedding: ?[]const f32 = null,
    embedding_key: ?[32]u8 = null,
    candidate_dependency: ?[32]u8 = null,
    candidates: []const Candidate = &.{},
};

pub const WorkStats = struct {
    embeddings: usize = 0,
    reused_embeddings: usize = 0,
    candidate_mentions: usize = 0,
    reused_candidate_mentions: usize = 0,
    features: matcher.FeatureStats = .{},
};

pub fn fingerprint(alloc: std.mem.Allocator, value: anytype) ![32]u8 {
    _ = alloc;
    var buffer: [1024]u8 = undefined;
    var writer: std.Io.Writer.Hashing(@import("antfly_hash").Sha256) = .init(&buffer);
    try std.json.Stringify.value(value, .{}, &writer.writer);
    try writer.writer.flush();
    var digest: [32]u8 = undefined;
    writer.hasher.final(&digest);
    return digest;
}

fn sameDependency(left: ?[32]u8, right: ?[32]u8) bool {
    return left != null and right != null and std.mem.eql(u8, &left.?, &right.?);
}

test "candidate vector fields transfer exact slice ownership and unwind allocation failures" {
    const Exercise = struct {
        fn run(alloc: std.mem.Allocator) !void {
            var resolver = try Resolver.parse(alloc,
                \\{"table":"entities","key_template":"entity/id","scorer":{"comparisons":[
                \\{"name":"first","left":"name_embedding","right":"name_embedding","levels":[{"when":"cosine > 0.9","weight":1}]},
                \\{"name":"duplicate","left":"name_embedding","right":"name_embedding","levels":[{"when":"cosine > 0.9","weight":1}]},
                \\{"name":"second","left":"name_embedding","right":"alias_embedding","levels":[{"when":"cosine > 0.9","weight":1}]},
                \\{"name":"text","left":"text","right":"canonical_name","levels":[{"when":"exact == 1","weight":1}]}]}}
            );
            defer resolver.deinit();
            const fields = try resolver.candidateVectorFields(alloc);
            defer alloc.free(fields);
            try testing.expectEqual(@as(usize, 2), fields.len);
            try testing.expectEqualStrings("name_embedding", fields[0]);
            try testing.expectEqualStrings("alias_embedding", fields[1]);
        }
    };
    try testing.checkAllAllocationFailures(testing.allocator, Exercise.run, .{});
}

fn rankedAlternatives(a: std.mem.Allocator, scratch: std.mem.Allocator, candidates: []const Candidate, scores: []const f64, best: f64, margin: f64) ![]const DocRef {
    const Ranked = struct {
        ref: DocRef,
        score: f64,

        fn order(l: @This(), r: @This()) std.math.Order {
            const table = std.mem.order(u8, l.ref.table, r.ref.table);
            return if (table == .eq) std.mem.order(u8, l.ref.key, r.ref.key) else table;
        }
        fn byRef(_: void, l: @This(), r: @This()) bool {
            return l.order(r) == .lt;
        }
        fn byScore(_: void, l: @This(), r: @This()) bool {
            return if (l.score == r.score) l.order(r) == .lt else l.score > r.score;
        }
    };
    var ranked: std.ArrayList(Ranked) = .empty;
    defer ranked.deinit(scratch);
    for (scores, candidates) |score, cand| {
        if (!(score >= 0 and best - score <= margin)) continue;
        try ranked.append(scratch, .{ .ref = cand.resolved_doc_ref orelse cand.doc_ref, .score = score });
    }
    // Collapse aliases at their strongest score before ranking survivors.
    std.mem.sort(Ranked, ranked.items, {}, Ranked.byRef);
    var n: usize = 0;
    for (ranked.items) |item| {
        if (n > 0 and ranked.items[n - 1].order(item) == .eq) {
            ranked.items[n - 1].score = @max(ranked.items[n - 1].score, item.score);
        } else {
            ranked.items[n] = item;
            n += 1;
        }
    }
    if (n < 2) return &.{};
    std.mem.sort(Ranked, ranked.items[0..n], {}, Ranked.byScore);
    const result = try a.alloc(DocRef, n);
    for (result, ranked.items[0..n]) |*dst, item| dst.* = .{ .table = try a.dupe(u8, item.ref.table), .key = try a.dupe(u8, item.ref.key) };
    return result;
}

fn candidateBefore(left: Candidate, right: Candidate) bool {
    const table_order = std.mem.order(u8, left.doc_ref.table, right.doc_ref.table);
    return table_order == .lt or (table_order == .eq and std.mem.order(u8, left.doc_ref.key, right.doc_ref.key) == .lt);
}

fn fingerprintHex(a: std.mem.Allocator, value: anytype) ![]const u8 {
    const digest = try fingerprint(a, value);
    return std.fmt.allocPrint(a, "{x}", .{&digest});
}

fn cloneResolvedEntity(a: std.mem.Allocator, entity: ResolvedEntity) !ResolvedEntity {
    const raw = try std.json.Stringify.valueAlloc(a, entity, .{});
    return try std.json.parseFromSliceLeaky(ResolvedEntity, a, raw, .{ .allocate = .alloc_always });
}

fn mentionRecord(entity: ExtractedEntity, fields: *[6]matcher.Field) matcher.Record {
    fields.* = .{
        .{ .name = "label", .value = .{ .text = entity.label } },
        .{ .name = "text", .value = .{ .text = entity.text } },
        .{ .name = "canonical_text", .value = .{ .text = entity.text } },
        .{ .name = "name_embedding", .value = if (entity.embedding) |v| .{ .vector = v } else .none },
        .{ .name = "description", .value = if (entity.description) |v| .{ .text = v } else .none },
        .{ .name = "description_embedding", .value = if (entity.description_embedding) |v| .{ .vector = v } else .none },
    };
    return .{ .fields = fields };
}

const adjudication_test_config =
    \\{"decider":{"provider":"antfly","model":"fixture"},"template":"A: {{ m.text }} {{ m.description }} B: {{ c.canonical_name }} {{ c.description }}","question":{"type":"choice","name":"same","instructions":"Do these refer to the same entity?","choices":[{"value":"same"},{"value":"different"}]},"accept":{"choice":"same","min_probability":0.9},"reject":{"choice":"different","min_probability":0.9}}
;

test "description cosine uses explicit vectors and never hydrates from the name ANN space" {
    const a = testing.allocator;
    var resolver = try Resolver.parse(a,
        \\{"table":"entities","key_template":"concept/{{uslug _entity.text}}","scorer":{"comparisons":[{"name":"name","left":"m.name_embedding","right":"c.canonical_vector","levels":[{"when":"cosine > 0.9","weight":4},{"else":true,"weight":-4}]},{"name":"description","left":"m.description_embedding","right":"c.description_embedding","levels":[{"when":"cosine > 0.9","weight":4},{"else":true,"weight":0}]}],"decision":{"match":0.99,"review":0.6}}}
    );
    defer resolver.deinit();
    const fields = try resolver.candidateVectorFields(a);
    defer a.free(fields);
    try testing.expectEqual(@as(usize, 1), fields.len);
    try testing.expectEqualStrings("canonical_vector", fields[0]);
    const mention: ExtractedEntity = .{ .local_id = "e", .label = "concept", .text = "Antfly database", .embedding = &.{ 0, 1 }, .description_embedding = &.{ 1, 0 } };
    const candidate: Candidate = .{
        .doc_ref = .{ .table = "entities", .key = "concept/antfly" },
        .label = "concept",
        .record = .{ .fields = &.{
            .{ .name = "canonical_vector", .value = .{ .vector = &.{ 0, 1 } } },
            .{ .name = "description_embedding", .value = .{ .vector = &.{ 1, 0 } } },
        } },
    };
    var matched = try resolver.resolve(a, 1, &.{mention}, &.{&.{candidate}});
    defer matched.deinit();
    try testing.expectEqual(Decision.match, matched.entities[0].decision);
    var missing = mention;
    missing.description_embedding = null;
    var names_only = try resolver.resolve(a, 1, &.{missing}, &.{&.{candidate}});
    defer names_only.deinit();
    try testing.expectEqual(Decision.review, names_only.entities[0].decision);
}
const adjudication_test_response =
    \\{"model":"fixture@revision","answers":[{"name":"same","type":"choice","decision_method":"typed","choice":"same","probabilities":[{"value":"same","probability":0.97},{"value":"different","probability":0.03}]}],"usage":{"input_tokens":9,"output_tokens":0}}
;
const AdjudicationFixture = struct {
    calls: usize = 0,
    candidate_calls: usize = 0,
    fail: ?anyerror = null,
    response: []const u8 = adjudication_test_response,
    expected_input: ?[]const u8 = null,
    fn execute(ptr: *anyopaque, a: std.mem.Allocator, request: adjudication.Request) anyerror![]u8 {
        const self: *@This() = @ptrCast(@alignCast(ptr));
        self.calls += 1;
        if (self.expected_input) |expected| try testing.expectEqualStrings(expected, request.input);
        if (self.fail) |err| return err;
        return a.dupe(u8, self.response);
    }
    fn candidates(ptr: *anyopaque, a: std.mem.Allocator, _: ExtractedEntity, out: *std.ArrayListUnmanaged(Candidate)) anyerror!void {
        const self: *@This() = @ptrCast(@alignCast(ptr));
        self.candidate_calls += 1;
        try out.append(a, .{ .doc_ref = .{ .table = "entities", .key = "concept/antfly" }, .label = "concept", .record = .{ .fields = &.{ .{ .name = "canonical_name", .value = .{ .text = "Antfly" } }, .{ .name = "description", .value = .{ .text = "A database" } } } } });
    }
    fn provider(self: *@This()) CandidateProvider {
        return .{ .ptr = self, .vtable = &.{ .candidates_for = candidates } };
    }
    fn executor(self: *@This()) adjudication.Executor {
        return .{ .ptr = self, .execute = execute };
    }
};

test "REVIEW adjudication persists authoritative receipts without work caches" {
    const a = testing.allocator;
    var resolver = try Resolver.parse(a,
        \\{"table":"entities","key_template":"concept/{{ uslug _entity.text }}","scorer":{"comparisons":[],"combine":{"bias":1},"decision":{"match":0.95,"review":0.6}}}
    );
    defer resolver.deinit();
    const config = try adjudication.Config.parse(a, adjudication_test_config);
    defer config.deinit();
    var fixture: AdjudicationFixture = .{ .expected_input = "A: Antfly database An indexed store B: Antfly A database" };
    var map: MapStore = .{ .alloc = a };
    defer map.deinit();
    try map.store().put("source", "{\"entities\":[{\"id\":\"e\",\"label\":\"concept\",\"text\":\"Antfly database\",\"description\":\"An indexed store\"}]}");
    var stage: ResolutionStage = .{ .resolver = &resolver, .config_generation = 1, .adjudicate = config.value, .adjudicator = fixture.executor(), .work_retention = .none };
    try testing.expectEqual(RunResult.written, try stage.run(a, map.store(), fixture.provider(), "source", "resolution"));
    const bytes = (try map.store().get(a, "resolution")).?;
    defer a.free(bytes);
    try testing.expect(std.mem.indexOf(u8, bytes, "_resolution_work") == null);
    var result = try parseResolution(a, bytes);
    defer result.deinit();
    try testing.expectEqual(Decision.match, result.entities[0].decision);
    try testing.expectEqualStrings("concept/antfly", result.entities[0].doc_ref.key);
    try testing.expectEqual(adjudication.Status.accepted, result.entities[0].adjudication.?.status);
    try testing.expect(result.entities[0].confidence < 0.9); // preserve deterministic score
    // Reopen-equivalent: a new stage with no executor or candidate provider uses
    // only the durable artifact, even after destination state has changed.
    stage.adjudicator = null;
    try testing.expectEqual(RunResult.unchanged, try stage.run(a, map.store(), null, "source", "resolution"));
    try testing.expectEqual(@as(usize, 1), fixture.calls);
    try testing.expectEqual(@as(usize, 1), fixture.candidate_calls);
    // A deliberate generation change makes new evidence, and committed failure
    // is itself replay stable rather than a random identity flip on retry.
    stage.config_generation = 2;
    stage.adjudicator = fixture.executor();
    fixture.fail = error.Timeout;
    try testing.expectEqual(RunResult.written, try stage.run(a, map.store(), fixture.provider(), "source", "resolution"));
    try testing.expectEqual(RunResult.unchanged, try stage.run(a, map.store(), fixture.provider(), "source", "resolution"));
    try testing.expectEqual(@as(usize, 2), fixture.calls);
    const failed = (try map.store().get(a, "resolution")).?;
    defer a.free(failed);
    var failure = try parseResolution(a, failed);
    defer failure.deinit();
    try testing.expectEqual(Decision.review, failure.entities[0].decision);
    try testing.expectEqualStrings("Timeout", failure.entities[0].adjudication.?.failure.?);
    stage.config_generation += 1;
    stage.adjudicate.?.on_failure = .mint;
    try testing.expectEqual(RunResult.written, try stage.run(a, map.store(), fixture.provider(), "source", "resolution"));
    const minted = (try map.store().get(a, "resolution")).?;
    defer a.free(minted);
    var explicit_fallback = try parseResolution(a, minted);
    defer explicit_fallback.deinit();
    try testing.expectEqual(Decision.new, explicit_fallback.entities[0].decision);
    try testing.expectEqual(adjudication.Status.budget_exhausted, explicit_fallback.entities[0].adjudication.?.status);
}

test "REVIEW batched partial results survive replay and revision changes exclude credential rotation" {
    const a = testing.allocator;
    var resolver = try Resolver.parse(a,
        \\{"table":"entities","key_template":"concept/{{ uslug _entity.text }}","scorer":{"comparisons":[],"combine":{"bias":1},"decision":{"match":0.95,"review":0.6}}}
    );
    defer resolver.deinit();
    var config = try adjudication.Config.parse(a, adjudication_test_config);
    defer config.deinit();
    try config.value.decider.object.put(config.arena.allocator(), "decision_method", .{ .string = "generated" });
    const F = struct {
        base: AdjudicationFixture = .{},
        calls: usize = 0,
        revision: u8 = 1,
        fn single(_: *anyopaque, _: std.mem.Allocator, _: adjudication.Request) anyerror![]u8 {
            return error.UnexpectedSerialInvocation;
        }
        fn batch(ptr: *anyopaque, alloc: std.mem.Allocator, requests: []const adjudication.Request) anyerror![]adjudication.Result {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.calls += 1;
            try testing.expectEqual(@as(usize, 2), requests.len);
            const out = try alloc.alloc(adjudication.Result, 2);
            out[0] = .{ .value = try std.mem.replaceOwned(u8, alloc, adjudication_test_response, "\"decision_method\":\"typed\"", "\"decision_method\":\"generated\",\"probability_source\":\"token_logprobs\",\"raw_structured_answer\":\"same\"") };
            out[1] = .{ .failure = "Timeout" };
            return out;
        }
        fn modelRevision(ptr: *anyopaque, _: std.mem.Allocator, _: []const u8, _: u32) anyerror!?[32]u8 {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            return @as([32]u8, @splat(self.revision));
        }
    };
    var f: F = .{};
    var map: MapStore = .{ .alloc = a };
    defer map.deinit();
    try map.store().put("source", "{\"entities\":[{\"id\":\"a\",\"label\":\"concept\",\"text\":\"Antfly database\"},{\"id\":\"b\",\"label\":\"concept\",\"text\":\"Antfly store\"}]}");
    var stage: ResolutionStage = .{ .resolver = &resolver, .config_generation = 1, .adjudicate = config.value, .adjudicator = .{ .ptr = &f, .execute = F.single, .execute_batch = F.batch, .model_revision = F.modelRevision }, .work_retention = .none };
    try testing.expectEqual(RunResult.written, try stage.run(a, map.store(), f.base.provider(), "source", "resolution"));
    const bytes = (try map.store().get(a, "resolution")).?;
    defer a.free(bytes);
    var result = try parseResolution(a, bytes);
    defer result.deinit();
    try testing.expectEqual(adjudication.Status.accepted, result.entities[0].adjudication.?.status);
    try testing.expectEqual(adjudication.Status.budget_exhausted, result.entities[1].adjudication.?.status);
    try testing.expectEqual(RunResult.unchanged, try stage.run(a, map.store(), f.base.provider(), "source", "resolution"));
    try config.value.decider.object.put(config.arena.allocator(), "api_key", .{ .string = "rotated-fixture-credential" });
    stage.adjudicate = config.value;
    try testing.expectEqual(RunResult.unchanged, try stage.run(a, map.store(), f.base.provider(), "source", "resolution"));
    try testing.expectEqual(@as(usize, 1), f.calls);
    f.revision = 2;
    try testing.expectEqual(RunResult.written, try stage.run(a, map.store(), f.base.provider(), "source", "resolution"));
    try testing.expectEqual(@as(usize, 2), f.calls);
}

test "REVIEW adjudication abstains rejects bounds work and propagates cancellation" {
    const a = testing.allocator;
    var resolver = try Resolver.parse(a,
        \\{"table":"entities","key_template":"concept/{{ uslug _entity.text }}","scorer":{"comparisons":[],"combine":{"bias":1},"decision":{"match":0.95,"review":0.6}}}
    );
    defer resolver.deinit();
    const config = try adjudication.Config.parse(a, adjudication_test_config);
    defer config.deinit();
    var fixture: AdjudicationFixture = .{ .response =
        \\{"model":"fixture","answers":[{"name":"same","type":"choice","decision_method":"typed","choice":"different","probabilities":[{"value":"same","probability":0.4},{"value":"different","probability":0.6}]}]}
    };
    var map: MapStore = .{ .alloc = a };
    defer map.deinit();
    try map.store().put("source", "{\"entities\":[{\"id\":\"e\",\"label\":\"concept\",\"text\":\"Antfly database\"},{\"id\":\"f\",\"label\":\"concept\",\"text\":\"Another database\"}]}");
    var stage: ResolutionStage = .{ .resolver = &resolver, .config_generation = 1, .adjudicate = config.value, .adjudicator = fixture.executor() };
    stage.adjudicate.?.max_pairs = 1;
    const raw = (try stage.computeAlloc(a, map.store(), fixture.provider(), "source")).?;
    defer a.free(raw);
    var result = try parseResolution(a, raw);
    defer result.deinit();
    try testing.expectEqual(Decision.review, result.entities[0].decision);
    try testing.expectEqual(adjudication.Status.abstained, result.entities[0].adjudication.?.status);
    try testing.expectEqual(adjudication.Status.budget_exhausted, result.entities[1].adjudication.?.status);
    fixture.response =
        \\{"model":"fixture","answers":[{"name":"same","type":"choice","decision_method":"typed","choice":"different","probabilities":[{"value":"same","probability":0.02},{"value":"different","probability":0.98}]}]}
    ;
    const rejected = (try stage.computeAlloc(a, map.store(), fixture.provider(), "source")).?;
    defer a.free(rejected);
    var rejection = try parseResolution(a, rejected);
    defer rejection.deinit();
    try testing.expectEqual(Decision.new, rejection.entities[0].decision);
    fixture.fail = error.Cancelled;
    try testing.expectError(error.Cancelled, stage.run(a, map.store(), fixture.provider(), "source", "resolution"));
    try testing.expect(map.map.get("resolution") == null);
    // Definitive deterministic bands never execute the model.
    fixture.fail = null;
    const calls = fixture.calls;
    for ([_]f64{ 10, -10 }) |bias| {
        resolver.scorer.?.bias = bias;
        const deterministic = (try stage.computeAlloc(a, map.store(), fixture.provider(), "source")).?;
        a.free(deterministic);
    }
    try testing.expectEqual(calls, fixture.calls);
}

test "REVIEW candidate proposals break ties independently of provider order" {
    const a = testing.allocator;
    var resolver = try Resolver.parse(a,
        \\{"table":"entities","key_template":"concept/{{uslug _entity.text}}","scorer":{"comparisons":[],"combine":{"bias":1},"decision":{"match":0.95,"review":0.6}}}
    );
    defer resolver.deinit();
    const left: Candidate = .{ .doc_ref = .{ .table = "entities", .key = "concept/a" }, .label = "concept", .record = .{ .fields = &.{} } };
    var right = left;
    right.doc_ref.key = "concept/z";
    const mention: ExtractedEntity = .{ .local_id = "e", .label = "concept", .text = "Antfly" };
    const forward = [_]Candidate{ left, right };
    const reverse = [_]Candidate{ right, left };
    for ([_][]const Candidate{ &forward, &reverse }) |candidates| {
        var result = try resolver.resolve(a, 1, &.{mention}, &.{candidates});
        defer result.deinit();
        const selected = result.entities[0].review_candidate.?;
        try testing.expectEqualStrings("concept/a", candidates[selected].doc_ref.key);
    }
}

test "REVIEW adjudication descriptions overrides and full work replay retain identity" {
    const a = testing.allocator;
    var resolver = try Resolver.parse(a,
        \\{"table":"entities","key_template":"concept/{{ uslug _entity.text }}","scorer":{"comparisons":[],"combine":{"bias":1},"decision":{"match":0.95,"review":0.6}}}
    );
    defer resolver.deinit();
    const config = try adjudication.Config.parse(a, adjudication_test_config);
    defer config.deinit();
    var fixture: AdjudicationFixture = .{ .expected_input = "A: Antfly database External description B: Antfly A database" };
    var map: MapStore = .{ .alloc = a };
    defer map.deinit();
    try map.store().put("source", "{\"entities\":[{\"id\":\"e\",\"label\":\"concept\",\"text\":\"Antfly database\"}]}");
    var stage: ResolutionStage = .{ .resolver = &resolver, .config_generation = 1, .adjudicate = config.value, .adjudicator = fixture.executor(), .mention_descriptions_json = "{\"e\":\"External description\"}" };
    try testing.expectEqual(RunResult.written, try stage.run(a, map.store(), fixture.provider(), "source", "resolution"));
    try testing.expectEqual(RunResult.unchanged, try stage.run(a, map.store(), fixture.provider(), "source", "resolution"));
    try testing.expectEqual(@as(usize, 1), fixture.calls);
    stage.mention_descriptions_json = "{\"e\":\"Changed description\"}";
    fixture.expected_input = "A: Antfly database Changed description B: Antfly A database";
    try testing.expectEqual(RunResult.written, try stage.run(a, map.store(), fixture.provider(), "source", "resolution"));
    try testing.expectEqual(@as(usize, 2), fixture.calls);
    stage.sibling_resolutions_json = "{\"participant\":{\"table\":\"entities\",\"key\":\"concept/canonical\"}}";
    try testing.expectEqual(RunResult.written, try stage.run(a, map.store(), fixture.provider(), "source", "resolution"));
    try testing.expectEqual(@as(usize, 3), fixture.calls);
    var curator: FixedOverride = .{ .local_id = "e", .override = .{ .decision = .match, .table = "entities", .key = "concept/curated" } };
    stage.overrides = curator.provider();
    try testing.expectEqual(RunResult.written, try stage.run(a, map.store(), fixture.provider(), "source", "resolution"));
    try testing.expectEqual(@as(usize, 3), fixture.calls);
    const raw = (try map.store().get(a, "resolution")).?;
    defer a.free(raw);
    var result = try parseResolution(a, raw);
    defer result.deinit();
    try testing.expectEqualStrings("concept/curated", result.entities[0].doc_ref.key);
    try testing.expect(result.entities[0].adjudication == null);
    // A changed source/candidate during a slow call retries without publishing.
    stage.overrides = null;
    stage.config_generation += 1;
    stage.candidate_validator = .{ .ptr = &fixture, .validate = struct {
        fn validate(_: *anyopaque, _: std.mem.Allocator, _: Candidate) anyerror!void {
            return error.Busy;
        }
    }.validate };
    try testing.expectError(error.Busy, stage.run(a, map.store(), fixture.provider(), "source", "resolution"));
    const unchanged = (try map.store().get(a, "resolution")).?;
    defer a.free(unchanged);
    try testing.expectEqualStrings(raw, unchanged);
}

/// One resolution replay stage: read a changed extraction artifact, resolve its
/// mentions, and persist the resolution artifact idempotently. This is the body
/// the managed worker runs per changed extraction artifact key.
///
/// In the DB, the adapter wraps `run` in a `background_runtime.Job`
/// (class `.maintenance`, keyed by the shard's owner id) and submits it on the
/// shard's `BackendRuntime.durable_jobs` lane; crash recovery is the normal
/// replay path (the change journal re-emits the extraction artifact key).
pub const CandidateValidator = struct {
    ptr: *anyopaque,
    validate: *const fn (*anyopaque, std.mem.Allocator, Candidate) anyerror!void,
};

/// Request-scoped policy hydration. The first call precedes blocking; the
/// second includes bounded candidates and supplies distinct-pair policy.
pub const QueryPolicy = struct {
    resolver: *Resolver,
    ptr: *anyopaque,
    prepare: *const fn (*anyopaque, std.mem.Allocator, *Resolver, []const ExtractedEntity, ?[]const []const Candidate) anyerror!void,
};

pub const ResolutionStage = struct {
    query_policy: ?QueryPolicy = null,
    doc_ref_binding: ?struct { ptr: *anyopaque, bind: *const fn (*anyopaque, []const u8) anyerror!?[]const u8 } = null,
    resolver: *const Resolver,
    config_generation: u64,
    namespace_curation_generation: u64 = 0,
    adjudicate: ?adjudication.Config = null,
    adjudicator: ?adjudication.Executor = null,
    candidate_validator: ?CandidateValidator = null,
    now_ns: ?*const fn () u64 = null,
    /// A sibling asset mapping local mention ids to descriptions, read under the
    /// source transaction/read set. No producer is awaited from resolution.
    mention_descriptions_json: ?[]const u8 = null,
    /// Covers the full execution contract, including scorer and input bindings.
    execution_dependency: []const u8 = "",
    /// A destination/model revision and blocking/index revision supplied by the
    /// runtime. Null forbids reuse for that stage (remote sources may lack a
    /// snapshot-wide revision). Neither is the resolver generation.
    embedding_dependency: ?[32]u8 = null,
    candidate_dependency: ?[32]u8 = null,
    stats: ?*WorkStats = null,
    promotion_enabled: bool = true,
    retain_work: bool = true,
    work_retention: WorkRetention = .full,
    max_work_bytes: usize = 1024 * 1024,
    /// Optional name-embedding backfill: when set, each mention lacking an
    /// `embedding` gets one from its text before blocking/scoring, so `ann`
    /// candidate search and cosine comparisons have a query vector.
    embedder: ?MentionEmbedder = null,
    require_embedding: bool = false,
    embedding_cache: ?EmbeddingCache = null,
    vector_loader: ?VectorLoader = null,
    /// Optional human-curation overrides: when set, a mention with a recorded
    /// review decision takes that decision/endpoint instead of the scorer's, so
    /// a curated link survives re-resolution (replay-stable curation).
    overrides: ?OverrideProvider = null,
    /// Optional sibling resolutions (local id -> {"key", "table"}, the
    /// `_entities` shape) from OTHER resolvers over the same extraction
    /// artifact. Compositional event identity then composes participants'
    /// canonical keys, so entity merges re-key the events they touch. The
    /// runtime re-drives this stage when a sibling resolution artifact
    /// changes; recomputing with an unchanged map is byte-stable.
    sibling_resolutions_json: ?[]const u8 = null,

    /// Allocate the canonical resolution bytes for `extraction_key` without
    /// mutating the store. The caller owns a non-null result and must free it
    /// with `gpa`; null means the source extraction no longer exists. Keeping
    /// computation separate lets the DB commit the artifact mutation and its
    /// downstream replay record in one atomic storage transaction.
    pub fn computeAlloc(
        self: ResolutionStage,
        gpa: std.mem.Allocator,
        store: ArtifactStore,
        provider: ?CandidateProvider,
        extraction_key: []const u8,
    ) !?[]u8 {
        return self.computeCachedAlloc(gpa, store, provider, extraction_key, null);
    }

    pub fn computeCachedAlloc(
        self: ResolutionStage,
        gpa: std.mem.Allocator,
        store: ArtifactStore,
        provider: ?CandidateProvider,
        extraction_key: []const u8,
        existing: ?[]const u8,
    ) !?[]u8 {
        const policy = self.query_policy orelse return self.computePreparedCachedAlloc(gpa, store, provider, extraction_key, existing, null);
        const saved = policy.resolver.*;
        policy.resolver.query_policy_lease = null;
        defer {
            if (policy.resolver.query_policy_lease) |lease| lease.release();
            policy.resolver.* = saved;
        }
        var stage = self;
        stage.resolver = policy.resolver;
        return stage.computePreparedCachedAlloc(gpa, store, provider, extraction_key, existing, policy.resolver);
    }

    fn computePreparedCachedAlloc(
        self: ResolutionStage,
        gpa: std.mem.Allocator,
        store: ArtifactStore,
        provider: ?CandidateProvider,
        extraction_key: []const u8,
        existing: ?[]const u8,
        current: ?*Resolver,
    ) !?[]u8 {
        const extraction = try store.get(gpa, extraction_key);
        defer if (extraction) |e| gpa.free(e);
        if (extraction == null) return null;

        var parsed = try parseExtractionEntitiesWithResolutions(gpa, extraction.?, self.sibling_resolutions_json);
        defer parsed.deinit();

        // Label routing: drop mentions this resolver does not consume before
        // any per-mention work (embedding backfill, candidate blocking). The
        // sibling resolver that owns those labels resolves them from the same
        // extraction artifact into its own resolution artifact.
        parsed.entities = self.resolver.filterEntitiesByLabel(parsed.entities);
        if (self.adjudicate != null) {
            var ids: std.StringHashMapUnmanaged(void) = .empty;
            for (parsed.entities) |entity| {
                const slot = try ids.getOrPut(parsed.arena.allocator(), entity.local_id);
                if (slot.found_existing) return error.InvalidExtraction;
            }
        }
        if (self.mention_descriptions_json) |raw| {
            const descriptions = try std.json.parseFromSliceLeaky(std.json.Value, parsed.arena.allocator(), raw, .{ .allocate = .alloc_always });
            if (descriptions != .object) return error.InvalidAdjudicationDescriptions;
            for (parsed.entities) |*entity| if (descriptions.object.get(entity.local_id)) |description| {
                if (description != .string) return error.InvalidAdjudicationDescriptions;
                entity.description = description.string;
            };
        }

        // Reject only the unkeyable mention before blocking; keep its siblings.
        // Invalid templates and resource failures still fail the operation.
        if (self.query_policy) |policy| try policy.prepare(policy.ptr, parsed.arena.allocator(), current.?, parsed.entities, null);
        const admitted_count = parsed.entities.len;
        const alias_mask = try parsed.arena.allocator().alloc(bool, admitted_count);
        var kept: usize = 0;
        for (parsed.entities) |entity| {
            if (try self.resolver.curation_index.textReason(parsed.arena.allocator(), entity.text) != null) {
                alias_mask[kept] = true;
                parsed.entities[kept] = entity;
                kept += 1;
                continue;
            }
            const key = self.resolver.renderKeyAlloc(parsed.arena.allocator(), entity) catch |err| switch (err) {
                error.EmptyEntityKey => {
                    std.log.warn("resolver skipped mention {s}: key template produced an empty slug", .{entity.local_id});
                    continue;
                },
                else => return err,
            };
            const canonical = try self.resolver.canonicalKey(key);
            alias_mask[kept] = !std.mem.eql(u8, key, canonical) or self.resolver.curation_index.keySuppressed(key) or self.resolver.curation_index.removed_aliases.contains(key);
            parsed.entities[kept] = entity;
            kept += 1;
        }
        parsed.entities = parsed.entities[0..kept];

        const arena = parsed.arena.allocator();
        const budget = if (self.adjudicate) |config| adjudication.ExecutionBudget.init(self.now_ns, config.budgetLimitMs()) else null;
        const model_revision: ?[32]u8 = if (self.adjudicate) |config| blk: {
            const stages = config.cascadeStages();
            if (stages.len > 0) {
                // Discover only dependencies of a receipt considered for
                // reuse. Cold execution must not contact unreachable stages.
                break :blk null;
            }
            const method = config.decider.object.get("decision_method") orelse break :blk null;
            if (method != .string or !std.mem.eql(u8, method.string, "generated")) break :blk null;
            const executor = self.adjudicator orelse break :blk null;
            const resolve = executor.model_revision orelse break :blk null;
            const revision = try resolve(executor.ptr, arena, try config.producerSpecification(arena), try budget.?.timeout(config.timeout_ms));
            try budget.?.check();
            break :blk revision;
        } else null;
        const semantic_policy = if (self.adjudicate) |config| try config.semantic(arena) else null;
        const base_receipt_hash = if (semantic_policy) |config| try fingerprintHex(arena, .{ self.config_generation, self.execution_dependency, config, extraction.?, self.mention_descriptions_json, self.sibling_resolutions_json }) else "";
        const receipt_hash = if (model_revision) |revision| try fingerprintHex(arena, .{ base_receipt_hash, revision }) else base_receipt_hash;
        const receipts = if (self.adjudicate != null and existing != null) try parseResolution(gpa, existing.?) else null;
        defer if (receipts) |value| {
            var owner = value;
            owner.deinit();
        };
        var classifier = if (self.adjudicate) |config| try adjudication.Classifier.init(arena, config) else null;
        defer if (classifier) |*prepared| prepared.deinit();
        const reused = try arena.alloc(?ResolvedEntity, parsed.entities.len);
        const replay_statuses = try arena.alloc(?adjudication.Status, parsed.entities.len);
        @memset(replay_statuses, null);
        const base_matches = if (receipts) |prior| if (prior.adjudication_execution_hash) |hash| std.mem.eql(u8, hash, base_receipt_hash) else true else false;
        var cascade_revisions: adjudication.Config.RevisionCache = .{ .budget = budget };
        defer cascade_revisions.deinit(arena);
        var migrated_specifications: std.AutoHashMapUnmanaged([32]u8, []const u8) = .empty;
        defer migrated_specifications.deinit(arena);
        for (parsed.entities, 0..) |entity, i| {
            reused[i] = null;
            if (!base_matches) continue;
            if (alias_mask[i] or (if (self.overrides) |overrides| overrides.overrideFor(entity.local_id) != null else false)) continue;
            if (receipts) |prior_resolution| {
                if (prior_resolution.config_generation != self.config_generation or prior_resolution.namespace_curation_generation != self.namespace_curation_generation) continue;
                for (prior_resolution.entities) |prior_entity| {
                    if (!std.mem.eql(u8, prior_entity.local_id, entity.local_id)) continue;
                    // Legacy artifacts have no shared base binding. A changed
                    // mention is still positive proof that its receipt is stale.
                    if (prior_resolution.adjudication_execution_hash == null and prior_resolution.has_surface_forms and
                        (!std.mem.eql(u8, prior_entity.surface_form, entity.text) or !std.mem.eql(u8, prior_entity.label, entity.label))) continue;
                    if (prior_entity.adjudication) |evidence| {
                        if (evidence.version != 1) continue;
                        const successful = evidence.status == .accepted or evidence.status == .rejected or evidence.status == .abstained;
                        if (successful != (evidence.response != null)) return error.InvalidAdjudicationOutput;
                        if (!successful and model_revision == null and !self.adjudicate.?.tracksResponseRevisions() and
                            !std.mem.eql(u8, evidence.execution_hash, base_receipt_hash))
                        {
                            const method = self.adjudicate.?.decider.object.get("decision_method");
                            if (method != null and method.? == .string and std.mem.eql(u8, method.?.string, "generated"))
                                return error.CapabilityDiscoveryUnavailable;
                        }
                        var expected = receipt_hash;
                        var migrate_revision: ?[32]u8 = null;
                        if (self.adjudicate.?.tracksResponseRevisions()) {
                            const response = evidence.response orelse {
                                // Failure and exhausted-budget receipts are
                                // authoritative too. They have no successful
                                // response/revision dependency to refresh.
                                if ((evidence.status == .failed or evidence.status == .budget_exhausted) and
                                    evidence.version == 1 and std.mem.eql(u8, evidence.execution_hash, base_receipt_hash))
                                    reused[i] = prior_entity;
                                continue;
                            };
                            const recorded = try self.adjudicate.?.responseRevision(arena, response, null, &cascade_revisions);
                            const recorded_hash = if (recorded) |digest| try fingerprintHex(arena, .{ base_receipt_hash, digest }) else base_receipt_hash;
                            // Changed inputs/policy do not need to discover an
                            // obsolete receipt's model dependencies.
                            const old_revision = try self.adjudicate.?.legacyResponseRevision(response);
                            const old_hash = if (old_revision) |digest| try fingerprintHex(arena, .{ base_receipt_hash, digest }) else base_receipt_hash;
                            var legacy = recorded != null and (std.mem.eql(u8, evidence.execution_hash, old_hash) or std.mem.eql(u8, evidence.execution_hash, base_receipt_hash));
                            if (!std.mem.eql(u8, evidence.execution_hash, recorded_hash) and !legacy) {
                                const historical = try self.adjudicate.?.historicalResponseRevision(arena, response);
                                const historical_hash = if (historical) |digest| try fingerprintHex(arena, .{ base_receipt_hash, digest }) else base_receipt_hash;
                                legacy = std.mem.eql(u8, evidence.execution_hash, historical_hash);
                                if (!legacy) {
                                    // A preceding writer hashed injected markers.
                                    // Its capacity overflow cannot invalidate a
                                    // valid older binding recognized above.
                                    const previous = self.adjudicate.?.previousResponseRevision(arena, response) catch |err| switch (err) {
                                        error.OutOfMemory => return err,
                                        else => null,
                                    };
                                    if (previous) |digest| legacy = std.mem.eql(u8, evidence.execution_hash, try fingerprintHex(arena, .{ base_receipt_hash, digest }));
                                }
                            }
                            if (!std.mem.eql(u8, evidence.execution_hash, recorded_hash) and !legacy) continue;
                            replay_statuses[i] = try classifier.?.classify(response);
                            const veto = try @import("antfly_decisions").cascade.agreementBlocked(response);
                            // Receipts with no model revision dependency can
                            // still replay offline, like ordinary typed ones.
                            if (self.adjudicator == null) {
                                if (recorded != null and !veto) return error.CapabilityDiscoveryUnavailable;
                                if (veto) {
                                    reused[i] = prior_entity;
                                    continue;
                                }
                                if (evidence.version == 1 and std.mem.eql(u8, evidence.execution_hash, base_receipt_hash)) reused[i] = prior_entity;
                                continue;
                            }
                            const executor = self.adjudicator.?;
                            // If an executed dependency cannot be verified,
                            // leave the committed verdict intact. A transient
                            // metadata outage must not silently replace it.
                            const revision = self.adjudicate.?.responseRevision(arena, response, executor, &cascade_revisions) catch |err| {
                                // A validated recorded veto may retract an old
                                // verdict offline. It does not suppress model
                                // invalidation when verification succeeds.
                                switch (err) {
                                    error.OutOfMemory, error.Cancelled, error.Canceled, error.Busy, error.WriterLocked, error.PromotionWriterFenceReleased => return err,
                                    else => {},
                                }
                                if (!veto) return err;
                                reused[i] = prior_entity;
                                continue;
                            };
                            expected = if (revision) |digest| try fingerprintHex(arena, .{ base_receipt_hash, digest }) else base_receipt_hash;
                            if (legacy and std.mem.eql(u8, expected, recorded_hash)) migrate_revision = recorded;
                        } else if (evidence.response) |response| {
                            if (try adjudication.Config.reportedRevision(response)) |recorded| {
                                const recorded_hash = try fingerprintHex(arena, .{ base_receipt_hash, recorded });
                                // Older native discovery hashed the hexadecimal
                                // representation. Recognize that historical binding
                                // only for this unchanged execution identity.
                                var legacy_revision: [32]u8 = undefined;
                                std.crypto.hash.sha2.Sha256.hash(&std.fmt.bytesToHex(recorded, .lower), &legacy_revision, .{});
                                const legacy_hash = try fingerprintHex(arena, .{ base_receipt_hash, legacy_revision });
                                const legacy = std.mem.eql(u8, evidence.execution_hash, legacy_hash);
                                if (!std.mem.eql(u8, evidence.execution_hash, recorded_hash) and !legacy) continue;
                                if (model_revision == null) return error.CapabilityDiscoveryUnavailable;
                                if (legacy and std.mem.eql(u8, expected, recorded_hash)) migrate_revision = recorded;
                            }
                        }
                        if (evidence.response == null and (evidence.status == .failed or evidence.status == .budget_exhausted)) {
                            if (model_revision) |revision| {
                                var legacy_revision: [32]u8 = undefined;
                                std.crypto.hash.sha2.Sha256.hash(&std.fmt.bytesToHex(revision, .lower), &legacy_revision, .{});
                                const legacy_hash = try fingerprintHex(arena, .{ base_receipt_hash, legacy_revision });
                                if (std.mem.eql(u8, evidence.execution_hash, legacy_hash)) migrate_revision = revision;
                            }
                        }
                        if (migrate_revision) |revision| {
                            if (evidence.version != 1) continue;
                            var upgraded = prior_entity;
                            upgraded.adjudication.?.execution_hash = expected;
                            const entry = try migrated_specifications.getOrPut(arena, revision);
                            if (!entry.found_existing) entry.value_ptr.* = try fingerprintHex(arena, .{ semantic_policy.?, revision });
                            upgraded.adjudication.?.specification_hash = entry.value_ptr.*;
                            reused[i] = upgraded;
                        } else if (evidence.version == 1 and std.mem.eql(u8, evidence.execution_hash, expected)) reused[i] = prior_entity;
                    }
                }
            }
        }
        const previous: ?WorkCache = cache: {
            const raw = existing orelse break :cache null;
            const root = std.json.parseFromSliceLeaky(std.json.Value, arena, raw, .{}) catch |err| switch (err) {
                error.OutOfMemory => return err,
                else => break :cache null,
            };
            if (root != .object) break :cache null;
            const work = root.object.get("_resolution_work") orelse break :cache null;
            const decoded = WorkCache.parseValue(arena, work) catch |err| switch (err) {
                error.OutOfMemory => return err,
                else => {
                    std.log.warn("resolver discarded malformed incremental work: {s}", .{@errorName(err)});
                    break :cache null;
                },
            };
            break :cache decoded;
        };
        var previous_mentions: std.StringHashMapUnmanaged(?MentionWork) = .empty;
        if (previous) |cache| for (cache.mentions) |entry| {
            const slot = try previous_mentions.getOrPut(arena, entry.local_id);
            // Duplicate ids cannot establish an unambiguous dependency.
            slot.value_ptr.* = if (slot.found_existing) null else entry;
        };
        const work = try arena.alloc(MentionWork, kept);
        const prior = try arena.alloc(?MentionWork, kept);
        for (parsed.entities, 0..) |entity, i| {
            prior[i] = previous_mentions.get(entity.local_id) orelse null;
            work[i] = if (reused[i] != null and prior[i] != null) prior[i].? else .{ .local_id = entity.local_id, .embedding_input = try fingerprint(arena, entity.text), .embedding_dependency = self.embedding_dependency };
        }

        // Backfill name embeddings for mentions that arrived without one, using
        // the parse arena so the vectors outlive scoring. Optional scoring
        // can proceed after an embedding failure. ANN needs the vector.
        if (if (self.resolver.scorer != null) self.embedder else null) |embedder| {
            var unique: std.StringArrayHashMapUnmanaged(void) = .empty;
            const pending = try arena.alloc(?usize, parsed.entities.len);
            @memset(pending, null);
            for (parsed.entities, 0..) |*entity, i| {
                if (alias_mask[i] or reused[i] != null or entity.embedding != null or entity.text.len == 0) continue;
                const cache_key: ?[32]u8 = if (self.embedding_dependency) |dependency| try fingerprint(arena, .{ dependency, work[i].embedding_input }) else null;
                if (self.embedding_cache) |cache| if (cache_key) |key| {
                    if (cache.get(cache.ptr, arena, key) catch null) |vector| {
                        entity.embedding = vector;
                        work[i].embedding_key = key;
                        if (self.stats) |stats| stats.reused_embeddings += 1;
                        continue;
                    }
                };
                if (prior[i]) |entry| {
                    if (sameDependency(entry.embedding_dependency, self.embedding_dependency) and std.mem.eql(u8, &entry.embedding_input, &work[i].embedding_input) and entry.embedding != null) {
                        entity.embedding = entry.embedding;
                        if (self.stats) |stats| stats.reused_embeddings += 1;
                        continue;
                    }
                }
                pending[i] = (try unique.getOrPut(arena, entity.text)).index;
            }
            // Keep one borrowed vector per unique name. Scatter once, so
            // large extractions do not rescan all mentions for every batch.
            const embedded = try arena.alloc(?[]const f32, unique.count());
            var offset: usize = 0;
            while (offset < unique.count()) {
                const end = @min(offset + 64, unique.count());
                if (self.stats) |stats| stats.embeddings += end - offset;
                const batch = embedder.embedBatch(arena, unique.keys()[offset..end]) catch |err| if (self.require_embedding) return err else null;
                if (batch) |vectors| {
                    if (vectors.len != end - offset) return error.InvalidArgument;
                    @memcpy(embedded[offset..end], vectors);
                } else @memset(embedded[offset..end], null);
                offset = end;
            }
            for (parsed.entities, pending, 0..) |*entity, slot, i| {
                entity.embedding = embedded[slot orelse continue];
                const cache_key: ?[32]u8 = if (self.embedding_dependency) |dependency| try fingerprint(arena, .{ dependency, work[i].embedding_input }) else null;
                if (self.retain_work and self.work_retention != .none) if (self.embedding_cache) |cache| if (cache_key) |key| if (entity.embedding) |vector| {
                    cache.put(cache.ptr, key, vector) catch {};
                    work[i].embedding_key = key;
                };
            }
        }

        var scratch = std.heap.ArenaAllocator.init(gpa);
        defer scratch.deinit();
        const a = scratch.allocator();

        const lists = try a.alloc([]const Candidate, parsed.entities.len);
        for (lists) |*list| list.* = &.{};
        if (provider) |p| {
            // Explicit aliases require neither entity records nor ANN/embedding IO.
            var pending: std.ArrayListUnmanaged(ExtractedEntity) = .empty;
            var indices: std.ArrayListUnmanaged(usize) = .empty;
            for (parsed.entities, 0..) |entity, i| {
                if (reused[i] != null) continue;
                work[i].embedding = entity.embedding;
                if (alias_mask[i]) continue;
                if (self.require_embedding and entity.embedding == null) return error.MissingMentionEmbedding;
                if (self.candidate_dependency) |dep| work[i].candidate_dependency = try fingerprint(a, .{ dep, entity });
                if (prior[i]) |entry| {
                    if (sameDependency(entry.candidate_dependency, work[i].candidate_dependency) and !hasCrossTableRedirect(entry.candidates)) {
                        if (try self.hydrateCachedCandidates(a, entry.candidates)) |hydrated| {
                            lists[i] = hydrated;
                            if (self.stats) |stats| stats.reused_candidate_mentions += 1;
                            continue;
                        }
                    }
                }
                if (self.stats) |stats| stats.candidate_mentions += 1;
                try pending.append(a, entity);
                try indices.append(a, i);
            }
            if (pending.items.len > 0) {
                const blocked = try a.alloc([]const Candidate, pending.items.len);
                try p.candidatesForBatch(a, pending.items, blocked);
                for (indices.items, blocked) |i, candidates| lists[i] = candidates;
            }
        }

        // Scope also applies to injected providers and retained candidate work,
        // before query policy or adjudication can inspect those records.
        if (self.resolver.candidate_key_prefix.len > 0) for (lists) |*list| {
            var scoped: std.ArrayListUnmanaged(Candidate) = .empty;
            for (list.*) |candidate| if (self.resolver.permitsCandidate(candidate)) try scoped.append(a, candidate);
            list.* = scoped.items;
        };

        if (self.query_policy) |policy| try policy.prepare(policy.ptr, parsed.arena.allocator(), current.?, parsed.entities, lists);

        // Refetched candidates can still reuse features: only their consumed
        // input fields participate in a feature digest. New/deleted candidates
        // and changed vectors cannot borrow another candidate's work.
        for (parsed.entities, 0..) |entity, i| {
            if (reused[i] != null) continue;
            const candidates = try a.dupe(Candidate, lists[i]);
            if (self.resolver.scorer) |*scorer| {
                var fields: [6]matcher.Field = undefined;
                const mention = mentionRecord(entity, &fields);
                for (candidates) |*candidate| {
                    var old_features: []const matcher.Feature = &.{};
                    if (prior[i]) |entry| for (entry.candidates) |old| {
                        if (std.mem.eql(u8, old.doc_ref.table, candidate.doc_ref.table) and std.mem.eql(u8, old.doc_ref.key, candidate.doc_ref.key)) {
                            old_features = old.features orelse &.{};
                            break;
                        }
                    };
                    const inputs_unchanged = if (prior[i]) |entry| sameDependency(entry.candidate_dependency, work[i].candidate_dependency) and !hasCrossTableRedirect(entry.candidates) else false;
                    candidate.features = try scorer.featuresAllocWithInputReuse(a, mention, candidate.record, old_features, inputs_unchanged, if (self.stats) |stats| &stats.features else null);
                }
            }
            lists[i] = candidates;
            work[i].embedding = entity.embedding;
            work[i].candidates = candidates;
            // The source-table revision cannot validate a survivor in another
            // table. Refetch until the provider supplies per-survivor revisions.
            if (hasCrossTableRedirect(candidates)) work[i].candidate_dependency = null;
        }

        var resolution = try self.resolver.resolve(gpa, self.config_generation, parsed.entities, lists);
        defer resolution.deinit();
        resolution.skipped_mentions += admitted_count - kept;

        // Committed model verdicts survive optional-cache eviction and destination
        // changes. Only a new execution/source identity explicitly re-resolves them.
        const result_arena = resolution.arena.allocator();
        if (self.adjudicate != null) resolution.adjudication_execution_hash = try result_arena.dupe(u8, base_receipt_hash);
        for (@constCast(resolution.entities), 0..) |*entity, i| {
            if (reused[i]) |receipt| {
                entity.* = try cloneResolvedEntity(result_arena, receipt);
                const evidence = &entity.adjudication.?;
                switch (evidence.status) {
                    .accepted, .rejected, .abstained => {
                        const response = evidence.response orelse return error.InvalidAdjudicationOutput;
                        const status = replay_statuses[i] orelse try classifier.?.classify(response);
                        if (status != evidence.status) {
                            // Reinterpret old receipts under the current validation
                            // rules without spending inference or promoting a verdict.
                            if (status != .abstained) return error.InvalidAdjudicationOutput;
                            evidence.status = .abstained;
                            entity.decision = .review;
                            entity.doc_ref = .{ .table = try result_arena.dupe(u8, self.resolver.table), .key = try self.resolver.renderKeyAlloc(result_arena, parsed.entities[i]) };
                            entity.canonical_name = try result_arena.dupe(u8, parsed.entities[i].text);
                            entity.redirected_from = null;
                        }
                    },
                    .failed, .budget_exhausted => if (evidence.response != null) return error.InvalidAdjudicationOutput,
                }
            }
        }
        if (self.adjudicate) |config| try self.adjudicateReviews(result_arena, config, &classifier.?, budget.?, &resolution, parsed.entities, lists, reused, base_receipt_hash, model_revision);

        // Apply human-curation overrides: a reviewed mention takes the curator's
        // decision and endpoint (strings copied into the resolution arena so they
        // outlive the override provider).
        if (self.overrides) |ov| {
            const ents = @constCast(resolution.entities);
            for (ents) |*e| {
                if (e.decision == .suppressed or e.identity_restored) continue;
                const o = ov.overrideFor(e.local_id) orelse continue;
                // Keep the curator's selected identity durable, but resolve its
                // endpoint through the current redirect graph on every replay.
                const target = if (std.mem.eql(u8, o.table, self.resolver.table)) try self.resolver.canonicalKey(o.key) else o.key;
                if (self.resolver.curation_index.keySuppressed(o.key) or self.resolver.curation_index.keySuppressed(target)) {
                    e.decision = .suppressed;
                    e.suppression_reason = .key;
                    continue;
                }
                if (try self.resolver.curation_index.pinnedDistinct(result_arena, e.rendered_key, target)) continue;
                e.alternatives = &.{};
                e.decision = o.decision;
                if (o.decision == .suppressed) {
                    e.suppression_reason = .curator;
                    if (e.rendered_key.len == 0) e.rendered_key = try self.resolver.renderKeyAlloc(result_arena, .{ .text = e.surface_form, .label = e.label, .local_id = e.local_id });
                }
                e.doc_ref = .{
                    .table = try result_arena.dupe(u8, o.table),
                    .key = try result_arena.dupe(u8, target),
                };
            }
        }

        if (self.doc_ref_binding) |binding| {
            for (@constCast(resolution.entities)) |*entity| {
                if (entity.decision == .suppressed) continue;
                if (entity.doc_ref.storage_table != null) continue;
                if (try binding.bind(binding.ptr, entity.doc_ref.table)) |physical| {
                    entity.doc_ref.storage_table = try resolution.arena.allocator().dupe(u8, physical);
                }
            }
        }
        resolution.namespace_curation_generation = self.namespace_curation_generation;
        resolution.max_work_bytes = self.max_work_bytes;
        if (self.retain_work and self.work_retention != .none) {
            if (self.work_retention == .embeddings) for (work) |*mention| {
                mention.candidates = &.{};
                mention.candidate_dependency = null;
            };
            resolution.work = .{ .mentions = work, .promotion_enabled = self.promotion_enabled };
        }
        for (resolution.entities) |entity| if (entity.decision != .suppressed and !self.resolver.permitsRef(entity.doc_ref)) return error.InvalidResolverConfig;
        return try resolution.toJson(gpa);
    }

    fn adjudicateReviews(self: ResolutionStage, a: std.mem.Allocator, config: adjudication.Config, classifier: *const adjudication.Classifier, budget: adjudication.ExecutionBudget, resolution: *Resolution, mentions: []const ExtractedEntity, lists: [][]const Candidate, reused: []const ?ResolvedEntity, base_execution_hash: []const u8, model_revision: ?[32]u8) !void {
        const specification = classifier.specification_json;
        const execution_hash = if (model_revision) |revision| try fingerprintHex(a, .{ base_execution_hash, revision }) else base_execution_hash;
        const semantic_config = try config.semantic(a);
        const specification_hash = if (model_revision) |revision| try fingerprintHex(a, .{ semantic_config, revision }) else try fingerprintHex(a, semantic_config);
        // All items share a frozen policy. Hash its large instructions only
        // once per distinct executed revision set, not once per result.
        var revision_specifications: std.AutoHashMapUnmanaged([32]u8, []const u8) = .empty;
        defer revision_specifications.deinit(a);
        const Prepared = struct {
            index: usize,
            candidate: Candidate,
            target: @TypeOf(resolution.entities[0].doc_ref),
            inputs: adjudication.Inputs,
            description_observed: bool,
            evidence: adjudication.Evidence,
            request: ?adjudication.Request = null,
        };
        var prepared: std.ArrayList(Prepared) = .empty;
        var calls: u32 = 0;
        for (@constCast(resolution.entities), 0..) |*entity, i| {
            if (entity.decision != .review or reused[i] != null) continue;
            if (self.overrides) |overrides| if (overrides.overrideFor(entity.local_id) != null) continue;
            const mention = mentions[i];
            // The pure scorer supplies the proposal. Adjudication cannot choose
            // a different candidate or turn an integrity REVIEW into a match.
            const selected = entity.review_candidate orelse continue;
            const candidate = lists[i][selected];
            const best_probability = entity.confidence;
            // Operational redirect reviews cannot be adjudicated into valid links.
            if (recordTextField(candidate.record, "merged_into") != null and candidate.resolved_record == null) continue;
            const canonical_record = candidate.resolved_record orelse candidate.record;
            const target = candidate.resolved_doc_ref orelse candidate.doc_ref;
            var candidate_description = recordTextField(canonical_record, "description");
            var description_observed = false;
            const within_budget = calls < config.max_pairs and budget.now() < budget.deadline_ns;
            if (within_budget) if (config.description_inputs.candidate_artifact) |artifact| {
                if (self.adjudicator) |executor| if (executor.get_description) |get| {
                    description_observed = true;
                    if (try get(executor.ptr, a, target.table, target.key, artifact)) |raw| {
                        const value = try std.json.parseFromSliceLeaky(std.json.Value, a, raw, .{ .allocate = .alloc_always });
                        if (value != .string) return error.InvalidAdjudicationDescriptions;
                        candidate_description = value.string;
                    }
                };
            };
            const inputs: adjudication.Inputs = .{ .mention = mention.text, .label = mention.label, .mention_description = mention.description, .candidate = recordTextField(canonical_record, "canonical_name") orelse mention.text, .candidate_label = candidate.label, .candidate_description = candidate_description };
            var evidence: adjudication.Evidence = .{
                .execution_hash = execution_hash,
                .specification_hash = specification_hash,
                .input_hash = try fingerprintHex(a, inputs),
                .candidate_table = try a.dupe(u8, target.table),
                .candidate_key = try a.dupe(u8, target.key),
                .candidate_hash = try fingerprintHex(a, candidate),
                .deterministic_probability = best_probability,
                .status = .failed,
            };
            var pending_request: ?adjudication.Request = null;
            execute: {
                const timeout_ms = budget.timeout(config.timeout_ms) catch {
                    evidence.status = .budget_exhausted;
                    break :execute;
                };
                if (calls >= config.max_pairs) {
                    evidence.status = .budget_exhausted;
                    break :execute;
                }
                const input = inputs.render(a, config) catch |err| switch (err) {
                    error.OutOfMemory => return err,
                    else => {
                        evidence.failure = @errorName(err);
                        break :execute;
                    },
                };
                if (self.adjudicator == null) {
                    evidence.failure = "MissingAdjudicator";
                    break :execute;
                }
                calls += 1;
                pending_request = .{ .specification_json = specification, .input = input, .source_fingerprint = evidence.input_hash, .timeout_ms = timeout_ms };
            }
            try prepared.append(a, .{ .index = i, .candidate = candidate, .target = .{ .table = target.table, .key = target.key }, .inputs = inputs, .description_observed = description_observed, .evidence = evidence, .request = pending_request });
        }
        // Freeze input snapshots first, then invoke one bounded batch. IDs are
        // positional within this artifact; committed evidence is reused above.
        var requests: std.ArrayList(adjudication.Request) = .empty;
        var indices: std.ArrayList(usize) = .empty;
        for (prepared.items, 0..) |item, i| if (item.request) |request| {
            var bounded = request;
            bounded.budget = budget;
            bounded.timeout_ms = budget.timeout(bounded.timeout_ms) catch {
                prepared.items[i].evidence.status = .budget_exhausted;
                continue;
            };
            try requests.append(a, bounded);
            try indices.append(a, i);
        };
        if (requests.items.len > 0) {
            const executor = self.adjudicator.?;
            const results = if (executor.execute_batch) |batch| batch(executor.ptr, a, requests.items) catch |err| switch (err) {
                error.OutOfMemory, error.Cancelled, error.Canceled, error.Busy, error.WriterLocked, error.PromotionWriterFenceReleased => return err,
                else => blk: {
                    const failures = try a.alloc(adjudication.Result, requests.items.len);
                    for (failures) |*failure| failure.* = .{ .failure = @errorName(err) };
                    break :blk failures;
                },
            } else blk: {
                const values = try a.alloc(adjudication.Result, requests.items.len);
                for (requests.items, values) |request, *value| {
                    var bounded = request;
                    bounded.timeout_ms = budget.timeout(bounded.timeout_ms) catch {
                        value.* = .{ .failure = "Timeout" };
                        continue;
                    };
                    value.* = .{ .value = executor.execute(executor.ptr, a, bounded) catch |err| switch (err) {
                        error.OutOfMemory, error.Cancelled, error.Canceled, error.Busy, error.WriterLocked, error.PromotionWriterFenceReleased => return err,
                        else => {
                            value.* = .{ .failure = @errorName(err) };
                            continue;
                        },
                    } };
                    try budget.check();
                }
                break :blk values;
            };
            // A callback may ignore its timeout. Never publish identities from
            // a batch returned after the source execution deadline.
            try budget.check();
            if (results.len != indices.items.len) return error.InvalidAdjudicationOutput;
            for (results, indices.items) |result, index| {
                const evidence = &prepared.items[index].evidence;
                const raw = switch (result) {
                    .value => |value| value,
                    .failure => |failure| {
                        evidence.failure = failure;
                        if (std.mem.eql(u8, failure, "Timeout")) evidence.status = .budget_exhausted;
                        continue;
                    },
                };
                if (raw.len > 1024 * 1024) {
                    evidence.failure = "AdjudicationResponseTooLarge";
                    continue;
                }
                const response = std.json.parseFromSliceLeaky(std.json.Value, a, raw, .{ .allocate = .alloc_always }) catch |err| switch (err) {
                    error.OutOfMemory => return err,
                    else => {
                        evidence.failure = "InvalidAdjudicationOutput";
                        continue;
                    },
                };
                const status = classifier.classify(response) catch |err| {
                    evidence.failure = @errorName(err);
                    continue;
                };
                const revision = revision: {
                    if (config.tracksResponseRevisions()) {
                        var cache: adjudication.Config.RevisionCache = .{};
                        defer cache.deinit(a);
                        break :revision config.responseRevision(a, response, null, &cache) catch |err| switch (err) {
                            error.OutOfMemory, error.Cancelled, error.Canceled, error.Busy, error.WriterLocked, error.PromotionWriterFenceReleased => return err,
                            else => {
                                evidence.failure = @errorName(err);
                                continue;
                            },
                        };
                    }
                    break :revision adjudication.Config.reportedRevision(response) catch |err| {
                        evidence.failure = @errorName(err);
                        continue;
                    };
                };
                evidence.status = status;
                evidence.response = response;
                if (revision) |recorded_revision| {
                    evidence.execution_hash = try fingerprintHex(a, .{ if (config.tracksResponseRevisions()) execution_hash else base_execution_hash, recorded_revision });
                    const entry = try revision_specifications.getOrPut(a, recorded_revision);
                    if (!entry.found_existing) entry.value_ptr.* = try fingerprintHex(a, .{ semantic_config, recorded_revision });
                    evidence.specification_hash = entry.value_ptr.*;
                }
            }
            try budget.check();
        }
        for (prepared.items) |item| {
            const entity = &@constCast(resolution.entities)[item.index];
            const candidate = item.candidate;
            const target = item.target;
            const canonical_record = candidate.resolved_record orelse candidate.record;
            const candidate_description = item.inputs.candidate_description;
            const description_observed = item.description_observed;
            const inputs = item.inputs;
            const evidence = item.evidence;
            if (self.candidate_validator) |validator| try validator.validate(validator.ptr, a, candidate);
            // A generated description can change without a primary-document
            // revision. Re-read the selected asset after inference as well.
            if (description_observed) if (config.description_inputs.candidate_artifact) |artifact| {
                if (self.adjudicator) |executor| if (executor.get_description) |get| {
                    const current = try get(executor.ptr, a, target.table, target.key, artifact);
                    const value: ?[]const u8 = if (current) |raw| blk: {
                        const parsed_value = try std.json.parseFromSliceLeaky(std.json.Value, a, raw, .{});
                        if (parsed_value != .string) return error.InvalidAdjudicationDescriptions;
                        break :blk parsed_value.string;
                    } else recordTextField(canonical_record, "description");
                    if ((value == null) != (candidate_description == null)) return error.Busy;
                    if (value != null and !std.mem.eql(u8, value.?, candidate_description.?)) return error.Busy;
                };
            };
            switch (evidence.status) {
                .accepted => {
                    entity.decision = .match;
                    entity.doc_ref = .{ .table = try a.dupe(u8, target.table), .key = try a.dupe(u8, target.key) };
                    entity.canonical_name = try a.dupe(u8, inputs.candidate);
                },
                .rejected => entity.decision = .new,
                .failed, .budget_exhausted => if (config.on_failure == .mint) {
                    entity.decision = .new;
                },
                .abstained => {},
            }
            entity.adjudication = evidence;
        }
    }

    fn hydrateCachedCandidates(self: ResolutionStage, a: std.mem.Allocator, cached: []const Candidate) !?[]const Candidate {
        const candidates = try a.dupe(Candidate, cached);
        for (candidates) |*candidate| {
            if (candidate.vector_refs.len == 0) continue;
            const loader = self.vector_loader orelse return null;
            const fields = try a.dupe(matcher.Field, candidate.record.fields);
            for (candidate.vector_refs) |ref| {
                const vector = loader.load(loader.ptr, a, ref) catch return null;
                const values = vector orelse return null;
                if (values.len != ref.dimensions) return null;
                var found = false;
                for (fields) |*field| if (std.mem.eql(u8, field.name, ref.field)) {
                    field.value = .{ .vector = values };
                    found = true;
                    break;
                };
                if (!found) return null;
            }
            candidate.record = .{ .fields = fields };
        }
        return candidates;
    }

    /// `extraction_key` / `resolution_key` are the primary-store artifact keys
    /// (encoded by the DB adapter). Returns what happened, for status/metrics.
    pub fn run(
        self: ResolutionStage,
        gpa: std.mem.Allocator,
        store: ArtifactStore,
        provider: ?CandidateProvider,
        extraction_key: []const u8,
        resolution_key: []const u8,
    ) !RunResult {
        const existing = try store.get(gpa, resolution_key);
        defer if (existing) |bytes| gpa.free(bytes);
        const computed = try self.computeCachedAlloc(gpa, store, provider, extraction_key, existing);
        defer if (computed) |bytes| gpa.free(bytes);

        if (computed == null) {
            if (existing != null) {
                try store.delete(resolution_key);
                return .cleared;
            }
            return .source_missing;
        }

        if (existing) |e| {
            if (std.mem.eql(u8, e, computed.?)) return .unchanged;
        }
        try store.put(resolution_key, computed.?);
        return .written;
    }
};

// --- Tests ------------------------------------------------------------------

const testing = std.testing;

test "initFromParts builds a deterministic resolver and one with a scorer" {
    var deterministic = try Resolver.initFromParts(testing.allocator, "entities", "{{ slug _entity.text }}", .{}, true, "");
    defer deterministic.deinit();
    try testing.expectEqualStrings("entities", deterministic.table);
    try testing.expect(deterministic.scorer == null);

    var scored = try Resolver.initFromParts(testing.allocator, "entities", "{{ slug _entity.text }}", .{}, false,
        \\{ "comparisons": [ { "name": "n", "left": "canonical_text", "right": "canonical_name",
        \\  "levels": [ { "when": "exact", "weight": 8.0 }, { "else": true, "weight": -6.0 } ] } ],
        \\  "combine": { "bias": -3.0 }, "decision": { "match": 0.9 } }
    );
    defer scored.deinit();
    try testing.expect(!scored.type_must_match);
    try testing.expect(scored.scorer != null);

    const entities = [_]ExtractedEntity{.{ .local_id = "e0", .label = "person", .text = "Ada Lovelace" }};
    var res = try scored.resolve(testing.allocator, 1, &entities, &[_][]const Candidate{});
    defer res.deinit();
    try testing.expectEqualStrings("ada_lovelace", res.entities[0].doc_ref.key);
}

test "deterministic resolver mints a canonical key for each entity" {
    var resolver = try Resolver.parse(testing.allocator,
        \\{ "table": "entities", "key_template": "{{ lower _entity.label }}/{{ slug _entity.canonical_text }}" }
    );
    defer resolver.deinit();

    const entities = [_]ExtractedEntity{
        .{ .local_id = "e0", .label = "Person", .text = "Ada Lovelace" },
        .{ .local_id = "e1", .label = "Org", .text = "Antfly, Inc." },
    };
    var res = try resolver.resolve(testing.allocator, 7, &entities, &[_][]const Candidate{});
    defer res.deinit();

    try testing.expectEqual(@as(usize, 2), res.entities.len);
    try testing.expectEqualStrings("entities", res.entities[0].doc_ref.table);
    try testing.expectEqualStrings("person/ada_lovelace", res.entities[0].doc_ref.key);
    try testing.expectEqual(Decision.new, res.entities[0].decision);
    try testing.expectEqualStrings("org/antfly_inc", res.entities[1].doc_ref.key);
}

test "min_confidence floors mention admission before resolution" {
    var resolver = try Resolver.initFromParts(
        testing.allocator,
        "entities",
        "entity/{{ slug _entity.text }}",
        .{ .min_confidence = 0.5 },
        true,
        "",
    );
    defer resolver.deinit();

    var entities = [_]ExtractedEntity{
        .{ .local_id = "0", .label = "person", .text = "Ada Lovelace", .confidence = 0.9 },
        .{ .local_id = "1", .label = "date", .text = "b2a6-4f", .confidence = 0.2 },
        .{ .local_id = "2", .label = "org", .text = "Antfly", .confidence = 0.5 },
    };
    const kept = resolver.filterEntitiesByLabel(&entities);
    try testing.expectEqual(@as(usize, 2), kept.len);
    try testing.expectEqualStrings("Ada Lovelace", kept[0].text);
    try testing.expectEqualStrings("Antfly", kept[1].text);
}

test "slug strips English possessives so mention variants converge" {
    var resolver = try Resolver.parse(testing.allocator,
        \\{ "table": "entities", "key_template": "entity/{{ slug _entity.text }}" }
    );
    defer resolver.deinit();

    const entities = [_]ExtractedEntity{
        .{ .local_id = "e0", .label = "person", .text = "Epstein's island" },
        .{ .local_id = "e1", .label = "person", .text = "Epstein\u{2019}s Island" },
        .{ .local_id = "e2", .label = "org", .text = "O'Brien & Sons" },
    };
    var res = try resolver.resolve(testing.allocator, 1, &entities, &[_][]const Candidate{});
    defer res.deinit();
    try testing.expectEqualStrings("entity/epstein_island", res.entities[0].doc_ref.key);
    try testing.expectEqualStrings("entity/epstein_island", res.entities[1].doc_ref.key);
    // A non-possessive apostrophe (contraction/name) keeps its letters.
    try testing.expectEqualStrings("entity/o_brien_sons", res.entities[2].doc_ref.key);
}

test "hash helper mints a stable event key from normalized text" {
    var resolver = try Resolver.parse(testing.allocator,
        \\{ "table": "events", "key_template": "event/{{ hash _entity.text }}" }
    );
    defer resolver.deinit();

    const entities = [_]ExtractedEntity{
        .{ .local_id = "v0", .label = "event", .text = "Ada Lovelace writes the first program" },
        .{ .local_id = "v1", .label = "event", .text = "Ada Lovelace writes the first program" },
        .{ .local_id = "v2", .label = "event", .text = "Babbage designs the Analytical Engine" },
    };
    var res = try resolver.resolve(testing.allocator, 1, &entities, &[_][]const Candidate{});
    defer res.deinit();

    try testing.expectEqual(@as(usize, 3), res.entities.len);
    // "event/" + 16 hex chars, identical text -> identical key, replay-stable.
    try testing.expectEqual(@as(usize, "event/".len + 16), res.entities[0].doc_ref.key.len);
    try testing.expect(std.mem.startsWith(u8, res.entities[0].doc_ref.key, "event/"));
    try testing.expectEqualStrings(res.entities[0].doc_ref.key, res.entities[1].doc_ref.key);
    try testing.expect(!std.mem.eql(u8, res.entities[0].doc_ref.key, res.entities[2].doc_ref.key));
}

test "resolver links a mention to a matching candidate" {
    var resolver = try Resolver.parse(testing.allocator,
        \\{ "table": "entities", "key_template": "{{ slug _entity.text }}",
        \\  "scorer": {
        \\    "comparisons": [
        \\      { "name": "name", "left": "canonical_text", "right": "canonical_name",
        \\        "levels": [ { "when": "exact", "weight": 8.0 }, { "else": true, "weight": -6.0 } ] }
        \\    ],
        \\    "combine": { "bias": -3.0 }, "decision": { "match": 0.9 }
        \\  } }
    );
    defer resolver.deinit();

    var cand_fields = [_]matcher.Field{.{ .name = "canonical_name", .value = .{ .text = "Ada Lovelace" } }};
    const cands = [_]Candidate{.{
        .doc_ref = .{ .table = "entities", .key = "person/ada_lovelace" },
        .label = "Person",
        .record = .{ .fields = &cand_fields },
    }};
    const cand_lists = [_][]const Candidate{&cands};
    const entities = [_]ExtractedEntity{.{ .local_id = "e0", .label = "Person", .text = "Ada Lovelace" }};

    var res = try resolver.resolve(testing.allocator, 1, &entities, &cand_lists);
    defer res.deinit();

    try testing.expectEqual(Decision.match, res.entities[0].decision);
    try testing.expectEqualStrings("person/ada_lovelace", res.entities[0].doc_ref.key);
    try testing.expect(res.entities[0].confidence > 0.9);
}

test "type_must_match prevents a cross-type link and mints a new entity" {
    var resolver = try Resolver.parse(testing.allocator,
        \\{ "table": "entities", "key_template": "{{ slug _entity.text }}",
        \\  "scorer": {
        \\    "comparisons": [
        \\      { "name": "name", "left": "canonical_text", "right": "canonical_name",
        \\        "levels": [ { "when": "exact", "weight": 8.0 }, { "else": true, "weight": -6.0 } ] }
        \\    ],
        \\    "combine": { "bias": -3.0 }, "decision": { "match": 0.9 }
        \\  } }
    );
    defer resolver.deinit();

    var cand_fields = [_]matcher.Field{.{ .name = "canonical_name", .value = .{ .text = "Ada Lovelace" } }};
    const cands = [_]Candidate{.{
        .doc_ref = .{ .table = "entities", .key = "org/ada_lovelace" },
        .label = "Org", // different type than the mention
        .record = .{ .fields = &cand_fields },
    }};
    const cand_lists = [_][]const Candidate{&cands};
    const entities = [_]ExtractedEntity{.{ .local_id = "e0", .label = "Person", .text = "Ada Lovelace" }};

    var res = try resolver.resolve(testing.allocator, 1, &entities, &cand_lists);
    defer res.deinit();

    try testing.expectEqual(Decision.new, res.entities[0].decision);
    try testing.expectEqualStrings("ada_lovelace", res.entities[0].doc_ref.key);
}

test "resolution artifact serializes to the documented schema" {
    var resolver = try Resolver.parse(testing.allocator,
        \\{ "table": "entities", "key_template": "{{ slug _entity.text }}" }
    );
    defer resolver.deinit();

    const entities = [_]ExtractedEntity{.{ .local_id = "e0", .label = "Person", .text = "Ada Lovelace" }};
    var res = try resolver.resolve(testing.allocator, 42, &entities, &[_][]const Candidate{});
    defer res.deinit();

    const json = try res.toJson(testing.allocator);
    defer testing.allocator.free(json);

    // Round-trip to confirm it is valid and well-shaped.
    var parsed = try std.json.parseFromSlice(std.json.Value, testing.allocator, json, .{});
    defer parsed.deinit();
    const obj = parsed.value.object;
    try testing.expectEqual(@as(i64, 42), obj.get("config_generation").?.integer);
    const ents = obj.get("entities").?.array.items;
    try testing.expectEqual(@as(usize, 1), ents.len);
    try testing.expectEqualStrings("e0", ents[0].object.get("local_id").?.string);
    try testing.expectEqualStrings("new", ents[0].object.get("decision").?.string);
    try testing.expectEqualStrings("ada_lovelace", ents[0].object.get("doc_ref").?.object.get("key").?.string);
    try testing.expectEqualStrings("Ada Lovelace", ents[0].object.get("canonical_name").?.string);
    try testing.expectEqualStrings("Ada Lovelace", ents[0].object.get("surface_form").?.string);
}

test "invalid resolver configs are rejected" {
    try testing.expectError(error.MissingTable, Resolver.parse(testing.allocator,
        \\{ "key_template": "{{ slug _entity.text }}" }
    ));
    try testing.expectError(error.MissingKeyTemplate, Resolver.parse(testing.allocator,
        \\{ "table": "entities" }
    ));
}

test "unknown template variables and helpers fail closed" {
    var resolver = try Resolver.parse(testing.allocator,
        \\{ "table": "entities", "key_template": "{{ bogus _entity.text }}" }
    );
    defer resolver.deinit();
    const entities = [_]ExtractedEntity{.{ .local_id = "e0", .label = "Person", .text = "Ada" }};
    try testing.expectError(error.InvalidTemplate, resolver.resolve(testing.allocator, 1, &entities, &[_][]const Candidate{}));
}

const extraction_json =
    \\{ "entities": [
    \\    { "id": "e0", "label": "person", "text": "Ada Lovelace", "spans": [{ "start": 0, "end": 12 }] },
    \\    { "id": "e1", "label": "org", "text": "Antfly" }
    \\  ],
    \\  "relations": [ { "type": "works_at", "source": { "entity_id": "e0" }, "target": { "entity_id": "e1" } } ]
    \\}
;

test "parseExtractionEntities reads the documented extraction shape" {
    var parsed = try parseExtractionEntities(testing.allocator, extraction_json);
    defer parsed.deinit();
    try testing.expectEqual(@as(usize, 2), parsed.entities.len);
    try testing.expectEqualStrings("e0", parsed.entities[0].local_id);
    try testing.expectEqualStrings("person", parsed.entities[0].label);
    try testing.expectEqualStrings("Ada Lovelace", parsed.entities[0].text);
    try testing.expectEqualStrings("Antfly", parsed.entities[1].text);
}

test "parseExtractionEntities assigns positional local ids to id-less extractor entities" {
    // GLiNER2.5 boundary responses carry no per-entity ids; relations
    // reference entities positionally via `entity_index`, and "score" is the
    // extractor's confidence spelling.
    var parsed = try parseExtractionEntities(testing.allocator,
        \\{
        \\  "entities": [
        \\    {"label": "component", "text": "metadata server", "score": 0.83, "start": 4, "end": 19},
        \\    {"label": "test", "text": "VOPR", "score": 0.98, "start": 45, "end": 49}
        \\  ],
        \\  "relations": [
        \\    {"type": "tested_by", "source": {"entity_index": 0}, "target": {"entity_index": 1}, "score": 0.9}
        \\  ]
        \\}
    );
    defer parsed.deinit();
    try testing.expectEqual(@as(usize, 2), parsed.entities.len);
    try testing.expectEqualStrings("0", parsed.entities[0].local_id);
    try testing.expectEqualStrings("metadata server", parsed.entities[0].text);
    try testing.expectEqual(@as(f64, 0.83), parsed.entities[0].confidence);
    try testing.expectEqualStrings("1", parsed.entities[1].local_id);
    try testing.expectEqualStrings("VOPR", parsed.entities[1].text);
}

test "event identity composes participants and predicate across wordings" {
    // Two artifacts describe the same event with different sentence wording.
    // The per-sentence hash diverges; the compositional identity converges.
    const artifact_a =
        \\{
        \\  "entities": [
        \\    {"id": "e0", "label": "person", "text": "Ada Lovelace"},
        \\    {"id": "e1", "label": "person", "text": "Charles Babbage"},
        \\    {"id": "v0", "label": "event", "text": "Ada Lovelace met Charles Babbage at a salon.", "predicate": "meet"}
        \\  ],
        \\  "relations": [
        \\    {"type": "participates_in", "source": "e0", "target": "v0"},
        \\    {"type": "participates_in", "source": "e1", "target": "v0"}
        \\  ]
        \\}
    ;
    const artifact_b =
        \\{
        \\  "entities": [
        \\    {"id": "e0", "label": "person", "text": "Charles Babbage"},
        \\    {"id": "e1", "label": "person", "text": "Ada Lovelace"},
        \\    {"id": "v9", "label": "event", "text": "Babbage and Lovelace were introduced.", "predicate": "meet"}
        \\  ],
        \\  "relations": [
        \\    {"type": "participates_in", "source": "e0", "target": "v9"},
        \\    {"type": "participates_in", "source": "e1", "target": "v9"}
        \\  ]
        \\}
    ;
    var parsed_a = try parseExtractionEntities(testing.allocator, artifact_a);
    defer parsed_a.deinit();
    var parsed_b = try parseExtractionEntities(testing.allocator, artifact_b);
    defer parsed_b.deinit();

    try testing.expectEqualStrings("ada_lovelace,charles_babbage|meet", parsed_a.entities[2].event_identity);
    try testing.expectEqualStrings(parsed_a.entities[2].event_identity, parsed_b.entities[2].event_identity);

    // Same participants, different action: distinct identities.
    const artifact_c =
        \\{
        \\  "entities": [
        \\    {"id": "e0", "label": "person", "text": "Ada Lovelace"},
        \\    {"id": "e1", "label": "person", "text": "Charles Babbage"},
        \\    {"id": "v0", "label": "event", "text": "Ada Lovelace hired Charles Babbage.", "predicate": "hire"}
        \\  ],
        \\  "relations": [
        \\    {"type": "participates_in", "source": "e0", "target": "v0"},
        \\    {"type": "participates_in", "source": "e1", "target": "v0"}
        \\  ]
        \\}
    ;
    var parsed_c = try parseExtractionEntities(testing.allocator, artifact_c);
    defer parsed_c.deinit();
    try testing.expect(!std.mem.eql(u8, parsed_a.entities[2].event_identity, parsed_c.entities[2].event_identity));

    // No participants keeps the identity empty — the template variable then
    // degrades to the mention text (the legacy per-sentence identity),
    // identically with or without a relations array, and EVEN WITH a
    // predicate: "|meet" alone would merge every participant-less meeting
    // in the corpus into one node.
    const artifact_d =
        \\{"entities": [{"id": "v0", "label": "event", "text": "Something happened.", "predicate": "happen"}]}
    ;
    var parsed_d = try parseExtractionEntities(testing.allocator, artifact_d);
    defer parsed_d.deinit();
    try testing.expectEqualStrings("", parsed_d.entities[0].event_identity);
    const artifact_e =
        \\{"entities": [{"id": "v0", "label": "event", "text": "Something happened.", "predicate": "happen"}], "relations": []}
    ;
    var parsed_e = try parseExtractionEntities(testing.allocator, artifact_e);
    defer parsed_e.deinit();
    try testing.expectEqualStrings("", parsed_e.entities[0].event_identity);
    // Event-event relations (all mentions labeled event) contribute no
    // participants, so verb-sharing events keep distinct sentence identities.
    const artifact_f =
        \\{
        \\  "entities": [
        \\    {"id": "v0", "label": "event", "text": "Ada met Babbage.", "predicate": "meet"},
        \\    {"id": "v1", "label": "event", "text": "Curie met Langevin.", "predicate": "meet"}
        \\  ],
        \\  "relations": [{"type": "before", "source": "v0", "target": "v1"}]
        \\}
    ;
    var parsed_f = try parseExtractionEntities(testing.allocator, artifact_f);
    defer parsed_f.deinit();
    try testing.expectEqualStrings("", parsed_f.entities[0].event_identity);
    try testing.expectEqualStrings("", parsed_f.entities[1].event_identity);
}

test "event identity composes canonical participant keys from a resolution map" {
    // "A. Lovelace" resolved (merged) into entity/ada_lovelace: identity must
    // follow the survivor key, not the stale surface-form slug.
    const artifact =
        \\{
        \\  "entities": [
        \\    {"id": "e0", "label": "person", "text": "A. Lovelace"},
        \\    {"id": "e1", "label": "person", "text": "Charles Babbage"},
        \\    {"id": "v0", "label": "event", "text": "A. Lovelace met Charles Babbage.", "predicate": "meet"}
        \\  ],
        \\  "relations": [
        \\    {"type": "participates_in", "source": "e0", "target": "v0"},
        \\    {"type": "participates_in", "source": "e1", "target": "v0"}
        \\  ]
        \\}
    ;
    const resolutions =
        \\{
        \\  "e0": {"key": "entity/ada_lovelace", "table": "entities"},
        \\  "e1": {"key": "entity/charles_babbage", "table": "entities"}
        \\}
    ;
    var resolved = try parseExtractionEntitiesWithResolutions(testing.allocator, artifact, resolutions);
    defer resolved.deinit();
    try testing.expectEqualStrings("ada_lovelace,charles_babbage|meet", resolved.entities[2].event_identity);

    // Without the map the identity uses the raw mention slug: the two agree
    // exactly when the entity key template minted the same slug (the
    // no-merge fast path re-resolves to identical bytes), and diverge to the
    // survivor only when a merge actually moved the mention.
    var unresolved = try parseExtractionEntities(testing.allocator, artifact);
    defer unresolved.deinit();
    try testing.expectEqualStrings("a_lovelace,charles_babbage|meet", unresolved.entities[2].event_identity);

    // A partial map falls back per participant, and an artifact carrying the
    // materializer-injected `_entities` map composes the same way without an
    // explicit sibling map.
    const partial =
        \\{"e1": {"key": "entity/charles_babbage", "table": "entities"}}
    ;
    var partially = try parseExtractionEntitiesWithResolutions(testing.allocator, artifact, partial);
    defer partially.deinit();
    try testing.expectEqualStrings("a_lovelace,charles_babbage|meet", partially.entities[2].event_identity);

    const injected =
        \\{
        \\  "entities": [
        \\    {"id": "e0", "label": "person", "text": "A. Lovelace"},
        \\    {"id": "v0", "label": "event", "text": "A. Lovelace spoke.", "predicate": "speak"}
        \\  ],
        \\  "relations": [{"type": "participates_in", "source": "e0", "target": "v0"}],
        \\  "_entities": {"e0": {"key": "entity/ada_lovelace", "table": "entities"}}
        \\}
    ;
    var embedded = try parseExtractionEntities(testing.allocator, injected);
    defer embedded.deinit();
    try testing.expectEqualStrings("ada_lovelace|speak", embedded.entities[1].event_identity);
}

test "event identity template variable renders through the hash helper" {
    var resolver = try Resolver.parse(testing.allocator,
        \\{ "table": "events", "key_template": "event/{{ hash _entity.event_identity }}", "labels": ["event"] }
    );
    defer resolver.deinit();

    const with_identity = [_]ExtractedEntity{.{
        .local_id = "v0",
        .label = "event",
        .text = "Ada met Babbage.",
        .event_identity = "ada_lovelace,charles_babbage|meet",
    }};
    var res_a = try resolver.resolve(testing.allocator, 1, &with_identity, &[_][]const Candidate{});
    defer res_a.deinit();

    const reworded = [_]ExtractedEntity{.{
        .local_id = "v3",
        .label = "event",
        .text = "Babbage and Lovelace were introduced.",
        .event_identity = "ada_lovelace,charles_babbage|meet",
    }};
    var res_b = try resolver.resolve(testing.allocator, 1, &reworded, &[_][]const Candidate{});
    defer res_b.deinit();
    try testing.expectEqualStrings(res_a.entities[0].doc_ref.key, res_b.entities[0].doc_ref.key);

    // Without relation context the variable degrades to the mention text.
    const bare = [_]ExtractedEntity{.{ .local_id = "v0", .label = "event", .text = "Something happened." }};
    var res_c = try resolver.resolve(testing.allocator, 1, &bare, &[_][]const Candidate{});
    defer res_c.deinit();
    try testing.expect(std.mem.startsWith(u8, res_c.entities[0].doc_ref.key, "event/"));
}

test "parseExtractionEntities reads a dedicated mention artifact" {
    var parsed = try parseExtractionEntities(testing.allocator,
        \\{
        \\  "_schema": "antfly.entity_mention.v1",
        \\  "local_id": "m0",
        \\  "label": "person",
        \\  "text": "Ada Lovelace",
        \\  "confidence": 0.82
        \\}
    );
    defer parsed.deinit();
    try testing.expectEqual(@as(usize, 1), parsed.entities.len);
    try testing.expectEqualStrings("m0", parsed.entities[0].local_id);
    try testing.expectEqualStrings("person", parsed.entities[0].label);
    try testing.expectEqualStrings("Ada Lovelace", parsed.entities[0].text);
    try testing.expectEqual(@as(f64, 0.82), parsed.entities[0].confidence);
}

/// Minimal in-memory ArtifactStore for tests.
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

    fn store(self: *MapStore) ArtifactStore {
        return .{ .ptr = self, .vtable = &vtable };
    }

    const vtable = ArtifactStore.VTable{ .get = get, .put = put, .delete = delete };

    fn get(ptr: *anyopaque, allocator: std.mem.Allocator, key: []const u8) anyerror!?[]u8 {
        const self: *MapStore = @ptrCast(@alignCast(ptr));
        const v = self.map.get(key) orelse return null;
        return try allocator.dupe(u8, v);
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

test "resolution stage writes, then skips when unchanged" {
    var resolver = try Resolver.parse(testing.allocator,
        \\{ "table": "entities", "key_template": "{{ lower _entity.label }}/{{ slug _entity.text }}" }
    );
    defer resolver.deinit();

    var map = MapStore{ .alloc = testing.allocator };
    defer map.deinit();
    try map.store().put("ext:doc1", extraction_json);

    const stage = ResolutionStage{ .resolver = &resolver, .config_generation = 3 };

    try testing.expectEqual(RunResult.written, try stage.run(testing.allocator, map.store(), null, "ext:doc1", "res:doc1"));
    // Idempotent replay: same input -> no rewrite.
    try testing.expectEqual(RunResult.unchanged, try stage.run(testing.allocator, map.store(), null, "ext:doc1", "res:doc1"));

    const stored = (try map.store().get(testing.allocator, "res:doc1")).?;
    defer testing.allocator.free(stored);
    var parsed = try std.json.parseFromSlice(std.json.Value, testing.allocator, stored, .{});
    defer parsed.deinit();
    const ents = parsed.value.object.get("entities").?.array.items;
    try testing.expectEqual(@as(usize, 2), ents.len);
    try testing.expectEqualStrings("person/ada_lovelace", ents[0].object.get("doc_ref").?.object.get("key").?.string);
    try testing.expectEqualStrings("new", ents[0].object.get("decision").?.string);
}

test "label-routed resolvers partition one extraction artifact" {
    // The AutoSchemaKG event/entity split: one artifact carries both event
    // mentions and entity mentions; an `event`-labeled resolver and a
    // catch-all... the catch-all consumes everything, so the entity resolver
    // must not double-resolve events. Partition = event resolver takes
    // label "event"; the entity resolver lists the entity labels explicitly.
    const kg_extraction =
        \\{ "entities": [
        \\  { "id": "e0", "label": "person", "text": "Ada Lovelace" },
        \\  { "id": "v0", "label": "event", "text": "Ada Lovelace writes the first program" }
        \\] }
    ;

    var event_resolver = try Resolver.parse(testing.allocator,
        \\{ "table": "events", "key_template": "event/{{ hash _entity.text }}", "labels": ["event"] }
    );
    defer event_resolver.deinit();
    var entity_resolver = try Resolver.parse(testing.allocator,
        \\{ "table": "entities", "key_template": "{{ lower _entity.label }}/{{ slug _entity.text }}", "labels": ["person", "org"] }
    );
    defer entity_resolver.deinit();

    var map = MapStore{ .alloc = testing.allocator };
    defer map.deinit();
    try map.store().put("ext:doc1", kg_extraction);

    const event_stage = ResolutionStage{ .resolver = &event_resolver, .config_generation = 1 };
    const entity_stage = ResolutionStage{ .resolver = &entity_resolver, .config_generation = 1 };
    try testing.expectEqual(RunResult.written, try event_stage.run(testing.allocator, map.store(), null, "ext:doc1", "res:events"));
    try testing.expectEqual(RunResult.written, try entity_stage.run(testing.allocator, map.store(), null, "ext:doc1", "res:entities"));

    const events_res = (try map.store().get(testing.allocator, "res:events")).?;
    defer testing.allocator.free(events_res);
    var events_parsed = try std.json.parseFromSlice(std.json.Value, testing.allocator, events_res, .{});
    defer events_parsed.deinit();
    const event_ents = events_parsed.value.object.get("entities").?.array.items;
    try testing.expectEqual(@as(usize, 1), event_ents.len);
    try testing.expectEqualStrings("v0", event_ents[0].object.get("local_id").?.string);
    try testing.expectEqualStrings("events", event_ents[0].object.get("doc_ref").?.object.get("table").?.string);

    const entities_res = (try map.store().get(testing.allocator, "res:entities")).?;
    defer testing.allocator.free(entities_res);
    var entities_parsed = try std.json.parseFromSlice(std.json.Value, testing.allocator, entities_res, .{});
    defer entities_parsed.deinit();
    const entity_ents = entities_parsed.value.object.get("entities").?.array.items;
    try testing.expectEqual(@as(usize, 1), entity_ents.len);
    try testing.expectEqualStrings("e0", entity_ents[0].object.get("local_id").?.string);
    try testing.expectEqualStrings("person/ada_lovelace", entity_ents[0].object.get("doc_ref").?.object.get("key").?.string);
}

test "resolution stage clears the artifact when the source is gone" {
    var resolver = try Resolver.parse(testing.allocator,
        \\{ "table": "entities", "key_template": "{{ slug _entity.text }}" }
    );
    defer resolver.deinit();

    var map = MapStore{ .alloc = testing.allocator };
    defer map.deinit();
    try map.store().put("ext:doc1", extraction_json);

    const stage = ResolutionStage{ .resolver = &resolver, .config_generation = 1 };
    _ = try stage.run(testing.allocator, map.store(), null, "ext:doc1", "res:doc1");
    try testing.expect(map.map.contains("res:doc1"));

    // Source deleted -> resolution cleared.
    try map.store().delete("ext:doc1");
    try testing.expectEqual(RunResult.cleared, try stage.run(testing.allocator, map.store(), null, "ext:doc1", "res:doc1"));
    try testing.expect(!map.map.contains("res:doc1"));
    // Nothing left to clear.
    try testing.expectEqual(RunResult.source_missing, try stage.run(testing.allocator, map.store(), null, "ext:doc1", "res:doc1"));
}

/// Test candidate provider that offers one fixed entity for a given label.
const FixedCandidate = struct {
    doc_ref: DocRef,
    label: []const u8,
    name: []const u8,

    fn provider(self: *FixedCandidate) CandidateProvider {
        return .{ .ptr = self, .vtable = &vtable };
    }

    const vtable = CandidateProvider.VTable{ .candidates_for = candidatesFor };

    fn candidatesFor(
        ptr: *anyopaque,
        allocator: std.mem.Allocator,
        entity: ExtractedEntity,
        out: *std.ArrayListUnmanaged(Candidate),
    ) anyerror!void {
        const self: *FixedCandidate = @ptrCast(@alignCast(ptr));
        _ = entity;
        const fields = try allocator.alloc(matcher.Field, 1);
        fields[0] = .{ .name = "canonical_name", .value = .{ .text = try allocator.dupe(u8, self.name) } };
        try out.append(allocator, .{ .doc_ref = self.doc_ref, .label = self.label, .record = .{ .fields = fields } });
    }
};

test "resolution stage links to a candidate supplied by the provider" {
    var resolver = try Resolver.parse(testing.allocator,
        \\{ "table": "entities", "key_template": "{{ slug _entity.text }}",
        \\  "scorer": {
        \\    "comparisons": [
        \\      { "name": "name", "left": "canonical_text", "right": "canonical_name",
        \\        "levels": [ { "when": "exact", "weight": 8.0 }, { "else": true, "weight": -6.0 } ] }
        \\    ],
        \\    "combine": { "bias": -3.0 }, "decision": { "match": 0.9 }
        \\  } }
    );
    defer resolver.deinit();

    var map = MapStore{ .alloc = testing.allocator };
    defer map.deinit();
    try map.store().put("ext:doc1",
        \\{ "entities": [ { "id": "e0", "label": "person", "text": "Ada Lovelace" } ] }
    );

    var candidate = FixedCandidate{
        .doc_ref = .{ .table = "entities", .key = "person/ada_lovelace" },
        .label = "person",
        .name = "Ada Lovelace",
    };
    const stage = ResolutionStage{ .resolver = &resolver, .config_generation = 1 };
    try testing.expectEqual(RunResult.written, try stage.run(testing.allocator, map.store(), candidate.provider(), "ext:doc1", "res:doc1"));

    const stored = (try map.store().get(testing.allocator, "res:doc1")).?;
    defer testing.allocator.free(stored);
    var parsed = try std.json.parseFromSlice(std.json.Value, testing.allocator, stored, .{});
    defer parsed.deinit();
    const ent = parsed.value.object.get("entities").?.array.items[0].object;
    try testing.expectEqualStrings("match", ent.get("decision").?.string);
    try testing.expectEqualStrings("person/ada_lovelace", ent.get("doc_ref").?.object.get("key").?.string);
    try testing.expectEqualStrings("Ada Lovelace", ent.get("canonical_name").?.string);
    try testing.expectEqualStrings("Ada Lovelace", ent.get("surface_form").?.string);
}

const FixedOverride = struct {
    local_id: []const u8,
    override: Override,

    fn provider(self: *FixedOverride) OverrideProvider {
        return .{ .ptr = self, .override_for = overrideFor };
    }
    fn overrideFor(ptr: *anyopaque, local_id: []const u8) ?Override {
        const self: *FixedOverride = @ptrCast(@alignCast(ptr));
        return if (std.mem.eql(u8, local_id, self.local_id)) self.override else null;
    }
};

test "a human-curation override replaces the resolver's decision for a mention" {
    var resolver = try Resolver.initFromParts(testing.allocator, "entities", "{{ slug _entity.text }}", .{}, true, "");
    defer resolver.deinit();

    var map = MapStore{ .alloc = testing.allocator };
    defer map.deinit();
    try map.store().put("ext:doc1",
        \\{ "entities": [ { "id": "e0", "label": "person", "text": "Ada Lovelace" } ] }
    );

    // Deterministic resolver would mint "ada_lovelace" (decision new); the
    // curator links it to an existing canonical entity instead.
    var override = FixedOverride{
        .local_id = "e0",
        .override = .{ .decision = .match, .table = "entities", .key = "person/ada_lovelace" },
    };
    const stage = ResolutionStage{ .resolver = &resolver, .config_generation = 1, .overrides = override.provider() };
    try testing.expectEqual(RunResult.written, try stage.run(testing.allocator, map.store(), null, "ext:doc1", "res:doc1"));

    const stored = (try map.store().get(testing.allocator, "res:doc1")).?;
    defer testing.allocator.free(stored);
    var parsed = try std.json.parseFromSlice(std.json.Value, testing.allocator, stored, .{});
    defer parsed.deinit();
    const ent = parsed.value.object.get("entities").?.array.items[0].object;
    try testing.expectEqualStrings("match", ent.get("decision").?.string);
    try testing.expectEqualStrings("person/ada_lovelace", ent.get("doc_ref").?.object.get("key").?.string);
}

const MergedCandidate = struct {
    doc_ref: DocRef,
    label: []const u8,
    name: []const u8,
    merged_into: []const u8,
    survivor_name: []const u8,

    fn provider(self: *MergedCandidate) CandidateProvider {
        return .{ .ptr = self, .vtable = &vtable };
    }
    const vtable = CandidateProvider.VTable{ .candidates_for = candidatesFor };
    fn candidatesFor(
        ptr: *anyopaque,
        allocator: std.mem.Allocator,
        entity: ExtractedEntity,
        out: *std.ArrayListUnmanaged(Candidate),
    ) anyerror!void {
        const self: *MergedCandidate = @ptrCast(@alignCast(ptr));
        _ = entity;
        const fields = try allocator.alloc(matcher.Field, 2);
        fields[0] = .{ .name = "canonical_name", .value = .{ .text = try allocator.dupe(u8, self.name) } };
        fields[1] = .{ .name = "merged_into", .value = .{ .text = try allocator.dupe(u8, self.merged_into) } };
        const survivor_fields = try allocator.alloc(matcher.Field, 1);
        survivor_fields[0] = .{ .name = "canonical_name", .value = .{ .text = try allocator.dupe(u8, self.survivor_name) } };
        try out.append(allocator, .{
            .doc_ref = self.doc_ref,
            .label = self.label,
            .record = .{ .fields = fields },
            .resolved_doc_ref = .{ .table = self.doc_ref.table, .key = self.merged_into },
            .resolved_record = .{ .fields = survivor_fields },
        });
    }
};

test "resolution follows a candidate's merged_into redirect to the survivor" {
    var resolver = try Resolver.parse(testing.allocator,
        \\{ "table": "entities", "key_template": "{{ slug _entity.text }}",
        \\  "scorer": {
        \\    "comparisons": [
        \\      { "name": "name", "left": "canonical_text", "right": "canonical_name",
        \\        "levels": [ { "when": "exact", "weight": 8.0 }, { "else": true, "weight": -6.0 } ] }
        \\    ],
        \\    "combine": { "bias": -3.0 }, "decision": { "match": 0.9 }
        \\  } }
    );
    defer resolver.deinit();

    var map = MapStore{ .alloc = testing.allocator };
    defer map.deinit();
    try map.store().put("ext:doc1",
        \\{ "entities": [ { "id": "e0", "label": "person", "text": "Ada Lovelace" } ] }
    );

    // The blocked candidate is a merged-away duplicate pointing at the survivor.
    var candidate = MergedCandidate{
        .doc_ref = .{ .table = "entities", .key = "person/ada_dup" },
        .label = "person",
        .name = "Ada Lovelace",
        .merged_into = "person/ada_lovelace",
        .survivor_name = "Augusta Ada King",
    };
    const stage = ResolutionStage{ .resolver = &resolver, .config_generation = 1 };
    try testing.expectEqual(RunResult.written, try stage.run(testing.allocator, map.store(), candidate.provider(), "ext:doc1", "res:doc1"));

    const stored = (try map.store().get(testing.allocator, "res:doc1")).?;
    defer testing.allocator.free(stored);
    var parsed = try std.json.parseFromSlice(std.json.Value, testing.allocator, stored, .{});
    defer parsed.deinit();
    const ent = parsed.value.object.get("entities").?.array.items[0].object;
    try testing.expectEqualStrings("match", ent.get("decision").?.string);
    // Resolved to the survivor, not the merged-away duplicate.
    try testing.expectEqualStrings("person/ada_lovelace", ent.get("doc_ref").?.object.get("key").?.string);
    try testing.expectEqualStrings("Augusta Ada King", ent.get("canonical_name").?.string);
    try testing.expectEqualStrings("Ada Lovelace", ent.get("surface_form").?.string);
}

test "resolution reviews a merged_into redirect when the survivor record is unavailable" {
    var resolver = try Resolver.parse(testing.allocator,
        \\{ "table": "entities", "key_template": "{{ lower _entity.label }}/{{ slug _entity.text }}",
        \\  "scorer": {
        \\    "comparisons": [
        \\      { "name": "name", "left": "canonical_text", "right": "canonical_name",
        \\        "levels": [ { "when": "exact", "weight": 8.0 }, { "else": true, "weight": -6.0 } ] }
        \\    ],
        \\    "combine": { "bias": -3.0 }, "decision": { "match": 0.9 }
        \\  } }
    );
    defer resolver.deinit();

    const entities = [_]ExtractedEntity{.{ .local_id = "e0", .label = "person", .text = "Ada Lovelace" }};
    var fields = [_]matcher.Field{
        .{ .name = "canonical_name", .value = .{ .text = "Ada Lovelace" } },
        .{ .name = "merged_into", .value = .{ .text = "person/ada_canonical" } },
    };
    const cands = [_]Candidate{.{
        .doc_ref = .{ .table = "entities", .key = "person/ada_dup" },
        .label = "person",
        .record = .{ .fields = &fields },
        .resolved_doc_ref = .{ .table = "entities", .key = "person/ada_canonical" },
    }};
    const cand_lists = [_][]const Candidate{&cands};

    var res = try resolver.resolve(testing.allocator, 1, &entities, &cand_lists);
    defer res.deinit();

    try testing.expectEqual(Decision.review, res.entities[0].decision);
    try testing.expectEqualStrings("person/ada_lovelace", res.entities[0].doc_ref.key);
    try testing.expectEqualStrings("Ada Lovelace", res.entities[0].canonical_name);
}

const FixedVectorCandidate = struct {
    doc_ref: DocRef,
    label: []const u8,
    vector: []const f32,

    fn provider(self: *FixedVectorCandidate) CandidateProvider {
        return .{ .ptr = self, .vtable = &vtable };
    }
    const vtable = CandidateProvider.VTable{ .candidates_for = candidatesFor };
    fn candidatesFor(
        ptr: *anyopaque,
        allocator: std.mem.Allocator,
        entity: ExtractedEntity,
        out: *std.ArrayListUnmanaged(Candidate),
    ) anyerror!void {
        const self: *FixedVectorCandidate = @ptrCast(@alignCast(ptr));
        _ = entity;
        const fields = try allocator.alloc(matcher.Field, 1);
        fields[0] = .{ .name = "name_embedding", .value = .{ .vector = try allocator.dupe(f32, self.vector) } };
        try out.append(allocator, .{ .doc_ref = self.doc_ref, .label = self.label, .record = .{ .fields = fields } });
    }
};

const FakeMentionEmbedder = struct {
    vector: []const f32,
    calls: usize = 0,

    fn mentionEmbedder(self: *FakeMentionEmbedder) MentionEmbedder {
        return .{ .ptr = self, .embed_fn = embed };
    }
    fn embed(ptr: *anyopaque, alloc: std.mem.Allocator, text: []const u8) anyerror!?[]const f32 {
        _ = text;
        const self: *FakeMentionEmbedder = @ptrCast(@alignCast(ptr));
        self.calls += 1;
        return try alloc.dupe(f32, self.vector);
    }
};

test "resolution stage backfills a mention embedding so cosine blocking links" {
    var resolver = try Resolver.parse(testing.allocator,
        \\{ "table": "entities", "key_template": "{{ lower _entity.label }}/{{ slug _entity.text }}",
        \\  "scorer": {
        \\    "comparisons": [
        \\      { "name": "emb", "left": "name_embedding", "right": "name_embedding",
        \\        "levels": [ { "when": "cosine > 0.9", "weight": 8.0 }, { "else": true, "weight": -6.0 } ] }
        \\    ],
        \\    "combine": { "bias": -3.0 }, "decision": { "match": 0.9 }
        \\  } }
    );
    defer resolver.deinit();

    var map = MapStore{ .alloc = testing.allocator };
    defer map.deinit();
    // Extraction carries no embedding; the stage must backfill it.
    try map.store().put("ext:doc1",
        \\{ "entities": [ { "id": "e0", "label": "person", "text": "Ada Lovelace" } ] }
    );

    const vec = [_]f32{ 0.1, 0.2, 0.3, 0.4 };
    var candidate = FixedVectorCandidate{
        .doc_ref = .{ .table = "entities", .key = "person/ada_lovelace" },
        .label = "person",
        .vector = vec[0..],
    };

    // Without an embedder, the mention has no vector: cosine cannot match, so a
    // new key is minted instead of linking.
    {
        const stage = ResolutionStage{ .resolver = &resolver, .config_generation = 1 };
        try testing.expectEqual(RunResult.written, try stage.run(testing.allocator, map.store(), candidate.provider(), "ext:doc1", "res:none"));
        const stored = (try map.store().get(testing.allocator, "res:none")).?;
        defer testing.allocator.free(stored);
        var parsed = try std.json.parseFromSlice(std.json.Value, testing.allocator, stored, .{});
        defer parsed.deinit();
        try testing.expectEqualStrings("new", parsed.value.object.get("entities").?.array.items[0].object.get("decision").?.string);
    }

    // With the embedder backfilling the mention vector, cosine matches the
    // candidate and the mention links to the existing entity.
    {
        var embedder = FakeMentionEmbedder{ .vector = vec[0..] };
        const stage = ResolutionStage{ .resolver = &resolver, .config_generation = 1, .embedder = embedder.mentionEmbedder() };
        try testing.expectEqual(RunResult.written, try stage.run(testing.allocator, map.store(), candidate.provider(), "ext:doc1", "res:emb"));
        try testing.expect(embedder.calls >= 1);
        const stored = (try map.store().get(testing.allocator, "res:emb")).?;
        defer testing.allocator.free(stored);
        var parsed = try std.json.parseFromSlice(std.json.Value, testing.allocator, stored, .{});
        defer parsed.deinit();
        const ent = parsed.value.object.get("entities").?.array.items[0].object;
        try testing.expectEqualStrings("match", ent.get("decision").?.string);
        try testing.expectEqualStrings("person/ada_lovelace", ent.get("doc_ref").?.object.get("key").?.string);
    }
}

test "resolution durable doc ref binding round trips without changing its logical table" {
    const alloc = testing.allocator;
    var parsed = try parseResolution(alloc, "{\"config_generation\":1,\"entities\":[{\"local_id\":\"e1\",\"doc_ref\":{\"table\":\"entities\",\"key\":\"person/ada\",\"storage_table\":\"table:original\"},\"confidence\":1,\"decision\":\"new\",\"label\":\"person\",\"canonical_name\":\"Ada\",\"surface_form\":\"Ada\"}]}");
    defer parsed.deinit();
    try testing.expectEqualStrings("entities", parsed.entities[0].doc_ref.table);
    try testing.expectEqualStrings("table:original", parsed.entities[0].doc_ref.storage_table.?);
    const value: Resolution = .{ .arena = undefined, .config_generation = parsed.config_generation, .entities = parsed.entities };
    const encoded = try value.toJson(alloc);
    defer alloc.free(encoded);
    var replay = try parseResolution(alloc, encoded);
    defer replay.deinit();
    try testing.expectEqualStrings("table:original", replay.entities[0].doc_ref.storage_table.?);
}

test "deterministic resolution consults aliases without embedding IO and retains destination binding" {
    const alloc = testing.allocator;
    const Ports = struct {
        reads: usize = 0,
        embeddings: usize = 0,
        bindings: usize = 0,
        fn candidates(ptr: *anyopaque, _: std.mem.Allocator, _: ExtractedEntity, _: *std.ArrayListUnmanaged(Candidate)) anyerror!void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.reads += 1;
            return;
        }
        fn embed(ptr: *anyopaque, _: std.mem.Allocator, _: []const u8) anyerror!?[]const f32 {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.embeddings += 1;
            return error.TestUnexpectedEmbedding;
        }
        fn bind(ptr: *anyopaque, _: []const u8) anyerror!?[]const u8 {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.bindings += 1;
            return "table:original";
        }
    };
    var ports: Ports = .{};
    var resolver = try Resolver.initFromParts(alloc, "entities", "{{ slug _entity.text }}", .{}, false, "");
    defer resolver.deinit();
    var store = MapStore{ .alloc = alloc };
    defer store.deinit();
    try store.store().put("extraction", "{\"entities\":[{\"id\":\"one\",\"label\":\"person\",\"text\":\"Ada\"}]}");
    const stage = ResolutionStage{
        .resolver = &resolver,
        .config_generation = 1,
        .embedder = .{ .ptr = &ports, .embed_fn = Ports.embed },
        .doc_ref_binding = .{ .ptr = &ports, .bind = Ports.bind },
    };
    const result = (try stage.computeAlloc(alloc, store.store(), .{ .ptr = &ports, .vtable = &.{ .candidates_for = Ports.candidates } }, "extraction")).?;
    defer alloc.free(result);
    try testing.expectEqual(@as(usize, 1), ports.reads);
    try testing.expectEqual(@as(usize, 0), ports.embeddings);
    try testing.expectEqual(@as(usize, 1), ports.bindings);
    var parsed = try parseResolution(alloc, result);
    defer parsed.deinit();
    try testing.expectEqualStrings("table:original", parsed.entities[0].doc_ref.storage_table.?);
}

test "unscored exact key reuses an existing entity" {
    var resolver = try Resolver.parse(testing.allocator,
        \\{ "table": "entities", "key_template": "{{ slug _entity.text }}" }
    );
    defer resolver.deinit();
    const candidate = Candidate{ .doc_ref = .{ .table = "entities", .key = "juniper" }, .label = "company", .record = .{ .fields = &.{} } };
    var result = try resolver.resolve(testing.allocator, 1, &.{.{ .local_id = "e0", .text = "Juniper", .label = "product" }}, &.{&.{candidate}});
    defer result.deinit();
    try testing.expectEqual(Decision.match, result.entities[0].decision);
}

test "resolution exact minted key aliases require no scorer" {
    var resolver = try Resolver.parse(testing.allocator,
        \\{ "table": "entities", "key_template": "{{ slug _entity.text }}" }
    );
    defer resolver.deinit();

    var map = MapStore{ .alloc = testing.allocator };
    defer map.deinit();
    try map.store().put("ext:doc1",
        \\{ "entities": [ { "id": "e0", "label": "person", "text": "Ada Lovelace" } ] }
    );

    // The blocked candidate is a merged-away duplicate pointing at the survivor.
    var candidate = MergedCandidate{
        .doc_ref = .{ .table = "entities", .key = "ada_lovelace" },
        .label = "person",
        .name = "Ada Lovelace",
        .merged_into = "person/ada_lovelace",
        .survivor_name = "Augusta Ada King",
    };
    const stage = ResolutionStage{ .resolver = &resolver, .config_generation = 1 };
    try testing.expectEqual(RunResult.written, try stage.run(testing.allocator, map.store(), candidate.provider(), "ext:doc1", "res:doc1"));

    const stored = (try map.store().get(testing.allocator, "res:doc1")).?;
    defer testing.allocator.free(stored);
    var parsed = try std.json.parseFromSlice(std.json.Value, testing.allocator, stored, .{});
    defer parsed.deinit();
    const ent = parsed.value.object.get("entities").?.array.items[0].object;
    try testing.expectEqualStrings("match", ent.get("decision").?.string);
    // Resolved to the survivor, not the merged-away duplicate.
    try testing.expectEqualStrings("person/ada_lovelace", ent.get("doc_ref").?.object.get("key").?.string);
    try testing.expectEqualStrings("Augusta Ada King", ent.get("canonical_name").?.string);
    try testing.expectEqualStrings("Ada Lovelace", ent.get("surface_form").?.string);
}

test "uslug normalizes Unicode identities without changing legacy ASCII keys" {
    const a = std.testing.allocator;
    const cases = [_][2][]const u8{
        .{ "Qwen3", "qwen3" },        .{ "qwen3", "qwen3" },
        .{ "Ｑｗｅｎ３", "qwen3" },
        .{ "Straße", "strasse" },
        .{ "Σίσυφος", "σίσυφοσ" },
        .{ "東京 大学", "東京_大学" },
        .{ "CAFÉ", "café" },
        .{ "Cafe\u{301}", "café" },
        .{ "한글", "한글" },
        .{ "a\u{315}\u{300}", "à\u{315}" },
        .{ "हिन्दी", "हिन्दी" },
        .{ "العَرَبِيَّة", "العَرَبِيَّة" },
        .{ "ภาษาไทย น้ำ", "ภาษาไทย_น้ํา" },
        .{ "\u{301}Hindi", "hindi" },
        .{ "ﬃ ①", "ffi_1" },
    };
    for (cases) |case| {
        const key = try renderKey(a, "entity/{{ uslug _entity.text }}", .{ .local_id = "e0", .label = "concept", .text = case[0] });
        defer a.free(key);
        const expected = try std.fmt.allocPrint(a, "entity/{s}", .{case[1]});
        defer a.free(expected);
        try std.testing.expectEqualStrings(expected, key);
    }
    const legacy = try renderKey(a, "entity/{{ slug _entity.text }}", .{ .local_id = "e0", .label = "concept", .text = "Epstein's island" });
    defer a.free(legacy);
    try std.testing.expectEqualStrings("entity/epstein_island", legacy);
    for ([_][]const u8{ "entity/{{ slug _entity.text }}", "entity/{{ uslug _entity.text }}" }) |template|
        try std.testing.expectError(error.EmptyEntityKey, renderKey(a, template, .{ .local_id = "e0", .label = "concept", .text = "!!!" }));
    try std.testing.expectError(error.EmptyEntityKey, renderKey(a, "entity/{{ slug _entity.text }}", .{ .local_id = "e0", .label = "concept", .text = "東京" }));
    try std.testing.expectError(error.InvalidUtf8, renderKey(a, "{{ uslug _entity.text }}", .{ .local_id = "e0", .label = "concept", .text = "\xff" }));
}

test "empty mention slug is isolated before candidate blocking" {
    const a = std.testing.allocator;
    var resolver = try Resolver.parse(a, "{\"table\":\"entities\",\"key_template\":\"entity/{{ uslug _entity.text }}\"}");
    defer resolver.deinit();
    const entities = [_]ExtractedEntity{
        .{ .local_id = "bad", .label = "concept", .text = "!!!" },
        .{ .local_id = "good", .label = "concept", .text = "हिन्दी" },
    };
    var resolution = try resolver.resolve(a, 1, &entities, &.{});
    defer resolution.deinit();
    try std.testing.expectEqual(@as(usize, 1), resolution.entities.len);
    try std.testing.expectEqual(@as(usize, 1), resolution.skipped_mentions);
    try std.testing.expectEqualStrings("entity/हिन्दी", resolution.entities[0].doc_ref.key);
}

test "resolver key aliases work without promoted documents and reject cycles" {
    const aliases = [_]KeyAlias{ .{ .key = "concept/qwen3", .target = "concept/qwen3_embedding" }, .{ .key = "concept/qwen3_embedding", .target = "concept/qwen" } };
    try validateAliases(&aliases);
    try testing.expectError(error.InvalidResolverAliasCycle, validateAliases(&.{ .{ .key = "a", .target = "b" }, .{ .key = "b", .target = "a" } }));
    var resolver = try Resolver.parse(testing.allocator, "{\"table\":\"default\",\"key_template\":\"concept/{{ uslug _entity.text }}\",\"aliases\":[{\"key\":\"concept/qwen3\",\"target\":\"concept/qwen3_embedding\"},{\"key\":\"concept/qwen3_embedding\",\"target\":\"concept/qwen\"}]}");
    defer resolver.deinit();
    var result = try resolver.resolve(testing.allocator, 3, &.{.{ .local_id = "q", .label = "concept", .text = "Qwen3" }}, &.{});
    defer result.deinit();
    try testing.expectEqualStrings("concept/qwen", result.entities[0].doc_ref.key);
    try testing.expectEqual(Decision.match, result.entities[0].decision);
}

test "resolver explicit aliases bypass unavailable candidate sources" {
    var resolver = try Resolver.initFromParts(testing.allocator, "default", "concept/{{ uslug _entity.text }}", .{}, true, "");
    defer resolver.deinit();
    resolver.aliases = &.{.{ .key = "concept/qwen3", .target = "concept/qwen" }};
    var store = MapStore{ .alloc = testing.allocator };
    defer store.deinit();
    try store.store().put("extraction", "{\"entities\":[{\"id\":\"e0\",\"label\":\"concept\",\"text\":\"Qwen3\"}]}");
    const Unavailable = struct {
        fn candidates(_: *anyopaque, _: std.mem.Allocator, _: ExtractedEntity, _: *std.ArrayListUnmanaged(Candidate)) anyerror!void {
            return error.Unavailable;
        }
    };
    var token: u8 = 0;
    const stage = ResolutionStage{ .resolver = &resolver, .config_generation = 1 };
    const bytes = (try stage.computeAlloc(testing.allocator, store.store(), .{ .ptr = &token, .vtable = &.{ .candidates_for = Unavailable.candidates } }, "extraction")).?;
    defer testing.allocator.free(bytes);
    var result = try parseResolution(testing.allocator, bytes);
    defer result.deinit();
    try testing.expectEqualStrings("concept/qwen", result.entities[0].doc_ref.key);
}

test "incremental resolution reuses stages and invalidates changed dependencies" {
    const a = testing.allocator;
    const Ports = struct {
        name: []const u8 = "Ada",
        vector: [2]f32 = .{ 1, 0 },
        calls: usize = 0,
        fn embed(ptr: *anyopaque, alloc: std.mem.Allocator, _: []const u8) anyerror!?[]const f32 {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            return try alloc.dupe(f32, &self.vector);
        }
        fn candidates(ptr: *anyopaque, alloc: std.mem.Allocator, _: ExtractedEntity, out: *std.ArrayListUnmanaged(Candidate)) anyerror!void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.calls += 1;
            const fields = try alloc.alloc(matcher.Field, 2);
            fields[0] = .{ .name = "canonical_name", .value = .{ .text = self.name } };
            fields[1] = .{ .name = "vector", .value = .{ .vector = &.{ 1, 0 } } };
            try out.append(alloc, .{ .doc_ref = .{ .table = "entities", .key = "canonical" }, .label = "person", .record = .{ .fields = fields } });
        }
    };
    var ports: Ports = .{};
    var resolver = try Resolver.initFromParts(a, "entities", "{{ uslug _entity.text }}", .{}, true,
        \\{"comparisons":[{"name":"name","left":"text","right":"canonical_name","levels":[{"when":"exact","weight":2},{"else":true,"weight":-2}]},{"name":"vector","left":"name_embedding","right":"vector","levels":[{"when":"cosine > 0.9","weight":2},{"else":true,"weight":-2}]}],"combine":{"bias":0},"decision":{"match":0.9}}
    );
    defer resolver.deinit();
    var memory: MapStore = .{ .alloc = a };
    defer memory.deinit();
    try memory.store().put("ext", "{\"entities\":[{\"id\":\"a\",\"text\":\"Ada\",\"label\":\"person\"}]}");
    const provider: CandidateProvider = .{ .ptr = &ports, .vtable = &.{ .candidates_for = Ports.candidates } };
    var stats: WorkStats = .{};
    var stage: ResolutionStage = .{ .resolver = &resolver, .config_generation = 1, .embedder = .{ .ptr = &ports, .embed_fn = Ports.embed }, .embedding_dependency = @as([32]u8, @splat(1)), .candidate_dependency = @as([32]u8, @splat(2)), .stats = &stats };
    try testing.expectEqual(RunResult.written, try stage.run(a, memory.store(), provider, "ext", "res"));
    try testing.expectEqual(@as(usize, 1), stats.embeddings);
    try testing.expectEqual(@as(usize, 1), stats.candidate_mentions);
    try testing.expectEqual(@as(usize, 2), stats.features.computed);
    stats = .{};
    try testing.expectEqual(RunResult.unchanged, try stage.run(a, memory.store(), provider, "ext", "res"));
    try testing.expectEqual(@as(usize, 0), stats.embeddings);
    try testing.expectEqual(@as(usize, 0), stats.candidate_mentions);
    try testing.expectEqual(@as(usize, 0), stats.features.computed);
    try testing.expectEqual(@as(usize, 2), stats.features.reused);

    // Decisions are recomputed from features; thresholds and weights are not
    // dependencies of embeddings, candidate sets, or raw comparisons.
    resolver.scorer.?.match_threshold = 0.999;
    stage.config_generation += 1;
    stats = .{};
    _ = try stage.run(a, memory.store(), provider, "ext", "res");
    const changed = (try memory.store().get(a, "res")).?;
    defer a.free(changed);
    var parsed = try parseResolution(a, changed);
    defer parsed.deinit();
    try testing.expectEqual(Decision.review, parsed.entities[0].decision);
    try testing.expectEqual(@as(usize, 0), stats.embeddings + stats.candidate_mentions + stats.features.computed);
    resolver.scorer.?.bias = 10;
    stats = .{};
    _ = try stage.run(a, memory.store(), provider, "ext", "res");
    try testing.expectEqual(@as(usize, 0), stats.embeddings + stats.candidate_mentions + stats.features.computed);

    // Changing just one comparator computes just that feature.
    @constCast(@constCast(resolver.scorer.?.comparisons)[0].levels)[0].condition.threshold.comparator = .jaro_winkler;
    stats = .{};
    _ = try stage.run(a, memory.store(), provider, "ext", "res");
    try testing.expectEqual(@as(usize, 1), stats.features.computed);
    try testing.expectEqual(@as(usize, 1), stats.features.reused);
    try testing.expectEqual(@as(usize, 0), stats.embeddings + stats.candidate_mentions);

    // A canonical write/index-visibility revision refetches candidates. Only
    // consumed fields that changed invalidate their comparator values.
    ports.name = "Augusta";
    stage.candidate_dependency = @as([32]u8, @splat(3));
    stats = .{};
    _ = try stage.run(a, memory.store(), provider, "ext", "res");
    try testing.expectEqual(@as(usize, 1), stats.candidate_mentions);
    try testing.expectEqual(@as(usize, 0), stats.embeddings);
    try testing.expectEqual(@as(usize, 1), stats.features.computed);
    try testing.expectEqual(@as(usize, 1), stats.features.reused);

    // Model/dimension changes regenerate embeddings and dependent ANN work.
    stage.embedding_dependency = @as([32]u8, @splat(4));
    ports.vector = .{ 0, 1 };
    stats = .{};
    _ = try stage.run(a, memory.store(), provider, "ext", "res");
    try testing.expectEqual(@as(usize, 1), stats.embeddings);
    try testing.expectEqual(@as(usize, 1), stats.candidate_mentions);
    try testing.expectEqual(@as(usize, 1), stats.features.computed);

    // Adding/reordering mentions preserves the other mention's independent work.
    try memory.store().put("ext", "{\"entities\":[{\"id\":\"b\",\"text\":\"Grace\",\"label\":\"person\"},{\"id\":\"a\",\"text\":\"Ada\",\"label\":\"person\"}]}");
    stats = .{};
    _ = try stage.run(a, memory.store(), provider, "ext", "res");
    try testing.expectEqual(@as(usize, 1), stats.embeddings);
    try testing.expectEqual(@as(usize, 1), stats.reused_embeddings);
    try testing.expectEqual(@as(usize, 1), stats.candidate_mentions);
    try testing.expectEqual(@as(usize, 1), stats.reused_candidate_mentions);
    const warm = (try memory.store().get(a, "res")).?;
    defer a.free(warm);
    const cold = (try stage.computeAlloc(a, memory.store(), provider, "ext")).?;
    defer a.free(cold);
    // Independently recomputed and warm results, including cache, are identical.
    try testing.expectEqualStrings(cold, warm);
    var cache_json = try std.json.parseFromSlice(std.json.Value, a, warm, .{});
    defer cache_json.deinit();
    try testing.expectEqual(@as(usize, 1), cache_json.value.object.get("_resolution_work").?.object.get("candidates").?.array.items.len);

    // Both mention and candidate vectors use lossless compact storage.
    const packed_mention = cache_json.value.object.get("_resolution_work").?.object.get("mentions").?.array.items[0];
    try testing.expect(std.mem.startsWith(u8, packed_mention.object.get("embedding").?.string, "f32le:"));
    stage.work_retention = .embeddings;
    const embeddings_only = (try stage.computeAlloc(a, memory.store(), provider, "ext")).?;
    defer a.free(embeddings_only);
    var only_json = try std.json.parseFromSlice(std.json.Value, a, embeddings_only, .{});
    defer only_json.deinit();
    try testing.expectEqual(@as(usize, 0), only_json.value.object.get("_resolution_work").?.object.get("candidates").?.array.items.len);
    stage.work_retention = .none;
    const no_work = (try stage.computeAlloc(a, memory.store(), provider, "ext")).?;
    defer a.free(no_work);
    try testing.expect(std.mem.indexOf(u8, no_work, "_resolution_work") == null);
    stage.work_retention = .full;
    stage.max_work_bytes = 1;
    const bounded = (try stage.computeAlloc(a, memory.store(), provider, "ext")).?;
    defer a.free(bounded);
    try testing.expect(std.mem.indexOf(u8, bounded, "_resolution_work") == null);
    stage.max_work_bytes = 1024 * 1024;
    // Newly supplied curation must win over a cached candidate match.
    const previous_aliases = resolver.aliases;
    resolver.aliases = try a.alloc(KeyAlias, 1);
    @constCast(resolver.aliases)[0] = .{ .key = try a.dupe(u8, "ada"), .target = try a.dupe(u8, "curated") };
    _ = try stage.run(a, memory.store(), provider, "ext", "res");
    const curated_raw = (try memory.store().get(a, "res")).?;
    defer a.free(curated_raw);
    var curated = try parseResolution(a, curated_raw);
    defer curated.deinit();
    try testing.expectEqualStrings("curated", curated.entities[1].doc_ref.key);

    for (resolver.aliases) |alias| {
        a.free(alias.key);
        a.free(alias.target);
    }
    a.free(resolver.aliases);
    resolver.aliases = previous_aliases;

    // Unknown/corrupt cache versions are expendable and need no migration.
    try memory.store().put("res", "{\"_resolution_work\":{\"version\":99,\"mentions\":[]}}");
    stats = .{};
    _ = try stage.run(a, memory.store(), provider, "ext", "res");
    try testing.expectEqual(@as(usize, 2), stats.embeddings);
    try memory.store().put("res", "{\"_resolution_work\":{\"version\":1,\"mentions\":false}}");
    stats = .{};
    _ = try stage.run(a, memory.store(), provider, "ext", "res");
    try testing.expectEqual(@as(usize, 2), stats.candidate_mentions);
    // No candidate revision means no reuse, including previously empty results.
    stage.candidate_dependency = null;
    stats = .{};
    _ = try stage.run(a, memory.store(), provider, "ext", "res");
    try testing.expectEqual(@as(usize, 2), stats.candidate_mentions);
    try memory.store().delete("ext");
    try testing.expectEqual(RunResult.cleared, try stage.run(a, memory.store(), provider, "ext", "res"));
    try testing.expect((try memory.store().get(a, "res")) == null);
}

test "resolver curation suppresses and restores mentions before candidate IO" {
    var policy = try Resolver.parse(testing.allocator,
        \\{"table":"entities","key_template":"concept/{{uslug _entity.text}}","suppress":{"texts":["Note"],"keys":["concept/content"],"min_text_chars":3},"curation":{"version":1,"removed_aliases":["concept/restored"]}}
    );
    defer policy.deinit();
    var map = MapStore{ .alloc = testing.allocator };
    defer map.deinit();
    try map.store().put("source",
        \\{"entities":[{"id":"a","label":"concept","text":"Note"},{"id":"b","label":"concept","text":"Content"},{"id":"c","label":"concept","text":"x"},{"id":"d","label":"concept","text":"Restored"}]}
    );
    const NoIO = struct {
        fn candidates(_: *anyopaque, _: std.mem.Allocator, _: ExtractedEntity, _: *std.ArrayListUnmanaged(Candidate)) !void {
            return error.UnexpectedCandidateIO;
        }
    };
    var context: u8 = 0;
    const stage = ResolutionStage{ .resolver = &policy, .config_generation = 1 };
    try testing.expectEqual(RunResult.written, try stage.run(testing.allocator, map.store(), .{ .ptr = &context, .vtable = &.{ .candidates_for = NoIO.candidates } }, "source", "resolution"));
    const bytes = (try map.store().get(testing.allocator, "resolution")).?;
    defer testing.allocator.free(bytes);
    var result = try parseResolution(testing.allocator, bytes);
    defer result.deinit();
    try testing.expectEqual(@as(usize, 4), result.entities.len);
    for (result.entities[0..3]) |entity| try testing.expectEqual(Decision.suppressed, entity.decision);
    try testing.expectEqual(Decision.new, result.entities[3].decision);
    try testing.expect(result.entities[3].identity_restored);
}

test "resolver unmerge restores an intermediate redirect survivor" {
    var policy = try Resolver.parse(testing.allocator,
        \\{"table":"entities","key_template":"concept/{{uslug _entity.text}}","aliases":[{"key":"concept/alpha","target":"concept/beta"}],"curation":{"version":1,"removed_aliases":["concept/beta"]}}
    );
    defer policy.deinit();
    const entity = ExtractedEntity{ .local_id = "a", .label = "concept", .text = "Alpha" };
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const result = try policy.resolveOne(arena.allocator(), arena.allocator(), entity, &.{});
    try testing.expectEqualStrings("concept/beta", result.doc_ref.key);
    try testing.expectEqualStrings("concept/alpha", result.redirected_from.?);
    try testing.expect(result.identity_restored);
}

test "resolver reviewed targets follow current redirects without changing the selected identity" {
    const a = testing.allocator;
    var resolver = try Resolver.parse(a,
        \\{"table":"entities","key_template":"concept/{{uslug _entity.text}}","aliases":[{"key":"concept/a","target":"concept/b"}]}
    );
    defer resolver.deinit();
    var map: MapStore = .{ .alloc = a };
    defer map.deinit();
    try map.store().put("source", "{\"entities\":[{\"id\":\"c\",\"label\":\"concept\",\"text\":\"C\"}]}");
    var curated: FixedOverride = .{ .local_id = "c", .override = .{ .decision = .match, .table = "entities", .key = "concept/a" } };
    const stage: ResolutionStage = .{ .resolver = &resolver, .config_generation = 1, .overrides = curated.provider() };
    const raw = (try stage.computeAlloc(a, map.store(), null, "source")).?;
    defer a.free(raw);
    var resolution = try parseResolution(a, raw);
    defer resolution.deinit();
    try testing.expectEqualStrings("concept/b", resolution.entities[0].doc_ref.key);
    try testing.expectEqualStrings("concept/a", curated.override.key);
    // Redirects in one namespace cannot rewrite a distinct target table.
    curated.override.table = "other";
    const cross_table = (try stage.computeAlloc(a, map.store(), null, "source")).?;
    defer a.free(cross_table);
    var separate = try parseResolution(a, cross_table);
    defer separate.deinit();
    try testing.expectEqualStrings("concept/a", separate.entities[0].doc_ref.key);
}

test {
    _ = policy_cache;
}

test "resolution stage query policy hydrates before blocking and before candidate admission" {
    var resolver = try Resolver.parse(testing.allocator,
        \\{ "table": "entities", "key_template": "{{ slug _entity.text }}",
        \\  "scorer": { "comparisons": [{ "name": "name", "left": "canonical_text", "right": "canonical_name",
        \\    "levels": [{ "when": "exact", "weight": 8.0 }, { "else": true, "weight": -6.0 }] }],
        \\    "combine": { "bias": -3.0 }, "decision": { "match": 0.9 } } }
    );
    defer resolver.deinit();
    var map = MapStore{ .alloc = testing.allocator };
    defer map.deinit();
    try map.store().put("ext:query", "{\"entities\":[{\"id\":\"e0\",\"label\":\"person\",\"text\":\"Ada Lovelace\"}]}");
    var candidate = FixedCandidate{ .doc_ref = .{ .table = "entities", .key = "person/ada" }, .label = "person", .name = "Ada Lovelace" };
    const Loader = struct {
        target: *Resolver,
        calls: usize = 0,
        fn prepare(ptr: *anyopaque, a: std.mem.Allocator, target: *Resolver, entities: []const ExtractedEntity, lists: ?[]const []const Candidate) !void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            try testing.expectEqual(self.target, target);
            try testing.expectEqual(@as(usize, 1), entities.len);
            self.calls += 1;
            if (lists) |values| {
                try testing.expectEqual(@as(usize, 2), self.calls);
                try testing.expectEqualStrings("person/ada", values[0][0].doc_ref.key);
                try target.curation_index.keys.put(a, "person/ada", {});
            } else try testing.expectEqual(@as(usize, 1), self.calls);
        }
    };
    var loader: Loader = .{ .target = &resolver };
    const stage: ResolutionStage = .{ .resolver = &resolver, .config_generation = 1, .query_policy = .{ .resolver = &resolver, .ptr = &loader, .prepare = Loader.prepare } };
    const raw = (try stage.computeAlloc(testing.allocator, map.store(), candidate.provider(), "ext:query")).?;
    defer testing.allocator.free(raw);
    var resolution = try parseResolution(testing.allocator, raw);
    defer resolution.deinit();
    try testing.expectEqual(@as(usize, 2), loader.calls);
    try testing.expectEqual(Decision.new, resolution.entities[0].decision);
    try testing.expectEqualStrings("ada_lovelace", resolution.entities[0].doc_ref.key);
}

test "query policy attachment reuses configured indexes and compiles only incident paths" {
    var inputs = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer inputs.deinit();
    const a = inputs.allocator();
    const declared = try a.alloc(KeyAlias, 10000);
    for (declared, 0..) |*edge, i| edge.* = .{ .key = try std.fmt.allocPrint(a, "entity/declared-{d}", .{i}), .target = "entity/root" };
    declared[0] = .{ .key = "entity/a", .target = "entity/b" };
    declared[1] = .{ .key = "entity/b", .target = "entity/c" };
    var target = try Resolver.initFromParts(a, "entities", "entity/{{_entity.text}}", .{}, false, "");
    defer target.deinit();
    const suppress = "{\"keys\":[\"entity/blocked\"],\"texts\":[\"configured noise\"],\"min_text_chars\":2}";
    const state = "{\"distinct\":[{\"from\":\"entity/declared-500\",\"to\":\"entity/other\"}],\"removed_aliases\":[\"entity/b\"],\"suppress\":{\"texts\":[\"live noise\"]}}";
    try target.installQueryPolicy(a, "attachment-regression", declared, suppress, &.{.{ .key = "entity/b", .target = "entity/moved" }}, state, &.{"entity/a"});
    try std.testing.expectEqualStrings("entity/moved", try target.canonicalKey("entity/a"));
    try std.testing.expectEqual(@as(usize, 3), target.aliases.len);
    try std.testing.expect(try target.curation_index.pinnedDistinct(a, "entity/root", "entity/other"));
    try std.testing.expect(target.curation_index.keySuppressed("entity/blocked"));
    try std.testing.expectEqual(curation.Reason.text, (try target.curation_index.textReason(a, "Configured Noise")).?);
    try std.testing.expectEqual(curation.Reason.text, (try target.curation_index.textReason(a, "Live Noise")).?);
    const configured = target.query_policy_lease.?.policy;
    var bytes: usize = 0;
    for (0..10) |_| {
        var scratch = std.heap.ArenaAllocator.init(std.testing.allocator);
        defer scratch.deinit();
        try target.installQueryPolicy(scratch.allocator(), "attachment-regression", declared, suppress, &.{}, "", &.{"entity/outside"});
        try std.testing.expect(configured == target.query_policy_lease.?.policy);
        try std.testing.expectEqual(@as(usize, 0), target.aliases.len);
        bytes += scratch.queryCapacity();
    }
    try std.testing.expect(bytes < 128 * 1024);
    std.debug.print("QUERY ATTACHMENT configured_aliases=10000 phases=10 arena_bytes={d} compiled_edges=0\n", .{bytes});
    try target.installQueryPolicy(a, "attachment-regression", declared, suppress, &.{}, "{\"removed_aliases\":[\"entity/b\"]}", &.{"entity/a"});
    try std.testing.expectEqualStrings("entity/b", try target.canonicalKey("entity/a"));
}

test "query policy attachment accepts wide page unions and bounds individual paths" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const edges = try a.alloc(KeyAlias, 9000);
    const seeds = try a.alloc([]const u8, edges.len);
    for (edges, seeds, 0..) |*edge, *seed, i| {
        edge.* = .{ .key = try std.fmt.allocPrint(a, "entity/a-{d}", .{i}), .target = try std.fmt.allocPrint(a, "entity/b-{d}", .{i}) };
        seed.* = edge.key;
    }
    var target = try Resolver.initFromParts(a, "entities", "entity/{{_entity.text}}", .{}, false, "");
    defer target.deinit();
    try target.installQueryPolicy(a, null, &.{}, "", edges, "", seeds);
    for (edges) |edge| try std.testing.expectEqualStrings(edge.target, try target.canonicalKey(edge.key));
    try std.testing.expectEqual(edges.len, target.aliases.len);
    // Shared suffixes are visited once, and cycles still fail closed.
    try std.testing.expectError(error.InvalidResolverAliasCycle, target.installQueryPolicy(a, null, &.{}, "", &.{ .{ .key = "a", .target = "b" }, .{ .key = "b", .target = "a" } }, "", &.{"a"}));
    const chain = try a.alloc(KeyAlias, 16384);
    for (chain, 0..) |*edge, i| edge.* = .{ .key = try std.fmt.allocPrint(a, "chain/{d}", .{i}), .target = try std.fmt.allocPrint(a, "chain/{d}", .{i + 1}) };
    try std.testing.expectError(error.ResolverCurationLimitExceeded, target.installQueryPolicy(a, null, &.{}, "", chain, "", &.{"chain/0"}));
    // A failed attachment preserves the last valid policy and its lease.
    try std.testing.expectEqualStrings(edges[8999].target, try target.canonicalKey(edges[8999].key));
    std.debug.print("QUERY ATTACHMENT seeds=9000 disjoint_nodes=18000 canonical_results=9000 path_limit=16384\n", .{});
}

test "query policy attachment preserves its prior lease on allocation failure" {
    const Scenario = struct {
        fn run(backing: std.mem.Allocator) !void {
            var arena = std.heap.ArenaAllocator.init(backing);
            defer arena.deinit();
            const a = arena.allocator();
            var target = try Resolver.initFromParts(a, "entities", "entity/{{_entity.text}}", .{}, false, "");
            defer target.deinit();
            try target.installQueryPolicy(a, "attachment-oom", &.{.{ .key = "a", .target = "b" }}, "{\"keys\":[\"blocked\"]}", &.{.{ .key = "b", .target = "c" }}, "{\"distinct\":[{\"from\":\"a\",\"to\":\"other\"}]}", &.{"a"});
            try std.testing.expectEqualStrings("c", try target.canonicalKey("a"));
        }
    };
    try std.testing.checkAllAllocationFailures(std.testing.allocator, Scenario.run, .{});
}

test "legacy query policy attachment retains full large pin sets" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const pairs = try a.alloc(curation.Pair, 9000);
    for (pairs, 0..) |*pair, i| pair.* = .{ .from = try std.fmt.allocPrint(a, "from-{d}", .{i}), .to = try std.fmt.allocPrint(a, "to-{d}", .{i}) };
    const state = try std.json.Stringify.valueAlloc(a, .{ .distinct = pairs }, .{});
    var target = try Resolver.initFromParts(a, "entities", "entity/{{_entity.text}}", .{}, false, "");
    defer target.deinit();
    try target.installCachedPolicy(&.{}, &.{}, "", state);
    try std.testing.expectEqual(@as(usize, 9000), target.curation_index.distinct.count());
    try std.testing.expect(try target.curation_index.pinnedDistinct(a, "from-8999", "to-8999"));
}

test "native execution projections retain only negatives across large profile identities" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var target = try Resolver.initFromParts(a, "entities", "entity/{{_entity.text}}", .{}, false, "");
    defer target.deinit();
    // The source identity may describe a profile larger than the policy cache.
    // Only the bounded effective paths and configured negatives reach attachment.
    const suppress = "{\"keys\":[\"entity/blocked\"],\"texts\":[\"noise\"]}";
    try target.installQueryProjection(a, "large-profile-projection", suppress, &.{.{ .key = "entity/a", .target = "entity/b" }}, "", &.{"entity/a"});
    const retained = target.query_policy_lease.?.policy;
    for (0..10) |_| {
        var scratch = std.heap.ArenaAllocator.init(std.testing.allocator);
        defer scratch.deinit();
        try target.installQueryProjection(scratch.allocator(), "large-profile-projection", suppress, &.{.{ .key = "entity/a", .target = "entity/b" }}, "", &.{"entity/a"});
        try std.testing.expect(retained == target.query_policy_lease.?.policy);
        try std.testing.expectEqual(@as(usize, 0), target.query_policy_lease.?.aliases().len);
        try std.testing.expectEqualStrings("entity/b", target.alias_index.?.canonical("entity/a"));
        try std.testing.expect(target.curation_index.keySuppressed("entity/blocked"));
        try std.testing.expect(scratch.queryCapacity() < 16 * 1024);
    }
    std.debug.print("NATIVE PROJECTION phases=10 retained_configured_aliases=0 arena_bytes_per_phase<16384\n", .{});
}

const adjudication_cascade_config =
    \\{"decider":{"decision_method":"cascade","cascade":{"stages":[
    \\  {"name":"fast","decider":{"provider":"jev","model":"jev-latest","api_key":"secret"}},
    \\  {"name":"strong","decider":{"decision_method":"generated","generator":{"provider":"antfly","model":"strong"}},"when":{"question":"same","choice":"same","probability_between":[0.3,0.9]}}]}},
    \\ "template":"A: {{ m.text }} B: {{ c.canonical_name }}","question":{"type":"choice","name":"same","instructions":"Same entity?","choices":[{"value":"same"},{"value":"different"}]},
    \\ "accept":{"choice":"same","min_probability":0.9},"reject":{"choice":"different","min_probability":0.9}}
;
const adjudication_cascade_response =
    \\{"model":"strong","answers":[{"name":"same","type":"choice","decision_method":"generated","probability_source":"token_logprobs","raw_structured_answer":"same","choice":"same","probabilities":[{"value":"same","probability":0.96},{"value":"different","probability":0.04}]}],"usage":{"input_tokens":20,"output_tokens":1},
    \\ "cascade":{"decider":"materialized","definition_sha256":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa","answered_by":"strong","stages":[
    \\   {"name":"fast","decision_method":"typed","model":"jev-latest","answers":[{"name":"same","type":"choice","decision_method":"typed","choice":"same","probabilities":[{"value":"same","probability":0.6},{"value":"different","probability":0.4}]}],"usage":{"input_tokens":10,"output_tokens":0},"escalated":true},
    \\   {"name":"strong","decision_method":"generated","model":"strong","answers":[],"usage":{"input_tokens":10,"output_tokens":1},"escalated":false}]}}
;

fn adjudicationCascadeResponse(a: std.mem.Allocator, config: adjudication.Config) ![]u8 {
    const value = try std.json.parseFromSliceLeaky(std.json.Value, a, adjudication_cascade_response, .{});
    const lowered = try std.json.parseFromSliceLeaky(std.json.Value, a, try config.producerSpecification(a), .{});
    const definition = try @import("antfly_decisions").cascade.compile(a, lowered.object.get("decider").?.object.get("cascade").?);
    const trace = value.object.getPtr("cascade").?;
    try trace.object.put(a, "definition_sha256", .{ .string = try a.dupe(u8, &definition.sha256) });
    try trace.object.getPtr("stages").?.array.items[1].object.put(a, "answers", value.object.get("answers").?);
    return std.json.Stringify.valueAlloc(a, value, .{});
}

test "REVIEW adjudication cascade receipts verify the answering stage and its trace" {
    const a = testing.allocator;
    const config = try adjudication.Config.parse(a, adjudication_cascade_config);
    defer config.deinit();
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const scratch = arena.allocator();
    const disabled_raw = try std.mem.replaceOwned(u8, scratch, adjudication_cascade_config, "\"when\":", "\"require_agreement\":false,\"when\":");
    const disabled_config = try adjudication.Config.parse(a, disabled_raw);
    defer disabled_config.deinit();
    // Direct embedded callers can construct or mutate Config values too.
    try disabled_config.value.decider.object.get("cascade").?.object.get("stages").?.array.items[1].object.put(scratch, "require_agreement", .{ .bool = false });
    try testing.expectEqualStrings(try config.value.producerSpecification(scratch), try disabled_config.value.producerSpecification(scratch));
    try testing.expectEqualStrings(try fingerprintHex(scratch, try config.value.semantic(scratch)), try fingerprintHex(scratch, try disabled_config.value.semantic(scratch)));
    const response = try adjudicationCascadeResponse(scratch, config.value);
    const parse = struct {
        fn f(alloc: std.mem.Allocator, bytes: []const u8) !std.json.Value {
            return std.json.parseFromSliceLeaky(std.json.Value, alloc, bytes, .{});
        }
    }.f;
    try testing.expectEqual(adjudication.Status.accepted, try adjudication.classify(scratch, config.value, try parse(scratch, response)));
    // Answers must match the answering stage's decision method.
    const wrong_method = try std.mem.replaceOwned(u8, scratch, response, "\"answered_by\":\"strong\"", "\"answered_by\":\"fast\"");
    try testing.expectError(error.InvalidAdjudicationOutput, adjudication.classify(scratch, config.value, try parse(scratch, wrong_method)));
    // A cascade answer without its trace is not authoritative.
    try testing.expectError(error.InvalidAdjudicationOutput, adjudication.classify(scratch, config.value, try parse(scratch, adjudication_test_response)));
    // Stages cannot be invented or reordered.
    const invented = try std.mem.replaceOwned(u8, scratch, response, "{\"name\":\"fast\"", "{\"name\":\"other\"");
    try testing.expectError(error.InvalidAdjudicationOutput, adjudication.classify(scratch, config.value, try parse(scratch, invented)));
    // A valid final distribution cannot disagree with the recorded stage.
    const inconsistent = try parse(scratch, response);
    const probabilities = inconsistent.object.get("answers").?.array.items[0].object.get("probabilities").?.array.items;
    try probabilities[0].object.put(scratch, "probability", .{ .float = 0.8 });
    try probabilities[1].object.put(scratch, "probability", .{ .float = 0.2 });
    try testing.expectError(error.InvalidAdjudicationOutput, adjudication.classify(scratch, config.value, inconsistent));
    const stale = try parse(scratch, response);
    try stale.object.getPtr("cascade").?.object.put(scratch, "definition_sha256", .{ .string = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb" });
    try testing.expectError(error.InvalidAdjudicationOutput, adjudication.classify(scratch, config.value, stale));
    // The policy hash covers the cascade definition and ignores credentials.
    const rotated = try std.mem.replaceOwned(u8, scratch, adjudication_cascade_config, "\"api_key\":\"secret\"", "\"api_key\":\"rotated\"");
    const rotated_config = try adjudication.Config.parse(a, rotated);
    defer rotated_config.deinit();
    try testing.expectEqualStrings(try fingerprintHex(scratch, try config.value.semantic(scratch)), try fingerprintHex(scratch, try rotated_config.value.semantic(scratch)));
    const rebanded = try std.mem.replaceOwned(u8, scratch, adjudication_cascade_config, "[0.3,0.9]", "[0.2,0.9]");
    const rebanded_config = try adjudication.Config.parse(a, rebanded);
    defer rebanded_config.deinit();
    try testing.expect(!std.mem.eql(u8, try fingerprintHex(scratch, try config.value.semantic(scratch)), try fingerprintHex(scratch, try rebanded_config.value.semantic(scratch))));
    // Generated stages receive the resolver's per-call bounds.
    const specification = try parse(scratch, try config.value.producerSpecification(scratch));
    const strong = specification.object.get("decider").?.object.get("cascade").?.object.get("stages").?.array.items[1].object.get("decider").?;
    try testing.expectEqual(@as(i64, 8), strong.object.get("batch").?.object.get("max_items_per_call").?.integer);
    // Mixed cascades retain calibrated thresholds for probabilistic stages;
    // the terminal verdict stage still must supply a categorical distribution.
    const verdict = try std.mem.replaceOwned(u8, scratch, adjudication_cascade_config, "\"generator\":{\"provider\":\"antfly\",\"model\":\"strong\"}", "\"generator\":{\"provider\":\"antfly\",\"model\":\"strong\"},\"probabilities\":\"verdict_only\"");
    const verdict_config = try adjudication.Config.parse(a, verdict);
    defer verdict_config.deinit();
    var verdict_response = try parse(scratch, try adjudicationCascadeResponse(scratch, verdict_config.value));
    const verdict_answer = verdict_response.object.get("answers").?.array.items[0];
    var categorical = verdict_answer;
    try categorical.object.put(scratch, "probability_source", .{ .string = "verdict" });
    const distribution = categorical.object.get("probabilities").?.array.items;
    try distribution[0].object.put(scratch, "probability", .{ .integer = 1 });
    try distribution[1].object.put(scratch, "probability", .{ .integer = 0 });
    // The trace and final answer share this question in the test constructor.
    verdict_response.object.getPtr("cascade").?.object.getPtr("stages").?.array.items[1].object.getPtr("answers").?.array.items[0] = .{ .object = categorical.object };
    verdict_response.object.getPtr("answers").?.array.items[0] = .{ .object = categorical.object };
    try testing.expectEqual(adjudication.Status.accepted, try adjudication.classify(scratch, verdict_config.value, verdict_response));
    try distribution[0].object.put(scratch, "probability", .{ .float = 0.8 });
    try distribution[1].object.put(scratch, "probability", .{ .float = 0.2 });
    try testing.expectError(error.InvalidAdjudicationOutput, adjudication.classify(scratch, verdict_config.value, verdict_response));
    const fast_trace = verdict_response.object.getPtr("cascade").?;
    var fast_entry = fast_trace.object.getPtr("stages").?.array.items[0];
    try fast_entry.object.put(scratch, "escalated", .{ .bool = false });
    const fast_distribution = fast_entry.object.get("answers").?.array.items[0].object.get("probabilities").?.array.items;
    try fast_distribution[0].object.put(scratch, "probability", .{ .float = 0.97 });
    try fast_distribution[1].object.put(scratch, "probability", .{ .float = 0.03 });
    fast_trace.object.getPtr("stages").?.array.shrinkRetainingCapacity(1);
    try fast_trace.object.put(scratch, "answered_by", .{ .string = "fast" });
    try verdict_response.object.put(scratch, "model", fast_entry.object.get("model").?);
    try verdict_response.object.put(scratch, "answers", fast_entry.object.get("answers").?);
    try testing.expectEqual(adjudication.Status.accepted, try adjudication.classify(scratch, verdict_config.value, verdict_response));
}

test "REVIEW adjudication cascade persists the stage trace in the receipt" {
    const a = testing.allocator;
    var resolver = try Resolver.parse(a,
        \\{"table":"entities","key_template":"concept/{{ uslug _entity.text }}","scorer":{"comparisons":[],"combine":{"bias":1},"decision":{"match":0.95,"review":0.6}}}
    );
    defer resolver.deinit();
    const config = try adjudication.Config.parse(a, adjudication_cascade_config);
    defer config.deinit();
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    var fixture: AdjudicationFixture = .{ .response = try adjudicationCascadeResponse(arena.allocator(), config.value) };
    var map: MapStore = .{ .alloc = a };
    defer map.deinit();
    try map.store().put("source", "{\"entities\":[{\"id\":\"e\",\"label\":\"concept\",\"text\":\"Antfly database\"}]}");
    var stage: ResolutionStage = .{ .resolver = &resolver, .config_generation = 1, .adjudicate = config.value, .adjudicator = fixture.executor(), .work_retention = .none };
    try testing.expectEqual(RunResult.written, try stage.run(a, map.store(), fixture.provider(), "source", "resolution"));
    try testing.expectEqual(@as(usize, 1), fixture.calls);
    const bytes = (try map.store().get(a, "resolution")).?;
    defer a.free(bytes);
    var parsed = try parseResolution(a, bytes);
    defer parsed.deinit();
    const evidence = parsed.entities[0].adjudication.?;
    try testing.expectEqual(adjudication.Status.accepted, evidence.status);
    try testing.expectEqual(Decision.match, parsed.entities[0].decision);
    const trace = evidence.response.?.object.get("cascade").?.object;
    try testing.expectEqualStrings("strong", trace.get("answered_by").?.string);
    try testing.expectEqual(@as(usize, 2), trace.get("stages").?.array.items.len);
}

test "REVIEW adjudication cascade receipts discover only executed dependencies and preserve committed verdicts" {
    const a = testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const scratch = arena.allocator();
    var resolver = try Resolver.parse(a,
        \\{"table":"entities","key_template":"concept/{{ uslug _entity.text }}","scorer":{"comparisons":[],"combine":{"bias":1},"decision":{"match":0.95,"review":0.6}}}
    );
    defer resolver.deinit();
    const config = try adjudication.Config.parse(a, adjudication_cascade_config);
    defer config.deinit();
    const Fixture = struct {
        base: AdjudicationFixture = .{},
        revision: [32]u8 = @splat(0xaa),
        probes: usize = 0,
        fail: bool = false,
        fn execute(ptr: *anyopaque, alloc: std.mem.Allocator, request: adjudication.Request) ![]u8 {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            return AdjudicationFixture.execute(&self.base, alloc, request);
        }
        fn modelRevision(ptr: *anyopaque, _: std.mem.Allocator, _: []const u8, _: u32) !?[32]u8 {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.probes += 1;
            if (self.fail) return error.CapabilityDiscoveryUnavailable;
            return self.revision;
        }
    };
    var fixture = Fixture{};
    var response = try std.json.parseFromSliceLeaky(std.json.Value, scratch, try adjudicationCascadeResponse(scratch, config.value), .{});
    try response.object.put(scratch, "model_revision", .{ .string = try scratch.dupe(u8, &std.fmt.bytesToHex(fixture.revision, .lower)) });
    try response.object.getPtr("cascade").?.object.getPtr("stages").?.array.items[1].object.put(scratch, "model_revision", response.object.get("model_revision").?);
    fixture.base.response = try std.json.Stringify.valueAlloc(scratch, response, .{});
    var map = MapStore{ .alloc = a };
    defer map.deinit();
    try map.store().put("source", "{\"entities\":[{\"id\":\"e\",\"label\":\"concept\",\"text\":\"Antfly database\"}]}");
    var stage = ResolutionStage{ .resolver = &resolver, .config_generation = 1, .adjudicate = config.value, .adjudicator = .{ .ptr = &fixture, .execute = Fixture.execute, .model_revision = Fixture.modelRevision }, .work_retention = .none };
    _ = try stage.run(a, map.store(), fixture.base.provider(), "source", "resolution");
    try testing.expectEqual(@as(usize, 1), fixture.base.calls);
    try testing.expectEqual(@as(usize, 0), fixture.probes);
    _ = try stage.run(a, map.store(), fixture.base.provider(), "source", "resolution");
    try testing.expectEqual(@as(usize, 1), fixture.base.calls);
    try testing.expectEqual(@as(usize, 1), fixture.probes);
    fixture.fail = true;
    try testing.expectError(error.CapabilityDiscoveryUnavailable, stage.run(a, map.store(), fixture.base.provider(), "source", "resolution"));
    try testing.expectEqual(@as(usize, 1), fixture.base.calls);

    // A confident fast answer has no generated revision dependency at all.
    var fast = response.object.getPtr("cascade").?.object.getPtr("stages").?.array.items[0];
    try fast.object.put(scratch, "escalated", .{ .bool = false });
    const distribution = fast.object.get("answers").?.array.items[0].object.get("probabilities").?.array.items;
    try distribution[0].object.put(scratch, "probability", .{ .float = 0.97 });
    try distribution[1].object.put(scratch, "probability", .{ .float = 0.03 });
    try response.object.put(scratch, "answers", fast.object.get("answers").?);
    try response.object.put(scratch, "model", fast.object.get("model").?);
    _ = response.object.swapRemove("model_revision");
    try response.object.getPtr("cascade").?.object.put(scratch, "answered_by", .{ .string = "fast" });
    response.object.getPtr("cascade").?.object.getPtr("stages").?.array.shrinkRetainingCapacity(1);
    fixture.base.response = try std.json.Stringify.valueAlloc(scratch, response, .{});
    const probes_before = fixture.probes;
    stage.config_generation += 1;
    _ = try stage.run(a, map.store(), fixture.base.provider(), "source", "resolution");
    const calls_after = fixture.base.calls;
    _ = try stage.run(a, map.store(), fixture.base.provider(), "source", "resolution");
    try testing.expectEqual(calls_after, fixture.base.calls);
    try testing.expectEqual(probes_before, fixture.probes);
    stage.adjudicator = null;
    try testing.expectEqual(RunResult.unchanged, try stage.run(a, map.store(), null, "source", "resolution"));
    const fallback_config = try adjudication.Config.parse(a, try std.mem.replaceOwned(u8, scratch, adjudication_cascade_config, "\"when\":", "\"on_failure\":\"keep_previous\",\"when\":"));
    defer fallback_config.deinit();
    var fallback = try std.json.parseFromSliceLeaky(std.json.Value, scratch, try adjudicationCascadeResponse(scratch, fallback_config.value), .{});
    const trace = fallback.object.getPtr("cascade").?;
    const first = trace.object.getPtr("stages").?.array.items[0];
    try fallback.object.put(scratch, "model", first.object.get("model").?);
    try fallback.object.put(scratch, "answers", first.object.get("answers").?);
    try trace.object.put(scratch, "answered_by", .{ .string = "fast" });
    trace.object.getPtr("stages").?.array.items[1] = try std.json.parseFromSliceLeaky(std.json.Value, scratch,
        \\{"name":"strong","decision_method":"generated","error":"CapabilityDiscoveryUnavailable","escalated":false}
    , .{});
    fixture.base.response = try std.json.Stringify.valueAlloc(scratch, fallback, .{});
    stage.adjudicate = fallback_config.value;
    stage.adjudicator = .{ .ptr = &fixture, .execute = Fixture.execute, .model_revision = Fixture.modelRevision };
    _ = try stage.run(a, map.store(), fixture.base.provider(), "source", "resolution");
    const fallback_calls = fixture.base.calls;
    _ = try stage.run(a, map.store(), fixture.base.provider(), "source", "resolution");
    try testing.expectEqual(fallback_calls, fixture.base.calls);
}

test "REVIEW adjudication prepared cascade classification allocates no per-result plans" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const parsed = try adjudication.Config.parse(a, adjudication_cascade_config);
    defer parsed.deinit();
    const config = parsed.value;
    const prompt = try a.alloc(u8, 60000);
    @memset(prompt, 'x');
    try config.decider.object.getPtr("cascade").?.object.getPtr("stages").?.array.items[1].object.getPtr("decider").?.object.put(a, "instructions", .{ .string = prompt });
    try config.decider.object.getPtr("cascade").?.object.getPtr("stages").?.array.items[1].object.put(a, "require_agreement", .{ .bool = true });
    const response = try std.json.parseFromSliceLeaky(std.json.Value, a, try adjudicationCascadeResponse(a, config), .{});
    const cascade_trace = response.object.getPtr("cascade").?;
    for ([_]*std.json.ObjectMap{ &cascade_trace.object, &cascade_trace.object.getPtr("stages").?.array.items[1].object }) |fields| {
        try fields.put(a, "agreement_status", .{ .string = "agreed" });
        try fields.put(a, "agreed", .{ .bool = true });
    }
    const AllocationFailure = struct {
        fn run(alloc: std.mem.Allocator, policy: adjudication.Config, value: std.json.Value) !void {
            var prepared = try adjudication.Classifier.init(alloc, policy);
            defer prepared.deinit();
            try testing.expectEqual(adjudication.Status.accepted, try prepared.classify(value));
        }
    };
    try testing.checkAllAllocationFailures(testing.allocator, AllocationFailure.run, .{ config, response });
    // A finite allocator exposes any accidental retention of per-item plans.
    const storage = try a.alloc(u8, 2 * 1024 * 1024);
    var fixed = std.heap.FixedBufferAllocator.init(storage);
    var classifier = try adjudication.Classifier.init(fixed.allocator(), config);
    defer classifier.deinit();
    const used = fixed.end_index;
    const started = @import("antfly_platform").time.monotonicNs();
    for (0..256) |_| try testing.expectEqual(adjudication.Status.accepted, try classifier.classify(response));
    try testing.expectEqual(used, fixed.end_index);
    std.debug.print("CASCADE_CLASSIFY rows=256 prompt=60000 per_result_plan_bytes=0 elapsed_ms={d}\n", .{(@import("antfly_platform").time.monotonicNs() - started) / std.time.ns_per_ms});
    // Prepared classification still verifies the executed, bounded identity.
    const trace = response.object.getPtr("cascade").?;
    try trace.object.put(a, "definition_sha256", .{ .string = "stale" });
    try testing.expectError(error.InvalidAdjudicationOutput, classifier.classify(response));
}

test "REVIEW adjudication failed cascade receipts survive recovery until explicit re-resolution" {
    const a = testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    var resolver = try Resolver.parse(a,
        \\{"table":"entities","key_template":"concept/{{ uslug _entity.text }}","scorer":{"comparisons":[],"combine":{"bias":1},"decision":{"match":0.95,"review":0.6}}}
    );
    defer resolver.deinit();
    const parsed = try adjudication.Config.parse(a, adjudication_cascade_config);
    defer parsed.deinit();
    for ([_]bool{ false, true }) |mint| for ([_]anyerror{ error.Timeout, error.DecisionUpstreamFailure }) |failure| {
        var fixture = AdjudicationFixture{ .fail = failure, .response = try adjudicationCascadeResponse(arena.allocator(), parsed.value) };
        var map = MapStore{ .alloc = a };
        defer map.deinit();
        try map.store().put("source", "{\"entities\":[{\"id\":\"e\",\"label\":\"concept\",\"text\":\"Antfly database\"}]}");
        var stage = ResolutionStage{ .resolver = &resolver, .config_generation = 1, .adjudicate = parsed.value, .adjudicator = fixture.executor(), .work_retention = .none };
        if (mint) stage.adjudicate.?.on_failure = .mint;
        _ = try stage.run(a, map.store(), fixture.provider(), "source", "resolution");
        const before = (try map.store().get(a, "resolution")).?;
        defer a.free(before);
        var committed = try parseResolution(a, before);
        defer committed.deinit();
        try testing.expectEqual(if (mint) Decision.new else Decision.review, committed.entities[0].decision);
        try testing.expect(committed.entities[0].adjudication.?.response == null);
        fixture.fail = null; // Recovery must not silently change identity.
        try testing.expectEqual(RunResult.unchanged, try stage.run(a, map.store(), fixture.provider(), "source", "resolution"));
        try testing.expectEqual(@as(usize, 1), fixture.calls);
        try testing.expectEqual(@as(usize, 1), fixture.candidate_calls);
        stage.adjudicator = null;
        try testing.expectEqual(RunResult.unchanged, try stage.run(a, map.store(), null, "source", "resolution"));
        // Deliberate re-resolution still permits new model evidence.
        stage.adjudicator = fixture.executor();
        stage.config_generation += 1;
        try testing.expectEqual(RunResult.written, try stage.run(a, map.store(), fixture.provider(), "source", "resolution"));
        try testing.expectEqual(@as(usize, 2), fixture.calls);
        const after = (try map.store().get(a, "resolution")).?;
        defer a.free(after);
        var refreshed = try parseResolution(a, after);
        defer refreshed.deinit();
        try testing.expectEqual(Decision.match, refreshed.entities[0].decision);
    };
}

test "REVIEW guarded adjudication abstains durably even when operational failure permits mint" {
    const a = testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const scratch = arena.allocator();
    for ([_]enum { disagreed, unverified, sampled, sampled_agreed }{ .disagreed, .unverified, .sampled, .sampled_agreed }) |mode| {
        const failed = mode == .unverified;
        const raw = try std.mem.replaceOwned(u8, scratch, adjudication_cascade_config, "\"when\":", "\"require_agreement\":true,\"on_failure\":\"keep_previous\",\"when\":");
        var cfg_value = try std.json.parseFromSliceLeaky(std.json.Value, scratch, raw, .{});
        try cfg_value.object.put(scratch, "on_failure", .{ .string = "mint" });
        const config = try adjudication.Config.parse(a, try std.json.Stringify.valueAlloc(scratch, cfg_value, .{}));
        defer config.deinit();
        var response = try std.json.parseFromSliceLeaky(std.json.Value, scratch, try adjudicationCascadeResponse(scratch, config.value), .{});
        const trace = response.object.getPtr("cascade").?;
        const entries = trace.object.getPtr("stages").?.array.items;
        const first = entries[0].object.get("answers").?.array.items[0];
        if (failed) {
            // A fallback that otherwise meets the acceptance threshold must
            // still abstain when its required confirmation was unavailable.
            const distribution = first.object.get("probabilities").?.array.items;
            try distribution[0].object.put(scratch, "probability", .{ .float = 0.9 });
            try distribution[1].object.put(scratch, "probability", .{ .float = 0.1 });
            _ = entries[1].object.swapRemove("answers");
            try entries[1].object.put(scratch, "error", .{ .string = "ProviderUnavailable" });
            try response.object.put(scratch, "answers", entries[0].object.get("answers").?);
            try response.object.put(scratch, "model", entries[0].object.get("model").?);
            try trace.object.put(scratch, "answered_by", .{ .string = "fast" });
        } else if (mode == .sampled or mode == .sampled_agreed) {
            // A legitimate sampled generated vote can differ from its argmax.
            const answers = response.object.getPtr("answers").?.array.items;
            try answers[0].object.put(scratch, "choice", .{ .string = "different" });
            try answers[0].object.put(scratch, "raw_structured_answer", .{ .string = "different" });
            try entries[1].object.put(scratch, "answers", response.object.get("answers").?);
            if (mode == .sampled_agreed) {
                var prior = first;
                try prior.object.put(scratch, "choice", .{ .string = "different" });
                entries[0].object.getPtr("answers").?.array.items[0] = prior;
                const distribution = prior.object.get("probabilities").?.array.items;
                try distribution[0].object.put(scratch, "probability", .{ .float = 0.4 });
                try distribution[1].object.put(scratch, "probability", .{ .float = 0.6 });
            }
        } else {
            // Prior stage votes different; final strong answer is confidently same.
            var changed = first;
            try changed.object.put(scratch, "choice", .{ .string = "different" });
            entries[0].object.getPtr("answers").?.array.items[0] = changed;
            const distribution = changed.object.get("probabilities").?.array.items;
            try distribution[0].object.put(scratch, "probability", .{ .float = 0.4 });
            try distribution[1].object.put(scratch, "probability", .{ .float = 0.6 });
        }
        for ([_]*std.json.ObjectMap{ &trace.object, &entries[1].object }) |fields| {
            try fields.put(scratch, "agreement_status", .{ .string = if (failed) "unverified" else if (mode == .sampled_agreed) "agreed" else "disagreed" });
            if (!failed) {
                try fields.put(scratch, "agreed", .{ .bool = mode == .sampled_agreed });
                if (mode != .sampled_agreed) try fields.put(scratch, "disagreed_questions", try std.json.parseFromSliceLeaky(std.json.Value, scratch, "[\"same\"]", .{}));
            }
        }
        try testing.expectEqual(adjudication.Status.abstained, try adjudication.classify(scratch, config.value, response));
        var resolver = try Resolver.parse(a,
            \\{"table":"entities","key_template":"concept/{{ uslug _entity.text }}","scorer":{"comparisons":[],"combine":{"bias":1},"decision":{"match":0.95,"review":0.6}}}
        );
        defer resolver.deinit();
        var fixture: AdjudicationFixture = .{ .response = try std.json.Stringify.valueAlloc(scratch, response, .{}) };
        var map: MapStore = .{ .alloc = a };
        defer map.deinit();
        try map.store().put("source", "{\"entities\":[{\"id\":\"e\",\"label\":\"concept\",\"text\":\"Antfly database\"}]}");
        var stage: ResolutionStage = .{ .resolver = &resolver, .config_generation = 1, .adjudicate = config.value, .adjudicator = fixture.executor(), .work_retention = .none };
        try testing.expectEqual(RunResult.written, try stage.run(a, map.store(), fixture.provider(), "source", "resolution"));
        const bytes = (try map.store().get(a, "resolution")).?;
        defer a.free(bytes);
        var parsed = try parseResolution(a, bytes);
        defer parsed.deinit();
        try testing.expectEqual(Decision.review, parsed.entities[0].decision);
        try testing.expectEqual(adjudication.Status.abstained, parsed.entities[0].adjudication.?.status);
        stage.adjudicator = null;
        _ = try stage.run(a, map.store(), fixture.provider(), "source", "resolution");
        try testing.expectEqual(@as(usize, 1), fixture.calls);
        // Abstention does not make contradictory votes or malformed distributions valid.
        var altered = entries[0].object.get("answers").?.array.items[0];
        const original_choice = altered.object.get("choice").?;
        try altered.object.put(scratch, "choice", .{ .string = if (std.mem.eql(u8, original_choice.string, "same")) "different" else "same" });
        entries[0].object.getPtr("answers").?.array.items[0] = altered;
        if (failed) response.object.getPtr("answers").?.array.items[0] = altered;
        try testing.expectError(error.InvalidAdjudicationOutput, adjudication.classify(scratch, config.value, response));
        try altered.object.put(scratch, "choice", original_choice);
        // Neither a missing aggregate gate nor a contradictory flag is authoritative.
        _ = trace.object.swapRemove("agreement_status");
        try testing.expectError(error.InvalidAdjudicationOutput, adjudication.classify(scratch, config.value, response));
    }
}

test "REVIEW generated adjudication thresholds follow sampled votes and validate raw evidence" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const config = try adjudication.Config.parse(a,
        \\{"decider":{"decision_method":"generated","generator":{"provider":"antfly","model":"strong"}},"template":"{{m.text}} / {{c.canonical_name}}","question":{"type":"choice","name":"same","instructions":"Same?","choices":[{"value":"same"},{"value":"different"}]},"accept":{"choice":"same","min_probability":0.9},"reject":{"choice":"different","min_probability":0.9}}
    );
    defer config.deinit();
    for ([_]struct { selected: []const u8, same: f64, expected: adjudication.Status }{
        .{ .selected = "same", .same = 0.96, .expected = .accepted },
        .{ .selected = "different", .same = 0.04, .expected = .rejected },
        .{ .selected = "different", .same = 0.96, .expected = .abstained },
        .{ .selected = "same", .same = 0.04, .expected = .abstained },
        .{ .selected = "same", .same = 0.6, .expected = .abstained },
    }) |case| {
        const body = try std.fmt.allocPrint(a,
            \\{{"model":"strong","answers":[{{"name":"same","type":"choice","decision_method":"generated","probability_source":"token_logprobs","raw_structured_answer":"{s}","choice":"{s}","probabilities":[{{"value":"same","probability":{d}}},{{"value":"different","probability":{d}}}]}}]}}
        , .{ case.selected, case.selected, case.same, 1 - case.same });
        var response = try std.json.parseFromSliceLeaky(std.json.Value, a, body, .{});
        try testing.expectEqual(case.expected, try adjudication.classify(a, config.value, response));
        const answer = &response.object.getPtr("answers").?.array.items[0];
        try answer.object.put(a, "raw_structured_answer", .{ .string = "not-the-vote" });
        try testing.expectError(error.InvalidAdjudicationOutput, adjudication.classify(a, config.value, response));
        try answer.object.put(a, "raw_structured_answer", .{ .string = case.selected });
        try answer.object.put(a, "choice", .{ .string = "unknown" });
        try testing.expectError(error.InvalidAdjudicationOutput, adjudication.classify(a, config.value, response));
    }
    const verdict_config = try adjudication.Config.parse(a,
        \\{"decider":{"decision_method":"generated","probabilities":"verdict_only","generator":{"provider":"antfly","model":"strong"}},"template":"{{m.text}} / {{c.canonical_name}}","question":{"type":"choice","name":"same","instructions":"Same?","choices":[{"value":"same"},{"value":"different"}]},"accept":{"choice":"same","min_probability":1}}
    );
    defer verdict_config.deinit();
    const wrong_verdict = try std.json.parseFromSliceLeaky(std.json.Value, a,
        \\{"model":"strong","answers":[{"name":"same","type":"choice","decision_method":"generated","probability_source":"verdict","raw_structured_answer":"different","choice":"different","probabilities":[{"value":"same","probability":1},{"value":"different","probability":0}]}]}
    , .{});
    try testing.expectError(error.InvalidAdjudicationOutput, adjudication.classify(a, verdict_config.value, wrong_verdict));
}

test "REVIEW upstream Decisions methods preserve abstention through mint and offline replay" {
    const a = testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const scratch = arena.allocator();
    const config = try adjudication.Config.parse(a,
        \\{"decider":{"provider":"antfly","model":"deciders/upstream","url":"http://upstream.example/ai/v1"},"template":"{{m.text}} / {{c.canonical_name}}","question":{"type":"choice","name":"same","instructions":"Same?","choices":[{"value":"same"},{"value":"different"}]},"accept":{"choice":"same","min_probability":0.9},"on_failure":"mint"}
    );
    defer config.deinit();
    for ([_]enum { typed, generated, verdict, sampled }{ .typed, .generated, .verdict, .sampled }) |mode| {
        for ([_][]const u8{ "disagreed", "unverified", "agreed", "absent" }) |status| {
            var response = try std.json.parseFromSliceLeaky(std.json.Value, scratch, adjudication_test_response, .{});
            const answer = &response.object.getPtr("answers").?.array.items[0];
            if (mode != .typed) {
                try answer.object.put(scratch, "decision_method", .{ .string = "generated" });
                try answer.object.put(scratch, "probability_source", .{ .string = if (mode == .verdict) "verdict" else "token_logprobs" });
                try answer.object.put(scratch, "raw_structured_answer", .{ .string = if (mode == .sampled) "different" else "same" });
                if (mode == .sampled) try answer.object.put(scratch, "choice", .{ .string = "different" });
                if (mode == .verdict) {
                    const probabilities = answer.object.getPtr("probabilities").?.array.items;
                    try probabilities[0].object.put(scratch, "probability", .{ .integer = 1 });
                    try probabilities[1].object.put(scratch, "probability", .{ .integer = 0 });
                }
            }
            const trace = try std.json.parseFromSliceLeaky(std.json.Value, scratch, try std.fmt.allocPrint(scratch,
                \\{{"agreement_status":"{s}"{s}}}
            , .{ status, if (std.mem.eql(u8, status, "disagreed")) ",\"agreed\":false,\"disagreed_questions\":[\"same\"]" else if (std.mem.eql(u8, status, "agreed")) ",\"agreed\":true" else "" }), .{});
            const absent = std.mem.eql(u8, status, "absent");
            if (!absent) try response.object.put(scratch, "cascade", trace);
            const blocked = (!absent and !std.mem.eql(u8, status, "agreed")) or mode == .sampled;
            try testing.expectEqual(if (blocked) adjudication.Status.abstained else adjudication.Status.accepted, try adjudication.classify(scratch, config.value, response));
            var resolver = try Resolver.parse(a,
                \\{"table":"entities","key_template":"concept/{{ uslug _entity.text }}","scorer":{"comparisons":[],"combine":{"bias":1},"decision":{"match":0.95,"review":0.6}}}
            );
            defer resolver.deinit();
            var fixture: AdjudicationFixture = .{ .response = try std.json.Stringify.valueAlloc(scratch, response, .{}) };
            var map: MapStore = .{ .alloc = a };
            defer map.deinit();
            try map.store().put("source", "{\"entities\":[{\"id\":\"e\",\"label\":\"concept\",\"text\":\"Antfly database\"}]}");
            var stage: ResolutionStage = .{ .resolver = &resolver, .config_generation = 1, .adjudicate = config.value, .adjudicator = fixture.executor(), .work_retention = .none };
            _ = try stage.run(a, map.store(), fixture.provider(), "source", "resolution");
            const bytes = (try map.store().get(a, "resolution")).?;
            defer a.free(bytes);
            var parsed = try parseResolution(a, bytes);
            defer parsed.deinit();
            try testing.expectEqual(if (blocked) Decision.review else Decision.match, parsed.entities[0].decision);
            try testing.expectEqual(if (blocked) adjudication.Status.abstained else adjudication.Status.accepted, parsed.entities[0].adjudication.?.status);
            stage.adjudicator = null;
            if (!absent and std.mem.eql(u8, status, "agreed")) {
                // Metadata-only historical summaries cannot establish an
                // empty dependency set. Vetoes may still replay safely.
                try testing.expectError(error.CapabilityDiscoveryUnavailable, stage.run(a, map.store(), fixture.provider(), "source", "resolution"));
                try testing.expectEqualStrings(bytes, (try map.store().get(scratch, "resolution")).?);
            } else _ = try stage.run(a, map.store(), fixture.provider(), "source", "resolution");
            try testing.expectEqual(@as(usize, 1), fixture.calls);
            if (!absent) {
                try response.object.getPtr("cascade").?.object.put(scratch, "agreed", .{ .bool = !std.mem.eql(u8, status, "agreed") });
                try testing.expectError(error.InvalidAdjudicationOutput, adjudication.classify(scratch, config.value, response));
                _ = response.object.swapRemove("cascade");
            }
            if (mode != .typed) {
                // A valid veto cannot excuse invalid raw evidence or broaden other
                // providers' trained-only result contract.
                try answer.object.put(scratch, "raw_structured_answer", .{ .string = "not-the-vote" });
                try testing.expectError(error.InvalidAdjudicationOutput, adjudication.classify(scratch, config.value, response));
                try answer.object.put(scratch, "raw_structured_answer", answer.object.get("choice").?);
                if (mode != .verdict) {
                    try answer.object.put(scratch, "probability_source", .{ .string = "verdict" });
                    try testing.expectError(error.InvalidAdjudicationOutput, adjudication.classify(scratch, config.value, response));
                }
                var trained = config.value;
                trained.decider = try std.json.parseFromSliceLeaky(std.json.Value, scratch, "{\"provider\":\"jev\",\"model\":\"trained\"}", .{});
                try testing.expectError(error.InvalidAdjudicationOutput, adjudication.classify(scratch, trained, response));
            }
        }
    }
}

test "REVIEW frozen cascades validate proxied generated stages without per-result plans" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const raw =
        \\{"decider":{"decision_method":"cascade","cascade":{"stages":[{"name":"fast","decider":{"provider":"jev","model":"fast"}},{"name":"strong","decider":{"provider":"antfly","model":"remote"},"require_agreement":true,"when":{"question":"same","choice":"same","probability_between":[0.3,1]}}]}},"template":"{{m.text}} / {{c.canonical_name}}","question":{"type":"choice","name":"same","instructions":"Same?","choices":[{"value":"same"},{"value":"different"}]},"accept":{"choice":"same","min_probability":0.9},"on_failure":"mint"}
    ;
    const config = try adjudication.Config.parse(a, raw);
    defer config.deinit();
    var fixed = std.heap.FixedBufferAllocator.init(try a.alloc(u8, 2 * 1024 * 1024));
    var classifier = try adjudication.Classifier.init(fixed.allocator(), config.value);
    defer classifier.deinit();
    for ([_][]const u8{ "agreed", "disagreed", "unverified", "absent" }) |upstream_status| {
        const response = try std.json.parseFromSliceLeaky(std.json.Value, a, try adjudicationCascadeResponse(a, config.value), .{});
        const cascade = response.object.getPtr("cascade").?;
        const stage = &cascade.object.getPtr("stages").?.array.items[1];
        try stage.object.put(a, "decision_method", .{ .string = "typed" });
        const blocked = std.mem.eql(u8, upstream_status, "disagreed") or std.mem.eql(u8, upstream_status, "unverified");
        const summary = try std.json.parseFromSliceLeaky(std.json.Value, a, try std.fmt.allocPrint(a,
            \\{{"agreement_status":"{s}"{s}}}
        , .{ upstream_status, if (std.mem.eql(u8, upstream_status, "disagreed")) ",\"agreed\":false,\"disagreed_questions\":[\"same\"]" else if (std.mem.eql(u8, upstream_status, "agreed")) ",\"agreed\":true" else "" }), .{});
        if (!std.mem.eql(u8, upstream_status, "absent")) try stage.object.put(a, "upstream_agreement", summary);
        try stage.object.put(a, "agreement_status", .{ .string = if (blocked) "unverified" else "agreed" });
        if (!blocked) try stage.object.put(a, "agreed", .{ .bool = true });
        for (summary.object.keys(), summary.object.values()) |key, value| if (blocked) try cascade.object.put(a, key, value);
        if (!blocked) {
            try cascade.object.put(a, "agreement_status", .{ .string = "agreed" });
            try cascade.object.put(a, "agreed", .{ .bool = true });
        }
        const used = fixed.end_index;
        for (0..256) |_| try testing.expectEqual(if (blocked) adjudication.Status.abstained else adjudication.Status.accepted, try classifier.classify(response));
        try testing.expectEqual(used, fixed.end_index);
        // Local trace assertions and raw generated evidence remain mandatory.
        const answer = &response.object.getPtr("answers").?.array.items[0];
        try answer.object.put(a, "raw_structured_answer", .{ .string = "different" });
        try testing.expectError(error.InvalidAdjudicationOutput, classifier.classify(response));
    }
}

const RevisionedAdjudicationFixture = struct {
    base: AdjudicationFixture = .{},
    revision: [32]u8 = @splat(0xaa),
    probes: usize = 0,
    fail: bool = false,
    missing: bool = false,
    fn execute(ptr: *anyopaque, alloc: std.mem.Allocator, request: adjudication.Request) ![]u8 {
        const self: *@This() = @ptrCast(@alignCast(ptr));
        return AdjudicationFixture.execute(&self.base, alloc, request);
    }
    fn revisionFor(ptr: *anyopaque, alloc: std.mem.Allocator, specification: []const u8, _: u32) !?[32]u8 {
        const self: *@This() = @ptrCast(@alignCast(ptr));
        self.probes += 1;
        const request = try std.json.parseFromSliceLeaky(std.json.Value, alloc, specification, .{});
        const model = if (request.object.get("decision_revision_probe")) |value| blk: {
            const probe = value.object;
            const original = try std.json.parseFromSliceLeaky(std.json.Value, alloc, probe.get("specification").?.string, .{});
            try testing.expectEqualStrings("remote", original.object.get("decider").?.object.get("model").?.string);
            break :blk probe.get("model").?.string;
        } else request.object.get("decider").?.object.get("generator").?.object.get("model").?.string;
        if (self.fail) return error.CapabilityDiscoveryUnavailable;
        if (self.missing) return null;
        if (request.object.get("decision_revision_probe")) |probe| if (probe.object.get("dependencies")) |nodes| {
            if (nodes == .array) {
                for (nodes.array.items) |*node| if (std.mem.eql(u8, node.object.get("kind").?.string, "model")) {
                    const revision: [32]u8 = if (std.mem.eql(u8, node.object.get("model").?.string, "leaf-b")) @splat(0xcc) else self.revision;
                    try node.object.put(alloc, "identity", .{ .string = try alloc.dupe(u8, &std.fmt.bytesToHex(revision, .lower)) });
                };
                var manifest: @import("antfly_decisions").revisions.Manifest = .{};
                var projection = std.json.Value{ .object = .empty };
                try projection.object.put(alloc, "upstream_revisions", nodes);
                try projection.object.put(alloc, "upstream_revisions_version", .{ .integer = 1 });
                try manifest.collect(projection);
                return manifest.digest(false);
            }
        };
        return if (std.mem.eql(u8, model, "leaf-b")) @splat(0xcc) else self.revision;
    }
    fn executor(self: *@This()) adjudication.Executor {
        return .{ .ptr = self, .execute = execute, .model_revision = revisionFor };
    }
    fn response(alloc: std.mem.Allocator, cfg: adjudication.Config, revision: [32]u8, model: []const u8, veto: bool) !std.json.Value {
        var source = try std.json.parseFromSliceLeaky(std.json.Value, alloc, adjudication_test_response, .{});
        try source.object.put(alloc, "model", .{ .string = model });
        try source.object.put(alloc, "model_revision", .{ .string = try alloc.dupe(u8, &std.fmt.bytesToHex(revision, .lower)) });
        const answer = &source.object.getPtr("answers").?.array.items[0];
        try answer.object.put(alloc, "decision_method", .{ .string = "generated" });
        try answer.object.put(alloc, "raw_structured_answer", .{ .string = "same" });
        try answer.object.put(alloc, "probability_source", .{ .string = "token_logprobs" });
        const summary = try std.json.parseFromSliceLeaky(std.json.Value, alloc,
            \\{"agreement_status":"disagreed","agreed":false,"disagreed_questions":["same"]}
        , .{});
        if (cfg.cascadeStages().len == 0) {
            if (veto) try source.object.put(alloc, "cascade", summary);
            return source;
        }
        var result = try std.json.parseFromSliceLeaky(std.json.Value, alloc, try adjudicationCascadeResponse(alloc, cfg), .{});
        const cascade = result.object.getPtr("cascade").?;
        const stage = &cascade.object.getPtr("stages").?.array.items[1];
        try stage.object.put(alloc, "decision_method", .{ .string = "typed" });
        for ([_][]const u8{ "answers", "model", "model_revision" }) |key| {
            try result.object.put(alloc, key, source.object.get(key).?);
            try stage.object.put(alloc, key, source.object.get(key).?);
        }
        if (veto) try source.object.put(alloc, "cascade", summary);
        var manifest: @import("antfly_decisions").revisions.Manifest = .{};
        try manifest.collect(source);
        try stage.object.put(alloc, "upstream_revisions", try manifest.value(alloc));
        try stage.object.put(alloc, "upstream_revisions_version", .{ .integer = 2 });
        try stage.object.put(alloc, "upstream_revisions_complete", .{ .bool = !manifest.incomplete });
        try stage.object.put(alloc, "agreement_status", .{ .string = if (veto) "unverified" else "agreed" });
        if (veto) {
            try stage.object.put(alloc, "upstream_agreement", summary);
            for (summary.object.keys(), summary.object.values()) |key, value| try cascade.object.put(alloc, key, value);
        } else {
            try stage.object.put(alloc, "agreed", .{ .bool = true });
            try cascade.object.put(alloc, "agreement_status", .{ .string = "agreed" });
            try cascade.object.put(alloc, "agreed", .{ .bool = true });
        }
        return result;
    }
};

test "REVIEW generated revisions pin direct proxy cascade and explicit receipts and preserve failures" {
    const a = testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const scratch = arena.allocator();
    const Fixture = RevisionedAdjudicationFixture;
    for ([_]enum { proxy, cascade, generated }{ .proxy, .cascade, .generated }) |mode| {
        const cascade = mode == .cascade;
        const explicit = mode == .generated;
        const raw = try std.fmt.allocPrint(scratch,
            \\{{"decider":{s},"template":"{{{{m.text}}}} / {{{{c.canonical_name}}}}","question":{{"type":"choice","name":"same","instructions":"Same?","choices":[{{"value":"same"}},{{"value":"different"}}]}},"accept":{{"choice":"same","min_probability":0.9}},"on_failure":"mint"}}
        , .{if (cascade)
            \\{"decision_method":"cascade","cascade":{"stages":[{"name":"fast","decider":{"provider":"jev","model":"fast"}},{"name":"strong","decider":{"model":"remote"},"require_agreement":true,"when":{"question":"same","choice":"same","probability_between":[0.3,1]}}]}}
        else if (explicit)
            \\{"decision_method":"generated","generator":{"provider":"antfly","model":"leaf-a"}}
        else
            \\{"provider":"antfly","model":"remote"}
        });
        const config = try adjudication.Config.parse(a, raw);
        defer config.deinit();
        var fixture = Fixture{};
        const initial = try Fixture.response(scratch, config.value, fixture.revision, "leaf-a", false);
        try testing.expectEqual(adjudication.Status.accepted, try adjudication.classify(scratch, config.value, initial));
        if (!explicit) {
            var cache: adjudication.Config.RevisionCache = .{};
            defer cache.deinit(scratch);
            try testing.expect((try config.value.responseRevision(scratch, initial, null, &cache)) != null);
            for (0..32) |_| _ = try config.value.responseRevision(scratch, initial, fixture.executor(), &cache);
            try testing.expectEqual(@as(usize, 1), fixture.probes);
            const other = try Fixture.response(scratch, config.value, @splat(0xcc), "leaf-b", false);
            _ = try config.value.responseRevision(scratch, other, fixture.executor(), &cache);
            try testing.expectEqual(@as(usize, 2), fixture.probes);
        }
        fixture.probes = 0;
        fixture.base.response = try std.json.Stringify.valueAlloc(scratch, initial, .{});
        var resolver = try Resolver.parse(a,
            \\{"table":"entities","key_template":"concept/{{ uslug _entity.text }}","scorer":{"comparisons":[],"combine":{"bias":1},"decision":{"match":0.95,"review":0.6}}}
        );
        defer resolver.deinit();
        var map: MapStore = .{ .alloc = a };
        defer map.deinit();
        try map.store().put("source", "{\"entities\":[{\"id\":\"e\",\"label\":\"concept\",\"text\":\"Antfly database\"}]}");
        var stage: ResolutionStage = .{ .resolver = &resolver, .config_generation = 1, .adjudicate = config.value, .adjudicator = fixture.executor(), .work_retention = .none };
        _ = try stage.run(a, map.store(), fixture.base.provider(), "source", "resolution");
        try testing.expectEqual(@as(usize, if (explicit) 1 else 0), fixture.probes);
        _ = try stage.run(a, map.store(), fixture.base.provider(), "source", "resolution");
        try testing.expectEqual(@as(usize, 1), fixture.base.calls);
        try testing.expectEqual(@as(usize, if (explicit) 2 else 1), fixture.probes);
        // Migrate earlier dependency-free proxy bindings and the old native
        // hex-hash binding only after verifying the same recorded revision.
        const current_bytes = (try map.store().get(a, "resolution")).?;
        defer a.free(current_bytes);
        const legacy = try std.json.parseFromSliceLeaky(std.json.Value, scratch, current_bytes, .{});
        const legacy_evidence = &legacy.object.getPtr("entities").?.array.items[0].object.getPtr("adjudication").?.*;
        const source_bytes = (try map.store().get(scratch, "source")).?;
        const base_hash = try fingerprintHex(scratch, .{ stage.config_generation, stage.execution_dependency, try config.value.semantic(scratch), source_bytes, stage.mention_descriptions_json, stage.sibling_resolutions_json });
        var old_digest: [32]u8 = undefined;
        std.crypto.hash.sha2.Sha256.hash(&std.fmt.bytesToHex(fixture.revision, .lower), &old_digest, .{});
        try legacy_evidence.object.put(scratch, "execution_hash", .{ .string = if (explicit) try fingerprintHex(scratch, .{ base_hash, old_digest }) else base_hash });
        const legacy_bytes = try std.json.Stringify.valueAlloc(scratch, legacy, .{});
        try map.store().put("resolution", legacy_bytes);
        fixture.fail = true;
        try testing.expectError(error.CapabilityDiscoveryUnavailable, stage.run(a, map.store(), fixture.base.provider(), "source", "resolution"));
        const unchanged_legacy = (try map.store().get(a, "resolution")).?;
        defer a.free(unchanged_legacy);
        try testing.expectEqualStrings(legacy_bytes, unchanged_legacy);
        fixture.fail = false;
        _ = try stage.run(a, map.store(), fixture.base.provider(), "source", "resolution");
        try testing.expectEqual(@as(usize, 1), fixture.base.calls);
        const before = (try map.store().get(a, "resolution")).?;
        defer a.free(before);
        fixture.fail = true;
        try testing.expectError(error.CapabilityDiscoveryUnavailable, stage.run(a, map.store(), fixture.base.provider(), "source", "resolution"));
        fixture.fail = false;
        fixture.missing = true;
        try testing.expectError(error.CapabilityDiscoveryUnavailable, stage.run(a, map.store(), fixture.base.provider(), "source", "resolution"));
        fixture.missing = false;
        stage.adjudicator = null;
        try testing.expectError(error.CapabilityDiscoveryUnavailable, stage.run(a, map.store(), fixture.base.provider(), "source", "resolution"));
        const retained = (try map.store().get(a, "resolution")).?;
        defer a.free(retained);
        try testing.expectEqualStrings(before, retained);
        try testing.expectEqual(@as(usize, 1), fixture.base.calls);
        stage.adjudicator = fixture.executor();
        fixture.revision = @splat(0xbb);
        fixture.base.response = try std.json.Stringify.valueAlloc(scratch, try Fixture.response(scratch, config.value, fixture.revision, "leaf-a", true), .{});
        _ = try stage.run(a, map.store(), fixture.base.provider(), "source", "resolution");
        try testing.expectEqual(@as(usize, 2), fixture.base.calls);
        const updated = (try map.store().get(a, "resolution")).?;
        defer a.free(updated);
        var parsed = try parseResolution(a, updated);
        defer parsed.deinit();
        try testing.expectEqual(Decision.review, parsed.entities[0].decision);
        try testing.expectEqual(adjudication.Status.abstained, parsed.entities[0].adjudication.?.status);
        _ = try stage.run(a, map.store(), fixture.base.provider(), "source", "resolution");
        try testing.expectEqual(@as(usize, 2), fixture.base.calls);
    }
}

test "REVIEW receipt replay retracts historical veto verdicts migrates native failures and rejects malformed responses" {
    const a = testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const scratch = arena.allocator();
    const Fixture = struct {
        base: AdjudicationFixture = .{},
        legacy: bool = false,
        missing: bool = false,
        fn execute(ptr: *anyopaque, alloc: std.mem.Allocator, request: adjudication.Request) ![]u8 {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            return AdjudicationFixture.execute(&self.base, alloc, request);
        }
        fn revision(ptr: *anyopaque, _: std.mem.Allocator, _: []const u8, _: u32) !?[32]u8 {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            if (self.missing) return null;
            const raw: [32]u8 = @splat(0xaa);
            if (!self.legacy) return raw;
            var old: [32]u8 = undefined;
            std.crypto.hash.sha2.Sha256.hash(&std.fmt.bytesToHex(raw, .lower), &old, .{});
            return old;
        }
        fn executor(self: *@This()) adjudication.Executor {
            return .{ .ptr = self, .execute = execute, .model_revision = revision };
        }
    };
    var resolver = try Resolver.parse(a,
        \\{"table":"entities","key_template":"concept/{{uslug _entity.text}}","scorer":{"comparisons":[],"combine":{"bias":1},"decision":{"match":0.95,"review":0.6}}}
    );
    defer resolver.deinit();
    for ([_]enum { veto, failure, budget, malformed }{ .veto, .failure, .budget, .malformed }) |mode| {
        const generated = mode != .veto;
        const cfg = try adjudication.Config.parse(a, if (generated)
            \\{"decider":{"decision_method":"generated","generator":{"provider":"antfly","model":"leaf"}},"template":"{{m.text}} / {{c.canonical_name}}","question":{"type":"choice","name":"same","instructions":"Same?","choices":[{"value":"same"},{"value":"different"}]},"accept":{"choice":"same","min_probability":0.9},"on_failure":"mint"}
        else
            adjudication_test_config);
        defer cfg.deinit();
        var fixture = Fixture{};
        var response = try std.json.parseFromSliceLeaky(std.json.Value, scratch, adjudication_test_response, .{});
        if (generated) {
            const answer = &response.object.getPtr("answers").?.array.items[0];
            try answer.object.put(scratch, "decision_method", .{ .string = "generated" });
            try answer.object.put(scratch, "raw_structured_answer", .{ .string = "same" });
            try answer.object.put(scratch, "probability_source", .{ .string = "token_logprobs" });
            try response.object.put(scratch, "model_revision", .{ .string = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa" });
        }
        fixture.base.response = try std.json.Stringify.valueAlloc(scratch, response, .{});
        fixture.legacy = mode == .failure or mode == .budget;
        if (mode == .failure) fixture.base.fail = error.CapabilityDiscoveryUnavailable;
        if (mode == .budget) fixture.base.fail = error.Timeout;
        var map = MapStore{ .alloc = a };
        defer map.deinit();
        try map.store().put("source", "{\"entities\":[{\"id\":\"e\",\"label\":\"concept\",\"text\":\"Antfly database\"}]}");
        var stage: ResolutionStage = .{ .resolver = &resolver, .config_generation = 1, .adjudicate = cfg.value, .adjudicator = fixture.executor(), .work_retention = .none };
        _ = try stage.run(a, map.store(), fixture.base.provider(), "source", "resolution");
        const saved = (try map.store().get(scratch, "resolution")).?;
        var stored = try std.json.parseFromSliceLeaky(std.json.Value, scratch, saved, .{});
        const evidence = stored.object.getPtr("entities").?.array.items[0].object.getPtr("adjudication").?;
        switch (mode) {
            .veto => {
                // This was a valid accepted receipt before upstream veto
                // interpretation was introduced. Keep its old binding/status.
                try response.object.put(scratch, "cascade", try std.json.parseFromSliceLeaky(std.json.Value, scratch,
                    \\{"agreement_status":"disagreed","agreed":false,"disagreed_questions":["same"]}
                , .{}));
                try evidence.object.put(scratch, "response", response);
                stage.adjudicator = null;
            },
            .failure, .budget => {
                fixture.missing = true;
                try testing.expectError(error.CapabilityDiscoveryUnavailable, stage.run(a, map.store(), fixture.base.provider(), "source", "resolution"));
                try testing.expectEqualStrings(saved, (try map.store().get(scratch, "resolution")).?);
                fixture.missing = false;
                fixture.legacy = false;
                fixture.base.fail = null;
            },
            .malformed => try evidence.object.put(scratch, "response", .{ .array = std.array_list.Managed(std.json.Value).init(scratch) }),
        }
        const edited = try std.json.Stringify.valueAlloc(scratch, stored, .{});
        try map.store().put("resolution", edited);
        if (mode == .malformed) {
            try testing.expectError(error.InvalidAdjudicationOutput, stage.run(a, map.store(), fixture.base.provider(), "source", "resolution"));
            try testing.expectEqualStrings(edited, (try map.store().get(scratch, "resolution")).?);
        } else {
            _ = try stage.run(a, map.store(), fixture.base.provider(), "source", "resolution");
            var parsed = try parseResolution(a, (try map.store().get(scratch, "resolution")).?);
            defer parsed.deinit();
            try testing.expectEqual(if (mode == .veto) Decision.review else Decision.new, parsed.entities[0].decision);
            try testing.expectEqual(if (mode == .veto) adjudication.Status.abstained else if (mode == .budget) adjudication.Status.budget_exhausted else adjudication.Status.failed, parsed.entities[0].adjudication.?.status);
            try testing.expectEqualStrings("Antfly database", parsed.entities[0].canonical_name);
            try testing.expectEqualStrings("concept/antfly_database", parsed.entities[0].doc_ref.key);
        }
        try testing.expectEqual(@as(usize, 1), fixture.base.calls);
    }
}

test "REVIEW composite proxy dependencies verify earlier generated leaves with a typed final" {
    const a = testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const scratch = arena.allocator();
    const config = try adjudication.Config.parse(a, adjudication_test_config);
    defer config.deinit();
    const Fixture = struct {
        calls: usize = 0,
        changed: bool = false,
        fn execute(_: *anyopaque, _: std.mem.Allocator, _: adjudication.Request) ![]u8 {
            return error.UnexpectedInferenceDuringDiscovery;
        }
        fn revision(ptr: *anyopaque, alloc: std.mem.Allocator, raw: []const u8, _: u32) !?[32]u8 {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.calls += 1;
            const envelope = try std.json.parseFromSliceLeaky(std.json.Value, alloc, raw, .{});
            const request = try adjudication.Config.parseRevisionRequest(alloc, envelope.object.get("decision_revision_probe").?);
            try testing.expectEqual(@as(u32, 2), request.version);
            var manifest: @import("antfly_decisions").revisions.Manifest = .{};
            var flat = try std.json.parseFromSliceLeaky(std.json.Value, alloc, try std.json.Stringify.valueAlloc(alloc, request.dependencies.?, .{ .emit_null_optional_fields = false }), .{});
            if (self.changed) try flat.array.items[0].object.put(alloc, "identity", .{ .string = "cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc" });
            var projection = std.json.Value{ .object = .empty };
            try projection.object.put(alloc, "upstream_revisions", flat);
            try projection.object.put(alloc, "upstream_revisions_version", .{ .integer = 1 });
            try manifest.collect(projection);
            return manifest.digest(false);
        }
    };
    const response = try std.json.parseFromSliceLeaky(std.json.Value, scratch,
        \\{"model":"typed-final","answers":[{"decision_method":"typed"}],"cascade":{"definition_sha256":"bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb","stages":[{"name":"fast","decision_method":"generated","model":"gen","model_revision":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa","answers":[{"decision_method":"generated"}]},{"name":"strong","decision_method":"typed","upstream_revisions_version":1,"upstream_revisions":[],"model":"typed-final","answers":[{"decision_method":"typed"}]}]}}
    , .{});
    var fixture = Fixture{};
    const executor: adjudication.Executor = .{ .ptr = &fixture, .execute = Fixture.execute, .model_revision = Fixture.revision };
    var cache: adjudication.Config.RevisionCache = .{};
    defer cache.deinit(scratch);
    const recorded = (try config.value.responseRevision(scratch, response, null, &cache)).?;
    for (0..32) |_| try testing.expectEqualSlices(u8, &recorded, &(try config.value.responseRevision(scratch, response, executor, &cache)).?);
    try testing.expectEqual(@as(usize, 1), fixture.calls);
    fixture.changed = true;
    var next_batch: adjudication.Config.RevisionCache = .{};
    defer next_batch.deinit(scratch);
    const refreshed = (try config.value.responseRevision(scratch, response, executor, &next_batch)).?;
    try testing.expect(!std.mem.eql(u8, &recorded, &refreshed));
    try testing.expectEqual(@as(usize, 2), fixture.calls);
}

test "REVIEW ordinary abstentions refresh on changed generated revisions" {
    const a = testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const scratch = arena.allocator();
    const Fixture = RevisionedAdjudicationFixture;
    const cascade = @import("antfly_decisions").cascade;
    const Upstream = struct {
        strong: std.json.Value,
        veto: bool,
        fn run(ptr: *anyopaque, alloc: std.mem.Allocator, index: usize, _: cascade.Stage, indices: []const usize) !cascade.StageResult {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            var fast = try std.json.parseFromSliceLeaky(std.json.Value, alloc, adjudication_test_response, .{});
            try fast.object.put(alloc, "model", .{ .string = "fast" });
            if (self.veto) {
                const answer = &fast.object.getPtr("answers").?.array.items[0];
                try answer.object.put(alloc, "choice", .{ .string = "different" });
                const probabilities = answer.object.getPtr("probabilities").?.array.items;
                try probabilities[0].object.put(alloc, "probability", .{ .float = 0.4 });
                try probabilities[1].object.put(alloc, "probability", .{ .float = 0.6 });
            }
            const values = try alloc.alloc(?std.json.Value, indices.len);
            for (values) |*value| value.* = if (index == 0) fast else self.strong;
            const failures = try alloc.alloc(?anyerror, indices.len);
            @memset(failures, null);
            return .{ .values = values, .failures = failures };
        }
        fn response(alloc: std.mem.Allocator, cfg: adjudication.Config, revision: [32]u8, veto: bool) !std.json.Value {
            const definition = try cascade.compile(alloc, try std.json.parseFromSliceLeaky(std.json.Value, alloc,
                \\{"stages":[{"name":"fast","decider":{"provider":"jev","model":"fast"}},{"name":"strong","decider":{"decision_method":"generated","generator":{"model":"leaf-a"}},"require_agreement":true,"when":{"question":"same","choice":"same","probability_between":[0.3,1]}}]}
            , .{}));
            var self: @This() = .{ .strong = try Fixture.response(alloc, cfg, revision, "leaf-a", false), .veto = veto };
            const result = try cascade.execute(alloc, &definition, "upstream", 1, .{ .ptr = &self, .run = run });
            const value = result.values[0].?;
            _ = try cascade.validateTrace(&definition, value);
            return value;
        }
    };
    const config = try adjudication.Config.parse(a,
        \\{"decider":{"model":"remote"},"template":"{{m.text}} / {{c.canonical_name}}","question":{"type":"choice","name":"same","instructions":"Same?","choices":[{"value":"same"},{"value":"different"}]},"accept":{"choice":"same","min_probability":0.9}}
    );
    defer config.deinit();
    var fixture = Fixture{};
    var response = try Fixture.response(scratch, config.value, fixture.revision, "leaf-a", false);
    const probabilities = response.object.getPtr("answers").?.array.items[0].object.getPtr("probabilities").?.array.items;
    try probabilities[0].object.put(scratch, "probability", .{ .float = 0.6 });
    try probabilities[1].object.put(scratch, "probability", .{ .float = 0.4 });
    fixture.base.response = try std.json.Stringify.valueAlloc(scratch, response, .{});
    var resolver = try Resolver.parse(a,
        \\{"table":"entities","key_template":"concept/{{uslug _entity.text}}","scorer":{"comparisons":[],"combine":{"bias":1},"decision":{"match":0.95,"review":0.6}}}
    );
    defer resolver.deinit();
    var map = MapStore{ .alloc = a };
    defer map.deinit();
    try map.store().put("source", "{\"entities\":[{\"id\":\"e\",\"label\":\"concept\",\"text\":\"Antfly database\"}]}");
    var stage: ResolutionStage = .{ .resolver = &resolver, .config_generation = 1, .adjudicate = config.value, .adjudicator = fixture.executor(), .work_retention = .none };
    _ = try stage.run(a, map.store(), fixture.base.provider(), "source", "resolution");
    stage.adjudicator = null;
    const before = (try map.store().get(scratch, "resolution")).?;
    try testing.expectError(error.CapabilityDiscoveryUnavailable, stage.run(a, map.store(), fixture.base.provider(), "source", "resolution"));
    try testing.expectEqualStrings(before, (try map.store().get(scratch, "resolution")).?);
    stage.adjudicator = fixture.executor();
    fixture.revision = @splat(0xbb);
    fixture.base.response = try std.json.Stringify.valueAlloc(scratch, try Fixture.response(scratch, config.value, fixture.revision, "leaf-a", false), .{});
    _ = try stage.run(a, map.store(), fixture.base.provider(), "source", "resolution");
    var parsed = try parseResolution(a, (try map.store().get(scratch, "resolution")).?);
    defer parsed.deinit();
    try testing.expectEqual(@as(usize, 2), fixture.base.calls);
    try testing.expectEqual(Decision.match, parsed.entities[0].decision);
    fixture.revision = @splat(0xcc);
    const veto = try Upstream.response(scratch, config.value, fixture.revision, true);
    fixture.base.response = try std.json.Stringify.valueAlloc(scratch, veto, .{});
    _ = try stage.run(a, map.store(), fixture.base.provider(), "source", "resolution");
    stage.adjudicator = null;
    _ = try stage.run(a, map.store(), fixture.base.provider(), "source", "resolution");
    try testing.expectEqual(@as(usize, 3), fixture.base.calls);
    stage.adjudicator = fixture.executor();
    fixture.fail = true;
    _ = try stage.run(a, map.store(), fixture.base.provider(), "source", "resolution");
    try testing.expectEqual(@as(usize, 3), fixture.base.calls);
    fixture.fail = false;
    fixture.revision = @splat(0xdd);
    fixture.base.response = try std.json.Stringify.valueAlloc(scratch, try Upstream.response(scratch, config.value, fixture.revision, false), .{});
    _ = try stage.run(a, map.store(), fixture.base.provider(), "source", "resolution");
    try testing.expectEqual(@as(usize, 4), fixture.base.calls);
    var refreshed = try parseResolution(a, (try map.store().get(scratch, "resolution")).?);
    defer refreshed.deinit();
    try testing.expectEqual(Decision.match, refreshed.entities[0].decision);
}

test "REVIEW malformed cached trace answers return controlled errors" {
    const a = testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const scratch = arena.allocator();
    const raw = try std.mem.replaceOwned(u8, scratch, adjudication_cascade_config, "\"question\":\"same\",\"choice\":\"same\",", "");
    const cfg = try adjudication.Config.parse(a, raw);
    defer cfg.deinit();
    var fixture = AdjudicationFixture{ .response = try adjudicationCascadeResponse(scratch, cfg.value) };
    var resolver = try Resolver.parse(a,
        \\{"table":"entities","key_template":"concept/{{uslug _entity.text}}","scorer":{"comparisons":[],"combine":{"bias":1},"decision":{"match":0.95,"review":0.6}}}
    );
    defer resolver.deinit();
    var map = MapStore{ .alloc = a };
    defer map.deinit();
    try map.store().put("source", "{\"entities\":[{\"id\":\"e\",\"label\":\"concept\",\"text\":\"Antfly database\"}]}");
    const stage: ResolutionStage = .{ .resolver = &resolver, .config_generation = 1, .adjudicate = cfg.value, .adjudicator = fixture.executor(), .work_retention = .none };
    _ = try stage.run(a, map.store(), fixture.provider(), "source", "resolution");
    const stored = try std.json.parseFromSliceLeaky(std.json.Value, scratch, (try map.store().get(scratch, "resolution")).?, .{});
    const response = stored.object.getPtr("entities").?.array.items[0].object.getPtr("adjudication").?.object.getPtr("response").?;
    for ([_]std.json.Value{ .null, .{ .bool = true }, .{ .integer = 1 }, .{ .array = std.json.Array.init(scratch) } }) |bad| {
        response.object.getPtr("cascade").?.object.getPtr("stages").?.array.items[0].object.getPtr("answers").?.array.items[0] = bad;
        const bytes = try std.json.Stringify.valueAlloc(scratch, stored, .{});
        try map.store().put("resolution", bytes);
        try testing.expectError(error.InvalidAdjudicationOutput, stage.run(a, map.store(), fixture.provider(), "source", "resolution"));
        try testing.expectEqualStrings(bytes, (try map.store().get(scratch, "resolution")).?);
    }
    try testing.expectEqual(@as(usize, 1), fixture.calls);
}

test "REVIEW changed source invalidates obsolete failures before revision verification" {
    const a = testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const scratch = arena.allocator();
    const Fixture = struct {
        base: AdjudicationFixture = .{},
        missing: bool = false,
        fn execute(ptr: *anyopaque, alloc: std.mem.Allocator, request: adjudication.Request) ![]u8 {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            return AdjudicationFixture.execute(&self.base, alloc, request);
        }
        fn revision(ptr: *anyopaque, _: std.mem.Allocator, _: []const u8, _: u32) !?[32]u8 {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            return if (self.missing) null else @splat(0xaa);
        }
    };
    const cfg = try adjudication.Config.parse(a,
        \\{"decider":{"decision_method":"generated","generator":{"provider":"antfly","model":"leaf"}},"template":"{{m.text}} / {{c.canonical_name}}","question":{"type":"choice","name":"same","instructions":"Same?","choices":[{"value":"same"},{"value":"different"}]},"accept":{"choice":"same","min_probability":0.9},"on_failure":"mint"}
    );
    defer cfg.deinit();
    for ([_]bool{ false, true }) |legacy| {
        for ([_]enum { mention, description, binding }{ .mention, .description, .binding }) |change| {
            if (legacy and change != .mention) continue; // Other legacy changes cannot be proven without their old revision.
            var fixture = Fixture{ .base = .{ .fail = error.Timeout } };
            var response = try std.json.parseFromSliceLeaky(std.json.Value, scratch, adjudication_test_response, .{});
            const answer = &response.object.getPtr("answers").?.array.items[0];
            try answer.object.put(scratch, "decision_method", .{ .string = "generated" });
            try answer.object.put(scratch, "raw_structured_answer", .{ .string = "same" });
            try answer.object.put(scratch, "probability_source", .{ .string = "token_logprobs" });
            fixture.base.response = try std.json.Stringify.valueAlloc(scratch, response, .{});
            var resolver = try Resolver.parse(a,
                \\{"table":"entities","key_template":"concept/{{uslug _entity.text}}","scorer":{"comparisons":[],"combine":{"bias":1},"decision":{"match":0.95,"review":0.6}}}
            );
            defer resolver.deinit();
            var map = MapStore{ .alloc = a };
            defer map.deinit();
            try map.store().put("source", "{\"entities\":[{\"id\":\"e\",\"label\":\"concept\",\"text\":\"Antfly database\"}]}");
            var stage: ResolutionStage = .{ .resolver = &resolver, .config_generation = 1, .adjudicate = cfg.value, .adjudicator = .{ .ptr = &fixture, .execute = Fixture.execute, .model_revision = Fixture.revision }, .work_retention = .none };
            _ = try stage.run(a, map.store(), fixture.base.provider(), "source", "resolution");
            if (legacy) {
                var stored = try std.json.parseFromSliceLeaky(std.json.Value, scratch, (try map.store().get(scratch, "resolution")).?, .{});
                try testing.expect(stored.object.swapRemove("adjudication_execution_hash"));
                try map.store().put("resolution", try std.json.Stringify.valueAlloc(scratch, stored, .{}));
            }
            fixture.missing = true;
            fixture.base.fail = null;
            const prior = (try map.store().get(scratch, "resolution")).?;
            try testing.expectError(error.CapabilityDiscoveryUnavailable, stage.run(a, map.store(), fixture.base.provider(), "source", "resolution"));
            try testing.expectEqualStrings(prior, (try map.store().get(scratch, "resolution")).?);
            switch (change) {
                .mention => try map.store().put("source", "{\"entities\":[{\"id\":\"e\",\"label\":\"concept\",\"text\":\"Antfly changed mention\"}]}"),
                .description => try map.store().put("source", "{\"entities\":[{\"id\":\"e\",\"label\":\"concept\",\"text\":\"Antfly database\",\"description\":\"new description\"}]}"),
                .binding => stage.execution_dependency = "changed-source-binding",
            }
            _ = try stage.run(a, map.store(), fixture.base.provider(), "source", "resolution");
            var parsed = try parseResolution(a, (try map.store().get(scratch, "resolution")).?);
            defer parsed.deinit();
            try testing.expect(parsed.adjudication_execution_hash != null);
            try testing.expectEqual(Decision.match, parsed.entities[0].decision);
            try testing.expectEqual(@as(usize, 2), fixture.base.calls);
        }
    }
}

test "REVIEW proxy revision discovery and inference share a cumulative deadline" {
    const a = testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const scratch = arena.allocator();
    const Fixture = struct {
        base: AdjudicationFixture = .{},
        probes: usize = 0,
        overrun: bool = false,
        changed: bool = false,
        timeouts: [4]u32 = @splat(0),
        execution_timeout: u32 = 0,
        var clock: u64 = 0;
        fn now() u64 {
            return clock;
        }
        fn execute(ptr: *anyopaque, alloc: std.mem.Allocator, request: adjudication.Request) ![]u8 {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.execution_timeout = request.timeout_ms;
            const raw = try AdjudicationFixture.execute(&self.base, alloc, request);
            var response = try std.json.parseFromSliceLeaky(std.json.Value, alloc, raw, .{});
            try response.object.put(alloc, "model", .{ .string = try std.fmt.allocPrint(alloc, "leaf-{d}", .{self.base.calls}) });
            if (self.changed) try response.object.put(alloc, "model_revision", .{ .string = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb" });
            return std.json.Stringify.valueAlloc(alloc, response, .{});
        }
        fn revision(ptr: *anyopaque, _: std.mem.Allocator, _: []const u8, timeout_ms: u32) !?[32]u8 {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.timeouts[self.probes] = timeout_ms;
            self.probes += 1;
            clock += @as(u64, if (self.overrun) timeout_ms else timeout_ms - 1) * std.time.ns_per_ms;
            return if (self.changed) @splat(0xbb) else @splat(0xaa);
        }
    };
    Fixture.clock = 0;
    const cfg = try adjudication.Config.parse(a,
        \\{"decider":{"model":"remote"},"template":"{{m.text}} / {{c.canonical_name}}","question":{"type":"choice","name":"same","instructions":"Same?","choices":[{"value":"same"},{"value":"different"}]},"accept":{"choice":"same","min_probability":0.9},"budget_ms":10,"timeout_ms":10}
    );
    defer cfg.deinit();
    var fixture = Fixture{};
    var response = try std.json.parseFromSliceLeaky(std.json.Value, scratch, adjudication_test_response, .{});
    const answer = &response.object.getPtr("answers").?.array.items[0];
    try answer.object.put(scratch, "decision_method", .{ .string = "generated" });
    try answer.object.put(scratch, "raw_structured_answer", .{ .string = "same" });
    try answer.object.put(scratch, "probability_source", .{ .string = "token_logprobs" });
    try response.object.put(scratch, "model_revision", .{ .string = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa" });
    fixture.base.response = try std.json.Stringify.valueAlloc(scratch, response, .{});
    var resolver = try Resolver.parse(a,
        \\{"table":"entities","key_template":"concept/{{uslug _entity.text}}","scorer":{"comparisons":[],"combine":{"bias":1},"decision":{"match":0.95,"review":0.6}}}
    );
    defer resolver.deinit();
    var map = MapStore{ .alloc = a };
    defer map.deinit();
    try map.store().put("source", "{\"entities\":[{\"id\":\"e1\",\"label\":\"concept\",\"text\":\"Antfly database one\"},{\"id\":\"e2\",\"label\":\"concept\",\"text\":\"Antfly database two\"}]}");
    const stage: ResolutionStage = .{ .resolver = &resolver, .config_generation = 1, .adjudicate = cfg.value, .adjudicator = .{ .ptr = &fixture, .execute = Fixture.execute, .model_revision = Fixture.revision }, .work_retention = .none, .now_ns = Fixture.now };
    _ = try stage.run(a, map.store(), fixture.base.provider(), "source", "resolution");
    try testing.expectEqual(@as(usize, 2), fixture.base.calls);
    _ = try stage.run(a, map.store(), fixture.base.provider(), "source", "resolution");
    try testing.expect(Fixture.clock <= @as(u64, cfg.value.budget_ms) * std.time.ns_per_ms);
    try testing.expectEqualSlices(u32, &.{ 10, 1 }, fixture.timeouts[0..fixture.probes]);
    const before = (try map.store().get(scratch, "resolution")).?;
    fixture.probes = 0;
    fixture.overrun = true;
    Fixture.clock = 0;
    try testing.expectError(error.Timeout, stage.run(a, map.store(), fixture.base.provider(), "source", "resolution"));
    try testing.expectEqual(@as(usize, 1), fixture.probes);
    try testing.expectEqualStrings(before, (try map.store().get(scratch, "resolution")).?);
    try testing.expectEqual(@as(usize, 2), fixture.base.calls);
    fixture.probes = 0;
    fixture.overrun = false;
    fixture.changed = true;
    Fixture.clock = 0;
    _ = try stage.run(a, map.store(), fixture.base.provider(), "source", "resolution");
    try testing.expectEqual(@as(usize, 4), fixture.base.calls);
    try testing.expectEqual(@as(u32, 1), fixture.execution_timeout);
}

test "REVIEW frozen generated cascade verification shares its deadline across stages" {
    const a = testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const scratch = arena.allocator();
    const Fixture = struct {
        base: AdjudicationFixture = .{},
        probes: usize = 0,
        timeouts: [4]u32 = @splat(0),
        var clock: u64 = 0;
        fn now() u64 {
            return clock;
        }
        fn execute(ptr: *anyopaque, alloc: std.mem.Allocator, request: adjudication.Request) ![]u8 {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            return AdjudicationFixture.execute(&self.base, alloc, request);
        }
        fn revision(ptr: *anyopaque, _: std.mem.Allocator, _: []const u8, timeout_ms: u32) !?[32]u8 {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.timeouts[self.probes] = timeout_ms;
            self.probes += 1;
            clock += @as(u64, timeout_ms - 1) * std.time.ns_per_ms;
            return @splat(0xaa);
        }
    };
    Fixture.clock = 0;
    const cfg = try adjudication.Config.parse(a,
        \\{"decider":{"decision_method":"cascade","cascade":{"stages":[{"name":"fast","decider":{"decision_method":"generated","generator":{"model":"fast"}}},{"name":"strong","decider":{"decision_method":"generated","generator":{"model":"strong"}},"require_agreement":true,"when":{"question":"same","choice":"same","probability_between":[0.3,1]}}]}},"template":"{{m.text}} / {{c.canonical_name}}","question":{"type":"choice","name":"same","instructions":"Same?","choices":[{"value":"same"},{"value":"different"}]},"accept":{"choice":"same","min_probability":0.9},"budget_ms":10,"timeout_ms":10}
    );
    defer cfg.deinit();
    try cfg.value.decider.object.getPtr("cascade").?.object.put(scratch, "budget", try std.json.parseFromSliceLeaky(std.json.Value, scratch, "{\"deadline_ms\":6}", .{}));
    var fixture = Fixture{};
    var response = try std.json.parseFromSliceLeaky(std.json.Value, scratch, try adjudicationCascadeResponse(scratch, cfg.value), .{});
    const stages = response.object.getPtr("cascade").?.object.getPtr("stages").?.array.items;
    for (stages) |*stage| {
        try stage.object.put(scratch, "model_revision", .{ .string = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa" });
        try stage.object.put(scratch, "decision_method", .{ .string = "generated" });
        const answer = &stage.object.getPtr("answers").?.array.items[0];
        try answer.object.put(scratch, "decision_method", .{ .string = "generated" });
        try answer.object.put(scratch, "raw_structured_answer", .{ .string = "same" });
        try answer.object.put(scratch, "probability_source", .{ .string = "token_logprobs" });
    }
    try response.object.put(scratch, "model_revision", .{ .string = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa" });
    try response.object.put(scratch, "answers", stages[1].object.get("answers").?);
    try stages[1].object.put(scratch, "agreement_status", .{ .string = "agreed" });
    try stages[1].object.put(scratch, "agreed", .{ .bool = true });
    try response.object.getPtr("cascade").?.object.put(scratch, "agreement_status", .{ .string = "agreed" });
    try response.object.getPtr("cascade").?.object.put(scratch, "agreed", .{ .bool = true });
    try testing.expectEqual(adjudication.Status.accepted, try adjudication.classify(scratch, cfg.value, response));
    fixture.base.response = try std.json.Stringify.valueAlloc(scratch, response, .{});
    var resolver = try Resolver.parse(a,
        \\{"table":"entities","key_template":"concept/{{uslug _entity.text}}","scorer":{"comparisons":[],"combine":{"bias":1},"decision":{"match":0.95,"review":0.6}}}
    );
    defer resolver.deinit();
    var map = MapStore{ .alloc = a };
    defer map.deinit();
    try map.store().put("source", "{\"entities\":[{\"id\":\"e\",\"label\":\"concept\",\"text\":\"Antfly database\"}]}");
    const stage: ResolutionStage = .{ .resolver = &resolver, .config_generation = 1, .adjudicate = cfg.value, .adjudicator = .{ .ptr = &fixture, .execute = Fixture.execute, .model_revision = Fixture.revision }, .work_retention = .none, .now_ns = Fixture.now };
    _ = try stage.run(a, map.store(), fixture.base.provider(), "source", "resolution");
    _ = try stage.run(a, map.store(), fixture.base.provider(), "source", "resolution");
    try testing.expectEqualSlices(u32, &.{ 6, 1 }, fixture.timeouts[0..fixture.probes]);
    try testing.expect(Fixture.clock <= @as(u64, cfg.value.budgetLimitMs()) * std.time.ns_per_ms);
}

test "REVIEW adjudication base binding round trips independently of strict evidence parsing" {
    const a = testing.allocator;
    const hash = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
    const raw = "{\"config_generation\":1,\"entities\":[],\"adjudication_execution_hash\":\"" ++ hash ++ "\"}";
    var parsed = try parseResolution(a, raw);
    defer parsed.deinit();
    const value: Resolution = .{ .arena = undefined, .config_generation = parsed.config_generation, .entities = parsed.entities, .adjudication_execution_hash = parsed.adjudication_execution_hash };
    const encoded = try value.toJson(a);
    defer a.free(encoded);
    var replay = try parseResolution(a, encoded);
    defer replay.deinit();
    try testing.expectEqualStrings(hash, replay.adjudication_execution_hash.?);
    var legacy = try parseResolution(a, "{\"config_generation\":1,\"entities\":[]}");
    defer legacy.deinit();
    try testing.expect(legacy.adjudication_execution_hash == null);
    for ([_][]const u8{ "[]", "null", "\"short\"", "1" }) |bad| {
        const malformed = try std.fmt.allocPrint(a, "{{\"config_generation\":1,\"entities\":[],\"adjudication_execution_hash\":{s}}}", .{bad});
        defer a.free(malformed);
        try testing.expectError(error.InvalidResolution, parseResolution(a, malformed));
    }
}

test "REVIEW adjudication deadlines do not round up partial milliseconds" {
    const Clock = struct {
        var value: u64 = 0;
        fn now() u64 {
            return value;
        }
    };
    Clock.value = 0;
    const budget = adjudication.ExecutionBudget.init(Clock.now, 10);
    try testing.expectEqual(@as(u32, 3), try budget.timeout(3));
    Clock.value = 9 * std.time.ns_per_ms;
    try testing.expectEqual(@as(u32, 1), try budget.timeout(10));
    Clock.value += 1;
    try testing.expectError(error.Timeout, budget.timeout(10));
    Clock.value = 10 * std.time.ns_per_ms;
    try testing.expectError(error.Timeout, budget.check());
}

const AgreementUpstreamFixture = struct {
    const cascade = @import("antfly_decisions").cascade;
    const Fixture = RevisionedAdjudicationFixture;
    strong: std.json.Value,
    veto: bool,
    fn run(ptr: *anyopaque, alloc: std.mem.Allocator, index: usize, _: cascade.Stage, indices: []const usize) !cascade.StageResult {
        const self: *@This() = @ptrCast(@alignCast(ptr));
        var fast = try std.json.parseFromSliceLeaky(std.json.Value, alloc, adjudication_test_response, .{});
        try fast.object.put(alloc, "model", .{ .string = "fast" });
        if (self.veto) {
            const answer = &fast.object.getPtr("answers").?.array.items[0];
            try answer.object.put(alloc, "choice", .{ .string = "different" });
            const probabilities = answer.object.getPtr("probabilities").?.array.items;
            try probabilities[0].object.put(alloc, "probability", .{ .float = 0.4 });
            try probabilities[1].object.put(alloc, "probability", .{ .float = 0.6 });
        }
        const values = try alloc.alloc(?std.json.Value, indices.len);
        for (values) |*value| value.* = if (index == 0) fast else self.strong;
        const failures = try alloc.alloc(?anyerror, indices.len);
        @memset(failures, null);
        return .{ .values = values, .failures = failures };
    }
    fn response(alloc: std.mem.Allocator, cfg: adjudication.Config, revision: [32]u8, veto: bool) !std.json.Value {
        const definition = try cascade.compile(alloc, try std.json.parseFromSliceLeaky(std.json.Value, alloc,
            \\{"stages":[{"name":"fast","decider":{"provider":"jev","model":"fast"}},{"name":"strong","decider":{"decision_method":"generated","generator":{"model":"leaf-a"}},"require_agreement":true,"when":{"question":"same","choice":"same","probability_between":[0.3,1]}}]}
        , .{}));
        var self: @This() = .{ .strong = try Fixture.response(alloc, cfg, revision, "leaf-a", false), .veto = veto };
        const result = try cascade.execute(alloc, &definition, "upstream", 1, .{ .ptr = &self, .run = run });
        const value = result.values[0].?;
        _ = try cascade.validateTrace(&definition, value);
        return value;
    }
};

test "REVIEW contradictory upstream aggregate cannot accept" {
    const a = testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const scratch = arena.allocator();
    const Fixture = RevisionedAdjudicationFixture;
    const Upstream = AgreementUpstreamFixture;
    const config = try adjudication.Config.parse(a,
        \\{"decider":{"model":"remote"},"template":"{{m.text}} / {{c.canonical_name}}","question":{"type":"choice","name":"same","instructions":"Same?","choices":[{"value":"same"},{"value":"different"}]},"accept":{"choice":"same","min_probability":0.9}}
    );
    defer config.deinit();

    var fixture = Fixture{};
    var response = try Upstream.response(scratch, config.value, fixture.revision, true);
    try testing.expectEqual(adjudication.Status.abstained, try adjudication.classify(scratch, config.value, response));
    const aggregate = response.object.getPtr("cascade").?;
    try aggregate.object.put(scratch, "agreement_status", .{ .string = "agreed" });
    try aggregate.object.put(scratch, "agreed", .{ .bool = true });
    _ = aggregate.object.swapRemove("disagreed_questions");
    try testing.expectError(error.InvalidAdjudicationOutput, adjudication.classify(scratch, config.value, response));
    fixture.base.response = try std.json.Stringify.valueAlloc(scratch, response, .{});
    var resolver = try Resolver.parse(a,
        \\{"table":"entities","key_template":"concept/{{uslug _entity.text}}","scorer":{"comparisons":[],"combine":{"bias":1},"decision":{"match":0.95,"review":0.6}}}
    );
    defer resolver.deinit();
    var map = MapStore{ .alloc = a };
    defer map.deinit();
    try map.store().put("source", "{\"entities\":[{\"id\":\"e\",\"label\":\"concept\",\"text\":\"Antfly database\"}]}");
    const stage: ResolutionStage = .{ .resolver = &resolver, .config_generation = 1, .adjudicate = config.value, .adjudicator = fixture.executor(), .work_retention = .none };
    _ = try stage.run(a, map.store(), fixture.base.provider(), "source", "resolution");
    var parsed = try parseResolution(a, (try map.store().get(scratch, "resolution")).?);
    defer parsed.deinit();
    try testing.expectEqual(Decision.review, parsed.entities[0].decision);
}

test "REVIEW batched inference rejects answers beyond the shared deadline" {
    const a = testing.allocator;
    const Fixture = struct {
        base: AdjudicationFixture = .{},
        var clock: u64 = 0;
        fn now() u64 {
            return clock;
        }
        fn execute(_: *anyopaque, alloc: std.mem.Allocator, request: adjudication.Request) ![]u8 {
            try testing.expect(request.budget != null);
            clock += 11 * std.time.ns_per_ms;
            return alloc.dupe(u8, adjudication_test_response);
        }
        fn batch(_: *anyopaque, alloc: std.mem.Allocator, requests: []const adjudication.Request) ![]adjudication.Result {
            const out = try alloc.alloc(adjudication.Result, requests.len);
            for (requests, out) |request, *result| {
                try testing.expectEqual(@as(u32, 10), request.timeout_ms);
                // Simulate a callback ignoring the shared deadline.
                try testing.expectEqual(@as(u64, 10 * std.time.ns_per_ms), request.budget.?.deadline_ns);
                clock += 9 * std.time.ns_per_ms;
                result.* = .{ .value = try alloc.dupe(u8, adjudication_test_response) };
            }
            return out;
        }
    };
    Fixture.clock = 0;
    const cfg = try adjudication.Config.parse(a,
        \\{"decider":{"model":"remote"},"template":"{{m.text}} / {{c.canonical_name}}","question":{"type":"choice","name":"same","instructions":"Same?","choices":[{"value":"same"},{"value":"different"}]},"accept":{"choice":"same","min_probability":0.9},"timeout_ms":10,"budget_ms":10}
    );
    defer cfg.deinit();
    var fixture = Fixture{};
    var resolver = try Resolver.parse(a,
        \\{"table":"entities","key_template":"concept/{{uslug _entity.text}}","scorer":{"comparisons":[],"combine":{"bias":1},"decision":{"match":0.95,"review":0.6}}}
    );
    defer resolver.deinit();
    var map = MapStore{ .alloc = a };
    defer map.deinit();
    try map.store().put("source", "{\"entities\":[{\"id\":\"e1\",\"label\":\"concept\",\"text\":\"Antfly database one\"},{\"id\":\"e2\",\"label\":\"concept\",\"text\":\"Antfly database two\"}]}");
    var stage: ResolutionStage = .{ .resolver = &resolver, .config_generation = 1, .adjudicate = cfg.value, .adjudicator = .{ .ptr = &fixture, .execute = Fixture.execute, .execute_batch = Fixture.batch }, .now_ns = Fixture.now, .work_retention = .none };
    try testing.expectError(error.Timeout, stage.run(a, map.store(), fixture.base.provider(), "source", "resolution"));
    try testing.expect(map.map.get("resolution") == null);
    try testing.expectEqual(@as(u64, 18 * std.time.ns_per_ms), Fixture.clock);
    // Serial callbacks have the same completion fence, including mint policy.
    Fixture.clock = 0;
    stage.adjudicator.?.execute_batch = null;
    stage.adjudicate.?.on_failure = .mint;
    const committed = "{\"config_generation\":0,\"entities\":[]}";
    try map.store().put("resolution", committed);
    try testing.expectError(error.Timeout, stage.run(a, map.store(), fixture.base.provider(), "source", "resolution"));
    try testing.expectEqualStrings(committed, map.map.get("resolution").?);
    try testing.expectEqual(@as(u64, 11 * std.time.ns_per_ms), Fixture.clock);
}

test "REVIEW malformed dependencies are isolated within adjudication batches" {
    const a = testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const scratch = arena.allocator();
    const Upstream = AgreementUpstreamFixture;
    const config = try adjudication.Config.parse(a,
        \\{"decider":{"model":"remote"},"template":"{{m.text}} / {{c.canonical_name}}","question":{"type":"choice","name":"same","instructions":"Same?","choices":[{"value":"same"},{"value":"different"}]},"accept":{"choice":"same","min_probability":0.9}}
    );
    defer config.deinit();

    const Batch = struct {
        base: AdjudicationFixture = .{},
        good: std.json.Value,
        bad: std.json.Value,
        calls: usize = 0,
        fn execute(_: *anyopaque, _: std.mem.Allocator, _: adjudication.Request) ![]u8 {
            return error.UnexpectedSerialInvocation;
        }
        fn batch(ptr: *anyopaque, alloc: std.mem.Allocator, requests: []const adjudication.Request) ![]adjudication.Result {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.calls += requests.len;
            const out = try alloc.alloc(adjudication.Result, requests.len);
            for (out, 0..) |*item, i| item.* = .{ .value = try std.json.Stringify.valueAlloc(alloc, if (i == 0) self.good else self.bad, .{}) };
            return out;
        }
    };
    const good = try Upstream.response(scratch, config.value, @splat(0xaa), false);
    var bad = try std.json.parseFromSliceLeaky(std.json.Value, scratch, try std.json.Stringify.valueAlloc(scratch, good, .{}), .{});
    // A malformed dependency projection can pass answer classification. Its
    // recording failure must remain local to this row and leave no response.
    _ = bad.object.swapRemove("cascade");
    try bad.object.put(scratch, "upstream_revisions", .{ .bool = false });
    try testing.expectEqual(adjudication.Status.accepted, try adjudication.classify(scratch, config.value, bad));
    var batcher = Batch{ .good = good, .bad = bad };
    var resolver = try Resolver.parse(a,
        \\{"table":"entities","key_template":"concept/{{uslug _entity.text}}","scorer":{"comparisons":[],"combine":{"bias":1},"decision":{"match":0.95,"review":0.6}}}
    );
    defer resolver.deinit();
    var map = MapStore{ .alloc = a };
    defer map.deinit();
    try map.store().put("source", "{\"entities\":[{\"id\":\"e1\",\"label\":\"concept\",\"text\":\"Antfly database one\"},{\"id\":\"e2\",\"label\":\"concept\",\"text\":\"Antfly database two\"}]}");
    const stage: ResolutionStage = .{ .resolver = &resolver, .config_generation = 1, .adjudicate = config.value, .adjudicator = .{ .ptr = &batcher, .execute = Batch.execute, .execute_batch = Batch.batch }, .work_retention = .none };
    _ = stage.run(a, map.store(), batcher.base.provider(), "source", "resolution") catch |err| {
        return err;
    };
    var parsed = try parseResolution(a, (try map.store().get(scratch, "resolution")).?);
    defer parsed.deinit();
    try testing.expectEqual(Decision.match, parsed.entities[0].decision);
    try testing.expectEqual(Decision.review, parsed.entities[1].decision);
    try testing.expectEqual(adjudication.Status.failed, parsed.entities[1].adjudication.?.status);
    try testing.expect(parsed.entities[1].adjudication.?.response == null);
    try testing.expect(parsed.entities[1].adjudication.?.failure != null);
}

test "REVIEW executor deadlines preserve the shared budget across clock domains" {
    const Clock = struct {
        var value: u64 = 0;
        fn now() u64 {
            return value;
        }
    };
    Clock.value = 0;
    const budget = adjudication.ExecutionBudget.init(Clock.now, 10);
    const request: adjudication.Request = .{ .specification_json = "", .input = "", .source_fingerprint = "", .timeout_ms = 10, .budget = budget };
    Clock.value = 9 * std.time.ns_per_ms;
    const host_now = 1000 * std.time.ns_per_ms;
    try testing.expectEqual(host_now + std.time.ns_per_ms, try request.deadline(host_now));
    Clock.value = 10 * std.time.ns_per_ms;
    try testing.expectError(error.Timeout, request.deadline(host_now));
}

test "REVIEW reported agreement must match a single question vote" {
    const a = testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const alloc = arena.allocator();
    const cfg = try adjudication.Config.parse(a, adjudication_test_config);
    defer cfg.deinit();
    var response = try AgreementUpstreamFixture.response(alloc, cfg.value, @splat(0xaa), true);
    try testing.expectEqual(adjudication.Status.abstained, try adjudication.classify(alloc, cfg.value, response));
    const trace = response.object.getPtr("cascade").?;
    const final = &trace.object.getPtr("stages").?.array.items[1];
    for ([_]*std.json.Value{ trace, final }) |value| {
        try value.object.put(alloc, "agreement_status", .{ .string = "agreed" });
        try value.object.put(alloc, "agreed", .{ .bool = true });
        _ = value.object.swapRemove("disagreed_questions");
    }
    try testing.expectError(error.InvalidAdjudicationOutput, adjudication.classify(alloc, cfg.value, response));
    // Historical one-question traces are equally unambiguous without scope.
    _ = final.object.swapRemove("agreement_questions");
    try testing.expectError(error.InvalidAdjudicationOutput, adjudication.classify(alloc, cfg.value, response));
}

test "REVIEW root dependency projection cannot erase a cascade" {
    const a = testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const alloc = arena.allocator();
    const c = @import("antfly_decisions").cascade;
    const cfg = try adjudication.Config.parse(a, adjudication_test_config);
    defer cfg.deinit();
    const Runner = struct {
        strong: std.json.Value,
        fn run(ptr: *anyopaque, scratch: std.mem.Allocator, index: usize, _: c.Stage, ids: []const usize) !c.StageResult {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            const typed = try std.json.parseFromSliceLeaky(std.json.Value, scratch, adjudication_test_response, .{});
            const values = try scratch.alloc(?std.json.Value, ids.len);
            @memset(values, if (index == 0) self.strong else typed);
            const failures = try scratch.alloc(?anyerror, ids.len);
            @memset(failures, null);
            return .{ .values = values, .failures = failures };
        }
    };
    const definition = try c.compile(alloc, try std.json.parseFromSliceLeaky(std.json.Value, alloc,
        \\{"stages":[{"name":"gen","decider":{"decision_method":"generated","generator":{"model":"leaf-a"}}},{"name":"typed","decider":{"model":"typed"},"require_agreement":true,"when":{"question":"same","choice":"same","probability_between":[0,1]}}]}
    , .{}));
    var runner = Runner{ .strong = try RevisionedAdjudicationFixture.response(alloc, cfg.value, @splat(0xaa), "leaf-a", false) };
    const outcome = try c.execute(alloc, &definition, "upstream", 1, .{ .ptr = &runner, .run = Runner.run });
    var response = outcome.values[0].?;
    _ = try c.validateTrace(&definition, response);
    var cache: adjudication.Config.RevisionCache = .{};
    defer cache.deinit(alloc);
    try testing.expect((try cfg.value.responseRevision(alloc, response, null, &cache)) != null);
    const clean_response = try std.json.Stringify.valueAlloc(alloc, response, .{});
    try response.object.put(alloc, "upstream_revisions", .{ .array = .init(alloc) });
    try testing.expectError(error.InvalidAdjudicationOutput, adjudication.classify(alloc, cfg.value, response));
    try testing.expectError(error.InvalidAdjudicationOutput, cfg.value.responseRevision(alloc, response, null, &cache));
    var fixture = AdjudicationFixture{ .response = try std.json.Stringify.valueAlloc(alloc, response, .{}) };
    var resolver = try Resolver.parse(a,
        \\{"table":"entities","key_template":"concept/{{uslug _entity.text}}","scorer":{"comparisons":[],"combine":{"bias":1},"decision":{"match":0.95,"review":0.6}}}
    );
    defer resolver.deinit();
    var map = MapStore{ .alloc = a };
    defer map.deinit();
    try map.store().put("source", "{\"entities\":[{\"id\":\"e\",\"label\":\"concept\",\"text\":\"Antfly database\"}]}");
    var stage: ResolutionStage = .{ .resolver = &resolver, .config_generation = 1, .adjudicate = cfg.value, .adjudicator = fixture.executor(), .work_retention = .none };
    _ = try stage.run(a, map.store(), fixture.provider(), "source", "resolution");
    stage.adjudicator = null;
    _ = try stage.run(a, map.store(), null, "source", "resolution");
    var receipt = try parseResolution(a, map.map.get("resolution").?);
    defer receipt.deinit();
    try testing.expectEqual(Decision.review, receipt.entities[0].decision);
    try testing.expectEqual(adjudication.Status.failed, receipt.entities[0].adjudication.?.status);
    try testing.expect(receipt.entities[0].adjudication.?.response == null);
    try testing.expectEqual(@as(usize, 1), fixture.calls);

    // A historical writer could have persisted this successful response with
    // an unversioned binding. An upgraded reader must not reuse it offline.
    var legacy_map = MapStore{ .alloc = a };
    defer legacy_map.deinit();
    try legacy_map.store().put("source", map.map.get("source").?);
    fixture.response = clean_response;
    stage.adjudicator = fixture.executor();
    _ = try stage.run(a, legacy_map.store(), fixture.provider(), "source", "resolution");
    var legacy = try std.json.parseFromSliceLeaky(std.json.Value, alloc, legacy_map.map.get("resolution").?, .{});
    const evidence = legacy.object.getPtr("entities").?.array.items[0].object.getPtr("adjudication").?;
    try evidence.object.put(alloc, "response", response);
    try evidence.object.put(alloc, "execution_hash", legacy.object.get("adjudication_execution_hash").?);
    const corrupt_receipt = try std.json.Stringify.valueAlloc(alloc, legacy, .{});
    try legacy_map.store().put("resolution", corrupt_receipt);
    stage.adjudicator = null;
    try testing.expectError(error.InvalidAdjudicationOutput, stage.run(a, legacy_map.store(), null, "source", "resolution"));
    try testing.expectEqualStrings(corrupt_receipt, legacy_map.map.get("resolution").?);
    try testing.expectEqual(@as(usize, 2), fixture.calls);
}

test "REVIEW upstream typed votes must match their distributions" {
    const a = testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const alloc = arena.allocator();
    const cfg = try adjudication.Config.parse(a, adjudication_test_config);
    defer cfg.deinit();
    var response = try AgreementUpstreamFixture.response(alloc, cfg.value, @splat(0xaa), true);
    try testing.expectEqual(adjudication.Status.abstained, try adjudication.classify(alloc, cfg.value, response));
    const metadata = response.object.getPtr("cascade").?;
    const stages = metadata.object.getPtr("stages").?.array.items;
    const fast = &stages[0].object.getPtr("answers").?.array.items[0];
    // The typed stage still says P(same)=0.4, P(different)=0.6.
    try fast.object.put(alloc, "choice", .{ .string = "same" });
    for ([_]*std.json.Value{ metadata, &stages[1] }) |value| {
        try value.object.put(alloc, "agreement_status", .{ .string = "agreed" });
        try value.object.put(alloc, "agreed", .{ .bool = true });
        _ = value.object.swapRemove("disagreed_questions");
    }
    try testing.expectError(error.InvalidAdjudicationOutput, adjudication.classify(alloc, cfg.value, response));
}

test "REVIEW typed upstream cascade retains its definition dependency" {
    const a = testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const alloc = arena.allocator();
    const c = @import("antfly_decisions").cascade;
    const cfg = try adjudication.Config.parse(a, adjudication_test_config);
    defer cfg.deinit();
    const Fixture = struct {
        base: AdjudicationFixture = .{},
        probes: usize = 0,
        definition_identity: []const u8 = "",
        changed: bool = false,
        fn run(ptr: *anyopaque, scratch: std.mem.Allocator, index: usize, _: c.Stage, ids: []const usize) !c.StageResult {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            const values = try scratch.alloc(?std.json.Value, ids.len);
            const value = try std.json.parseFromSliceLeaky(std.json.Value, scratch, adjudication_test_response, .{});
            if (self.changed and index == 1) {
                const answer = &value.object.getPtr("answers").?.array.items[0];
                try answer.object.put(scratch, "choice", .{ .string = "different" });
                const probabilities = answer.object.getPtr("probabilities").?.array.items;
                try probabilities[0].object.put(scratch, "probability", .{ .float = 0.03 });
                try probabilities[1].object.put(scratch, "probability", .{ .float = 0.97 });
            }
            @memset(values, value);
            const failures = try scratch.alloc(?anyerror, ids.len);
            @memset(failures, null);
            return .{ .values = values, .failures = failures };
        }
        fn execute(ptr: *anyopaque, scratch: std.mem.Allocator, request: adjudication.Request) ![]u8 {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            return AdjudicationFixture.execute(&self.base, scratch, request);
        }
        fn revision(ptr: *anyopaque, scratch: std.mem.Allocator, raw: []const u8, _: u32) !?[32]u8 {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.probes += 1;
            const envelope = try std.json.parseFromSliceLeaky(std.json.Value, scratch, raw, .{});
            const probe = try adjudication.Config.parseRevisionRequest(scratch, envelope.object.get("decision_revision_probe").?);
            try testing.expectEqual(@as(u32, 2), probe.version);
            const nodes = envelope.object.get("decision_revision_probe").?.object.get("dependencies").?;
            try testing.expectEqual(@as(usize, 1), nodes.array.items.len);
            try testing.expectEqualStrings("cascade", nodes.array.items[0].object.get("kind").?.string);
            try nodes.array.items[0].object.put(scratch, "identity", .{ .string = self.definition_identity });
            var projection = std.json.Value{ .object = .empty };
            try projection.object.put(scratch, "upstream_revisions", nodes);
            try projection.object.put(scratch, "upstream_revisions_version", .{ .integer = 1 });
            var manifest: @import("antfly_decisions").revisions.Manifest = .{};
            try manifest.collect(projection);
            return manifest.digest(false);
        }
    };
    const definition = try c.compile(alloc, try std.json.parseFromSliceLeaky(std.json.Value, alloc,
        \\{"stages":[{"name":"fast","decider":{"model":"fast"}},{"name":"strong","decider":{"model":"strong"},"require_agreement":true,"when":{"question":"same","choice":"same","probability_between":[0,1]}}]}
    , .{}));
    var fixture = Fixture{ .definition_identity = &definition.sha256 };
    const outcome = try c.execute(alloc, &definition, "upstream", 1, .{ .ptr = &fixture, .run = Fixture.run });
    const response = outcome.values[0].?;
    _ = try c.validateTrace(&definition, response);
    try testing.expectEqual(adjudication.Status.accepted, try adjudication.classify(alloc, cfg.value, response));
    var cache: adjudication.Config.RevisionCache = .{};
    defer cache.deinit(alloc);
    const executor: adjudication.Executor = .{ .ptr = &fixture, .execute = Fixture.execute, .model_revision = Fixture.revision };
    const recorded = try cfg.value.responseRevision(alloc, response, null, &cache);
    const current = try cfg.value.responseRevision(alloc, response, executor, &cache);
    try testing.expect(recorded != null and current != null);
    try testing.expectEqualSlices(u8, &recorded.?, &current.?);
    try testing.expectEqual(@as(usize, 1), fixture.probes);
    fixture.probes = 0;
    fixture.base.response = try std.json.Stringify.valueAlloc(alloc, response, .{});
    var resolver = try Resolver.parse(a,
        \\{"table":"entities","key_template":"concept/{{uslug _entity.text}}","scorer":{"comparisons":[],"combine":{"bias":1},"decision":{"match":0.95,"review":0.6}}}
    );
    defer resolver.deinit();
    var map = MapStore{ .alloc = a };
    defer map.deinit();
    try map.store().put("source", "{\"entities\":[{\"id\":\"e\",\"label\":\"concept\",\"text\":\"Antfly database\"}]}");
    var stage: ResolutionStage = .{ .resolver = &resolver, .config_generation = 1, .adjudicate = cfg.value, .adjudicator = executor, .work_retention = .none };
    _ = try stage.run(a, map.store(), fixture.base.provider(), "source", "resolution");
    const accepted_artifact = try alloc.dupe(u8, map.map.get("resolution").?);
    const next_config = try std.json.parseFromSliceLeaky(std.json.Value, alloc,
        \\{"stages":[{"name":"fast","decider":{"model":"fast"}},{"name":"strong","decider":{"model":"strong-v2"},"require_agreement":true,"when":{"question":"same","choice":"same","probability_between":[0,1]}}]}
    , .{});
    const next_definition = try c.compile(alloc, next_config);
    fixture.changed = true;
    fixture.definition_identity = &next_definition.sha256;
    const next = try c.execute(alloc, &next_definition, "upstream", 1, .{ .ptr = &fixture, .run = Fixture.run });
    _ = try c.validateTrace(&next_definition, next.values[0].?);
    try testing.expect(try c.agreementBlocked(next.values[0].?));
    fixture.base.response = try std.json.Stringify.valueAlloc(alloc, next.values[0].?, .{});
    _ = try stage.run(a, map.store(), fixture.base.provider(), "source", "resolution");
    var replay = try parseResolution(a, map.map.get("resolution").?);
    defer replay.deinit();
    try testing.expectEqual(Decision.review, replay.entities[0].decision);
    try testing.expectEqual(adjudication.Status.abstained, replay.entities[0].adjudication.?.status);
    try testing.expectEqual(@as(usize, 2), fixture.base.calls);
    try testing.expectEqual(@as(usize, 1), fixture.probes);
    // Historical empty projections cannot prove that hidden definitions were
    // absent. Keep the artifact intact and require explicit invalidation.
    const legacy = try std.json.parseFromSliceLeaky(std.json.Value, alloc, accepted_artifact, .{});
    const evidence = legacy.object.getPtr("entities").?.array.items[0].object.getPtr("adjudication").?;
    for (evidence.object.getPtr("response").?.object.getPtr("cascade").?.object.getPtr("stages").?.array.items) |*entry| {
        _ = entry.object.swapRemove("upstream_revisions_version");
        _ = entry.object.swapRemove("upstream_revisions_complete");
    }
    try evidence.object.put(alloc, "execution_hash", legacy.object.get("adjudication_execution_hash").?);
    const historical_bytes = try std.json.Stringify.valueAlloc(alloc, legacy, .{});
    try map.store().put("resolution", historical_bytes);
    try testing.expectError(error.CapabilityDiscoveryUnavailable, stage.run(a, map.store(), fixture.base.provider(), "source", "resolution"));
    stage.adjudicator = null;
    try testing.expectError(error.CapabilityDiscoveryUnavailable, stage.run(a, map.store(), null, "source", "resolution"));
    try testing.expectEqualStrings(historical_bytes, map.map.get("resolution").?);
    try testing.expectEqual(@as(usize, 2), fixture.base.calls);
    try testing.expectEqual(@as(usize, 1), fixture.probes);
    stage.config_generation += 1;
    stage.adjudicator = executor;
    _ = try stage.run(a, map.store(), fixture.base.provider(), "source", "resolution");
    try testing.expectEqual(@as(usize, 3), fixture.base.calls);
}

test "REVIEW historical composite bindings preserve evidence without authorizing incomplete replay" {
    const a = testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const scratch = arena.allocator();
    const config = try adjudication.Config.parse(a,
        \\{"decider":{"model":"remote"},"template":"{{m.text}} / {{c.canonical_name}}","question":{"type":"choice","name":"same","instructions":"Same?","choices":[{"value":"same"},{"value":"different"}]},"accept":{"choice":"same","min_probability":0.9}}
    );
    defer config.deinit();
    var fixture = RevisionedAdjudicationFixture{};
    const upstream = try AgreementUpstreamFixture.response(scratch, config.value, fixture.revision, false);
    fixture.base.response = try std.json.Stringify.valueAlloc(scratch, upstream, .{});
    var resolver = try Resolver.parse(a,
        \\{"table":"entities","key_template":"concept/{{uslug _entity.text}}","scorer":{"comparisons":[],"combine":{"bias":1},"decision":{"match":0.95,"review":0.6}}}
    );
    defer resolver.deinit();
    var map = MapStore{ .alloc = a };
    defer map.deinit();
    try map.store().put("source", "{\"entities\":[{\"id\":\"e\",\"label\":\"concept\",\"text\":\"Antfly database\"}]}");
    var stage: ResolutionStage = .{ .resolver = &resolver, .config_generation = 1, .adjudicate = config.value, .adjudicator = fixture.executor(), .work_retention = .none };
    _ = try stage.run(a, map.store(), fixture.base.provider(), "source", "resolution");
    const old = try std.json.parseFromSliceLeaky(std.json.Value, scratch, map.map.get("resolution").?, .{});
    const evidence = old.object.getPtr("entities").?.array.items[0].object.getPtr("adjudication").?;
    const response = evidence.object.getPtr("response").?;
    for (response.object.getPtr("cascade").?.object.getPtr("stages").?.array.items) |*entry| {
        _ = entry.object.swapRemove("upstream_revisions_version");
        _ = entry.object.swapRemove("upstream_revisions_complete");
    }
    const historical = (try config.value.historicalResponseRevision(scratch, response.*)).?;
    var cache: adjudication.Config.RevisionCache = .{};
    defer cache.deinit(scratch);
    const current = (try config.value.responseRevision(scratch, response.*, null, &cache)).?;
    try testing.expect(!std.mem.eql(u8, &historical, &current));
    const previous = (try config.value.previousResponseRevision(scratch, response.*)).?;
    try testing.expect(!std.mem.eql(u8, &historical, &previous));
    for ([_][32]u8{ historical, previous }) |binding| {
        try evidence.object.put(scratch, "execution_hash", .{ .string = try fingerprintHex(scratch, .{ old.object.get("adjudication_execution_hash").?.string, binding }) });
        const bytes = try std.json.Stringify.valueAlloc(scratch, old, .{});
        try map.store().put("resolution", bytes);
        stage.adjudicator = null;
        try testing.expectError(error.CapabilityDiscoveryUnavailable, stage.run(a, map.store(), null, "source", "resolution"));
        stage.adjudicator = fixture.executor();
        try testing.expectError(error.CapabilityDiscoveryUnavailable, stage.run(a, map.store(), fixture.base.provider(), "source", "resolution"));
        try testing.expectEqualStrings(bytes, map.map.get("resolution").?);
        try testing.expectEqual(@as(usize, 1), fixture.base.calls);
        try testing.expectEqual(@as(usize, 0), fixture.probes);
    }
}

test "REVIEW maximum historical dependency receipts can still retract a veto" {
    const a = testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const scratch = arena.allocator();
    const cfg = try adjudication.Config.parse(a, adjudication_test_config);
    defer cfg.deinit();
    const response = try AgreementUpstreamFixture.response(scratch, cfg.value, @splat(0xaa), true);
    const entries = response.object.get("cascade").?.object.get("stages").?.array.items;
    for (entries) |*entry| {
        _ = entry.object.swapRemove("upstream_revisions_version");
        _ = entry.object.swapRemove("upstream_revisions_complete");
    }
    const nodes = entries[1].object.getPtr("upstream_revisions").?;
    for (0..30) |index| {
        var node = std.json.Value{ .object = .empty };
        try node.object.put(scratch, "kind", .{ .string = "model" });
        try node.object.put(scratch, "identity", .{ .string = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa" });
        try node.object.put(scratch, "model", .{ .string = "leaf-a" });
        var path = std.json.Array.init(scratch);
        try path.append(.{ .string = try std.fmt.allocPrint(scratch, "branch{d}", .{index}) });
        try node.object.put(scratch, "path", .{ .array = path });
        try nodes.array.append(node);
    }
    try testing.expectEqual(adjudication.Status.abstained, try adjudication.classify(scratch, cfg.value, response));
    var historical: @import("antfly_decisions").revisions.Manifest = .{};
    try historical.collectHistorical(response);
    try testing.expectEqual(@as(usize, 32), historical.len);
    var cache: adjudication.Config.RevisionCache = .{};
    defer cache.deinit(scratch);
    try testing.expect((try cfg.value.responseRevision(scratch, response, null, &cache)) != null);
    var fixture = AdjudicationFixture{ .response = try std.json.Stringify.valueAlloc(scratch, try AgreementUpstreamFixture.response(scratch, cfg.value, @splat(0xaa), false), .{}) };
    var resolver = try Resolver.parse(a,
        \\{"table":"entities","key_template":"concept/{{uslug _entity.text}}","scorer":{"comparisons":[],"combine":{"bias":1},"decision":{"match":0.95,"review":0.6}}}
    );
    defer resolver.deinit();
    var map = MapStore{ .alloc = a };
    defer map.deinit();
    try map.store().put("source", "{\"entities\":[{\"id\":\"e\",\"label\":\"concept\",\"text\":\"Antfly database\"}]}");
    var stage: ResolutionStage = .{ .resolver = &resolver, .config_generation = 1, .adjudicate = cfg.value, .adjudicator = fixture.executor(), .work_retention = .none };
    _ = try stage.run(a, map.store(), fixture.provider(), "source", "resolution");
    const old = try std.json.parseFromSliceLeaky(std.json.Value, scratch, map.map.get("resolution").?, .{});
    const evidence = old.object.getPtr("entities").?.array.items[0].object.getPtr("adjudication").?;
    try evidence.object.put(scratch, "response", response);
    try evidence.object.put(scratch, "specification_hash", .{ .string = try fingerprintHex(scratch, .{ try cfg.value.semantic(scratch), historical.digest(false) }) });
    try evidence.object.put(scratch, "execution_hash", .{ .string = try fingerprintHex(scratch, .{ old.object.get("adjudication_execution_hash").?.string, historical.digest(false) }) });
    try map.store().put("resolution", try std.json.Stringify.valueAlloc(scratch, old, .{}));
    stage.adjudicator = null;
    _ = try stage.run(a, map.store(), null, "source", "resolution");
    var replay = try parseResolution(a, map.map.get("resolution").?);
    defer replay.deinit();
    try testing.expectEqual(Decision.review, replay.entities[0].decision);
    try testing.expectEqual(adjudication.Status.abstained, replay.entities[0].adjudication.?.status);
    try testing.expectEqual(@as(usize, 1), fixture.calls);
    // The same capacity fix cannot authorize an incomplete positive verdict.
    const metadata = response.object.getPtr("cascade").?;
    const strong = &metadata.object.getPtr("stages").?.array.items[1];
    const fast = &metadata.object.getPtr("stages").?.array.items[0].object.getPtr("answers").?.array.items[0];
    try fast.object.put(scratch, "choice", .{ .string = "same" });
    try fast.object.getPtr("probabilities").?.array.items[0].object.put(scratch, "probability", .{ .float = 0.97 });
    try fast.object.getPtr("probabilities").?.array.items[1].object.put(scratch, "probability", .{ .float = 0.03 });
    for ([_]*std.json.Value{ metadata, strong }) |fields| {
        try fields.object.put(scratch, "agreement_status", .{ .string = "agreed" });
        try fields.object.put(scratch, "agreed", .{ .bool = true });
        _ = fields.object.swapRemove("disagreed_questions");
    }
    try testing.expectEqual(adjudication.Status.accepted, try adjudication.classify(scratch, cfg.value, response));
    const positive = try std.json.Stringify.valueAlloc(scratch, old, .{});
    try map.store().put("resolution", positive);
    try testing.expectError(error.CapabilityDiscoveryUnavailable, stage.run(a, map.store(), null, "source", "resolution"));
    stage.adjudicator = fixture.executor();
    try testing.expectError(error.CapabilityDiscoveryUnavailable, stage.run(a, map.store(), fixture.provider(), "source", "resolution"));
    try testing.expectEqualStrings(positive, map.map.get("resolution").?);
    try testing.expectEqual(@as(usize, 1), fixture.calls);
}

test "candidate namespace fences fuzzy matches and curated redirects" {
    const a = testing.allocator;
    var resolver = try Resolver.parse(a,
        \\{"table":"entities","key_template":"source/ours/{{ slug _entity.text }}","candidate_key_prefix":"source/ours/","scorer":{"comparisons":[],"combine":{"bias":20},"decision":{"match":0.9}}}
    );
    defer resolver.deinit();
    const candidates = [_]Candidate{
        .{ .doc_ref = .{ .table = "entities", .key = "source/foreign/alice" }, .label = "person", .record = .{ .fields = &.{} } },
        .{ .doc_ref = .{ .table = "entities", .key = "source/ours/curated" }, .label = "person", .record = .{ .fields = &.{} } },
    };
    var result = try resolver.resolve(a, 1, &.{.{ .local_id = "one", .label = "person", .text = "Alice" }}, &.{&candidates});
    defer result.deinit();
    try testing.expectEqualStrings("source/ours/curated", result.entities[0].doc_ref.key);
    const redirected = Candidate{ .doc_ref = candidates[1].doc_ref, .label = "person", .record = .{ .fields = &.{} }, .resolved_doc_ref = .{ .table = "foreign", .key = "source/ours/curated" } };
    try testing.expect(!resolver.permitsCandidate(redirected));
    resolver.aliases = &.{.{ .key = "source/ours/alice", .target = "source/foreign/alice" }};
    resolver.alias_index = null;
    try testing.expectError(error.InvalidResolverConfig, resolver.resolve(a, 1, &.{.{ .local_id = "one", .label = "person", .text = "Alice" }}, &.{}));
}
test "equal match probabilities require review for distinct destinations" {
    const a = testing.allocator;
    var resolver = try Resolver.parse(a,
        \\{"table":"entities","key_template":"concept/{{uslug _entity.text}}","scorer":{"comparisons":[],"combine":{"bias":1},"decision":{"match":0.7,"review":0.6}}}
    );
    defer resolver.deinit();
    const left: Candidate = .{ .doc_ref = .{ .table = "entities", .key = "concept/a" }, .label = "concept", .record = .{ .fields = &.{} } };
    var right = left;
    right.doc_ref.key = "concept/z";
    const mention: ExtractedEntity = .{ .local_id = "e", .label = "concept", .text = "Antfly" };
    const forward = [_]Candidate{ left, right };
    const reverse = [_]Candidate{ right, left };
    for ([_][]const Candidate{ &forward, &reverse }) |candidates| {
        var result = try resolver.resolve(a, 1, &.{mention}, &.{candidates});
        defer result.deinit();
        try std.testing.expectEqual(Decision.review, result.entities[0].decision);
        try std.testing.expect(result.entities[0].review_candidate == null);
        try std.testing.expectEqual(2, result.entities[0].alternatives.len);
        try testing.expectEqualStrings("concept/a", result.entities[0].alternatives[0].key);
    }
}

test "ambiguity margin ranks survivors by strongest alias and round trips" {
    const a = testing.allocator;
    var resolver = try Resolver.parse(a,
        \\{"table":"entities","key_template":"concept/{{uslug _entity.text}}","scorer":{"comparisons":[{"name":"name","left":"text","right":"canonical_name","levels":[{"when":"exact","weight":2},{"else":true,"weight":1}]}],"decision":{"match":0.7,"ambiguity_margin":0.16}}}
    );
    defer resolver.deinit();
    const first: Candidate = .{ .doc_ref = .{ .table = "entities", .key = "concept/a" }, .label = "concept", .record = .{ .fields = &.{} } };
    var last = first;
    last.doc_ref.key = "concept/z";
    var alias = first;
    alias.doc_ref.key = "concept/b";
    alias.resolved_doc_ref = last.doc_ref;
    alias.record.fields = &.{.{ .name = "canonical_name", .value = .{ .text = "Antfly" } }};
    const mention: ExtractedEntity = .{ .local_id = "e", .label = "concept", .text = "Antfly" };
    var result = try resolver.resolve(a, 1, &.{mention}, &.{&.{ first, last, alias }});
    defer result.deinit();
    const raw = try result.toJson(a);
    defer a.free(raw);
    var parsed = try parseResolution(a, raw);
    defer parsed.deinit();
    try testing.expectEqual(Decision.review, parsed.entities[0].decision);
    try testing.expectEqual(2, parsed.entities[0].alternatives.len);
    try testing.expectEqualStrings("concept/z", parsed.entities[0].alternatives[0].key);
    var same = try resolver.resolve(a, 1, &.{mention}, &.{&.{ last, alias }});
    defer same.deinit();
    try testing.expectEqual(Decision.match, same.entities[0].decision);
}
