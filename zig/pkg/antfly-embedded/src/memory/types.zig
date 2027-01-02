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

//! Versioned memory contracts. No server, model runtime, or extension imports.
const std = @import("std");

pub const provenance = @import("../common/provenance.zig");
pub const evaluation = @import("evaluation.zig");
pub const schema_version: u32 = 1;
pub const max_items = 256;
pub const max_id_bytes = 256;
pub const max_text_bytes = 64 * 1024;
pub const Mode = enum { external, managed, hybrid };
pub const Role = enum { reported, observed, inferred, hypothesized };
pub const Modality = enum { actual, planned, desired, conditional, hypothetical };
pub const Lifecycle = enum { active, disputed, superseded, retracted };
pub const Stability = enum { provisional, settled };
pub const Kind = enum { semantic, episodic, procedural, decision, rationale, preference, lesson, constraint, open_question, alternative, summary };
pub const Visibility = enum { private, team };
pub const Reconciliation = enum { explicit, deterministic, model };
/// Writes a struct's fields in order, leaving out each of `optional` that is
/// unset. A field added after records were hashed or pinned goes here, so
/// values that do not use it keep their bytes.
fn writeOmitting(value: anytype, stream: anytype, comptime optional: []const []const u8) !void {
    try stream.beginObject();
    inline for (@typeInfo(@TypeOf(value)).@"struct".field_names) |name| {
        const unset = comptime blk: {
            for (optional) |candidate| if (std.mem.eql(u8, candidate, name)) break :blk true;
            break :blk false;
        };
        const field = @field(value, name);
        const skip = if (unset) switch (@typeInfo(@TypeOf(field))) {
            .optional => field == null,
            .pointer => field.len == 0,
            else => @compileError("an omitted field must be optional or a slice"),
        } else false;
        if (!skip) {
            try stream.objectField(name);
            try stream.write(field);
        }
    }
    try stream.endObject();
}
pub const PredicateProperty = enum { transitive, symmetric };
/// The predicate type of `zig/REASONING.md`. The fields after `object_type`
/// say what follows from a claim: they are read by pattern recall and by
/// derivation, never by ordinary recall.
pub const Predicate = struct {
    pub fn jsonStringify(self: @This(), stream: anytype) !void {
        try writeOmitting(self, stream, &.{ "inverse", "properties", "sub_predicate_of" });
    }

    name: []const u8,
    cardinality: enum { one, many } = .many,
    subject_type: ?[]const u8 = null,
    object_type: ?[]const u8 = null,
    /// `inverse(x, y)` holds whenever this predicate holds of `(y, x)`.
    inverse: ?[]const u8 = null,
    properties: []const PredicateProperty = &.{},
    /// Every claim of this predicate is also a claim of the named one.
    sub_predicate_of: ?[]const u8 = null,
};
/// How a rule produced a claim. Only derivation sets it.
pub const Derivation = struct {
    /// The rule's text, or the property, such as `transitive(reports_to)`.
    rule: []const u8,
    /// Configuration generation whose rules and predicates were evaluated.
    config_generation: u64,
};
pub const DeriveRequest = struct {
    /// Most claims one call writes. Repeat the call until it writes none.
    limit: u16 = 128,
};
pub const PatternBinding = struct {
    /// One value per entry of `PatternResult.variables`, in that order.
    values: []const []const u8,
    /// Claims that support the binding, through any rule.
    memory_ids: []const []const u8,
    /// True when a rule or predicate property, not stored claims alone,
    /// produced the binding.
    inferred: bool,
};
pub const PatternResult = struct {
    variables: []const []const u8,
    bindings: []const PatternBinding,
};
pub const Model = struct {
    provider: []const u8,
    model: []const u8,
    revision: []const u8,
    dimensions: ?u32 = null,
};
pub const Models = struct {
    embedder: ?Model = null,
    extractor: ?Model = null,
    generator: ?Model = null,
    decider: ?Model = null,
};
pub const Features = struct {
    lineage: bool = false,
    semantic_recall: bool = false,
    entity_extraction: bool = false,
    assertion_distillation: bool = false,
    summaries: bool = false,
    reconciliation: Reconciliation = .explicit,
    prefer_authority: bool = false,
};
pub const SourceRule = struct { source_id: []const u8, principal: ?[]const u8 = null, producer: ?[]const u8 = null, authority: u16 = 0 };
pub const SemanticDiscovery = struct {
    enabled: bool = false,
    name_threshold: f64 = 0.80,
    view_threshold: f64 = 0.85,
    neighbors: u16 = 32,
};
pub const ProjectionKind = enum { names, view };
pub const EntityProjection = struct {
    branch: []const u8 = "",
    entity_id: []const u8,
    entity_revision: u64,
    model: Model,
    generation: u64,
    config_generation: u64,
    owner: []const u8,
    visibility: Visibility,
    kind: ProjectionKind,
    fingerprint: []const u8,
    dependencies: []const DerivedDependency,
    text: []const u8,
    embedding: []const f32,
    // Legacy version-four inline vector, read only during migration. New
    // query-role artifacts live outside the ANN document payload.
    query_embedding: ?[]const f32 = null,
};
pub const semantic_index_version: u32 = 5;
pub const SemanticIndex = struct { version: u32 = 0, generation: u64 = 0, cursor: ?[]const u8 = null, work_cursor: ?[]const u8 = null, backfill_complete: bool = false, complete: bool = false };
/// Private assertion search projection; the immutable statement supports
/// current and historical policy reads without indexing mutable verdict text.
pub const RecallProjection = struct {
    version: u16 = 1,
    assertion_id: []const u8,
    assertion_key: []const u8,
    generation: u64,
    statement_hash: []const u8,
    owner: []const u8,
    visibility: Visibility,
    text: []const u8,
    filter_terms: []const u8 = "",
    text_indexes: []const []const u8,
    vector_indexes: []const []const u8 = &.{},
    embedding: ?[]const f32 = null,
};
pub const recall_index_version: u32 = 3;
pub const RecallIndex = struct { last_progress_at: ?i64 = null, version: u32 = recall_index_version, generation: u64 = 0, cursor: ?[]const u8 = null, backfill_complete: bool = false, complete: bool = false, next_retry_at: i64 = 0, yield_to_semantic: bool = false };
pub const IntakeScreening = @import("secret_screening.zig").Config;
pub const IntakeScreeningReport = @import("secret_screening.zig").Report;
pub const Config = struct {
    version: u32 = schema_version,
    generation: u64 = 1,
    embedding_generation: u64 = 1,
    processing: Mode = .external,
    ontology_version: []const u8 = "memory/v1",
    policy_version: []const u8 = "memory/v1",
    features: Features = .{},
    intake_screening: IntakeScreening = .{},
    models: Models = .{},
    semantic_discovery: SemanticDiscovery = .{},
    ontology_pack: enum { none, software_team_v1 } = .none,
    predicates: []const Predicate = &.{},
    /// The space's rule pack, in the rule language of `zig/REASONING.md`.
    /// A predicate is the claim relation `predicate(subject, value)`.
    rules: ?[]const u8 = null,
    source_rules: []const SourceRule = &.{},
    max_input_bytes: u32 = 256 * 1024,
    max_output_items: u16 = 128,
    max_attempts: u8 = 3,
    max_recall_tokens: u32 = 8192,
    retention_ms: ?u64 = null,
    change_retention_ms: u64 = 7 * 24 * 60 * 60 * 1000,

    pub fn jsonStringify(self: @This(), stream: anytype) !void {
        try writeOmitting(self, stream, &.{"rules"});
    }

    pub fn validate(self: Config) !void {
        try self.intake_screening.validate();
        if (self.rules) |text| if (text.len == 0 or text.len > 64 * 1024 or !std.unicode.utf8ValidateSlice(text)) return error.InvalidMemoryConfig;
        if (self.change_retention_ms == 0 or self.change_retention_ms > 90 * 24 * 60 * 60 * 1000) return error.InvalidMemoryConfig;
        if (self.version != schema_version or self.generation == 0 or self.ontology_version.len == 0 or self.policy_version.len == 0) return error.InvalidMemoryConfig;
        if (self.max_input_bytes == 0 or self.max_input_bytes > 4 * 1024 * 1024 or self.max_output_items == 0 or self.max_output_items > max_items or self.max_attempts == 0 or self.max_attempts > 16 or self.max_recall_tokens == 0 or self.max_recall_tokens > 65536) return error.InvalidMemoryConfig;
        if (self.semantic_discovery.enabled and (self.semantic_discovery.neighbors == 0 or self.semantic_discovery.neighbors > 64 or !std.math.isFinite(self.semantic_discovery.name_threshold) or !std.math.isFinite(self.semantic_discovery.view_threshold) or self.semantic_discovery.name_threshold <= 0 or self.semantic_discovery.view_threshold <= 0)) return error.InvalidMemoryConfig;
        if ((self.features.semantic_recall or self.semantic_discovery.enabled) and self.models.embedder == null) return error.MemoryModelRequired;
        if (self.features.entity_extraction and self.models.extractor == null and self.models.generator == null) return error.MemoryModelRequired;
        if ((self.features.assertion_distillation or self.features.summaries) and self.models.generator == null) return error.MemoryModelRequired;
        if (self.features.reconciliation == .model and self.models.decider == null and self.models.generator == null) return error.MemoryModelRequired;
        if (self.processing == .external and self.features.assertion_distillation) return error.InvalidMemoryConfig;
        if (self.processing == .managed and !(self.features.assertion_distillation or self.features.entity_extraction or self.features.summaries)) return error.InvalidMemoryConfig;
        inline for (@typeInfo(Models).@"struct".field_names) |field| {
            if (@field(self.models, field)) |model| {
                if (model.provider.len == 0 or model.model.len == 0 or model.revision.len == 0 or std.mem.indexOf(u8, model.model, "${secret:") != null) return error.InvalidMemoryConfig;
            }
        }
        if (self.models.embedder) |model| {
            if (model.dimensions) |dimensions| {
                if (dimensions == 0 or dimensions > 65536) return error.InvalidMemoryConfig;
            } else if (std.mem.eql(u8, model.provider, "external")) return error.MemoryEmbeddingDimensionsRequired;
        }
        if (self.source_rules.len > max_items) return error.InvalidMemoryConfig;
        for (self.source_rules, 0..) |rule, i| {
            try validateId(rule.source_id);
            if (rule.authority > 0 and rule.principal == null) return error.InvalidMemoryConfig;
            if (rule.principal) |principal| try validateId(principal);
            for (self.source_rules[0..i]) |prior| if (std.mem.eql(u8, prior.source_id, rule.source_id)) return error.InvalidMemoryConfig;
        }
        if (self.predicates.len > max_items) return error.InvalidMemoryConfig;
        for (self.predicates, 0..) |predicate, i| {
            try validateId(predicate.name);
            if (self.ontology_pack == .software_team_v1 and (std.mem.eql(u8, predicate.name, "is_a") or std.mem.eql(u8, predicate.name, "part_of") or std.mem.eql(u8, predicate.name, "alternative_to"))) {
                if (predicate.subject_type) |name| if (!std.mem.eql(u8, name, "concept")) return error.InvalidMemoryConfig;
                if (predicate.object_type) |name| if (!std.mem.eql(u8, name, "concept")) return error.InvalidMemoryConfig;
            }
            for (self.predicates[0..i]) |other| if (std.mem.eql(u8, other.name, predicate.name)) return error.InvalidMemoryConfig;
            if (predicate.properties.len > 2) return error.InvalidMemoryConfig;
            for ([_]?[]const u8{ predicate.inverse, predicate.sub_predicate_of }) |related| if (related) |name| {
                try validateId(name);
                if (std.mem.eql(u8, name, predicate.name)) return error.InvalidMemoryConfig;
            };
        }
    }
};
pub const Span = struct { start: u32, end: u32 };
// Preserve the serialized form used by pre-metadata assertion and evidence hashes.
fn writeWithMetadata(value: anytype, stream: anytype) !void {
    try stream.beginObject();
    inline for (@typeInfo(@TypeOf(value)).@"struct".field_names) |name| {
        if (comptime std.mem.eql(u8, name, "metadata")) {
            if (value.metadata) |metadata| {
                try stream.objectField(name);
                try stream.write(metadata);
            }
        } else if (comptime std.mem.eql(u8, name, "derivation")) {
            if (value.derivation) |derivation| {
                try stream.objectField(name);
                try stream.write(derivation);
            }
        } else {
            try stream.objectField(name);
            try stream.write(@field(value, name));
        }
    }
    try stream.endObject();
}

pub const Evidence = struct {
    pub fn jsonStringify(self: @This(), stream: anytype) !void {
        try writeWithMetadata(self, stream);
    }

    id: []const u8,
    source_id: []const u8 = "",
    source_version: []const u8 = "",
    text: []const u8 = "",
    resource: ?provenance.Resource = null,
    resource_selector: ?provenance.Selector = null,
    source_url: ?[]const u8 = null,
    author: ?[]const u8 = null,
    event_time: ?i64 = null,
    timezone: ?[]const u8 = null,
    thread_id: ?[]const u8 = null,
    turn_id: ?[]const u8 = null,
    ordinal: ?i64 = null,
    producer: []const u8 = "external",
    managed: bool = false,
    visibility: Visibility = .private,
    expires_at: ?i64 = null,
    metadata: ?std.json.Value = null,
};
pub const EvidenceRef = struct { id: []const u8, span: ?Span = null };
pub const Support = struct { evidence: []const EvidenceRef, depends_on: []const []const u8 = &.{} };
pub const Assertion = struct {
    pub fn jsonStringify(self: @This(), stream: anytype) !void {
        try writeWithMetadata(self, stream);
    }

    id: []const u8,
    subject: []const u8,
    predicate: []const u8,
    value: []const u8,
    statement: []const u8,
    kind: Kind = .semantic,
    scope: []const u8 = "",
    task: ?[]const u8 = null,
    environment: ?[]const u8 = null,
    role: Role = .reported,
    modality: Modality = .actual,
    stability: Stability = .settled,
    valid_from: ?i64 = null,
    valid_to: ?i64 = null,
    evidence: []const EvidenceRef,
    depends_on: []const []const u8 = &.{},
    support_sets: []const Support = &.{},
    supersedes: []const []const u8 = &.{},
    motivates: []const []const u8 = &.{},
    rejected_in_favor_of: []const []const u8 = &.{},
    preconditions: []const []const u8 = &.{},
    steps: []const []const u8 = &.{},
    expected_outcome: ?[]const u8 = null,
    producer: []const u8 = "external",
    visibility: Visibility = .private,
    embedding: ?[]const f32 = null,
    embedding_model: ?Model = null,
    reconciliation_reason: ?[]const u8 = null,
    metadata: ?std.json.Value = null,
    /// Set on a claim a rule derived; a caller cannot supply it.
    derivation: ?Derivation = null,
};
pub const ObservationRequest = struct { recorded_at: ?i64 = null, scoped_evidence_ids: bool = false, origin: ?provenance.Origin = null, context_evidence_ids: []const []const u8 = &.{}, evidence: []const Evidence, assertions: []const Assertion = &.{}, entities: []const Entity = &.{}, mentions: []const EntityMention = &.{} };
pub const AppendSupport = struct { id: []const u8, expected_revision: u64, evidence: []const EvidenceRef };
pub const AssertionRequest = struct { assertions: []const Assertion = &.{}, append_support: ?AppendSupport = null };
pub const Correction = struct {
    id: []const u8,
    expected_revision: u64,
    lifecycle: Lifecycle,
    stability: ?Stability = null,
    reason: []const u8,
    evidence: []const EvidenceRef = &.{},
};
pub const Forget = struct {
    evidence_ids: []const []const u8 = &.{},
    assertion_ids: []const []const u8 = &.{},
    source_ids: []const []const u8 = &.{},
    all: bool = false,
};
pub const Outcome = struct {
    id: []const u8,
    task_id: []const u8,
    success: bool,
    used_memory_ids: []const []const u8,
    detail: []const u8 = "",
};
/// Outcome-derived usefulness, counted only from outcomes the caller may read.
/// `score` is (successes - failures) / (successes + failures + 2), in (-1, 1).
pub const Access = struct { memory_ids: []const []const u8 };
pub const Usage = struct { recalls: u64 = 0, last_recalled_at: ?i64 = null, last_verified_at: ?i64 = null, utility: Utility = .{} };
pub const Utility = struct { successes: u32 = 0, failures: u32 = 0, score: f64 = 0, complete: bool = true };
pub const max_utility_outcomes = 64;
/// Brief pins promote a memory into the session-start brief of one branch.
pub const Pin = struct { id: []const u8, pinned: bool = true, reason: []const u8 = "" };
pub const StoredPin = struct { id: []const u8, branch: []const u8 = "", principal: []const u8, reason: []const u8 = "", recorded_at: i64, revision: u64 };
pub const max_brief_pins = 256;
/// Session-start context: a small, bounded set of high-signal memories that a
/// harness can inject every session, with ids that link to deeper recall.
pub const BriefRequest = struct {
    scope: ?[]const u8 = null,
    task: ?[]const u8 = null,
    environment: ?[]const u8 = null,
    include_provisional: bool = false,
    limit: u16 = 16,
    token_budget: u32 = 1024,
};
pub const max_brief_items = 64;
pub const BriefItem = struct {
    id: []const u8,
    statement: []const u8,
    kind: Kind,
    subject: []const u8,
    predicate: []const u8,
    scope: []const u8,
    stability: Stability,
    valid_from: ?i64,
    pinned: bool,
    score: f64,
    utility: Utility,
};
pub const SubjectCount = struct { subject: []const u8, memories: u32 };
pub const Brief = struct {
    items: []const BriefItem,
    subjects: []const SubjectCount,
    guidance: []const u8,
    scanned: usize,
    omitted: usize,
    complete: bool,
    token_upper_bound: usize,
    revision: u64,
    config_generation: u64,
};
/// Read-only consolidation ("dreaming") review. Findings are suggestions for
/// existing reviewed write paths; similarity never authorizes a change.
pub const ConsolidationRequest = struct { limit: u16 = 32, stale_after_ms: ?u64 = null, cursor: ?[]const u8 = null };
pub const max_consolidation_findings = 256;
pub const FindingKind = enum { duplicate, dispute, unordered, unverified, harmful, stale, dangling_link, orphan_entity, promote };
pub const SuggestedAction = enum { propose_supersession, review_supersession, correct, add_valid_from, verify, fix_link, curate_entity, pin };
pub const Finding = struct {
    kind: FindingKind,
    memory_ids: []const []const u8 = &.{},
    entity_id: ?[]const u8 = null,
    target_id: ?[]const u8 = null,
    reason: []const u8,
    suggested_action: SuggestedAction,
};
pub const Count = struct { name: []const u8, memories: u32 };
pub const SpaceStats = struct {
    memories: u32 = 0,
    by_kind: []const Count = &.{},
    by_lifecycle: []const Count = &.{},
    by_stability: []const Count = &.{},
    by_producer: []const Count = &.{},
    pinned: u32 = 0,
    entities: u32 = 0,
};
pub const Consolidation = struct {
    next_cursor: ?[]const u8 = null,
    findings: []const Finding,
    stats: SpaceStats,
    scanned: usize,
    omitted: usize,
    complete: bool,
    revision: u64,
    config_generation: u64,
};
pub const Relationship = enum { depends_on, supersedes, motivates, rejected_in_favor_of };
pub const Recall = struct {
    lifecycle: ?Lifecycle = null,
    graph: ?GraphRecall = null,
    query: []const u8 = "",
    relationship: ?Relationship = null,
    target_id: ?[]const u8 = null,
    missing_relationship: ?Relationship = null,
    subject: ?[]const u8 = null,
    predicate: ?[]const u8 = null,
    scope: ?[]const u8 = null,
    environment: ?[]const u8 = null,
    task: ?[]const u8 = null,
    kind: ?Kind = null,
    valid_at: ?i64 = null,
    known_at: ?i64 = null,
    include_history: bool = false,
    include_provisional: bool = true,
    limit: u16 = 20,
    token_budget: u32 = 2048,
    cursor: ?[]const u8 = null,
    embedding: ?[]const f32 = null,
    embedding_model: ?Model = null,
    /// Opt-in bounded boost from outcome feedback: score += weight * utility,
    /// with weight in [0, 1]. Zero (the default) leaves ranking unchanged and
    /// is omitted from encodings, so pinned evaluation inputs keep their bytes.
    utility_weight: f64 = 0,
    /// A conjunction of `[subject, predicate, value]` triples to satisfy
    /// together. A subject or value that starts with `?` is a variable. The
    /// space's predicate properties and rule pack apply. Omitted from
    /// encodings when unset, for the same reason as `utility_weight`.
    pattern: ?[]const []const []const u8 = null,
    pub fn jsonStringify(self: @This(), writer: anytype) !void {
        try writer.beginObject();
        inline for (@typeInfo(@This()).@"struct".field_names) |field| {
            const include = if (comptime std.mem.eql(u8, field, "utility_weight")) self.utility_weight != 0 else if (comptime std.mem.eql(u8, field, "pattern")) self.pattern != null else true;
            if (include) {
                try writer.objectField(field);
                try writer.write(@field(self, field));
            }
        }
        try writer.endObject();
    }
};
pub const State = struct {
    deleting: bool = false,
    /// Omitted for legacy spaces. Indexed identity publication sets this fence;
    /// older strict control-row readers then refuse to write a legacy blob.
    identity_format: u8 = 0,
    // Private native HMAC key: inspection and public schemas never expose it.
    input_digest_key: []const u8 = &.{},
    persistent_roots: bool = false,
    knowledge_revision: u64 = 0,
    feedback_revision: u64 = 0,
    utility_owner_ready: bool = false,
    utility_owner_cursor: ?[]const u8 = null,
    restates_ready: bool = false,
    restates_cursor: ?[]const u8 = null,
    change_floor: []const u8 = "",
    next_change_expiry_at: ?i64 = null,
    change_min_recorded_at: i64 = std.math.minInt(i64),
    table_id: u64 = 0,
    database: []const u8 = "default",
    namespace: []const u8 = "public",
    space: []const u8 = "",
    execution_owner: []const u8 = "",
    execution_principal: []const u8 = "",
    execution_signature: []const u8 = "",
    execution_attribution_metadata_json: []const u8 = "",
    config: Config,
    pending_config: ?Config = null,
    next_expiry_at: ?i64 = null,
    next_resource_check_at: ?i64 = null,
    resource_cursor: ?[]const u8 = null,
    revision: u64 = 1,
    owner: []const u8,
    created_at: i64,
    pub fn jsonStringify(self: @This(), writer: anytype) !void {
        try writer.beginObject();
        inline for (@typeInfo(@This()).@"struct".field_names) |field| {
            const include = if (comptime std.mem.eql(u8, field, "identity_format")) self.identity_format != 0 else true;
            if (include) {
                try writer.objectField(field);
                try writer.write(@field(self, field));
            }
        }
        try writer.endObject();
    }
};
pub const IntakeMaterialization = struct { screening: @import("secret_screening.zig").Report, text_redacted: bool, text_sha256: []const u8 };
pub const StoredEvidence = struct { materialization: ?IntakeMaterialization = null, context_only: bool = false, evidence: Evidence, owner: []const u8, recorded_at: i64, revision: u64, forgotten: bool = false };
/// Explicit human/producer decisions are the baseline for identity-policy
/// projection. Rebuilding canonical groups never erases these decisions.
pub const CorrectionProvenance = struct {
    principal: []const u8,
    recorded_at: i64,
    evidence: []const EvidenceRef,
    forgotten: bool = false,
};
pub const ExplicitDisposition = struct {
    provenance: ?CorrectionProvenance = null,
    lifecycle: Lifecycle,
    valid_to: ?i64,
    superseded_by: ?[]const u8,
    superseded_valid_at: ?i64 = null,
    recorded_to: ?i64,
    conflicts_with: []const []const u8,
    reason: ?[]const u8,
};
pub const StoredAssertion = struct {
    assertion: Assertion,
    input_hash: []const u8 = "",
    asserted_valid_to: ?i64 = null,
    explicit_disposition: ?ExplicitDisposition = null,
    owner: []const u8,
    recorded_from: i64,
    recorded_at: i64 = 0,
    last_verified_at: ?i64 = null,
    revision: u64,
    lifecycle: Lifecycle = .active,
    // Explicit semantic invalidation of a derived artifact. Time-qualified
    // dependency applicability is evaluated at read/reconciliation time.
    stale: bool = false,
    reason: ?[]const u8 = null,
    conflicts_with: []const []const u8 = &.{},
    recorded_to: ?i64 = null,
    superseded_by: ?[]const u8 = null,
    /// Accepted replacement boundary; null means business time is unknown.
    superseded_valid_at: ?i64 = null,
    config_generation: u64,

    // Keep historical claim-view fingerprints stable until verification is
    // actually recorded. An additive null field must not stale pending pins.
    pub fn jsonStringify(self: StoredAssertion, writer: anytype) !void {
        try writer.beginObject();
        inline for (@typeInfo(StoredAssertion).@"struct".field_names) |field| {
            const skip = if (comptime std.mem.eql(u8, field, "last_verified_at")) self.last_verified_at == null else false;
            if (!skip) {
                try writer.objectField(field);
                try writer.write(@field(self, field));
            }
        }
        try writer.endObject();
    }
};
pub const Stage = enum { pending, running, succeeded, failed, cancelled };
pub const RequiredGrant = enum { write, curator, admin };
pub const Operation = struct {
    evaluation_id: ?[]const u8 = null,
    branch: []const u8 = "",
    proposal_id: ?[]const u8 = null,
    origin: ?provenance.Origin = null,
    required_grant: ?RequiredGrant = null,
    execution_principal: []const u8 = "",
    execution_signature: []const u8 = "",
    execution_attribution_metadata_json: []const u8 = "",
    id: []const u8,
    action: []const u8,
    request_hash: []const u8,
    request_hash_version: u8 = 0,
    intake_screening: IntakeScreeningReport = .{},
    owner: []const u8,
    revision: u64,
    config_generation: u64,
    created_at: i64,
    phase: Stage = .succeeded,
    evidence_accepted: bool = true,
    assertions_ready: bool = true,
    attempts: u8 = 0,
    error_code: ?[]const u8 = null,
    next_retry_at: ?i64 = null,
    inputs: []const []const u8 = &.{},
    context_inputs: []const []const u8 = &.{},
    evidence_ids: []const []const u8 = &.{},
    duplicate_ids: []const []const u8 = &.{},
    near_duplicate_ids: []const []const u8 = &.{},
    proposal_ids: []const []const u8 = &.{},
    /// Claims a `derive` call wrote.
    derived_ids: []const []const u8 = &.{},
    review_cursor: ?[]const u8 = null,
    cursor: ?[]const u8 = null,

    pub fn jsonStringify(self: @This(), stream: anytype) !void {
        try writeOmitting(self, stream, &.{"derived_ids"});
    }
};
pub const Entity = struct { visibility: Visibility = .private, evidence: []const EvidenceRef = &.{}, id: []const u8, name: []const u8, type: []const u8 = "concept", aliases: []const []const u8 = &.{}, distinct_from: []const []const u8 = &.{} };
pub const ReconciliationDecision = struct { supersedes: []const []const u8 = &.{}, reason: []const u8 };
pub const Generated = struct { assertions: []const Assertion = &.{}, entities: []const Entity = &.{}, mentions: []const EntityMention = &.{} };

pub fn validateId(value: []const u8) !void {
    if (value.len == 0 or value.len > max_id_bytes) return error.InvalidMemoryId;
    for (value) |ch| if (ch < 0x20 or ch == 0x7f) return error.InvalidMemoryId;
    if (!std.unicode.utf8ValidateSlice(value)) return error.InvalidMemoryId;
}

test "memory model-free defaults and feature admission" {
    try (Config{}).validate();
    try std.testing.expectError(error.MemoryModelRequired, (Config{ .features = .{ .semantic_recall = true } }).validate());
    const model: Model = .{ .provider = "antfly", .model = "qualified", .revision = "sha256:pinned" };
    try (Config{ .processing = .managed, .features = .{ .assertion_distillation = true, .entity_extraction = true, .summaries = true, .reconciliation = .model }, .models = .{ .generator = model } }).validate();
}

pub const EntityCorrection = struct {
    absorbed: enum { reject, release, suppress } = .reject,
    reason: []const u8 = "",
    action: enum { merge, unmerge, suppress, unsuppress, distinct },
    from: []const u8,
    to: ?[]const u8 = null,
    expected_revision: u64,
    replace: bool = false,
    pin_distinct: bool = false,
};

pub const EmbeddingBatch = struct {
    generation: u64,
    model: Model,
    items: []const struct { id: []const u8, embedding: []const f32 },
};

/// Public receipts contain no durable execution grants or worker cursors.
pub const OperationStatus = struct {
    pub fn jsonStringify(self: @This(), stream: anytype) !void {
        try writeOmitting(self, stream, &.{"derived_ids"});
    }

    evidence_ids: []const []const u8 = &.{},
    duplicate_ids: []const []const u8 = &.{},
    near_duplicate_ids: []const []const u8 = &.{},
    proposal_ids: []const []const u8 = &.{},
    derived_ids: []const []const u8 = &.{},
    review_cursor: ?[]const u8 = null,
    evaluation_id: ?[]const u8 = null,
    branch: []const u8 = "",
    intake_screening: IntakeScreeningReport = .{},
    proposal_id: ?[]const u8 = null,
    id: []const u8,
    action: []const u8,
    request_hash: []const u8,
    owner: []const u8,
    revision: u64,
    config_generation: u64,
    created_at: i64,
    phase: Stage,
    evidence_accepted: bool,
    assertions_ready: bool,
    attempts: u8,
    error_code: ?[]const u8,
    next_retry_at: ?i64,
};
pub const EvidenceMetadata = struct { id: []const u8, metadata: std.json.Value };
pub const RecallHit = struct { evidence_metadata: []const EvidenceMetadata = &.{}, memory: StoredAssertion, score: f64, historical: bool, citations: []const EvidenceRef };
pub const RecallResult = struct {
    items: []const RecallHit,
    next_cursor: ?[]const u8,
    complete: bool,
    truncated: bool,
    scanned: usize,
    omitted: usize,
    token_upper_bound: usize,
    revision: u64,
    config_generation: u64,
    retrieval: enum { lexical, lexical_vector, graph, pattern },
    entities: []const EntityView = &.{},
    episodes: []const Episode = &.{},
    graph: ?GraphRecallStatus = null,
    /// Present when the request carried a pattern. `items` then holds the
    /// claims the bindings name.
    pattern: ?PatternResult = null,

    pub fn jsonStringify(self: @This(), stream: anytype) !void {
        try writeOmitting(self, stream, &.{"pattern"});
    }
};
pub const RecordPage = struct { items: []const StoredAssertion, next_cursor: ?[]const u8, complete: bool, revision: u64 };
pub const EntityRecord = struct { entity: Entity, owner: []const u8, revision: u64 = 0, recorded_at: ?i64 = null };
pub const EntityPage = struct { items: []const EntityRecord, next_cursor: ?[]const u8, complete: bool };
/// Canonical resolution of an entity id. Names and aliases are not identity.
pub const ResolvedEntity = struct { entity: Entity, resource_ref: provenance.Resource, canonical_id: []const u8, requested_id: []const u8, revision: u64, identity: []const u8, uncertainty: []const u8 };
pub const RecallProgress = struct {
    ready: bool,
    backfill_complete: bool,
    pending_items: usize,
    blocked_items: usize,
    counts_truncated: bool,
    last_progress_at: ?i64,
};
pub const SpaceInfo = struct {
    table_id: u64 = 0,
    database: []const u8,
    namespace: []const u8,
    space: []const u8,
    config: Config,
    pending_config: ?Config,
    revision: u64,
    owner: []const u8,
    created_at: i64,
    recall_index: ?RecallProgress = null,
};
pub const Statistics = struct { stats: SpaceStats = .{}, next_cursor: ?[]const u8 = null, complete: bool = true, scanned: usize = 0 };
pub const Inspection = struct {
    statistics: Statistics = .{},
    state: SpaceInfo,
    capabilities: struct { native: bool, model_free: bool, generator_available: bool, embedder_available: bool },
};

/// External judges carry attribution and evidence, never executable provider
/// configuration or credentials. The authenticated principal is server-owned.
pub const EntityCandidateRequest = struct { kind: enum { identity, relationship } = .identity, cursor: ?[]const u8 = null, limit: u16 = 16 };
pub const EntityCandidate = struct { entity: EntityRecord, view: EntityView, match_score: f64, description_score: f64, name_similarity: ?f64 = null, view_similarity: ?f64 = null, semantic_discovered: bool = false, predicates: []const []const u8 };
pub const EntityCandidatePage = struct {
    seed: EntityRecord,
    seed_view: EntityView,
    kind: @FieldType(EntityCandidateRequest, "kind"),
    relationship_predicates: []const []const u8,
    items: []const EntityCandidate,
    revision: u64,
    config_generation: u64,
    next_cursor: ?[]const u8,
    complete: bool,
    omitted: usize,
    retrieval: enum { indexed_lexical, bounded_audience_fallback, bounded_primary_fallback },
    semantic_discovery: enum { not_indexed, not_ready, indexed } = .not_indexed,
    basis: enum { name_matches_description_tiebreaker_not_identity_or_calibrated_confidence } = .name_matches_description_tiebreaker_not_identity_or_calibrated_confidence,
};
// The resolver owns queue mechanics and their wire shape. Memory adds the
// versioned causal inputs and read envelope, without a second queue model.
pub const EntityProposal = @import("antfly_resolver").curation.Proposal;
/// Expected descriptions supplied by a judge; omitted expectations are captured
/// by the service at proposal admission, never reconstructed at verdict time.
pub const EntityViewPin = struct { id: []const u8, fingerprint: []const u8 };
pub const EntityViewInput = struct { id: []const u8, canonical_id: ?[]const u8, fingerprint: []const u8, dependencies: []const DerivedDependency };
pub const EntityProposalInputs = struct {
    revision: u64 = 0,
    operation: ?provenance.Resource = null,
    owner: []const u8,
    actor: []const u8 = "",
    verdict_actor: []const u8 = "",
    config_generation: u64,
    entities: []const struct { id: []const u8, revision: u64 },
    views: ?[]const EntityViewInput = null,
    evidence: []const EvidenceRef,
    verdict_revision: ?u64 = null,
    model: ?Model = null,
};
pub const EntityProposalPage = struct { items: []const EntityProposal, next_cursor: ?[]const u8, complete: bool, revision: u64 };
pub const EntityProposalDetail = struct { proposal: EntityProposal, inputs: EntityProposalInputs, reason: ?[]const u8, stale_configuration: bool, revision: u64 };
pub const EntityProposalRequest = struct {
    views: []const EntityViewPin = &.{},
    action: enum { merge, unmerge, suppress, unsuppress, distinct },
    from: []const u8,
    to: ?[]const u8 = null,
    expected_revision: u64,
    replace: bool = false,
    pin_distinct: bool = false,
    absorbed: enum { reject, release, suppress } = .reject,
    actor: []const u8 = "",
    evidence: []const EvidenceRef = &.{},
};
pub const EntityVerdict = struct {
    views: []const EntityViewPin = &.{},
    expected_revision: u64,
    /// null keeps the proposal open for another reviewer.
    accept: ?bool = null,
    pin_distinct: bool = false,
    actor: []const u8 = "",
    reason: []const u8 = "",
    evidence: []const EvidenceRef = &.{},
    model: ?Model = null,
};

/// Immutable repeated mentions, separate from immutable entity identity.
pub const EntityMention = struct { id: []const u8, entity_id: []const u8, evidence: []const EvidenceRef, visibility: Visibility = .private };
pub const StoredMention = struct { mention: EntityMention, owner: []const u8, revision: u64, recorded_at: i64 };
pub const DerivedDependency = struct { resource: provenance.Resource, evidence: []const EvidenceRef };
pub const EntityView = struct {
    entity: Entity,
    canonical_id: []const u8,
    description: []const u8,
    dependencies: []const DerivedDependency,
    fingerprint: []const u8,
    revision: u64,
    config_generation: u64,
    complete: bool,
    scanned: usize,
};
pub const EntityViewRequest = struct { limit: u16 = 16, known_at: ?i64 = null, valid_at: ?i64 = null };
pub const EpisodeTurn = struct { evidence: StoredEvidence, entities: []const []const u8 };
pub const Episode = struct { thread_id: []const u8, turns: []const EpisodeTurn, next_cursor: ?[]const u8, complete: bool, revision: u64 };
pub const EpisodeRequest = struct { cursor: ?[]const u8 = null, limit: u16 = 32, known_at: ?i64 = null };
pub const EpisodePage = struct { items: []const Episode, next_cursor: ?[]const u8, complete: bool, revision: u64 };
pub const GraphRecall = struct {
    entity_seeds: []const []const u8 = &.{},
    max_hops: u8 = 2,
    max_nodes: u16 = 256,
    max_edges: u16 = 1024,
    iterations: u8 = 24,
    restart_probability: f64 = 0.15,
    relation_weight: f64 = 0.5,
    provisional_weight: f64 = 0.5,
    include_episodes: bool = true,
};
pub const GraphRecallStatus = struct { nodes: usize, edges: usize, iterations: u8, complete: bool, omitted: usize, algorithm: []const u8 = "personalized_pagerank" };

pub const RelationshipProposalRequest = struct { views: []const EntityViewPin = &.{}, id: []const u8, expected_revision: u64, assertion: Assertion, actor: []const u8 = "" };
pub const RelationshipProposal = struct {
    views: ?[]const EntityViewInput = null,
    id: []const u8,
    assertion: Assertion,
    owner: []const u8,
    actor: []const u8,
    config_generation: u64,
    revision: u64,
    recorded_at: i64,
    state: enum { open, accepted, rejected } = .open,
    verdict_actor: []const u8 = "",
    verdict_principal: []const u8 = "",
    verdict_revision: ?u64 = null,
    model: ?Model = null,
    verdict_evidence: []const EvidenceRef = &.{},
    reason: []const u8 = "",
};

/// Metadata-only durable notifications. A notification is never a read grant.
pub const ChangeKind = enum { assertion_changed, assertion_superseded, assertion_disputed, assertion_retracted, evidence_observed, entity_changed, proposal_opened, proposal_deferred, proposal_decided, configuration_changed, context_invalidated, lineage_changed, evaluation_changed };
pub const ChangeTarget = struct { kind: enum { assertion, evidence, entity, entity_proposal, relationship_proposal, supersession_proposal, lineage, evaluation, configuration }, id: []const u8, revision: u64 };
pub const SpaceChange = struct { branch: []const u8 = "", id: []const u8, kind: ChangeKind, target: ?ChangeTarget, revision: u64, recorded_at: i64 };
pub const ChangeRequest = struct { cursor: ?[]const u8 = null, start: enum { beginning, latest } = .latest, limit: u16 = 64 };
pub const ChangePage = struct { items: []const SpaceChange, next_cursor: []const u8, caught_up: bool, revision: u64, retained_from: []const u8, retained_after: i64 };

pub const ClaimView = struct { memory: StoredAssertion, fingerprint: []const u8, config_generation: u64 };
pub const ClaimPin = struct { id: []const u8, revision: u64, fingerprint: []const u8 };
pub const SupersessionCandidateRequest = struct { max_bytes: u32 = 256 * 1024, limit: u16 = 32, mode: enum { lexical, semantic, union_search } = .union_search, lexical_threshold: f64 = 0.1, semantic_threshold: f64 = 0.8 };
pub const SupersessionCandidate = struct { view: ClaimView, lexical_score: f64, semantic_similarity: ?f64 };
pub const SupersessionCandidatePage = struct { seed: ClaimView, items: []const SupersessionCandidate, retrieval: enum { indexed, not_ready }, semantic_discovery: enum { indexed, disabled, not_ready }, truncated: bool, revision: u64 };
pub const SupersessionRelation = enum { supersedes, contradicts, restates, independent };
pub const SupersessionProposalRequest = struct { id: []const u8, expected_revision: u64, incoming: ClaimPin, previous: ClaimPin, actor: []const u8 = "" };
pub const SupersessionVerdict = struct { expected_revision: u64, verdict: ?SupersessionRelation = null, reason: []const u8 = "", actor: []const u8 = "", evidence: []const EvidenceRef = &.{}, model: ?Model = null };
pub const SupersessionProposal = struct { branch: []const u8 = "", id: []const u8, incoming: ClaimPin, previous: ClaimPin, owner: []const u8, actor: []const u8, config_generation: u64, revision: u64, recorded_at: i64, verdict: ?SupersessionRelation = null, verdict_revision: ?u64 = null, verdict_principal: []const u8 = "", verdict_actor: []const u8 = "", reason: []const u8 = "", evidence: []const EvidenceRef = &.{}, model: ?Model = null };
pub const SupersessionProposalPage = struct { items: []const SupersessionProposal, next_cursor: ?[]const u8, complete: bool, revision: u64 };
pub const SupersessionProposalDetail = struct { proposal: SupersessionProposal, incoming: ClaimView, previous: ClaimView, stale_configuration: bool };

pub const LineageHead = struct { id: []const u8, root: ?[]const u8 = null, revision: u64, owner: []const u8, visibility: Visibility = .private, created_at: i64, parent: ?[]const u8 = null, inherited_revision: ?u64 = null, complete: bool = true, cursor: ?[]const u8 = null, migration_lane: u8 = 0 };
pub const LineageFork = struct { id: []const u8, from: []const u8 = "", checkpoint: ?[]const u8 = null, expected_revision: u64, visibility: Visibility = .private };
pub const LineageCheckpointRequest = struct { id: []const u8, expected_revision: u64 };
pub const LineageRevert = struct { checkpoint: []const u8, expected_revision: u64 };
pub const LineageCheckpoint = struct { id: []const u8, branch: []const u8, root: ?[]const u8, revision: u64, owner: []const u8, visibility: Visibility, created_at: i64 };
