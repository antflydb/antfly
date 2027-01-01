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

//! Outputs of a serverless table's named enrichments (#1791).
//!
//! Serverless keeps every derived output in the document body. Named outputs
//! live there in exactly the public seed write shape, `_artifacts.<name>`
//! (`{"value": ...}`) and `_chunks.<name>` (a chunk array), so reads, the
//! seed view and migrations between tables all use one shape. Each output's
//! acceptance record is `_enrichment.named.<name>`:
//! `{"origin": "seeded"|"generated"|"external", "input": <hex digest>}`, or
//! `{"pending": true, "input": ...}` while an `on_missing: pending` mapping
//! waits for its seed.
//!
//! `input` binds an output to what it was produced from: the declaration
//! (kind, producer, chunker, source) and the source value (field, template
//! document or upstream output). An output whose input no longer matches is
//! dropped on write so the producer regenerates it; externally maintained
//! assets bind to nothing and are always kept.
const std = @import("std");
const record_reader = @import("antfly-json").records;
const Allocator = std.mem.Allocator;
const local = @import("antfly_local_sources");
const CancellationToken = @import("antfly_cancellation").CancellationToken;
const artifact_seeds = local.storage_db_artifact_seeds;
const named_enrichments = @import("../catalog/named_enrichments.zig");
const EnrichmentConfig = named_enrichments.EnrichmentConfig;

pub const marker_key = "named";

pub const Accepted = struct {
    body: []u8,
    /// Per-output outcomes of the seeds this write carried (owned).
    outcomes: []artifact_seeds.OutcomeEntry = &.{},

    pub fn deinit(self: *Accepted, alloc: Allocator) void {
        alloc.free(self.body);
        freeOutcomes(alloc, self.outcomes);
        self.* = undefined;
    }
};

pub fn freeOutcomes(alloc: Allocator, outcomes: []artifact_seeds.OutcomeEntry) void {
    for (outcomes) |entry| {
        alloc.free(entry.key);
        alloc.free(entry.name);
    }
    if (outcomes.len != 0) alloc.free(outcomes);
}

/// Return owned source bytes only when stored outputs must be removed before
/// folding a client transform. Acceptance reads those outputs from the prior
/// body, independently of which names the client actually set.
pub fn sourceForTransformAlloc(alloc: Allocator, body: []const u8) !?[]u8 {
    if (!try artifact_seeds.documentHasSeedMember(alloc, body)) return null;
    var parsed = try std.json.parseFromSlice(std.json.Value, alloc, body, .{ .parse_numbers = false });
    defer parsed.deinit();
    _ = parsed.value.object.swapRemove("_artifacts");
    _ = parsed.value.object.swapRemove("_chunks");
    return try std.json.Stringify.valueAlloc(alloc, parsed.value, .{});
}

fn documentObject(a: Allocator, body: []const u8) !?std.json.Value {
    const parsed = std.json.parseFromSliceLeaky(std.json.Value, a, body, .{ .parse_numbers = false }) catch |err| switch (err) {
        error.OutOfMemory => return err,
        else => return null, // Text documents have no named fields.
    };
    return if (parsed == .object) parsed else null;
}

/// Accepts the write of `body` for `doc_key`, whose stored body was
/// `prior_body`: explicit seeds, field-mapping seeds, carried-over outputs whose
/// input is unchanged, and pending markers. `policy` is the request's
/// `seed_conflict`; a body's own `_seed_conflict` wins.
pub fn acceptAlloc(
    alloc: Allocator,
    declarations: named_enrichments.Declarations,
    doc_key: []const u8,
    prior_body: ?[]const u8,
    body: []const u8,
    policy: artifact_seeds.ConflictPolicy,
) !Accepted {
    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();
    const a = arena.allocator();
    var document = (try documentObject(a, body)) orelse return .{ .body = try alloc.dupe(u8, body) };
    const prior = if (prior_body) |bytes| try documentObject(a, bytes) else null;

    var row_policy = policy;
    if (document.object.fetchSwapRemove("_seed_conflict")) |entry| {
        if (entry.value != .string) return error.InvalidArtifactSeed;
        row_policy = artifact_seeds.ConflictPolicy.parse(entry.value.string) orelse return error.InvalidArtifactSeed;
    }
    if (declarations.configs.len == 0 and artifact_seeds.hasSeedFields(document.object)) return error.UnknownArtifactSeed;
    const incoming_artifacts = try reservedObject(&document, "_artifacts");
    const incoming_chunks = try reservedObject(&document, "_chunks");
    // Acceptance records are private: a client cannot assert them.
    var state = document.object.get("_enrichment") orelse std.json.Value{ .object = .empty };
    if (state != .object) return error.InvalidDocumentBody;
    _ = state.object.swapRemove(marker_key);

    const prior_artifacts = objectMember(prior, "_artifacts");
    const prior_chunks = objectMember(prior, "_chunks");
    const prior_markers = if (objectMember(prior, "_enrichment")) |prior_state| if (prior_state.get(marker_key)) |named| if (named == .object) named.object else null else null else null;

    // Seeds of undeclared names fail visibly, as in embedded writes.
    for ([_]?std.json.ObjectMap{ incoming_artifacts, incoming_chunks }, [_]bool{ false, true }) |incoming, chunk_field| if (incoming) |map| {
        if (map.count() > artifact_seeds.max_seed_names) return error.InvalidArtifactSeed;
        for (map.keys()) |name| {
            const cfg = declarations.find(name) orelse return error.UnknownArtifactSeed;
            if ((cfg.kind == .chunk) != chunk_field) return error.UnknownArtifactSeed;
        }
    };

    var out_artifacts = std.json.ObjectMap.empty;
    var out_chunks = std.json.ObjectMap.empty;
    var markers = std.json.ObjectMap.empty;
    var outcomes = std.ArrayListUnmanaged(artifact_seeds.OutcomeEntry).empty;
    errdefer {
        for (outcomes.items) |entry| {
            alloc.free(entry.key);
            alloc.free(entry.name);
        }
        outcomes.deinit(alloc);
    }

    const ordered = try a.dupe(EnrichmentConfig, declarations.configs);
    try local.api_local_indexes.sortArtifactEnrichmentsByDependency(a, ordered);
    for (ordered) |cfg| {
        const chunk_kind = cfg.kind == .chunk;
        const external = named_enrichments.externallyMaintained(cfg);
        const outputs = if (chunk_kind) &out_chunks else &out_artifacts;
        const input = try inputDigestHexAlloc(a, cfg, document, out_artifacts, out_chunks);
        const prior_map = if (chunk_kind) prior_chunks else prior_artifacts;
        const prior_value: ?std.json.Value = if (prior_map) |map| map.get(cfg.name) else null;
        var prior_marker: ?std.json.ObjectMap = if (prior_markers) |map| if (map.get(cfg.name)) |marker| if (marker == .object) marker.object else null else null else null;
        if (prior_marker) |*marker| if (prior) |previous| {
            if (cfg.template.len != 0 and cfg.source_artifact_name.len == 0 and input != null and !markerInputMatches(marker.*, input)) {
                // The persisted key covers the template document. Rebind it
                // after an unrelated edit only if the old key still proves this
                // declaration and both documents render the same producer text.
                const old_input = try inputDigestHexAlloc(a, cfg, previous, .empty, .empty);
                if (markerInputMatches(marker.*, old_input) and try sameTemplateText(a, cfg, previous, document))
                    try marker.put(a, "input", .{ .string = input.? });
            }
        };
        const prior_origin: ?artifact_seeds.Origin = if (prior_marker) |marker| originOf(marker) else null;
        const prior_valid = prior_value != null and (external or (prior_marker != null and prior_origin != null and markerInputMatches(prior_marker.?, input)));

        // Explicit input takes precedence over the field mapping.
        var via: artifact_seeds.Via = .explicit;
        const Seed = union(enum) { value: std.json.Value, delete, pending };
        const seed: ?Seed = seed: {
            const incoming = if (chunk_kind) incoming_chunks else incoming_artifacts;
            if (incoming) |map| if (map.get(cfg.name)) |value| {
                if (value == .null) break :seed .delete;
                break :seed .{ .value = value };
            };
            if (cfg.seed_json.len == 0) break :seed null;
            const mapping = try artifact_seeds.parseMapping(a, cfg.seed_json);
            via = .mapping;
            const entry = (try artifact_seeds.mappedEntry(a, mapping, document, chunk_kind)) orelse switch (mapping.on_missing) {
                .fail => return error.ArtifactSeedMissing,
                .pending => break :seed if (prior_valid) null else .pending,
                .generate => break :seed null,
            };
            break :seed switch (entry) {
                .delete => .delete,
                .chunks => |items| chunks: {
                    var array = std.json.Array.init(a);
                    try array.appendSlice(items);
                    break :chunks .{ .value = .{ .array = array } };
                },
                .artifact => |envelope| .{ .value = try envelopeValue(a, envelope.value) },
            };
        };

        const name = cfg.name;
        if (seed) |found| switch (found) {
            .delete => {
                try appendOutcome(alloc, &outcomes, doc_key, name, .{ .outcome = .deleted, .existing_origin = prior_origin }, via);
            },
            .pending => {
                var marker = std.json.ObjectMap.empty;
                try marker.put(a, "pending", .{ .bool = true });
                if (input) |digest| try marker.put(a, "input", .{ .string = digest });
                try markers.put(a, name, .{ .object = marker });
                try appendOutcome(alloc, &outcomes, doc_key, name, .{ .outcome = .pending }, via);
            },
            .value => |value| {
                if (input == null and !external) return error.ArtifactSeedNotAccepted;
                const same = try validateAndCompareSeed(alloc, cfg, value, if (prior_valid) prior_value else null);
                const origin: artifact_seeds.Origin = if (external) .external else .seeded;
                const result: artifact_seeds.Result = if (!prior_valid)
                    .{ .outcome = .accepted }
                else if (same)
                    .{ .outcome = .unchanged, .existing_origin = prior_origin }
                else if (external or row_policy == .replace)
                    .{ .outcome = .replaced, .existing_origin = prior_origin }
                else
                    .{ .outcome = .conflict, .existing_origin = prior_origin };
                if (result.outcome == .conflict or result.outcome == .unchanged) {
                    try outputs.put(a, name, prior_value.?);
                    try markers.put(a, name, .{ .object = prior_marker orelse try markerObject(a, origin, input) });
                } else {
                    try outputs.put(a, name, value);
                    try markers.put(a, name, .{ .object = try markerObject(a, origin, input) });
                }
                try appendOutcome(alloc, &outcomes, doc_key, name, result, via);
            },
        } else if (prior_valid) {
            // Unchanged input: the accepted output stays.
            try outputs.put(a, name, prior_value.?);
            if (prior_marker) |marker| try markers.put(a, name, .{ .object = marker }) else try markers.put(a, name, .{ .object = try markerObject(a, .external, input) });
        } else if (prior_marker != null and failedAttempts(prior_marker.?) != null and markerInputMatches(prior_marker.?, input)) {
            // Failed generation attempts stand while their input does.
            try markers.put(a, name, .{ .object = prior_marker.? });
        } else if (!external and (incoming_artifacts != null or incoming_chunks != null)) {
            try appendOutcome(alloc, &outcomes, doc_key, name, .{ .outcome = .missing }, null);
        }
    }

    if (out_artifacts.count() != 0) try document.object.put(a, "_artifacts", .{ .object = out_artifacts });
    if (out_chunks.count() != 0) try document.object.put(a, "_chunks", .{ .object = out_chunks });
    if (markers.count() != 0) try state.object.put(a, marker_key, .{ .object = markers });
    if (state.object.count() != 0) try document.object.put(a, "_enrichment", state) else _ = document.object.swapRemove("_enrichment");
    const accepted_body = try std.json.Stringify.valueAlloc(alloc, document, .{});
    errdefer alloc.free(accepted_body);
    return .{
        .body = accepted_body,
        .outcomes = try outcomes.toOwnedSlice(alloc),
    };
}

/// Whether `body` has a declared output the worker must still generate: no
/// acceptance record for its current input (and none waiting on a seed),
/// with its source present. Externally maintained assets never generate.
pub fn needsGeneration(alloc: Allocator, declarations: named_enrichments.Declarations, body: []const u8) !bool {
    if (declarations.configs.len == 0) return false;
    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();
    const a = arena.allocator();
    const document = (try documentObject(a, body)) orelse return false;
    const artifacts = objectMember(document, "_artifacts") orelse std.json.ObjectMap.empty;
    const chunks = objectMember(document, "_chunks") orelse std.json.ObjectMap.empty;
    const markers = if (objectMember(document, "_enrichment")) |state| if (state.get(marker_key)) |named| if (named == .object) named.object else null else null else null;
    for (declarations.configs) |cfg| {
        if (named_enrichments.externallyMaintained(cfg)) continue;
        // Upstream outputs are produced first; their consumers follow.
        const input = (try inputDigestHexAlloc(a, cfg, document, artifacts, chunks)) orelse continue;
        const marker = if (markers) |map| if (map.get(cfg.name)) |found| if (found == .object) found.object else null else null else null;
        if (marker) |record| {
            if (markerSatisfied(record, input)) continue;
        }
        return true;
    }
    return false;
}

/// Per-declaration output counts of a table (migration and readiness).
pub const Tally = struct {
    seeded: u64 = 0,
    generated: u64 = 0,
    external: u64 = 0,
    /// Declared with a computable input but not yet accepted for it: awaiting
    /// generation, or a seed held `pending` by its mapping.
    pending: u64 = 0,
    /// Generation failed `max_generation_attempts` times for the input.
    failed: u64 = 0,
};

/// Adds one document's outputs to `tallies` (parallel to the declarations).
pub fn tally(alloc: Allocator, declarations: named_enrichments.Declarations, body: []const u8, tallies: []Tally) !void {
    std.debug.assert(tallies.len == declarations.configs.len);
    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();
    const a = arena.allocator();
    const document = (try documentObject(a, body)) orelse return;
    const artifacts = objectMember(document, "_artifacts") orelse std.json.ObjectMap.empty;
    const chunks = objectMember(document, "_chunks") orelse std.json.ObjectMap.empty;
    const markers = if (objectMember(document, "_enrichment")) |state| if (state.get(marker_key)) |named| if (named == .object) named.object else null else null else null;
    for (declarations.configs, tallies) |cfg, *count| {
        const marker = if (markers) |map| if (map.get(cfg.name)) |found| if (found == .object) found.object else null else null else null;
        const external_asset = named_enrichments.externallyMaintained(cfg);
        const input = if (external_asset) null else try inputDigestHexAlloc(a, cfg, document, artifacts, chunks);
        if (marker) |record| {
            const held = if (record.get("pending")) |flag| flag == .bool and flag.bool else false;
            if (held or (!external_asset and !markerInputMatches(record, input))) {
                count.pending += 1;
                continue;
            }
            if (failedAttempts(record)) |attempts| {
                if (attempts >= max_generation_attempts) count.failed += 1 else count.pending += 1;
                continue;
            }
            const origin = record.get("origin") orelse continue;
            if (origin != .string) continue;
            if (std.mem.eql(u8, origin.string, "seeded")) count.seeded += 1 else if (std.mem.eql(u8, origin.string, "generated")) count.generated += 1 else if (std.mem.eql(u8, origin.string, "external")) count.external += 1;
            continue;
        }
        const present = if (cfg.kind == .chunk) chunks.contains(cfg.name) else artifacts.contains(cfg.name);
        if (external_asset) {
            if (present) count.external += 1;
        } else if (input != null) count.pending += 1;
    }
}

/// Producers the named stage calls. A null hook leaves those outputs
/// pending (`Generated.unavailable`) rather than failing the document.
pub const Producers = struct {
    ctx: *anyopaque = undefined,
    /// Checked before each output; asset producers receive it too.
    cancellation: CancellationToken = .none,
    /// One vector per text for an embedding declaration.
    embed: ?*const fn (ctx: *anyopaque, a: Allocator, cfg: EnrichmentConfig, texts: []const []const u8) anyerror![][]f32 = null,
    /// One sparse vector per text when the declaration's consuming index is
    /// sparse; null otherwise (the dense `embed` applies).
    embed_sparse: ?*const fn (ctx: *anyopaque, a: Allocator, cfg: EnrichmentConfig, texts: []const []const u8) anyerror!?[]SparseVector = null,
    /// An asset's value from its source text (and the whole record).
    asset: ?*const fn (ctx: *anyopaque, a: Allocator, cfg: EnrichmentConfig, source: []const u8, document_json: []const u8, cancellation: CancellationToken) anyerror!std.json.Value = null,
};

/// Produced bytes as an asset value: JSON content types hold JSON values,
/// anything else is text.
pub fn outputValue(a: Allocator, content_type: []const u8, bytes: []const u8) !std.json.Value {
    const media = std.mem.trim(u8, if (std.mem.indexOfScalar(u8, content_type, ';')) |end| content_type[0..end] else content_type, " ");
    if (std.ascii.eqlIgnoreCase(media, "application/json") or std.ascii.endsWithIgnoreCase(media, "+json"))
        return std.json.parseFromSliceLeaky(std.json.Value, a, bytes, .{ .allocate = .alloc_always, .parse_numbers = false }) catch |err| switch (err) {
            error.OutOfMemory => return err,
            else => return error.InvalidProducerOutput,
        };
    return .{ .string = bytes };
}

pub const SparseVector = struct { indices: []const u32, values: []const f32 };

fn sparseValue(a: Allocator, vector: SparseVector) !std.json.Value {
    if (vector.indices.len != vector.values.len or vector.indices.len > artifact_seeds.max_vector_dims) return error.InvalidEmbeddingResponse;
    var indices = std.json.Array.init(a);
    var values = std.json.Array.init(a);
    for (vector.indices, vector.values) |index, weight| {
        if (!std.math.isFinite(weight)) return error.InvalidEmbeddingResponse;
        try indices.append(.{ .integer = index });
        try values.append(.{ .float = weight });
    }
    var object = std.json.ObjectMap.empty;
    try object.put(a, "indices", .{ .array = indices });
    try object.put(a, "values", .{ .array = values });
    return .{ .object = object };
}

pub const Generated = struct {
    /// The body with generated outputs, or null when nothing was produced.
    body: ?[]u8 = null,
    generated: usize = 0,
    /// Outputs whose producer is not available to this runtime.
    unavailable: usize = 0,
    /// Outputs whose producer failed; recorded for bounded retries.
    failed: usize = 0,
};

const Production = union(enum) {
    /// No computable input yet (an upstream output is missing).
    skip,
    unavailable,
    value: std.json.Value,
};

fn produceOutput(a: Allocator, cfg: EnrichmentConfig, document: std.json.Value, artifacts: std.json.ObjectMap, chunks: std.json.ObjectMap, producers: Producers, body: []const u8) !Production {
    const output: ?std.json.Value = switch (cfg.kind) {
        .chunk => chunk: {
            if (cfg.chunk_size == 0) break :chunk null;
            const text = (try sourceTextAlloc(a, cfg, document, artifacts)) orelse return .skip;
            const pieces = try local.storage_db_enrichment_chunker.chunkText(a, text, cfg.chunk_size, cfg.chunk_overlap);
            var array = std.json.Array.init(a);
            for (pieces) |piece| {
                var item = std.json.ObjectMap.empty;
                try item.put(a, "_chunk_id", .{ .integer = piece.chunk_id });
                try item.put(a, "_content", .{ .string = piece.text orelse "" });
                if (piece.start_offset) |offset| try item.put(a, "_start_char", .{ .integer = offset });
                if (piece.end_offset) |offset| try item.put(a, "_end_char", .{ .integer = offset });
                try array.append(.{ .object = item });
            }
            break :chunk .{ .array = array };
        },
        .embedding => embedding: {
            if (producers.embed_sparse) |embed_sparse| sparse: {
                // Document-level sparse vectors: serverless sparse indexes
                // have no chunk-level rows.
                if (cfg.source_artifact_name.len != 0 and chunks.contains(cfg.source_artifact_name)) break :sparse;
                const text = (try sourceTextAlloc(a, cfg, document, artifacts)) orelse return .skip;
                const vectors = (embed_sparse(producers.ctx, a, cfg, &.{text}) catch |err| if (err == error.EmbedderUnavailable) break :embedding null else return err) orelse break :sparse;
                if (vectors.len != 1) return error.InvalidEmbeddingResponse;
                break :embedding try envelopeValue(a, try sparseValue(a, vectors[0]));
            }
            const embed = producers.embed orelse break :embedding null;
            // Vectors of an upstream chunk collection: one per chunk.
            if (cfg.source_artifact_name.len != 0) if (chunks.get(cfg.source_artifact_name)) |collection| {
                if (collection != .array) return .skip;
                const texts = try a.alloc([]const u8, collection.array.items.len);
                const ids = try a.alloc(i64, collection.array.items.len);
                for (collection.array.items, texts, ids) |item, *text, *id| {
                    if (item != .object) return error.InvalidArtifactSeed;
                    const fields = try artifact_seeds.parseChunkObject(item);
                    text.* = fields.content;
                    id.* = fields.chunk_id;
                }
                const vectors = embed(producers.ctx, a, cfg, texts) catch |err| if (err == error.EmbedderUnavailable) break :embedding null else return err;
                if (vectors.len != texts.len) return error.InvalidEmbeddingResponse;
                var rows = std.json.Array.init(a);
                for (vectors, ids) |vector, id| {
                    var row = std.json.ObjectMap.empty;
                    try row.put(a, "chunk_id", .{ .integer = id });
                    try row.put(a, "vector", try vectorValue(a, vector, cfg.expected_dims));
                    try rows.append(.{ .object = row });
                }
                break :embedding try envelopeValue(a, .{ .array = rows });
            };
            const text = (try sourceTextAlloc(a, cfg, document, artifacts)) orelse return .skip;
            const vectors = embed(producers.ctx, a, cfg, &.{text}) catch |err| if (err == error.EmbedderUnavailable) break :embedding null else return err;
            if (vectors.len != 1) return error.InvalidEmbeddingResponse;
            break :embedding try envelopeValue(a, try vectorValue(a, vectors[0], cfg.expected_dims));
        },
        .asset => asset: {
            // A field asset without a producer copies its source.
            if (cfg.producer_json.len == 0) {
                const source = if (cfg.template.len > 0)
                    std.json.Value{ .string = (try sourceTextAlloc(a, cfg, document, artifacts)) orelse return .skip }
                else
                    sourceValue(cfg, document, artifacts) orelse return .skip;
                break :asset try envelopeValue(a, source);
            }
            const produce = producers.asset orelse break :asset null;
            const text = (try sourceTextAlloc(a, cfg, document, artifacts)) orelse return .skip;
            break :asset try envelopeValue(a, try produce(producers.ctx, a, cfg, text, body, producers.cancellation));
        },
        .group => return .skip,
    };
    return if (output) |value| .{ .value = value } else .unavailable;
}

/// Errors that end the pass instead of failing one output.
fn propagates(err: anyerror) bool {
    return switch (err) {
        error.OutOfMemory, error.Canceled, error.Cancelled, error.Timeout, error.DeadlineExceeded, error.HostedEmbeddingYield => true,
        else => false,
    };
}

/// Generation attempts per output and input before it stops being pending.
pub const max_generation_attempts: u32 = 3;

fn failedAttempts(marker: std.json.ObjectMap) ?u32 {
    const failed = marker.get("failed") orelse return null;
    return switch (failed) {
        .integer => |i| std.math.cast(u32, i) orelse max_generation_attempts,
        .number_string => |n| std.fmt.parseInt(u32, n, 10) catch max_generation_attempts,
        else => 0,
    };
}

/// A record satisfies its declaration while its input stands, unless it
/// records failed attempts that may still be retried.
fn markerSatisfied(marker: std.json.ObjectMap, input: ?[]const u8) bool {
    if (!markerInputMatches(marker, input)) return false;
    const attempts = failedAttempts(marker) orelse return true;
    return attempts >= max_generation_attempts;
}

/// Generates every declared output of `body` that has no acceptance record
/// for its current input, in dependency order so chains (extraction, chunks,
/// vectors) complete in one pass. Outputs are written in the seed shape with
/// `origin: generated` records.
pub fn generateAlloc(alloc: Allocator, declarations: named_enrichments.Declarations, body: []const u8, producers: Producers) !Generated {
    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();
    const a = arena.allocator();
    var document = (try documentObject(a, body)) orelse return .{};
    var artifacts = objectMember(document, "_artifacts") orelse std.json.ObjectMap.empty;
    var chunks = objectMember(document, "_chunks") orelse std.json.ObjectMap.empty;
    var state = if (objectMember(document, "_enrichment")) |value| value else std.json.ObjectMap.empty;
    var markers = if (state.get(marker_key)) |named| if (named == .object) named.object else std.json.ObjectMap.empty else std.json.ObjectMap.empty;

    const ordered = try a.dupe(EnrichmentConfig, declarations.configs);
    try local.api_local_indexes.sortArtifactEnrichmentsByDependency(a, ordered);
    var result = Generated{};
    for (ordered) |cfg| {
        if (named_enrichments.externallyMaintained(cfg)) continue;
        const input = (try inputDigestHexAlloc(a, cfg, document, artifacts, chunks)) orelse continue;
        if (markers.get(cfg.name)) |marker| if (marker == .object and markerSatisfied(marker.object, input)) continue;
        try producers.cancellation.check();
        const production = produceOutput(a, cfg, document, artifacts, chunks, producers, body) catch |err| {
            if (propagates(err)) return err;
            // Bounded retries: the record counts attempts for this input,
            // and a changed input starts over.
            const previous: u32 = if (markers.get(cfg.name)) |marker| if (marker == .object and markerInputMatches(marker.object, input)) failedAttempts(marker.object) orelse 0 else 0 else 0;
            var marker = std.json.ObjectMap.empty;
            try marker.put(a, "failed", .{ .integer = previous + 1 });
            try marker.put(a, "input", .{ .string = input });
            try marker.put(a, "error", .{ .string = @errorName(err) });
            try markers.put(a, cfg.name, .{ .object = marker });
            result.failed += 1;
            continue;
        };
        const output: ?std.json.Value = switch (production) {
            .skip => continue,
            .unavailable => null,
            .value => |value| value,
        };
        const value = output orelse {
            result.unavailable += 1;
            continue;
        };
        if (cfg.kind == .chunk) try chunks.put(a, cfg.name, value) else try artifacts.put(a, cfg.name, value);
        try markers.put(a, cfg.name, .{ .object = try markerObject(a, .generated, input) });
        result.generated += 1;
    }
    if (result.generated == 0 and result.failed == 0) return result;
    if (artifacts.count() != 0) try document.object.put(a, "_artifacts", .{ .object = artifacts });
    if (chunks.count() != 0) try document.object.put(a, "_chunks", .{ .object = chunks });
    try state.put(a, marker_key, .{ .object = markers });
    try document.object.put(a, "_enrichment", .{ .object = state });
    result.body = try std.json.Stringify.valueAlloc(alloc, document, .{});
    return result;
}

fn vectorValue(a: Allocator, vector: []const f32, expected_dims: u32) !std.json.Value {
    var array = std.json.Array.init(a);
    if (vector.len == 0 or vector.len > artifact_seeds.max_vector_dims or (expected_dims != 0 and vector.len != expected_dims)) return error.InvalidEmbeddingResponse;
    for (vector) |component| {
        if (!std.math.isFinite(component)) return error.InvalidEmbeddingResponse;
        try array.append(.{ .float = component });
    }
    return .{ .array = array };
}

/// The value a declaration reads: its field, or its upstream asset's value.
fn sourceValue(cfg: EnrichmentConfig, document: std.json.Value, artifacts: std.json.ObjectMap) ?std.json.Value {
    if (cfg.source_artifact_name.len != 0) {
        const upstream = artifacts.get(cfg.source_artifact_name) orelse return null;
        if (upstream != .object) return null;
        return upstream.object.get("value");
    }
    if (cfg.template.len != 0) return null;
    var current = document;
    var parts = std.mem.splitScalar(u8, cfg.field, '.');
    while (parts.next()) |part| {
        if (current != .object) return null;
        current = current.object.get(part) orelse return null;
    }
    return if (current == .null) null else current;
}

/// Producer input text: strings as they are, an extraction value's `text`,
/// anything else as JSON. Null when the source is absent or empty.
fn sourceTextAlloc(a: Allocator, cfg: EnrichmentConfig, document: std.json.Value, artifacts: std.json.ObjectMap) !?[]const u8 {
    if (cfg.template.len > 0) {
        const input = try std.json.Stringify.valueAlloc(a, try templateSource(a, document), .{});
        const text = try local.storage_db_template_stub.renderDocument(a, cfg.template, input);
        if (local.storage_db_template_stub.containsErrorDirective(text)) return error.PermanentPromptFailure;
        return if (text.len == 0) null else text;
    }
    const value = sourceValue(cfg, document, artifacts) orelse return null;
    const text: []const u8 = switch (value) {
        .string => |text| text,
        .object => |object| if (object.get("text")) |inner| if (inner == .string) inner.string else try std.json.Stringify.valueAlloc(a, value, .{}) else try std.json.Stringify.valueAlloc(a, value, .{}),
        else => try std.json.Stringify.valueAlloc(a, value, .{}),
    };
    return if (text.len == 0) null else text;
}

fn reservedObject(document: *std.json.Value, name: []const u8) !?std.json.ObjectMap {
    const entry = document.object.fetchSwapRemove(name) orelse return null;
    return switch (entry.value) {
        .object => |map| map,
        else => error.InvalidArtifactSeed,
    };
}

fn objectMember(value: ?std.json.Value, name: []const u8) ?std.json.ObjectMap {
    const object = value orelse return null;
    const member = object.object.get(name) orelse return null;
    return if (member == .object) member.object else null;
}

fn originOf(marker: std.json.ObjectMap) ?artifact_seeds.Origin {
    const origin = marker.get("origin") orelse return null;
    if (origin != .string) return null;
    return std.meta.stringToEnum(artifact_seeds.Origin, origin.string);
}

fn markerInputMatches(marker: std.json.ObjectMap, input: ?[]const u8) bool {
    const recorded = marker.get("input");
    const expected = input orelse return recorded == null;
    const found = recorded orelse return false;
    return found == .string and std.mem.eql(u8, found.string, expected);
}

fn markerObject(a: Allocator, origin: artifact_seeds.Origin, input: ?[]const u8) !std.json.ObjectMap {
    var marker = std.json.ObjectMap.empty;
    try marker.put(a, "origin", .{ .string = @tagName(origin) });
    if (input) |digest| try marker.put(a, "input", .{ .string = digest });
    return marker;
}

/// The public `_artifacts` envelope keeps only `value` and the optional
/// caller provenance; a mapping supplies a bare value.
fn envelopeValue(a: Allocator, value: std.json.Value) !std.json.Value {
    var envelope = std.json.ObjectMap.empty;
    try envelope.put(a, "value", value);
    return .{ .object = envelope };
}

fn validateAndCompareSeed(alloc: Allocator, cfg: EnrichmentConfig, value: std.json.Value, prior: ?std.json.Value) !bool {
    var scratch = std.heap.ArenaAllocator.init(alloc);
    defer scratch.deinit();
    const a = scratch.allocator();
    const canonical = local.storage_db_document_content_hash.canonicalJsonValueAlloc;
    if (cfg.kind == .chunk) {
        try artifact_seeds.validateChunkCollection(a, value);
        return if (prior) |stored| std.mem.eql(u8, try canonical(a, stored), try canonical(a, value)) else false;
    }
    try artifact_seeds.validateArtifactEnvelope(value);
    if (value.object.get("source")) |source| if (source.object.contains("source_hash")) return error.ArtifactSeedNotAccepted;
    const inner = value.object.get("value") orelse return error.InvalidArtifactSeed;
    if (cfg.kind == .asset and cfg.producer_json.len != 0 and inner == .object and inner.object.contains("repair")) {
        const producer = try record_reader.parseFromSlice(struct { type: []const u8 = "" }, a, cfg.producer_json, .{ .ignore_unknown_fields = true });
        if (std.mem.eql(u8, producer.value.type, "document_extraction")) return error.ArtifactSeedNotAccepted;
    }
    const previous = if (prior) |envelope| if (envelope == .object) envelope.object.get("value") else null else null;
    if (cfg.kind != .embedding)
        return if (previous) |stored| std.mem.eql(u8, try canonical(a, stored), try canonical(a, inner)) else false;

    // Compare the vectors consumed by the index. Numeric spelling, chunk row
    // order and the two sparse wire encodings all admit equivalent outputs.
    switch (inner) {
        .array => |items| if (items.items.len != 0 and items.items[0] == .object) {
            const vectors = try artifact_seeds.decodeChunkVectorsAlloc(a, inner, cfg.expected_dims);
            const stored = artifact_seeds.decodeChunkVectorsAlloc(a, previous orelse return false, cfg.expected_dims) catch |err| switch (err) {
                error.OutOfMemory => return err,
                else => return false,
            };
            if (stored.len != vectors.len) return false;
            for (vectors, stored) |left, right| {
                if (left.chunk_id != right.chunk_id or left.window_index != right.window_index or !std.mem.eql(f32, left.vector, right.vector)) return false;
            }
            return true;
        } else {
            const vector = try artifact_seeds.decodeDenseVectorAlloc(a, inner, cfg.expected_dims);
            const stored = artifact_seeds.decodeDenseVectorAlloc(a, previous orelse return false, cfg.expected_dims) catch |err| switch (err) {
                error.OutOfMemory => return err,
                else => return false,
            };
            return std.mem.eql(f32, vector, stored);
        },
        .object => {
            const vector = try artifact_seeds.decodeSparseVectorAlloc(a, inner);
            const stored = artifact_seeds.decodeSparseVectorAlloc(a, previous orelse return false) catch |err| switch (err) {
                error.OutOfMemory => return err,
                else => return false,
            };
            return std.mem.eql(u32, vector.indices, stored.indices) and std.mem.eql(f32, vector.values, stored.values);
        },
        else => return error.InvalidArtifactSeed,
    }
}

fn sameTemplateText(a: Allocator, cfg: EnrichmentConfig, previous: std.json.Value, current: std.json.Value) !bool {
    const before = (sourceTextAlloc(a, cfg, previous, .empty) catch |err| switch (err) {
        error.OutOfMemory => return err,
        else => return false,
    }) orelse return false;
    const after = (sourceTextAlloc(a, cfg, current, .empty) catch |err| switch (err) {
        error.OutOfMemory => return err,
        else => return false,
    }) orelse return false;
    return std.mem.eql(u8, before, after);
}

fn templateSource(a: Allocator, document: std.json.Value) !std.json.Value {
    var record = std.json.ObjectMap.empty;
    var it = document.object.iterator();
    while (it.next()) |entry| {
        if (!isOutputField(entry.key_ptr.*)) try record.put(a, entry.key_ptr.*, entry.value_ptr.*);
    }
    return .{ .object = record };
}

/// Hex SHA-256 of the declaration and its source value, or null for an
/// externally maintained asset (bound to nothing) or an absent source.
fn inputDigestHexAlloc(a: Allocator, cfg: EnrichmentConfig, document: std.json.Value, artifacts: std.json.ObjectMap, chunks: std.json.ObjectMap) !?[]const u8 {
    if (named_enrichments.externallyMaintained(cfg)) return null;
    const canonical = local.storage_db_document_content_hash.canonicalJsonValueAlloc;
    var hash = std.crypto.hash.sha2.Sha256.init(.{});
    const definition = try std.fmt.allocPrint(a, "{s}\x00{s}\x00{s}\x00{s}\x00{s}\x00{s}\x00{d}\x00{d}\x00{d}", .{ @tagName(cfg.kind), cfg.producer_json, cfg.chunker_json, cfg.field, cfg.template, cfg.source_artifact_name, cfg.chunk_size, cfg.chunk_overlap, cfg.expected_dims });
    hashPart(&hash, "antfly-serverless-named-v1");
    hashPart(&hash, definition);
    const source: ?std.json.Value = source: {
        if (cfg.source_artifact_name.len != 0) {
            break :source artifacts.get(cfg.source_artifact_name) orelse chunks.get(cfg.source_artifact_name);
        }
        if (cfg.template.len != 0) break :source try templateSource(a, document);
        var current = document;
        var parts = std.mem.splitScalar(u8, cfg.field, '.');
        while (parts.next()) |part| {
            if (current != .object) break :source null;
            current = current.object.get(part) orelse break :source null;
        }
        break :source current;
    };
    const value = source orelse return null;
    if (value == .null) return null;
    hashPart(&hash, try canonical(a, value));
    var digest: [32]u8 = undefined;
    hash.final(&digest);
    const hex = std.fmt.bytesToHex(digest, .lower);
    return try a.dupe(u8, &hex);
}

fn hashPart(hash: *std.crypto.hash.sha2.Sha256, part: []const u8) void {
    var length: [8]u8 = undefined;
    std.mem.writeInt(u64, &length, part.len, .little);
    hash.update(&length);
    hash.update(part);
}

/// Body members that hold outputs or private state, never producer input.
pub fn isOutputField(name: []const u8) bool {
    for ([_][]const u8{ "_artifacts", "_chunks", "_enrichment", "_embeddings", "embedding", "sparse_embedding", "chunk_preview", "chunk_embeddings", "rerank_terms", "graph_edges", "media_outputs", "transcript", "transcript_spans" }) |reserved| {
        if (std.mem.eql(u8, name, reserved)) return true;
    }
    return false;
}

fn appendOutcome(alloc: Allocator, outcomes: *std.ArrayListUnmanaged(artifact_seeds.OutcomeEntry), doc_key: []const u8, name: []const u8, result: artifact_seeds.Result, via: ?artifact_seeds.Via) !void {
    const key = try alloc.dupe(u8, doc_key);
    errdefer alloc.free(key);
    const owned_name = try alloc.dupe(u8, name);
    errdefer alloc.free(owned_name);
    try outcomes.append(alloc, .{ .key = key, .name = owned_name, .outcome = result.outcome, .existing_origin = result.existing_origin, .via = via });
}

const test_indexes =
    \\{"enrichments":[
    \\  {"name":"summary_v1","kind":"asset","field":"body","content_type":"text/plain","producer":{"type":"generator","config":{"provider":"antfly","model":"g"}},"seed":{"field":"legacy.summary","format":"text","on_missing":"pending"}},
    \\  {"name":"passages","kind":"chunk","field":"body","chunk_size":64},
    \\  {"name":"notes","kind":"asset","content_type":"text/plain"}
    \\]}
;

fn expectOutcome(accepted: Accepted, name: []const u8, outcome: artifact_seeds.Outcome) !void {
    for (accepted.outcomes) |entry| if (std.mem.eql(u8, entry.name, name)) {
        try std.testing.expectEqual(outcome, entry.outcome);
        return;
    };
    return error.TestUnexpectedResult;
}

test "serverless named outputs accept seeds and keep them while their input stands" {
    const alloc = std.testing.allocator;
    var declarations = try named_enrichments.parseAlloc(alloc, test_indexes);
    defer declarations.deinit(alloc);

    // Explicit seeds, a mapping seed and an external value.
    var first = try acceptAlloc(alloc, declarations, "doc:a", null,
        \\{"body":"alpha beta","legacy":{"summary":"short"},"_artifacts":{"notes":{"value":"n"}},"_chunks":{"passages":[{"_chunk_id":0,"_content":"alpha beta"}]}}
    , .keep);
    defer first.deinit(alloc);
    try expectOutcome(first, "summary_v1", .accepted);
    try expectOutcome(first, "passages", .accepted);
    try expectOutcome(first, "notes", .accepted);
    try std.testing.expect(std.mem.indexOf(u8, first.body, "\"summary_v1\":{\"value\":\"short\"}") != null);
    try std.testing.expect(std.mem.indexOf(u8, first.body, "\"origin\":\"seeded\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, first.body, "\"origin\":\"external\"") != null);

    var asserted = try acceptAlloc(alloc, declarations, "doc:a", first.body,
        \\{"body":"alpha beta","_artifacts":{"summary_v1":{"value":"short","provenance":{"producer":"importer"}},"notes":{"value":"n","provenance":{"revision":"one"}}}}
    , .keep);
    defer asserted.deinit(alloc);
    try expectOutcome(asserted, "summary_v1", .unchanged);
    try expectOutcome(asserted, "notes", .unchanged);

    const repeated = "{\"body\":\"alpha beta\",\"precise\":1.234567890123456789,\"_chunks\":{\"passages\":[{\"_chunk_id\":0,\"_content\":\"alpha beta\"}]}}";
    var unchanged = try acceptAlloc(alloc, declarations, "doc:a", first.body, repeated, .keep);
    defer unchanged.deinit(alloc);
    try expectOutcome(unchanged, "passages", .unchanged);
    try std.testing.expect(std.mem.indexOf(u8, unchanged.body, "1.234567890123456789") != null);
    const stripped = (try sourceForTransformAlloc(alloc, unchanged.body)).?;
    defer alloc.free(stripped);
    try std.testing.expect(std.mem.indexOf(u8, stripped, "\"_chunks\"") == null);
    var rebound = try acceptAlloc(alloc, declarations, "doc:a", first.body, "{\"body\":\"changed\",\"_chunks\":{\"passages\":[{\"_chunk_id\":0,\"_content\":\"alpha beta\"}]}}", .keep);
    defer rebound.deinit(alloc);
    try expectOutcome(rebound, "passages", .accepted);

    // An unrelated edit keeps every output; a changed input drops the
    // summary so its producer regenerates it.
    var edited = try acceptAlloc(alloc, declarations, "doc:a", first.body, "{\"body\":\"alpha beta\",\"legacy\":{\"summary\":\"short\"},\"title\":\"t\"}", .keep);
    defer edited.deinit(alloc);
    try std.testing.expect(std.mem.indexOf(u8, edited.body, "\"passages\":[") != null);
    try std.testing.expect(std.mem.indexOf(u8, edited.body, "\"notes\":{\"value\":\"n\"}") != null);
    var changed = try acceptAlloc(alloc, declarations, "doc:a", edited.body, "{\"body\":\"other\"}", .keep);
    defer changed.deinit(alloc);
    try std.testing.expect(std.mem.indexOf(u8, changed.body, "\"passages\"") == null);
    try std.testing.expect(std.mem.indexOf(u8, changed.body, "\"notes\":{\"value\":\"n\"}") != null);
    // The mapping field is gone and the summary waits for its seed.
    try expectOutcome(changed, "summary_v1", .pending);
    try std.testing.expect(std.mem.indexOf(u8, changed.body, "\"pending\":true") != null);

    // A differing seed for accepted output conflicts under keep.
    var conflicting = try acceptAlloc(alloc, declarations, "doc:a", first.body, "{\"body\":\"alpha beta\",\"legacy\":{\"summary\":\"short\"},\"_chunks\":{\"passages\":[{\"_chunk_id\":0,\"_content\":\"alpha\"}]}}", .keep);
    defer conflicting.deinit(alloc);
    try expectOutcome(conflicting, "passages", .conflict);
    try std.testing.expect(std.mem.indexOf(u8, conflicting.body, "\"_content\":\"alpha beta\"") != null);

    try std.testing.expectError(error.ArtifactSeedNotAccepted, acceptAlloc(alloc, declarations, "doc:b", null,
        \\{"_artifacts":{"notes":{"value":"n","source":{"source_hash":"xxh64:1"}}}}
    , .keep));
    try std.testing.expectError(error.InvalidArtifactSeed, acceptAlloc(alloc, declarations, "doc:b", null, "{\"_chunks\":null}", .keep));

    var deleted = try acceptAlloc(alloc, declarations, "doc:b", null, "{\"_artifacts\":{\"notes\":null}}", .keep);
    defer deleted.deinit(alloc);
    try expectOutcome(deleted, "notes", .deleted);

    // Clients cannot assert acceptance records, and undeclared names fail.
    try std.testing.expectError(error.UnknownArtifactSeed, acceptAlloc(alloc, declarations, "doc:b", null, "{\"_artifacts\":{\"missing\":{\"value\":1}}}", .keep));
    try std.testing.expectError(error.UnknownArtifactSeed, acceptAlloc(alloc, declarations, "doc:b", null, "{\"_artifacts\":{\"passages\":{\"value\":1}}}", .keep));
    var forged = try acceptAlloc(alloc, declarations, "doc:b", null, "{\"body\":\"x\",\"_enrichment\":{\"named\":{\"summary_v1\":{\"origin\":\"seeded\"}}}}", .keep);
    defer forged.deinit(alloc);
    try std.testing.expect(std.mem.indexOf(u8, forged.body, "\"origin\"") == null);
}

test "serverless named outputs reject page repair only for extraction producers" {
    const a = std.testing.allocator;
    const seed = try std.json.parseFromSlice(std.json.Value, a,
        \\{"value":{"repair":{"generation":1,"source_fingerprint":"s"}}}
    , .{});
    defer seed.deinit();
    var config: EnrichmentConfig = .{ .name = "output", .kind = .asset, .field = "input", .producer_json = "{\"type\":\"document_extraction\"}" };
    try std.testing.expectError(error.ArtifactSeedNotAccepted, validateAndCompareSeed(a, config, seed.value, null));
    config.producer_json = "{\"type\":\"copy\"}";
    try std.testing.expect(!try validateAndCompareSeed(a, config, seed.value, null));
}

test "serverless named seed declarations generate template values from source fields" {
    const a = std.testing.allocator;
    var declarations = try named_enrichments.parseAlloc(a,
        \\{"enrichments":[{"kind":"asset","name":"label","template":"Title: {{title}}","content_type":"text/plain"}]}
    );
    defer declarations.deinit(a);
    const generated = try generateAlloc(a, declarations, "{\"title\":\"one\"}", .{});
    defer if (generated.body) |body| a.free(body);
    try std.testing.expectEqual(@as(usize, 1), generated.generated);
    try std.testing.expect(std.mem.indexOf(u8, generated.body.?, "Title: one") != null);

    var retained = try acceptAlloc(a, declarations, "a", generated.body, "{\"title\":\"one\",\"other\":true}", .keep);
    defer retained.deinit(a);
    try std.testing.expect(!try needsGeneration(a, declarations, retained.body));
    var counts = [_]Tally{.{}};
    try tally(a, declarations, retained.body, &counts);
    try std.testing.expectEqual(@as(u64, 1), counts[0].generated);
    var invalidated = try acceptAlloc(a, declarations, "a", retained.body, "{\"title\":\"two\",\"other\":true}", .keep);
    defer invalidated.deinit(a);
    try std.testing.expect(try needsGeneration(a, declarations, invalidated.body));
}

test "serverless named outputs generate chains in dependency order and leave unavailable producers pending" {
    const alloc = std.testing.allocator;
    var declarations = try named_enrichments.parseAlloc(alloc,
        \\{"enrichments":[
        \\  {"name":"summary_v1","kind":"asset","field":"body","content_type":"text/plain","producer":{"type":"generator","config":{"provider":"antfly","model":"g"}}},
        \\  {"name":"passages","kind":"chunk","source_artifact_name":"summary_v1","field":"text","chunk_size":8},
        \\  {"name":"passages_vec","kind":"embedding","source_artifact_name":"passages","field":"text","expected_dims":2},
        \\  {"name":"title_copy","kind":"asset","field":"title","content_type":"text/plain"}
        \\]}
    );
    defer declarations.deinit(alloc);
    const Fake = struct {
        embedded: usize = 0,
        produced: usize = 0,
        fn embed(ctx: *anyopaque, a: Allocator, _: EnrichmentConfig, texts: []const []const u8) anyerror![][]f32 {
            const self: *@This() = @ptrCast(@alignCast(ctx));
            self.embedded += texts.len;
            const out = try a.alloc([]f32, texts.len);
            for (out, texts) |*vector, text| {
                vector.* = try a.alloc(f32, 2);
                vector.*[0] = @floatFromInt(text.len);
                vector.*[1] = 1;
            }
            return out;
        }
        fn asset(ctx: *anyopaque, _: Allocator, _: EnrichmentConfig, source: []const u8, _: []const u8, _: CancellationToken) anyerror!std.json.Value {
            const self: *@This() = @ptrCast(@alignCast(ctx));
            self.produced += 1;
            return .{ .string = if (std.mem.eql(u8, source, "a long report body")) "silver submarine" else "other" };
        }
    };
    var fake = Fake{};
    const body = "{\"body\":\"a long report body\",\"title\":\"T\"}";

    // Without producers only the copy is generated; the rest stays pending.
    const bare = try generateAlloc(alloc, declarations, body, .{});
    defer if (bare.body) |bytes| alloc.free(bytes);
    try std.testing.expectEqual(@as(usize, 1), bare.generated);
    try std.testing.expectEqual(@as(usize, 1), bare.unavailable);
    try std.testing.expect(try needsGeneration(alloc, declarations, bare.body.?));

    const full = try generateAlloc(alloc, declarations, body, .{ .ctx = &fake, .embed = Fake.embed, .asset = Fake.asset });
    defer if (full.body) |bytes| alloc.free(bytes);
    try std.testing.expectEqual(@as(usize, 4), full.generated);
    try std.testing.expectEqual(@as(usize, 1), fake.produced);
    try std.testing.expectEqual(@as(usize, 2), fake.embedded);
    const out = full.body.?;
    for ([_][]const u8{ "\"summary_v1\":{\"value\":\"silver submarine\"}", "\"_content\":\"silver s\"", "\"title_copy\":{\"value\":\"T\"}", "\"origin\":\"generated\"", "\"chunk_id\":1" }) |expected| {
        if (std.mem.indexOf(u8, out, expected) == null) {
            std.debug.print("generated {s} lacks {s}\n", .{ out, expected });
            return error.TestUnexpectedResult;
        }
    }
    var bare_counts: [4]Tally = @splat(.{});
    try tally(alloc, declarations, bare.body.?, &bare_counts);
    for (declarations.configs, bare_counts) |cfg, count| {
        if (std.mem.eql(u8, cfg.name, "summary_v1")) try std.testing.expectEqual(Tally{ .pending = 1 }, count);
        if (std.mem.eql(u8, cfg.name, "title_copy")) try std.testing.expectEqual(Tally{ .generated = 1 }, count);
    }
    var full_counts: [4]Tally = @splat(.{});
    try tally(alloc, declarations, out, &full_counts);
    for (full_counts) |count| try std.testing.expectEqual(Tally{ .generated = 1 }, count);
    // Everything is accepted for its input; nothing remains to generate.
    try std.testing.expect(!try needsGeneration(alloc, declarations, out));
    const again = try generateAlloc(alloc, declarations, out, .{ .ctx = &fake, .embed = Fake.embed, .asset = Fake.asset });
    try std.testing.expectEqual(@as(usize, 0), again.generated);
    // A changed source regenerates its whole chain.
    var edited = try acceptAlloc(alloc, declarations, "doc", out, "{\"body\":\"another report body\",\"title\":\"T\"}", .keep);
    defer edited.deinit(alloc);
    try std.testing.expect(try needsGeneration(alloc, declarations, edited.body));
}

test "serverless named seed conflict decisions compare the accepted embedding vectors" {
    const alloc = std.testing.allocator;
    var declarations = try named_enrichments.parseAlloc(alloc,
        \\{"enrichments":[{"name":"terms","kind":"embedding","field":"body"},{"name":"dense","kind":"embedding","field":"body"},{"name":"parts","kind":"embedding","field":"body"}]}
    );
    defer declarations.deinit(alloc);
    var original = try acceptAlloc(alloc, declarations, "doc", null,
        \\{"body":"text","_artifacts":{"terms":{"value":{"indices":[1,7],"values":[0.5,2]}},"dense":{"value":[1,2]},"parts":{"value":[{"chunk_id":0,"vector":[1]},{"chunk_id":1,"vector":[2]}]}}}
    , .keep);
    defer original.deinit(alloc);
    var repeated = try acceptAlloc(alloc, declarations, "doc", original.body,
        \\{"body":"text","_artifacts":{"terms":{"value":{"7":2,"1":0.5}},"dense":{"value":[1.00000001,2]},"parts":{"value":[{"chunk_id":1,"vector":[2]},{"chunk_id":0,"vector":[1]}]}}}
    , .replace);
    defer repeated.deinit(alloc);
    for ([_][]const u8{ "terms", "dense", "parts" }) |name| try expectOutcome(repeated, name, .unchanged);
    var changed = try acceptAlloc(alloc, declarations, "doc", repeated.body,
        \\{"body":"text","_artifacts":{"terms":{"value":{"1":2}},"dense":{"value":[1,3]},"parts":{"value":[{"chunk_id":1,"vector":[3]}]}}}
    , .keep);
    defer changed.deinit(alloc);
    for ([_][]const u8{ "terms", "dense", "parts" }) |name| try expectOutcome(changed, name, .conflict);
}

test "serverless named outputs generate sparse vectors for sparse consumers" {
    const alloc = std.testing.allocator;
    var declarations = try named_enrichments.parseAlloc(alloc,
        \\{"enrichments":[{"name":"terms","kind":"embedding","field":"body"},{"name":"dense","kind":"embedding","field":"body"}]}
    );
    defer declarations.deinit(alloc);
    const Fake = struct {
        fn sparse(_: *anyopaque, a: Allocator, cfg: EnrichmentConfig, texts: []const []const u8) anyerror!?[]SparseVector {
            if (!std.mem.eql(u8, cfg.name, "terms")) return null;
            const out = try a.alloc(SparseVector, texts.len);
            for (out) |*vector| vector.* = .{ .indices = &.{ 3, 9 }, .values = &.{ 0.5, 0.25 } };
            return out;
        }
        fn dense(_: *anyopaque, _: Allocator, _: EnrichmentConfig, _: []const []const u8) anyerror![][]f32 {
            return error.EmbedderUnavailable;
        }
    };
    var unused: u8 = 0;
    const generated = try generateAlloc(alloc, declarations, "{\"body\":\"alpha\"}", .{ .ctx = &unused, .embed = Fake.dense, .embed_sparse = Fake.sparse });
    defer if (generated.body) |bytes| alloc.free(bytes);
    try std.testing.expectEqual(@as(usize, 1), generated.generated);
    // The dense declaration's embedder is missing: pending, not failed.
    try std.testing.expectEqual(@as(usize, 1), generated.unavailable);
    try std.testing.expect(std.mem.indexOf(u8, generated.body.?, "\"terms\":{\"value\":{\"indices\":[3,9]") != null);
}

test "serverless named outputs retry failed producers a bounded number of times" {
    const alloc = std.testing.allocator;
    var declarations = try named_enrichments.parseAlloc(alloc,
        \\{"enrichments":[
        \\  {"name":"summary","kind":"asset","field":"body","content_type":"text/plain","producer":{"type":"generator","config":{"provider":"antfly","model":"g"}}},
        \\  {"name":"copy","kind":"asset","field":"title","content_type":"text/plain"}
        \\]}
    );
    defer declarations.deinit(alloc);
    const Failing = struct {
        fn asset(_: *anyopaque, _: Allocator, _: EnrichmentConfig, _: []const u8, _: []const u8, _: CancellationToken) anyerror!std.json.Value {
            return error.ProviderUnavailable;
        }
    };
    var unused: u8 = 0;
    const producers: Producers = .{ .ctx = &unused, .asset = Failing.asset };
    var body = try alloc.dupe(u8, "{\"body\":\"report\",\"title\":\"T\"}");
    defer alloc.free(body);
    for (1..max_generation_attempts + 1) |attempt| {
        try std.testing.expect(try needsGeneration(alloc, declarations, body));
        const pass = try generateAlloc(alloc, declarations, body, producers);
        try std.testing.expectEqual(@as(usize, 1), pass.failed);
        // The copy succeeds once and is kept; only the failure is retried.
        try std.testing.expectEqual(@as(usize, if (attempt == 1) 1 else 0), pass.generated);
        alloc.free(body);
        body = pass.body.?;
        const expected = try std.fmt.allocPrint(alloc, "\"failed\":{d}", .{attempt});
        defer alloc.free(expected);
        try std.testing.expect(std.mem.indexOf(u8, body, expected) != null);
    }
    // Exhausted for this input: no longer pending, reported as failed.
    try std.testing.expect(!try needsGeneration(alloc, declarations, body));
    var counts: [2]Tally = @splat(.{});
    try tally(alloc, declarations, body, &counts);
    try std.testing.expectEqual(Tally{ .failed = 1 }, counts[0]);
    // An unrelated write keeps the attempts; a changed input starts over.
    var unrelated = try acceptAlloc(alloc, declarations, "doc", body, "{\"body\":\"report\",\"title\":\"T\",\"x\":1}", .keep);
    defer unrelated.deinit(alloc);
    try std.testing.expect(!try needsGeneration(alloc, declarations, unrelated.body));
    var changed = try acceptAlloc(alloc, declarations, "doc", body, "{\"body\":\"new report\",\"title\":\"T\"}", .keep);
    defer changed.deinit(alloc);
    try std.testing.expect(try needsGeneration(alloc, declarations, changed.body));
}
