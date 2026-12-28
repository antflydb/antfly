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

//! Ordered immutable chunk staging. Appends and retirement change private
//! rows only; selection publishes a head and inventory with the normal
//! producer receipt, source guards, provenance and replay transaction.
const std = @import("std");
const publication = @import("artifact_publication.zig");
const generations = @import("artifact_chunk_generation.zig");
const extraction = @import("artifact_extraction_generation.zig");
const chunks = @import("artifact_chunk_manifest.zig");
const catalog = @import("catalog/enrichment_catalog.zig");
const inventory = @import("artifact_inventory.zig");
const keys = @import("../internal_keys.zig");
const ids = @import("artifact_ids.zig");
const text = @import("artifact_asset_publication.zig");
const Allocator = std.mem.Allocator;

fn configFor(a: Allocator, command: publication.Command, catalogs: inventory.Catalogs) !struct { config: catalog.EnrichmentConfig, configs: []const catalog.EnrichmentConfig } {
    if (command.sources.len != 1 or command.producer_kind != .enrichment or command.producer_scope_key.len != 0 or
        command.producer_generation != command.authority_epoch or !std.mem.eql(u8, command.producer_name, command.producer_artifact_name)) return error.InvalidBatchRequest;
    const configs = try catalog.deserializeCatalog(a, catalogs.enrichments);
    const config = for (configs) |value| {
        if (value.kind == .chunk and std.mem.eql(u8, value.name, command.producer_name)) break value;
    } else return error.EnrichmentSourceChanged;
    if ((config.neighbor_context_json.len != 0 or config.context_sources_json.len != 0)) return error.OnlineMergeArtifactTailsUnsupported;
    if (config.source_artifact_name.len != 0) {
        const upstream = for (configs) |value| {
            if (value.kind == .asset and std.mem.eql(u8, value.name, config.source_artifact_name)) break value;
        } else return error.InvalidBatchRequest;
        const producer = try @import("enrichment/asset_producer.zig").parseProducerConfig(a, upstream.producer_json);
        if (!@import("enrichment/asset_producer.zig").supportsScalarTextProjection(producer.type, upstream.content_type)) return error.OnlineMergeArtifactTailsUnsupported;
    }
    return .{ .config = config, .configs = configs };
}
fn planFor(a: Allocator, command: publication.Command) !generations.Plan {
    const page = command.chunk_generation orelse return error.InvalidBatchRequest;
    const spec = generations.Spec.decode(&page.spec) catch return error.InvalidBatchRequest;
    if (command.mode != .prune_chunks and (!std.meta.eql(spec.authority, publication.Authority{ .namespace = command.namespace, .epoch = command.authority_epoch, .catalog_digest = command.catalog_digest }) or
        !std.mem.eql(u8, &spec.input_digest, &command.inputDigest()))) return error.InvalidBatchRequest;
    const scope = try chunks.keyAlloc(a, command.sources[0].document_key, command.producer_artifact_name);
    defer a.free(scope);
    return generations.Plan.init(a, scope, spec);
}
fn requireRow(a: Allocator, command: publication.Command, config: catalog.EnrichmentConfig, effect: publication.Mutation, ordinal: u32) !bool {
    if (effect.family != .document_artifact or effect.source_index != 0 or effect.value == null or !command.sources[0].exists) return error.InvalidBatchRequest;
    const expected = try keys.chunkArtifactKeyAlloc(a, command.sources[0].document_key, config.name, ordinal);
    if (!std.mem.eql(u8, effect.key, expected)) return error.InvalidBatchRequest;
    const parsed = std.json.parseFromSlice(std.json.Value, a, effect.value.?, .{}) catch |err| {
        if (err == error.OutOfMemory) return err;
        return error.InvalidBatchRequest;
    };
    if (parsed.value != .object) return error.InvalidBatchRequest;
    const object = parsed.value.object;
    for ([_][]const u8{ "_parent_doc_key", "_artifact_name", "_source_field" }, [_][]const u8{ command.sources[0].document_key, config.name, config.source_field }) |field, value| {
        const found = object.get(field) orelse return error.InvalidBatchRequest;
        if (found != .string or !std.mem.eql(u8, found.string, value)) return error.InvalidBatchRequest;
    }
    const id = object.get("_chunk_id") orelse return error.InvalidBatchRequest;
    if (id != .integer or id.integer != ordinal) return error.InvalidBatchRequest;
    const mime = object.get("_mime_type") orelse return error.InvalidBatchRequest;
    if (mime != .string or mime.string.len == 0) return error.InvalidBatchRequest;
    const is_text = std.mem.eql(u8, mime.string, "text/plain");
    const payload = object.get(config.source_field) orelse (if (is_text) null else object.get("_data")) orelse return error.InvalidBatchRequest;
    if (payload != .string) return error.InvalidBatchRequest;
    return is_text;
}
fn requireUpstream(a: Allocator, command: publication.Command, config: catalog.EnrichmentConfig, count: u32) !void {
    const scope = try chunks.keyAlloc(a, command.sources[0].document_key, config.name);
    try text.requireUpstream(a, command, config, .{ .family = .document_artifact, .key = scope, .value = if (count != 0) "present" else null, .source_index = 0 }, false);
}

pub fn extractionConfig(scratch: Allocator, command: publication.Command, catalogs: inventory.Catalogs) !catalog.EnrichmentConfig {
    return namedExtractionConfig(scratch, command.producer_name, catalogs);
}

pub fn namedExtractionConfig(scratch: Allocator, name: []const u8, catalogs: inventory.Catalogs) !catalog.EnrichmentConfig {
    const configs = try catalog.deserializeCatalog(scratch, catalogs.enrichments);
    const config = for (configs) |value| {
        if (value.kind == .asset and std.mem.eql(u8, value.name, name)) break value;
    } else return error.EnrichmentSourceChanged;
    const producer = try @import("enrichment/asset_producer.zig").parseProducerConfig(scratch, config.producer_json);
    if (producer.type != .document_extraction or config.neighbor_context_json.len != 0 or
        config.context_sources_json.len != 0 or config.source_artifact_name.len != 0) return error.OnlineMergeArtifactTailsUnsupported;
    return config;
}

// Prune has no mutation keys to identify the family. Match the digest of
// the canonical scope so a chunk producer with the same name stays isolated.
const NamedRetirement = struct {
    plan: extraction.Plan,
    page: ?extraction.PreparedRetirement = null,

    fn deinit(self: *NamedRetirement) void {
        if (self.page) |*page| page.deinit();
        self.plan.deinit();
    }

    fn prepare(a: Allocator, txn: anytype, command: publication.Command, catalogs: inventory.Catalogs) !?NamedRetirement {
        if (command.sources.len != 1) return error.InvalidBatchRequest;
        const spec = generations.Spec.decode(&command.chunk_generation.?.spec) catch return error.InvalidBatchRequest;
        var arena = std.heap.ArenaAllocator.init(a);
        defer arena.deinit();
        const scratch = arena.allocator();
        const scope = try @import("artifact_generation_scope.zig").extractionKeyAlloc(scratch, command.sources[0].document_key, command.producer_name);
        var digest: publication.Digest = undefined;
        std.crypto.hash.sha2.Sha256.hash(scope, &digest, .{});
        if (!std.mem.eql(u8, &digest, &spec.scope_digest)) return null;
        _ = try extractionConfig(scratch, command, catalogs);
        var result: NamedRetirement = .{ .plan = try extraction.Plan.init(a, scope, spec) };
        errdefer result.deinit();
        var state = result.plan.core.load(txn) catch |err| if (err == error.NotFound) return error.EnrichmentSourceChanged else return err;
        const claimed = command.chunk_generation.?.retired_through.?;
        if (claimed > state.progress.count) return error.InvalidBatchRequest;
        if (claimed > state.retired_through) return error.ArtifactPublicationPending;
        state.retiring = true;
        if (claimed == state.retired_through)
            result.page = try extraction.PreparedRetirement.init(a, txn, &result.plan, .{ .namespace = command.namespace, .epoch = command.authority_epoch, .catalog_digest = command.catalog_digest }, state, 128);
        return result;
    }

    fn stage(self: *NamedRetirement, a: Allocator, txn: anytype, command: publication.Command, authority: publication.Authority) !void {
        // Recheck the replacement's accepted proof inside the write transaction.
        // The core also refuses to collect the currently selected generation.
        var accepted = try @import("artifact_producer_provenance.zig").AcceptedDirectory(@TypeOf(txn)).open(a, txn, authority, command.sources[0].document_key, command.producer_name);
        defer accepted.deinit();
        const Guard = struct {
            pub fn validate(_: @This(), _: @TypeOf(txn)) !void {}
        };
        _ = try self.plan.core.retire(txn, authority, Guard{});
        if (self.page) |*page| _ = try page.stage(&self.plan, txn);
    }
};

// Validate each immutable entry before admitting its digest to the
// checkpoint. Selection then needs only the complete directory and head
// guards, without reparsing an entire document under the writer lock.
fn requireExtractionEntry(a: Allocator, raw: []const u8, document: []const u8, producer: []const u8, unit: ?[]const u8, count: u32) !void {
    if (unit) |id| {
        var decoded = @import("enrichment/document_unit_payload.zig").decodeAlloc(a, raw, .{ .document = document, .producer = producer, .unit = id }) catch |err| switch (err) {
            error.InvalidDocumentExtractionManifest => return error.InvalidBatchRequest,
            else => return err,
        };
        decoded.deinit();
        return;
    }
    const Header = struct {
        _parent_doc_key: []const u8,
        _artifact_name: []const u8,
        artifact_type: []const u8,
        manifest_version: u32,
        generation: u64,
        unit_count: u32,
        merge_plan: struct { from_generation: u64, to_generation: u64, status: []const u8 },
    };
    const parsed = std.json.parseFromSlice(Header, a, raw, .{ .ignore_unknown_fields = true }) catch |err| switch (err) {
        error.OutOfMemory => return err,
        else => return error.InvalidBatchRequest,
    };
    defer parsed.deinit();
    const h = parsed.value;
    if (!std.mem.eql(u8, h._parent_doc_key, document) or !std.mem.eql(u8, h._artifact_name, producer) or
        !std.mem.eql(u8, h.artifact_type, "document_units") or h.manifest_version != 2 or
        count == 0 or h.unit_count != count - 1 or h.generation == 0 or
        h.merge_plan.to_generation != h.generation or h.merge_plan.from_generation != h.generation - 1 or
        (!std.mem.eql(u8, h.merge_plan.status, "converged") and !std.mem.eql(u8, h.merge_plan.status, "failed"))) return error.InvalidBatchRequest;
}

// Named generations share the source, catalog and sealing checks with
// chunks. An append writes only private rows. It cannot install a head.
pub fn retainedAppendBytes(command: publication.Command) !u64 {
    if (command.mode != .append_chunks) return 0;
    var bytes: u64 = 0;
    for (command.mutations) |item| {
        const len = extraction.RetainedUnit.size(item.value orelse continue) orelse continue;
        if (!keys.isDocumentUnitArtifactRecordKey(item.key)) continue;
        bytes = try std.math.add(u64, bytes, len);
        if (len <= 48 or bytes > (if (command.mutations.len == 1) publication.max_payload_bytes else @as(usize, 64 * 1024))) return error.InvalidBatchRequest;
    }
    return bytes;
}

const NamedPage = struct {
    plan: extraction.Plan,
    append: extraction.PreparedAppend,

    fn deinit(self: *NamedPage) void {
        self.append.deinit();
        self.plan.deinit();
    }

    fn stage(self: *NamedPage, txn: anytype) !void {
        if (self.append.core.previous.progress.count == 0) _ = try self.plan.begin(txn);
        _ = try self.append.stage(&self.plan, txn);
    }

    fn prepare(a: Allocator, txn: anytype, command: publication.Command, catalogs: inventory.Catalogs) !NamedPage {
        if (command.mode != .append_chunks or command.sources.len != 1 or command.mutations.len == 0) return error.InvalidBatchRequest;
        const source = command.sources[0];
        if (!source.exists) return error.InvalidBatchRequest;
        const page = command.chunk_generation orelse return error.InvalidBatchRequest;
        const spec = generations.Spec.decode(&page.spec) catch return error.InvalidBatchRequest;
        if (!std.meta.eql(spec.authority, publication.Authority{ .namespace = command.namespace, .epoch = command.authority_epoch, .catalog_digest = command.catalog_digest }) or
            !std.mem.eql(u8, &spec.input_digest, &command.inputDigest())) return error.InvalidBatchRequest;
        var arena = std.heap.ArenaAllocator.init(a);
        defer arena.deinit();
        const scratch = arena.allocator();
        const config = try extractionConfig(scratch, command, catalogs);
        const scope = try @import("artifact_generation_scope.zig").extractionKeyAlloc(scratch, source.document_key, config.name);
        var plan = try extraction.Plan.init(a, scope, spec);
        errdefer plan.deinit();
        const previous = page.previous orelse return error.InvalidBatchRequest;
        const entries = try scratch.alloc(extraction.Entry, command.mutations.len);
        const retained = try retainedAppendBytes(command) != 0;
        if (retained and (command.mutation_preconditions.len != 2 or
            !try @import("artifact_catalog_activation.zig").repairFenced(txn, spec.authority))) return error.EnrichmentSourceChanged;
        var selected = if (retained) try extraction.View(@TypeOf(txn.*)).open(a, txn, scope) else null;
        defer if (selected) |*view| view.deinit();
        for (command.mutations, entries, 0..) |effect, *entry, offset| {
            if (effect.source_index != 0 or effect.family != .document_artifact) return error.InvalidBatchRequest;
            const ref = (try ids.decodeArtifactRefAlloc(scratch, effect.key)) orelse return error.InvalidBatchRequest;
            if (ref.kind != .asset or ref.chunk_id != null or !std.mem.eql(u8, ref.document_id, source.document_key) or
                !std.mem.eql(u8, ref.name, config.name)) return error.InvalidBatchRequest;
            // Require one root at ordinal zero across all pages, including
            // retries. No subsequent page may introduce another manifest.
            if ((previous.count == 0 and offset == 0) != (ref.unit_id == null)) return error.InvalidBatchRequest;
            const canonical = if (ref.unit_id) |id| try keys.documentUnitArtifactKeyAlloc(scratch, source.document_key, config.name, id) else try keys.artifactNamedPrefixAlloc(scratch, source.document_key, "asset", config.name);
            if (!std.mem.eql(u8, canonical, effect.key)) return error.InvalidBatchRequest;
            const name = if (ref.unit_id) |id| try extraction.unitNameAlloc(scratch, id) else "root";
            const wire = effect.value orelse return error.InvalidBatchRequest;
            entry.* = if (retained and ref.unit_id != null) blk: {
                const value = if (extraction.RetainedUnit.fromPhysical(wire))
                    txn.get(canonical) catch |err| if (err == error.NotFound) return error.EnrichmentSourceChanged else return err
                else if (selected) |*view|
                    (try view.get(a, name)) orelse return error.EnrichmentSourceChanged
                else
                    return error.EnrichmentSourceChanged;
                break :blk try extraction.RetainedUnit.resolve(wire, name, value);
            } else .{ .name = name, .value = wire };
            try requireExtractionEntry(a, entry.value, source.document_key, config.name, ref.unit_id, spec.output.count);
        }
        const append = try extraction.PreparedAppend.init(a, &plan, .{ .spec = spec, .progress = previous }, entries);
        return .{ .plan = plan, .append = append };
    }
};

pub const Control = struct {
    command: publication.Command,
    page: union(enum) { chunks: ChunkPage, named: NamedPage, named_retirement: NamedRetirement },

    pub fn deinit(self: *Control) void {
        switch (self.page) {
            inline else => |*page| page.deinit(),
        }
    }

    pub fn stage(self: *Control, a: Allocator, txn: anytype) !void {
        const authority = try validateStage(a, txn, self.command);
        switch (self.page) {
            .chunks => |*page| try page.stage(a, txn, self.command, authority),
            .named => |*page| try page.stage(txn),
            .named_retirement => |*page| try page.stage(a, txn, self.command, authority),
        }
    }
};

const ChunkPage = struct {
    arena: std.heap.ArenaAllocator,
    plan: generations.Plan,
    append: ?generations.PreparedAppend = null,
    retirement: ?generations.PreparedRetirement = null,
    fn deinit(self: *ChunkPage) void {
        if (self.append) |*value| value.deinit();
        if (self.retirement) |*value| value.deinit();
        self.plan.deinit();
        self.arena.deinit();
    }
    fn stage(self: *ChunkPage, a: Allocator, txn: anytype, command: publication.Command, authority: publication.Authority) !void {
        if (command.mode == .append_chunks and self.append == null) {
            _ = try self.plan.begin(txn);
        } else if (self.append) |*append| {
            if (append.previous.progress.count == 0) _ = try self.plan.begin(txn);
            _ = try append.stage(&self.plan, txn);
        } else {
            // Only a currently accepted replacement authorizes collecting its
            // abandoned/previous private generations. The selected head is
            // checked again by both retirement operations.
            var proof = try @import("artifact_chunk_publication.zig").readAcceptedRoot(a, txn, command.sources[0].document_key, command.producer_name);
            defer proof.deinit();
            const Guard = struct {
                pub fn validate(_: @This(), _: @TypeOf(txn)) !void {}
            };
            _ = try self.plan.retire(txn, authority, Guard{});
            if (self.retirement) |*retirement| _ = try retirement.stage(&self.plan, txn);
        }
    }
};

fn validateStage(a: Allocator, txn: anytype, command: publication.Command) !publication.Authority {
    try publication.validateSources(a, txn, command.namespace, command.sources);
    try publication.validateArtifactSources(a, txn, command.namespace, command.sources, command.artifact_sources);
    try publication.validateArtifactSources(a, txn, command.namespace, command.sources, command.mutation_preconditions);
    const authority = (try publication.authority(txn)) orelse return error.ArtifactCatalogDrift;
    if (authority.epoch != command.authority_epoch or !std.mem.eql(u8, &authority.catalog_digest, &command.catalog_digest)) return error.ArtifactCatalogDrift;
    // Collecting unselected private rows cannot change a sealed logical
    // source cut. Appends still obey the producer admission fence.
    if (command.mode != .prune_chunks) {
        if (try @import("artifact_producer_obligations.zig").loadMetadata(txn)) |obligations| if (obligations.sealed_attempt != null) return error.RetainedEffectsFenceMismatch;
    }
    return authority;
}

pub fn prepareControl(a: Allocator, txn: anytype, command: publication.Command, catalogs: inventory.Catalogs) !Control {
    try command.validate(a);
    if (command.mode != .append_chunks and command.mode != .prune_chunks) return error.InvalidBatchRequest;
    if (command.mode == .prune_chunks) {
        if (try NamedRetirement.prepare(a, txn, command, catalogs)) |retirement|
            return .{ .command = command, .page = .{ .named_retirement = retirement } };
    }
    if (command.mode == .append_chunks and command.mutations.len != 0 and
        (keys.isAssetArtifactKey(command.mutations[0].key) or keys.isDocumentUnitArtifactRecordKey(command.mutations[0].key)))
        return .{ .command = command, .page = .{ .named = try NamedPage.prepare(a, txn, command, catalogs) } };
    var arena = std.heap.ArenaAllocator.init(a);
    errdefer arena.deinit();
    const scratch = arena.allocator();
    const configured = try configFor(scratch, command, catalogs);
    var plan = try planFor(a, command);
    errdefer plan.deinit();
    try requireUpstream(scratch, command, configured.config, if (command.mode == .prune_chunks) 0 else plan.spec.output.count);
    var result: ChunkPage = .{ .arena = arena, .plan = plan };
    if (command.mode == .append_chunks) {
        const previous = command.chunk_generation.?.previous.?;
        const payloads = try scratch.alloc([]const u8, command.mutations.len);
        var row_arena = std.heap.ArenaAllocator.init(a);
        defer row_arena.deinit();
        for (command.mutations, payloads, 0..) |effect, *payload, i| {
            if (!row_arena.reset(.retain_capacity)) return error.OutOfMemory;
            _ = try requireRow(row_arena.allocator(), command, configured.config, effect, std.math.add(u32, previous.count, @intCast(i)) catch return error.InvalidBatchRequest);
            payload.* = effect.value.?;
        }
        if (payloads.len == 0) {
            if (plan.spec.output.count != 0 or !std.meta.eql(previous, chunks.Builder.init().finish())) return error.InvalidBatchRequest;
        } else result.append = try generations.PreparedAppend.init(a, &plan, .{ .spec = plan.spec, .progress = previous }, payloads);
    } else {
        var state = plan.load(txn) catch |err| if (err == error.NotFound) return error.EnrichmentSourceChanged else return err;
        const claimed = command.chunk_generation.?.retired_through.?;
        if (claimed > state.progress.count) return error.InvalidBatchRequest;
        if (claimed > state.retired_through) return error.ArtifactPublicationPending;
        state.retiring = true;
        if (claimed == state.retired_through) result.retirement = try generations.PreparedRetirement.init(a, &plan, .{ .namespace = command.namespace, .epoch = command.authority_epoch, .catalog_digest = command.catalog_digest }, state, 128);
    }
    result.arena = arena;
    return .{ .command = command, .page = .{ .chunks = result } };
}

fn extractionSelection(command: publication.Command) bool {
    return command.mode == .publish and command.mutations.len == 2 and
        (keys.isAssetArtifactKey(command.mutations[0].key) or keys.isAssetArtifactKey(command.mutations[1].key));
}

/// An initial directory and its public manifest become visible atomically.
/// A replacement needs the previous state's retention and repair guards.
fn prepareExtractionSelection(a: Allocator, command: publication.Command, catalogs: inventory.Catalogs) !publication.PreparedEffects {
    const omitted = command.omitsExtraction();
    const retiring_request = omitted and command.mutation_preconditions.len == 3;
    if (command.sources.len != 1 or (!command.sources[0].exists and !omitted) or
        (!retiring_request and command.mutation_preconditions.len != 2) or command.mutations.len != 2) return error.InvalidBatchRequest;
    var arena = std.heap.ArenaAllocator.init(a);
    errdefer arena.deinit();
    const owned = arena.allocator();
    const config = try extractionConfig(owned, command, catalogs);
    const document = command.sources[0].document_key;
    const scope = try @import("artifact_generation_scope.zig").extractionKeyAlloc(owned, document, config.name);
    const spec = generations.Spec.decode(&(command.chunk_generation orelse return error.InvalidBatchRequest).spec) catch return error.InvalidBatchRequest;
    const authority = command.planAuthority();
    const renewal = !std.meta.eql(spec.authority, authority);
    if (renewal and (spec.authority.epoch >= authority.epoch or !std.mem.eql(u8, &spec.authority.namespace, &authority.namespace))) return error.InvalidBatchRequest;
    if (!std.mem.eql(u8, &spec.input_digest, &command.inputDigest())) return error.InvalidBatchRequest;
    var plan = try extraction.Plan.init(a, scope, spec);
    defer plan.deinit();
    const root = try keys.artifactNamedPrefixAlloc(owned, document, "asset", config.name);
    const head = try owned.dupe(u8, plan.core.head_key);
    if (omitted and (renewal or !std.meta.eql(spec.output, chunks.Builder.init().finish()) or
        !std.mem.eql(u8, command.mutations[0].key, root))) return error.InvalidBatchRequest;
    var generation: u64 = 0;
    var sequence: u64 = 0;
    for (command.mutations) |effect| {
        if (effect.source_index != 0 or effect.family != .document_artifact) return error.InvalidBatchRequest;
        if (omitted and std.mem.eql(u8, effect.key, root)) continue;
        const raw = effect.value orelse return error.InvalidBatchRequest;
        if (std.mem.eql(u8, effect.key, root)) {
            try requireExtractionEntry(a, raw, document, config.name, null, spec.output.count);
            const snapshot = @import("enrichment/document_extraction_completion.zig").snapshot(a, raw) catch |err| switch (err) {
                error.OutOfMemory => return err,
                else => return error.InvalidBatchRequest,
            };
            if (snapshot.state == .pending or (renewal and !snapshot.complete())) return error.InvalidBatchRequest;
            generation = snapshot.generation;
            sequence = snapshot.reprocess_sequence;
        } else if (!std.mem.eql(u8, effect.key, head) or !std.mem.eql(u8, raw, &spec.encode())) return error.InvalidBatchRequest;
    }
    const intent = @import("artifact_reprocess_intent.zig");
    const receipt_key = try intent.receiptKeyAlloc(owned, document, config.name);
    if (command.artifact_sources.len != 1 or !std.mem.eql(u8, command.artifact_sources[0].key, receipt_key) or
        (command.artifact_sources[0].content_digest != null) != (sequence != 0)) return error.InvalidBatchRequest;
    for (command.mutation_preconditions) |guard| {
        if (retiring_request and std.mem.eql(u8, guard.key, receipt_key)) {
            if (guard.content_digest == null or !std.meta.eql(guard.input_position, command.artifact_sources[0].input_position))
                return error.InvalidBatchRequest;
            continue;
        }
        if (std.mem.eql(u8, guard.key, root)) {
            if (generation > 1 and guard.content_digest == null) return error.EnrichmentSourceChanged;
        } else if (!std.mem.eql(u8, guard.key, head)) return error.InvalidBatchRequest;
        // A delete can leave just a private head. A synchronous extraction
        // can instead have a public root with physical units and no head.
        // Authenticate either transition against the captured pair below.
    }
    const fence: @import("artifact_chunk_publication.zig").Fence = .{
        .key = root,
        .member_count = 0,
        .next_count = spec.output.count,
        .generation_state_key = try owned.dupe(u8, plan.core.state_key),
        .generation_spec = spec,
        .extraction_directory = .{
            .progress = try owned.dupe(u8, plan.progress),
            .intent = try intent.keyAlloc(owned, document, config.name),
            .receipt = receipt_key,
            .sequence = sequence,
            .renewal = if (renewal) authority else null,
            .generation = generation,
            .config = config.producer_json,
            .repair = try @import("artifact_seed_chunks.zig").repairKeyAlloc(owned, document, config.name),
        },
    };
    const changed = try owned.dupe([]const u8, &.{ root, head });
    var targets: std.ArrayList(TextTarget) = .empty;
    _ = try collectTextConsumers(owned, config, catalogs, &targets);
    return .{
        .arena = arena,
        .batch = .{ .changed_artifact_keys = changed },
        .chunk_fence = fence,
        .target_hints = &.{ .enrichment, .graph, .resolution },
        .extraction_text = if (targets.items.len == 0) null else .{ .targets = targets.items },
    };
}

pub fn prepareSelection(a: Allocator, command: publication.Command, catalogs: inventory.Catalogs) !publication.PreparedEffects {
    try command.validate(a);
    if (command.mode != .publish or command.mutations.len != 2) return error.InvalidBatchRequest;
    if (extractionSelection(command)) return prepareExtractionSelection(a, command, catalogs);
    var arena = std.heap.ArenaAllocator.init(a);
    errdefer arena.deinit();
    const owned = arena.allocator();
    const configured = try configFor(owned, command, catalogs);
    var plan = try planFor(a, command);
    defer plan.deinit();
    const scope = try chunks.keyAlloc(owned, command.sources[0].document_key, command.producer_name);
    var head = false;
    var manifest = false;
    for (command.mutations) |effect| {
        if (effect.family != .document_artifact or effect.source_index != 0 or effect.value == null) return error.InvalidBatchRequest;
        if (std.mem.eql(u8, effect.key, scope) and std.mem.eql(u8, effect.value.?, &plan.spec.output.encode())) {
            manifest = true;
        } else if (std.mem.eql(u8, effect.key, plan.head_key) and std.mem.eql(u8, effect.value.?, &plan.spec.encode())) {
            head = true;
        } else return error.InvalidBatchRequest;
    }
    if (!head or !manifest) return error.InvalidBatchRequest;
    for ([_][]const u8{ scope, plan.head_key }) |key| {
        const guarded = for (command.mutation_preconditions) |condition| {
            if (condition.source_index == 0 and std.mem.eql(u8, condition.key, key)) break true;
        } else false;
        if (!guarded) return error.InvalidBatchRequest;
    }
    try requireUpstream(owned, command, configured.config, plan.spec.output.count);
    var prepared = try text.prepareTextEffects(&arena, command, catalogs, configured.config, configured.configs, &.{}, &.{}, true);
    prepared.chunk_fence = .{ .key = scope, .member_count = 0, .next_count = plan.spec.output.count, .generation_state_key = try owned.dupe(u8, plan.state_key), .generation_spec = plan.spec };
    prepared.batch.changed_artifact_keys = try owned.dupe([]const u8, &.{ scope, try owned.dupe(u8, plan.head_key) });
    prepared.arena = arena;
    return prepared;
}

/// Chunk projections materialize all rows. An extraction directory
/// visits one page at a time and pays only for live allocations.
fn chunkProjectionBytes(a: Allocator, txn: anytype, command: publication.Command, catalogs: inventory.Catalogs) !u64 {
    var scratch = std.heap.ArenaAllocator.init(a);
    defer scratch.deinit();
    const configured = try configFor(scratch.allocator(), command, catalogs);
    if (!try hasTextConsumer(scratch.allocator(), configured.config, catalogs)) return 0;
    var plan = try planFor(a, command);
    defer plan.deinit();
    const state = plan.load(txn) catch |err| if (err == error.NotFound) return error.ArtifactPublicationPending else return err;
    if (state.retiring or !std.meta.eql(state.progress, plan.spec.output)) return error.ArtifactPublicationPending;
    const scope = try chunks.keyAlloc(scratch.allocator(), command.sources[0].document_key, configured.config.name);
    const previous = try chunks.Manifest.decode(try txn.get(scope));
    const payload = std.math.mul(u64, plan.spec.output.payload_bytes, 8) catch return error.ResourceBudgetExceeded;
    const members = std.math.mul(u64, @max(previous.count, plan.spec.output.count), 4096) catch return error.ResourceBudgetExceeded;
    return std.math.add(u64, payload, members) catch return error.ResourceBudgetExceeded;
}

/// Storage snapshots must never invoke cache reclaimers. Keep the owner
/// stable until the last retained projection and replay bytes are freed.
pub const ProjectionBudget = union(enum) {
    none,
    chunks: resources.Reservation,
    directory: resources.BudgetedAllocator,

    const resources = @import("../resource_manager.zig");

    pub fn init(a: Allocator, manager: *resources.ResourceManager, txn: anytype, command: publication.Command, catalogs: inventory.Catalogs) !@This() {
        if (extractionSelection(command)) return .{ .directory = resources.BudgetedAllocator.init(manager, .shard_transition_working_set, a, 1) };
        const bytes = try chunkProjectionBytes(a, txn, command, catalogs);
        if (bytes == 0) return .none;
        return .{ .chunks = try manager.reserveWithoutReclaim(.shard_transition_working_set, bytes) };
    }

    pub fn allocator(self: *@This(), fallback: Allocator) Allocator {
        return if (self.* == .directory) self.directory.allocator() else fallback;
    }

    pub fn failure(self: *const @This(), err: anyerror) anyerror {
        if (err == error.OutOfMemory and self.* == .directory and self.directory.denied()) return error.ResourceBudgetExceeded;
        return err;
    }

    pub fn deinit(self: *@This()) void {
        switch (self.*) {
            .none => {},
            .chunks => |*reservation| reservation.release(),
            .directory => |*budget| budget.deinit(),
        }
    }
};

const TextTarget = @import("derived/derived_types.zig").DerivedTargetRef;

fn hasTextConsumer(a: Allocator, config: catalog.EnrichmentConfig, catalogs: inventory.Catalogs) !bool {
    return collectTextConsumers(a, config, catalogs, null);
}

fn collectTextConsumers(a: Allocator, config: catalog.EnrichmentConfig, catalogs: inventory.Catalogs, targets: ?*std.ArrayList(TextTarget)) !bool {
    const manager = @import("catalog/index_manager.zig");
    const indexes = if (catalogs.indexes.len == 0) &.{} else try manager.deserializeCatalog(a, catalogs.indexes);
    const include_default = config.kind == .chunk and (config.full_text_index or try @import("../../chunking/types.zig").parseHasFullTextIndexFromSlice(a, config.chunker_json));
    var found = false;
    for (indexes) |index| {
        if (index.kind != .full_text) continue;
        const consumer = try manager.TextArtifactConsumer.init(a, index.config_json);
        defer consumer.deinit(a);
        if (!consumer.consumes(config.name, include_default)) continue;
        const list = targets orelse return true;
        try list.append(a, .{ .kind = .full_text, .index_name = index.name });
        found = true;
    }
    return found;
}
// A replacement leaves physical children to the generation-bound unit
// census. It can retire removed units only under the same producer catalog
// and only for ranges still owned by this document's shard.
/// Bind only local chunk producers to the accepted root. Adding a consumer
/// (for example a vector index) changes the catalog epoch without changing
/// the set of child scopes that the unit census can reconcile.
pub fn localChunkDigest(a: Allocator, producer: []const u8, catalogs: inventory.Catalogs) !?[64]u8 {
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const owned = arena.allocator();
    const configs = try catalog.deserializeCatalog(owned, catalogs.enrichments);
    var children: std.ArrayList(catalog.EnrichmentConfig) = .empty;
    for (configs) |config| {
        if (config.kind != .chunk or !std.mem.eql(u8, config.source_artifact_name, producer)) continue;
        if (config.neighbor_context_json.len != 0 or config.context_sources_json.len != 0) return null;
        try children.append(owned, config);
    }
    if (children.items.len == 0) return null;
    var digest: [32]u8 = undefined;
    std.crypto.hash.Blake3.hash(try catalog.serializeCatalog(owned, children.items), &digest, .{});
    return std.fmt.bytesToHex(digest, .lower);
}

const PriorManifest = struct {
    local_chunk_digest: ?[]const u8 = null,
    generation: u64,
    unit_count: u32,
    chunk_count: u32,
    reprocess_sequence: u64 = 0,
    child_ranges: []const struct {
        range_kind: []const u8,
        child_count: u64,
        placement: []const u8,
        owner_group_id: ?u64 = null,
        route_status: ?[]const u8 = null,
    } = &.{},

    fn requireLocalChildren(self: PriorManifest, a: Allocator, producer: []const u8, catalogs: inventory.Catalogs, previous: publication.Authority, next: publication.Authority) !void {
        if (self.chunk_count == 0) return;
        if (!std.mem.eql(u8, &previous.namespace, &next.namespace)) return error.ArtifactCoverageBaselinePending;
        const digest = (try localChunkDigest(a, producer, catalogs)) orelse return error.ArtifactCoverageBaselinePending;
        if (!std.meta.eql(previous, next)) {
            if (previous.epoch >= next.epoch or
                !std.mem.eql(u8, self.local_chunk_digest orelse return error.ArtifactCoverageBaselinePending, &digest))
                return error.ArtifactCoverageBaselinePending;
        }
        var count: u64 = 0;
        for (self.child_ranges) |range| {
            if (!std.mem.eql(u8, range.placement, "parent") or (range.owner_group_id orelse 0) != 0 or
                !std.mem.eql(u8, range.route_status orelse "", "local_committed")) return error.ArtifactCoverageBaselinePending;
            if (std.mem.eql(u8, range.range_kind, "chunk")) count +|= range.child_count;
        }
        if (count != self.chunk_count) return error.ArtifactCoverageBaselinePending;
    }
};

// Only the same selected head under the same index catalog permits a
// delta. Upgrades, navigation reconstruction and new consumers replay all
// current units. This hint never participates in publication acceptance.
fn queuedPriorText(a: Allocator, txn: anytype, document: []const u8, producer: []const u8, prior: generations.Spec, next: generations.Spec) !bool {
    if (!std.meta.eql(prior.authority, next.authority)) return false;
    const summary = try keys.documentUnitNavigationSummaryKeyAlloc(a, document, producer);
    defer a.free(summary);
    const raw = txn.get(summary) catch |err| if (err == error.NotFound) return false else return err;
    const parsed = std.json.parseFromSlice(struct { text_head: []const u8 = "" }, a, raw, .{ .ignore_unknown_fields = true }) catch |err| switch (err) {
        error.OutOfMemory => return err,
        else => return false,
    };
    defer parsed.deinit();
    return std.mem.eql(u8, parsed.value.text_head, &std.fmt.bytesToHex(prior.id(), .lower));
}

/// Read only the old ordinal directory. The common stable-order path has
/// no membership table. If names move, index the new suffix once so a
/// renamed or retired unit cannot leave a posting behind, and a reordered
/// unit cannot be simultaneously deleted and upserted.
fn bindUnitReplay(a: Allocator, prepared: *publication.PreparedEffects, previous: ?*const extraction.View(@import("../docstore.zig").DocStore.Txn), document: []const u8, producer: []const u8, current: [][]const u8, digests: ?[]const publication.Digest) !void {
    const replay = &prepared.extraction_text.?;
    // Unit keys are text documents, never new primary enrichment inputs.
    prepared.target_hints = &.{ .full_text, .graph, .resolution };
    replay.changed = current;
    const prior = previous orelse return;
    const owned = prepared.extractionAllocator(a);
    const offset = keys.documentUnitIdOffset(document, "asset", producer);
    var cursor = try prior.openCursor(a, 1);
    defer cursor.deinit();
    var removed: std.ArrayList([]const u8) = .empty;
    var suffix: std.StringHashMapUnmanaged(void) = .empty;
    defer suffix.deinit(a);
    var encoded: std.ArrayList(u8) = .empty;
    defer encoded.deinit(a);
    var kept: usize = 0;
    var i: usize = 0;
    while (try cursor.next()) |old| : (i += 1) {
        if (old.name.len < 2 or old.name[0] != 1) return error.ArtifactCatalogCorrupt;
        const id = old.name[1..];
        const same = i < current.len and keys.componentEquals(current[i], offset, id);
        if (!same) {
            if (suffix.count() == 0 and i < current.len) {
                try suffix.ensureTotalCapacity(a, @intCast(current.len - i));
                for (current[i..]) |key| suffix.putAssumeCapacity(key[offset..], {});
            }
            encoded.clearRetainingCapacity();
            try keys.appendEncodedComponent(&encoded, a, id);
            if (!suffix.contains(encoded.items)) {
                try removed.append(owned, try keys.documentUnitArtifactKeyAlloc(owned, document, producer, id));
            }
        }
        if (i >= current.len) continue;
        if (same and digests != null and std.mem.eql(u8, &old.digest, &digests.?[i])) continue;
        current[kept] = current[i];
        kept += 1;
    }
    if (i < current.len) {
        @memmove(current[kept..][0 .. current.len - i], current[i..]);
        kept += current.len - i;
    }
    replay.changed = current[0..kept];
    prepared.batch.deleted_keys = removed.items;
}

const PhysicalUnits = struct {
    keys_in_order: []const []const u8,

    /// A pre-ordered seed has an atomic inventory with physical units.
    /// Never let a damaged inventory alias another producer's documents.
    fn load(a: Allocator, txn: anytype, root: []const u8, document: []const u8, producer: []const u8, count: u32) !PhysicalUnits {
        if (count == 0) return .{ .keys_in_order = &.{} };
        const state = try keys.assetStateKeyAlloc(a, document, producer);
        const raw = txn.get(state) catch |err| if (err == error.NotFound) return error.EnrichmentSourceChanged else return err;
        const parsed = std.json.parseFromSliceLeaky(struct { unit_keys: []const []const u8 }, a, raw, .{ .ignore_unknown_fields = true, .allocate = .alloc_always }) catch |err| switch (err) {
            error.OutOfMemory => return err,
            else => return error.InvalidDocumentExtractionState,
        };
        if (parsed.unit_keys.len != count) return error.InvalidDocumentExtractionState;
        for (parsed.unit_keys) |key| try @import("execution_resources.zig").DocumentExtractionPreviousState.checkUnitKey(root, key, key);
        return .{ .keys_in_order = parsed.unit_keys };
    }

    fn requireIdentical(self: @This(), a: Allocator, txn: anytype, plan: *const extraction.Plan, document: []const u8, producer: []const u8) !void {
        if (self.keys_in_order.len != plan.core.spec.output.count - 1) return error.InvalidBatchRequest;
        const offset = keys.documentUnitIdOffset(document, "asset", producer);
        var pages = extraction.UnitReader.init(a, txn);
        defer pages.deinit();
        for (self.keys_in_order, 1..) |key, i| {
            const page = try pages.nextPage();
            const descriptor = try plan.unitDescriptorAt(page.alloc, page.scope, @intCast(i));
            if (!keys.componentEquals(key, offset, descriptor.name[1..])) return error.InvalidBatchRequest;
            const raw = page.scope.get(key) catch |err| if (err == error.NotFound) return error.EnrichmentSourceChanged else return err;
            const digest = try extraction.entryDigest(.{ .name = descriptor.name, .value = raw });
            if (!std.mem.eql(u8, &descriptor.digest, &digest)) return error.EnrichmentSourceChanged;
        }
    }

    fn retiredKeys(self: @This(), a: Allocator, owned: Allocator, current: []const []const u8, retired: []const []const u8) ![]const []const u8 {
        var names: std.StringHashMapUnmanaged(void) = .empty;
        defer names.deinit(a);
        try names.ensureTotalCapacity(a, @intCast(current.len));
        for (current) |key| names.putAssumeCapacity(key, {});
        var deleted: std.ArrayList([]const u8) = .empty;
        try deleted.appendSlice(owned, retired);
        for (retired) |key| try names.put(a, key, {});
        for (self.keys_in_order) |key| if (!names.contains(key)) {
            try deleted.append(owned, key);
        };
        return deleted.items;
    }
};

/// A selected zero-row directory proves absence to downstream jobs.
/// It has no staging phase. Prepare retirement against the old directory
/// and create the new state and clock only in the guarded writer.
fn bindOmission(a: Allocator, txn: anytype, command: publication.Command, catalogs: inventory.Catalogs, prepared: *publication.PreparedEffects, scope: []const u8) !void {
    const fence = prepared.chunk_fence.?;
    const spec = fence.generation_spec.?;
    if (!try @import("artifact_catalog_activation.zig").repairFenced(txn, spec.authority)) return error.EnrichmentSourceChanged;
    const document = command.sources[0].document_key;
    const producer = command.producer_name;
    const owned = prepared.extractionAllocator(a);
    const empty = try owned.create(extraction.Plan);
    empty.* = try extraction.Plan.init(a, scope, spec);
    errdefer empty.deinit();
    var prior = try extraction.View(@TypeOf(txn.*)).open(a, txn, scope);
    defer if (prior) |*view| view.deinit();
    const old_root = txn.get(fence.key) catch |err| if (err == error.NotFound) null else return err;
    var unit_count: u32 = 0;
    var physical: ?PhysicalUnits = null;
    if (old_root) |raw| {
        const header = try std.json.parseFromSlice(PriorManifest, a, raw, .{ .ignore_unknown_fields = true });
        defer header.deinit();
        unit_count = header.value.unit_count;
        const selected = if (prior) |*view| view.plan.core.spec.output.count > 0 and try view.matchesRoot(a, raw) else false;
        if (selected and prior.?.plan.core.spec.output.count - 1 != unit_count) return error.ArtifactCatalogCorrupt;
        if (!selected and prepared.extraction_text != null) {
            physical = .{ .keys_in_order = try extraction.physicalUnitKeysAlloc(owned, txn, document, producer) };
        }
        try header.value.requireLocalChildren(a, producer, catalogs, if (selected) prior.?.plan.core.spec.authority else spec.authority, spec.authority);
    }
    if (prepared.extraction_text != null) {
        try bindUnitReplay(a, prepared, if (prior) |*view| view else null, document, producer, &.{}, null);
        if (physical) |rows| prepared.batch.deleted_keys = try rows.retiredKeys(a, owned, &.{}, prepared.batch.deleted_keys);
    }
    // Seeds and page corrections belong to the primary input. Even a
    // delete of a missing seed advances its input revision, which would
    // invalidate the proof and every sibling immediately. Only retire
    // generated state and the guarded request. The primary mutation owns
    // seed lifetime and the records carry their source and recipe binding.
    const directory = fence.extraction_directory.?;
    var deletes: std.ArrayList([]const u8) = .empty;
    try deletes.appendSlice(owned, &.{
        try keys.assetStateKeyAlloc(owned, document, producer),
        try keys.documentUnitNavigationSummaryKeyAlloc(owned, document, producer),
        directory.intent,
        directory.receipt,
    });
    const blocks = @import("../hierarchy_navigation.zig").blockCount(unit_count);
    try deletes.ensureUnusedCapacity(owned, blocks);
    for (0..blocks) |ordinal| deletes.appendAssumeCapacity(try keys.documentUnitNavigationBlockKeyAlloc(owned, document, producer, @intCast(ordinal)));
    prepared.extraction_deletes = deletes.items;
    prepared.empty_extraction = empty;
}

pub fn bindSelection(a: Allocator, txn: anytype, command: publication.Command, catalogs: inventory.Catalogs, prepared: *publication.PreparedEffects) !void {
    if (prepared.chunk_fence) |fence| if (fence.extraction_directory) |directory| {
        try publication.validateArtifactSources(a, txn, command.namespace, command.sources, command.mutation_preconditions);
        const scope = try @import("artifact_generation_scope.zig").extractionKeyAlloc(a, command.sources[0].document_key, command.producer_name);
        defer a.free(scope);
        if (command.omitsExtraction()) return bindOmission(a, txn, command, catalogs, prepared, scope);
        var plan = try extraction.Plan.init(a, scope, fence.generation_spec.?);
        defer plan.deinit();
        // The queue can deliver selection before its last append. Until
        // progress authenticates the entire directory, missing ordinals
        // mean pending publication and must never halt ordered apply.
        const proposed_root = for (command.mutations) |effect| {
            if (std.mem.eql(u8, effect.key, fence.key)) break effect.value orelse return error.InvalidBatchRequest;
        } else return error.InvalidBatchRequest;
        try plan.requireStagedRoot(a, txn, proposed_root);
        const header = std.json.parseFromSlice(struct {
            source_fingerprint: []const u8,
            local_chunk_digest: ?[]const u8 = null,
            merge_plan: struct { status: []const u8 },
        }, a, proposed_root, .{ .ignore_unknown_fields = true }) catch |err| switch (err) {
            error.OutOfMemory => return err,
            else => return error.InvalidBatchRequest,
        };
        defer header.deinit();
        if (header.value.local_chunk_digest) |claimed| {
            const actual = (try localChunkDigest(a, command.producer_name, catalogs)) orelse return error.InvalidBatchRequest;
            if (!std.mem.eql(u8, claimed, &actual)) return error.InvalidBatchRequest;
        }
        if (directory.renewal != null) {
            // A new proof may certify only the already selected, sealed
            // directory. Authenticate both public values against the same
            // snapshot. Their revision guards are checked again at commit.
            const prior = txn.get(fence.key) catch |err| if (err == error.NotFound) return error.EnrichmentSourceChanged else return err;
            const head = txn.get(plan.core.head_key) catch |err| if (err == error.NotFound) return error.EnrichmentSourceChanged else return err;
            if (!std.mem.eql(u8, prior, proposed_root) or !std.mem.eql(u8, head, &plan.core.spec.encode())) return error.EnrichmentSourceChanged;
            prepared.chunk_fence.?.extraction_directory.?.prior_sequence = directory.sequence;
            try prepared.chunk_fence.?.requireCurrent(txn);
            if (prepared.extraction_text != null) {
                // New consumers need logical keys. Navigation, payloads
                // and child receipts are already durable and unchanged.
                const view: extraction.View(@TypeOf(txn.*)) = .{ .txn = txn, .plan = plan };
                const owned = prepared.extractionAllocator(a);
                var cursor = try view.openCursor(a, 1);
                defer cursor.deinit();
                const units = try owned.alloc([]const u8, plan.core.spec.output.count - 1);
                for (units) |*key| {
                    const row = try cursor.next() orelse return error.ArtifactCatalogCorrupt;
                    if (row.name.len < 2 or row.name[0] != 1) return error.ArtifactCatalogCorrupt;
                    key.* = try keys.documentUnitArtifactKeyAlloc(owned, command.sources[0].document_key, command.producer_name, row.name[1..]);
                }
                try bindUnitReplay(a, prepared, null, command.sources[0].document_key, command.producer_name, units, null);
            }
            return;
        }
        const failed = std.mem.eql(u8, header.value.merge_plan.status, "failed");
        var prior_units: u32 = 0;
        var previous: ?extraction.View(@TypeOf(txn.*)) = null;
        defer if (previous) |*view| view.deinit();
        var physical: ?PhysicalUnits = null;
        var selected_prior = false;
        const prior_root = txn.get(fence.key) catch |err| if (err == error.NotFound) null else return err;
        const adopting = if (prior_root) |raw| std.mem.eql(u8, raw, proposed_root) else false;
        if (directory.generation == 1 and !adopting) {
            if (prior_root != null) return error.EnrichmentSourceChanged;
            const old_head = txn.get(plan.core.head_key) catch |err| if (err == error.NotFound) null else return err;
            if (old_head) |bytes| {
                const old = generations.Spec.decode(bytes) catch return error.ArtifactCatalogCorrupt;
                if (!std.mem.eql(u8, &old.scope_digest, &plan.core.spec.scope_digest)) return error.ArtifactCatalogCorrupt;
                if (std.mem.eql(u8, &old.input_digest, &plan.core.spec.input_digest)) return error.EnrichmentSourceChanged;
            }
        } else {
            const prior = prior_root orelse return error.EnrichmentSourceChanged;
            const prior_header = try std.json.parseFromSlice(PriorManifest, a, prior, .{ .ignore_unknown_fields = true });
            defer prior_header.deinit();
            const prior_generation = if (adopting) directory.generation else directory.generation - 1;
            if (prior_header.value.generation != prior_generation) return error.EnrichmentSourceChanged;
            previous = try extraction.View(@TypeOf(txn.*)).open(a, txn, scope);
            const authority = plan.core.spec.authority;
            if (previous) |*view| selected_prior = try view.matchesRoot(a, prior);
            if ((adopting or !selected_prior) and !try @import("artifact_catalog_activation.zig").repairFenced(txn, authority)) return error.EnrichmentSourceChanged;
            if (!selected_prior and previous != null) {
                // A replacement accepted before the ordered seed fence left
                // the old head in place. Its names still need tombstones,
                // but its bodies cannot authenticate the new public seed.
                const records = @import("artifact_seed_chunks.zig");
                const key = try records.extractionKeyAlloc(a, command.sources[0].document_key, command.producer_name);
                defer a.free(key);
                const marker = txn.get(key) catch |err| if (err == error.NotFound) null else return err;
                if (!try records.protectsExtraction(a, prior, marker)) return error.EnrichmentSourceChanged;
            }
            if (adopting and (failed or directory.sequence != 0)) return error.EnrichmentSourceChanged;
            prior_units = prior_header.value.unit_count;
            prepared.chunk_fence.?.extraction_directory.?.prior_sequence = prior_header.value.reprocess_sequence;
            if (selected_prior) {
                const view = &previous.?;
                if (view.plan.core.spec.output.count -| 1 != prior_units) return error.ArtifactCatalogCorrupt;
                // A renewed proof can change neither payloads nor ordering.
                if (adopting and !std.meta.eql(view.plan.core.spec.output, plan.core.spec.output)) return error.EnrichmentSourceChanged;
                if (!adopting) try prior_header.value.requireLocalChildren(a, command.producer_name, catalogs, view.plan.core.spec.authority, authority);
            } else {
                const doc = command.sources[0].document_key;
                const owned = prepared.extractionAllocator(a);
                if (adopting or failed) {
                    const prior_inventory = try PhysicalUnits.load(owned, txn, fence.key, doc, command.producer_name, prior_units);
                    try prior_inventory.requireIdentical(a, txn, &plan, doc, command.producer_name);
                } else if (prepared.extraction_text != null) {
                    // A partial seed deletes the old sidecar. Membership
                    // alone suffices for the next generation's tombstones.
                    physical = .{ .keys_in_order = try extraction.physicalUnitKeysAlloc(owned, txn, doc, command.producer_name) };
                }
                if (!adopting) try prior_header.value.requireLocalChildren(a, command.producer_name, catalogs, authority, authority);
            }
            if (failed and selected_prior) {
                // Failure cannot modify previously searchable children.
                if (prior_units != plan.core.spec.output.count - 1) return error.InvalidBatchRequest;
                var pages = extraction.UnitReader.init(a, txn);
                defer pages.deinit();
                for (1..plan.core.spec.output.count) |ordinal| {
                    const page = try pages.nextPage();
                    const before = try previous.?.plan.unitDescriptorAt(page.alloc, page.scope, @intCast(ordinal));
                    const after = try plan.unitDescriptorAt(page.alloc, page.scope, @intCast(ordinal));
                    if (!std.mem.eql(u8, before.name, after.name) or !std.mem.eql(u8, &before.digest, &after.digest))
                        return error.InvalidBatchRequest;
                }
            }
        }
        try prepared.chunk_fence.?.requireCurrent(txn);
        if (failed) {
            if (directory.generation == 1 and plan.core.spec.output.count != 1) return error.InvalidBatchRequest;
        } else {
            // Unit reads switch atomically with the head. The unit census
            // discovers retired child scopes independently of the new set.
            // Physical navigation blocks need explicit removal on shrink.
            const navigation = @import("../hierarchy_navigation.zig");
            const old_blocks = navigation.blockCount(prior_units);
            const new_blocks = navigation.blockCount(plan.core.spec.output.count - 1);
            const owned = prepared.extractionAllocator(a);
            const obsolete = try owned.alloc([]const u8, old_blocks -| new_blocks);
            for (obsolete, 0..) |*key, offset| {
                key.* = try keys.documentUnitNavigationBlockKeyAlloc(owned, command.sources[0].document_key, command.producer_name, new_blocks + @as(u32, @intCast(offset)));
            }
            prepared.extraction_deletes = obsolete;
            const document = command.sources[0].document_key;
            const producer = command.producer_name;
            const publish_text = prepared.extraction_text != null;
            const compare = publish_text and selected_prior and try queuedPriorText(a, txn, document, producer, previous.?.plan.core.spec, plan.core.spec);
            const digests = if (compare) try a.alloc(publication.Digest, plan.core.spec.output.count - 1) else null;
            defer if (digests) |values| a.free(values);
            const text_head = if (publish_text) std.fmt.bytesToHex(plan.core.spec.id(), .lower) else undefined;
            const projection = try @import("enrichment/enrichment_runtime.zig").orderedExtractionProjection(owned, a, txn, &plan, document, producer, directory.generation, header.value.source_fingerprint, if (publish_text) &text_head else null, digests, adopting);
            // The seed's sidecar can also own chunk receipts. Preserve it
            // on a proof-only transition, including a catalog renewal.
            prepared.extraction_projection = projection.writes;
            if (publish_text) {
                try bindUnitReplay(a, prepared, if (previous) |*view| view else null, document, producer, projection.unit_keys, digests);
                if (physical) |prior| prepared.batch.deleted_keys = try prior.retiredKeys(a, owned, projection.unit_keys, prepared.batch.deleted_keys);
            }
        }
        return;
    };
    var scratch = std.heap.ArenaAllocator.init(a);
    defer scratch.deinit();
    const configured = try configFor(scratch.allocator(), command, catalogs);
    if (!try hasTextConsumer(scratch.allocator(), configured.config, catalogs)) return;
    var plan = try planFor(a, command);
    defer plan.deinit();
    const state = plan.load(txn) catch |err| if (err == error.NotFound) return error.ArtifactPublicationPending else return err;
    if (state.retiring or !std.meta.eql(state.progress, plan.spec.output)) return error.ArtifactPublicationPending;
    const scope = prepared.chunk_fence.?.key;
    const previous = try chunks.Manifest.decode(try txn.get(scope));
    const count = @max(previous.count, plan.spec.output.count);
    const owned = prepared.arena.allocator();
    if (plan.spec.output.payload_bytes > publication.max_payload_bytes or count > publication.max_payload_bytes / @sizeOf(publication.Mutation)) return error.ResourceBudgetExceeded;
    const effects = try owned.alloc(publication.Mutation, count);
    const is_text = try owned.alloc(bool, count);
    for (effects, is_text, 0..) |*effect, *text_member, ordinal| {
        const key = try keys.chunkArtifactKeyAlloc(owned, command.sources[0].document_key, configured.config.name, @intCast(ordinal));
        var payload: ?[]const u8 = null;
        if (ordinal < plan.spec.output.count) {
            const physical = try scratch.allocator().alloc(u8, plan.row_prefix.len + 4);
            @memcpy(physical[0..plan.row_prefix.len], plan.row_prefix);
            std.mem.writeInt(u32, physical[plan.row_prefix.len..][0..4], @intCast(ordinal), .big);
            payload = try owned.dupe(u8, try txn.get(physical));
        }
        effect.* = .{ .family = .document_artifact, .key = key, .value = payload, .source_index = 0 };
        text_member.* = if (payload != null) try requireRow(scratch.allocator(), command, configured.config, effect.*, @intCast(ordinal)) else false;
    }
    var projection = try text.prepareTextEffects(&prepared.arena, command, catalogs, configured.config, configured.configs, effects, is_text, true);
    projection.chunk_fence = prepared.chunk_fence;
    prepared.* = projection;
}

test "model aware media staged chunk commands own bounded preparation through allocation failures and binary transport" {
    const a = std.testing.allocator;
    const encoded_catalog = try catalog.serializeCatalog(a, &.{.{ .name = "chunks", .kind = .chunk, .source_field = "body", .chunk_size = 8 }});
    defer a.free(encoded_catalog);
    const catalogs: inventory.Catalogs = .{ .indexes = "", .enrichments = encoded_catalog, .resolvers = "" };
    const scope = try chunks.keyAlloc(a, "doc", "chunks");
    defer a.free(scope);
    var rows = try chunks.PreparedRows.init(a, "doc", "chunks", "body", &.{.{ .chunk_id = 0, .text = @constCast("hello") }});
    defer rows.deinit();
    const sources = [_]publication.Source{.{ .document_key = "doc", .timestamp = 1, .content_digest = @splat(3), .input_position = null }};
    var command: publication.Command = .{ .mode = .append_chunks, .producer_kind = .enrichment, .namespace = @splat(1), .authority_epoch = 1, .catalog_digest = catalogs.digest(), .producer_name = "chunks", .producer_artifact_name = "chunks", .producer_generation = 1, .sources = &sources, .mutations = rows.mutations, .publication_digest = @splat(0) };
    const spec = try generations.Spec.init(.{ .namespace = command.namespace, .epoch = 1, .catalog_digest = command.catalog_digest }, scope, command.inputDigest(), rows.manifest.?, 1);
    command.chunk_generation = .{ .spec = spec.encode(), .previous = chunks.Builder.init().finish() };
    command.publication_digest = command.digest();
    const Check = struct {
        fn run(alloc: Allocator, value: publication.Command, configs: inventory.Catalogs) !void {
            const NoRead = struct {
                pub fn get(_: *@This(), _: []const u8) anyerror![]const u8 {
                    return error.UnexpectedRead;
                }
            };
            var read: NoRead = .{};
            var prepared = try prepareControl(alloc, &read, value, configs);
            defer prepared.deinit();
        }
    };
    // Arena consolidation may make a particular allocation index disappear
    // with a different backing alignment. Exercise every bounded failure slot
    // while checking both error propagation and complete rollback.
    for (0..128) |fail_index| {
        var failing = std.testing.FailingAllocator.init(a, .{ .fail_index = fail_index });
        Check.run(failing.allocator(), command, catalogs) catch |err| {
            try std.testing.expectEqual(error.OutOfMemory, err);
            try std.testing.expectEqual(failing.allocated_bytes, failing.freed_bytes);
            continue;
        };
        try std.testing.expect(!failing.has_induced_failure);
        try std.testing.expectEqual(failing.allocated_bytes, failing.freed_bytes);
    }
    const codec = @import("artifact_publication_transport_codec.zig");
    const bytes = try codec.encodeAlloc(a, command);
    defer a.free(bytes);
    var decoded = try codec.decodeBorrowed(a, bytes);
    defer decoded.deinit();
    try std.testing.expectEqualDeep(command, decoded.command);
    try std.testing.expect(!codec.controlAdmissionHint(bytes));
    const raw = try std.json.Stringify.valueAlloc(a, command, .{});
    defer a.free(raw);
    var parsed = try std.json.parseFromSlice(publication.Command, a, raw, .{});
    defer parsed.deinit();
    try std.testing.expectEqualDeep(command, parsed.value);
    var forged = command;
    forged.sources = &.{.{ .document_key = "doc", .timestamp = 2, .content_digest = @splat(4), .input_position = null }};
    forged.publication_digest = forged.digest();
    try std.testing.expectError(error.InvalidBatchRequest, Check.run(a, forged, catalogs));
}

test "ordered artifact inventory staged extraction binds page order, producer and source for content aware OCR" {
    const a = std.testing.allocator;
    const encoded_catalog = try catalog.serializeCatalog(a, &.{.{ .name = "units", .kind = .asset, .source_field = "url", .producer_json = "{\"type\":\"document_extraction\"}" }});
    defer a.free(encoded_catalog);
    const scope = try @import("artifact_generation_scope.zig").extractionKeyAlloc(a, "doc", "units");
    defer a.free(scope);
    const root = try keys.artifactNamedPrefixAlloc(a, "doc", "asset", "units");
    defer a.free(root);
    const unit = try keys.documentUnitArtifactKeyAlloc(a, "doc", "units", "A\x00B");
    defer a.free(unit);
    const other = try keys.documentUnitArtifactKeyAlloc(a, "doc", "other", "A\x00B");
    defer a.free(other);
    const manifest =
        \\{"_parent_doc_key":"doc","_artifact_name":"units","artifact_type":"document_units","manifest_version":2,"source_fingerprint":"source","generation":1,"route_type":"text","unit_count":1,"chunk_count":0,"merge_plan":{"from_generation":0,"to_generation":1,"status":"converged"}}
    ;
    const page: @import("enrichment/document_extraction.zig").Unit = .{ .unit_id = @constCast("A\x00B"), .unit_type = @constCast("page"), .text = @constCast("hello"), .method = @constCast("text") };
    const fingerprint = try @import("enrichment/document_unit_fingerprint.zig").fingerprintAlloc(a, page);
    defer a.free(fingerprint);
    const payload = try @import("enrichment/document_unit_payload.zig").encodeAlloc(a, "doc", "units", page, fingerprint, "source", "text/plain", .{ .range_id = "units-0" });
    defer a.free(payload);
    try std.testing.expectError(error.InvalidBatchRequest, requireExtractionEntry(a, manifest, "other", "units", null, 2));
    try std.testing.expectError(error.InvalidBatchRequest, requireExtractionEntry(a, manifest, "doc", "units", null, 1));
    try std.testing.expectError(error.InvalidBatchRequest, requireExtractionEntry(a, payload, "doc", "units", "wrong", 2));
    var effects = [_]publication.Mutation{
        .{ .family = .document_artifact, .source_index = 0, .key = root, .value = manifest },
        .{ .family = .document_artifact, .source_index = 0, .key = unit, .value = payload },
    };
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try std.fmt.allocPrint(a, ".zig-cache/tmp/{s}/private-extraction", .{tmp.sub_path});
    defer a.free(path);
    var db = try @import("antfly_source_root").antfly_sources.physical_db.DB.open(a, path, .{ .primary_backend = .{ .lsm = .{} }, .start_index_workers = false, .start_optional_runtimes = false });
    defer db.close();
    try db.setSchemaJson(a, "{}");
    try db.addEnrichment(.{ .name = "units", .kind = .asset, .field = "url", .producer_json = "{\"type\":\"document_extraction\"}" });
    try db.addIndex(.{ .name = "pages", .kind = .full_text, .config_json = "{\"sources\":[{\"artifact\":\"units\"}]}" });
    try db.addIndex(.{ .name = "base", .kind = .full_text, .config_json = "{}" });
    var selection_catalogs = blk: {
        var read = try db.core.store.beginReadTxn();
        defer read.abort();
        break :blk try inventory.copyCatalogs(a, &read);
    };
    defer selection_catalogs.deinit(a);
    const catalogs: inventory.Catalogs = .{ .indexes = selection_catalogs.indexes, .enrichments = encoded_catalog, .resolvers = "" };
    {
        var bind = try db.core.store.beginWriteTxn();
        errdefer bind.abort();
        try @import("../source_authority.zig").bind(&bind, .native, @splat(1));
        try bind.commit();
    }
    var txn = try db.core.store.beginWriteTxn();
    var txn_open = true;
    defer if (txn_open) txn.abort();
    const primary = try keys.documentKeyAlloc(a, "doc");
    defer a.free(primary);
    const timestamp = try keys.ttlKeyAlloc(a, "doc");
    defer a.free(timestamp);
    const version = try @import("../ttl.zig").encodeTimestampAlloc(a, 1, 1);
    defer a.free(version);
    try txn.put(primary, "source");
    try txn.put(timestamp, version);
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const sources = [_]publication.Source{try publication.capturePrimarySource(arena.allocator(), &txn, @splat(1), "doc")};
    var command: publication.Command = .{ .mode = .append_chunks, .producer_kind = .enrichment, .namespace = @splat(1), .authority_epoch = 1, .catalog_digest = catalogs.digest(), .producer_name = "units", .producer_artifact_name = "units", .producer_generation = 1, .sources = &sources, .mutations = &effects, .publication_digest = @splat(0) };
    const receipt_key = try @import("artifact_reprocess_intent.zig").receiptKeyAlloc(a, "doc", "units");
    defer a.free(receipt_key);
    command.artifact_sources = &.{.{ .key = receipt_key, .source_index = 0, .content_digest = null, .input_position = null }};
    var output = chunks.Builder.init();
    const start = output.finish();
    const first = try extraction.encodeEntry(a, .{ .name = "root", .value = manifest });
    defer a.free(first);
    try output.append(0, first);
    const after_root = output.finish();
    const second = try extraction.encodeEntry(a, .{ .name = "\x01A\x00B", .value = payload });
    defer a.free(second);
    try output.append(1, second);
    const spec = try generations.Spec.init(.{ .namespace = command.namespace, .epoch = 1, .catalog_digest = command.catalog_digest }, scope, command.inputDigest(), output.finish(), 1);
    command.chunk_generation = .{ .spec = spec.encode(), .previous = start };
    const Check = struct {
        fn run(alloc: Allocator, input: publication.Command, configs: inventory.Catalogs) !void {
            var value = input;
            value.publication_digest = value.digest();
            const NoRead = struct {
                pub fn get(_: *@This(), _: []const u8) anyerror![]const u8 {
                    return error.UnexpectedRead;
                }
            };
            var read: NoRead = .{};
            var prepared = try prepareControl(alloc, &read, value, configs);
            defer prepared.deinit();
            try std.testing.expectEqualDeep(prepared.page.named.plan.core.spec.output, prepared.page.named.append.core.next.progress);
        }
    };
    var activation = command;
    activation.mode = .activate;
    try publication.stageAuthority(&txn, activation);
    var later = command;
    later.mutations = effects[1..];
    later.chunk_generation.?.previous = after_root;
    later.publication_digest = later.digest();
    var continuation = try prepareControl(a, &txn, later, catalogs);
    defer continuation.deinit();
    try std.testing.expectError(error.EnrichmentSourceChanged, continuation.stage(a, &txn));
    later.chunk_generation.?.previous.?.payload_bytes = spec.output.payload_bytes + 1;
    try std.testing.expectError(error.InvalidBatchRequest, Check.run(a, later, catalogs));
    command.publication_digest = command.digest();
    var prepared = try prepareControl(a, &txn, command, catalogs);
    defer prepared.deinit();
    const staged = &prepared.page.named.plan;
    try std.testing.expectError(error.ArtifactPublicationPending, staged.requireStagedRoot(a, &txn, manifest));
    try prepared.stage(a, &txn);
    try prepared.stage(a, &txn);
    try staged.requireStagedRoot(a, &txn, manifest);
    try std.testing.expectError(error.InvalidBatchRequest, staged.requireStagedRoot(a, &txn, "substituted"));
    try std.testing.expectEqualDeep(output.finish(), (try prepared.page.named.plan.core.load(&txn)).progress);
    try std.testing.expectError(error.NotFound, txn.get(prepared.page.named.plan.core.head_key));
    try std.testing.expectError(error.NotFound, txn.get(root));
    try std.testing.expectError(error.NotFound, txn.get(unit));
    var select = command;
    select.mode = .publish;
    select.chunk_generation = .{ .spec = spec.encode() };
    const head = staged.core.head_key;
    const encoded = spec.encode();
    select.mutations = &.{ effects[0], .{ .key = head, .value = &encoded, .family = .document_artifact, .source_index = 0 } };
    var guards = [_]publication.ArtifactSource{
        .{ .key = root, .source_index = 0, .content_digest = null, .input_position = null },
        .{ .key = head, .source_index = 0, .content_digest = null, .input_position = null },
    };
    if (std.mem.order(u8, root, head) == .gt) std.mem.swap(publication.ArtifactSource, &guards[0], &guards[1]);
    select.mutation_preconditions = &guards;
    select.publication_digest = select.digest();
    {
        var manager = @import("../resource_manager.zig").ResourceManager.init(.{ .memory_budget = .{ .hard_limit_bytes = 100 } });
        defer manager.deinit(a);
        {
            var budget = try ProjectionBudget.init(a, &manager, &txn, select, catalogs);
            defer budget.deinit();
            var held = try prepareSelection(a, select, catalogs);
            defer held.deinit();
            try std.testing.expectEqual(error.OutOfMemory, budget.failure(error.OutOfMemory));
            try std.testing.expectError(error.OutOfMemory, bindSelection(budget.allocator(a), &txn, select, catalogs, &held));
            try std.testing.expectEqual(error.ResourceBudgetExceeded, budget.failure(error.OutOfMemory));
        }
        try std.testing.expectEqual(0, manager.sliceStats(.shard_transition_working_set).used_bytes);
        try std.testing.expectError(error.NotFound, txn.get(head));
    }
    var selection = try prepareSelection(a, select, catalogs);
    defer selection.deinit();
    try bindSelection(a, &txn, select, catalogs, &selection);
    try std.testing.expectEqual(@as(usize, 3), selection.extraction_projection.len);
    const journal = @import("derived/change_journal.zig");
    try std.testing.expect(std.mem.indexOfScalar(journal.TargetHint, selection.target_hints.?, .full_text) != null);
    try std.testing.expect(std.mem.indexOfScalar(journal.TargetHint, selection.target_hints.?, .enrichment) == null);
    for ([_]bool{ false, true }) |apply_inline| {
        const payload_bytes = try selection.encodeExtractionReplay(a, apply_inline);
        defer a.free(payload_bytes);
        var decoded = try journal.decodeRecord(a, payload_bytes);
        defer decoded.deinit();
        try std.testing.expectEqual(1, decoded.record.changed_doc_keys.len);
        try std.testing.expectEqualStrings(unit, decoded.record.changed_doc_keys[0]);
        try std.testing.expectEqual(0, decoded.record.deleted_doc_keys.len);
        try std.testing.expectEqual(2, decoded.record.changed_artifact_keys.len);
        try std.testing.expect(std.mem.indexOf(u8, payload_bytes, "hello") == null);
        try std.testing.expectEqual(@intFromBool(apply_inline), selection.batch.documents.len);
        if (apply_inline) {
            const doc = selection.batch.documents[0];
            try std.testing.expect(doc.cleaned_value == null);
            try std.testing.expectEqual(1, doc.textPosition());
            try std.testing.expectEqual(1, doc.targets.len);
            try std.testing.expectEqualStrings("pages", doc.targets[0].index_name);
        }
    }
    try std.testing.expect(std.mem.indexOf(u8, selection.extraction_projection[2].value, "document_extraction_state_v1") != null);
    const fence = selection.chunk_fence.?;
    try fence.requireCurrent(&txn);
    const directory = fence.extraction_directory.?;
    for ([_][]const u8{ directory.intent, directory.receipt, directory.repair }) |control| {
        try txn.put(control, "newer");
        try std.testing.expectError(error.EnrichmentSourceChanged, fence.requireCurrent(&txn));
        try txn.delete(control);
    }
    try txn.put(directory.progress, &start.encode());
    try std.testing.expectError(error.ArtifactCatalogCorrupt, fence.requireCurrent(&txn));
    try txn.put(directory.progress, &spec.output.encode());
    try fence.requireCurrent(&txn);
    try std.testing.expectError(error.NotFound, txn.get(head));
    {
        const old = try generations.Spec.init(spec.authority, scope, @splat(7), spec.output, 8);
        try txn.put(head, &old.encode());
        var recreate = select;
        var retained_guards = guards;
        for (&retained_guards) |*guard| {
            if (std.mem.eql(u8, guard.key, head)) guard.content_digest = try publication.guardDigest(head, &old.encode());
        }
        recreate.mutation_preconditions = &retained_guards;
        recreate.publication_digest = recreate.digest();
        var recreated = try prepareSelection(a, recreate, catalogs);
        defer recreated.deinit();
        try bindSelection(a, &txn, recreate, catalogs, &recreated);
        try txn.put(head, &encoded);
        try std.testing.expectError(error.EnrichmentSourceChanged, bindSelection(a, &txn, recreate, catalogs, &recreated));
        for (&retained_guards) |*guard| {
            if (std.mem.eql(u8, guard.key, head)) guard.content_digest = try publication.guardDigest(head, &encoded);
        }
        recreate.publication_digest = recreate.digest();
        try std.testing.expectError(error.EnrichmentSourceChanged, bindSelection(a, &txn, recreate, catalogs, &recreated));
        try txn.delete(head);
    }
    var prune = command;
    prune.mode = .prune_chunks;
    prune.mutations = &.{};
    prune.chunk_generation = .{ .spec = spec.encode(), .retired_through = 0 };
    prune.publication_digest = prune.digest();
    var retirement = try prepareControl(a, &txn, prune, catalogs);
    defer retirement.deinit();
    try std.testing.expectError(error.ArtifactPublicationPending, retirement.stage(a, &txn));
    try std.testing.expect(!(try prepared.page.named.plan.core.load(&txn)).retiring);
    prune.chunk_generation.?.retired_through = 1;
    prune.publication_digest = prune.digest();
    try std.testing.expectError(error.ArtifactPublicationPending, prepareControl(a, &txn, prune, catalogs));
    const requests = @import("artifact_extraction_request.zig");
    const obligations = @import("artifact_producer_obligations.zig");
    const intent = @import("artifact_reprocess_intent.zig");
    const authority = (try publication.authority(&txn)).?;
    try obligations.begin(a, &txn, authority);
    var token = try requests.capture(a, &txn, "doc", "units");
    defer token.deinit();
    const codec = @import("artifact_publication_transport_codec.zig");
    const guarded = try requests.request(&token);
    const review = try requests.reviewRequest(&token, 0x81);
    const binding = @import("types.zig").ModelRotation.bind(false, "old", "recipe", "new", "");
    const rotate = try requests.modelRequest(&token, binding, 0);
    for ([_]@import("types.zig").ArtifactReprocessSelection{ .all, .incomplete, .needs_review }) |model_selection| {
        const model_expected = try intent.ModelSelection.init(binding, model_selection, 0x81);
        const model_selected = try requests.modelRequest(&token, model_expected.encode(), 71);
        const model_binary = try codec.encodeAlloc(a, model_selected);
        defer a.free(model_binary);
        var decoded_selection = try codec.decodeBorrowed(a, model_binary);
        defer decoded_selection.deinit();
        const model_restored = decoded_selection.command;
        try std.testing.expectEqual(71, model_restored.extraction_model_revision);
        var tampered = model_restored;
        tampered.extraction_model_revision -= 1;
        try std.testing.expectError(error.InvalidBatchRequest, tampered.validate(a));
        try std.testing.expectEqual(model_expected.encode(), model_restored.extraction_model_binding.?);
        try std.testing.expectEqual(2, model_restored.mutation_preconditions.len);
        try std.testing.expect(!std.meta.eql(guarded.publication_digest, model_restored.publication_digest));
        var model_accepted = try requests.Prepared.init(a, &txn, model_restored, catalogs);
        defer model_accepted.deinit();
        var accepted_buffer: intent.OrderedModelBuffer = undefined;
        const model_ordered = try intent.newOrderedModelReceipt(&accepted_buffer, &model_accepted.target, 42, model_restored.publication_digest, authority.epoch, model_restored.extraction_model_revision, model_restored.extraction_model_binding.?);
        var model_buffer: intent.RetryBuffer = undefined;
        const retried_selection = intent.retryInto(&model_buffer, model_ordered, 42, .{ .retry_at_ms = 99, .reason = .transient }).?;
        try std.testing.expectEqual(71, intent.modelSelection(retried_selection).?.catalog_revision);
        try std.testing.expectEqual(model_expected.encode(), intent.modelSelection(retried_selection).?.encode());
        try std.testing.expectEqual(model_restored.publication_digest, intent.orderedDigest(retried_selection).?);
        // The ordered ticket and the primary must share a Raft clock.
        // A local journal sequence cannot supersede this acceptance.
        const source_key = publication.inputRevisionKey(authority.namespace, "model-pub");
        const local = try (publication.Position{ .native = .{ .namespace = publication.namespaceFromBytes(authority.namespace), .sequence = 100 } }).encode();
        try txn.put(&source_key, &local);
        try std.testing.expect(!try intent.sourceSuperseded(a, &txn, "model-pub", retried_selection, 42));
        const retired = try intent.newOrderedModelReceipt(&accepted_buffer, &model_accepted.target, 42, model_restored.publication_digest, authority.epoch + 1, 71, model_restored.extraction_model_binding.?);
        try std.testing.expect(try intent.sourceSuperseded(a, &txn, "model-pub", retired, 42));
        const advanced = try (publication.Position{ .raft = .{ .term = 1, .index = 43 } }).encode();
        try txn.put(&source_key, &advanced);
        try std.testing.expect(try intent.sourceSuperseded(a, &txn, "model-pub", retried_selection, 42));
        try txn.delete(&source_key);
    }
    const full = try requests.guardedAllRequest(&token);
    const full_wire = try codec.encodeAlloc(a, full);
    defer a.free(full_wire);
    var decoded_full = try codec.decodeBorrowed(a, full_wire);
    defer decoded_full.deinit();
    try std.testing.expect(decoded_full.command.extraction_guarded_all);
    try std.testing.expectEqual(2, decoded_full.command.mutation_preconditions.len);
    try std.testing.expect(!std.meta.eql(guarded.publication_digest, decoded_full.command.publication_digest));
    const rotate_wire = try codec.encodeAlloc(a, rotate);
    defer a.free(rotate_wire);
    var rotated = try codec.decodeBorrowed(a, rotate_wire);
    defer rotated.deinit();
    try std.testing.expectEqual(binding, rotated.command.extraction_model_binding.?);
    try std.testing.expect(!std.meta.eql(guarded.publication_digest, rotated.command.publication_digest));
    const json = try std.json.Stringify.valueAlloc(a, rotate, .{});
    defer a.free(json);
    const parsed = try std.json.parseFromSlice(publication.Command, a, json, .{});
    defer parsed.deinit();
    try std.testing.expectEqual(binding, parsed.value.extraction_model_binding.?);
    const repair = try requests.digestRequest(&token);
    try std.testing.expect(!std.meta.eql(guarded.publication_digest, repair.publication_digest));
    const repair_wire = try codec.encodeAlloc(a, repair);
    defer a.free(repair_wire);
    var repair_decoded = try codec.decodeBorrowed(a, repair_wire);
    defer repair_decoded.deinit();
    try std.testing.expect(repair_decoded.command.extraction_digest_only);
    var prepared_repair = try requests.Prepared.init(a, &txn, repair_decoded.command, catalogs);
    defer prepared_repair.deinit();
    const repair_receipt = try intent.newOrderedReceipt(&prepared_repair.target, 41, repair.publication_digest, true, null);
    var retry_buf: intent.RetryBuffer = undefined;
    const retried = intent.retryInto(&retry_buf, &repair_receipt, 41, .{ .retry_at_ms = 100, .reason = .transient }).?;
    try std.testing.expect(intent.digestOnly(retried));
    try std.testing.expectEqual(@as(?u64, 41), try intent.extractionSequence(&prepared_repair.target, retried));
    try std.testing.expectError(error.InvalidArtifactPayload, intent.extractionSequence(&prepared_repair.target, null));
    try std.testing.expect(!std.meta.eql(guarded.publication_digest, review.publication_digest));
    const wire = try codec.encodeAlloc(a, review);
    defer a.free(wire);
    var decoded = try codec.decodeBorrowed(a, wire);
    defer decoded.deinit();
    var acceptance = try requests.Prepared.init(a, &txn, decoded.command, catalogs);
    defer acceptance.deinit();
    try acceptance.stage(a, &txn, 42);
    try std.testing.expectEqualStrings("source", try txn.get(primary));
    try std.testing.expectError(error.EnrichmentSourceChanged, acceptance.stage(a, &txn, 43));
    try std.testing.expectError(error.EnrichmentSourceChanged, fence.requireCurrent(&txn));
    const work = (try obligations.lookupWork(a, &txn, authority, "doc")).?;
    try std.testing.expect(!work.dispatch_complete);
    const accepted = try txn.get(directory.receipt);
    try std.testing.expectEqual(@as(?u64, 42), intent.receiptSequence(accepted, try txn.get(directory.intent)));
    var newer = try requests.capture(a, &txn, "doc", "units");
    defer newer.deinit();
    const diagnostic = intent.retryInto(&retry_buf, accepted, 42, .{ .retry_at_ms = 100, .reason = .transient }).?;
    try std.testing.expect(intent.incompleteOnly(diagnostic));
    try std.testing.expect(intent.reviewOnly(diagnostic));
    try std.testing.expectEqual(@as(u8, 0x81), intent.reviewMask(diagnostic));
    try std.testing.expectEqual(@as(?@import("artifact_reprocess_intent.zig").RetryStage, null), intent.observeRetry(diagnostic).?.stage);
    const substituted = try a.dupe(u8, diagnostic);
    defer a.free(substituted);
    substituted[substituted.len - 1] ^= 1;
    try txn.put(directory.receipt, substituted);
    try std.testing.expectError(error.EnrichmentSourceChanged, newer.validate(a, &txn));
    try txn.put(directory.receipt, diagnostic);
    try newer.validate(a, &txn);
    try std.testing.expectEqual(@as(?u64, 42), try requests.observe(a, &txn, "doc", "units", decoded.command.publication_digest));
    const failed =
        \\{"_parent_doc_key":"doc","_artifact_name":"units","artifact_type":"document_units","manifest_version":2,"source_fingerprint":"source","generation":1,"route_type":"error","reprocess_sequence":42,"unit_count":0,"chunk_count":0,"last_error":{"code":"MissingRoot"},"merge_plan":{"from_generation":0,"to_generation":1,"status":"failed"}}
    ;
    var failure_output = chunks.Builder.init();
    const failed_row = try extraction.encodeEntry(a, .{ .name = "root", .value = failed });
    defer a.free(failed_row);
    try failure_output.append(0, failed_row);
    const failure_effect: publication.Mutation = .{ .family = .document_artifact, .source_index = 0, .key = root, .value = failed };
    var failure_page = try newer.command(&.{failure_effect});
    const failure_spec = try generations.Spec.init(authority, scope, failure_page.inputDigest(), failure_output.finish(), 2);
    const failure_bytes = failure_spec.encode();
    failure_page.mode = .append_chunks;
    failure_page.chunk_generation = .{ .spec = failure_bytes, .previous = start };
    failure_page.publication_digest = failure_page.digest();
    var pending_page = try prepareControl(a, &txn, failure_page, catalogs);
    defer pending_page.deinit();
    try pending_page.stage(a, &txn);
    var publish = try newer.command(&.{ failure_effect, .{ .family = .document_artifact, .source_index = 0, .key = head, .value = &failure_bytes } });
    publish.chunk_generation = .{ .spec = failure_bytes };
    publish.publication_digest = publish.digest();
    var pending_head = try prepareSelection(a, publish, catalogs);
    defer pending_head.deinit();
    try bindSelection(a, &txn, publish, catalogs, &pending_head);
    try pending_head.chunk_fence.?.requireCurrent(&txn);
    var inherited = pending_head.chunk_fence.?;
    inherited.extraction_directory.?.generation += 1;
    try std.testing.expectError(error.EnrichmentSourceChanged, inherited.requireCurrent(&txn));
    inherited.extraction_directory.?.prior_sequence = 42;
    try inherited.requireCurrent(&txn);
    const request_bytes = try codec.encodeAlloc(a, try requests.unconditionalRequest(&newer));
    defer a.free(request_bytes);
    try std.testing.expect(codec.controlAdmissionHint(request_bytes));
    var unpacked = try codec.decodeBorrowed(a, request_bytes);
    defer unpacked.deinit();
    const request_json = try std.json.Stringify.valueAlloc(a, unpacked.command, .{});
    defer a.free(request_json);
    const routed = try std.json.parseFromSlice(publication.Command, a, request_json, .{});
    defer routed.deinit();
    const unconditional = routed.value;
    try std.testing.expectEqualDeep(unpacked.command, unconditional);
    try txn.put(root, failed);
    try std.testing.expectError(error.EnrichmentSourceChanged, requests.Prepared.init(a, &txn, try requests.request(&newer), catalogs));
    var raced = try requests.Prepared.init(a, &txn, unconditional, catalogs);
    defer raced.deinit();
    try std.testing.expectEqual(@as(u64, 2), try intent.generation(&raced.target));
    try txn.delete(root);
    try std.testing.expectError(error.EnrichmentSourceChanged, raced.stage(a, &txn, 43));
    var replacement = try requests.Prepared.init(a, &txn, unconditional, catalogs);
    defer replacement.deinit();
    try replacement.stage(a, &txn, 44);
    try std.testing.expectError(error.EnrichmentSourceChanged, pending_head.chunk_fence.?.requireCurrent(&txn));
    try std.testing.expect(try requests.observe(a, &txn, "doc", "units", decoded.command.publication_digest) == null);
    try std.testing.expectError(error.EnrichmentSourceChanged, newer.validate(a, &txn));
    try std.testing.expectEqual(@as(?u64, 44), intent.receiptSequence(try txn.get(directory.receipt), try txn.get(directory.intent)));
    // A failed attempt may keep the last selected units but cannot publish
    // a new payload under a retained unit identifier.
    try txn.put(root, manifest);
    try txn.put(head, &encoded);
    // No old receipt means a full first projection, even for byte-identical
    // units. The local hint names the exact immutable head and index epoch.
    {
        try std.testing.expect(!try queuedPriorText(a, &txn, "doc", "units", spec, spec));
        const summary = selection.extraction_projection[0];
        try txn.put(summary.key, summary.value);
        try std.testing.expect(try queuedPriorText(a, &txn, "doc", "units", spec, spec));
        var next = spec;
        next.authority.epoch += 1;
        try std.testing.expect(!try queuedPriorText(a, &txn, "doc", "units", spec, next));

        var prior = (try extraction.View(@TypeOf(txn)).open(a, &txn, scope)).?;
        defer prior.deinit();
        var same = [_][]const u8{unit};
        var diff = try prepareSelection(a, select, catalogs);
        defer diff.deinit();
        const digest = (try prior.plan.unitDescriptorAt(a, &txn, 1)).digest;
        try bindUnitReplay(a, &diff, &prior, "doc", "units", &same, null);
        try std.testing.expectEqual(1, diff.extraction_text.?.changed.len);
        try bindUnitReplay(a, &diff, &prior, "doc", "units", &same, &.{digest});
        try std.testing.expectEqual(0, diff.extraction_text.?.changed.len);
        try std.testing.expectEqual(0, diff.batch.deleted_keys.len);
        try bindUnitReplay(a, &diff, &prior, "doc", "units", &same, &.{@splat(1)});
        try std.testing.expectEqual(1, diff.extraction_text.?.changed.len);
        const inserted = try keys.documentUnitArtifactKeyAlloc(a, "doc", "units", "renamed");
        defer a.free(inserted);
        var moved = [_][]const u8{ inserted, unit };
        try bindUnitReplay(a, &diff, &prior, "doc", "units", &moved, null);
        try std.testing.expectEqual(0, diff.batch.deleted_keys.len);
        try bindUnitReplay(a, &diff, &prior, "doc", "units", moved[0..1], null);
        try std.testing.expectEqual(1, diff.batch.deleted_keys.len);
        try std.testing.expectEqualStrings(unit, diff.batch.deleted_keys[0]);
    }
    {
        // The same edit can have a different local sequence on each voter.
        // Adoption must compare the page digest and each original receipt,
        // and must not write the page set back into the transaction.
        const records = @import("artifact_seed_chunks.zig");
        const activation_mod = @import("artifact_catalog_activation.zig");
        const prior_target = try a.dupe(u8, try txn.get(directory.intent));
        defer a.free(prior_target);
        const prior_receipt = try a.dupe(u8, try txn.get(directory.receipt));
        defer a.free(prior_receipt);
        const next_target = intent.encode(directory.config, 2);
        const record = try records.mergeRepairAlloc(a, null, "pdf", "recipe",
            \\{"repair":{"generation":1,"source_fingerprint":"source"},"units":[{"page_number":1,"text":"corrected"}]}
        );
        defer a.free(record);
        const revision = (try records.repairRevision(record)).?.digest;
        var shared_digest: ?publication.Digest = null;
        for ([_]u64{ 7, 91 }) |local_sequence| {
            var legacy = intent.newReceipt(&next_target);
            try records.stampRepairSequence(record, local_sequence);
            try intent.stampReceipt(&legacy, local_sequence);
            try txn.put(directory.repair, record);
            try txn.put(directory.intent, &next_target);
            try txn.put(directory.receipt, &legacy);
            try std.testing.expectError(error.ArtifactReplayNotSubmitted, requests.captureForReplay(a, &txn, "doc", "units", directory.config));
            var captured = try requests.capture(a, &txn, "doc", "units");
            defer captured.deinit();
            const adoption = try requests.adoptRepair(&captured, directory.repair, revision);
            if (shared_digest) |digest| try std.testing.expectEqual(digest, adoption.publication_digest);
            shared_digest = adoption.publication_digest;
            const bytes = try codec.encodeAlloc(a, adoption);
            defer a.free(bytes);
            var typed = try codec.decodeBorrowed(a, bytes);
            defer typed.deinit();
            try std.testing.expect(typed.command.adoptsRepair());
            var adopt = try requests.Prepared.init(a, &txn, typed.command, catalogs);
            defer adopt.deinit();
            if (local_sequence == 7) {
                try std.testing.expectError(error.ArtifactCatalogDrift, adopt.stage(a, &txn, 45));
                try activation_mod.stage(a, &txn, .{
                    .namespace = authority.namespace,
                    .catalogs = catalogs,
                    .binding = .{
                        .epoch = authority.epoch,
                        .digest = authority.catalog_digest,
                        .semantic_digest = try catalogs.semanticDigest(a),
                        .effect_protocol = inventory.ordered_repair_protocol,
                    },
                });
            }
            try std.testing.expectError(error.EnrichmentSourceChanged, requests.Prepared.init(a, &txn, try requests.unconditionalRequest(&captured), catalogs));
            try std.testing.expectError(error.EnrichmentSourceChanged, requests.Prepared.init(a, &txn, try requests.adoptRepair(&captured, directory.repair, @splat(9)), catalogs));
            try intent.stampReceipt(&legacy, local_sequence + 1);
            try txn.put(directory.receipt, &legacy);
            try std.testing.expectError(error.EnrichmentSourceChanged, adopt.stage(a, &txn, 45));
            try intent.stampReceipt(&legacy, local_sequence);
            try txn.put(directory.receipt, &legacy);
            try adopt.stage(a, &txn, 45);
            try std.testing.expectEqualSlices(u8, record, try txn.get(directory.repair));
            const ordered = try txn.get(directory.receipt);
            try std.testing.expectEqual(@as(?u64, 45), intent.receiptSequence(ordered, &next_target));
            try std.testing.expectEqual(revision, intent.orderedRepairDigest(ordered).?);
            try std.testing.expectError(error.EnrichmentSourceChanged, requests.Prepared.init(a, &txn, typed.command, catalogs));
            try std.testing.expectError(error.ArtifactReplayNotSubmitted, requests.captureForReplay(a, &txn, "doc", "units", directory.config));
            var repaired = fence;
            repaired.extraction_directory.?.sequence = 45;
            repaired.extraction_directory.?.generation = 2;
            try repaired.requireCurrent(&txn);
            try std.testing.expectError(error.EnrichmentSourceChanged, fence.requireCurrent(&txn));
        }
        try txn.put(directory.intent, prior_target);
        try txn.put(directory.receipt, prior_receipt);
        try txn.delete(directory.repair);
    }
    {
        // A seed has durable units but no private directory. Promote the
        // exact bytes at generation one, without serializing them again or
        // dropping the inventory of separately seeded child chunks.
        const saved_target = try a.dupe(u8, try txn.get(directory.intent));
        defer a.free(saved_target);
        const saved_receipt = try a.dupe(u8, try txn.get(directory.receipt));
        defer a.free(saved_receipt);
        try txn.delete(directory.intent);
        try txn.delete(directory.receipt);
        try txn.delete(head);
        try txn.put(unit, payload);
        const state = selection.extraction_projection[2];
        try txn.put(state.key, state.value);
        var seed_token = try requests.capture(a, &txn, "doc", "units");
        defer seed_token.deinit();
        const ref = extraction.RetainedUnit.encode(second, true);
        const seed_effects = [_]publication.Mutation{ effects[0], .{ .key = unit, .value = &ref, .source_index = 0, .family = .document_artifact } };
        var copy = try seed_token.command(&seed_effects);
        copy.mode = .append_chunks;
        copy.chunk_generation = .{ .spec = encoded, .previous = start };
        copy.publication_digest = copy.digest();
        const seed_wire = try codec.encodeAlloc(a, copy);
        defer a.free(seed_wire);
        try std.testing.expect(std.mem.indexOf(u8, seed_wire, "hello") == null);
        var restored_seed = try codec.decodeBorrowed(a, seed_wire);
        defer restored_seed.deinit();
        try std.testing.expectEqual(second.len, try retainedAppendBytes(restored_seed.command));
        try std.testing.expect(restored_seed.command.requiresRepairReader());
        try std.testing.expect(!command.requiresRepairReader());
        var captured_page = try prepareControl(a, &txn, restored_seed.command, catalogs);
        defer captured_page.deinit();
        try std.testing.expectEqualDeep(output.finish(), captured_page.page.named.append.core.next.progress);
        var promotion = try seed_token.command(select.mutations);
        promotion.chunk_generation = .{ .spec = encoded };
        promotion.publication_digest = promotion.digest();
        var bound_seed = try prepareSelection(a, promotion, catalogs);
        defer bound_seed.deinit();
        try bindSelection(a, &txn, promotion, catalogs, &bound_seed);
        try std.testing.expectEqual(2, bound_seed.extraction_projection.len);
        try std.testing.expectEqual(1, bound_seed.extraction_text.?.changed.len);
        try std.testing.expectEqualStrings(unit, bound_seed.extraction_text.?.changed[0]);
        // Upgrading a table with a pre-30 replacement can leave the
        // public seed paired with an older, fully staged directory. The
        // old root has no unit by this name. Never resurrect its output.
        try txn.put(head, &failure_bytes);
        {
            var mixed = try requests.capture(a, &txn, "doc", "units");
            defer mixed.deinit();
            var staged_copy = try mixed.command(&seed_effects);
            staged_copy.mode = .append_chunks;
            staged_copy.chunk_generation = copy.chunk_generation;
            staged_copy.publication_digest = staged_copy.digest();
            var older_page = try prepareControl(a, &txn, staged_copy, catalogs);
            defer older_page.deinit();
            const selected_ref = extraction.RetainedUnit.encode(second, false);
            staged_copy.mutations = &.{ effects[0], .{ .key = unit, .value = &selected_ref, .source_index = 0, .family = .document_artifact } };
            staged_copy.publication_digest = staged_copy.digest();
            try std.testing.expectError(error.EnrichmentSourceChanged, prepareControl(a, &txn, staged_copy, catalogs));
            var renew = try mixed.command(select.mutations);
            renew.chunk_generation = .{ .spec = encoded };
            renew.publication_digest = renew.digest();
            var renewal = try prepareSelection(a, renew, catalogs);
            defer renewal.deinit();
            try bindSelection(a, &txn, renew, catalogs, &renewal);
            try std.testing.expectEqualStrings(unit, renewal.extraction_text.?.changed[0]);
            try txn.put(unit, "unrelated");
            try std.testing.expectError(error.EnrichmentSourceChanged, bindSelection(a, &txn, renew, catalogs, &renewal));
            try txn.put(unit, payload);
        }
        try txn.delete(head);
        var wrong = ref;
        wrong[39] ^= 1;
        const wrong_effects = [_]publication.Mutation{ effects[0], .{ .key = unit, .value = &wrong, .source_index = 0, .family = .document_artifact } };
        var mismatch = copy;
        mismatch.mutations = &wrong_effects;
        mismatch.publication_digest = mismatch.digest();
        try std.testing.expectError(error.EnrichmentSourceChanged, prepareControl(a, &txn, mismatch, catalogs));
        try txn.put(unit, "different");
        try std.testing.expectError(error.EnrichmentSourceChanged, prepareControl(a, &txn, copy, catalogs));
        try std.testing.expectError(error.EnrichmentSourceChanged, bindSelection(a, &txn, promotion, catalogs, &bound_seed));
        try txn.delete(unit);
        try std.testing.expectError(error.EnrichmentSourceChanged, prepareControl(a, &txn, copy, catalogs));
        try txn.delete(state.key);
        try txn.put(head, &encoded);
        try txn.put(directory.intent, saved_target);
        try txn.put(directory.receipt, saved_receipt);
    }
    var selected = try requests.capture(a, &txn, "doc", "units");
    defer selected.deinit();
    var replay = try requests.Prepared.init(a, &txn, try requests.unconditionalRequest(&selected), catalogs);
    defer replay.deinit();
    try replay.stage(a, &txn, 45);
    var retained = try requests.capture(a, &txn, "doc", "units");
    defer retained.deinit();
    const failure_manifest =
        \\{"_parent_doc_key":"doc","_artifact_name":"units","artifact_type":"document_units","manifest_version":2,"source_fingerprint":"changed","generation":2,"route_type":"error","reprocess_sequence":45,"unit_count":1,"chunk_count":0,"last_error":{"code":"MissingRoot"},"merge_plan":{"from_generation":1,"to_generation":2,"status":"failed"}}
    ;
    const failure_root = try extraction.encodeEntry(a, .{ .name = "root", .value = failure_manifest });
    defer a.free(failure_root);
    const altered = try @import("enrichment/document_unit_payload.zig").encodeAlloc(a, "doc", "units", page, fingerprint, "changed", "text/plain", .{ .range_id = "units-0" });
    defer a.free(altered);
    for ([_][]const u8{ payload, altered }, 3..) |body, incarnation| {
        const child = try extraction.encodeEntry(a, .{ .name = "\x01A\x00B", .value = body });
        defer a.free(child);
        var builder = chunks.Builder.init();
        try builder.append(0, failure_root);
        try builder.append(1, child);
        const root_effect: publication.Mutation = .{ .family = .document_artifact, .source_index = 0, .key = root, .value = failure_manifest };
        var append = try retained.command(&.{ root_effect, .{ .family = .document_artifact, .source_index = 0, .key = unit, .value = body } });
        const next = try generations.Spec.init(authority, scope, append.inputDigest(), builder.finish(), @intCast(incarnation));
        const next_bytes = next.encode();
        append.mode = .append_chunks;
        append.chunk_generation = .{ .spec = next_bytes, .previous = start };
        append.publication_digest = append.digest();
        var batch = try prepareControl(a, &txn, append, catalogs);
        defer batch.deinit();
        var proposed = try retained.command(&.{ root_effect, .{ .family = .document_artifact, .source_index = 0, .key = head, .value = &next_bytes } });
        proposed.chunk_generation = .{ .spec = next_bytes };
        proposed.publication_digest = proposed.digest();
        var bound = try prepareSelection(a, proposed, catalogs);
        defer bound.deinit();
        try std.testing.expectError(error.ArtifactPublicationPending, bindSelection(a, &txn, proposed, catalogs, &bound));
        try batch.stage(a, &txn);
        if (incarnation == 3) {
            try bindSelection(a, &txn, proposed, catalogs, &bound);
            try std.testing.expectEqual(@as(usize, 0), bound.extraction_projection.len);
            try std.testing.expectEqual(0, bound.extraction_text.?.changed.len);
            try std.testing.expectEqual(0, bound.batch.deleted_keys.len);
        } else try std.testing.expectError(error.InvalidBatchRequest, bindSelection(a, &txn, proposed, catalogs, &bound));
    }
    // A successful shrink replaces the summary and retires navigation
    // blocks even when no unit remains to drive the new page traversal.
    const empty_manifest =
        \\{"_parent_doc_key":"doc","_artifact_name":"units","artifact_type":"document_units","manifest_version":2,"source_fingerprint":"empty","generation":2,"route_type":"text","reprocess_sequence":45,"unit_count":0,"chunk_count":0,"merge_plan":{"from_generation":1,"to_generation":2,"status":"converged"}}
    ;
    const empty_row = try extraction.encodeEntry(a, .{ .name = "root", .value = empty_manifest });
    defer a.free(empty_row);
    var empty_output = chunks.Builder.init();
    try empty_output.append(0, empty_row);
    const empty_effect: publication.Mutation = .{ .family = .document_artifact, .source_index = 0, .key = root, .value = empty_manifest };
    var empty_page = try retained.command(&.{empty_effect});
    const empty_spec = try generations.Spec.init(authority, scope, empty_page.inputDigest(), empty_output.finish(), 5);
    const empty_encoded = empty_spec.encode();
    empty_page.mode = .append_chunks;
    empty_page.chunk_generation = .{ .spec = empty_encoded, .previous = start };
    empty_page.publication_digest = empty_page.digest();
    var empty_batch = try prepareControl(a, &txn, empty_page, catalogs);
    defer empty_batch.deinit();
    try empty_batch.stage(a, &txn);
    var empty_publish = try retained.command(&.{ empty_effect, .{ .family = .document_artifact, .source_index = 0, .key = head, .value = &empty_encoded } });
    empty_publish.chunk_generation = .{ .spec = empty_encoded };
    empty_publish.publication_digest = empty_publish.digest();
    var shrink = try prepareSelection(a, empty_publish, catalogs);
    defer shrink.deinit();
    try bindSelection(a, &txn, empty_publish, catalogs, &shrink);
    try std.testing.expectEqual(@as(usize, 2), shrink.extraction_projection.len);
    try std.testing.expectEqual(@as(usize, 1), shrink.extraction_deletes.len);
    try std.testing.expectEqual(1, shrink.batch.deleted_keys.len);
    try std.testing.expectEqualSlices(u8, unit, shrink.batch.deleted_keys[0]);
    const obsolete = try keys.documentUnitNavigationBlockKeyAlloc(a, "doc", "units", 0);
    defer a.free(obsolete);
    try std.testing.expectEqualSlices(u8, obsolete, shrink.extraction_deletes[0]);
    // Exercise cleanup against a real accepted replacement. A replayed
    // prune must leave the new directory and its proof intact.
    const provenance = @import("artifact_producer_provenance.zig");
    var proof = try provenance.fromCommand(a, empty_publish);
    defer proof.deinit();
    const raw_proof = try provenance.encodeAlloc(a, proof.proof);
    defer a.free(raw_proof);
    var refs = try provenance.prepareDocumentReferences(a, empty_publish);
    defer refs.deinit();
    const position: publication.Position = .{ .native = .{ .namespace = publication.namespaceFromBytes(authority.namespace), .sequence = 46 } };
    try txn.put(root, empty_manifest);
    try txn.put(head, &empty_encoded);
    try std.testing.expect(try @import("document_collectors.zig").replayDocumentIsDurablyDeleted(a, &txn, unit));
    try publication.stageArtifactRevisions(a, &txn, empty_publish, position);
    try provenance.stageIndexed(&txn, empty_publish, raw_proof, position, &refs);
    // A shorter directory can hide physical seed rows that are no
    // longer in the sidecar. Clearing the head for another full seed
    // must not expose those rows to point reads, even momentarily.
    const hidden = try keys.documentUnitArtifactKeyAlloc(a, "doc", "units", "hidden");
    defer a.free(hidden);
    const retired = try keys.documentUnitArtifactKeyAlloc(a, "doc", "units", "retired");
    defer a.free(retired);
    try txn.put(unit, payload);
    try txn.put(other, "sibling");
    try txn.put(hidden, "old seed");
    try txn.put(retired, "old seed");
    try txn.commit();
    txn_open = false;
    {
        const Replacement = struct {
            owned_delete_keys: std.ArrayList([]u8) = .empty,
            delete_keys: std.ArrayList([]const u8) = .empty,

            fn run(alloc: Allocator, store: *@import("../docstore.zig").DocStore, input: @import("../docstore.zig").KVPair, receipt: []const u8, deleted: []const u8, orphan: []const u8, survivor: []const u8, sibling: []const u8) !void {
                var probe = try store.beginProbeTxn();
                defer probe.abort();
                var buffers = @This(){};
                defer {
                    for (buffers.owned_delete_keys.items) |key| alloc.free(key);
                    buffers.owned_delete_keys.deinit(alloc);
                    buffers.delete_keys.deinit(alloc);
                }
                try @import("artifact_seed_chunks.zig").replacedHeads(alloc, &probe, store, &[_]@import("../docstore.zig").KVPair{input}, &.{ receipt, deleted }, &buffers);
                try std.testing.expectEqual(2, buffers.delete_keys.items.len);
                const fixture = std.testing.allocator;
                var replaced = try store.beginWriteTxn();
                defer replaced.abort();
                try std.testing.expect(try extraction.readUnit(fixture, &replaced, orphan) == null);
                for (buffers.delete_keys.items) |key| try replaced.delete(key);
                try std.testing.expect(try extraction.readUnit(fixture, &replaced, orphan) == null);
                try std.testing.expect(try extraction.readUnit(fixture, &replaced, survivor) != null);
                try std.testing.expectEqualStrings("sibling", (try extraction.readUnit(fixture, &replaced, sibling)).?);
            }
        };
        // The JSON inventory and tombstone lists grow during the sweep.
        // Keep remaps and arena padding independent of prior test runs.
        try @import("antfly_platform").allocator.checkAllAllocationFailures(a, Replacement.run, .{ db.core.store, selection.extraction_projection[2], directory.receipt, retired, hidden, unit, other });
    }
    txn = try db.core.store.beginWriteTxn();
    txn_open = true;
    var current = try requests.capture(a, &txn, "doc", "units");
    defer current.deinit();
    var cleanup = try current.command(&.{});
    cleanup.mode = .prune_chunks;
    cleanup.chunk_generation = .{ .spec = spec.encode(), .retired_through = 0 };
    cleanup.publication_digest = cleanup.digest();
    var collection = try prepareControl(a, &txn, cleanup, catalogs);
    defer collection.deinit();
    try collection.stage(a, &txn);
    try txn.commit();
    txn_open = false;
    txn = try db.core.store.beginWriteTxn();
    txn_open = true;
    try std.testing.expectError(error.NotFound, prepared.page.named.plan.core.load(&txn));
    try std.testing.expectError(error.EnrichmentSourceChanged, prepareControl(a, &txn, cleanup, catalogs));
    var surviving = try provenance.AcceptedDirectory(@TypeOf(&txn)).open(a, &txn, authority, "doc", "units");
    defer surviving.deinit();
    try std.testing.expectEqualDeep(empty_spec, surviving.view.plan.core.spec);
    try txn.put(primary, "changed");
    try std.testing.expectError(error.EnrichmentSourceChanged, prepared.stage(a, &txn));
    try Check.run(a, command, catalogs);
    command.mutations = effects[1..];
    try std.testing.expectError(error.InvalidBatchRequest, Check.run(a, command, catalogs));
    command.chunk_generation.?.previous = after_root;
    try Check.run(a, command, catalogs);
    effects[1].key = other;
    try std.testing.expectError(error.InvalidBatchRequest, Check.run(a, command, catalogs));
    effects[1].key = root;
    try std.testing.expectError(error.InvalidBatchRequest, Check.run(a, command, catalogs));
    effects[1].key = unit;
    command.sources = &.{.{ .document_key = "doc", .timestamp = 2, .content_digest = @splat(4), .input_position = null }};
    try std.testing.expectError(error.InvalidBatchRequest, Check.run(a, command, catalogs));
    try txn.put(primary, "source");
    // DDL can activate a new catalog before this producer regenerates.
    // A stale caller still sees drift. Under the new authority, the old
    // directory remains readable but cannot satisfy the readiness sweep.
    const Accepted = provenance.AcceptedDirectory(@TypeOf(&txn));
    const next_catalog = publication.Authority{ .namespace = authority.namespace, .epoch = authority.epoch + 1, .catalog_digest = @splat(7) };
    try std.testing.expectError(error.ArtifactCatalogDrift, Accepted.open(a, &txn, next_catalog, "doc", "units"));
    var next_activation = activation;
    next_activation.authority_epoch = next_catalog.epoch;
    next_activation.catalog_digest = next_catalog.catalog_digest;
    try publication.stageAuthority(&txn, next_activation);
    try std.testing.expectError(error.ArtifactPublicationPending, Accepted.open(a, &txn, next_catalog, "doc", "units"));
    try std.testing.expectEqualStrings(empty_manifest, (try extraction.readUnit(a, &txn, root)).?);

    // An unchanged input (including the completed replay at 45) can
    // publish a current proof over the exact selected directory. Until
    // that proof commits, neither the marker nor the old head suffices.
    {
        var owner = try requests.capture(a, &txn, "doc", "units");
        defer owner.deinit();
        var renew = try owner.command(empty_publish.mutations);
        renew.chunk_generation = empty_publish.chunk_generation;
        renew.publication_digest = renew.digest();
        try std.testing.expect(renew.requiresRepairReader());
        try std.testing.expect(!empty_publish.requiresRepairReader());
        var renewal = try prepareSelection(a, renew, catalogs);
        defer renewal.deinit();
        try std.testing.expectError(error.EnrichmentSourceChanged, bindSelection(a, &txn, renew, catalogs, &renewal));
        try @import("artifact_catalog_activation.zig").stage(a, &txn, .{
            .namespace = next_catalog.namespace,
            .catalogs = catalogs,
            .binding = .{
                .epoch = next_catalog.epoch,
                .digest = next_catalog.catalog_digest,
                .semantic_digest = try catalogs.semanticDigest(a),
                .effect_protocol = inventory.ordered_repair_protocol,
            },
        });
        try std.testing.expectError(error.ArtifactPublicationPending, Accepted.open(a, &txn, next_catalog, "doc", "units"));
        try bindSelection(a, &txn, renew, catalogs, &renewal);
        try std.testing.expectEqual(0, renewal.extraction_projection.len);
        try std.testing.expectEqual(0, renewal.extraction_deletes.len);
        try std.testing.expectEqual(0, renewal.extraction_text.?.changed.len);
        try txn.put(head, &encoded);
        try std.testing.expectError(error.EnrichmentSourceChanged, bindSelection(a, &txn, renew, catalogs, &renewal));
        // Even a fresh observation cannot publish a different directory.
        var stale = try requests.capture(a, &txn, "doc", "units");
        defer stale.deinit();
        var swapped = try stale.command(renew.mutations);
        swapped.chunk_generation = renew.chunk_generation;
        swapped.publication_digest = swapped.digest();
        var wrong_head = try prepareSelection(a, swapped, catalogs);
        defer wrong_head.deinit();
        try std.testing.expectError(error.EnrichmentSourceChanged, bindSelection(a, &txn, swapped, catalogs, &wrong_head));
        try txn.put(head, &empty_encoded);
        const receipt = try a.dupe(u8, try txn.get(directory.receipt));
        defer a.free(receipt);
        try txn.delete(directory.receipt);
        try std.testing.expectError(error.EnrichmentSourceChanged, renewal.chunk_fence.?.requireCurrent(&txn));
        try txn.put(directory.receipt, receipt);
        try txn.put(primary, "replacement");
        var changed = try requests.capture(a, &txn, "doc", "units");
        defer changed.deinit();
        var stale_input = try changed.command(renew.mutations);
        stale_input.chunk_generation = renew.chunk_generation;
        stale_input.publication_digest = stale_input.digest();
        try std.testing.expectError(error.InvalidBatchRequest, prepareSelection(a, stale_input, catalogs));
        try txn.put(primary, "source");
        var renewed_proof = try provenance.fromCommand(a, renew);
        defer renewed_proof.deinit();
        const renewed_bytes = try provenance.encodeAlloc(a, renewed_proof.proof);
        defer a.free(renewed_bytes);
        var renewed_refs = try provenance.prepareDocumentReferences(a, renew);
        defer renewed_refs.deinit();
        const renewed_at: publication.Position = .{ .native = .{ .namespace = publication.namespaceFromBytes(authority.namespace), .sequence = 47 } };
        try publication.stageArtifactRevisions(a, &txn, renew, renewed_at);
        try provenance.stageIndexed(&txn, renew, renewed_bytes, renewed_at, &renewed_refs);
        var renewed = try Accepted.open(a, &txn, next_catalog, "doc", "units");
        defer renewed.deinit();
        try std.testing.expectEqualDeep(empty_spec, renewed.view.plan.core.spec);
        try std.testing.expectEqualDeep(renewed_at, renewed.position.?);
    }

    // The synthetic authority change above was a read-fence probe.
    txn.abort();
    txn_open = false;
    txn = try db.core.store.beginWriteTxn();
    txn_open = true;
    // An older writer could commit a full replacement without clearing
    // the selected head or hidden rows. Before its proof is renewed,
    // readers must agree with the public navigation blocks and sidecar.
    // Import the legacy rows before activating the current writer's
    // input capture. The old directory and publication proof survive.
    try txn.delete(publication.authority_key);
    try txn.delete(@import("artifact_activation_boundary.zig").key);
    try txn.put(primary, "{}");
    try txn.put(root, manifest);
    for (selection.extraction_projection) |row| try txn.put(row.key, row.value);
    try publication.stageAuthority(&txn, activation);
    try txn.commit();
    txn_open = false;
    const types = @import("types.zig");
    const order = [_]types.SortField{ .{ .field = "_hierarchy.position" }, .{ .field = "_id" } };
    var page_result = try db.navigateHierarchyChildren(a, .{
        .hierarchy_children = .{ .parent_id = "doc" },
        .return_mode = .unit,
        .order_by = &order,
        .limit = 1,
        .include_stored = true,
        .include_all_fields = true,
    });
    defer page_result.deinit();
    try std.testing.expectEqual(1, page_result.hits.len);
    try std.testing.expectEqualStrings("A\x00B", page_result.hits[0].artifact_ref.?.unit_id.?);
    try std.testing.expect(std.mem.indexOf(u8, page_result.hits[0].stored_data.?, "hello") != null);
    // A page returned by navigation must remain addressable by its
    // public ID. Every point reader must hide unlisted physical rows.
    const page_id = try ids.artifactPublicIdAlloc(a, page_result.hits[0].artifact_ref.?);
    defer a.free(page_id);
    var restored = (try db.getPublicArtifact(a, page_id)) orelse return error.MissedPublicUnit;
    defer restored.deinit(a);
    try std.testing.expect(std.mem.indexOf(u8, restored.value, "hello") != null);
    var root_id = try ids.resolvePublicArtifactIdentityAlloc(a, root);
    defer root_id.deinit(a);
    var inventory_root = (try db.getArtifact(a, root_id.id)) orelse return error.MissedRoot;
    defer inventory_root.deinit(a);
    try std.testing.expectEqualStrings(manifest, inventory_root.value);
    var orphan_id = try ids.resolvePublicArtifactIdentityAlloc(a, hidden);
    defer orphan_id.deinit(a);
    try std.testing.expect(try db.getPublicArtifact(a, orphan_id.id) == null);
    var looked_up = (try db.lookup(a, unit, .{ .include_all_fields = true })) orelse return error.MissedLookup;
    defer looked_up.deinit(a);
    try std.testing.expectEqualStrings(payload, looked_up.json);
    try std.testing.expect(try db.lookup(a, hidden, .{}) == null);
    const direct = (try db.get(a, unit)) orelse return error.MissedDirect;
    defer a.free(direct);
    try std.testing.expectEqualStrings(payload, direct);
    try std.testing.expect(try db.get(a, hidden) == null);

    const derived = @import("derived/derived_types.zig");
    const targets = [_]derived.DerivedTargetRef{.{ .kind = .full_text, .index_name = "pages" }};
    const docs = [_]derived.DerivedDocument{
        .{ .key = hidden, .targets = &targets, .sequence = 47 },
        .{ .key = unit, .targets = &targets, .sequence = 47 },
    };
    {
        var batch = try @import("document_collectors.zig").collectDocumentWrites(a, db.core.store, &docs, .{ .start = "", .end = "" });
        defer batch.deinit();
        try std.testing.expectEqual(0, batch.missing_required);
        try std.testing.expectEqual(1, batch.items.len);
        try std.testing.expectEqualStrings(unit, batch.items[0].key);
        try std.testing.expectEqualStrings(payload, batch.items[0].value);
    }
    const BatchCheck = struct {
        fn run(alloc: Allocator, store: *@import("../docstore.zig").DocStore, visible: []const u8, orphan: []const u8, sibling: []const u8, expected: []const u8) !void {
            var read = try store.beginReadTxn();
            defer read.abort();
            var members = @import("artifact_chunk_generation.zig").MemberReader.init(alloc);
            defer members.deinit();
            const held_value = (try members.override(&read, visible, try read.get(visible))) orelse return error.TestUnexpectedResult;
            try std.testing.expect(try members.override(&read, orphan, try read.get(orphan)) == null);
            try std.testing.expect(members.unitRetired(orphan));
            try std.testing.expectEqualStrings("sibling", (try members.override(&read, sibling, try read.get(sibling))).?);
            try std.testing.expectEqualStrings(expected, held_value);
        }
    };
    // Normalize growth and alignment in the resettable read scope so
    // the failure sweep visits the same allocation sites on every pass.
    try @import("antfly_platform").allocator.checkAllAllocationFailures(a, BatchCheck.run, .{ db.core.store, unit, hidden, other, payload });
    var members_page = try db.navigateHierarchyChildren(a, .{
        .hierarchy_children = .{ .parent_id = "doc", .artifact_name = "units" },
        .return_mode = .member,
        .include_stored = true,
        .include_all_fields = true,
        .limit = 3,
    });
    defer members_page.deinit();
    try std.testing.expectEqual(1, members_page.hits.len);
    try std.testing.expectEqualStrings(unit, members_page.hits[0].id);

    for ([_]?usize{ null, 1 }) |limit| {
        var collected = try @import("document_collectors.zig").collectTextDocumentWritesForIndex(a, db.core.store, db.core.index_manager, &docs, "pages", true, .{ .start = "", .end = "" }, .{ .unit_page_bytes = limit });
        defer collected.deinit();
        try std.testing.expectEqual(2, collected.consumed);
        try std.testing.expectEqual(0, collected.missing_required);
        try std.testing.expectEqual(1, collected.docs.items.len);
        try std.testing.expectEqualStrings(unit, collected.docs.items[0].key);
        try std.testing.expectEqualStrings(payload, collected.docs.items[0].value);
    }
    try std.testing.expectEqual(1, try db.core.index_manager.resetFullTextIndexForArtifactRebuild(db.core.store, "pages"));
}

test "ordered artifact inventory extraction replacement needs local ranges and the same child catalog" {
    const a = std.testing.allocator;
    const authority: publication.Authority = .{ .namespace = @splat(1), .epoch = 1, .catalog_digest = @splat(2) };
    const encoded = try catalog.serializeCatalog(a, &.{.{ .name = "chunks", .kind = .chunk, .source_field = "text", .source_artifact_name = "units", .chunk_size = 16 }});
    defer a.free(encoded);
    const catalogs: inventory.Catalogs = .{ .indexes = "", .enrichments = encoded, .resolvers = "" };
    var ranges = [_]std.meta.Elem(@FieldType(PriorManifest, "child_ranges")){
        .{ .range_kind = "unit", .placement = "parent", .child_count = 1, .route_status = "local_committed" },
        .{ .range_kind = "chunk", .placement = "parent", .child_count = 2, .route_status = "local_committed" },
    };
    const prior: PriorManifest = .{ .generation = 1, .unit_count = 1, .chunk_count = 2, .child_ranges = &ranges };
    try prior.requireLocalChildren(a, "units", catalogs, authority, authority);
    try std.testing.expectError(error.ArtifactCoverageBaselinePending, prior.requireLocalChildren(a, "other", catalogs, authority, authority));
    var stale = authority;
    stale.epoch += 1;
    try std.testing.expectError(error.ArtifactCoverageBaselinePending, prior.requireLocalChildren(a, "units", catalogs, stale, authority));
    try std.testing.expectError(error.ArtifactCoverageBaselinePending, prior.requireLocalChildren(a, "units", catalogs, authority, stale));
    const digest = (try localChunkDigest(a, "units", catalogs)).?;
    var certified = prior;
    certified.local_chunk_digest = &digest;
    try certified.requireLocalChildren(a, "units", catalogs, authority, stale);
    const changed = try catalog.serializeCatalog(a, &.{.{ .name = "chunks", .kind = .chunk, .source_field = "text", .source_artifact_name = "units", .chunk_size = 32 }});
    defer a.free(changed);
    var modified = catalogs;
    modified.enrichments = changed;
    try std.testing.expectError(error.ArtifactCoverageBaselinePending, certified.requireLocalChildren(a, "units", modified, authority, stale));
    stale.namespace = @splat(3);
    try std.testing.expectError(error.ArtifactCoverageBaselinePending, certified.requireLocalChildren(a, "units", catalogs, authority, stale));
    ranges[1].owner_group_id = 9;
    try std.testing.expectError(error.ArtifactCoverageBaselinePending, prior.requireLocalChildren(a, "units", catalogs, authority, authority));
    ranges[1].owner_group_id = 0;
    ranges[1].child_count = 1;
    try std.testing.expectError(error.ArtifactCoverageBaselinePending, prior.requireLocalChildren(a, "units", catalogs, authority, authority));
}

test "ordered artifact inventory replay owner preserves legacy requests and requires a complete model witness" {
    const a = std.testing.allocator;
    const Replay = @import("types.zig").DocumentArtifactReplayRequest;
    var request = Replay{ .doc_key = "doc", .artifact_name = "pages" };
    const legacy = try std.json.Stringify.valueAlloc(a, request, .{});
    defer a.free(legacy);
    try std.testing.expectEqualStrings(
        \\{"observe_extraction":null,"only_incomplete":false,"review_mask":null,"digest_only":false,"doc_key":"doc","artifact_name":"pages"}
    , legacy);
    try std.testing.expect(!request.selective());
    try std.testing.expect(try request.selection() == .all);
    request.model = .{ .binding = @splat(1), .target = @splat(2), .previous_model = true };
    const encoded = try std.json.Stringify.valueAlloc(a, request, .{});
    defer a.free(encoded);
    const parsed = try std.json.parseFromSlice(Replay, a, encoded, .{});
    defer parsed.deinit();
    try std.testing.expectEqualDeep(request, parsed.value);
    try std.testing.expect(parsed.value.selective());
    // A request stripped of its scan witness cannot be admitted.
    const incomplete = try std.json.Stringify.valueAlloc(a, .{
        .doc_key = "doc",
        .artifact_name = "pages",
        .model = .{ .binding = request.model.?.binding, .previous_model = true },
    }, .{});
    defer a.free(incomplete);
    try std.testing.expectError(error.MissingField, std.json.parseFromSlice(Replay, a, incomplete, .{}));
    try std.testing.expect(try parsed.value.selection() == .previous_model);
    request.review_mask = 4;
    try std.testing.expectError(error.InvalidArgument, request.selection());
    request.model.?.previous_model = false;
    try std.testing.expect(try request.selection() == .needs_review);
    request.only_incomplete = true;
    try std.testing.expectError(error.InvalidArgument, request.selection());
    request.review_mask = null;
    try std.testing.expect(try request.selection() == .incomplete);
    request.only_incomplete = false;
    try std.testing.expect(try request.selection() == .all);
    request.digest_only = true;
    try std.testing.expectError(error.InvalidArgument, request.selection());
}
