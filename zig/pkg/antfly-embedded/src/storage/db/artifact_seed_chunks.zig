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

//! Bounded backport of main's page repair seed format and PR02 record.
const std = @import("std");
const internal_keys = @import("../internal_keys.zig");
const Allocator = std.mem.Allocator;
const artifact_seeds = @This();
const Edit = @import("enrichment/pdf_transcript.zig").Edit;
const max_extraction_units = 65536;

pub fn isRepairKey(key: []const u8) bool {
    return hasSeedPrefix(seedName(key) orelse return false, repair_record_name_prefix);
}

fn seedName(key: []const u8) ?[]const u8 {
    if (key.len == 0 or key[0] != internal_keys.user_namespace) return null;
    const kind = (internal_keys.findComponentTerminator(key, 1) orelse return null) + 2;
    if (kind >= key.len or key[kind] != internal_keys.asset_state_kind) return null;
    const name = key[kind + 1 ..];
    if (!std.mem.startsWith(u8, name, "\x00\xff")) return null;
    return name;
}

fn hasSeedPrefix(name: []const u8, comptime prefix: []const u8) bool {
    return seedSuffix(name, prefix) != null;
}

fn seedSuffix(name: []const u8, comptime prefix: []const u8) ?[]const u8 {
    const encoded = comptime blk: {
        var bytes: [internal_keys.encodedBodyLen(prefix)]u8 = undefined;
        _ = internal_keys.encodeBody(&bytes, prefix);
        break :blk bytes;
    };
    if (std.mem.startsWith(u8, name, &encoded)) {
        const end = internal_keys.findComponentTerminator(name, encoded.len) orelse return null;
        if (end > encoded.len and end + 2 == name.len) return name[encoded.len..end];
    }
    return null;
}

const partial_magic = "antfly-partial-extraction-v1\x00";
const repair_sequence_tag = "PR02";
const repair_header_size = 40 + repair_sequence_tag.len + 8;
const repair_record_name_prefix = "\x00page-repairs\x00";

pub fn repairKeyAlloc(alloc: Allocator, doc_key: []const u8, extraction_name: []const u8) ![]u8 {
    return extractionPageRecordKey(alloc, doc_key, extraction_name, repair_record_name_prefix);
}

fn extractionPageRecordKey(alloc: Allocator, doc_key: []const u8, extraction_name: []const u8, prefix: []const u8) ![]u8 {
    var list = std.ArrayListUnmanaged(u8).empty;
    defer list.deinit(alloc);
    try internal_keys.appendDocumentPrefix(&list, alloc, doc_key);
    try list.append(alloc, internal_keys.asset_state_kind);
    const name = try std.mem.concat(alloc, u8, &.{ prefix, extraction_name });
    defer alloc.free(name);
    try internal_keys.appendEncodedComponent(&list, alloc, name);
    return try list.toOwnedSlice(alloc);
}

/// The canonical seed value when the record names exactly this source;
/// borrows from `record`.
pub fn partialExtractionSeed(record: ?[]const u8, source_url: []const u8, config_json: []const u8) ?[]const u8 {
    const bytes = record orelse return null;
    if (bytes.len <= partial_magic.len + 32 or !std.mem.eql(u8, bytes[0..partial_magic.len], partial_magic)) return null;
    const expected = extractionSourceDigest(source_url, config_json);
    if (!std.mem.eql(u8, bytes[partial_magic.len..][0..32], &expected)) return null;
    return bytes[partial_magic.len + 32 ..];
}

// The revision covers both the source binding and every repaired page. Its
// fixed-size prefix can be checked under the publication transaction.
pub const RepairRevision = struct { digest: [32]u8, acceptance: u64 };
/// The binding and one byte of JSON suffice for checking the source and
/// pending generation; completed replays do not copy the accumulated pages.
pub const repair_probe_bytes = repair_header_size + partial_magic.len + 32 + 1;

pub fn repairRevision(record: ?[]const u8) !?RepairRevision {
    const bytes = record orelse return null;
    const offset = try repairPayloadOffset(bytes);
    return .{ .digest = bytes[0..32].*, .acceptance = if (offset == 40) 0 else std.mem.readInt(u64, bytes[44..52], .little) };
}

fn repairPayloadOffset(bytes: []const u8) !usize {
    if (bytes.len <= 40) return error.InvalidArtifactSeed;
    if (std.mem.startsWith(u8, bytes[40..], partial_magic)) return 40;
    if (bytes.len <= repair_header_size or !std.mem.eql(u8, bytes[40..][0..4], repair_sequence_tag)) return error.InvalidArtifactSeed;
    return repair_header_size;
}

pub fn stampRepairSequence(record: []u8, sequence: u64) !void {
    if (try repairPayloadOffset(record) == repair_header_size)
        std.mem.writeInt(u64, record[44..52], sequence, .little);
}

/// A pending review and a reprocess both target generation + 1. Let the
/// accepted operation publish before another writer claims that generation.
/// A reprocess may still retry its own failed work when there is no repair.
pub fn checkPublicationSlot(a: Allocator, read: anytype, key: []const u8, name: []const u8, producer_json: []const u8, generation: u64, review_execution: ?[]const u8) !void {
    const intents = @import("artifact_reprocess_intent.zig");
    const id = try intents.keyAlloc(a, key, name);
    defer a.free(id);
    const current = read.get(id) catch |err| if (err == error.NotFound) return else return err;
    if (!try intents.pending(current, producer_json, generation)) return;
    const record = if (review_execution == null) blk: {
        const repair_id = try repairKeyAlloc(a, key, name);
        defer a.free(repair_id);
        break :blk read.get(repair_id) catch |err| if (err == error.NotFound) return else return err;
    } else null;
    const receipt_id = try intents.receiptKeyAlloc(a, key, name);
    defer a.free(receipt_id);
    const receipt = read.get(receipt_id) catch |err| if (err == error.NotFound) return error.VersionConflict else return err;
    const sequence = intents.receiptSequence(receipt, current) orelse return error.VersionConflict;
    if (review_execution) |policy| {
        // A terminal rejection did not claim the generation. A guarded
        // correction replaces its receipt, fencing every old attempt.
        if (intents.terminalError(receipt) != null or
            try intents.legacyRejection(a, read, key, name, receipt, sequence)) return;
        // A superseded model job cannot publish. Do not let its abandoned
        // generation block the next correction. Missing evidence fails shut.
        if (!try intents.sourceSuperseded(a, read, key, receipt, sequence) and
            try intents.stillApplies(a, receipt, producer_json, policy)) return error.VersionConflict;
    } else if (try repairPending(record.?, generation, sequence)) return error.VersionConflict;
}

test "content aware OCR model rotation releases only superseded slots to transcript reviewers" {
    const intents = @import("artifact_reprocess_intent.zig");
    const Reader = struct {
        id: []const u8,
        target: []const u8,
        receipt: ?[]const u8,
        primary: []const u8,
        revision: [8]u8 = @splat(0),
        pub fn get(self: *@This(), key: []const u8) error{ NotFound, ReadFailed }![]const u8 {
            if (std.mem.eql(u8, self.id, key)) return self.target;
            if (std.mem.eql(u8, key, self.primary)) return &self.revision;
            return self.receipt orelse error.NotFound;
        }
    };
    const a = std.testing.allocator;
    const active =
        \\{"ocr_reader_model":"new"}
    ;
    const other =
        \\{"ocr_reader_model":"later"}
    ;
    const binding = @import("types.zig").ModelRotation.bind(false, "old", "recipe", "new", "");
    const selected = try intents.ModelSelection.init(binding, .all, 0);
    const target = intents.modelTarget("recipe", 4);
    var receipt = intents.modelReceipt(&target, selected.encode());
    try intents.stampReceipt(&receipt, 5);
    const primary = try @import("artifact_producer_readiness.zig").localPrimaryRevisionKeyAlloc(a, "doc");
    defer a.free(primary);
    var read = Reader{ .id = try intents.keyAlloc(a, "doc", "pdf"), .target = &target, .receipt = &receipt, .primary = primary };
    std.mem.writeInt(u64, &read.revision, 5, .little);
    defer a.free(read.id);
    try std.testing.expectError(error.VersionConflict, checkPublicationSlot(a, &read, "doc", "pdf", "recipe", 3, active));
    var buffer: intents.RetryBuffer = undefined;
    const failed = intents.failedInto(&buffer, &receipt, 5, "OcrEvidenceRegression").?;
    read.receipt = failed;
    try std.testing.expectEqualStrings("OcrEvidenceRegression", intents.terminalError(failed).?.slice());
    try std.testing.expect(intents.observeRetry(failed) == null);
    try std.testing.expect(intents.modelSelection(failed) != null);
    try std.testing.expectError(error.EnrichmentSourceChanged, intents.requireSequence(&read, "receipt", 5));
    var late: intents.RetryBuffer = undefined;
    try std.testing.expect(intents.retryInto(&late, failed, 5, .{ .reason = .transient, .retry_at_ms = 42 }) == null);
    try checkPublicationSlot(a, &read, "doc", "pdf", "recipe", 3, active);
    read.receipt = &receipt;
    try checkPublicationSlot(a, &read, "doc", "pdf", "recipe", 3, other);
    std.mem.writeInt(u64, &read.revision, 6, .little);
    try checkPublicationSlot(a, &read, "doc", "pdf", "recipe", 3, active);
    read.receipt = null;
    try std.testing.expectError(error.VersionConflict, checkPublicationSlot(a, &read, "doc", "pdf", "recipe", 3, other));
}

pub fn repairPending(record: []const u8, generation: u64, receipt_sequence: u64) !bool {
    const offset = try repairPayloadOffset(record);
    if (std.mem.readInt(u64, record[32..40], .little) != generation) return false;
    // Old records used generation alone. A newly accepted full reprocess
    // supersedes a repair even when both target the same next generation.
    return if (offset == 40) receipt_sequence == 0 else std.mem.readInt(u64, record[44..52], .little) == receipt_sequence;
}

pub fn repairSeed(record: ?[]const u8, url: []const u8, config: []const u8) !?[]const u8 {
    const bytes = record orelse return null;
    return partialExtractionSeed(bytes[try repairPayloadOffset(bytes)..], url, config);
}

/// Accumulate independently submitted page repairs for this exact source and
/// recipe. The latest accepted repair replaces only its named pages.
pub fn mergeRepairAlloc(alloc: Allocator, old: ?[]const u8, url: []const u8, config: []const u8, value: []const u8) ![]u8 {
    const limit = @import("commit_requirements.zig").max_output_bytes;
    if (value.len > limit) return error.CommitRequirementTooLarge;
    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();
    const a = arena.allocator();
    var next = try std.json.parseFromSliceLeaky(std.json.Value, a, value, .{ .parse_numbers = false });
    const guard = (try artifact_seeds.extractionRepair(next)) orelse return error.InvalidArtifactSeed;
    const items = next.object.getPtr("units") orelse return error.InvalidArtifactSeed;
    if (items.* != .array or items.array.items.len == 0) return error.InvalidArtifactSeed;
    var numbers: std.AutoHashMapUnmanaged(u32, void) = .empty;
    for (items.array.items) |*page| {
        try numbers.put(a, try artifact_seeds.pageNumber(page.*), {});
        if (page.object.contains("review") or page.object.contains("transcript")) try page.object.put(a, "_review_generation", .{ .number_string = try std.fmt.allocPrint(a, "{d}", .{guard.generation}) });
    }
    if (try repairSeed(old, url, config)) |raw| {
        const prev = try std.json.parseFromSliceLeaky(std.json.Value, a, raw, .{ .parse_numbers = false });
        const prior = (try artifact_seeds.extractionRepair(prev)) orelse return error.InvalidArtifactSeed;
        if (std.mem.eql(u8, prior.source_fingerprint, guard.source_fingerprint)) {
            const prior_units = prev.object.get("units") orelse return error.InvalidArtifactSeed;
            if (prior_units != .array) return error.InvalidArtifactSeed;
            for (prior_units.array.items) |page| {
                if (!numbers.contains(try artifact_seeds.pageNumber(page))) try items.array.append(page);
            }
        }
    }
    if (items.array.items.len > artifact_seeds.max_extraction_units) return error.InvalidArtifactSeed;
    // The accumulated record is a single replicated mutation. Bound it even
    // when many individually admissible page repairs arrive over time.
    var out: std.Io.Writer.Allocating = .init(alloc);
    defer out.deinit();
    out.writer.splatByteAll(0, 40) catch return error.OutOfMemory;
    out.writer.writeAll(repair_sequence_tag) catch return error.OutOfMemory;
    out.writer.splatByteAll(0, 8) catch return error.OutOfMemory;
    out.writer.writeAll(partial_magic) catch return error.OutOfMemory;
    out.writer.writeAll(&extractionSourceDigest(url, config)) catch return error.OutOfMemory;
    std.json.Stringify.value(next, .{}, &out.writer) catch return error.OutOfMemory;
    if (out.written().len > limit) return error.CommitRequirementTooLarge;
    const bytes = try out.toOwnedSlice();
    std.crypto.hash.sha2.Sha256.hash(bytes[repair_header_size..], bytes[0..32], .{});
    std.mem.writeInt(u64, bytes[32..40], guard.generation, .little);
    return bytes;
}

const extraction_magic = "antfly-seeded-extraction-v1\x00";
fn extractionSourceDigest(source_url: []const u8, config_json: []const u8) [32]u8 {
    var hasher = std.crypto.hash.sha2.Sha256.init(.{});
    for ([_][]const u8{ extraction_magic, source_url, config_json }) |part| {
        var length: [8]u8 = undefined;
        std.mem.writeInt(u64, &length, part.len, .little);
        hasher.update(&length);
        hasher.update(part);
    }
    var digest: [32]u8 = undefined;
    hasher.final(&digest);
    return digest;
}
fn jsonU32(value: std.json.Value) !u32 {
    return switch (value) {
        .integer => |i| std.math.cast(u32, i) orelse error.InvalidArtifactSeed,
        .number_string => |s| std.fmt.parseInt(u32, s, 10) catch error.InvalidArtifactSeed,
        else => error.InvalidArtifactSeed,
    };
}

pub const ExtractionRepair = struct { generation: u64, source_fingerprint: []const u8 };

pub fn extractionRepair(value: std.json.Value) !?ExtractionRepair {
    if (value != .object) return null;
    const repair = value.object.get("repair") orelse return null;
    if (repair != .object or repair.object.count() != 2) return error.InvalidArtifactSeed;
    const generation = try jsonU64(repair.object.get("generation") orelse return error.InvalidArtifactSeed);
    const fingerprint = repair.object.get("source_fingerprint") orelse return error.InvalidArtifactSeed;
    if (generation == 0 or fingerprint != .string or fingerprint.string.len == 0 or fingerprint.string.len > 512) return error.InvalidArtifactSeed;
    return .{ .generation = generation, .source_fingerprint = fingerprint.string };
}

pub fn pageNumber(page: std.json.Value) !u32 {
    if (page != .object) return error.InvalidArtifactSeed;
    return jsonU32(page.object.get("page_number") orelse return error.InvalidArtifactSeed);
}

fn jsonU64(value: std.json.Value) !u64 {
    return switch (value) {
        .integer => |i| std.math.cast(u64, i) orelse error.InvalidArtifactSeed,
        .number_string => |text| std.fmt.parseInt(u64, text, 10) catch error.InvalidArtifactSeed,
        else => error.InvalidArtifactSeed,
    };
}

pub fn storedTranscript(item: std.json.Value, generation: u64) !Edit {
    const number = try pageNumber(item);
    if (item.object.count() != 3) return error.InvalidArtifactSeed;
    const previous = try jsonU64(item.object.get("_review_generation") orelse return error.InvalidArtifactSeed);
    if (previous > generation) return error.InvalidArtifactSeed;
    return Edit.decode(item.object.get("transcript") orelse return error.InvalidArtifactSeed, number, previous);
}

pub fn transcript(value: std.json.Value, stored: bool) !Edit {
    const guard = try extractionRepair(value) orelse return error.InvalidArtifactSeed;
    if (value.object.count() != 2) return error.InvalidArtifactSeed;
    const pages = value.object.get("units") orelse return error.InvalidArtifactSeed;
    if (pages != .array or pages.array.items.len == 0 or (!stored and pages.array.items.len != 1)) return error.InvalidArtifactSeed;
    // mergeRepairAlloc writes the current edit first. Prior pages persist
    // in the accumulated record, already bound in the published siblings.
    const item = pages.array.items[0];
    const number = try pageNumber(item);
    if (item.object.count() != @as(usize, if (stored) 3 else 2)) return error.InvalidArtifactSeed;
    if (stored and try jsonU64(item.object.get("_review_generation") orelse return error.InvalidArtifactSeed) != guard.generation) return error.InvalidArtifactSeed;
    return Edit.decode(item.object.get("transcript") orelse return error.InvalidArtifactSeed, number, guard.generation);
}

const types = @import("mutation_values.zig");
const intent = @import("artifact_reprocess_intent.zig");
const completion = @import("enrichment/document_extraction_completion.zig");
const document = @import("enrichment/document_extraction.zig");
const execution = @import("execution_resources.zig");

/// The only packet of this version is generated inside transaction prepare.
/// Public callers cannot supply resolved repair effects.
pub const repair_packet_version = 2;

pub fn path(raw: []const u8) !?[]const u8 {
    const key = if (std.mem.startsWith(u8, raw, "$.")) raw[2..] else raw;
    if (std.mem.eql(u8, key, "_artifacts")) return error.InvalidArgument;
    const prefix = "_artifacts.";
    if (!std.mem.startsWith(u8, key, prefix)) return null;
    const name = key[prefix.len..];
    if (name.len == 0 or name.len > 512 or std.mem.indexOfAny(u8, name, ".\x00") != null) return error.InvalidArgument;
    return name;
}

/// Restrict the stable branch to the transcript subset of main's seed API.
/// A single source transform is a participant in a normal multi-table commit.
pub fn request(req: anytype) !?types.TransformOp {
    for (req.transforms) |transform| for (transform.operations) |op| {
        if (try path(op.path) == null) continue;
        if (req.transforms.len != 1 or transform.operations.len != 1 or transform.upsert or op.op != .set or
            req.writes.len != 0 or req.deletes.len != 0 or req.graph_writes.len != 0 or req.graph_deletes.len != 0 or
            req.commit_requires != null or req.prepared_enrichments_json != null) return error.InvalidArgument;
        for (req.predicates) |predicate| if (std.mem.eql(u8, predicate.key, transform.key) and predicate.expected_version != 0) return op;
        return error.VersionConflict;
    };
    return null;
}

pub fn prepare(a: Allocator, core: anytype, op: types.TransformOp, rows: []const types.BatchWrite) ![3]types.BatchWrite {
    if (rows.len != 1) return error.VersionConflict;
    const row = rows[0];
    const name = try path(op.path) orelse return error.InvalidArgument;
    const raw = op.value_json orelse return error.InvalidArgument;
    if (raw.len > @import("commit_requirements.zig").max_output_bytes) return error.CommitRequirementTooLarge;
    const envelope = try std.json.parseFromSliceLeaky(std.json.Value, a, raw, .{ .parse_numbers = false });
    if (envelope != .object or envelope.object.count() != 1) return error.InvalidArgument;
    const seed = envelope.object.get("value") orelse return error.InvalidArgument;
    const edit = transcript(seed, false) catch return error.InvalidArgument;
    const guard = (try extractionRepair(seed)).?;
    const cfg = blk: {
        core.index_manager.catalog_mutex.lockShared();
        defer core.index_manager.catalog_mutex.unlockShared();
        const stored = core.index_manager.getEnrichment(.asset, name) orelse return error.InvalidArgument;
        break :blk try @import("catalog/enrichment_catalog.zig").EnrichmentConfig.clone(a, stored.*);
    };
    if (cfg.source_field.len == 0 or cfg.source_template.len != 0 or cfg.source_artifact_name.len != 0 or cfg.group_source_json.len != 0 or cfg.neighbor_context_json.len != 0)
        return error.InvalidArgument;
    const producer = try @import("enrichment/asset_producer.zig").parseProducerConfig(a, cfg.producer_json);
    if (producer.type != .document_extraction) return error.InvalidArgument;
    var config = try document.parseConfig(a, producer.config_json);
    if (!try @import("artifact_inventory.zig").Catalogs.requiresRetainedReplay(a, cfg.producer_json)) return error.InvalidArgument;
    if (!config.content_aware or !config.pinned_ocr_reader or config.ocr_mode != .auto) return error.InvalidArgument;
    try document.applySourceMetadataFromJson(a, &config, row.value);
    const body = try std.json.parseFromSliceLeaky(std.json.Value, a, row.value, .{ .parse_numbers = false });
    const source = @import("enrichment/enrichment_types.zig").sourceFieldValue(body, cfg.source_field, false);
    if (source != .string) return error.InvalidArgument;
    const url = source.string;
    if (try document.metadataFingerprintAlloc(a, url, producer.config_json, config)) |fingerprint| {
        if (!std.mem.eql(u8, guard.source_fingerprint, fingerprint)) return error.VersionConflict;
    }
    const manifest_key = try internal_keys.artifactNamedPrefixAlloc(a, row.key, "asset", name);
    // Validate the selected root and page on one read. A retired physical
    // row can remain after an ordered publication replaces its generation.
    const generations = @import("artifact_extraction_generation.zig");
    var read = try core.store.beginReadTxnWithBlockCacheAdmission(.transient);
    defer read.abort();
    var root_input = try generations.captureInput(a, &read, manifest_key);
    defer root_input.deinit();
    const manifest = root_input.value orelse return error.VersionConflict;
    const h = (try completion.parseHeader(a, manifest)).value;
    if (h.generation != edit.generation or !try edit.acceptsManifest(&h) or
        !std.mem.eql(u8, h._parent_doc_key, row.key) or !std.mem.eql(u8, h._artifact_name, name) or
        !std.mem.eql(u8, h.pdf_sha256 orelse return error.VersionConflict, edit.pdf_sha256)) return error.VersionConflict;
    const pages = completion.repairPageCountFromHeader(&h, url, guard.source_fingerprint) orelse return error.VersionConflict;
    const state_key = try extractionPageRecordKey(a, row.key, name, "");
    const state = read.get(state_key) catch |err| if (err == error.NotFound) return error.VersionConflict else return err;
    if (pages < edit.page or !try completion.repairStateMatches(a, state, guard.source_fingerprint, pages)) return error.VersionConflict;
    const id = try std.fmt.allocPrint(a, "page:{d:0>6}", .{edit.page});
    var unit_input = try generations.captureInput(a, &read, try internal_keys.documentUnitArtifactKeyAlloc(a, row.key, name, id));
    defer unit_input.deinit();
    const unit = unit_input.value orelse return error.VersionConflict;
    edit.validatePage(a, unit, row.key, name, id, url) catch |err| switch (err) {
        error.OutOfMemory => return err,
        else => return error.VersionConflict,
    };
    const intent_key = try intent.keyAlloc(a, row.key, name);
    try checkPublicationSlot(a, &read, row.key, name, cfg.producer_json, h.generation, cfg.execution_json);
    const repair_key = try repairKeyAlloc(a, row.key, name);
    const previous = read.get(repair_key) catch |err| if (err == error.NotFound) null else return err;
    const merged = try mergeRepairAlloc(a, previous, url, producer.config_json, try std.json.Stringify.valueAlloc(a, seed, .{}));
    const encoded = intent.encodeExtraction(cfg.producer_json, try std.math.add(u64, h.generation, 1), false);
    return .{
        .{ .key = repair_key, .value = merged },
        .{ .key = intent_key, .value = try a.dupe(u8, &encoded) },
        .{ .key = try intent.receiptKeyAlloc(a, row.key, name), .value = try a.dupe(u8, &intent.newReceipt(&encoded)) },
    };
}

pub fn buildPacket(a: Allocator, core: anytype, writes: []const types.BatchWrite, op: types.TransformOp, key: []const u8) !execution.PreparedEnrichments {
    // The stored repair, intent and receipt are inputs to the asset producer.
    // Preserve the replay reference across prepare, restart and resolution.
    const name = (try path(op.path)) orelse return error.InvalidArgument;
    const pending = try a.alloc(@import("enrichment/enrichment_types.zig").GeneratedEnrichmentRef, 1);
    pending[0] = .{ .kind = .asset, .index_name = name, .artifact_name = name, .doc_key = key };
    var view = try core.index_manager.acquireWritePlanSnapshot();
    defer view.release();
    return .{
        .version = repair_packet_version,
        .request_digest = @splat(0),
        .catalog_digest = (view.plan().artifact_catalogs orelse return error.ArtifactCatalogDrift).digest(),
        .writes = &.{},
        .deletes = &.{},
        .guards = &.{},
        .artifact_writes = writes,
        .artifact_deletes = &.{},
        .pending = pending,
        .coverage = &.{},
        .producers = &.{},
    };
}
