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

//! Durable record of an accepted chunk-collection seed (#1791).
//!
//! A chunk producer has no input-identity record of its own: it re-chunks
//! every revision it processes. A seeded collection therefore records the
//! input it was accepted for (the producer's source text and chunker
//! configuration) together with the seeded chunks. Every chunk preparation
//! path (synchronous preparation and the replay worker) consults the record
//! before running the chunker: while the input is unchanged the seeded set is
//! the producer's output, so unrelated edits and replays keep it. A changed
//! input or chunker configuration no longer matches, and the chunker runs as
//! usual. A `null` seed deletes the record.
//!
//! The record lives in the document's asset-state family under a name no
//! enrichment can declare, so document deletion, backup and restore carry it
//! with the document.
const std = @import("std");
const record_reader = @import("antfly-json").records;
const Allocator = std.mem.Allocator;
const internal_keys = @import("../internal_keys.zig");
const artifact_seeds = @import("artifact_seeds.zig");

const magic = "antfly-seeded-chunks-v1\x00";
const record_name_prefix = "\x00seeded-chunks\x00";

/// These records are inputs consumed by producers independently of the primary
/// document. Output-only provenance markers must not invalidate their own work.
pub fn isProducerInputKey(key: []const u8) bool {
    const name = seedName(key) orelse return false;
    inline for (.{ record_name_prefix, unit_record_name_prefix, vectors_record_name_prefix, partial_record_name_prefix, repair_record_name_prefix, extraction_record_name_prefix }) |prefix| {
        if (hasSeedPrefix(name, prefix)) return true;
    }
    return false;
}

/// Validate a persisted input without materializing its vectors or JSON tree.
/// The producer checks the digest against its live source and recipe on use.
pub fn validateProducerInput(alloc: Allocator, key: []const u8, bytes: []const u8) !void {
    const name = seedName(key) orelse return error.InvalidBackupRequest;
    if (hasSeedPrefix(name, vectors_record_name_prefix)) {
        if (bytes.len < vectors_header_len or !std.mem.startsWith(u8, bytes, vectors_magic) or
            bytes[vectors_magic.len + 32] > 1) return error.InvalidBackupRequest;
        const dims = std.mem.readInt(u32, bytes[vectors_header_len - 8 ..][0..4], .little);
        const count = std.mem.readInt(u32, bytes[vectors_header_len - 4 ..][0..4], .little);
        if (dims == 0 or dims > artifact_seeds.max_vector_dims or count > artifact_seeds.max_staged_seed_chunks or
            bytes.len != (stagedVectorRecordSize(dims, count) orelse return error.InvalidBackupRequest))
            return error.InvalidBackupRequest;
        var at: usize = vectors_header_len;
        var last: ?u32 = null;
        for (0..count) |_| {
            const id = std.mem.readInt(u32, bytes[at..][0..4], .little);
            if (last) |prev| if (id <= prev) return error.InvalidBackupRequest;
            last = id;
            at += 4;
            for (0..dims) |_| {
                const value: f32 = @bitCast(std.mem.readInt(u32, bytes[at..][0..4], .little));
                if (!std.math.isFinite(value)) return error.InvalidBackupRequest;
                at += 4;
            }
        }
        return;
    }
    if (hasSeedPrefix(name, extraction_record_name_prefix)) {
        if (bytes.len <= extraction_magic.len + 32 or !std.mem.startsWith(u8, bytes, extraction_magic))
            return error.InvalidBackupRequest;
        return;
    }
    if (hasSeedPrefix(name, record_name_prefix)) {
        const chunks = scalarPayload(bytes) orelse return error.InvalidBackupRequest;
        if (chunks.len == 0 or chunks[0] != '[' or !try std.json.validate(alloc, chunks)) return error.InvalidBackupRequest;
        return;
    }
    const is_unit = hasSeedPrefix(name, unit_record_name_prefix);
    const is_repair = hasSeedPrefix(name, repair_record_name_prefix);
    if (!is_unit and !is_repair and !hasSeedPrefix(name, partial_record_name_prefix)) return error.InvalidBackupRequest;
    const record = if (is_repair) bytes[(repairPayloadOffset(bytes) catch return error.InvalidBackupRequest)..] else bytes;
    if (is_repair and !std.mem.eql(u8, bytes[0..32], &chunkRecordDigest(record))) return error.InvalidBackupRequest;
    const prefix: []const u8 = if (is_unit) unit_magic else partial_magic;
    if (record.len <= prefix.len + 32 or !std.mem.startsWith(u8, record, prefix)) return error.InvalidBackupRequest;
    const json = record[prefix.len + 32 ..];
    if (json[0] != '{' or !try std.json.validate(alloc, json)) return error.InvalidBackupRequest;
}

pub fn isRepairKey(key: []const u8) bool {
    return hasSeedPrefix(seedName(key) orelse return false, repair_record_name_prefix);
}

/// A complete replacement supplies a physical extraction inventory and
/// clears the old replay receipt. Partial pages clear the receipt but
/// deliberately keep the prior directory until their generation commits.
/// Match the encoded document and producer together (including binary
/// keys). A private generation may outlive a delete and recreation.
pub fn replacedHeads(a: Allocator, txn: anytype, store: *@import("../docstore.zig").DocStore, writes: anytype, deletes: []const []const u8, buffers: anytype) !void {
    const publication = @import("artifact_publication.zig");
    const active = (try publication.authority(txn)) orelse return;
    if (!try @import("artifact_catalog_activation.zig").repairFenced(txn, active)) return;
    var states = std.StringHashMapUnmanaged([]const u8).empty;
    defer states.deinit(a);
    for (writes) |write| {
        if (assetStateName(write.key) == null) continue;
        try states.put(a, write.key, write.value);
    }
    const Txn = @import("../docstore.zig").DocStore.Txn;
    var scan: ?Txn = null;
    defer if (scan) |*read| read.abort();
    var cursor: ?Txn.CursorAdapter = null;
    defer if (cursor) |*rows| rows.close();
    var retiring = @import("document_extraction_merge.zig").Members{ .entries = deletes };
    defer retiring.deinit(a);
    for (deletes) |receipt| {
        if (!internal_keys.isAssetReprocessReceiptKey(receipt)) continue;
        const kind = internal_keys.findComponentTerminator(receipt, 1).? + 2;
        const key = try a.dupe(u8, receipt);
        var owned = true;
        defer if (owned) a.free(key);
        key[kind] = internal_keys.asset_state_kind;
        const replacement = states.fetchRemove(key) orelse continue;
        key[kind] = internal_keys.extraction_generation_head_kind;
        if (!try txn.contains(key)) continue;
        if (scan == null) {
            scan = try store.beginCurrentScanTxn();
            cursor = try scan.?.openPhysicalKeyCursorAdapter();
        }
        try retireShadowedUnits(a, &cursor.?, key, kind, replacement.value, &retiring, buffers);
        try buffers.owned_delete_keys.append(a, key);
        owned = false;
        try buffers.delete_keys.append(a, key);
    }
}

/// Removing a directory restores physical point reads. A previous shrink
/// may have hidden rows absent from the last logical inventory. At this
/// transition only, seek their exact prefix under the apply lock. Borrow
/// keys and keep only extra tombstones, including across old seed packets.
fn retireShadowedUnits(a: Allocator, cursor: anytype, head: []const u8, kind: usize, state: []const u8, retiring: *@import("document_extraction_merge.zig").Members, buffers: anytype) !void {
    var prefix: std.ArrayList(u8) = .empty;
    defer prefix.deinit(a);
    try prefix.ensureTotalCapacity(a, head.len + internal_keys.encodedComponentLen("asset") + 1);
    prefix.appendSliceAssumeCapacity(head[0..kind]);
    prefix.appendAssumeCapacity(internal_keys.artifact_kind);
    try internal_keys.appendEncodedComponent(&prefix, a, "asset");
    prefix.appendSliceAssumeCapacity(head[kind + 1 ..]);
    prefix.appendAssumeCapacity(internal_keys.document_unit_record_kind);
    var row = (try cursor.seekAtOrAfter(prefix.items)) orelse return;
    if (!std.mem.startsWith(u8, row.key, prefix.items)) return;
    const inventory = try record_reader.parseFromSlice(struct { unit_keys: []const []const u8 }, a, state, .{ .ignore_unknown_fields = true });
    defer inventory.deinit();
    var current = @import("document_extraction_merge.zig").Members{ .entries = inventory.value.unit_keys };
    defer current.deinit(a);
    var i: usize = 0;
    while (std.mem.startsWith(u8, row.key, prefix.items)) : (i += 1) {
        if (internal_keys.isDocumentUnitArtifactRecordKey(row.key) and
            !try current.contains(a, i, row.key) and !try retiring.contains(a, i, row.key))
        {
            try buffers.owned_delete_keys.ensureUnusedCapacity(a, 1);
            try buffers.delete_keys.ensureUnusedCapacity(a, 1);
            const key = try a.dupe(u8, row.key);
            buffers.owned_delete_keys.appendAssumeCapacity(key);
            buffers.delete_keys.appendAssumeCapacity(key);
        }
        row = (try cursor.next()) orelse break;
    }
}

pub fn isScalarSeedKey(key: []const u8) bool {
    return hasSeedPrefix(seedName(key) orelse return false, record_name_prefix);
}

fn assetStateName(key: []const u8) ?[]const u8 {
    if (key.len == 0 or key[0] != internal_keys.user_namespace) return null;
    const kind = (internal_keys.findComponentTerminator(key, 1) orelse return null) + 2;
    if (kind >= key.len or key[kind] != internal_keys.asset_state_kind) return null;
    return key[kind + 1 ..];
}

pub fn isModelState(key: []const u8, value: []const u8) bool {
    if (!@import("enrichment/asset_producer.zig").ModelReceipt.recognized(value)) return false;
    const name = assetStateName(key) orelse return false;
    if (std.mem.startsWith(u8, name, "\x00\xff")) return false;
    const end = internal_keys.findComponentTerminator(name, 0) orelse return false;
    return end > 0 and end + 2 == name.len;
}

fn seedName(key: []const u8) ?[]const u8 {
    const name = assetStateName(key) orelse return null;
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

fn scalarMetadataKey(alloc: Allocator, doc_key: []const u8, prefix: []const u8, chunk_name: []const u8) ![]u8 {
    var list = std.ArrayListUnmanaged(u8).empty;
    defer list.deinit(alloc);
    try internal_keys.appendDocumentPrefix(&list, alloc, doc_key);
    try list.append(alloc, internal_keys.asset_state_kind);
    const name = try std.mem.concat(alloc, u8, &.{ prefix, chunk_name });
    defer alloc.free(name);
    try internal_keys.appendEncodedComponent(&list, alloc, name);
    return try list.toOwnedSlice(alloc);
}

pub fn keyAlloc(alloc: Allocator, doc_key: []const u8, chunk_name: []const u8) ![]u8 {
    return scalarMetadataKey(alloc, doc_key, record_name_prefix, chunk_name);
}

pub fn renderReceiptKey(alloc: Allocator, doc_key: []const u8, name: []const u8) ![]u8 {
    return scalarMetadataKey(alloc, doc_key, "\x00chunk-render-receipt\x00", name);
}

pub fn needsRenderReceipt(config: anytype) bool {
    return std.mem.indexOf(u8, config.source_template, "remote") != null or std.mem.indexOf(u8, config.source_template, "transcribeAudio") != null;
}

/// A producer that actually reused the seed binds its decision to the local
/// template inputs and recipe. Reads can then verify it without a remote call.
pub fn renderReceipt(alloc: Allocator, document: []const u8, config: anytype) ![32]u8 {
    const parsed = try std.json.parseFromSlice(std.json.Value, alloc, document, .{ .parse_numbers = false });
    defer parsed.deinit();
    var buffer: [1024]u8 = undefined;
    var writer: std.Io.Writer.Hashing(std.crypto.hash.sha2.Sha256) = .init(&buffer);
    // A template can observe nested _id fields, precise numbers, and object
    // iteration order. Preserve all three when hashing its logical input.
    try std.json.Stringify.value(parsed.value, .{}, &writer.writer);
    try writer.writer.flush();
    writer.hasher.update(&configDigest(config));
    writer.hasher.update(config.source_template);
    return writer.hasher.finalResult();
}

/// Input identity of a chunk request: its source text and the chunker
/// configuration that would chunk it.
pub fn inputDigest(source_text: []const u8, request: anytype) [32]u8 {
    var hasher = std.crypto.hash.sha2.Sha256.init(.{});
    for ([_][]const u8{ magic, source_text, request.chunker_json }) |part| {
        var length: [8]u8 = undefined;
        std.mem.writeInt(u64, &length, part.len, .little);
        hasher.update(&length);
        hasher.update(part);
    }
    var sizes: [8]u8 = undefined;
    std.mem.writeInt(u32, sizes[0..4], request.chunk_size, .little);
    std.mem.writeInt(u32, sizes[4..8], request.chunk_overlap, .little);
    hasher.update(&sizes);
    var digest: [32]u8 = undefined;
    hasher.final(&digest);
    return digest;
}

pub fn encodeAlloc(alloc: Allocator, digest: [32]u8, items: []const std.json.Value) ![]u8 {
    const json = try std.json.Stringify.valueAlloc(alloc, items, .{});
    defer alloc.free(json);
    return try std.mem.concat(alloc, u8, &.{ magic, &digest, json });
}

pub fn scalarPayload(bytes: []const u8) ?[]const u8 {
    if (bytes.len < magic.len + 32 or !std.mem.startsWith(u8, bytes, magic)) return null;
    return bytes[magic.len + 32 ..];
}

/// Validate the rendered input without decoding a large chunk array.
pub fn payloadForInput(bytes: []const u8, text: []const u8, config: anytype) ?[]const u8 {
    const payload = scalarPayload(bytes) orelse return null;
    const digest = inputDigest(text, config);
    if (!std.mem.eql(u8, bytes[magic.len..][0..32], &digest)) return null;
    return payload;
}

/// The seeded chunk fields as chunker output.
pub fn chunksFromFieldsAlloc(comptime chunker: type, alloc: Allocator, fields: []const artifact_seeds.ChunkFields) ![]chunker.Chunk {
    const chunks = try alloc.alloc(chunker.Chunk, fields.len);
    var initialized: usize = 0;
    errdefer {
        for (chunks[0..initialized]) |*chunk| chunk.deinit(alloc);
        alloc.free(chunks);
    }
    for (fields, chunks) |field, *chunk| {
        chunk.* = .{
            .chunk_id = field.chunk_id,
            .text = try alloc.dupe(u8, field.content),
            .start_offset = field.start_char,
            .end_offset = field.end_char,
            .start_time_ms = field.start_time_ms,
            .end_time_ms = field.end_time_ms,
        };
        if (comptime @hasField(chunker.Chunk, "speaker_index")) chunk.speaker_index = field.speaker;
        initialized += 1;
        if (comptime @hasField(chunker.Chunk, "speakers")) chunk.speakers = @truncate(field.speakers);
        if (comptime @hasField(chunker.Chunk, "speaker_order")) {
            var unseen = field.speakers;
            if (unseen == 0) continue;
            const order = try alloc.alloc(u8, @popCount(unseen));
            chunk.speaker_order = order;
            var count: usize = 0;
            for (field.speaker_labels) |label| {
                const id = try artifact_seeds.parseSpeaker(label);
                const bit = @as(u256, 1) << id;
                if (unseen & bit == 0) continue;
                order[count] = id;
                count += 1;
                unseen &= ~bit;
            }
            if (unseen != 0) order[count] = @intCast(@ctz(unseen));
        }
    }
    return chunks;
}

/// The seeded chunks recorded for exactly this input, or null when the record
/// is absent, foreign, or was accepted for another input.
pub fn chunksForInputAlloc(comptime chunker: type, alloc: Allocator, record: ?[]const u8, source_text: []const u8, request: anytype) !?[]chunker.Chunk {
    const bytes = record orelse return null;
    const payload = payloadForInput(bytes, source_text, request) orelse return null;
    var parsed = std.json.parseFromSlice(std.json.Value, alloc, payload, .{ .parse_numbers = false }) catch |err| switch (err) {
        error.OutOfMemory => return error.OutOfMemory,
        else => return null,
    };
    defer parsed.deinit();
    if (parsed.value != .array) return null;
    const fields = artifact_seeds.decodeChunksAlloc(alloc, parsed.value.array.items, source_text.len) catch |err| switch (err) {
        error.OutOfMemory => return err,
        else => return null,
    };
    defer alloc.free(fields);
    return try chunksFromFieldsAlloc(chunker, alloc, fields);
}

const vectors_magic = "antfly-staged-chunk-vectors-v1\x00";
const vectors_record_name_prefix = "\x00seeded-chunk-vectors\x00";

/// Seeded vectors of a staged chunk collection (above `max_seed_chunks`).
/// Its chunks publish on replay, so the write records the accepted vectors
/// with the chunk record they belong to and the embedder revision they were
/// accepted for. The replay worker uses them in place of embedding while
/// both still match.
pub fn vectorsKeyAlloc(alloc: Allocator, doc_key: []const u8, embedding_name: []const u8) ![]u8 {
    var list = std.ArrayListUnmanaged(u8).empty;
    defer list.deinit(alloc);
    try internal_keys.appendDocumentPrefix(&list, alloc, doc_key);
    try list.append(alloc, internal_keys.asset_state_kind);
    const name = try std.mem.concat(alloc, u8, &.{ vectors_record_name_prefix, embedding_name });
    defer alloc.free(name);
    try internal_keys.appendEncodedComponent(&list, alloc, name);
    return try list.toOwnedSlice(alloc);
}

/// The digest a vectors record binds to: the exact chunk record bytes.
pub fn chunkRecordDigest(record: []const u8) [32]u8 {
    var digest: [32]u8 = undefined;
    std.crypto.hash.sha2.Sha256.hash(record, &digest, .{});
    return digest;
}

const vectors_header_len = vectors_magic.len + 32 + 1 + 32 + 4 + 4;

fn stagedVectorRecordSize(dims: u32, count: usize) ?usize {
    const stride = std.math.cast(usize, 4 + @as(u64, dims) * 4) orelse return null;
    const payload = std.math.mul(usize, count, stride) catch return null;
    return std.math.add(usize, vectors_header_len, payload) catch null;
}

/// `vectors` are unsplit chunk vectors in strictly increasing chunk id
/// order, each `dims` long.
pub fn encodeVectorsAlloc(alloc: Allocator, chunk_record: [32]u8, revision: ?[32]u8, dims: u32, vectors: []const artifact_seeds.ChunkVector) ![]u8 {
    const count = std.math.cast(u32, vectors.len) orelse return error.InvalidArtifactSeed;
    const size = stagedVectorRecordSize(dims, count) orelse return error.InvalidArtifactSeed;
    for (vectors, 0..) |entry, i| {
        if (entry.window_index != null or entry.vector.len != dims) return error.InvalidArtifactSeed;
        if (i > 0 and vectors[i - 1].chunk_id >= entry.chunk_id) return error.InvalidArtifactSeed;
    }
    const out = try alloc.alloc(u8, size);
    var at: usize = 0;
    @memcpy(out[at..][0..vectors_magic.len], vectors_magic);
    at += vectors_magic.len;
    @memcpy(out[at..][0..32], &chunk_record);
    at += 32;
    out[at] = @intFromBool(revision != null);
    at += 1;
    @memcpy(out[at..][0..32], &(revision orelse @as([32]u8, @splat(0))));
    at += 32;
    std.mem.writeInt(u32, out[at..][0..4], dims, .little);
    at += 4;
    std.mem.writeInt(u32, out[at..][0..4], count, .little);
    at += 4;
    for (vectors) |entry| {
        std.mem.writeInt(u32, out[at..][0..4], entry.chunk_id, .little);
        at += 4;
        for (entry.vector) |value| {
            std.mem.writeInt(u32, out[at..][0..4], @bitCast(value), .little);
            at += 4;
        }
    }
    return out;
}

/// A vectors record that matches its chunk record and embedder revision.
pub const StagedVectors = struct {
    bytes: []const u8,
    dims: u32,
    count: u32,

    /// Validates `record` against the chunk record it binds to and the
    /// embedder revision of the replay; null when absent or stale.
    pub fn bind(record: ?[]const u8, chunk_record: ?[]const u8, revision: ?[32]u8, dims: u32) ?StagedVectors {
        const bytes = record orelse return null;
        const chunks = chunk_record orelse return null;
        if (bytes.len < vectors_header_len or !std.mem.eql(u8, bytes[0..vectors_magic.len], vectors_magic)) return null;
        var at: usize = vectors_magic.len;
        if (!std.mem.eql(u8, bytes[at..][0..32], &chunkRecordDigest(chunks))) return null;
        at += 32;
        const has_revision = bytes[at] != 0;
        at += 1;
        if (has_revision != (revision != null)) return null;
        if (revision) |expected| if (!std.mem.eql(u8, bytes[at..][0..32], &expected)) return null;
        at += 32;
        const recorded_dims = std.mem.readInt(u32, bytes[at..][0..4], .little);
        at += 4;
        const count = std.mem.readInt(u32, bytes[at..][0..4], .little);
        if (recorded_dims != dims or bytes.len != (stagedVectorRecordSize(dims, count) orelse return null)) return null;
        return .{ .bytes = bytes, .dims = dims, .count = count };
    }

    /// The seeded vector of `chunk_id`, copied, or null when none was seeded.
    pub fn vectorAlloc(self: StagedVectors, alloc: Allocator, chunk_id: u32) !?[]f32 {
        const entry_len = 4 + @as(usize, self.dims) * 4;
        var low: usize = 0;
        var high: usize = self.count;
        while (low < high) {
            const middle = low + (high - low) / 2;
            const entry = self.bytes[vectors_header_len + middle * entry_len ..][0..entry_len];
            const id = std.mem.readInt(u32, entry[0..4], .little);
            if (id < chunk_id) {
                low = middle + 1;
            } else if (id > chunk_id) {
                high = middle;
            } else {
                const out = try alloc.alloc(f32, self.dims);
                for (out, 0..) |*value, i| value.* = @bitCast(std.mem.readInt(u32, entry[4 + i * 4 ..][0..4], .little));
                return out;
            }
        }
        return null;
    }
};

test "staged chunk vectors bind their chunk record and embedder revision" {
    const alloc = std.testing.allocator;
    var first = [_]f32{ 1, 2 };
    var second = [_]f32{ 3, 4 };
    const vectors = [_]artifact_seeds.ChunkVector{ .{ .chunk_id = 0, .window_index = null, .vector = &first }, .{ .chunk_id = 7, .window_index = null, .vector = &second } };
    const revision: [32]u8 = @splat(9);
    const record = try encodeVectorsAlloc(alloc, chunkRecordDigest("chunks"), revision, 2, &vectors);
    defer alloc.free(record);
    const key = try vectorsKeyAlloc(alloc, "doc", "vectors");
    defer alloc.free(key);
    try validateProducerInput(alloc, key, record);
    const oversized = try encodeVectorsAlloc(alloc, chunkRecordDigest("chunks"), revision, artifact_seeds.max_vector_dims + 1, &.{});
    defer alloc.free(oversized);
    try std.testing.expectError(error.InvalidBackupRequest, validateProducerInput(alloc, key, oversized));
    const bound = StagedVectors.bind(record, "chunks", revision, 2).?;
    const seven = (try bound.vectorAlloc(alloc, 7)).?;
    defer alloc.free(seven);
    try std.testing.expectEqualSlices(f32, &second, seven);
    try std.testing.expect((try bound.vectorAlloc(alloc, 3)) == null);
    try std.testing.expect(StagedVectors.bind(record, "other chunks", revision, 2) == null);
    try std.testing.expect(StagedVectors.bind(record, "chunks", null, 2) == null);
    try std.testing.expect(StagedVectors.bind(record, "chunks", revision, 3) == null);
    const unordered = [_]artifact_seeds.ChunkVector{ vectors[1], vectors[0] };
    try std.testing.expectError(error.InvalidArtifactSeed, encodeVectorsAlloc(alloc, chunkRecordDigest("chunks"), revision, 2, &unordered));
    const max = std.math.maxInt(u32);
    std.mem.writeInt(u32, record[vectors_header_len - 8 ..][0..4], max, .little);
    std.mem.writeInt(u32, record[vectors_header_len - 4 ..][0..4], max, .little);
    try std.testing.expect(StagedVectors.bind(record, "chunks", revision, max) == null);
    var windowed = vectors;
    windowed[1].window_index = 1;
    try std.testing.expectError(error.InvalidArtifactSeed, encodeVectorsAlloc(alloc, chunkRecordDigest("chunks"), revision, 2, &windowed));
}

const partial_magic = "antfly-partial-extraction-v1\x00";
const repair_sequence_tag = "PR02";
const repair_header_size = 40 + repair_sequence_tag.len + 8;
const repair_record_name_prefix = "\x00page-repairs\x00";
const partial_record_name_prefix = "\x00partial-extraction\x00";

/// Seeded pages of a partial document extraction, bound to the source URL and
/// extraction configuration they were accepted for. The extraction producer
/// extracts the document and uses these pages in place of its own.
pub fn partialExtractionKeyAlloc(alloc: Allocator, doc_key: []const u8, extraction_name: []const u8) ![]u8 {
    return extractionPageRecordKey(alloc, doc_key, extraction_name, partial_record_name_prefix);
}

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

pub fn encodePartialExtractionAlloc(alloc: Allocator, source_url: []const u8, config_json: []const u8, seed_json: []const u8) ![]u8 {
    const digest = extractionSourceDigest(source_url, config_json);
    return try std.mem.concat(alloc, u8, &.{ partial_magic, &digest, seed_json });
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

/// Upgrade only paired repair receipts, before any store write borrows
/// their values. Index borrowed keys once. A packet can span many documents
/// and producers, in any order. Never copy or hash the accumulated pages.
pub fn orderRepairReceipts(a: Allocator, writes: []@import("types.zig").BatchWrite, entry: @import("types.zig").OrderedApplyReceipt) !bool {
    const intent = @import("artifact_reprocess_intent.zig");
    var receipts: std.StringHashMapUnmanaged(*@import("types.zig").BatchWrite) = .empty;
    defer receipts.deinit(a);
    for (writes) |*write| {
        if (internal_keys.isAssetReprocessReceiptKey(write.key)) try receipts.put(a, write.key, write);
    }
    var key: std.ArrayList(u8) = .empty;
    defer key.deinit(a);
    var paired = false;
    for (writes) |write| {
        const name = seedName(write.key) orelse continue;
        const producer = seedSuffix(name, repair_record_name_prefix) orelse continue;
        // Reuse the encoded document and producer components, including
        // any escaped NULs. Only the record kind and seed prefix change.
        key.clearRetainingCapacity();
        try key.appendSlice(a, write.key[0 .. write.key.len - name.len - 1]);
        try key.append(a, internal_keys.asset_reprocess_receipt_kind);
        try key.appendSlice(a, producer);
        try key.appendSlice(a, name[name.len - 2 ..]);
        const receipt = receipts.get(key.items) orelse return error.InvalidArtifactSeed;
        const revision = (try repairRevision(write.value)).?;
        const ordered = try intent.orderedRepairReceipt(receipt.value, revision.digest, entry.index);
        const owned = try a.dupe(u8, &ordered);
        a.free(receipt.value);
        receipt.value = owned;
        paired = true;
    }
    return paired;
}

pub fn stampRepairSequence(record: []u8, sequence: u64) !void {
    if (try repairPayloadOffset(record) == repair_header_size)
        std.mem.writeInt(u64, record[44..52], sequence, .little);
}

// Both encodings include at least the magic after the original 40 bytes.
// This also covers the current sequence header and the first payload byte.
const RepairHeader = [40 + partial_magic.len]u8;

/// Read from the caller's pinned snapshot. A range-capable store need
/// only fetch the header. Release other stores' value pins immediately.
pub fn readRepairHeader(a: Allocator, txn: anytype, key: []const u8) !RepairHeader {
    const size = @sizeOf(RepairHeader);
    if (comptime @hasDecl(@TypeOf(txn.*), "openReadScope")) {
        var scope = try txn.openReadScope(a);
        defer scope.close();
        const raw = if (scope.supportsRange()) try scope.probePrefix(key, size) else try scope.get(key);
        if (raw.len < size) return error.InvalidArtifactSeed;
        return raw[0..size].*;
    }
    const raw = try txn.get(key);
    if (raw.len < size) return error.InvalidArtifactSeed;
    return raw[0..size].*;
}

/// A pending review and a reprocess both target generation + 1. Let the
/// accepted operation publish before another writer claims that generation.
/// A reprocess may still retry its own failed work when there is no repair.
pub fn checkPublicationSlot(a: Allocator, read: anytype, key: []const u8, name: []const u8, producer_json: []const u8, generation: u64, review_execution: ?[]const u8, observed: u64) !void {
    const intents = @import("artifact_reprocess_intent.zig");
    const id = try intents.keyAlloc(a, key, name);
    defer a.free(id);
    const current = read.get(id) catch |err| if (err == error.NotFound) return else return err;
    if (!try intents.pending(current, producer_json, generation)) return;
    const receipt_id = try intents.receiptKeyAlloc(a, key, name);
    defer a.free(receipt_id);
    const raw = read.get(receipt_id) catch |err| if (err == error.NotFound) null else return err;
    if (review_execution == null) if (raw) |receipt| {
        // Ordered requests carry their kind. Only legacy local receipts
        // need to consult the potentially large accumulated repair record.
        if (intents.orderedRepairDigest(receipt) != null) return error.VersionConflict;
        if (intents.orderedDigest(receipt) != null) return;
    };
    const record = if (review_execution == null) blk: {
        const repair_id = try repairKeyAlloc(a, key, name);
        defer a.free(repair_id);
        break :blk readRepairHeader(a, read, repair_id) catch |err| if (err == error.NotFound) return else return err;
    } else null;
    const receipt = raw orelse return error.VersionConflict;
    const sequence = intents.receiptSequence(receipt, current) orelse return error.VersionConflict;
    if (review_execution) |policy| {
        // A terminal rejection did not claim the generation. A guarded
        // correction replaces its receipt, fencing every old attempt.
        if (intents.terminalError(receipt) != null or
            try intents.legacyRejection(a, read, key, name, receipt, sequence)) return;
        // A superseded model job cannot publish. Do not let its abandoned
        // generation block the next correction. Missing evidence fails shut.
        if (!try intents.sourceSuperseded(a, read, key, receipt, sequence) and
            try intents.stillApplies(a, receipt, producer_json, policy, observed)) return error.VersionConflict;
    } else if (try repairPending(&record.?, generation, sequence)) return error.VersionConflict;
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
    try std.testing.expectError(error.VersionConflict, checkPublicationSlot(a, &read, "doc", "pdf", "recipe", 3, active, 0));
    var buffer: intents.RetryBuffer = undefined;
    const failed = intents.failedInto(&buffer, &receipt, 5, "OcrEvidenceRegression").?;
    read.receipt = failed;
    try std.testing.expectEqualStrings("OcrEvidenceRegression", intents.terminalError(failed).?.slice());
    try std.testing.expect(intents.observeRetry(failed) == null);
    try std.testing.expect(intents.modelSelection(failed) != null);
    try std.testing.expectError(error.EnrichmentSourceChanged, intents.requireSequence(&read, "receipt", 5));
    var late: intents.RetryBuffer = undefined;
    try std.testing.expect(intents.retryInto(&late, failed, 5, .{ .reason = .transient, .retry_at_ms = 42 }) == null);
    try checkPublicationSlot(a, &read, "doc", "pdf", "recipe", 3, active, 0);
    read.receipt = &receipt;
    try checkPublicationSlot(a, &read, "doc", "pdf", "recipe", 3, other, 0);
    std.mem.writeInt(u64, &read.revision, 6, .little);
    try checkPublicationSlot(a, &read, "doc", "pdf", "recipe", 3, active, 0);
    read.receipt = null;
    try std.testing.expectError(error.VersionConflict, checkPublicationSlot(a, &read, "doc", "pdf", "recipe", 3, other, 0));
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
const extraction_record_name_prefix = "\x00seeded-extraction\x00";

/// Binding of a seeded document extraction to the source it was accepted for.
/// A seeded extraction's fingerprint covers the seed itself, which a later
/// replay cannot recompute without fetching; the binding names that
/// fingerprint for exactly this source URL and extraction configuration, so
/// replays reuse the accepted output instead of fetching. Any other URL or
/// configuration, or a regenerated state, no longer matches.
pub fn extractionKeyAlloc(alloc: Allocator, doc_key: []const u8, extraction_name: []const u8) ![]u8 {
    var list = std.ArrayListUnmanaged(u8).empty;
    defer list.deinit(alloc);
    try internal_keys.appendDocumentPrefix(&list, alloc, doc_key);
    try list.append(alloc, internal_keys.asset_state_kind);
    const name = try std.mem.concat(alloc, u8, &.{ extraction_record_name_prefix, extraction_name });
    defer alloc.free(name);
    try internal_keys.appendEncodedComponent(&list, alloc, name);
    return try list.toOwnedSlice(alloc);
}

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

pub fn encodeExtractionBindingAlloc(alloc: Allocator, source_url: []const u8, config_json: []const u8, fingerprint: []const u8) ![]u8 {
    const digest = extractionSourceDigest(source_url, config_json);
    return try std.mem.concat(alloc, u8, &.{ extraction_magic, &digest, fingerprint });
}

/// The accepted fingerprint when the binding names exactly this source;
/// borrows from `record`.
pub fn extractionBindingFingerprint(record: ?[]const u8, source_url: []const u8, config_json: []const u8) ?[]const u8 {
    const bytes = record orelse return null;
    if (bytes.len <= extraction_magic.len + 32 or !std.mem.eql(u8, bytes[0..extraction_magic.len], extraction_magic)) return null;
    const expected = extractionSourceDigest(source_url, config_json);
    if (!std.mem.eql(u8, bytes[extraction_magic.len..][0..32], &expected)) return null;
    return bytes[extraction_magic.len + 32 ..];
}

/// A metadata fingerprint used to suppress the separate full-seed
/// binding. Rich imports still have a seeded route, and the legacy text
/// route cannot contain a generated OCR or transcription result. A stale
/// binding from a different generation must not suppress a generated PDF.
pub fn protectsExtraction(a: Allocator, manifest: ?[]const u8, marker: ?[]const u8) !bool {
    const raw = manifest orelse return false;
    const parsed = try @import("enrichment/document_extraction_completion.zig").parseHeader(a, raw);
    defer parsed.deinit();
    return protectsExtractionHeader(&parsed.value, marker);
}

pub fn protectsExtractionHeader(h: *const @import("enrichment/document_extraction_completion.zig").ManifestHeader, marker: ?[]const u8) bool {
    const route = h.route_type orelse return false;
    if (std.mem.eql(u8, route, "seeded") or std.mem.eql(u8, route, "text")) return true;
    const bytes = marker orelse return false;
    return bytes.len > extraction_magic.len + 32 and std.mem.startsWith(u8, bytes, extraction_magic) and
        std.mem.eql(u8, bytes[extraction_magic.len + 32 ..], h.source_fingerprint);
}

test "model replay protects complete extraction seeds without trusting stale bindings" {
    const a = std.testing.allocator;
    const marker = try encodeExtractionBindingAlloc(a, "file", "{}", "prior");
    defer a.free(marker);
    try std.testing.expect(try protectsExtraction(a, "{\"route_type\":\"seeded\"}", null));
    try std.testing.expect(try protectsExtraction(a, "{\"route_type\":\"text\"}", null));
    try std.testing.expect(!try protectsExtraction(a, "{\"route_type\":\"pdf\",\"source_fingerprint\":\"current\"}", marker));
    try std.testing.expect(!try protectsExtraction(a, null, marker));
}

test "seeded extraction bindings name their exact source" {
    const alloc = std.testing.allocator;
    const record = try encodeExtractionBindingAlloc(alloc, "gs://a/b.pdf", "{}", "seed-sha256:ab");
    defer alloc.free(record);
    try std.testing.expectEqualStrings("seed-sha256:ab", extractionBindingFingerprint(record, "gs://a/b.pdf", "{}").?);
    try std.testing.expect(extractionBindingFingerprint(record, "gs://a/c.pdf", "{}") == null);
    try std.testing.expect(extractionBindingFingerprint(record, "gs://a/b.pdf", "{\"ocr\":true}") == null);
    try std.testing.expect(extractionBindingFingerprint(null, "gs://a/b.pdf", "{}") == null);
}

const unit_magic = "antfly-seeded-unit-chunks-v1\x00";
const asset_record_name_prefix = "\x00seeded-asset\x00";

/// Origin marker of a seeded asset: the digest of the asset state it was
/// accepted for. The asset counts as seeded only while its state still
/// matches; a later regeneration replaces the state and so the origin.
pub fn assetKeyAlloc(alloc: Allocator, doc_key: []const u8, asset_name: []const u8) ![]u8 {
    var list = std.ArrayListUnmanaged(u8).empty;
    defer list.deinit(alloc);
    try internal_keys.appendDocumentPrefix(&list, alloc, doc_key);
    try list.append(alloc, internal_keys.asset_state_kind);
    const name = try std.mem.concat(alloc, u8, &.{ asset_record_name_prefix, asset_name });
    defer alloc.free(name);
    try internal_keys.appendEncodedComponent(&list, alloc, name);
    return try list.toOwnedSlice(alloc);
}

/// Borrow the encoded asset component, excluding the terminator.
pub fn assetMarkerName(key: []const u8) ?[]const u8 {
    return seedSuffix(seedName(key) orelse return null, asset_record_name_prefix);
}

pub fn isBoundAssetMarker(key: []const u8, marker: []const u8) bool {
    return marker.len == 64 and assetMarkerName(key) != null;
}

/// A portable marker may also bind the original recipe, input and output.
/// It is inert until the destination recomputes and verifies all three.
pub fn matchesAssetState(marker: []const u8, state: []const u8) bool {
    return (marker.len == 32 or marker.len == 64) and std.mem.eql(u8, marker[0..32], &assetStateDigest(state));
}

pub fn boundAssetMarker(state: []const u8, receipt: *const [96]u8) [64]u8 {
    return assetStateDigest(state) ++ assetStateDigest(receipt);
}

pub fn assetStateDigest(state_value: []const u8) [32]u8 {
    var digest: [32]u8 = undefined;
    std.crypto.hash.sha2.Sha256.hash(state_value, &digest, .{});
    return digest;
}

const unit_record_name_prefix = "\x00seeded-unit-chunks\x00";

/// Borrow the encoded consumer name from a complete unit seed key.
pub fn unitSeedName(key: []const u8) ?[]const u8 {
    return seedSuffix(seedName(key) orelse return null, unit_record_name_prefix);
}

/// Record of the accepted unit-scoped chunks of one extraction consumer.
pub fn unitKeyAlloc(alloc: Allocator, doc_key: []const u8, chunk_name: []const u8) ![]u8 {
    var list = std.ArrayListUnmanaged(u8).empty;
    defer list.deinit(alloc);
    try internal_keys.appendDocumentPrefix(&list, alloc, doc_key);
    try list.append(alloc, internal_keys.asset_state_kind);
    const name = try std.mem.concat(alloc, u8, &.{ unit_record_name_prefix, chunk_name });
    defer alloc.free(name);
    try internal_keys.appendEncodedComponent(&list, alloc, name);
    return try list.toOwnedSlice(alloc);
}

/// The chunker configuration a unit-scoped seed was accepted for.
pub fn configDigest(config: anytype) [32]u8 {
    return inputDigest(unit_magic, config);
}

pub const UnitSeed = struct {
    unit_id: []const u8,
    text: []const u8,
    items: []const std.json.Value,
};

pub fn unitPayload(record: []const u8, config: anytype) ?[]const u8 {
    if (record.len < unit_magic.len + 32 or !std.mem.startsWith(u8, record, unit_magic)) return null;
    const digest = configDigest(config);
    if (!std.mem.eql(u8, record[unit_magic.len..][0..32], &digest)) return null;
    return record[unit_magic.len + 32 ..];
}

/// Each unit's seeded chunks with the digest of the unit text they were
/// accepted for; units are matched by id and text when chunked again.
pub fn encodeUnitRecordAlloc(alloc: Allocator, config: anytype, units: []const UnitSeed) ![]u8 {
    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();
    const a = arena.allocator();
    var list = std.json.Array.init(a);
    for (units) |unit| {
        var digest: [32]u8 = undefined;
        std.crypto.hash.sha2.Sha256.hash(unit.text, &digest, .{});
        var object = std.json.ObjectMap.empty;
        try object.put(a, "unit_id", .{ .string = unit.unit_id });
        try object.put(a, "text_sha256", .{ .string = try std.fmt.allocPrint(a, "{x}", .{&digest}) });
        var chunks = std.json.Array.init(a);
        try chunks.appendSlice(unit.items);
        try object.put(a, "chunks", .{ .array = chunks });
        try list.append(.{ .object = object });
    }
    var root_object = std.json.ObjectMap.empty;
    try root_object.put(a, "units", .{ .array = list });
    const json = try std.json.Stringify.valueAlloc(a, std.json.Value{ .object = root_object }, .{});
    const digest = configDigest(config);
    return try std.mem.concat(alloc, u8, &.{ unit_magic, &digest, json });
}

/// One index per extraction and chunker. Keep the serialized arrays borrowed,
/// decoding only the selected unit while deriving its keys or materializing it.
pub const UnitIndex = struct {
    const Row = struct { unit_id: []const u8, text_sha256: []const u8, chunks: @import("antfly-json").BorrowedValue };
    const Record = struct { units: []const Row };

    parsed: std.json.Parsed(Record),
    by_id: std.StringHashMapUnmanaged(usize),
    owned_record: ?[]u8 = null,

    fn init(alloc: Allocator, record: []const u8, config: anytype) !?UnitIndex {
        const payload = unitPayload(record, config) orelse return null;
        const parsed = record_reader.parseFromSlice(Record, alloc, payload, .{ .ignore_unknown_fields = true }) catch |err| switch (err) {
            error.OutOfMemory => return err,
            else => return null,
        };
        var result = UnitIndex{ .parsed = parsed, .by_id = .empty };
        errdefer result.deinit(alloc);
        for (parsed.value.units, 0..) |unit, i| {
            const slot = try result.by_id.getOrPut(alloc, unit.unit_id);
            if (slot.found_existing) {
                result.deinit(alloc);
                return null;
            }
            slot.value_ptr.* = i;
        }
        return result;
    }

    /// Consumes the record on every return path.
    pub fn takeRecord(alloc: Allocator, record: []u8, config: anytype) !?UnitIndex {
        errdefer alloc.free(record);
        var index = (try init(alloc, record, config)) orelse {
            alloc.free(record);
            return null;
        };
        index.owned_record = record;
        return index;
    }

    pub fn deinit(self: *UnitIndex, alloc: Allocator) void {
        self.by_id.deinit(alloc);
        self.parsed.deinit();
        if (self.owned_record) |record| alloc.free(record);
        self.* = undefined;
    }

    pub fn chunksForAlloc(self: *const UnitIndex, comptime chunker: type, alloc: Allocator, unit_id: []const u8, unit_text: []const u8) !?[]chunker.Chunk {
        const row = self.parsed.value.units[self.by_id.get(unit_id) orelse return null];
        var digest: [32]u8 = undefined;
        std.crypto.hash.sha2.Sha256.hash(unit_text, &digest, .{});
        if (!std.mem.eql(u8, row.text_sha256, &std.fmt.bytesToHex(digest, .lower))) return null;
        const chunks = record_reader.parseFromSlice([]std.json.Value, alloc, row.chunks.json, .{ .parse_numbers = false }) catch |err| switch (err) {
            error.OutOfMemory => return err,
            else => return null,
        };
        defer chunks.deinit();
        const fields = artifact_seeds.decodeUnitChunksAlloc(alloc, chunks.value, unit_id, unit_text.len) catch |err| switch (err) {
            error.OutOfMemory => return err,
            else => return null,
        };
        defer alloc.free(fields);
        return try chunksFromFieldsAlloc(chunker, alloc, fields);
    }
};

/// Single-unit publication owns one scope and one record snapshot.
pub fn unitChunksForAlloc(comptime chunker: type, alloc: Allocator, record: ?[]const u8, unit_id: []const u8, unit_text: []const u8, config: anytype) !?[]chunker.Chunk {
    var index = (try UnitIndex.init(alloc, record orelse return null, config)) orelse return null;
    defer index.deinit(alloc);
    return index.chunksForAlloc(chunker, alloc, unit_id, unit_text);
}

test "chunk seed render receipts preserve template-visible fields and numeric tokens" {
    const a = std.testing.allocator;
    const config = .{ .source_template = "{{remoteText url=source}}", .chunker_json = "", .chunk_size = @as(u32, 8), .chunk_overlap = @as(u32, 0) };
    const first = try renderReceipt(a, "{\"source\":{\"_id\":\"a\"},\"n\":9007199254740993.0}", config);
    try std.testing.expectEqual(first, try renderReceipt(a, "{ \"source\": {\"_id\": \"a\"}, \"n\": 9007199254740993.0 }", config));
    try std.testing.expect(!std.mem.eql(u8, &first, &try renderReceipt(a, "{\"source\":{\"_id\":\"b\"},\"n\":9007199254740993.0}", config)));
    try std.testing.expect(!std.mem.eql(u8, &first, &try renderReceipt(a, "{\"source\":{\"_id\":\"a\"},\"n\":9007199254740992.0}", config)));
}

test "seeded unit chunk records bind each unit to its text" {
    const alloc = std.testing.allocator;
    const Chunker = struct {
        pub const Chunk = struct {
            chunk_id: u32,
            text: ?[]u8 = null,
            start_offset: ?u32 = null,
            end_offset: ?u32 = null,
            start_time_ms: ?f32 = null,
            end_time_ms: ?f32 = null,
            speaker_index: ?u8 = null,
            speaker_order: []const u8 = &.{},
            pub fn deinit(self: *Chunk, a: Allocator) void {
                a.free(self.speaker_order);
                if (self.text) |text| a.free(text);
            }
        };
    };
    const Config = struct { chunker_json: []const u8 = "", chunk_size: u32 = 8, chunk_overlap: u32 = 0 };
    var items = try std.json.parseFromSlice(std.json.Value, alloc, "[{\"_chunk_id\":0,\"_content\":\"Hi\",\"_parent_unit_id\":\"transcript:000001\",\"_speaker\":\"SPEAKER_02\"}]", .{});
    defer items.deinit();
    const record = try encodeUnitRecordAlloc(alloc, Config{}, &.{.{ .unit_id = "transcript:000001", .text = "Hi there", .items = items.value.array.items }});
    defer alloc.free(record);
    var failing = std.testing.FailingAllocator.init(alloc, .{ .fail_index = 0 });
    try std.testing.expectError(error.OutOfMemory, unitChunksForAlloc(Chunker, failing.allocator(), record, "transcript:000001", "Hi there", Config{}));
    const chunks = (try unitChunksForAlloc(Chunker, alloc, record, "transcript:000001", "Hi there", Config{})).?;
    defer {
        for (chunks) |*chunk| chunk.deinit(alloc);
        alloc.free(chunks);
    }
    try std.testing.expectEqual(@as(?u8, 2), chunks[0].speaker_index);
    try std.testing.expectEqualSlices(u8, &.{2}, chunks[0].speaker_order);
    var mixed = try std.json.parseFromSlice(std.json.Value, alloc,
        \\{"_chunk_id":1,"_content":"Hi","_speakers":["SPEAKER_254","SPEAKER_02","SPEAKER_18"]}
    , .{});
    defer mixed.deinit();
    const fields = try artifact_seeds.parseChunkObject(mixed.value);
    const overlap = try chunksFromFieldsAlloc(Chunker, alloc, &.{fields});
    defer alloc.free(overlap);
    defer overlap[0].deinit(alloc);
    try std.testing.expectEqualSlices(u8, &.{ 254, 2, 18 }, overlap[0].speaker_order);
    try std.testing.expect((try unitChunksForAlloc(Chunker, alloc, record, "transcript:000001", "Hi then", Config{})) == null);
    try std.testing.expect((try unitChunksForAlloc(Chunker, alloc, record, "transcript:000002", "Hi there", Config{})) == null);
    try std.testing.expect((try unitChunksForAlloc(Chunker, alloc, record, "transcript:000001", "Hi there", Config{ .chunk_size = 4 })) == null);

    // Materializing one short unit does not require workspace for sibling
    // payloads. Keep the sibling larger than the entire lookup allocator.
    const large = try alloc.alloc(u8, 64 * 1024);
    defer alloc.free(large);
    @memset(large, 'x');
    var other_chunk = std.json.ObjectMap.empty;
    defer other_chunk.deinit(alloc);
    try other_chunk.put(alloc, "_content", .{ .string = large });
    const combined = try encodeUnitRecordAlloc(alloc, Config{}, &.{
        .{ .unit_id = "other", .text = large, .items = &.{.{ .object = other_chunk }} },
        .{ .unit_id = "transcript:000001", .text = "Hi there", .items = items.value.array.items },
    });
    var index = (try UnitIndex.takeRecord(alloc, combined, Config{})).?;
    defer index.deinit(alloc);
    var storage: [16384]u8 = undefined;
    var fixed = std.heap.FixedBufferAllocator.init(&storage);
    const one = (try index.chunksForAlloc(Chunker, fixed.allocator(), "transcript:000001", "Hi there")).?;
    try std.testing.expectEqualStrings("Hi", one[0].text.?);
}

test "seeded chunk records bind to their exact input" {
    const alloc = std.testing.allocator;
    const Chunker = struct {
        pub const Chunk = struct {
            chunk_id: u32,
            text: ?[]u8 = null,
            start_offset: ?u32 = null,
            end_offset: ?u32 = null,
            start_time_ms: ?f32 = null,
            end_time_ms: ?f32 = null,
            pub fn deinit(self: *Chunk, a: Allocator) void {
                if (self.text) |text| a.free(text);
            }
        };
    };
    const Request = struct { chunker_json: []const u8 = "", chunk_size: u32 = 8, chunk_overlap: u32 = 0 };
    var items = try std.json.parseFromSlice(std.json.Value, alloc, "[{\"_chunk_id\":0,\"_content\":\"ab\",\"_start_char\":0,\"_end_char\":2},{\"_chunk_id\":1,\"_content\":\"cd\"}]", .{});
    defer items.deinit();
    const record = try encodeAlloc(alloc, inputDigest("abcd", Request{}), items.value.array.items);
    defer alloc.free(record);

    var failing = std.testing.FailingAllocator.init(alloc, .{ .fail_index = 0 });
    try std.testing.expectError(error.OutOfMemory, chunksForInputAlloc(Chunker, failing.allocator(), record, "abcd", Request{}));
    const chunks = (try chunksForInputAlloc(Chunker, alloc, record, "abcd", Request{})).?;
    defer {
        for (chunks) |*chunk| chunk.deinit(alloc);
        alloc.free(chunks);
    }
    try std.testing.expectEqual(@as(usize, 2), chunks.len);
    try std.testing.expectEqualStrings("cd", chunks[1].text.?);
    try std.testing.expectEqual(@as(?u32, 2), chunks[0].end_offset);

    // A changed input or chunker configuration falls back to the chunker.
    try std.testing.expect((try chunksForInputAlloc(Chunker, alloc, record, "abce", Request{})) == null);
    try std.testing.expect((try chunksForInputAlloc(Chunker, alloc, record, "abcd", Request{ .chunk_size = 9 })) == null);
    try std.testing.expect((try chunksForInputAlloc(Chunker, alloc, "garbage", "abcd", Request{})) == null);
    try std.testing.expect((try chunksForInputAlloc(Chunker, alloc, null, "abcd", Request{})) == null);

    const key = try keyAlloc(alloc, "doc:a", "body_chunks_v1");
    defer alloc.free(key);
    try std.testing.expect(internal_keys.isRestoreArtifactKey(key));
}

test "content aware OCR ordered repairs pair interleaved producers and keep the page digest through retry" {
    const a = std.testing.allocator;
    const intent = @import("artifact_reprocess_intent.zig");
    const target = intent.encode("recipe", 2);
    const Harness = struct {
        fn run(alloc: Allocator, selected: *const [intent.encoded_len]u8) !void {
            // Fixture allocations are independent of the receipt allocator.
            const fixture = std.testing.allocator;
            var writes: [4]@import("types.zig").BatchWrite = undefined;
            var initialized: usize = 0;
            defer for (0..initialized) |i| {
                fixture.free(writes[i].key);
                fixture.free(writes[i].value);
                fixture.free(writes[3 - i].key);
                alloc.free(writes[3 - i].value);
            };
            const names = [_][]const u8{ "a\x00b", "a" };
            for (names, 0..) |name, i| {
                const key = try repairKeyAlloc(fixture, "p\x00df", name);
                errdefer fixture.free(key);
                const edit_value = try mergeRepairAlloc(fixture, null, "pdf", name,
                    \\{"repair":{"generation":1,"source_fingerprint":"old"},"units":[{"page_number":1,"text":"edit"}]}
                );
                errdefer fixture.free(edit_value);
                const receipt = try intent.receiptKeyAlloc(fixture, "p\x00df", name);
                errdefer fixture.free(receipt);
                writes[i] = .{ .key = key, .value = edit_value };
                writes[3 - i] = .{ .key = receipt, .value = try alloc.dupe(u8, &intent.newReceipt(selected)) };
                initialized += 1;
            }
            try std.testing.expect(try orderRepairReceipts(alloc, &writes, .{ .term = 1, .index = 103 }));
            for (0..names.len) |i| {
                const revision = (try repairRevision(writes[i].value)).?.digest;
                const receipt = writes[3 - i].value;
                try std.testing.expectEqual(@as(?u64, 103), intent.receiptSequence(receipt, selected));
                try std.testing.expectEqual(revision, intent.orderedRepairDigest(receipt).?);
                var buffer: intent.RetryBuffer = undefined;
                const retried = intent.retryInto(&buffer, receipt, 103, .{ .retry_at_ms = 90, .reason = .transient, .stage = .publication }).?;
                try std.testing.expectEqual(revision, intent.orderedRepairDigest(retried).?);
            }
        }
    };
    try std.testing.checkAllAllocationFailures(a, Harness.run, .{&target});
}

test "page repair accumulation binds all supplied outputs to the exact source" {
    const a = std.testing.allocator;
    const first = try mergeRepairAlloc(a, null, "pdf", "recipe",
        \\{"repair":{"generation":1,"source_fingerprint":"source-a"},"units":[{"page_number":1,"text":"one","reader_model":"small","reader_revision":"v1"}]}
    );
    defer a.free(first);
    try stampRepairSequence(first, 81);
    try std.testing.expect(try repairPending(first, 1, 81));
    try std.testing.expect(!try repairPending(first, 1, 82));
    const second = try mergeRepairAlloc(a, first, "pdf", "recipe",
        \\{"repair":{"generation":2,"source_fingerprint":"source-a"},"units":[{"page_number":2,"text":"two","reader_model":"large","reader_revision":"v2"}]}
    );
    defer a.free(second);
    const parsed = try std.json.parseFromSlice(std.json.Value, a, (try repairSeed(second, "pdf", "recipe")).?, .{});
    defer parsed.deinit();
    const pages = try artifact_seeds.decodeExtractionUnitsAlloc(a, parsed.value);
    defer artifact_seeds.freeExtractionUnits(a, pages);
    try std.testing.expectEqual(@as(usize, 2), pages.len);
    try std.testing.expectEqualStrings("two", pages[0].text);
    try std.testing.expectEqualStrings("one", pages[1].text);
    try std.testing.expect(!std.meta.eql(try repairRevision(first), try repairRevision(second)));
    try std.testing.expect(try repairSeed(second, "different-url", "recipe") == null);
    const changed = try mergeRepairAlloc(a, second, "pdf", "recipe",
        \\{"repair":{"generation":3,"source_fingerprint":"source-b"},"units":[{"page_number":3,"text":"three","reader_model":"large","reader_revision":"v2"}]}
    );
    defer a.free(changed);
    try std.testing.expect(std.mem.indexOf(u8, (try repairSeed(changed, "pdf", "recipe")).?, "\"one\"") == null);
}

test "page repair accumulation retains reviews across publication generations" {
    const a = std.testing.allocator;
    const review = "{\"pdf_sha256\":\"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa\",\"reviewer\":\"records\",\"fragments\":[{\"text\":\"line\",\"bbox\":[0,0,0.5,1]}]}";
    const first = try mergeRepairAlloc(a, null, "pdf", "recipe", "{\"repair\":{\"generation\":1,\"source_fingerprint\":\"x\"},\"units\":[{\"page_number\":1,\"review\":" ++ review ++ "}]}");
    defer a.free(first);
    const second = try mergeRepairAlloc(a, first, "pdf", "recipe", "{\"repair\":{\"generation\":1,\"source_fingerprint\":\"x\"},\"units\":[{\"page_number\":2,\"review\":" ++ review ++ "}]}");
    defer a.free(second);
    const parsed = try std.json.parseFromSlice(std.json.Value, a, (try repairSeed(second, "pdf", "recipe")).?, .{ .parse_numbers = false });
    defer parsed.deinit();
    try std.testing.expectError(error.InvalidArtifactSeed, artifact_seeds.decodeExtractionUnitsAlloc(a, parsed.value));
    const units = try artifact_seeds.decodeStoredRepairUnitsAlloc(a, parsed.value);
    defer artifact_seeds.freeExtractionUnits(a, units);
    try std.testing.expectEqual(@as(u64, 1), units[0].review_generation);
    try std.testing.expectEqual(@as(u64, 1), units[1].review_generation);
    try std.testing.expectEqual(@as(f64, 0.5), units[1].review.?.fragments[0].bbox[2]);
    const later = try mergeRepairAlloc(a, second, "pdf", "recipe", "{\"repair\":{\"generation\":2,\"source_fingerprint\":\"x\"},\"units\":[{\"page_number\":3,\"review\":" ++ review ++ "}]}");
    defer a.free(later);
    const current = try std.json.parseFromSlice(std.json.Value, a, (try repairSeed(later, "pdf", "recipe")).?, .{});
    defer current.deinit();
    try std.testing.expectEqual(@as(usize, 3), current.value.object.get("units").?.array.items.len);
}
