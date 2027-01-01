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

//! A split carries the value a producer may reuse, never a donor receipt,
//! coverage outcome, producer epoch, replay position or vector-store pointer.
const std = @import("std");
const keys = @import("../internal_keys.zig");
const payload = @import("../artifact_payload.zig");
const codec = @import("enrichment/artifact_codec.zig");
const privacy = @import("../../privacy/document.zig");
const A = std.mem.Allocator;
pub const max_documents = 128;
pub const max_vectors = 512;
pub const max_bytes = 512 * 1024;

pub const Source = struct {
    key: []const u8,
    digest: [32]u8,

    pub fn init(key: []const u8, bytes: []const u8) Source {
        var result: Source = .{ .key = key, .digest = undefined };
        std.crypto.hash.sha2.Sha256.hash(bytes, &result.digest, .{});
        return result;
    }
};

pub const Capture = struct {
    group: u64,
    identity: @import("doc_identity.zig").Namespace,
    sources: []const Source,
};

pub const Row = struct {
    key: []const u8,
    source: [32]u8,
    value: []const u8,

    pub fn jsonStringify(self: Row, writer: anytype) @TypeOf(writer.*).Error!void {
        try @import("relational/integrity/json.zig").write(self, writer);
    }
};

const candidate_prefix = "\x00\x00__artifact_publication__:split_vector:v1:";
pub fn candidateKey(namespace: [24]u8, key: []const u8) [candidate_prefix.len + 24 + 32]u8 {
    var digest: [32]u8 = undefined;
    std.crypto.hash.sha2.Sha256.hash(key, &digest, .{});
    return candidate_prefix.* ++ namespace ++ digest;
}

fn permitted(name: []const u8) bool {
    return name.len != 0 and !privacy.isManagedArtifactName(name) and privacy.consumerPolicyVersion(name) == null;
}

fn transferable(metadata: payload.Metadata) bool {
    const flags = metadata.header.flags;
    if (metadata.reference != null or flags.vector_elided or flags.seeded or flags.int8_payload or
        flags.has_graph_generation or flags.portable_unbound_graph_generation) return false;
    switch (metadata.header.kind) {
        .dense_embedding => {},
        .sparse_embedding => if (flags.text_input) return false,
        else => return false,
    }
    return if (flags.authored) !flags.has_source_hash and !flags.text_input else flags.has_source_hash;
}

/// The operation arena holds one bounded transfer page. Source rows come
/// from the ordered projection. Read the document and its vectors from a
/// single primary snapshot and never borrow values across cursor movement.
pub fn capture(a: A, txn: anytype, manager: anytype, sources: []const Source) ![]const Row {
    if (sources.len == 0 or sources.len > max_documents) return error.InvalidBatchRequest;
    var result: std.ArrayListUnmanaged(Row) = .empty;
    var remaining: usize = max_bytes;
    var cursor = try txn.openPhysicalKeyCursorAdapter();
    defer cursor.close();
    for (sources) |source| {
        const primary = try keys.documentKeyAlloc(a, source.key);
        const raw = txn.get(primary) catch |err| switch (err) {
            error.NotFound => continue,
            else => return err,
        };
        if (!std.meta.eql(Source.init(source.key, raw).digest, source.digest)) continue;
        const prefix = try keys.artifactTypePrefixAlloc(a, source.key, "embedding");
        var next = try cursor.seekAtOrAfter(prefix);
        while (next) |entry| : (next = try cursor.next()) {
            if (!std.mem.startsWith(u8, entry.key, prefix)) break;
            const key = try a.dupe(u8, entry.key);
            const parsed = (try keys.parseEmbeddingArtifactKeyAlloc(a, key)) orelse continue;
            if (!permitted(parsed.artifact_name)) continue;
            if (!std.mem.eql(u8, try keys.embeddingArtifactKeyForDocumentAlloc(a, source.key, parsed.artifact_name), key)) continue;
            // A physical cursor may select a reference. Resolve it under the
            // same pinned view and authenticate the key-bound digest.
            var physical: [1]?[]const u8 = undefined;
            try txn.getManySortedPhysical(&.{key}, &physical);
            const stored = physical[0] orelse return error.EnrichmentSourceChanged;
            const metadata = try payload.Metadata.decode(stored);
            if (metadata.reference == null and !transferable(metadata)) continue;
            // A dropped producer or direct field can leave a physical
            // artifact. Only live external indexes accept authored inputs.
            if (metadata.header.flags.authored) switch (metadata.header.kind) {
                .dense_embedding => if (!manager.denseIndexUsesExternalCoverage(parsed.artifact_name)) continue,
                .sparse_embedding => if (!manager.sparseIndexUsesExternalCoverage(parsed.artifact_name)) continue,
                else => continue,
            };
            if (result.items.len >= max_vectors or key.len > remaining or metadata.header.payload_len > remaining - key.len)
                return error.ResourceBudgetExceeded;
            const exact = try txn.getOwnedScoped(a, key);
            if (metadata.reference) |reference| {
                const actual = try payload.Reference.forArtifact(key, exact);
                if (!std.meta.eql(actual, reference)) return error.EnrichmentSourceChanged;
            }
            if (!transferable(try payload.Metadata.decode(exact))) continue;
            if (exact.len > remaining - key.len) return error.ResourceBudgetExceeded;
            remaining -= key.len + exact.len;
            try result.append(a, .{ .key = key, .source = source.digest, .value = exact });
        }
    }
    return result.items;
}

/// Validate every candidate on all apply paths, including WAL replay.
/// Keys are canonical, unique and scoped to this exact document batch.
pub fn validate(a: A, writes: []const @import("types.zig").BatchWrite, rows: []const Row) !void {
    if (writes.len == 0 or writes.len > max_documents or rows.len == 0 or rows.len > max_vectors) return error.InvalidBatchRequest;
    var documents: std.StringHashMapUnmanaged([32]u8) = .empty;
    defer documents.deinit(a);
    for (writes) |write| {
        const gop = try documents.getOrPut(a, write.key);
        if (gop.found_existing) return error.InvalidBatchRequest;
        gop.value_ptr.* = Source.init(write.key, write.value).digest;
    }
    var seen: std.StringHashMapUnmanaged(void) = .empty;
    defer seen.deinit(a);
    var remaining: usize = max_bytes;
    for (rows) |row| {
        if (row.key.len > remaining or row.value.len > remaining - row.key.len) return error.InvalidBatchRequest;
        remaining -= row.key.len + row.value.len;
        if ((try seen.getOrPut(a, row.key)).found_existing) return error.InvalidBatchRequest;
        const owner = (try keys.parseEmbeddingArtifactKeyAlloc(a, row.key)) orelse return error.InvalidBatchRequest;
        defer a.free(owner.doc_key);
        defer a.free(owner.artifact_name);
        const canonical = try keys.embeddingArtifactKeyForDocumentAlloc(a, owner.doc_key, owner.artifact_name);
        defer a.free(canonical);
        const digest = documents.get(owner.doc_key) orelse return error.InvalidBatchRequest;
        if (!std.mem.eql(u8, canonical, row.key) or !permitted(owner.artifact_name) or !std.meta.eql(digest, row.source))
            return error.InvalidBatchRequest;
        const metadata = payload.Metadata.decode(row.value) catch return error.InvalidBatchRequest;
        if (!transferable(metadata)) return error.InvalidBatchRequest;
        if (metadata.header.kind == .sparse_embedding) {
            // Decode the complete index/value layout before accepting the
            // candidate. An empty sparse result is valid producer output.
            var sparse = codec.decodeSparseEmbeddingAlloc(a, row.value) catch |err| switch (err) {
                error.OutOfMemory => return err,
                else => return error.InvalidBatchRequest,
            };
            defer sparse.deinit(a);
            for (sparse.values) |value| if (!std.math.isFinite(value)) return error.InvalidBatchRequest;
            continue;
        }
        const vector = try codec.decodeDenseEmbeddingAlloc(a, row.value);
        defer a.free(vector);
        if (vector.len == 0) return error.InvalidBatchRequest;
        for (vector) |value| if (!std.math.isFinite(value)) return error.InvalidBatchRequest;
    }
}

test "split bootstrap vectors bind the exact document and reject opaque, duplicate or stale rows" {
    const a = std.testing.allocator;
    const document = "key\x00one";
    const key = try keys.embeddingArtifactKeyForDocumentAlloc(a, document, "model");
    defer a.free(key);
    const value = try codec.encodeProducedDenseEmbeddingAlloc(a, 42, true, &.{ 1, 2 });
    defer a.free(value);
    const row: Row = .{ .key = key, .source = Source.init(document, "{}").digest, .value = value };
    const writes = [_]@import("types.zig").BatchWrite{.{ .key = document, .value = "{}" }};
    try validate(a, &writes, &.{row});
    try std.testing.expectError(error.InvalidBatchRequest, validate(a, &writes, &.{ row, row }));
    try std.testing.expectError(error.InvalidBatchRequest, validate(a, &.{.{ .key = "other", .value = "{}" }}, &.{row}));
    try std.testing.expectError(error.InvalidBatchRequest, validate(a, &.{.{ .key = document, .value = "null" }}, &.{row}));
    const reference = (try payload.Reference.forArtifact(key, value)).encode();
    var bad = row;
    bad.value = &reference;
    try std.testing.expectError(error.InvalidBatchRequest, validate(a, &writes, &.{bad}));
}

test "split bootstrap vectors validate exact sparse layout, origin and finite values" {
    const a = std.testing.allocator;
    const writes = [_]@import("types.zig").BatchWrite{.{ .key = "doc", .value = "{}" }};
    const key = try keys.embeddingArtifactKeyForDocumentAlloc(a, "doc", "sparse");
    defer a.free(key);
    const generated = try codec.encodeSparseEmbeddingAlloc(a, 91, &.{ 1, 13 }, &.{ 0.5, 3 });
    defer a.free(generated);
    const direct = try codec.encodeAuthoredSparseEmbeddingAlloc(a, &.{13}, &.{3});
    defer a.free(direct);
    var row: Row = .{ .key = key, .source = Source.init("doc", "{}").digest, .value = direct };
    try validate(a, &writes, &.{row});
    row.value = generated;
    try validate(a, &writes, &.{row});
    std.mem.writeInt(u32, generated[codec.header_len..][0..4], 1, .little);
    try std.testing.expectError(error.InvalidBatchRequest, validate(a, &writes, &.{row}));
    const unbound = try codec.encodeSparseEmbeddingAlloc(a, null, &.{13}, &.{3});
    defer a.free(unbound);
    row.value = unbound;
    try std.testing.expectError(error.InvalidBatchRequest, validate(a, &writes, &.{row}));
    const invalid = try codec.encodeSparseEmbeddingAlloc(a, 91, &.{13}, &.{std.math.inf(f32)});
    defer a.free(invalid);
    row.value = invalid;
    try std.testing.expectError(error.InvalidBatchRequest, validate(a, &writes, &.{row}));
}

/// Authored values have no producer. Re-enter the ordinary document mapper
/// before its dimension, external-space and authored-receipt checks.
pub fn attachAuthored(a: A, manager: anytype, doc: []const u8, extracted: anytype, row: Row) !void {
    return attachAuthoredVector(a, manager, doc, extracted, row, .split, null);
}

/// Direct-field mappers may strip the original vector field. A verified
/// timeline image carries that exact afterimage alongside its primary.
pub fn attachAuthoredVector(a: A, manager: anytype, doc: []const u8, extracted: anytype, row: anytype, comptime operation: enum { split, timeline }, supplied: ?@import("timeline_vector_proof.zig").Override) !void {
    const metadata = try payload.Metadata.decode(row.value);
    if (!metadata.header.flags.authored) return;
    const parsed = (try keys.parseEmbeddingArtifactKeyAlloc(a, row.key)) orelse return error.InvalidBatchRequest;
    defer a.free(parsed.doc_key);
    defer a.free(parsed.artifact_name);
    if (!std.mem.eql(u8, parsed.doc_key, doc)) return;
    if (supplied) |slot| {
        if (operation != .timeline or !std.mem.eql(u8, slot.name, parsed.artifact_name)) return error.InvalidEmbedding;
        try slot.check(row.value);
    }
    if (extracted.prepared_region != null) return error.InvalidEmbedding;
    for (extracted.deleted_embedding_indexes) |deleted| if (std.mem.eql(u8, deleted, parsed.artifact_name)) return error.InvalidEmbedding;
    if (metadata.header.kind == .sparse_embedding) {
        if (supplied == null and !manager.sparseIndexUsesExternalCoverage(parsed.artifact_name) and
            !(operation == .timeline and manager.sparseIndexUsesManagedDirectField(parsed.artifact_name))) return error.InvalidEmbedding;
        for (extracted.dense_embeddings) |existing| if (std.mem.eql(u8, existing.index_name, parsed.artifact_name)) return error.InvalidEmbedding;
        for (extracted.sparse_embeddings) |existing| {
            if (!std.mem.eql(u8, existing.index_name, parsed.artifact_name)) continue;
            if (!codec.sparseEmbeddingEquals(row.value, existing.indices, existing.values)) return error.InvalidEmbedding;
            return;
        }
        const name = try a.dupe(u8, parsed.artifact_name);
        errdefer a.free(name);
        const owner = try a.dupe(u8, doc);
        errdefer a.free(owner);
        var sparse = try codec.decodeSparseEmbeddingAlloc(a, row.value);
        errdefer sparse.deinit(a);
        const count = extracted.sparse_embeddings.len;
        extracted.sparse_embeddings = try a.realloc(extracted.sparse_embeddings, count + 1);
        extracted.sparse_embeddings[count] = .{ .index_name = name, .doc_key = owner, .indices = sparse.indices, .values = sparse.values };
        return;
    }
    const index = manager.denseIndex(parsed.artifact_name) orelse return error.IndexNotFound;
    if ((supplied == null and !index.external and !(operation == .timeline and index.managed_direct_field)) or
        metadata.dense_dimensions != index.dims) return error.InvalidEmbedding;
    for (extracted.sparse_embeddings) |existing| if (std.mem.eql(u8, existing.index_name, parsed.artifact_name)) return error.InvalidEmbedding;
    for (extracted.dense_embeddings) |existing| {
        if (!std.mem.eql(u8, existing.index_name, parsed.artifact_name)) continue;
        const encoded = try codec.encodeAuthoredDenseEmbeddingAlloc(a, existing.vector);
        defer a.free(encoded);
        if (!std.mem.eql(u8, encoded, row.value)) return error.InvalidEmbedding;
        return;
    }
    const name = try a.dupe(u8, parsed.artifact_name);
    errdefer a.free(name);
    const owner = try a.dupe(u8, doc);
    errdefer a.free(owner);
    const vector = try codec.decodeDenseEmbeddingAlloc(a, row.value);
    errdefer a.free(vector);
    const count = extracted.dense_embeddings.len;
    extracted.dense_embeddings = try a.realloc(extracted.dense_embeddings, count + 1);
    extracted.dense_embeddings[count] = .{ .index_name = name, .doc_key = owner, .vector = vector };
}

// Completion flips the last byte of the reservation in place. Retain
// the immutable transition, attempt and two groups across that boundary.
fn candidateOwner(owner: anytype) [32]u8 {
    var marker: [33]u8 = undefined;
    _ = @import("range_state.zig").encodeSplitBootstrapMarker(.{
        .transition_id = owner.transition_id,
        .attempt_epoch = owner.attempt_epoch,
        .source_group_id = owner.source_group_id,
        .destination_group_id = owner.destination_group_id,
        .bootstrap_complete = false,
    }, &marker);
    return marker[0..32].*;
}

pub const candidate_overhead = candidate_prefix.len + 24 + 32 + 32 + 8 + 32;

pub fn candidateValue(a: A, owner: anytype, digest: [32]u8, version: u64, vector: []const u8) ![]const u8 {
    if (version == 0) return error.InvalidBatchRequest;
    var stamp: [8]u8 = undefined;
    std.mem.writeInt(u64, &stamp, version, .big);
    return std.mem.concat(a, u8, &.{ &digest, &stamp, &candidateOwner(owner), vector });
}

pub fn candidateVector(bytes: []const u8, owner: @import("range_state.zig").SplitBootstrapMarker, digest: [32]u8, version: u64) ?[]const u8 {
    if (bytes.len <= 72 or version == 0 or !std.mem.eql(u8, bytes[0..32], &digest) or
        std.mem.readInt(u64, bytes[32..40], .big) != version or
        !std.mem.eql(u8, bytes[40..72], &candidateOwner(owner))) return null;
    return bytes[72..];
}
