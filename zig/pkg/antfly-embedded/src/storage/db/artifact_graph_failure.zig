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

//! Latest rejected graph candidate for one document and index incarnation.
//! Keep only bounded provenance. Accepted artifact bytes and dependency
//! receipts retain their existing ownership and publication semantics.
const std = @import("std");
const record_reader = @import("antfly-json").records;
const pubn = @import("artifact_publication.zig");
const types = @import("types.zig");
const prefix = "\x00\x00__metadata__:dag-output-inspection/v1:";

fn key(namespace: [24]u8, generation: u64, index: []const u8, document: []const u8) [prefix.len + 32]u8 {
    var hash = std.crypto.hash.Blake3.init(.{});
    hash.update(prefix);
    hash.update(&namespace);
    var number: [8]u8 = undefined;
    std.mem.writeInt(u64, &number, generation, .big);
    hash.update(&number);
    std.mem.writeInt(u64, &number, index.len, .big);
    hash.update(&number);
    hash.update(index);
    hash.update(document);
    var digest: pubn.Digest = undefined;
    hash.final(&digest);
    return prefix.* ++ digest;
}

const Record = struct {
    applied_index: u64,
    publication_digest: pubn.Digest,
    authority_epoch: u64,
    catalog_digest: pubn.Digest,
    source_digest: pubn.Digest,
    source_timestamp: u64,
    source_position: ?pubn.Position,
    receipt_key: pubn.ReceiptKey,
    previous_sequence: u64,
    producer_scope: pubn.Digest,
    repaired_by: ?pubn.Digest = null,

    fn save(self: Record, txn: anytype, id: []const u8) !void {
        var buffer: [2048]u8 = undefined;
        var writer = std.Io.Writer.fixed(&buffer);
        try std.json.Stringify.value(self, .{ .emit_strings_as_arrays = true }, &writer);
        try txn.put(id, writer.buffered());
    }

    fn read(txn: anytype, id: []const u8) !?Record {
        const raw = txn.get(id) catch |err| if (err == error.NotFound) return null else return err;
        if (raw.len > 2048) return error.ArtifactCatalogCorrupt;
        var buffer: [8192]u8 = undefined;
        var fixed = std.heap.FixedBufferAllocator.init(&buffer);
        return record_reader.parseFromSliceLeaky(Record, fixed.allocator(), raw, .{}) catch return error.ArtifactCatalogCorrupt;
    }
};

fn producerScope(command: pubn.Command) pubn.Digest {
    var hash = std.crypto.hash.Blake3.init(.{});
    var size: [8]u8 = undefined;
    std.mem.writeInt(u64, &size, command.producer_artifact_name.len, .big);
    hash.update(&size);
    hash.update(command.producer_artifact_name);
    hash.update(command.producer_scope_key);
    var digest: pubn.Digest = undefined;
    hash.final(&digest);
    return digest;
}

// Receipt keys also bind the catalog epoch. Keep the accepted sequence for
// this concrete output across unrelated catalog updates and retain no payload.
fn outputKey(id: []const u8, scope: pubn.Digest) [prefix.len + 65]u8 {
    return id[0 .. prefix.len + 32].* ++ "/".* ++ scope;
}

fn priorSequence(txn: anytype, id: []const u8) !u64 {
    const raw = txn.get(id) catch |err| if (err == error.NotFound) return 0 else return err;
    if (raw.len != 8) return error.ArtifactCatalogCorrupt;
    return std.mem.readInt(u64, raw[0..8], .big);
}

pub fn stage(txn: anytype, command: pubn.Command, source: pubn.Source, applied_index: u64) !void {
    const id = key(command.namespace, command.producer_generation, command.producer_name, source.document_key);
    if (try Record.read(txn, &id)) |old| {
        if (old.applied_index >= applied_index or std.mem.eql(u8, &old.publication_digest, &command.publication_digest)) return;
    }
    const accepted_key = pubn.receiptKey(command, source);
    const accepted = try pubn.receiptAt(txn, accepted_key);
    const record: Record = .{
        .applied_index = applied_index,
        .publication_digest = command.publication_digest,
        .authority_epoch = command.authority_epoch,
        .catalog_digest = command.catalog_digest,
        .source_digest = source.content_digest,
        .source_timestamp = source.timestamp,
        .source_position = source.input_position,
        .receipt_key = accepted_key,
        .producer_scope = producerScope(command),
        .previous_sequence = if (accepted) |receipt| receipt.sequence else try priorSequence(txn, &outputKey(&id, producerScope(command))),
    };
    try record.save(txn, &id);
}

/// A later catalog epoch has a different receipt key. A successful replacement
/// of the same producer's output still repairs its earlier rejection.
pub fn stageAcceptance(txn: anytype, command: pubn.Command, source: pubn.Source, sequence: u64) !void {
    const id = key(command.namespace, command.producer_generation, command.producer_name, source.document_key);
    const scope = producerScope(command);
    var encoded: [8]u8 = undefined;
    std.mem.writeInt(u64, &encoded, sequence, .big);
    try txn.put(&outputKey(&id, scope), &encoded);
    var record = (try Record.read(txn, &id)) orelse return;
    if (record.repaired_by != null or !std.mem.eql(u8, &record.producer_scope, &scope)) return;
    record.repaired_by = command.publication_digest;
    try record.save(txn, &id);
}

pub fn inspect(a: std.mem.Allocator, txn: anytype, namespace: [24]u8, generation: u64, index: []const u8, document: []const u8) !?types.DocumentArtifactManifest {
    const record = (try Record.read(txn, &key(namespace, generation, index, document))) orelse return null;
    const accepted = try pubn.receiptAt(txn, record.receipt_key);
    const status: enum { missing, stale, repaired } = if (record.repaired_by != null) .repaired else if (accepted) |receipt|
        if (receipt.sequence > record.previous_sequence) .repaired else .stale
    else if (record.previous_sequence != 0) .stale else .missing;
    var result: types.DocumentArtifactManifest = .{
        .document_id = try a.dupe(u8, document),
        .artifact_name = &.{},
        .artifact_id = &.{},
        .manifest_json = &.{},
        .manifest_version = 1,
        .generation = generation,
    };
    errdefer result.deinit(a);
    result.artifact_name = try a.dupe(u8, index);
    result.route_type = try a.dupe(u8, "graph_publication_inspection");
    result.content_type = try a.dupe(u8, "application/vnd.antfly.graph-publication-inspection+json");
    if (status != .repaired) result.last_error_code = try a.dupe(u8, "graph_cycle");
    result.manifest_json = try std.json.Stringify.valueAlloc(a, .{
        .index = index,
        .generation = generation,
        .output_status = status,
        .latest_rejection = .{
            .code = "graph_cycle",
            .retryable = false,
            .applied_index = record.applied_index,
            .candidate = &std.fmt.bytesToHex(record.publication_digest, .lower),
            .authority_epoch = record.authority_epoch,
            .configuration = &std.fmt.bytesToHex(record.catalog_digest, .lower),
            .source_fingerprint = &std.fmt.bytesToHex(record.source_digest, .lower),
            .source_timestamp = record.source_timestamp,
            .source_position = record.source_position,
        },
    }, .{});
    return result;
}
