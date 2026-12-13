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

const server_test_adapter = if (builtin.is_test) @import("antfly_server_test_sources").local_test_sources.storage_server_db_adapter else struct {};
const builtin = @import("builtin");
const replication_ingress = @import("replication_ingress.zig");
const std = @import("std");
const db_mod = @import("mod.zig");
const pages = @import("merge_page_contract.zig");
const types = db_mod.types;
const alloc = std.testing.allocator;

const schema =
    \\{"version":1,"storage_mode":"relational","default_type":"row","column_defaults":[{"column":"later","expression":{"op":"literal","type":"integer","value":"9"}}],"generated_columns":[{"column":"doubled","expression":{"op":"multiply","args":[{"op":"column","column":"id"},{"op":"literal","type":"integer","value":"2"}]}}],"relational_indexes":[{"name":"by_id","keys":[{"column":"id"}],"include_columns":["doubled"]}],"document_schemas":{"row":{"schema":{"type":"object","properties":{"id":{"type":"integer"},"doubled":{"type":"integer"},"later":{"type":"integer"}},"additionalProperties":false}}}}
;

test "time series merge tail streams source-preserving oversized row with bounded resume chunks" {
    const retained = @import("../retained_effects.zig");
    const frame = @import("../retained_frame.zig");
    const internal = @import("../internal_keys.zig");
    const tail = @import("merge_tail_reader.zig");
    var directory = try @import("../../common/test_directory.zig").TestDirectory.init("merge-tail-ref5");
    defer directory.cleanup();
    const options: db_mod.OpenOptions = .{ .identity_namespace = .{ .table_id = 11, .shard_id = 101, .range_id = 101 }, .start_optional_runtimes = false };
    var db = try db_mod.DB.open(alloc, directory.path(), options);
    defer db.close();
    try db.setSchemaJson(alloc, "{}");
    // A real first primary apply persists the physical namespace before the
    // separate retention admission. The bootstrap predates the retained cut.
    try server_test_adapter.applyOrdered(&db, .{ .timestamp_ns = 1, .writes = &.{.{ .key = "bootstrap", .value = "{}" }} }, .{ .term = 1, .index = 1 });
    const identity = try db.relationalTopologyIdentity();
    const scope: @import("online_source_contract.zig").Scope = .{
        .consumer_epoch = 1,
        .copy_attempt = .{ .donor_term = 1, .sequence = 1 },
        .receiver_namespace = .{ .table_id = 11, .shard_id = 102, .range_id = 102 },
        .fence = .{ .role = .merge_source, .transition_id = 100, .attempt = 1, .peer_group_id = 102, .owner_group_id = 101, .namespace = identity.namespace, .catalog_digest = identity.catalog_digest, .admission_epoch = identity.next_epoch },
    };
    const pin: [32]u8 = @splat(7);
    {
        var txn = try db.core.store.beginWriteTxn();
        errdefer txn.abort();
        _ = try retained.admitWithSourceCapabilities(&txn, scope.namespace(), 1, pin, retained.default_limit, false, true, false, true);
        try txn.commit();
    }
    const key = try internal.documentKeyAlloc(alloc, "large-row");
    defer alloc.free(key);
    const value = try alloc.alloc(u8, 17 * 1024 * 1024);
    defer alloc.free(value);
    @memset(value, 'x');
    {
        var txn = try db.core.store.beginWriteTxn();
        errdefer txn.abort();
        const ts_key = try internal.ttlKeyAlloc(alloc, "large-row");
        defer alloc.free(ts_key);
        const ts_value = try @import("../ttl.zig").encodeTimestampAlloc(alloc, 333, -1);
        defer alloc.free(ts_value);
        try txn.put(ts_key, ts_value);
        // Put a tombstone before the oversized row in the same chunked frame.
        // The retained timestamp word must carry the final allocator floor.
        const gone = try internal.documentKeyAlloc(alloc, "a-deleted");
        defer alloc.free(gone);
        try txn.delete(gone);
        var floor_bytes: [8]u8 = undefined;
        std.mem.writeInt(u64, &floor_bytes, 101, .little);
        try txn.put(@import("../ttl.zig").document_version_watermark_key, &floor_bytes);
        try txn.put(key, value);
        try txn.commit();
    }
    var read = try db.core.store.beginReadTxnWithBlockCacheAdmission(.transient);
    var transferred = false;
    errdefer if (!transferred) read.abort();
    const scratch = try alloc.alloc(u8, frame.chunk_bytes);
    errdefer if (!transferred) alloc.free(scratch);
    var cache: frame.View.ChunkCache = .{ .bytes = scratch };
    const retained_value = (try retained.readFrame(&read, scope.namespace(), 1, pin, 0, &cache)).?;
    const view = switch (retained_value) {
        .chunked => |v| v,
        .contiguous => return error.TestUnexpectedResult,
    };
    var session: tail.Session = .{
        .db = &db,
        .txn = read,
        .frame = retained_value,
        .chunk_buffer = scratch,
        .chunk_cache = cache,
        .scope = scope,
        .admission = .{ .ttl_sources = true, .namespace = scope.namespace(), .consumer_epoch = 1, .pin = pin, .start = 0, .acknowledged = 0, .snapshot_certificate = @splat(5), .admitted_applied_index = 1 },
        .sequence = 1,
        .total = view.effect_count,
    };
    transferred = true;
    defer session.deinit();
    var deletion = (try session.next(alloc, pages.max_rows, pages.max_bytes, .none)).?;
    defer deletion.deinit();
    try std.testing.expectEqualStrings("a-deleted", deletion.deletes[0]);
    try std.testing.expectEqual(@as(u64, 101), deletion.document_version_floor);
    try std.testing.expect(!deletion.frame_complete);
    var fragment = (try session.next(alloc, pages.max_rows, pages.max_bytes, .none)).?;
    defer fragment.deinit();
    try std.testing.expect(fragment.streamed != null);
    try std.testing.expect(fragment.frame_complete);
    const source: pages.Source = .{ .namespace = identity.namespace, .pin_digest = @splat(5), .applied_index = 1, .retention = .{ .epoch = 1, .after_sequence = 0 } };
    const context: types.MergeReplicationContext = .{ .transition_id = 100, .donor_group_id = 101, .receiver_group_id = 102, .identity_namespace = scope.receiver_namespace, .copy_attempt = scope.copy_attempt };
    try std.testing.expectError(error.MergePageChunkRequired, fragment.request(source, context, 1));
    const chunks = try fragment.chunkRequests(source, context, 1);
    const first = try chunks.requestAt(0);
    try std.testing.expectEqual(@as(u64, 333), first.merge_page.?.chunk.?.timestamp);
    try std.testing.expectEqual(@as(u64, 333), first.merge_page.?.document_version_floor);
    try std.testing.expectEqual(@as(i128, -1), std.mem.readInt(i128, &first.merge_page.?.chunk.?.ttl_source.?, .little));
    const wire = try @import("../../api/batch_internal.zig").encodeBatchRequest(alloc, first);
    defer alloc.free(wire);
    var decoded = try @import("../../api/batch_internal.zig").parseInternalBatchRequest(alloc, wire);
    defer decoded.deinit(alloc);
    try std.testing.expectEqual(first.merge_page.?.chunk.?.ttl_source, decoded.req.merge_page.?.chunk.?.ttl_source);
    try std.testing.expectEqual(first.merge_page.?.document_version_floor, decoded.req.merge_page.?.document_version_floor);
    try std.testing.expectEqual(@as(u64, value.len), first.merge_page.?.chunk.?.total_bytes);
    try std.testing.expectEqualSlices(u8, value[0..pages.chunk_bytes], first.merge_page.?.chunk.?.data);
    const resumed = try chunks.requestAt(pages.chunk_bytes);
    try std.testing.expectEqual(@as(u64, pages.chunk_bytes), resumed.merge_page.?.chunk.?.offset);
    try std.testing.expectEqualSlices(u8, value[pages.chunk_bytes .. 2 * pages.chunk_bytes], resumed.merge_page.?.chunk.?.data);
}

fn seal(input: types.BatchRequest) types.BatchRequest {
    var request = input;
    request.merge_page.?.digest = pages.commandDigest(request);
    return request;
}

fn apply(db: *db_mod.DB, index: *u64, request: types.BatchRequest) !void {
    try server_test_adapter.applyOrdered(&db, request, .{ .term = 1, .index = index.* + 1 });
    index.* += 1;
}

fn readCopyReceipt(db: *db_mod.DB) !std.json.Parsed(@import("merge_contract.zig").CopyReceipt) {
    var result = (try db.lookup(alloc, "", .{ .relational_topology_json = "{\"mode\":\"merge_copy_receipt\"}" })) orelse return error.TestUnexpectedResult;
    defer result.deinit(alloc);
    return std.json.parseFromSlice(@import("merge_contract.zig").CopyReceipt, alloc, result.json, .{ .allocate = .alloc_always });
}

fn applyChunk(db: *db_mod.DB, index: *u64, lsn: *u64, standby: bool, request: types.BatchRequest) !void {
    if (!standby) return apply(db, index, request);
    const encoded = try @import("replication_effects.zig").encodeBatchMutationRequestAlloc(alloc, request);
    defer alloc.free(encoded);
    try replication_ingress.applyRecord(db, .{ .kind = .batch_mutation, .payload_codec = .json, .cluster_id = 1, .timeline_id = 1, .epoch = 1, .lsn = lsn.* + 1, .previous_lsn = lsn.*, .payload = encoded });
    lsn.* += 1;
}

test "relational index system merge tail source proofs stage inertly with exact page replay" {
    const proof_batch = @import("source_proof_batch.zig");
    const publication = @import("artifact_publication.zig");
    const provenance = @import("artifact_producer_provenance.zig");
    var directory = try @import("../../common/test_directory.zig").TestDirectory.init("merge-proof-receiver");
    defer directory.cleanup();
    const options: db_mod.OpenOptions = .{ .identity_namespace = .{ .table_id = 11, .shard_id = 102, .range_id = 102 }, .start_optional_runtimes = false };
    var db = try db_mod.DB.open(alloc, directory.path(), options);
    defer db.close();
    try db.updateRange(.{ .start = "m", .end = "z" });
    var index: u64 = 0;
    var checkpoint: types.MergeReplicationCheckpoint = .{ .kind = .accept, .transition_id = 100, .donor_group_id = 101, .receiver_group_id = 102, .receiver_base_start = "m", .receiver_base_end = "z", .merged_start = "a", .merged_end = "z" };
    try apply(&db, &index, .{ .merge_checkpoint = checkpoint });
    const source: pages.Source = .{ .namespace = .{ .table_id = 11, .shard_id = 101, .range_id = 101 }, .pin_digest = @splat(7), .applied_index = 20, .retention = .{ .epoch = 3, .after_sequence = 40 }, .provenance_required = true };
    checkpoint.kind = .begin_copy;
    checkpoint.copy_attempt = .{ .donor_term = 1, .sequence = 1 };
    checkpoint.page_source = source;
    checkpoint.page_receiver_namespace = options.identity_namespace.?;
    try apply(&db, &index, .{ .merge_checkpoint = checkpoint });
    const context: types.MergeReplicationContext = .{ .transition_id = 100, .donor_group_id = 101, .receiver_group_id = 102, .identity_namespace = options.identity_namespace.?, .copy_attempt = checkpoint.copy_attempt };
    var page: pages.Command = .{ .source = source, .sequence = 1, .phase = .cleanup, .exhausted = true, .digest = @splat(0) };
    try apply(&db, &index, seal(.{ .merge_replication = context, .merge_page = page }));
    page.sequence = 2;
    page.phase = .rows;
    try apply(&db, &index, seal(.{ .merge_replication = context, .merge_page = page }));
    var namespace: publication.Namespace = undefined;
    @import("doc_identity.zig").encodeNamespace(&namespace, source.namespace);
    const logical_source = publication.Source{ .document_key = "b", .content_digest = @splat(3), .timestamp = 1, .input_position = null };
    const effect_key = try @import("../internal_keys.zig").chunkArtifactKeyAlloc(alloc, "b", "asset", 0);
    defer alloc.free(effect_key);
    const logical_effect = provenance.Effect{ .family = .document_artifact, .key = effect_key, .source_index = 0, .value_digest = null, .value_bytes = 0 };
    var logical_proof: provenance.Proof = .{ .namespace = namespace, .authority_epoch = 1, .catalog_digest = @splat(2), .producer_kind = .index, .producer_name = "index", .producer_generation = 1, .producer_artifact_name = "asset", .publication_digest = @splat(4), .input_digest = undefined, .sources = (&logical_source)[0..1], .artifact_sources = &.{}, .effects = (&logical_effect)[0..1] };
    logical_proof.input_digest = logical_proof.inputCommand().inputDigest();
    const raw = try provenance.encodeAlloc(alloc, logical_proof);
    defer alloc.free(raw);
    const value = try proof_batch.encodeValueAlloc(alloc, &.{1}, raw);
    defer alloc.free(value);
    const proof_key = proof_batch.mergeKey(namespace, source.pin_digest, logical_proof.publication_digest);
    page.sequence = 3;
    page.phase = .artifacts;
    page.exhausted = false;
    page.next = &proof_key;
    page.next_snapshot_position = .{ .object = 3, .offset = 64, .remaining = 0 };
    page.provenance_effects = &.{.{ .key = &proof_key, .value = value }};
    const request = seal(.{ .merge_replication = context, .merge_page = page });
    try apply(&db, &index, request);
    const stored = try db.core.store.get(alloc, &proof_key);
    defer alloc.free(stored);
    try std.testing.expectEqualSlices(u8, value, stored);
    try std.testing.expectError(error.NotFound, db.core.store.get(alloc, publication.authority_key));
    db.close();
    db = try db_mod.DB.open(alloc, directory.path(), options);
    try apply(&db, &index, request);
    const resumed = try db.core.store.get(alloc, &proof_key);
    defer alloc.free(resumed);
    try std.testing.expectEqualSlices(u8, value, resumed);
    const large_document = try alloc.alloc(u8, 2 * pages.chunk_bytes);
    defer alloc.free(large_document);
    @memset(large_document, 'c');
    const large_source = publication.Source{ .document_key = large_document, .content_digest = @splat(3), .timestamp = 1, .input_position = null };
    var large_proof = logical_proof;
    large_proof.publication_digest = @splat(6);
    large_proof.sources = (&large_source)[0..1];
    const large_effect_key = try @import("../internal_keys.zig").chunkArtifactKeyAlloc(alloc, large_document, "asset", 0);
    defer alloc.free(large_effect_key);
    var large_effect = logical_effect;
    large_effect.key = large_effect_key;
    large_proof.effects = (&large_effect)[0..1];
    large_proof.input_digest = large_proof.inputCommand().inputDigest();
    const large_raw = try provenance.encodeAlloc(alloc, large_proof);
    defer alloc.free(large_raw);
    const large_value = try proof_batch.encodeValueAlloc(alloc, &.{1}, large_raw);
    defer alloc.free(large_value);
    const large_key = proof_batch.mergeKey(namespace, source.pin_digest, large_proof.publication_digest);
    page.sequence = 4;
    page.after = &proof_key;
    page.next = &large_key;
    page.next_snapshot_position = .{ .object = 4, .offset = 64, .remaining = 0 };
    page.provenance_effects = &.{.{ .key = &large_key, .value = large_value }};
    const transfer = try pages.RowChunks(types.BatchRequest).init(seal(.{ .merge_replication = context, .merge_page = page }));
    const first = try transfer.requestAt(0);
    const middle = try transfer.requestAt(pages.chunk_bytes);
    const final_offset = ((large_value.len - 1) / pages.chunk_bytes) * pages.chunk_bytes;
    const final = try transfer.requestAt(final_offset);
    try apply(&db, &index, first);
    try std.testing.expectError(error.NotFound, db.core.store.get(alloc, &large_key));
    db.close();
    db = try db_mod.DB.open(alloc, directory.path(), options);
    try apply(&db, &index, first);
    try apply(&db, &index, middle);
    try std.testing.expectError(error.NotFound, db.core.store.get(alloc, &large_key));
    var remaining_offset: usize = 2 * pages.chunk_bytes;
    while (remaining_offset < final_offset) : (remaining_offset += pages.chunk_bytes) {
        try apply(&db, &index, try transfer.requestAt(remaining_offset));
        try std.testing.expectError(error.NotFound, db.core.store.get(alloc, &large_key));
    }
    try apply(&db, &index, final);
    const stored_large = try db.core.store.get(alloc, &large_key);
    defer alloc.free(stored_large);
    try std.testing.expectEqualSlices(u8, large_value, stored_large);
    try apply(&db, &index, final);
    var pending = (try db.mergeCopyPageStatus(alloc)).?;
    defer pending.deinit();
    try std.testing.expect(pending.value.provenance_pending);
    page.sequence = 5;
    page.after = &large_key;
    page.next = "";
    page.exhausted = true;
    page.next_snapshot_position = null;
    page.provenance_effects = &.{};
    try apply(&db, &index, seal(.{ .merge_replication = context, .merge_page = page }));
    page.sequence = 6;
    page.phase = .tail;
    page.after = "";
    page.tail = .{ .finish = .{ .through_sequence = 40, .applied_index = 20, .cut_digest = @splat(9) } };
    try std.testing.expectError(error.OnlineMergeProvenanceAdoptionRequired, db.batch(seal(.{ .merge_replication = context, .merge_page = page })));
}

test "relational index system merge chunks keep rows invisible until durable verified completion" {
    const chunks = @import("merge_page_chunks.zig");
    for ([_]bool{ false, true }) |relational| for ([_]bool{ false, true }) |tail| for ([_]bool{ false, true }) |rollback_pending| {
        var directory = try @import("../../common/test_directory.zig").TestDirectory.init("merge-chunk-receiver");
        defer directory.cleanup();
        const options: db_mod.OpenOptions = .{ .identity_namespace = .{ .table_id = 11, .shard_id = 102, .range_id = 102 }, .start_optional_runtimes = false };
        var db = try db_mod.DB.open(alloc, directory.path(), options);
        defer db.close();
        if (relational) try db.setSchemaJson(alloc,
            \\{"version":1,"storage_mode":"relational","default_type":"row","relational_indexes":[{"name":"by_id","keys":[{"column":"id"}]}],"document_schemas":{"row":{"schema":{"type":"object","properties":{"id":{"type":"integer"},"payload":{"type":"string"}},"additionalProperties":false}}}}
        );
        try db.updateRange(.{ .start = "m", .end = "z" });
        var index: u64 = 0;
        var checkpoint: types.MergeReplicationCheckpoint = .{ .kind = .accept, .transition_id = 100, .donor_group_id = 101, .receiver_group_id = 102, .receiver_base_start = "m", .receiver_base_end = "z", .merged_start = "a", .merged_end = "z" };
        try apply(&db, &index, .{ .merge_checkpoint = checkpoint });
        const source: pages.Source = .{ .namespace = .{ .table_id = 11, .shard_id = 101, .range_id = 101 }, .pin_digest = @splat(7), .applied_index = 20, .retention = if (tail) .{ .epoch = 3, .after_sequence = 40 } else null };
        checkpoint.kind = .begin_copy;
        checkpoint.copy_attempt = .{ .donor_term = 1, .sequence = 1 };
        checkpoint.page_source = source;
        checkpoint.page_receiver_namespace = options.identity_namespace.?;
        try apply(&db, &index, .{ .merge_checkpoint = checkpoint });
        const context: types.MergeReplicationContext = .{ .transition_id = 100, .donor_group_id = 101, .receiver_group_id = 102, .identity_namespace = options.identity_namespace.?, .copy_attempt = checkpoint.copy_attempt };
        var page: pages.Command = .{ .source = source, .sequence = 1, .phase = .cleanup, .exhausted = true, .digest = @splat(0) };
        try apply(&db, &index, seal(.{ .merge_replication = context, .merge_page = page }));
        page.phase = .rows;
        page.sequence = 2;
        if (tail) {
            try apply(&db, &index, seal(.{ .merge_replication = context, .merge_page = page }));
            page.phase = .artifacts;
            page.sequence = 3;
            try apply(&db, &index, seal(.{ .merge_replication = context, .merge_page = page }));
            page.phase = .tail;
            page.sequence = 4;
            page.exhausted = false;
            page.tail = .{ .fragment = .{ .sequence = 41, .offset = 0, .total_effects = 1, .frame_digest = @splat(8) } };
        } else page.next = "b";
        const payload = try alloc.alloc(u8, pages.chunk_bytes + 123);
        defer alloc.free(payload);
        @memset(payload, 'x');
        const logical = try std.json.Stringify.valueAlloc(alloc, .{ .id = @as(u32, 7), .payload = payload }, .{});
        defer alloc.free(logical);
        page.timestamps = &.{555};
        const row_request = seal(.{ .merge_replication = context, .merge_page = page, .writes = &.{.{ .key = "b", .value = logical }} });
        const transfer = try pages.RowChunks(types.BatchRequest).init(row_request);
        const first = try transfer.requestAt(0);
        const last = try transfer.requestAt(pages.chunk_bytes);
        try std.testing.expectError(error.MergePageSequenceGap, db.batch(last));
        {
            var txn = try db.core.store.beginReadTxn();
            defer txn.abort();
            var reader: chunks.NativeReader = .{ .txn = &txn };
            var canceled = std.atomic.Value(bool).init(true);
            try std.testing.expectError(error.Canceled, chunks.prepare(alloc, &reader, first, types.CancellationToken.fromAtomic(&canceled)));
        }
        var lsn: u64 = 0;
        try applyChunk(&db, &index, &lsn, relational, first);
        try std.testing.expect((try db.lookup(alloc, "b", .{})) == null);
        {
            var pending = (try db.mergeCopyPageStatus(alloc)).?;
            defer pending.deinit();
            try std.testing.expectEqual(page.sequence - 1, pending.value.sequence);
            try std.testing.expectEqual(@as(u64, pages.chunk_bytes), pending.value.assembly.?.next_offset);
            try std.testing.expectEqual(@as(u32, 0), pending.value.tail_offset);
        }
        db.close();
        db = try db_mod.DB.open(alloc, directory.path(), options);
        try applyChunk(&db, &index, &lsn, relational, first);
        if (rollback_pending) {
            var rollback = checkpoint;
            rollback.kind = .rollback;
            rollback.page_source = null;
            rollback.page_receiver_namespace = null;
            try apply(&db, &index, .{ .merge_checkpoint = rollback });
            db.close();
            db = try db_mod.DB.open(alloc, directory.path(), options);
            // A delayed sender can retry both sides of a fragmented page
            // after losing the rollback response. Neither stale chunk may
            // resurrect a row, the assembly, or the old receiver authority.
            try applyChunk(&db, &index, &lsn, relational, first);
            try applyChunk(&db, &index, &lsn, relational, last);
            try std.testing.expect((try db.lookup(alloc, "b", .{})) == null);
            try std.testing.expectError(error.NotFound, db.core.store.get(alloc, chunks.manifest_key));
            try std.testing.expectEqualStrings("m", db.core.byteRange().start);
            try std.testing.expectEqualStrings("z", db.core.byteRange().end);
            try std.testing.expectEqual(@as(?u64, 0), try @import("range_cardinality.zig").load(alloc, db.core.store));
            continue;
        }
        {
            var txn = try db.core.store.beginReadTxn();
            defer txn.abort();
            var reader: chunks.NativeReader = .{ .txn = &txn };
            var buffer: [16 * 1024]u8 = undefined;
            var bounded = std.heap.FixedBufferAllocator.init(&buffer);
            try std.testing.expectError(error.OutOfMemory, chunks.prepare(bounded.allocator(), &reader, last, .none));
        }
        const corrupt_data = try alloc.dupe(u8, last.merge_page.?.chunk.?.data);
        defer alloc.free(corrupt_data);
        corrupt_data[0] ^= 1;
        var corrupt = last;
        corrupt.merge_page.?.chunk.?.data = corrupt_data;
        corrupt.merge_page.?.chunk.?.chunk_digest = chunks.checksum(corrupt_data);
        corrupt = seal(corrupt);
        try std.testing.expectError(error.InvalidMergePage, db.batch(corrupt));
        try std.testing.expect((try db.lookup(alloc, "b", .{})) == null);
        try applyChunk(&db, &index, &lsn, relational, last);
        try std.testing.expectEqual(@as(u64, 555), try db.getTimestamp(alloc, "b"));
        var row = (try db.lookup(alloc, "b", .{})).?;
        defer row.deinit(alloc);
        var decoded = try std.json.parseFromSlice(std.json.Value, alloc, row.json, .{});
        defer decoded.deinit();
        try std.testing.expectEqualStrings(payload, decoded.value.object.get("payload").?.string);
        try std.testing.expectError(error.NotFound, db.core.store.get(alloc, chunks.manifest_key));
        db.close();
        db = try db_mod.DB.open(alloc, directory.path(), options);
        try applyChunk(&db, &index, &lsn, relational, first);
        try applyChunk(&db, &index, &lsn, relational, last);
        var complete = (try db.mergeCopyPageStatus(alloc)).?;
        defer complete.deinit();
        try std.testing.expectEqual(page.sequence, complete.value.sequence);
        try std.testing.expect(complete.value.assembly == null);
        if (tail) try std.testing.expectEqual(@as(u64, 41), complete.value.tail_sequence);
    };
}

test "relational index system retained merge tail fragments preserve deletes timestamps and exact final cut" {
    for ([_]bool{ false, true }) |relational| {
        var directory = try @import("../../common/test_directory.zig").TestDirectory.init("merge-tail-receiver");
        defer directory.cleanup();
        const options: db_mod.OpenOptions = .{ .identity_namespace = .{ .table_id = 11, .shard_id = 102, .range_id = 102 }, .start_optional_runtimes = false };
        var db = try db_mod.DB.open(alloc, directory.path(), options);
        defer db.close();
        if (relational) try db.setSchemaJson(alloc, schema);
        try db.updateRange(.{ .start = "m", .end = "z" });
        var index: u64 = 0;
        var checkpoint: types.MergeReplicationCheckpoint = .{ .kind = .accept, .transition_id = 100, .donor_group_id = 101, .receiver_group_id = 102, .receiver_base_start = "m", .receiver_base_end = "z", .merged_start = "a", .merged_end = "z" };
        try apply(&db, &index, .{ .merge_checkpoint = checkpoint });
        const source: pages.Source = .{ .namespace = .{ .table_id = 11, .shard_id = 101, .range_id = 101 }, .pin_digest = @splat(7), .applied_index = 20, .retention = .{ .epoch = 3, .after_sequence = 40 } };
        checkpoint.kind = .begin_copy;
        checkpoint.copy_attempt = .{ .donor_term = 1, .sequence = 1 };
        checkpoint.page_source = source;
        checkpoint.page_receiver_namespace = options.identity_namespace.?;
        try apply(&db, &index, .{ .merge_checkpoint = checkpoint });
        const context: types.MergeReplicationContext = .{ .transition_id = 100, .donor_group_id = 101, .receiver_group_id = 102, .identity_namespace = options.identity_namespace.?, .copy_attempt = checkpoint.copy_attempt };
        var page: pages.Command = .{ .source = source, .sequence = 1, .phase = .cleanup, .exhausted = true, .digest = @splat(0) };
        try apply(&db, &index, seal(.{ .merge_replication = context, .merge_page = page }));
        page.sequence = 2;
        page.phase = .rows;
        page.next = "b";
        page.timestamps = &.{123};
        try apply(&db, &index, seal(.{ .merge_replication = context, .merge_page = page, .writes = &.{.{ .key = "b", .value = "{\"id\":1,\"doubled\":2}" }} }));
        if (!relational) try std.testing.expectError(error.NotFound, db.core.store.get(alloc, @import("../ttl.zig").document_version_watermark_key));
        page.sequence = 3;
        page.phase = .artifacts;
        page.next = "";
        page.timestamps = &.{};
        try apply(&db, &index, seal(.{ .merge_replication = context, .merge_page = page }));
        var completed = checkpoint;
        completed.kind = .bootstrap_complete;
        completed.page_source = null;
        completed.page_receiver_namespace = null;
        completed.bootstrap_applied_index = 20;
        try std.testing.expectError(error.MergePageIncomplete, db.batch(.{ .merge_checkpoint = completed }));
        page.sequence = 4;
        page.phase = .tail;
        page.exhausted = false;
        page.tail = .{ .fragment = .{ .sequence = 41, .offset = 0, .total_effects = 2, .frame_digest = @splat(8) } };
        const first = seal(.{ .merge_replication = context, .merge_page = page, .deletes = &.{"b"} });
        try apply(&db, &index, first);
        db.close();
        db = try db_mod.DB.open(alloc, directory.path(), options);
        try apply(&db, &index, first); // lost page acknowledgement across reopen
        var finish = page;
        finish.sequence = 5;
        finish.exhausted = true;
        finish.tail = .{ .finish = .{ .through_sequence = 41, .applied_index = 50, .cut_digest = @splat(9) } };
        try std.testing.expectError(error.MergePageSequenceGap, db.batch(seal(.{ .merge_replication = context, .merge_page = finish })));
        page.sequence = 5;
        page.tail.?.fragment.offset = 1;
        page.timestamps = &.{555};
        const second = seal(.{ .merge_replication = context, .merge_page = page, .writes = &.{.{ .key = "c", .value = "{\"id\":2,\"doubled\":4}" }} });
        var different_frame = second;
        different_frame.merge_page.?.tail.?.fragment.frame_digest = @splat(10);
        different_frame = seal(different_frame);
        try std.testing.expectError(error.InvalidMergePage, db.batch(different_frame));
        if (relational) {
            var invalid = second;
            invalid.writes = &.{.{ .key = "c", .value = "{\"id\":2,\"doubled\":5}" }};
            invalid = seal(invalid);
            try std.testing.expectError(error.InvalidRelationalGeneratedValue, db.batch(invalid));
            var unchanged = (try db.mergeCopyPageStatus(alloc)).?;
            defer unchanged.deinit();
            try std.testing.expectEqual(@as(u32, 1), unchanged.value.tail_offset);
            try std.testing.expectEqual(@as(u64, 40), unchanged.value.tail_sequence);
        }
        // The native standby envelope is independently fail-closed and must
        // preserve the same tail fragment and its original row timestamp.
        const standby_payload = try @import("replication_effects.zig").encodeBatchMutationRequestAlloc(alloc, second);
        defer alloc.free(standby_payload);
        const standby_record: @import("replication_record.zig").RecordView = .{ .kind = .batch_mutation, .payload_codec = .json, .cluster_id = 1, .timeline_id = 1, .epoch = 1, .lsn = 1, .previous_lsn = 0, .payload = standby_payload };
        try replication_ingress.applyRecord(&db, standby_record);
        try replication_ingress.applyRecord(&db, standby_record);
        try std.testing.expectEqual(@as(u64, 555), try db.getTimestamp(alloc, "c"));
        var progress = (try db.mergeCopyPageStatus(alloc)).?;
        defer progress.deinit();
        try std.testing.expectEqual(@as(u64, 41), progress.value.tail_sequence);
        try std.testing.expectEqual(@as(u32, 0), progress.value.tail_offset);
        finish.sequence = 6;
        var skipped = finish;
        skipped.tail.?.finish.through_sequence = 42;
        try std.testing.expectError(error.MergePageSequenceGap, db.batch(seal(.{ .merge_replication = context, .merge_page = skipped })));
        try apply(&db, &index, seal(.{ .merge_replication = context, .merge_page = finish }));
        try std.testing.expectError(error.MergePageIncomplete, db.batch(.{ .merge_checkpoint = completed }));
        completed.bootstrap_applied_index = 50;
        try apply(&db, &index, .{ .merge_checkpoint = completed });
        try apply(&db, &index, first); // stale delete cannot roll progress back
        var done = (try db.mergeCopyPageStatus(alloc)).?;
        defer done.deinit();
        try std.testing.expectEqual(pages.Phase.complete, done.value.phase);
        try std.testing.expectEqual(@as(u64, 50), done.value.final_applied_index);
        try std.testing.expectEqual(@as(u64, 555), try db.getTimestamp(alloc, "c"));
    }
}

test "relational index system retained afterimages own original row timestamps after overwrite and reopen" {
    const retained = @import("../retained_effects.zig");
    for ([_]bool{ false, true }) |relational| {
        var directory = try @import("../../common/test_directory.zig").TestDirectory.init("merge-retained-timestamp");
        defer directory.cleanup();
        const options: db_mod.OpenOptions = .{ .identity_namespace = .{ .table_id = 11, .shard_id = 101, .range_id = 101 }, .start_optional_runtimes = false };
        var db = try db_mod.DB.open(alloc, directory.path(), options);
        defer db.close();
        if (relational) try db.setSchemaJson(alloc, schema);
        // Establish durable identity before admitting the source consumer.
        try db.batch(.{ .timestamp_ns = 100, .writes = &.{.{ .key = "b", .value = "{\"id\":0}" }} });
        const namespace = @import("online_source_contract.zig").namespaceBytes(db.core.identity_namespace);
        {
            var txn = try db.core.store.beginWriteTxn();
            errdefer txn.abort();
            _ = try retained.admit(&txn, namespace, 1, @splat(7), retained.default_limit);
            try txn.commit();
        }
        try db.batch(.{ .timestamp_ns = 111, .writes = &.{.{ .key = "b", .value = "{\"id\":1}" }} });
        try db.batch(.{ .timestamp_ns = 222, .writes = &.{.{ .key = "b", .value = "{\"id\":2}" }} });
        db.close();
        db = try db_mod.DB.open(alloc, directory.path(), options);
        try std.testing.expectEqual(@as(u64, 222), try db.getTimestamp(alloc, "b"));
        var txn = try db.core.store.beginReadTxn();
        defer txn.abort();
        for ([_]u64{ 111, 222 }, 0..) |timestamp, after| {
            var reader = (try retained.read(&txn, namespace, 1, @splat(7), after)).?;
            const effect = (try reader.next()).?;
            try std.testing.expectEqual(timestamp, effect.timestamp);
            if (relational) try std.testing.expectEqual(timestamp, try @import("algebraic/relational_row_codec.zig").rowWriteTimestampNs(effect.value.?));
            try std.testing.expect(try reader.next() == null);
        }
    }
}

test "relational index system merge tail binds graph writes and reads grouped source effects" {
    const catalog = @import("artifact_inventory.zig");
    const graph = @import("enrichment/artifact_codec.zig");
    const group_identity = @import("group_source_identity.zig");
    const internal = @import("../internal_keys.zig");
    const source = @import("online_source.zig");
    var directory = try @import("../../common/test_directory.zig").TestDirectory.init("merge-tail-artifacts");
    defer directory.cleanup();
    var db = try db_mod.DB.open(alloc, directory.path(), .{ .identity_namespace = .{ .table_id = 11, .shard_id = 101, .range_id = 101 }, .online_source_authority = .raft, .start_optional_runtimes = false });
    defer db.close();
    try db.setSchemaJson(alloc, "{}");
    try server_test_adapter.applyOrdered(&db, .{ .writes = &.{.{ .key = "bootstrap", .value = "{}" }} }, .{ .term = 1, .index = 1 });
    try db.addIndex(.{ .name = "g", .kind = .graph, .config_json = "{}", .coverage_generation = 7 });
    const identity = try db.relationalTopologyIdentity();
    const scope: source.Scope = .{
        .consumer_epoch = 1,
        .copy_attempt = .{ .donor_term = 1, .sequence = 1 },
        .receiver_namespace = .{ .table_id = 11, .shard_id = 102, .range_id = 102 },
        .fence = .{ .role = .merge_source, .transition_id = 100, .attempt = 1, .peer_group_id = 102, .owner_group_id = 101, .namespace = identity.namespace, .catalog_digest = identity.catalog_digest, .admission_epoch = identity.next_epoch },
    };
    const binding = binding: {
        var txn = try db.core.store.beginWriteTxn();
        errdefer txn.abort();
        const desired = try catalog.desiredCommand(alloc, &txn, scope.namespace(), try catalog.catalogs(&txn), try catalog.status(alloc, &txn, scope.namespace()), 16);
        try catalog.stageOrdered(alloc, &txn, desired, 1);
        try txn.commit();
        break :binding desired.binding;
    };
    try server_test_adapter.applyOrdered(&db, .{ .online_source = .{ .admit = .{ .scope = scope, .artifact_catalog = binding } } }, .{ .term = 1, .index = 2 });
    const edge = try internal.graphEdgeArtifactKeyAlloc(alloc, "doc", "g", "links", "target");
    defer alloc.free(edge);
    const stale = try graph.encodeGraphEdgeAlloc(alloc, null, 6, 1, 10, 11, "");
    defer alloc.free(stale);
    var marker: [16]u8 = undefined;
    std.mem.writeInt(u64, marker[0..8], 1, .little);
    std.mem.writeInt(u64, marker[8..16], 3, .little);
    {
        var txn = try db.core.store.beginWriteTxn();
        defer txn.abort();
        try txn.put(&internal.ordered_document_applied_entry_key, &marker);
        try txn.put(edge, stale);
        try std.testing.expectError(error.InvalidBatchRequest, txn.commit());
    }
    try std.testing.expect(try db.beginMergeTailRead(scope, 0) == null);
    {
        var read = try db.core.store.beginReadTxn();
        defer read.abort();
        try std.testing.expectError(error.NotFound, read.get(edge));
        try std.testing.expectEqualDeep(db_mod.OrderedApplyReceipt{ .term = 1, .index = 2 }, (try db.orderedApplyReceipt()).?);
    }

    const current = try graph.encodeGraphEdgeAlloc(alloc, null, 7, 1, 10, 11, "");
    defer alloc.free(current);
    const anchor = try group_identity.anchor(alloc, identity.namespace.table_id, @splat(3), @splat(4));
    defer alloc.free(anchor);
    const ttl = try internal.ttlKeyAlloc(alloc, anchor);
    defer alloc.free(ttl);
    var stamp: [8]u8 = undefined;
    std.mem.writeInt(u64, &stamp, 123, .little);
    {
        var txn = try db.core.store.beginWriteTxn();
        errdefer txn.abort();
        try txn.put(&internal.ordered_document_applied_entry_key, &marker);
        try txn.put(edge, current);
        try txn.put(ttl, &stamp);
        try txn.commit();
    }
    var session = (try db.beginMergeTailRead(scope, 0)).?;
    defer session.deinit();
    var fragment = (try session.next(alloc, pages.max_rows, pages.max_bytes, .none)).?;
    defer fragment.deinit();
    try std.testing.expect(fragment.frame_complete);
    try std.testing.expectEqual(@as(usize, 2), fragment.artifact_effects.len);
    for (fragment.artifact_effects) |effect| {
        if (std.mem.eql(u8, effect.key, edge)) {
            try std.testing.expectEqualSlices(u8, current, effect.value.?);
        } else {
            try std.testing.expectEqualSlices(u8, ttl, effect.key);
            try std.testing.expectEqualSlices(u8, &stamp, effect.value.?);
        }
    }
}

test "relational index system merge tail sessions decode bounded immutable fragments without live timestamp reads" {
    for ([_]bool{ false, true }) |relational| {
        var directory = try @import("../../common/test_directory.zig").TestDirectory.init("merge-tail-reader");
        defer directory.cleanup();
        const options: db_mod.OpenOptions = .{ .identity_namespace = .{ .table_id = 11, .shard_id = 101, .range_id = 101 }, .start_optional_runtimes = false };
        var db = try db_mod.DB.open(alloc, directory.path(), options);
        defer db.close();
        try db.setSchemaJson(alloc, if (relational) schema else "{}");
        const identity = try db.relationalTopologyIdentity();
        const scope: @import("online_source_contract.zig").Scope = .{
            .consumer_epoch = 1,
            .copy_attempt = .{ .donor_term = 1, .sequence = 1 },
            .receiver_namespace = .{ .table_id = 11, .shard_id = 102, .range_id = 102 },
            .fence = .{ .role = .merge_source, .transition_id = 100, .attempt = 1, .peer_group_id = 102, .owner_group_id = 101, .namespace = identity.namespace, .catalog_digest = identity.catalog_digest, .admission_epoch = identity.next_epoch },
        };
        var wrong_attempt = scope;
        wrong_attempt.copy_attempt.donor_term += 1;
        try std.testing.expect(!std.mem.eql(u8, &scope.pin(), &wrong_attempt.pin()));
        wrong_attempt.copy_attempt = .{ .donor_term = 1, .sequence = 0 };
        try std.testing.expectError(error.InvalidOnlineSourceCommand, wrong_attempt.validate());
        try server_test_adapter.applyOrdered(&db, .{ .online_source = .{ .admit = .{ .scope = scope } } }, .{ .term = 1, .index = 1 });
        try server_test_adapter.applyOrdered(&db, .{ .timestamp_ns = 111, .writes = &.{ .{ .key = "a", .value = "{\"id\":1}" }, .{ .key = "b", .value = "{\"id\":2}" } }, .deletes = &.{"c"} }, .{ .term = 1, .index = 2 });
        var session = (try db.beginMergeTailRead(scope, 0)).?;
        defer session.deinit();
        const frame_digest = session.frameDigest();
        var canceled = std.atomic.Value(bool).init(true);
        try std.testing.expectError(error.Canceled, session.next(alloc, 1, 1024, .fromAtomic(&canceled)));
        try std.testing.expectEqual(@as(u32, 0), session.offset);
        var failing = std.testing.FailingAllocator.init(alloc, .{ .fail_index = 0 });
        try std.testing.expectError(error.OutOfMemory, session.next(failing.allocator(), 1, 1024, .none));
        try std.testing.expectEqual(@as(u32, 0), session.offset);
        try std.testing.expectError(error.InvalidMergePage, session.next(alloc, pages.max_rows + 1, 1024, .none));
        // One oversized row is admitted for progress, never a second row.
        var first = (try session.next(alloc, 1, 1, .none)).?;
        defer first.deinit();
        try std.testing.expectEqualStrings("a", first.writes[0].key);
        try std.testing.expectEqual(@as(u64, 111), first.timestamps[0]);
        try std.testing.expect(!first.frame_complete);
        // Mutating the source after opening does not affect the pinned frame.
        try server_test_adapter.applyOrdered(&db, .{ .timestamp_ns = 222, .writes = &.{.{ .key = "b", .value = "{\"id\":3}" }} }, .{ .term = 1, .index = 3 });
        var second = (try session.next(alloc, 1, 1024, .none)).?;
        defer second.deinit();
        try std.testing.expectEqualStrings("b", second.writes[0].key);
        try std.testing.expectEqual(@as(u64, 111), second.timestamps[0]);
        var second_json = try std.json.parseFromSlice(std.json.Value, alloc, second.writes[0].value, .{});
        defer second_json.deinit();
        try std.testing.expectEqual(@as(i64, 2), second_json.value.object.get("id").?.integer);
        try std.testing.expectEqual(frame_digest, second.tail.fragment.frame_digest);
        try std.testing.expectEqual(@as(u32, 1), second.tail.fragment.offset);
        var third = (try session.next(alloc, 1, 1024, .none)).?;
        defer third.deinit();
        try std.testing.expectEqualStrings("c", third.deletes[0]);
        try std.testing.expect(third.frame_complete);
        try std.testing.expect(try session.next(alloc, 1, 1024, .none) == null);
        // Scope identity alone cannot manufacture the transferable source cut.
        try std.testing.expectError(error.SourceSnapshotCutMismatch, first.request(.{
            .namespace = identity.namespace,
            .pin_digest = scope.pin(),
            .applied_index = 1,
            .retention = .{ .epoch = 1, .after_sequence = 0 },
        }, .{ .transition_id = 100, .donor_group_id = 101, .receiver_group_id = 102, .identity_namespace = scope.receiver_namespace, .copy_attempt = .{ .donor_term = 1, .sequence = 1 } }, 1));
        {
            // Document TTL-only changes are valid. Typed rows must update
            // packed metadata atomically or capture rejects the transaction.
            const internal = @import("../internal_keys.zig");
            const ttl_key = try internal.ttlKeyAlloc(alloc, "b");
            defer alloc.free(ttl_key);
            var timestamp: [8]u8 = undefined;
            std.mem.writeInt(u64, &timestamp, 333, .little);
            var txn = try db.core.store.beginWriteTxn();
            var transaction_finished = false;
            defer if (!transaction_finished) txn.abort();
            try txn.put(ttl_key, &timestamp);
            if (relational) {
                try std.testing.expectError(error.RetainedEffectsCorrupt, txn.commit());
                txn.abort();
                transaction_finished = true;
                var read = try db.core.store.beginReadTxn();
                defer read.abort();
                try std.testing.expectEqual(@as(u64, 222), std.mem.readInt(u64, (try read.get(ttl_key))[0..8], .little));
                try std.testing.expect(try db.beginMergeTailRead(scope, 2) == null);
                continue;
            }
            try txn.commit();
            transaction_finished = true;
            var refreshed = (try db.beginMergeTailRead(scope, 2)).?;
            defer refreshed.deinit();
            var fragment = (try refreshed.next(alloc, 128, pages.max_bytes, .none)).?;
            defer fragment.deinit();
            try std.testing.expectEqual(@as(u64, 333), fragment.timestamps[0]);
            try std.testing.expectEqualStrings("b", fragment.writes[0].key);
            var json = try std.json.parseFromSlice(std.json.Value, alloc, fragment.writes[0].value, .{});
            defer json.deinit();
            try std.testing.expectEqual(@as(i64, 3), json.value.object.get("id").?.integer);
        }
    }
}

test "relational index system merge page admission bounds work and authenticates metadata" {
    const context: types.MergeReplicationContext = .{ .transition_id = 1, .donor_group_id = 2, .receiver_group_id = 3, .identity_namespace = .{ .table_id = 1, .shard_id = 3, .range_id = 3 }, .copy_attempt = .{ .donor_term = 1, .sequence = 1 } };
    const source: pages.Source = .{ .namespace = .{ .table_id = 1, .shard_id = 2, .range_id = 2 }, .pin_digest = @splat(7), .applied_index = 10 };
    var request = seal(.{ .merge_replication = context, .merge_page = .{ .source = source, .sequence = 1, .phase = .rows, .next = "b", .exhausted = false, .digest = @splat(0), .timestamps = &.{123} }, .writes = &.{.{ .key = "b", .value = "{}" }} });
    try pages.validateRequest(request);
    const digest = request.merge_page.?.digest;
    request.merge_page.?.timestamps = &.{124};
    try std.testing.expectError(error.InvalidMergePage, pages.validateRequest(request));
    request = seal(request);
    try std.testing.expect(!std.mem.eql(u8, &digest, &request.merge_page.?.digest));
    const too_many = @as([(pages.max_rows + 1)]types.BatchWrite, @splat(.{ .key = "b", .value = "{}" }));
    const times = @as([(pages.max_rows + 1)]u64, @splat(123));
    request.writes = &too_many;
    request.merge_page.?.timestamps = &times;
    request = seal(request);
    try std.testing.expectError(error.InvalidMergePage, pages.validateRequest(request));
    const wide = try alloc.alloc(u8, pages.max_bytes + 1);
    defer alloc.free(wide);
    @memset(wide, 'x');
    request.writes = &.{.{ .key = "b", .value = wide }};
    request.merge_page.?.timestamps = &.{123};
    request = seal(request);
    try pages.validateRequest(request); // one indivisible effect makes progress
    request.writes = &.{ .{ .key = "b", .value = "{}" }, .{ .key = "c", .value = wide } };
    request.merge_page.?.next = "c";
    request.merge_page.?.timestamps = &.{ 123, 124 };
    request = seal(request);
    try std.testing.expectError(error.InvalidMergePage, pages.validateRequest(request));
}

test "relational index system merge pages commit effects and cursors with reopen retry cancellation fences" {
    for ([_]bool{ false, true }) |relational| {
        var directory = try @import("../../common/test_directory.zig").TestDirectory.init("merge-page-receiver");
        defer directory.cleanup();
        const options: db_mod.OpenOptions = .{ .identity_namespace = .{ .table_id = 11, .shard_id = 102, .range_id = 102 }, .start_optional_runtimes = false };
        var db = try db_mod.DB.open(alloc, directory.path(), options);
        defer db.close();
        if (relational) try db.setSchemaJson(alloc, schema);
        try db.updateRange(.{ .start = "m", .end = "z" });
        try db.batch(.{ .writes = &.{.{ .key = "m", .value = "{\"id\":9,\"doubled\":18}" }} });
        var index: u64 = 0;
        var checkpoint: types.MergeReplicationCheckpoint = .{ .kind = .accept, .transition_id = 100, .donor_group_id = 101, .receiver_group_id = 102, .receiver_base_start = "m", .receiver_base_end = "z", .merged_start = "a", .merged_end = "z" };
        try apply(&db, &index, .{ .merge_checkpoint = checkpoint });
        var context: types.MergeReplicationContext = .{ .transition_id = 100, .donor_group_id = 101, .receiver_group_id = 102, .identity_namespace = db.core.identity_namespace };
        // Retained data from an earlier partial attempt must be cleaned before
        // the immutable pinned source is copied; base-range rows stay live.
        try apply(&db, &index, .{ .merge_replication = context, .writes = &.{.{ .key = "b", .value = "{\"id\":3,\"doubled\":6}" }} });
        const source: pages.Source = .{ .namespace = .{ .table_id = 11, .shard_id = 101, .range_id = 101 }, .pin_digest = @splat(7), .applied_index = 20 };
        checkpoint.kind = .begin_copy;
        checkpoint.copy_attempt = .{ .donor_term = 1, .sequence = 1 };
        checkpoint.page_source = source;
        checkpoint.page_receiver_namespace = context.identity_namespace;
        context.copy_attempt = checkpoint.copy_attempt;
        try apply(&db, &index, .{ .merge_checkpoint = checkpoint });
        try std.testing.expectError(error.MergePageRequired, db.batch(.{ .merge_replication = context, .deletes = &.{"b"} }));
        var command: pages.Command = .{ .source = source, .sequence = 1, .phase = .cleanup, .exhausted = true, .digest = @splat(0) };
        // Sender cannot claim cleanup EOF while retained primary data remains.
        try std.testing.expectError(error.InvalidMergePage, db.batch(seal(.{ .merge_replication = context, .merge_page = command })));
        command.next = "b";
        const cleanup = seal(.{ .merge_replication = context, .merge_page = command, .deletes = &.{"b"} });
        try apply(&db, &index, cleanup);
        try apply(&db, &index, cleanup); // lost acknowledgement, new Raft entry
        var changed = cleanup;
        changed.merge_page.?.exhausted = false;
        changed = seal(changed);
        try std.testing.expectError(error.InvalidMergePage, db.batch(changed));
        var progress = (try db.mergeCopyPageStatus(alloc)).?;
        defer progress.deinit();
        try std.testing.expectEqual(pages.Phase.rows, progress.value.phase);
        try std.testing.expectEqual(@as(u64, 1), progress.value.sequence);
        command = .{ .source = source, .sequence = 2, .phase = .rows, .next = "b", .exhausted = false, .digest = @splat(0), .timestamps = &.{123} };
        var row = seal(.{ .merge_replication = context, .merge_page = command, .writes = &.{.{ .key = "b", .value = "{\"id\":7,\"doubled\":14}" }} });
        if (relational) {
            var bad = row;
            bad.writes = &.{.{ .key = "b", .value = "{\"id\":7,\"doubled\":15}" }};
            bad = seal(bad);
            try std.testing.expectError(error.InvalidRelationalGeneratedValue, db.batch(bad));
            var unchanged = (try db.mergeCopyPageStatus(alloc)).?;
            defer unchanged.deinit();
            try std.testing.expectEqual(@as(u64, 1), unchanged.value.sequence);
        }
        var wrong_pin = row;
        wrong_pin.merge_page.?.source.pin_digest = @splat(8);
        wrong_pin = seal(wrong_pin);
        try std.testing.expectError(error.MergeCopyFenced, db.batch(wrong_pin));
        var base_row = row;
        base_row.writes = &.{.{ .key = "m", .value = "{\"id\":7,\"doubled\":14}" }};
        base_row.merge_page.?.next = "m";
        base_row = seal(base_row);
        try std.testing.expectError(error.KeyOutOfRange, db.batch(base_row));
        // Bulk writes commit directly. Preserve the receiver's base row and
        // atomically commit the copied row with its merge cursor while bulk
        // admission is active; reopen must retain both effects.
        try db.beginPrimaryStoreAutoBulkIngestSession();
        try apply(&db, &index, .{ .writes = &.{.{ .key = "m", .value = "{\"id\":9,\"doubled\":18}" }} });
        try apply(&db, &index, row);
        try db.finishPrimaryStoreAutoBulkIngestSessionWithOptions(.{});
        try std.testing.expect(!db.bulk_ingest_session.snapshot().active_session);
        db.close();
        db = try db_mod.DB.open(alloc, directory.path(), options);
        const base_row_after_reopen = (try db.get(alloc, "m")).?;
        defer alloc.free(base_row_after_reopen);
        var base_value = try std.json.parseFromSlice(std.json.Value, alloc, base_row_after_reopen, .{});
        defer base_value.deinit();
        try std.testing.expectEqual(@as(i64, 9), base_value.value.object.get("id").?.integer);
        try std.testing.expectEqual(@as(i64, 18), base_value.value.object.get("doubled").?.integer);
        try apply(&db, &index, cleanup); // old cleanup cannot delete copied b
        try apply(&db, &index, row);
        try apply(&db, &index, .{ .merge_checkpoint = checkpoint }); // must not reset cursor
        var resumed = (try db.mergeCopyPageStatus(alloc)).?;
        defer resumed.deinit();
        try std.testing.expectEqual(@as(u64, 2), resumed.value.sequence);
        try std.testing.expectEqualStrings("b", resumed.value.cursor);
        if (relational) {
            const key = try @import("../internal_keys.zig").relationalRowKeyAlloc(alloc, "b");
            defer alloc.free(key);
            const packed_row = try db.core.store.get(alloc, key);
            defer alloc.free(packed_row);
            var view = db.core.acquireSchemaView().?;
            defer view.release();
            const typed = try @import("algebraic/relational_row_codec.zig").ordinalRowView(packed_row, view.tableSchema().*, view.physicalLayout());
            try std.testing.expectEqual(@as(u64, 123), typed.writeTimestampNs());
            try std.testing.expect((try typed.findCell(typed.ordinalForName("later").?)) == null);
        }
        // Missing a page or skipping a key is a retryable coordinator bug,
        // never an authorization to declare a complete source copy.
        var skipped = row;
        skipped.merge_page.?.sequence = 4;
        skipped = seal(skipped);
        try std.testing.expectError(error.MergePageSequenceGap, db.batch(skipped));
        command = .{ .source = source, .sequence = 3, .phase = .rows, .after = "b", .next = "c", .exhausted = true, .digest = @splat(0), .timestamps = &.{456} };
        const standby_request = seal(.{ .merge_replication = context, .merge_page = command, .writes = &.{.{ .key = "c", .value = "{\"id\":8,\"doubled\":16}" }} });
        const standby_payload = try @import("replication_effects.zig").encodeBatchMutationRequestAlloc(alloc, standby_request);
        defer alloc.free(standby_payload);
        const standby_record: @import("replication_record.zig").RecordView = .{ .kind = .batch_mutation, .payload_codec = .json, .cluster_id = 1, .timeline_id = 1, .epoch = 1, .lsn = 1, .previous_lsn = 0, .payload = standby_payload };
        try replication_ingress.applyRecord(&db, standby_record);
        db.close();
        db = try db_mod.DB.open(alloc, directory.path(), options);
        try replication_ingress.applyRecord(&db, standby_record);
        if (relational) {
            const key = try @import("../internal_keys.zig").relationalRowKeyAlloc(alloc, "c");
            defer alloc.free(key);
            const packed_row = try db.core.store.get(alloc, key);
            defer alloc.free(packed_row);
            var view = db.core.acquireSchemaView().?;
            defer view.release();
            const typed = try @import("algebraic/relational_row_codec.zig").ordinalRowView(packed_row, view.tableSchema().*, view.physicalLayout());
            try std.testing.expectEqual(@as(u64, 456), typed.writeTimestampNs());
            try std.testing.expect((try typed.findCell(typed.ordinalForName("later").?)) == null);
        }
        var complete = checkpoint;
        complete.kind = .bootstrap_complete;
        complete.page_source = null;
        complete.page_receiver_namespace = null;
        complete.bootstrap_applied_index = source.applied_index;
        try std.testing.expectError(error.MergePageIncomplete, db.batch(.{ .merge_checkpoint = complete }));
        command.sequence = 4;
        command.phase = .artifacts;
        command.after = "";
        command.next = "";
        command.timestamps = &.{};
        try apply(&db, &index, seal(.{ .merge_replication = context, .merge_page = command }));
        try apply(&db, &index, .{ .merge_checkpoint = complete });
        {
            var receipt = try readCopyReceipt(&db);
            defer receipt.deinit();
            const observed = receipt.value.state.?;
            try std.testing.expectEqual(!relational, receipt.value.row_derived_document);
            try std.testing.expect(receipt.value.namespace.eql(options.identity_namespace.?));
            try std.testing.expectEqualStrings("a", receipt.value.range.start);
            try std.testing.expectEqualStrings("z", receipt.value.range.end);
            try std.testing.expectEqual(@as(u64, 100), observed.transition_id);
            try std.testing.expectEqual(@as(u64, 101), observed.donor_group_id);
            try std.testing.expectEqual(@as(u64, 102), observed.receiver_group_id);
            try std.testing.expectEqual(@import("merge_contract.zig").Phase.accepting, observed.phase);
            try std.testing.expect(observed.bootstrap_complete);
            try std.testing.expectEqual(source.applied_index, observed.bootstrap_applied_index);
            try std.testing.expectEqualDeep(checkpoint.copy_attempt, observed.copy_attempt);
            try std.testing.expectEqualStrings("m", observed.receiver_base_range.start);
            try std.testing.expectEqualStrings("z", observed.receiver_base_range.end);
            try std.testing.expectEqualStrings("a", observed.merged_range.?.start);
            try std.testing.expectEqualStrings("z", observed.merged_range.?.end);
            db.close();
            db = try db_mod.DB.open(alloc, directory.path(), options);
            var reopened = try readCopyReceipt(&db);
            defer reopened.deinit();
            try std.testing.expectEqualDeep(receipt.value, reopened.value);
        }
        if (relational) {
            for (0..128) |_| {
                if ((try db.relationalIndexBuildStatus("by_id")).state == .ready) break;
                _ = try db.runRelationalIndexMaintenancePass();
            } else return error.IndexBuildDidNotConverge;
            var reader = try db.beginRelationalRows(alloc, .{ .index = "by_id", .fields = &.{ "id", "doubled" } });
            defer reader.deinit();
            var covered = try reader.nextPage(alloc, std.testing.io, .{ .rows = 10, .records = 100, .time_ns = std.time.ns_per_s });
            defer covered.deinit();
            try std.testing.expectEqual(@as(usize, 3), covered.rows.len);
            try std.testing.expectEqual(@as(usize, 0), covered.primary_lookups);
        }
        // New attempt starts at cleanup. An old attempt's page and delayed
        // completion can no longer mutate or certify that replacement.
        checkpoint.copy_attempt.sequence += 1;
        try apply(&db, &index, .{ .merge_checkpoint = checkpoint });
        {
            var replaced_receipt = try readCopyReceipt(&db);
            defer replaced_receipt.deinit();
            try std.testing.expect(!replaced_receipt.value.state.?.bootstrap_complete);
            try std.testing.expectEqual(@as(u64, 0), replaced_receipt.value.state.?.bootstrap_applied_index);
            try std.testing.expectEqualDeep(checkpoint.copy_attempt, replaced_receipt.value.state.?.copy_attempt);
        }
        try std.testing.expectEqual(@as(?u64, 1), try @import("range_cardinality.zig").load(alloc, db.core.store));
        try apply(&db, &index, row);
        var replaced = (try db.mergeCopyPageStatus(alloc)).?;
        defer replaced.deinit();
        try std.testing.expectEqual(@as(u64, 0), replaced.value.sequence);
        try apply(&db, &index, .{ .merge_checkpoint = complete });
        complete.kind = .rollback;
        complete.copy_attempt = checkpoint.copy_attempt;
        complete.bootstrap_applied_index = 0;
        try apply(&db, &index, .{ .merge_checkpoint = complete });
        row.merge_replication.?.copy_attempt = checkpoint.copy_attempt;
        row = seal(row);
        try apply(&db, &index, row); // cancellation remains terminal on replay
        db.close();
        db = try db_mod.DB.open(alloc, directory.path(), options);
        {
            var aborted_receipt = try readCopyReceipt(&db);
            defer aborted_receipt.deinit();
            const observed = aborted_receipt.value.state.?;
            try std.testing.expectEqual(@import("merge_contract.zig").Phase.rolled_back, observed.phase);
            try std.testing.expect(!observed.bootstrap_complete);
            try std.testing.expectEqual(@as(u64, 0), observed.bootstrap_applied_index);
            try std.testing.expectEqualDeep(checkpoint.copy_attempt, observed.copy_attempt);
            try std.testing.expect(aborted_receipt.value.namespace.eql(options.identity_namespace.?));
            try std.testing.expectEqualStrings("m", aborted_receipt.value.range.start);
            try std.testing.expectEqualStrings("z", aborted_receipt.value.range.end);
        }
        try std.testing.expectEqualStrings("m", db.core.byteRange().start);
        try std.testing.expectEqual(@as(?u64, 1), try @import("range_cardinality.zig").load(alloc, db.core.store));
    }
}
