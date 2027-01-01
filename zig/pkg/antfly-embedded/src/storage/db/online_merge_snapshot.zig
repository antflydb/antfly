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

//! Bounded logical row pages from a verified immutable source artifact. Archive
//! positions are committed with receiver row receipts; no primary scan or live
//! recapture is permitted. A replica-local cache only avoids repeated decoding
//! of the same oversized row and is never authoritative progress.
const server_test_adapter = if (builtin.is_test) @import("antfly_server_test_sources").local_test_sources.storage_server_db_adapter else struct {};
const builtin = @import("builtin");
const std = @import("std");
const record_reader = @import("antfly-json").records;
const DB = @import("antfly_source_root").antfly_sources.physical_db.DB;
const source = @import("online_source.zig");
const pages = @import("merge_page_contract.zig");
const types = @import("types.zig");
const verifier = @import("../portable_source_verifier.zig");
const Certificate = @import("../source_snapshot.zig").Certificate;
const Allocator = std.mem.Allocator;
const VectorDescriptor = @import("online_vector_snapshot.zig").RawDescriptor;
const ProofDescriptor = @import("source_proof_batch.zig").Descriptor;
const VectorStream = struct {
    descriptor: VectorDescriptor,
    base: types.BatchRequest,
    hash: std.crypto.hash.sha2.Sha256 = .init(.{}),
    hashed: u64 = 0,
    digest: ?pages.Digest = null,
};
const ProofStream = struct {
    descriptor: ProofDescriptor,
    base: types.BatchRequest,
    hash: std.crypto.hash.sha2.Sha256 = .init(.{}),
    hashed: u64 = 0,
    digest: ?pages.Digest = null,
};

pub const Cache = struct {
    arena: ?std.heap.ArenaAllocator = null,
    sequence: ?u64 = null,
    // Keep metadata-only verifier slices until a page is acknowledged. On
    // restart the durable receipt revisits any not-yet-acknowledged metadata.
    document_version_floor: u64 = 0,
    position: pages.SnapshotPosition = .{ .object = 0, .offset = 0, .remaining = 0 },
    request: ?types.BatchRequest = null,
    chunks: ?pages.RowChunks(types.BatchRequest) = null,
    vector: ?VectorStream = null,
    proof: ?ProofStream = null,
    pub fn clear(self: *Cache) void {
        if (self.arena) |*arena| arena.deinit();
        self.* = .{};
    }
};

fn outputVector(alloc: Allocator, scope: source.Scope, cache: *Cache, receipt: pages.Progress, reader: *verifier.ObjectReader, cancellation: types.CancellationToken) ![]u8 {
    const vector = &cache.vector.?;
    if (vector.digest == null) {
        // One bounded hash slice per owner call; a restart recomputes from the
        // same certified descriptor and can never substitute live bytes.
        const end = @min(vector.descriptor.value_len, vector.hashed + 4 * pages.chunk_bytes);
        var scratch: [64 * 1024]u8 = undefined;
        while (vector.hashed < end) {
            try cancellation.check();
            const count: usize = @intCast(@min(scratch.len, end - vector.hashed));
            try vector.descriptor.read(reader, vector.hashed, scratch[0..count]);
            vector.hash.update(scratch[0..count]);
            vector.hashed += count;
        }
        if (vector.hashed != vector.descriptor.value_len) return output(alloc, scope, cache, receipt);
        vector.digest = vector.hash.finalResult();
    }
    const offset = if (receipt.assembly) |assembly| assembly.next_offset else 0;
    if (offset >= vector.descriptor.value_len or offset % pages.chunk_bytes != 0) return error.InvalidMergePage;
    const count: usize = @intCast(@min(pages.chunk_bytes, vector.descriptor.value_len - offset));
    const data = try alloc.alloc(u8, count);
    defer alloc.free(data);
    try cancellation.check();
    try vector.descriptor.read(reader, offset, data);
    var request = vector.base;
    request.merge_page.?.chunk = .{ .payload = .artifact, .row_key = vector.descriptor.key.?, .timestamp = 0, .total_bytes = vector.descriptor.value_len, .row_digest = vector.digest.?, .offset = offset, .data = data, .chunk_digest = @import("merge_page_chunks.zig").checksum(data) };
    request.merge_page.?.digest = pages.commandDigest(request);
    try pages.validateRequest(request);
    return std.json.Stringify.valueAlloc(alloc, @import("online_merge_io_contract.zig").Prepared{ .scope = scope, .request = request }, .{});
}

fn outputProof(alloc: Allocator, scope: source.Scope, cache: *Cache, receipt: pages.Progress, reader: *verifier.ObjectReader, cancellation: types.CancellationToken) ![]u8 {
    const proof = &cache.proof.?;
    if (proof.digest == null) {
        const end = @min(proof.descriptor.value_len, proof.hashed + 4 * pages.chunk_bytes);
        var scratch: [64 * 1024]u8 = undefined;
        while (proof.hashed < end) {
            try cancellation.check();
            const count: usize = @intCast(@min(scratch.len, end - proof.hashed));
            try proof.descriptor.read(reader, proof.hashed, scratch[0..count]);
            proof.hash.update(scratch[0..count]);
            proof.hashed += count;
        }
        if (proof.hashed != proof.descriptor.value_len) return output(alloc, scope, cache, receipt);
        proof.digest = proof.hash.finalResult();
    }
    const offset = if (receipt.assembly) |assembly| assembly.next_offset else 0;
    if (offset >= proof.descriptor.value_len or offset % pages.chunk_bytes != 0) return error.InvalidMergePage;
    const count: usize = @intCast(@min(pages.chunk_bytes, proof.descriptor.value_len - offset));
    const data = try alloc.alloc(u8, count);
    defer alloc.free(data);
    try cancellation.check();
    try proof.descriptor.read(reader, offset, data);
    var request = proof.base;
    request.merge_page.?.chunk = .{ .payload = .provenance, .row_key = request.merge_page.?.next, .timestamp = 0, .total_bytes = proof.descriptor.value_len, .row_digest = proof.digest.?, .offset = offset, .data = data, .chunk_digest = @import("merge_page_chunks.zig").checksum(data) };
    request.merge_page.?.digest = pages.commandDigest(request);
    try pages.validateRequest(request);
    return std.json.Stringify.valueAlloc(alloc, @import("online_merge_io_contract.zig").Prepared{ .scope = scope, .request = request }, .{});
}

fn output(alloc: Allocator, scope: source.Scope, cache: *Cache, receipt: pages.Progress) ![]u8 {
    const request = if (cache.chunks) |chunks| try chunks.requestAt(if (receipt.assembly) |assembly| assembly.next_offset else 0) else cache.request;
    return std.json.Stringify.valueAlloc(alloc, @import("online_merge_io_contract.zig").Prepared{ .scope = scope, .request = request }, .{});
}

fn exact(reader: *verifier.ObjectReader, object: u32, offset: u64, bytes: []u8) !void {
    var read: usize = 0;
    while (read < bytes.len) {
        const n = try reader.readAt(object, try std.math.add(u64, offset, read), bytes[read..]);
        if (n == 0) return error.SourceSnapshotCorrupt;
        read += n;
    }
}
fn number(comptime T: type, reader: *verifier.ObjectReader, object: u32, offset: u64) !T {
    var bytes: [@sizeOf(T)]u8 = undefined;
    try exact(reader, object, offset, &bytes);
    return std.mem.readInt(T, &bytes, .little);
}

pub fn executeJson(db: *DB, alloc: Allocator, scope: source.Scope, receipt: pages.Progress, certificate: Certificate, cancellation: types.CancellationToken) ![]u8 {
    try @import("online_merge_io.zig").requireSnapshotIndexes(db, alloc, scope, receipt.source, certificate);
    const io = db.backend_runtime.filesystemIo() orelse return error.BackendRuntimeIoUnavailable;
    const shared = &db.local_execution.online_merge_reader;
    try shared.mutex.lock(io);
    defer shared.mutex.unlock(io);
    const progress = try db.onlineSourceStatus(scope);
    if (progress.phase == .released or progress.snapshot_phase != .published or !std.mem.eql(u8, &progress.snapshot_certificate, &try certificate.digest())) return error.SourceSnapshotCutMismatch;
    if (shared.scope == null or !std.meta.eql(shared.scope.?, scope)) {
        shared.snapshot.clear();
        shared.scope = scope;
    }
    const cache = &shared.snapshot;
    if (cache.sequence == null or cache.sequence.? != receipt.sequence) {
        cache.clear();
        cache.sequence = receipt.sequence;
        cache.position = receipt.snapshot_position orelse .{ .object = 0, .offset = 0, .remaining = 0 };
    }
    if (cache.request != null) return output(alloc, scope, cache, receipt);
    const pins = @import("source_pin.zig");
    const lock_path = try pins.lockPath(alloc, db.core.path, (try pins.locate(db, scope)).slot);
    defer alloc.free(lock_path);
    var lease = try @import("native_backup_seal.zig").StoreLock.acquire(alloc, io, lock_path, cancellation);
    defer lease.deinit();
    if ((try db.onlineSourceStatus(scope)).phase == .released) return error.OnlineSourceScopeChanged;
    const root = try pins.pathAlloc(alloc, db.core.path, scope);
    defer alloc.free(root);
    const path = try std.fmt.allocPrint(alloc, "{s}/source.afb2", .{root});
    defer alloc.free(path);
    var file = try std.Io.Dir.cwd().openFile(io, path, .{});
    defer file.close(io);
    // Original donor artifacts and transferred replica artifacts use the same
    // durable verifier. Each call performs at most one bounded verifier slice.
    var archive = try @import("source_artifact_file.zig").Artifact.init(alloc, io, file, db.core.primary_store_owner.storageMount(), scope.pin(), .read);
    defer archive.deinit();
    const source_view = archive.reader();
    if (!(try verifier.stepReader(alloc, &source_view, root, scope.pin(), certificate, cancellation, .{}, archive.verifierKey())).complete)
        return output(alloc, scope, cache, receipt);
    var reader = try verifier.ObjectReader.openReader(alloc, source_view, root, scope.pin(), certificate, archive.verifierKey());
    defer reader.deinit();
    if (cache.vector != null) return outputVector(alloc, scope, cache, receipt, &reader, cancellation);
    if (cache.proof != null) return outputProof(alloc, scope, cache, receipt, &reader, cancellation);
    var arena = std.heap.ArenaAllocator.init(db.alloc);
    var arena_owned = true;
    errdefer if (arena_owned) arena.deinit();
    const owned = arena.allocator();
    var writes: std.ArrayList(types.BatchWrite) = .empty;
    var timestamps: std.ArrayList(u64) = .empty;
    var ttl_sources: std.ArrayList(?[16]u8) = .empty;
    var has_ttl_sources = false;
    var integrity: std.ArrayList(pages.IntegrityEffect) = .empty;
    var vectors: std.ArrayList(pages.IntegrityEffect) = .empty;
    var proofs: std.ArrayList(pages.IntegrityEffect) = .empty;
    var audience: std.ArrayList([]const u8) = .empty;
    var position = cache.position;
    var last_row_position: ?pages.SnapshotPosition = null;
    var bytes: usize = 0;
    var work: usize = 0;
    const retained_language = language: {
        if (!@import("online_vector_artifacts.zig").isEnabled() or receipt.source.artifact_catalog == null) break :language null;
        var read = try db.core.store.beginReadTxn();
        defer read.abort();
        break :language (try @import("../retained_effects.zig").load(&read)) orelse return error.SourceSnapshotCutMismatch;
    };
    // Snapshot and tail must preserve the exact same effect language,
    // including historical vector names absent from the current catalog.
    const vector_copy = if (retained_language) |retention| retention.direct_vectors else false;
    const effect_protocol = if (receipt.source.artifact_catalog) |binding| binding.effect_protocol else 0;
    const graph_copy = vector_copy and retained_language.?.graph_artifacts and effect_protocol >= 15;
    // Even a row-only receiver must inspect the certified object kinds: a
    // protocol-14 source cannot silently discard private graph ownership.
    while (receipt.phase == .artifacts and position.object < reader.objectCount() and integrity.items.len + vectors.items.len + proofs.items.len + audience.items.len < pages.max_rows and work < pages.max_rows) : (work += 1) {
        try cancellation.check();
        const object = try reader.object(position.object);
        if (object.kind == .metadata_batch) {
            const deps = @import("enrichment/context_dependency_store.zig");
            var candidate = position;
            if (candidate.offset == 0) {
                candidate.remaining = try number(u32, &reader, candidate.object, 0);
                candidate.offset = 4;
            }
            if (candidate.remaining != 0) {
                const key_len = try number(u32, &reader, candidate.object, candidate.offset);
                const key_offset = try std.math.add(u64, candidate.offset, 4);
                var prefix: @TypeOf(deps.publication_audience_prefix) = undefined;
                if (key_len >= prefix.len) try exact(&reader, candidate.object, key_offset, &prefix);
                if (key_len >= prefix.len and std.mem.eql(u8, &prefix, &deps.publication_audience_prefix)) {
                    if (integrity.items.len != 0 or vectors.items.len != 0 or proofs.items.len != 0) break;
                    if (key_len > pages.max_cursor_bytes) return error.SourceSnapshotCorrupt;
                    if (key_len > pages.max_bytes -| bytes) break;
                    const length_offset = try std.math.add(u64, key_offset, key_len);
                    if (try number(u32, &reader, candidate.object, length_offset) != 0) return error.SourceSnapshotCorrupt;
                    candidate.offset = try std.math.add(u64, length_offset, 4);
                    if (candidate.offset > object.size) return error.SourceSnapshotCorrupt;
                    const key = try owned.alloc(u8, key_len);
                    try exact(&reader, candidate.object, key_offset, key);
                    try deps.validatePublicationAudienceEntry(key, "");
                    if (audience.items.len != 0 and std.mem.order(u8, audience.items[audience.items.len - 1], key) != .lt) return error.SourceSnapshotCorrupt;
                    try audience.append(owned, key);
                    bytes += key.len;
                    candidate.remaining -= 1;
                    position = candidate;
                    last_row_position = position;
                    continue;
                }
            } else if (candidate.offset != object.size) return error.SourceSnapshotCorrupt;
        }
        // Keep audience writes separate so the page cursor names the last
        // membership of this certified metadata object.
        if (audience.items.len != 0) break;
        if (object.kind == .source_proof_batch) {
            if (integrity.items.len != 0 or vectors.items.len != 0) break;
            const proof_batch = @import("source_proof_batch.zig");
            const descriptor = (try proof_batch.descriptor(&reader, object.size, .{ .object = position.object, .offset = position.offset, .remaining = position.remaining })) orelse {
                position = .{ .object = position.object + 1, .offset = 0, .remaining = 0 };
                if (proofs.items.len != 0) break;
                continue;
            };
            var namespace: @import("artifact_publication.zig").Namespace = undefined;
            @import("doc_identity.zig").encodeNamespace(&namespace, receipt.source.namespace);
            const key_array = proof_batch.mergeKey(namespace, receipt.source.pin_digest, descriptor.digest);
            const key = try owned.dupe(u8, &key_array);
            if (proofs.items.len != 0 and key.len +| descriptor.value_len > pages.max_bytes -| bytes) break;
            if (key.len +| descriptor.value_len > pages.max_bytes) {
                const base: types.BatchRequest = .{
                    .merge_replication = .{ .transition_id = scope.fence.transition_id, .donor_group_id = scope.fence.owner_group_id, .receiver_group_id = scope.fence.peer_group_id, .identity_namespace = scope.receiver_namespace, .copy_attempt = scope.copy_attempt },
                    .merge_page = .{ .source = receipt.source, .sequence = try std.math.add(u64, receipt.sequence, 1), .phase = .artifacts, .after = try owned.dupe(u8, receipt.cursor), .next = key, .exhausted = false, .digest = @splat(0), .next_snapshot_position = .{ .object = descriptor.next_position.object, .offset = descriptor.next_position.offset, .remaining = descriptor.next_position.remaining } },
                };
                cache.proof = .{ .descriptor = descriptor, .base = base };
                cache.arena = arena;
                arena_owned = false;
                return outputProof(alloc, scope, cache, receipt, &reader, cancellation);
            }
            const value = try owned.alloc(u8, descriptor.value_len);
            try descriptor.read(&reader, 0, value);
            var decoded = try proof_batch.decodeValue(owned, namespace, descriptor.digest, value);
            decoded.deinit();
            if (proofs.items.len != 0 and std.mem.order(u8, proofs.items[proofs.items.len - 1].key, key) != .lt) return error.SourceSnapshotCorrupt;
            try proofs.append(owned, .{ .key = key, .value = value });
            bytes +|= key.len +| value.len;
            position = .{ .object = descriptor.next_position.object, .offset = descriptor.next_position.offset, .remaining = descriptor.next_position.remaining };
            last_row_position = position;
            if (bytes >= pages.max_bytes) break;
            continue;
        }
        const raw_graph = object.kind == .source_artifact_batch;
        if (raw_graph and !graph_copy) return error.OnlineMergeArtifactTailsUnsupported;
        if (raw_graph or (vector_copy and object.kind == .artifact_batch)) {
            if (integrity.items.len != 0 or proofs.items.len != 0) break;
            const descriptor = (if (raw_graph)
                try @import("online_vector_snapshot.zig").graphDescriptor(owned, &reader, object.size, position, effect_protocol)
            else
                try @import("online_vector_snapshot.zig").rawDescriptor(owned, &reader, object.size, position)) orelse {
                position = .{ .object = position.object + 1, .offset = 0, .remaining = 0 };
                if (vectors.items.len != 0) break;
                continue;
            };
            const key = descriptor.key orelse {
                position = descriptor.next_position;
                continue;
            };
            if (vectors.items.len != 0 and key.len +| descriptor.value_len > pages.max_bytes -| bytes) break;
            if (key.len +| descriptor.value_len > pages.max_bytes) {
                var base: types.BatchRequest = .{
                    .merge_replication = .{ .transition_id = scope.fence.transition_id, .donor_group_id = scope.fence.owner_group_id, .receiver_group_id = scope.fence.peer_group_id, .identity_namespace = scope.receiver_namespace, .copy_attempt = scope.copy_attempt },
                    .merge_page = .{ .source = receipt.source, .sequence = try std.math.add(u64, receipt.sequence, 1), .phase = .artifacts, .after = try owned.dupe(u8, receipt.cursor), .next = key, .exhausted = false, .digest = @splat(0), .next_snapshot_position = descriptor.next_position },
                };
                // Borrowed receipt strings must survive between bounded owner
                // calls; all command identity arrays themselves are values.
                base.merge_page.?.source = receipt.source;
                cache.vector = .{ .descriptor = descriptor, .base = base };
                cache.arena = arena;
                arena_owned = false;
                return outputVector(alloc, scope, cache, receipt, &reader, cancellation);
            }
            const value = try owned.alloc(u8, descriptor.value_len);
            try descriptor.read(&reader, 0, value);
            if (@import("group_source_transfer.zig").isKey(key)) {
                if (effect_protocol < 16) return error.SourceSnapshotCorrupt;
                try @import("group_source_transfer.zig").validate(owned, key, value);
            } else if (raw_graph) try @import("online_graph_artifacts.zig").validate(key, value) else try @import("online_vector_artifacts.zig").validate(key, value);
            if (vectors.items.len != 0 and std.mem.order(u8, vectors.items[vectors.items.len - 1].key, key) != .lt) return error.SourceSnapshotCorrupt;
            try vectors.append(owned, .{ .key = key, .value = value });
            bytes += key.len + value.len;
            position = descriptor.next_position;
            last_row_position = position;
            continue;
        }
        if (vector_copy and (object.kind == .embedding_batch or object.kind == .sparse_batch)) {
            if (integrity.items.len != 0 or proofs.items.len != 0) break;
            var candidate = position;
            const effect = (try @import("online_vector_snapshot.zig").next(owned, &reader, object.kind == .sparse_batch, object.size, &candidate)) orelse {
                position = .{ .object = position.object + 1, .offset = 0, .remaining = 0 };
                // Portable objects are grouped by index, not global key order.
                // Keep one object's ordered entries per page and commit its
                // certified position before moving to another index object.
                if (vectors.items.len != 0) break;
                continue;
            };
            const size = effect.key.len +| effect.value.?.len;
            if (vectors.items.len != 0 and size > pages.max_bytes -| bytes) break;
            if (vectors.items.len != 0 and std.mem.order(u8, vectors.items[vectors.items.len - 1].key, effect.key) != .lt) return error.SourceSnapshotCorrupt;
            try vectors.append(owned, effect);
            bytes +|= size;
            position = candidate;
            last_row_position = position;
            if (bytes >= pages.max_bytes) break;
            continue;
        }
        if (object.kind != .integrity_batch or receipt.source.integrity == null) {
            position = .{ .object = position.object + 1, .offset = 0, .remaining = 0 };
            continue;
        }
        if (vectors.items.len != 0 or proofs.items.len != 0) break;
        if (position.offset == 0) {
            position.remaining = try number(u32, &reader, position.object, 0);
            position.offset = 4;
        }
        if (position.remaining == 0) {
            if (position.offset != object.size) return error.SourceSnapshotCorrupt;
            position = .{ .object = position.object + 1, .offset = 0, .remaining = 0 };
            continue;
        }
        const key_len = try number(u32, &reader, position.object, position.offset);
        const contract = @import("relational/integrity/contract.zig");
        if (key_len != contract.key_len and key_len != contract.key_len + 32) return error.SourceSnapshotCorrupt;
        const key_offset = try std.math.add(u64, position.offset, 4);
        const length_offset = try std.math.add(u64, key_offset, key_len);
        const value_len = try number(u32, &reader, position.object, length_offset);
        if (value_len > contract.max_record_bytes + 256) return error.SourceSnapshotCorrupt;
        if (integrity.items.len != 0 and @as(usize, key_len) +| value_len > pages.max_bytes -| bytes) break;
        const value_offset = try std.math.add(u64, length_offset, 4);
        const end = try std.math.add(u64, value_offset, value_len);
        if (end > object.size) return error.SourceSnapshotCorrupt;
        const key = try owned.alloc(u8, key_len);
        try exact(&reader, position.object, key_offset, key);
        // The previous receipt can name a vector object; only the certified
        // position orders objects, while this page orders its integrity keys.
        const previous = if (integrity.items.len == 0) "" else integrity.items[integrity.items.len - 1].key;
        if (std.mem.order(u8, previous, key) != .lt) return error.SourceSnapshotCorrupt;
        const value = try owned.alloc(u8, value_len);
        try exact(&reader, position.object, value_offset, value);
        _ = try contract.validateTransferRecord(key, value);
        try integrity.append(owned, .{ .key = key, .value = value });
        bytes +|= key.len +| value.len;
        position.offset = end;
        position.remaining -= 1;
        last_row_position = position;
        if (bytes >= pages.max_bytes) break;
    }
    while (receipt.phase == .rows and position.object < reader.objectCount() and writes.items.len < pages.max_rows and work < pages.max_rows) : (work += 1) {
        try cancellation.check();
        const object = try reader.object(position.object);
        if (object.kind == .metadata_batch) {
            if (position.offset == 0) {
                position.remaining = try number(u32, &reader, position.object, 0);
                position.offset = 4;
            }
            if (position.remaining == 0) {
                if (position.offset != object.size) return error.SourceSnapshotCorrupt;
                position = .{ .object = position.object + 1, .offset = 0, .remaining = 0 };
                continue;
            }
            const key_len = try number(u32, &reader, position.object, position.offset);
            const key_offset = try std.math.add(u64, position.offset, 4);
            const length_offset = try std.math.add(u64, key_offset, key_len);
            const value_len = try number(u32, &reader, position.object, length_offset);
            const value_offset = try std.math.add(u64, length_offset, 4);
            const end = try std.math.add(u64, value_offset, value_len);
            if (end > object.size) return error.SourceSnapshotCorrupt;
            const floor_key = @import("../ttl.zig").document_version_watermark_key;
            if (key_len == floor_key.len) {
                var key: [floor_key.len]u8 = undefined;
                try exact(&reader, position.object, key_offset, &key);
                if (std.mem.eql(u8, &key, floor_key)) {
                    if (value_len != 8) return error.SourceSnapshotCorrupt;
                    cache.document_version_floor = @max(cache.document_version_floor, try number(u64, &reader, position.object, value_offset));
                }
            }
            position.offset = end;
            position.remaining -= 1;
            continue;
        }
        if (object.kind != .document_batch) {
            position = .{ .object = position.object + 1, .offset = 0, .remaining = 0 };
            continue;
        }
        if (position.offset == 0) {
            position.remaining = try number(u32, &reader, position.object, 0);
            position.offset = 4;
        }
        if (position.remaining == 0) {
            if (position.offset != object.size) return error.SourceSnapshotCorrupt;
            position = .{ .object = position.object + 1, .offset = 0, .remaining = 0 };
            continue;
        }
        const key_len = try number(u32, &reader, position.object, position.offset);
        if (key_len == 0 or key_len > pages.max_cursor_bytes) return error.SourceSnapshotCorrupt;
        const key_offset = try std.math.add(u64, position.offset, 4);
        const flags_offset = try std.math.add(u64, key_offset, key_len);
        const flags = try number(u8, &reader, position.object, flags_offset);
        const codec = @import("../backup_codec.zig");
        if (flags != 0 and flags != codec.doc_value_flag_relational_row and flags != codec.doc_value_flag_ttl_source) return error.SourceSnapshotCorrupt;
        const source_size: u64 = if (flags & codec.doc_value_flag_ttl_source != 0) 16 else 0;
        const value_len = try number(u32, &reader, position.object, flags_offset + 1);
        if (writes.items.len != 0 and @as(usize, key_len) +| value_len > pages.max_bytes -| bytes) break;
        const value_offset = try std.math.add(u64, flags_offset, 5);
        const end = try std.math.add(u64, value_offset, @as(u64, value_len) + 8 + source_size);
        if (end > object.size) return error.SourceSnapshotCorrupt;
        const key = try owned.alloc(u8, key_len);
        try exact(&reader, position.object, key_offset, key);
        const previous = if (writes.items.len == 0) receipt.cursor else writes.items[writes.items.len - 1].key;
        if (std.mem.order(u8, previous, key) != .lt) return error.SourceSnapshotCorrupt;
        const raw = try owned.alloc(u8, value_len);
        try exact(&reader, position.object, value_offset, raw);
        const timestamp = try number(u64, &reader, position.object, value_offset + value_len);
        const ttl_source: ?[16]u8 = if (source_size != 0) signed: {
            var source_bytes: [16]u8 = undefined;
            try exact(&reader, position.object, value_offset + value_len + 8, &source_bytes);
            break :signed source_bytes;
        } else null;
        const value = if (flags == codec.doc_value_flag_relational_row) decoded: {
            const version = try @import("relational/rows/store.zig").rowSchemaVersion(raw);
            var view = (try db.core.acquireSchemaVersionView(version)) orelse return error.UnknownSchemaVersion;
            defer view.release();
            const row = try @import("algebraic/relational_row_codec.zig").ordinalRowViewSelective(raw, view.tableSchema().*, view.physicalLayout());
            if (row.writeTimestampNs() != timestamp) return error.SourceSnapshotCorrupt;
            break :decoded try row.reconstructValueAlloc(owned);
        } else raw;
        if (writes.items.len != 0 and key.len +| value.len > pages.max_bytes -| bytes) break;
        try writes.append(owned, .{ .key = key, .value = value });
        try timestamps.append(owned, timestamp);
        // Legacy rows can predate allocator metadata. Transfer their versions
        // through the negotiated floor too, rather than silently seeding state
        // while replaying an old unversioned row command on mixed replicas.
        if (flags != codec.doc_value_flag_relational_row) cache.document_version_floor = @max(cache.document_version_floor, timestamp);
        try ttl_sources.append(owned, ttl_source);
        has_ttl_sources = has_ttl_sources or ttl_source != null;
        bytes +|= key.len +| value.len;
        position.offset = end;
        position.remaining -= 1;
        last_row_position = position;
        if (bytes >= pages.max_bytes) break;
    }
    const exhausted = writes.items.len == 0 and integrity.items.len == 0 and vectors.items.len == 0 and proofs.items.len == 0 and audience.items.len == 0;
    if ((receipt.phase == .rows or receipt.phase == .artifacts) and exhausted and position.object < reader.objectCount()) {
        cache.position = position;
        arena.deinit();
        arena_owned = false;
        return output(alloc, scope, cache, receipt);
    }
    const last = if (writes.items.len != 0) writes.items[writes.items.len - 1].key else if (integrity.items.len != 0) integrity.items[integrity.items.len - 1].key else if (vectors.items.len != 0) vectors.items[vectors.items.len - 1].key else if (proofs.items.len != 0) proofs.items[proofs.items.len - 1].key else if (audience.items.len != 0) audience.items[audience.items.len - 1] else "";
    var request: types.BatchRequest = .{
        .merge_replication = .{ .transition_id = scope.fence.transition_id, .donor_group_id = scope.fence.owner_group_id, .receiver_group_id = scope.fence.peer_group_id, .identity_namespace = scope.receiver_namespace, .copy_attempt = scope.copy_attempt },
        .writes = writes.items,
        .merge_page = .{ .source = receipt.source, .sequence = try std.math.add(u64, receipt.sequence, 1), .phase = receipt.phase, .after = try owned.dupe(u8, receipt.cursor), .next = last, .exhausted = exhausted, .digest = @splat(0), .timestamps = timestamps.items, .ttl_sources = if (has_ttl_sources) ttl_sources.items else &.{}, .document_version_floor = cache.document_version_floor, .next_snapshot_position = last_row_position, .integrity = integrity.items, .artifact_effects = vectors.items, .provenance_effects = proofs.items, .context_audience_keys = audience.items },
    };
    // Artifact phase is permitted only by the row-derived schema capability
    // admission guard; authoritative graph/vector artifacts are not discarded.
    request.merge_page.?.digest = pages.commandDigest(request);
    try pages.validateRequest(request);
    if ((writes.items.len == 1 or proofs.items.len == 1) and bytes > pages.max_bytes) cache.chunks = try pages.RowChunks(types.BatchRequest).init(request);
    cache.request = request;
    cache.arena = arena;
    arena_owned = false;
    return output(alloc, scope, cache, receipt);
}

test "online direct vector receiver snapshot tail duplicate reply and restart preserve both projections" {
    try testVectorReceiver(true, true, false, false, .none);
}

test "online direct vector certified source proof transfers inertly but requires local adoption" {
    try testVectorReceiver(true, true, true, true, .none);
}

test "online direct vector empty certified source proof capability still requires adoption" {
    try testVectorReceiver(true, true, true, false, .none);
}

test "online direct vector authority activated after snapshot cannot cross final fence" {
    try testVectorReceiver(true, true, false, false, .before_fence);
}

test "online direct vector authority activated after pin cannot publish stale certificate" {
    try testVectorReceiver(true, true, false, false, .before_publication);
}

test "online direct vector receiver default sync journals artifacts before asynchronous projection" {
    try testVectorReceiver(true, false, false, false, .none);
}

test "online direct vector fulltext-only receiver preserves latent artifacts through snapshot tail and restart" {
    try testVectorReceiver(false, false, false, false, .none);
}

const LateAuthority = enum { none, before_publication, before_fence };

fn activateTestAuthority(db: *DB, namespace: @import("artifact_publication.zig").Namespace, catalog_digest: [32]u8) !void {
    const publication = @import("artifact_publication.zig");
    var writer = try db.core.store.beginWriteTxn();
    errdefer writer.abort();
    try publication.stageAuthority(&writer, .{ .mode = .activate, .namespace = namespace, .authority_epoch = 1, .catalog_digest = catalog_digest, .producer_name = "", .producer_generation = 0, .sources = &.{}, .mutations = &.{}, .publication_digest = @splat(0) });
    try writer.commit();
}

fn testVectorReceiver(active_vectors: bool, full_sync: bool, transfer_proof: bool, selected_proof: bool, late_authority: LateAuthority) !void {
    const alloc = std.testing.allocator;
    const io_contract = @import("online_merge_io_contract.zig");
    const online_io = @import("online_merge_io.zig");
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const donor_path = try std.fmt.allocPrint(alloc, ".zig-cache/tmp/{s}/vector-donor", .{tmp.sub_path});
    defer alloc.free(donor_path);
    const receiver_path = try std.fmt.allocPrint(alloc, ".zig-cache/tmp/{s}/vector-receiver", .{tmp.sub_path});
    defer alloc.free(receiver_path);
    const OpenOptions = @import("antfly_source_root").antfly_sources.physical_db.OpenOptions;
    // This harness delivers committed entries directly and advances replay at
    // explicit checkpoints; unrelated worker lock contention is not a Raft owner.
    const donor_options: OpenOptions = .{ .identity_namespace = .{ .table_id = 1, .shard_id = 2, .range_id = 2 }, .primary_backend = .{ .lsm = .{} }, .start_index_workers = false, .start_optional_runtimes = false };
    const receiver_options: OpenOptions = .{ .identity_namespace = .{ .table_id = 1, .shard_id = 3, .range_id = 3 }, .primary_backend = .{ .lsm = .{} }, .start_index_workers = false, .start_optional_runtimes = false };
    var donor = try DB.open(alloc, donor_path, donor_options);
    defer donor.close();
    var receiver = try DB.open(alloc, receiver_path, receiver_options);
    defer receiver.close();
    for ([_]*DB{ &donor, &receiver }) |db| {
        try db.setSchemaJson(alloc, "{}");
        if (active_vectors) {
            try db.addIndex(.{ .name = "dense", .kind = .dense_vector, .config_json = "{\"field\":\"v\",\"dims\":2}" });
            try db.addIndex(.{ .name = "sparse", .kind = .sparse_vector, .config_json = "{\"field\":\"s\"}" });
        } else try db.addIndex(.{ .name = "text", .kind = .full_text, .config_json = "{}" });
    }
    try donor.updateRange(.{ .start = "a", .end = "m" });
    try receiver.updateRange(.{ .start = "m", .end = "z" });
    const raw = "{\"v\":[1,2],\"s\":{\"indices\":[1,3],\"values\":[2,4]},\"_embeddings\":{\"retired\":[7,8]}}";
    try server_test_adapter.applyOrdered(&donor, .{ .writes = &.{ .{ .key = "a", .value = raw }, .{ .key = "b", .value = raw } }, .sync_level = .full_index }, .{ .term = 1, .index = 1 });
    try server_test_adapter.applyOrdered(&receiver, .{ .writes = &.{.{ .key = "n", .value = raw }}, .sync_level = .full_index }, .{ .term = 1, .index = 1 });
    if (active_vectors) try expectSparseSourceHits(&donor, "initial", 2);
    const keys = @import("../internal_keys.zig");
    const codec = @import("enrichment/artifact_codec.zig");
    const large_key = try keys.embeddingArtifactKeyForDocumentAlloc(alloc, "a", "large_sparse");
    defer alloc.free(large_key);
    const large_digest = large_value: {
        // Historical inactive values exercise transport without manufacturing
        // millions of postings in an unrelated active projection.
        const count: usize = if (active_vectors and full_sync) @import("../retained_effects.zig").max_frame_bytes / 8 + 16 else pages.chunk_bytes / 8 + 16;
        const indices = try alloc.alloc(u32, count);
        defer alloc.free(indices);
        const values = try alloc.alloc(f32, count);
        defer alloc.free(values);
        @memset(indices, 7);
        @memset(values, 1);
        const value = try codec.encodeSparseEmbeddingAlloc(alloc, 42, indices, values);
        defer alloc.free(value);
        try donor.core.store.put(large_key, value);
        break :large_value @import("merge_page_chunks.zig").checksum(value);
    };
    const wide_key = try keys.embeddingArtifactKeyForDocumentAlloc(alloc, "a", "wide_dense");
    defer alloc.free(wide_key);
    const wide_digest = wide_value: {
        const values = try alloc.alloc(f32, @as(usize, std.math.maxInt(u16)) + 1);
        defer alloc.free(values);
        @memset(values, 2);
        const value = try codec.encodeDenseEmbeddingAlloc(alloc, 43, values);
        defer alloc.free(value);
        try donor.core.store.put(wide_key, value);
        break :wide_value @import("merge_page_chunks.zig").checksum(value);
    };
    var donor_catalog = try donor.artifactInventoryCommand(alloc);
    defer donor_catalog.catalogs.deinit(alloc);
    var receiver_catalog = try receiver.artifactInventoryCommand(alloc);
    defer receiver_catalog.catalogs.deinit(alloc);
    try std.testing.expect(donor_catalog.binding.compatible(receiver_catalog.binding));
    if (transfer_proof and selected_proof) {
        const publication = @import("artifact_publication.zig");
        const provenance = @import("artifact_producer_provenance.zig");
        var namespace: publication.Namespace = undefined;
        @import("doc_identity.zig").encodeNamespace(&namespace, donor_options.identity_namespace.?);
        var read = try donor.core.store.beginReadTxn();
        const captured = try publication.capturePrimarySource(alloc, &read, namespace, "a");
        read.abort();
        defer alloc.free(captured.document_key);
        const value = try donor.core.store.get(alloc, large_key);
        defer alloc.free(value);
        const mutation = publication.Mutation{ .family = .base_vector, .key = large_key, .value = value, .source_index = 0 };
        const command: publication.Command = .{ .namespace = namespace, .authority_epoch = 1, .catalog_digest = donor_catalog.binding.digest, .producer_kind = .index, .producer_name = "large_sparse", .producer_generation = 1, .producer_artifact_name = "large_sparse", .sources = (&captured)[0..1], .mutations = (&mutation)[0..1], .publication_digest = @splat(5) };
        const effect = provenance.Effect{ .family = .base_vector, .key = large_key, .source_index = 0, .value_digest = large_digest, .value_bytes = value.len };
        const logical: provenance.Proof = .{ .namespace = namespace, .authority_epoch = 1, .catalog_digest = donor_catalog.binding.digest, .producer_kind = .index, .producer_name = "large_sparse", .producer_generation = 1, .producer_artifact_name = "large_sparse", .publication_digest = command.publication_digest, .input_digest = command.inputDigest(), .sources = (&captured)[0..1], .artifact_sources = &.{}, .effects = (&effect)[0..1] };
        const encoded = try provenance.encodeAlloc(alloc, logical);
        defer alloc.free(encoded);
        var indexed = try provenance.prepareDocumentReferences(alloc, command);
        defer indexed.deinit();
        var writer = try donor.core.store.beginWriteTxn();
        errdefer writer.abort();
        try @import("../source_authority.zig").bind(&writer, .raft, namespace);
        try publication.stageAuthority(&writer, .{ .mode = .activate, .namespace = namespace, .authority_epoch = 1, .catalog_digest = donor_catalog.binding.digest, .producer_name = "", .producer_generation = 0, .sources = &.{}, .mutations = &.{}, .publication_digest = @splat(0) });
        try provenance.stageIndexed(&writer, command, encoded, .{ .raft = .{ .term = 1, .index = 1 } }, &indexed);
        try writer.commit();
    } else if (transfer_proof) {
        const publication = @import("artifact_publication.zig");
        var namespace: publication.Namespace = undefined;
        @import("doc_identity.zig").encodeNamespace(&namespace, donor_options.identity_namespace.?);
        var writer = try donor.core.store.beginWriteTxn();
        errdefer writer.abort();
        try @import("../source_authority.zig").bind(&writer, .raft, namespace);
        try publication.stageAuthority(&writer, .{ .mode = .activate, .namespace = namespace, .authority_epoch = 1, .catalog_digest = donor_catalog.binding.digest, .producer_name = "", .producer_generation = 0, .sources = &.{}, .mutations = &.{}, .publication_digest = @splat(0) });
        try writer.commit();
    }
    const identity = try donor.relationalTopologyIdentity();
    const audience_key = @import("enrichment/context_dependency_store.zig").publication_audience_prefix ++ "summary\x00\x00srv:41";
    try donor.core.store.put(audience_key, "");
    const scope: source.Scope = .{ .fence = .{ .role = .merge_source, .transition_id = 77, .attempt = 1, .admission_epoch = identity.next_epoch, .peer_group_id = 3, .owner_group_id = 2, .namespace = identity.namespace, .catalog_digest = identity.catalog_digest }, .receiver_namespace = receiver_options.identity_namespace.?, .consumer_epoch = 1, .copy_attempt = .{ .donor_term = 1, .sequence = 1 } };
    try server_test_adapter.applyOrdered(&donor, .{ .artifact_catalog = donor_catalog, .online_source = .{ .admit = .{ .scope = scope, .artifact_catalog = donor_catalog.binding, .context_audiences = true } } }, .{ .term = 1, .index = 2 });
    const certificate = try donor.prepareOnlineSourcePublication(scope, .none);
    if (late_authority == .before_publication) {
        var namespace: @import("artifact_publication.zig").Namespace = undefined;
        @import("doc_identity.zig").encodeNamespace(&namespace, donor_options.identity_namespace.?);
        try activateTestAuthority(&donor, namespace, donor_catalog.binding.digest);
        try std.testing.expectError(error.OnlineMergeProvenanceTransferRequired, server_test_adapter.applyOrdered(&donor, .{ .online_source = .{ .publish_certificate = .{ .scope = scope, .certificate = certificate } } }, .{ .term = 1, .index = 3 }));
        try std.testing.expectEqual(source.SnapshotPhase.pinned, (try donor.onlineSourceStatus(scope)).snapshot_phase);
        return;
    }
    try server_test_adapter.applyOrdered(&donor, .{ .online_source = .{ .publish_certificate = .{ .scope = scope, .certificate = certificate } } }, .{ .term = 1, .index = 3 });
    try server_test_adapter.applyOrdered(&donor, .{ .writes = &.{.{ .key = "a", .value = "{\"v\":[3,4],\"s\":{\"indices\":[1],\"values\":[9]},\"_embeddings\":{\"retired\":[9,10]}}" }}, .sync_level = .full_index }, .{ .term = 1, .index = 4 });
    try server_test_adapter.applyOrdered(&donor, .{ .deletes = &.{"b"}, .sync_level = .full_index }, .{ .term = 1, .index = 5 });
    const tail_audience_key = @import("enrichment/context_dependency_store.zig").publication_audience_prefix ++ "summary\x00\x00srv:42";
    {
        // Exercise the same batch-transaction capture used by ordered
        // publication, using a synthetic audience and no producer fixture.
        const receipts = @import("apply_receipts.zig");
        var txn = try donor.core.store.beginWriteTxn();
        errdefer txn.abort();
        try txn.put(tail_audience_key, "");
        var marker_bytes: [receipts.ordered_apply_receipt_value_len]u8 = undefined;
        const marker = receipts.orderedApplyReceiptWrite(.{ .term = 1, .index = 5 }, &marker_bytes);
        try txn.put(marker.key, marker.value);
        try txn.commit();
    }
    if (active_vectors) try expectSparseSourceHits(&donor, "updated", 1);
    const retained_head = head: {
        const status_raw = try online_io.executeJson(&donor, alloc, .{ .scope = scope, .operation = .{ .status = .donor } }, .none);
        defer alloc.free(status_raw);
        var status = try record_reader.parseFromSlice(io_contract.SourceStatus, alloc, status_raw, .{});
        defer status.deinit();
        break :head status.value.retained_head;
    };
    try server_test_adapter.applyOrdered(&donor, .{ .relational_topology = .{ .fence = scope.fence, .action = .begin } }, .{ .term = 1, .index = 6 });
    if (late_authority == .before_fence) {
        var namespace: @import("artifact_publication.zig").Namespace = undefined;
        @import("doc_identity.zig").encodeNamespace(&namespace, donor_options.identity_namespace.?);
        try activateTestAuthority(&donor, namespace, donor_catalog.binding.digest);
        try std.testing.expectError(error.OnlineMergeProvenanceTransferRequired, server_test_adapter.applyOrdered(&donor, .{ .online_source = .{ .final_fence = .{ .scope = scope, .expected_sequence = retained_head } } }, .{ .term = 1, .index = 7 }));
        try std.testing.expectEqual(source.Phase.retaining, (try donor.onlineSourceStatus(scope)).phase);
        return;
    }
    try server_test_adapter.applyOrdered(&donor, .{ .online_source = .{ .final_fence = .{ .scope = scope, .expected_sequence = retained_head } } }, .{ .term = 1, .index = 7 });
    const source_identity: pages.Source = .{ .namespace = identity.namespace, .pin_digest = try certificate.digest(), .applied_index = certificate.cut.applied_index, .retention = .{ .epoch = 1, .after_sequence = certificate.cut.retained_start }, .artifact_catalog = donor_catalog.binding, .provenance_required = certificate.provenance_required };
    var checkpoint: types.MergeReplicationCheckpoint = .{ .kind = .accept, .transition_id = 77, .donor_group_id = 2, .receiver_group_id = 3, .receiver_base_start = "m", .receiver_base_end = "z", .merged_start = "a", .merged_end = "z", .page_receiver_namespace = scope.receiver_namespace, .page_source = source_identity };
    const context: types.MergeReplicationContext = .{ .transition_id = 77, .donor_group_id = 2, .receiver_group_id = 3, .identity_namespace = scope.receiver_namespace, .copy_attempt = scope.copy_attempt };
    var accept_context = context;
    accept_context.copy_attempt = .{};
    const accept: types.BatchRequest = .{ .artifact_catalog = receiver_catalog, .merge_replication = accept_context, .merge_checkpoint = checkpoint };
    try server_test_adapter.applyOrdered(&receiver, accept, .{ .term = 1, .index = 2 });
    receiver.close();
    receiver = try DB.open(alloc, receiver_path, receiver_options);
    try server_test_adapter.applyOrdered(&receiver, accept, .{ .term = 1, .index = 2 });
    checkpoint.kind = .begin_copy;
    checkpoint.copy_attempt = scope.copy_attempt;
    try server_test_adapter.applyOrdered(&receiver, .{ .merge_replication = context, .merge_checkpoint = checkpoint }, .{ .term = 1, .index = 3 });
    var index: u64 = 4;
    var restarted = false;
    var chunk_restarted = false;
    var vector_pages: usize = 0;
    var checked_replay_without_catalog = false;
    var complete = false;
    var final_applied_index: u64 = 0;
    var proof_pages: usize = 0;
    var saw_audience_tail = false;
    for (0..200) |_| {
        const status_raw = try online_io.executeJson(&receiver, alloc, .{ .scope = scope, .operation = .{ .status = .receiver } }, .none);
        defer alloc.free(status_raw);
        var status = try record_reader.parseFromSlice(io_contract.ReceiverStatus, alloc, status_raw, .{});
        defer status.deinit();
        const receipt = status.value.progress orelse return error.TestUnexpectedResult;
        if (receipt.phase == .complete) {
            complete = true;
            final_applied_index = receipt.final_applied_index;
            break;
        }
        const operation: io_contract.Request = .{ .scope = scope, .operation = switch (receipt.phase) {
            .cleanup, .cleanup_integrity => .{ .cleanup = receipt },
            .rows, .artifacts => .{ .snapshot = .{ .receipt = receipt, .certificate = certificate } },
            .tail => .{ .tail = receipt },
            .complete => unreachable,
        } };
        const response = try online_io.executeJson(if (receipt.phase == .cleanup or receipt.phase == .cleanup_integrity) &receiver else &donor, alloc, operation, .none);
        defer alloc.free(response);
        var prepared = try record_reader.parseFromSlice(io_contract.Prepared, alloc, response, .{});
        defer prepared.deinit();
        var request = prepared.value.request orelse continue;
        request.sync_level = if (full_sync) .full_index else .write;
        if (transfer_proof and request.merge_page.?.tail != null and request.merge_page.?.tail.? == .finish) {
            try std.testing.expect((proof_pages != 0) == selected_proof);
            try std.testing.expectError(error.OnlineMergeProvenanceAdoptionRequired, server_test_adapter.applyOrdered(&receiver, request, .{ .term = 1, .index = index }));
            var namespace: @import("artifact_publication.zig").Namespace = undefined;
            @import("doc_identity.zig").encodeNamespace(&namespace, donor_options.identity_namespace.?);
            const proof_key = @import("source_proof_batch.zig").mergeKey(namespace, source_identity.pin_digest, @splat(5));
            const witness_key = @import("source_proof_batch.zig").witnessKey(namespace, source_identity.pin_digest, @splat(5));
            if (selected_proof) {
                const imported = try receiver.core.store.get(alloc, &proof_key);
                defer alloc.free(imported);
                var decoded = try @import("source_proof_batch.zig").decodeValue(alloc, namespace, @splat(5), imported);
                defer decoded.deinit();
                try std.testing.expectEqualSlices(u8, &.{1}, decoded.bitmap);
                const witness = try receiver.core.store.get(alloc, &witness_key);
                defer alloc.free(witness);
                try std.testing.expectEqualSlices(u8, &decoded.record_digest, witness);
                var receiver_namespace: @import("artifact_publication.zig").Namespace = undefined;
                @import("doc_identity.zig").encodeNamespace(&receiver_namespace, receiver_options.identity_namespace.?);
                var receiver_read = try receiver.core.store.beginReadTxn();
                defer receiver_read.abort();
                try std.testing.expect((try @import("artifact_publication.zig").artifactRevision(&receiver_read, receiver_namespace, large_key)) != null);
            } else {
                try std.testing.expectError(error.NotFound, receiver.core.store.get(alloc, &proof_key));
                try std.testing.expectError(error.NotFound, receiver.core.store.get(alloc, &witness_key));
            }
            try std.testing.expectError(error.NotFound, receiver.core.store.get(alloc, @import("artifact_publication.zig").authority_key));
            return;
        }
        try server_test_adapter.applyOrdered(&receiver, request, .{ .term = 1, .index = index });
        const page = request.merge_page.?;
        if (page.phase == .tail and page.context_audience_keys.len != 0) {
            try std.testing.expect(!saw_audience_tail);
            try std.testing.expectEqual(@as(usize, 1), page.context_audience_keys.len);
            try std.testing.expectEqualStrings(tail_audience_key, page.context_audience_keys[0]);
            saw_audience_tail = true;
        }
        if (page.provenance_effects.len != 0 or (if (page.chunk) |chunk| chunk.payload == .provenance and chunk.complete() else false)) proof_pages += 1;
        if (page.artifact_effects.len != 0 or (if (page.chunk) |chunk| chunk.payload == .artifact and chunk.complete() else false)) {
            const entries = try @import("derived/replay_stream.zig").iterateFrom(alloc, receiver.core.store, receiver.core.store.lastReplaySequence(0));
            defer {
                for (entries) |*entry| entry.deinit(alloc);
                alloc.free(entries);
            }
            try std.testing.expectEqual(@as(usize, 1), entries.len);
            var journal = try @import("derived/change_journal.zig").decodeRecord(alloc, entries[0].payload);
            defer journal.deinit();
            for (page.artifact_effects) |effect| if (effect.value != null) {
                const present = for (journal.record.changed_artifact_keys) |key| {
                    if (std.mem.eql(u8, key, effect.key)) break true;
                } else false;
                try std.testing.expect(present);
            };
            if (page.chunk) |chunk| {
                const present = for (journal.record.changed_artifact_keys) |key| {
                    if (std.mem.eql(u8, key, chunk.row_key)) break true;
                } else false;
                try std.testing.expect(present);
            }
        }
        if (request.merge_page.?.artifact_effects.len != 0 or request.merge_page.?.chunk != null) {
            vector_pages += 1;
            const partial_chunk = if (request.merge_page.?.chunk) |chunk| !chunk.complete() else false;
            if (!restarted or (partial_chunk and !chunk_restarted)) {
                receiver.close();
                receiver = try DB.open(alloc, receiver_path, receiver_options);
                donor.close();
                donor = try DB.open(alloc, donor_path, donor_options);
                restarted = true;
                if (partial_chunk) chunk_restarted = true;
            }
        }
        // The reply was lost; exact replay after restart must not recopy or
        // advance a receipt twice, including artifact-only pages.
        try server_test_adapter.applyOrdered(&receiver, request, .{ .term = 1, .index = index });
        index += 1;
        if (!checked_replay_without_catalog and request.merge_page.?.artifact_effects.len != 0) {
            // A delayed retry must retire its new Raft position without
            // consulting a projection catalog that may already have changed.
            var receiver_namespace: @import("artifact_publication.zig").Namespace = undefined;
            @import("doc_identity.zig").encodeNamespace(&receiver_namespace, receiver_options.identity_namespace.?);
            const revision_key = @import("artifact_publication.zig").artifactRevisionKey(receiver_namespace, request.merge_page.?.artifact_effects[0].key);
            const original_revision = try receiver.core.store.get(alloc, &revision_key);
            defer alloc.free(original_revision);
            const inventory_key = @import("artifact_inventory.zig").ordered_key;
            const inventory = try receiver.core.store.get(alloc, inventory_key);
            defer alloc.free(inventory);
            try receiver.core.store.delete(inventory_key);
            const replay = server_test_adapter.applyOrdered(&receiver, request, .{ .term = 1, .index = index });
            try receiver.core.store.put(inventory_key, inventory);
            try replay;
            const replay_revision = try receiver.core.store.get(alloc, &revision_key);
            defer alloc.free(replay_revision);
            try std.testing.expectEqualSlices(u8, original_revision, replay_revision);
            index += 1;
            checked_replay_without_catalog = true;
        }
    }
    try std.testing.expect(complete and restarted and chunk_restarted and checked_replay_without_catalog and vector_pages >= (if (active_vectors and full_sync) @as(usize, 17) else 2));
    // A complete copy is not yet the receiver's public range. Finish through
    // the same ordered checkpoints as the driver before checking visibility.
    checkpoint.kind = .bootstrap_complete;
    checkpoint.page_source = null;
    checkpoint.page_receiver_namespace = null;
    checkpoint.bootstrap_applied_index = final_applied_index;
    try server_test_adapter.applyOrdered(&receiver, .{ .merge_replication = context, .merge_checkpoint = checkpoint }, .{ .term = 1, .index = index });
    index += 1;
    checkpoint.kind = .finalize;
    try server_test_adapter.applyOrdered(&receiver, .{ .merge_replication = context, .merge_checkpoint = checkpoint }, .{ .term = 1, .index = index });
    try std.testing.expectEqualStrings("a", receiver.getRange().start);
    try std.testing.expectEqualStrings("z", receiver.getRange().end);
    const audience = try receiver.core.store.get(alloc, audience_key);
    defer alloc.free(audience);
    try std.testing.expectEqualStrings("", audience);
    try std.testing.expect(saw_audience_tail);
    const tail_audience = try receiver.core.store.get(alloc, tail_audience_key);
    defer alloc.free(tail_audience);
    try std.testing.expectEqualStrings("", tail_audience);
    for ([_]struct { key: []const u8, digest: pages.Digest }{ .{ .key = large_key, .digest = large_digest }, .{ .key = wide_key, .digest = wide_digest } }) |expected| {
        const value = try receiver.core.store.get(alloc, expected.key);
        defer alloc.free(value);
        try std.testing.expectEqualSlices(u8, &expected.digest, &@import("merge_page_chunks.zig").checksum(value));
    }
    try std.testing.expect(!receiver.hasIndex("large_sparse") and !receiver.hasIndex("wide_dense"));
    try std.testing.expect(!receiver.hasIndex("retired"));
    const historical_key = try @import("../internal_keys.zig").embeddingArtifactKeyForDocumentAlloc(alloc, "a", "retired");
    defer alloc.free(historical_key);
    const historical_raw = try receiver.core.store.get(alloc, historical_key);
    defer alloc.free(historical_raw);
    const historical = try @import("enrichment/artifact_codec.zig").decodeDenseEmbeddingAlloc(alloc, historical_raw);
    defer alloc.free(historical);
    try std.testing.expectEqualSlices(f32, &.{ 9, 10 }, historical);
    if (!active_vectors) {
        try std.testing.expect(!receiver.hasIndex("dense") and !receiver.hasIndex("sparse"));
        return;
    }
    try receiver.waitForCurrentSyncLevel(.full_index);
    // Both owners were cold-opened mid-copy. The source's final fence freezes
    // primary writes, not asynchronous projection replay recovery.
    try donor.waitForCurrentSyncLevel(.full_index);
    for ([_]bool{ false, true }) |sparse| {
        const query: types.SearchRequest = .{ .index_name = if (sparse) "sparse" else "dense", .query = if (sparse) .{ .sparse_knn = .{ .indices = &.{1}, .values = &.{1}, .k = 10 } } else .{ .dense_knn = .{ .vector = &.{ 3, 4 }, .k = 10 } }, .limit = 10 };
        const generation = receiver.core.index_manager.coverageGenerationForIndex(query.index_name.?) orelse return error.TestUnexpectedResult;
        const outcome_key = try keys.derivedCoverageOutcomeKeyAlloc(alloc, query.index_name.?, generation, "a");
        defer alloc.free(outcome_key);
        const outcome = try receiver.core.store.get(alloc, outcome_key);
        defer alloc.free(outcome);
        try std.testing.expectEqualStrings("produced", outcome);
        var result = try receiver.search(alloc, query);
        defer result.deinit();
        var original = try donor.search(alloc, query);
        defer original.deinit();
        try std.testing.expectEqual(@as(usize, 1), original.hits.len);
        try std.testing.expectEqual(@as(usize, 2), result.hits.len);
        for (result.hits) |hit| {
            try std.testing.expect(std.mem.eql(u8, hit.id, "a") or std.mem.eql(u8, hit.id, "n"));
            if (std.mem.eql(u8, hit.id, "a")) try std.testing.expectApproxEqAbs(original.hits[0].score.?, hit.score.?, @as(f32, 0.0001));
        }
    }
}

fn expectSparseSourceHits(db: *DB, stage: []const u8, expected: usize) !void {
    _ = stage;
    try db.waitForCurrentSyncLevel(.full_index);
    var result = try db.search(std.testing.allocator, .{ .index_name = "sparse", .query = .{ .sparse_knn = .{ .indices = &.{1}, .values = &.{1}, .k = 10 } }, .limit = 10 });
    defer result.deinit();
    try std.testing.expectEqual(expected, result.hits.len);
}

test "relational index system online snapshot locator resumes immutable rows and chunk receipts after owner reopen including time series" {
    const alloc = std.testing.allocator;
    const io = std.testing.io;
    for ([_]bool{ false, true, true }, 0..) |relational, trial| {
        const protected = trial == 2;
        var tmp = std.testing.tmpDir(.{});
        defer tmp.cleanup();
        const path = try std.fmt.allocPrint(alloc, ".zig-cache/tmp/{s}/snapshot", .{tmp.sub_path});
        defer alloc.free(path);
        const donor_path = try std.fmt.allocPrint(alloc, "{s}-donor", .{path});
        defer alloc.free(donor_path);
        const ring_path = try std.fmt.allocPrint(alloc, "{s}-ring", .{path});
        defer alloc.free(ring_path);
        if (protected) try std.Io.Dir.cwd().writeFile(io, .{ .sub_path = ring_path, .data =
            \\{"active":"a","keys":[{"id":"a","key":"abababababababababababababababababababababababababababababababab"}]}
        });
        var ring = @import("../../common/secret_keyring.zig").Keyring{ .alloc = alloc, .io = io, .path = ring_path };
        var options: @import("antfly_source_root").antfly_sources.physical_db.OpenOptions = .{ .identity_namespace = .{ .table_id = 1, .shard_id = 2, .range_id = 2 }, .primary_backend = .{ .lsm = .{} }, .start_index_workers = false, .start_optional_runtimes = false };
        if (protected) options.primary_backend.lsm.directory_key = .{ .io = io, .owner = "source-replica", .provider = ring.provider(), .required_wal_cipher = .aes256_gcm };
        var donor_options = options;
        if (protected) donor_options.primary_backend.lsm.directory_key = .{ .io = io, .owner = "source-donor", .provider = ring.provider() };
        var large = try alloc.alloc(u8, 2 * pages.max_bytes + 16);
        defer alloc.free(large);
        @memset(large, 'x');
        const prefix = if (relational) "{\"v\":\"" else "{\"observed_at\":\"1969-12-31T23:59:59Z\",\"v\":\"";
        @memcpy(large[0..prefix.len], prefix);
        const small_value = if (relational) "{\"v\":\"second\"}" else "{\"observed_at\":\"1969-12-31T23:59:59Z\",\"v\":\"second\"}";
        @memcpy(large[large.len - 2 ..], "\"}");
        var scope: source.Scope = undefined;
        var certificate: Certificate = undefined;
        const owners: usize = if (protected) 2 else 1;
        for (0..owners) |index| {
            const donor = protected and index == 0;
            var db = try DB.open(alloc, if (donor) donor_path else path, if (donor) donor_options else options);
            defer db.close();
            if (relational) try db.setSchemaJson(alloc,
                \\{"version":1,"storage_mode":"relational","default_type":"row","document_schemas":{"row":{"schema":{"type":"object","properties":{"v":{"type":"string"}},"additionalProperties":false}}}}
            );
            if (!relational) try db.setSchema(.{ .version = 1, .ttl_field = "observed_at", .ttl_duration_ns = std.math.maxInt(u64) });
            try server_test_adapter.applyOrdered(&db, .{ .document_version_scheme = .revision_v1, .timestamp_ns = 111, .writes = &.{ .{ .key = "a", .value = large }, .{ .key = "b", .value = small_value } } }, .{ .term = 1, .index = 1 });
            const identity = try db.relationalTopologyIdentity();
            scope = .{ .fence = .{ .role = .merge_source, .transition_id = 77, .attempt = 1, .admission_epoch = identity.next_epoch, .peer_group_id = 3, .owner_group_id = 2, .namespace = identity.namespace, .catalog_digest = identity.catalog_digest }, .receiver_namespace = .{ .table_id = 1, .shard_id = 3, .range_id = 3 }, .consumer_epoch = 1, .copy_attempt = .{ .donor_term = 1, .sequence = 1 } };
            try server_test_adapter.applyOrdered(&db, .{ .online_source = .{ .admit = .{ .scope = scope, .ttl_sources = !relational } } }, .{ .term = 1, .index = 2 });
            if (index == 0) certificate = try db.prepareOnlineSourcePublication(scope, .none);
            try server_test_adapter.applyOrdered(&db, .{ .online_source = .{ .publish_certificate = .{ .scope = scope, .certificate = certificate } } }, .{ .term = 1, .index = 3 });
            try server_test_adapter.applyOrdered(&db, .{ .document_version_scheme = .revision_v1, .timestamp_ns = 222, .writes = &.{.{ .key = "a", .value = "{\"v\":\"changed\"}" }} }, .{ .term = 1, .index = 4 });
        }
        var db = try DB.open(alloc, path, options);
        defer db.close();
        if (protected) {
            // The independently keyed replica has the replicated certificate
            // and no serialized artifact. Resume an interrupted transfer from
            // its durable logical offset, then replay the receiver's own copy.
            var donor = try DB.open(alloc, donor_path, donor_options);
            defer donor.close();
            const descriptor = try donor.describeOnlineSourceArtifact(scope, .none);
            var offset: u64 = 0;
            while (offset < descriptor.total_bytes) {
                var chunk = try donor.readOnlineSourceArtifact(alloc, descriptor, offset, .none);
                defer chunk.deinit(alloc);
                const packet = @import("source_artifact_transfer.zig").Chunk{ .offset = offset, .data = chunk.data, .digest = chunk.digest };
                const stored = try db.receiveOnlineSourceArtifact(descriptor, packet, .none);
                try std.testing.expectEqual(offset + chunk.data.len, stored.next_offset);
                if (offset == 0) {
                    db.close();
                    db = try DB.open(alloc, path, options);
                    try std.testing.expectEqual(stored.next_offset, (try db.onlineSourceArtifactStatus(descriptor, .none)).next_offset);
                    try std.testing.expectEqual(stored.next_offset, (try db.receiveOnlineSourceArtifact(descriptor, packet, .none)).next_offset);
                }
                offset = stored.next_offset;
            }
            for (0..128) |_| {
                if ((try db.finishOnlineSourceArtifact(descriptor, .none)).complete) break;
            } else return error.TestExpectedSourceImportCompletion;
            try std.testing.expectEqual(descriptor.total_bytes, (try db.describeOnlineSourceArtifact(scope, .none)).total_bytes);
            for ([_][]const u8{ donor_path, path }, 0..) |owner_path, replica| {
                const root = try @import("source_pin.zig").pathAlloc(alloc, owner_path, scope);
                defer alloc.free(root);
                const artifact_path = try std.fmt.allocPrint(alloc, "{s}/source.afb2", .{root});
                defer alloc.free(artifact_path);
                const stored = try @import("native_backup.zig").readFileAlloc(alloc, io, artifact_path, @intCast(descriptor.total_bytes * 2));
                defer alloc.free(stored);
                try std.testing.expect(stored.len > descriptor.total_bytes);
                try std.testing.expect(std.mem.indexOf(u8, stored, large[128..192]) == null);
                const backups = @import("../../common/backup_files.zig");
                const envelope = try std.fs.path.join(alloc, &.{ owner_path, "directory.key" });
                defer alloc.free(envelope);
                var request: backups.DirectorySourceArtifact = .{
                    .path = artifact_path,
                    .envelope = envelope,
                    .owner = if (replica == 0) "source-donor" else "source-replica",
                    .keyring = ring_path,
                    .source_pin = scope.pin(),
                };
                const limit = stored.len + 4096;
                const report = try backups.verifyDirectorySourceArtifact(alloc, io, request, limit);
                defer alloc.free(report);
                const parsed = try std.json.parseFromSlice(std.json.Value, alloc, report, .{});
                defer parsed.deinit();
                const fields = parsed.value.object;
                var digest: [32]u8 = undefined;
                std.crypto.hash.sha2.Sha256.hash(stored, &digest, .{});
                try std.testing.expectEqualStrings("directory_source_artifact", fields.get("format").?.string);
                try std.testing.expectEqualStrings(&std.fmt.bytesToHex(digest, .lower), fields.get("sha256").?.string);
                try std.testing.expectEqualStrings(&std.fmt.bytesToHex(scope.pin(), .lower), fields.get("source_pin").?.string);
                try std.testing.expectEqualStrings("a", fields.get("key_dependency").?.object.get("key_reference").?.string);
                try std.testing.expectEqual(@as(i64, @intCast(descriptor.total_bytes)), fields.get("logical_bytes").?.integer);
                try std.testing.expectEqual(@as(i64, @intCast(stored.len)), fields.get("size_bytes").?.integer);
                try std.testing.expectEqualStrings("aes256-gcm", fields.get("source_cipher").?.string);
                if (replica == 0) continue;
                try std.testing.expectError(error.BackupInputLimitExceeded, backups.verifyDirectorySourceArtifact(alloc, io, request, stored.len));
                request.source_pin[0] ^= 1;
                try std.testing.expectError(error.SourceSnapshotCorrupt, backups.verifyDirectorySourceArtifact(alloc, io, request, limit));
                request.source_pin = scope.pin();
                const copy = try std.fmt.allocPrint(alloc, "{s}-damaged", .{path});
                defer alloc.free(copy);
                request.path = copy;
                stored[stored.len / 2] ^= 1;
                try std.Io.Dir.cwd().writeFile(io, .{ .sub_path = copy, .data = stored });
                try std.testing.expectError(error.SourceSnapshotCorrupt, backups.verifyDirectorySourceArtifact(alloc, io, request, limit));
                stored[stored.len / 2] ^= 1;
                const prefix_size = try @import("source_artifact_file.zig").physicalSize(db.core.primary_store_owner.storageMount(), 64 * 1024);
                try std.testing.expect(prefix_size < stored.len);
                try std.Io.Dir.cwd().writeFile(io, .{ .sub_path = copy, .data = stored[0..@intCast(prefix_size)] });
                try std.testing.expectError(error.SourceSnapshotCorrupt, backups.verifyDirectorySourceArtifact(alloc, io, request, limit));
                try std.Io.Dir.cwd().writeFile(io, .{ .sub_path = copy, .data = stored });
                const extra = try std.Io.Dir.cwd().openFile(io, copy, .{ .mode = .read_write });
                defer extra.close(io);
                try extra.writePositionalAll(io, "!", stored.len);
                try std.testing.expectError(error.SourceSnapshotCorrupt, backups.verifyDirectorySourceArtifact(alloc, io, request, limit));
            }
        }
        var receipt: pages.Progress = .{ .version = 2, .transition_id = 77, .donor_group_id = 2, .receiver_group_id = 3, .receiver_namespace = scope.receiver_namespace, .attempt = scope.copy_attempt, .source = .{ .namespace = scope.fence.namespace, .pin_digest = try certificate.digest(), .applied_index = certificate.cut.applied_index, .retention = .{ .epoch = 1, .after_sequence = certificate.cut.retained_start } }, .phase = .rows, .tail_sequence = certificate.cut.retained_start };
        var receipt_arena = std.heap.ArenaAllocator.init(alloc);
        defer receipt_arena.deinit();
        var chunks: usize = 0;
        var rows: usize = 0;
        var loops: usize = 0;
        var restarted = false;
        while (receipt.phase == .rows and loops < 200) : (loops += 1) {
            const raw = try executeJson(&db, alloc, scope, receipt, certificate, .none);
            defer alloc.free(raw);
            var parsed = try std.json.parseFromSlice(@import("online_merge_io_contract.zig").Prepared, alloc, raw, .{});
            defer parsed.deinit();
            const request = parsed.value.request orelse continue;
            try pages.validateRequest(request);
            const old_position = receipt.snapshot_position;
            if (request.merge_page.?.chunk) |chunk| {
                try std.testing.expectEqualStrings("a", chunk.row_key);
                try std.testing.expectEqual(@as(u64, 111), chunk.timestamp);
                try std.testing.expectEqualSlices(u8, large[@intCast(chunk.offset)..][0..chunk.data.len], chunk.data);
                if (!relational) try std.testing.expectEqual(@as(i128, -1_000_000_000), std.mem.readInt(i128, &chunk.ttl_source.?, .little));
                chunks += 1;
            } else {
                if (!relational and request.writes.len != 0) try std.testing.expectEqual(@as(i128, -1_000_000_000), std.mem.readInt(i128, &request.merge_page.?.ttl_sources[0].?, .little));
                for (request.writes) |row| {
                    try std.testing.expectEqualStrings("b", row.key);
                    try std.testing.expectEqualStrings(small_value, row.value);
                    rows += 1;
                }
            }
            const next = (try pages.plan(receipt, request)).apply;
            if (request.merge_page.?.chunk) |chunk| if (!chunk.complete()) try std.testing.expectEqualDeep(old_position, next.snapshot_position);
            const encoded = try pages.encode(receipt_arena.allocator(), next);
            receipt = try std.json.parseFromSliceLeaky(pages.Progress, receipt_arena.allocator(), encoded, .{ .allocate = .alloc_always });
            if (chunks == 1 and !restarted) {
                // Drop all replica-local row/session caches midassembly. The next
                // request locates the same immutable row using the durable receipt.
                db.close();
                db = try DB.open(alloc, path, options);
                restarted = true;
            }
        }
        try std.testing.expect(loops < 200);
        try std.testing.expect(chunks > 1);
        try std.testing.expectEqual(@as(usize, 1), rows);
        try std.testing.expectEqual(.artifacts, receipt.phase);
        try std.testing.expect(receipt.snapshot_position == null);
    }
}

test "time series online copy preserves empty snapshot and retained delete revision floors" {
    const a = std.testing.allocator;
    const online_io = @import("online_merge_io.zig");
    const io_contract = @import("online_merge_io_contract.zig");
    const ttl = @import("../ttl.zig");
    for (0..3) |scenario| {
        const empty_snapshot = scenario == 1;
        const legacy_snapshot = scenario == 2;
        const snapshot_scheme: types.DocumentVersionScheme = if (legacy_snapshot) .legacy else .revision_v1;
        var donor_dir = try @import("../../common/test_directory.zig").TestDirectory.init("series-floor-donor");
        defer donor_dir.cleanup();
        var receiver_dir = try @import("../../common/test_directory.zig").TestDirectory.init("series-floor-receiver");
        defer receiver_dir.cleanup();
        const donor_options: @import("mod.zig").OpenOptions = .{ .identity_namespace = .{ .table_id = 11, .shard_id = 2, .range_id = 2 }, .start_optional_runtimes = false };
        const receiver_options: @import("mod.zig").OpenOptions = .{ .identity_namespace = .{ .table_id = 11, .shard_id = 3, .range_id = 3 }, .start_optional_runtimes = false };
        var donor = try DB.open(a, donor_dir.path(), donor_options);
        defer donor.close();
        var receiver = try DB.open(a, receiver_dir.path(), receiver_options);
        defer receiver.close();
        try donor.setSchemaJson(a, "{}");
        try receiver.setSchemaJson(a, "{}");
        try receiver.updateRange(.{ .start = "m", .end = "z" });
        if (empty_snapshot) try receiver.batch(.{ .document_version_scheme = .revision_v1, .timestamp_ns = 500, .writes = &.{.{ .key = "m", .value = "{}" }} });
        try server_test_adapter.applyOrdered(&donor, .{ .document_version_scheme = snapshot_scheme, .timestamp_ns = 100, .writes = &.{.{ .key = "b", .value = "{}" }} }, .{ .term = 1, .index = 1 });
        try server_test_adapter.applyOrdered(&donor, if (empty_snapshot)
            .{ .document_version_scheme = .revision_v1, .timestamp_ns = 0, .deletes = &.{"b"} }
        else
            .{ .document_version_scheme = snapshot_scheme, .timestamp_ns = 100, .writes = &.{.{ .key = "b", .value = "{}" }} }, .{ .term = 1, .index = 2 });
        const identity = try donor.relationalTopologyIdentity();
        const scope: source.Scope = .{ .fence = .{ .role = .merge_source, .transition_id = 77, .attempt = 1, .admission_epoch = identity.next_epoch, .peer_group_id = 3, .owner_group_id = 2, .namespace = identity.namespace, .catalog_digest = identity.catalog_digest }, .receiver_namespace = receiver_options.identity_namespace.?, .consumer_epoch = 1, .copy_attempt = .{ .donor_term = 1, .sequence = 1 } };
        try server_test_adapter.applyOrdered(&donor, .{ .online_source = .{ .admit = .{ .scope = scope, .ttl_sources = true } } }, .{ .term = 1, .index = 3 });
        const certificate = try donor.prepareOnlineSourcePublication(scope, .none);
        try server_test_adapter.applyOrdered(&donor, .{ .online_source = .{ .publish_certificate = .{ .scope = scope, .certificate = certificate } } }, .{ .term = 1, .index = 4 });
        try server_test_adapter.applyOrdered(&donor, .{ .document_version_scheme = .revision_v1, .timestamp_ns = 200, .writes = &.{.{ .key = "c", .value = "{}" }} }, .{ .term = 1, .index = 5 });
        try server_test_adapter.applyOrdered(&donor, .{ .document_version_scheme = .revision_v1, .timestamp_ns = 0, .deletes = &.{"c"} }, .{ .term = 1, .index = 6 });
        var read = try donor.core.store.beginReadTxn();
        const retained_head = (try @import("../retained_effects.zig").load(&read)).?.latest;
        read.abort();
        try server_test_adapter.applyOrdered(&donor, .{ .relational_topology = .{ .fence = scope.fence, .action = .begin } }, .{ .term = 1, .index = 7 });
        try server_test_adapter.applyOrdered(&donor, .{ .online_source = .{ .final_fence = .{ .scope = scope, .expected_sequence = retained_head } } }, .{ .term = 1, .index = 8 });
        const source_identity: pages.Source = .{ .namespace = identity.namespace, .pin_digest = try certificate.digest(), .applied_index = certificate.cut.applied_index, .retention = .{ .epoch = 1, .after_sequence = certificate.cut.retained_start } };
        var checkpoint: types.MergeReplicationCheckpoint = .{ .kind = .accept, .transition_id = 77, .donor_group_id = 2, .receiver_group_id = 3, .receiver_base_start = "m", .receiver_base_end = "z", .merged_start = "a", .merged_end = "z" };
        try server_test_adapter.applyOrdered(&receiver, .{ .merge_checkpoint = checkpoint }, .{ .term = 1, .index = 1 });
        checkpoint.kind = .begin_copy;
        checkpoint.copy_attempt = scope.copy_attempt;
        checkpoint.page_source = source_identity;
        checkpoint.page_receiver_namespace = scope.receiver_namespace;
        try server_test_adapter.applyOrdered(&receiver, .{ .merge_checkpoint = checkpoint }, .{ .term = 1, .index = 2 });
        var index: u64 = 3;
        var saw_snapshot_floor = false;
        var saw_delete_floor = false;
        for (0..200) |_| {
            var progress = (try receiver.mergeCopyPageStatus(a)).?;
            defer progress.deinit();
            const receipt = progress.value;
            if (receipt.phase == .complete) break;
            const operation: io_contract.Request = .{ .scope = scope, .operation = switch (receipt.phase) {
                .cleanup, .cleanup_integrity => .{ .cleanup = receipt },
                .rows, .artifacts => .{ .snapshot = .{ .receipt = receipt, .certificate = certificate } },
                .tail => .{ .tail = receipt },
                .complete => unreachable,
            } };
            const response = try online_io.executeJson(if (receipt.phase == .cleanup or receipt.phase == .cleanup_integrity) &receiver else &donor, a, operation, .none);
            defer a.free(response);
            var prepared = try std.json.parseFromSlice(io_contract.Prepared, a, response, .{});
            defer prepared.deinit();
            const request = prepared.value.request orelse continue;
            const page = request.merge_page.?;
            saw_snapshot_floor = saw_snapshot_floor or (page.phase == .rows and page.document_version_floor == @as(u64, if (legacy_snapshot) 100 else 101));
            saw_delete_floor = saw_delete_floor or (request.deletes.len != 0 and page.document_version_floor == 201);
            // Private wire round-trip, lost acknowledgement, and both owners
            // reopening must preserve the authenticated floor and durable cursor.
            const encoded = try @import("../../api/batch_internal.zig").encodeBatchRequest(a, request);
            defer a.free(encoded);
            var decoded = try @import("../../api/batch_internal.zig").parseInternalBatchRequest(a, encoded);
            defer decoded.deinit(a);
            try server_test_adapter.applyOrdered(&receiver, decoded.req, .{ .term = 1, .index = index });
            index += 1;
            try server_test_adapter.applyOrdered(&receiver, decoded.req, .{ .term = 1, .index = index });
            index += 1;
            if (page.document_version_floor != 0) {
                const floor = try receiver.core.store.get(a, ttl.document_version_watermark_key);
                defer a.free(floor);
                try std.testing.expect(std.mem.readInt(u64, floor[0..8], .little) >= page.document_version_floor);
                receiver.close();
                receiver = try DB.open(a, receiver_dir.path(), receiver_options);
                donor.close();
                donor = try DB.open(a, donor_dir.path(), donor_options);
            }
        } else return error.MergeCopyDidNotComplete;
        try std.testing.expect(saw_snapshot_floor);
        try std.testing.expect(saw_delete_floor);
        try std.testing.expectEqual(@as(u64, 0), try receiver.getTimestamp(a, "c"));
        // Complete the receiver cutover, then admit a rolled-back clock.
        checkpoint.page_source = null;
        checkpoint.page_receiver_namespace = null;
        var completed = (try receiver.mergeCopyPageStatus(a)).?;
        defer completed.deinit();
        checkpoint.bootstrap_applied_index = completed.value.final_applied_index;
        checkpoint.kind = .bootstrap_complete;
        try server_test_adapter.applyOrdered(&receiver, .{ .merge_checkpoint = checkpoint }, .{ .term = 1, .index = index });
        index += 1;
        checkpoint.kind = .finalize;
        try server_test_adapter.applyOrdered(&receiver, .{ .merge_checkpoint = checkpoint }, .{ .term = 1, .index = index });
        try receiver.batch(.{ .document_version_scheme = .revision_v1, .timestamp_ns = 100, .writes = &.{.{ .key = "c", .value = "{}" }} });
        try std.testing.expectEqual(@as(u64, if (empty_snapshot) 501 else 202), try receiver.getTimestamp(a, "c"));
        try std.testing.expectError(error.VersionConflict, receiver.batch(.{ .document_version_scheme = .revision_v1, .timestamp_ns = 100, .writes = &.{.{ .key = "c", .value = "{\"stale\":true}" }}, .predicates = &.{.{ .key = "c", .expected_version = 200 }} }));
    }
}
