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

const std = @import("std");
const Allocator = std.mem.Allocator;
const api_types = @import("types.zig");
const api_codec = @import("codec.zig");
const builder_mod = @import("../build/builder.zig");
const wal_mod = @import("../wal/mod.zig");

pub const Service = struct {
    alloc: Allocator,
    wal: *wal_mod.WalStore,
    builder: *builder_mod.Builder,

    pub fn init(alloc: Allocator, wal: *wal_mod.WalStore, builder: *builder_mod.Builder) Service {
        return .{
            .alloc = alloc,
            .wal = wal,
            .builder = builder,
        };
    }

    pub fn ingestBatch(self: *Service, req: api_types.IngestBatchRequest) !api_types.IngestBatchResult {
        const namespace = try self.alloc.dupe(u8, req.namespace);
        errdefer self.alloc.free(namespace);
        if (req.mutations.len == 0) return .{
            .namespace = namespace,
            .mutation_count = 0,
            .start_lsn = 0,
            .end_lsn = 0,
        };

        for (req.mutations) |mutation| try validatePublicMutation(self.alloc, mutation);
        if (req.expected_latest_lsn != null or req.operation_id != null) {
            const guarded = req.expected_latest_lsn != null or req.source_cut != null or req.catalog_fence != null;
            if (guarded and req.mutations.len > 1024) return error.CommitRequirementTooLarge;
            var arena = std.heap.ArenaAllocator.init(self.alloc);
            defer arena.deinit();
            const temporary = arena.allocator();
            const payloads = try temporary.alloc([]const u8, req.mutations.len);
            var bytes: usize = 0;
            for (req.mutations, payloads) |mutation, *payload| {
                payload.* = try api_codec.encodeMutationAlloc(temporary, mutation);
                bytes +|= payload.len +| 32;
                if (guarded and bytes > 8 * 1024 * 1024) return error.CommitRequirementTooLarge;
            }
            var generated: [32]u8 = undefined;
            const operation_id = req.operation_id orelse id: {
                generated = freshOperationId();
                break :id &generated;
            };
            const result = if (req.expected_latest_lsn != null or req.source_cut != null) conditional: {
                const maximum = std.math.maxInt(u64);
                const expected = @min(req.expected_latest_lsn orelse maximum, req.source_cut orelse maximum);
                const admitted = if (req.catalog_fence) |fence| @min(expected, fence.latest_lsn) else expected;
                break :conditional try self.wal.appendBatchIdempotentIfLatest(req.namespace, req.timestamp_ns, payloads, operation_id, admitted);
            } else if (req.catalog_fence) |fence| conditional: {
                const keys = try temporary.alloc([]const u8, req.mutations.len);
                for (req.mutations, keys) |mutation, *key| key.* = mutation.doc_id;
                break :conditional try self.wal.appendPreparedWithReadSet(req.namespace, req.timestamp_ns, payloads, operation_id, fence, keys);
            } else try self.wal.appendBatchIdempotent(req.namespace, req.timestamp_ns, payloads, operation_id);
            return .{ .namespace = namespace, .mutation_count = req.mutations.len, .start_lsn = result.start_lsn, .end_lsn = result.end_lsn };
        }

        if (self.wal.supportsBatchAppend() or req.source_cut != null or req.catalog_fence != null) {
            var cursor: usize = 0;
            var first: u64 = 0;
            var last: u64 = 0;
            while (cursor < req.mutations.len) {
                var arena = std.heap.ArenaAllocator.init(self.alloc);
                defer arena.deinit();
                const temporary = arena.allocator();
                const start = cursor;
                var payloads = std.ArrayList([]const u8).empty;
                var bytes: usize = 0;
                while (cursor < req.mutations.len and payloads.items.len < 1024) {
                    const encoded = try api_codec.encodeMutationAlloc(temporary, req.mutations[cursor]);
                    const charge = std.math.add(usize, encoded.len, 32) catch return error.WalRecordTooLarge;
                    if (charge > 8 * 1024 * 1024) return error.WalRecordTooLarge;
                    if (charge > 8 * 1024 * 1024 - bytes and payloads.items.len != 0) break;
                    try payloads.append(temporary, encoded);
                    bytes += charge;
                    cursor += 1;
                }
                const result = if (req.catalog_fence) |fence| guarded: {
                    const keys = try temporary.alloc([]const u8, cursor - start);
                    for (req.mutations[start..cursor], keys) |mutation, *key| key.* = mutation.doc_id;
                    break :guarded try self.wal.appendPreparedWithReadSet(req.namespace, req.timestamp_ns, payloads.items, &freshOperationId(), fence, keys);
                } else if (req.source_cut) |cut|
                    try self.wal.appendBatchIdempotentIfLatest(req.namespace, req.timestamp_ns, payloads.items, &freshOperationId(), if (start == 0) cut else last)
                else
                    try self.wal.appendBatch(req.namespace, req.timestamp_ns, payloads.items);
                if (first == 0) first = result.start_lsn;
                last = result.end_lsn;
            }
            return .{ .namespace = namespace, .mutation_count = req.mutations.len, .start_lsn = first, .end_lsn = last };
        }

        var start_lsn: u64 = 0;
        var end_lsn: u64 = 0;
        for (req.mutations, 0..) |mutation, idx| {
            const encoded = try api_codec.encodeMutationAlloc(self.alloc, mutation);
            defer self.alloc.free(encoded);
            const lsn = try self.wal.append(req.namespace, req.timestamp_ns, encoded);
            if (idx == 0) start_lsn = lsn;
            end_lsn = lsn;
        }

        return .{
            .namespace = namespace,
            .mutation_count = req.mutations.len,
            .start_lsn = start_lsn,
            .end_lsn = end_lsn,
        };
    }

    /// The complete primary and direct-output postimages cross one durable
    /// visibility boundary. A stale optimistic read set publishes no prefix.
    pub fn ingestPreparedBatch(self: *Service, req: api_types.IngestBatchRequest, fence: wal_mod.types.CatalogFence) !api_types.IngestBatchResult {
        return self.ingestPreparedBatchWithReadSet(req, fence, &.{});
    }

    pub fn ingestPreparedBatchWithReadSet(self: *Service, req: api_types.IngestBatchRequest, fence: wal_mod.types.CatalogFence, documents: []const []const u8) !api_types.IngestBatchResult {
        var quota = @import("antfly_platform").allocator.reclamation.Quota.init(self.alloc, 64 * 1024 * 1024);
        defer quota.deinit();
        return self.ingestPreparedBatchBounded(req, fence, documents, quota.allocator()) catch |err| {
            if (quota.limit_exceeded) return error.CommitRequirementTooLarge;
            return err;
        };
    }

    fn ingestPreparedBatchBounded(self: *Service, req: api_types.IngestBatchRequest, fence: wal_mod.types.CatalogFence, documents: []const []const u8, backing: Allocator) !api_types.IngestBatchResult {
        if (!self.wal.supportsCatalogFences()) return error.CommitRequirementUnavailable;
        const operation = req.operation_id orelse return error.InvalidWalOperationId;
        if (req.mutations.len == 0) return .{ .namespace = try self.alloc.dupe(u8, req.namespace), .mutation_count = 0, .start_lsn = 0, .end_lsn = 0 };
        if (req.mutations.len > 1024) return error.CommitRequirementTooLarge;
        var arena = std.heap.ArenaAllocator.init(backing);
        defer arena.deinit();
        const a = arena.allocator();
        const payloads = try a.alloc([]const u8, req.mutations.len);
        var bytes: usize = 0;
        for (req.mutations, payloads) |mutation, *payload| {
            if (mutation.kind == .prepared) {
                const prepared = try @import("../build/document_facts.zig").parseEnrichedBody(mutation.body orelse return error.InvalidDocumentMutation);
                try @import("../enrichment/worker.zig").validateDirectBody(a, prepared.body);
            } else if (mutation.kind != .delete or mutation.body != null) return error.InvalidDocumentMutation;
            payload.* = try api_codec.encodeMutationAlloc(a, mutation);
            bytes = std.math.add(usize, bytes, payload.len + 32) catch return error.CommitRequirementTooLarge;
            if (bytes > 8 * 1024 * 1024) return error.CommitRequirementTooLarge;
        }
        const namespace = try self.alloc.dupe(u8, req.namespace);
        errdefer self.alloc.free(namespace);
        const result = try self.wal.appendPreparedWithReadSet(req.namespace, req.timestamp_ns, payloads, operation, fence, documents);
        return .{ .namespace = namespace, .mutation_count = req.mutations.len, .start_lsn = result.start_lsn, .end_lsn = result.end_lsn };
    }

    pub fn ingestTableBatch(self: *Service, req: api_types.TableIngestBatchDomainRequest) !api_types.TableIngestBatchResult {
        const result = try self.ingestBatch(.{
            .namespace = req.table_name,
            .operation_id = req.operation_id,
            .timestamp_ns = req.timestamp_ns,
            .mutations = req.mutations,
        });
        // Transfer the owned namespace from the accepted batch.
        return .{
            .table_name = result.namespace,
            .mutation_count = result.mutation_count,
            .start_lsn = result.start_lsn,
            .end_lsn = result.end_lsn,
        };
    }

    pub fn buildNamespace(self: *Service, namespace: []const u8) !builder_mod.BuildResult {
        return try self.builder.publishNamespace(namespace);
    }

    pub fn buildTable(self: *Service, table_name: []const u8) !api_types.TableBuildResult {
        var result = try self.buildNamespace(table_name);
        defer result.deinit(self.alloc);

        return .{
            .table_name = try self.alloc.dupe(u8, table_name),
            .published = result.published,
            .version = result.version,
            .wal_start_lsn = result.wal_start_lsn,
            .wal_end_lsn = result.wal_end_lsn,
            .artifact_count = result.artifact_count,
        };
    }
};

test "api service ingests typed mutations and builds published namespace" {
    const alloc = std.testing.allocator;

    var artifact_root_buf: [256]u8 = undefined;
    var manifest_root_buf: [256]u8 = undefined;
    var wal_root_buf: [256]u8 = undefined;
    const artifact_root = tmpPath(&artifact_root_buf, "artifacts");
    const manifest_root = tmpPath(&manifest_root_buf, "manifests");
    const wal_root = tmpPath(&wal_root_buf, "wal");
    defer cleanupTmp(artifact_root);
    defer cleanupTmp(manifest_root);
    defer cleanupTmp(wal_root);

    var fs_artifacts = try @import("../artifacts/mod.zig").FsStore.init(alloc, std.mem.span(artifact_root));
    var artifact_store = fs_artifacts.artifactStore();
    defer artifact_store.deinit();

    var fs_manifests = try @import("../manifest/mod.zig").FsStore.init(alloc, std.mem.span(manifest_root));
    var manifest_store = fs_manifests.manifestStore();
    defer manifest_store.deinit();

    var fs_progress = try @import("../catalog/fs_progress_store.zig").FsProgressStore.init(alloc, std.mem.span(manifest_root));
    var progress_store = fs_progress.progressStore();
    defer progress_store.deinit();

    var fs_wal = try wal_mod.FsStore.init(alloc, std.mem.span(wal_root));
    var wal_store = fs_wal.walStore();
    defer wal_store.deinit();

    var builder = builder_mod.Builder.init(alloc, &artifact_store, &manifest_store, &progress_store, &wal_store);
    var service = Service.init(alloc, &wal_store, &builder);

    const mutations = [_]api_types.DocumentMutation{
        .{ .kind = .upsert, .doc_id = "doc-a", .body = "alpha" },
        .{ .kind = .delete, .doc_id = "doc-b", .body = null },
    };
    var ingest = try service.ingestBatch(.{
        .namespace = "docs",
        .timestamp_ns = 123,
        .mutations = &mutations,
    });
    defer ingest.deinit(alloc);

    try std.testing.expectEqual(@as(usize, 2), ingest.mutation_count);
    try std.testing.expectEqual(@as(u64, 1), ingest.start_lsn);
    try std.testing.expectEqual(@as(u64, 2), ingest.end_lsn);

    var build = try service.buildNamespace("docs");
    defer build.deinit(alloc);
    try std.testing.expect(build.published);
    try std.testing.expectEqual(@as(u64, 1), build.version);
}

test "api service exposes the table public API over namespace-backed ingest and build" {
    const alloc = std.testing.allocator;

    var artifact_root_buf: [256]u8 = undefined;
    var manifest_root_buf: [256]u8 = undefined;
    var wal_root_buf: [256]u8 = undefined;
    const artifact_root = tmpPath(&artifact_root_buf, "artifacts-table");
    const manifest_root = tmpPath(&manifest_root_buf, "manifests-table");
    const wal_root = tmpPath(&wal_root_buf, "wal-table");
    defer cleanupTmp(artifact_root);
    defer cleanupTmp(manifest_root);
    defer cleanupTmp(wal_root);

    var fs_artifacts = try @import("../artifacts/mod.zig").FsStore.init(alloc, std.mem.span(artifact_root));
    var artifact_store = fs_artifacts.artifactStore();
    defer artifact_store.deinit();

    var fs_manifests = try @import("../manifest/mod.zig").FsStore.init(alloc, std.mem.span(manifest_root));
    var manifest_store = fs_manifests.manifestStore();
    defer manifest_store.deinit();

    var fs_progress = try @import("../catalog/fs_progress_store.zig").FsProgressStore.init(alloc, std.mem.span(manifest_root));
    var progress_store = fs_progress.progressStore();
    defer progress_store.deinit();

    var fs_wal = try wal_mod.FsStore.init(alloc, std.mem.span(wal_root));
    var wal_store = fs_wal.walStore();
    defer wal_store.deinit();

    var builder = builder_mod.Builder.init(alloc, &artifact_store, &manifest_store, &progress_store, &wal_store);
    var service = Service.init(alloc, &wal_store, &builder);

    const mutations = [_]api_types.DocumentMutation{
        .{ .kind = .upsert, .doc_id = "doc-a", .body = "alpha" },
    };
    var ingest = try service.ingestTableBatch(.{
        .table_name = "docs",
        .timestamp_ns = 123,
        .mutations = &mutations,
    });
    defer ingest.deinit(alloc);

    try std.testing.expectEqualStrings("docs", ingest.table_name);
    try std.testing.expectEqual(@as(usize, 1), ingest.mutation_count);

    var build = try service.buildTable("docs");
    defer build.deinit(alloc);
    try std.testing.expectEqualStrings("docs", build.table_name);
    try std.testing.expect(build.published);
    try std.testing.expectEqual(@as(u64, 1), build.version);
}

// Scan only keys on the reserved path. Payload values are skipped without
// allocating a second tree of vectors or escaped inline media during admission.
fn containsPrivateCheckpoint(a: Allocator, bytes: []const u8) !bool {
    var scanner = std.json.Scanner.initCompleteInput(a, bytes);
    defer scanner.deinit();
    if (try scanner.next() != .object_begin) return false;
    while (true) switch (try nextKey(&scanner, "_enrichment")) {
        .end => return false,
        .other => try skipPublicValue(&scanner),
        .match => {
            if (try scanner.peekNextTokenType() != .object_begin) {
                try skipPublicValue(&scanner);
                continue;
            }
            _ = try scanner.next();
            while (true) switch (try nextKey(&scanner, "chunk_embeddings_checkpoint")) {
                .end => break,
                .match => return true,
                .other => try skipPublicValue(&scanner),
            };
        },
    };
}

fn skipPublicValue(scanner: *std.json.Scanner) !void {
    switch (try scanner.peekNextTokenType()) {
        .object_end, .array_end, .end_of_document => return error.SyntaxError,
        else => try scanner.skipValue(),
    }
}

fn nextKey(scanner: *std.json.Scanner, expected: []const u8) !enum { end, match, other } {
    var offset: usize = 0;
    var matches = true;
    while (true) {
        const token = try scanner.next();
        const part: []const u8 = switch (token) {
            .object_end => return .end,
            .string, .partial_string => |value| value,
            .partial_string_escaped_1 => |*value| value,
            .partial_string_escaped_2 => |*value| value,
            .partial_string_escaped_3 => |*value| value,
            .partial_string_escaped_4 => |*value| value,
            else => return error.SyntaxError,
        };
        if (offset > expected.len or part.len > expected.len - @min(offset, expected.len)) {
            matches = false;
        } else if (!std.mem.eql(u8, part, expected[offset..][0..part.len])) matches = false;
        offset +|= part.len;
        if (token == .string) return if (matches and offset == expected.len) .match else .other;
    }
}

test "serverless public admission scans escaped reserved keys without materializing payloads" {
    const a = std.testing.allocator;
    try std.testing.expect(try containsPrivateCheckpoint(a,
        \\{"\u005fenrichment":{"chunk_embeddings_\u0063heckpoint":null}}
    ));
    try std.testing.expect(!try containsPrivateCheckpoint(a,
        \\{"nested":{"_enrichment":{"chunk_embeddings_checkpoint":{}}},"_enrichment":{"chunk_embeddings_version":1}}
    ));
    const payload = try a.alloc(u8, 1024 * 1024);
    defer a.free(payload);
    @memset(payload, 'x');
    const body = try std.json.Stringify.valueAlloc(a, .{ .media = payload, ._enrichment = .{ .chunk_embeddings_version = 1 } }, .{});
    defer a.free(body);
    var fixed: [1024]u8 = undefined;
    var bounded = std.heap.FixedBufferAllocator.init(&fixed);
    try std.testing.expect(!try containsPrivateCheckpoint(bounded.allocator(), body));
}

var test_nonce: std.atomic.Value(u64) = .init(0);

fn freshOperationId() [32]u8 {
    var io = threadedIo();
    defer io.deinit();
    var nonce: [16]u8 = undefined;
    io.io().random(&nonce);
    return std.fmt.bytesToHex(nonce, .lower);
}

fn threadedIo() std.Io.Threaded {
    return std.Io.Threaded.init(std.heap.page_allocator, .{});
}

fn nowNs() u64 {
    var io_impl = threadedIo();
    defer io_impl.deinit();
    const now = std.Io.Timestamp.now(io_impl.io(), .awake);
    return @intCast(now.toNanoseconds());
}

fn tmpPath(buf: []u8, label: []const u8) [*:0]const u8 {
    const nonce = test_nonce.fetchAdd(1, .monotonic);
    const slice = std.fmt.bufPrint(buf, "/tmp/antfly-serverless-api-{s}-{d}-{d}\x00", .{
        label,
        nowNs(),
        nonce,
    }) catch unreachable;
    return @ptrCast(slice.ptr);
}

fn cleanupTmp(path: [*:0]const u8) void {
    var io_impl = threadedIo();
    defer io_impl.deinit();
    std.Io.Dir.cwd().deleteTree(io_impl.io(), std.mem.span(path)) catch {};
}

test "model aware media serverless public ingestion rejects internal checkpoint payloads before any WAL append" {
    var service = Service{ .alloc = std.testing.allocator, .wal = undefined, .builder = undefined };
    for ([_]api_types.DocumentMutation{
        .{ .kind = .catalog, .doc_id = "private", .body = "{}" },
        .{ .kind = .checkpoint, .doc_id = "private", .body = "AFDCP001{}" },
        .{ .kind = .enriched, .doc_id = "private", .body = "{}" },
        .{ .kind = .upsert, .doc_id = "private", .body = "AFDEN001" },
        .{ .kind = .upsert, .doc_id = "private", .body = "AFDCP001{}" },
        .{ .kind = .upsert, .doc_id = "private", .body = "{\"_enrichment\":{\"chunk_embeddings_checkpoint\":null}}" },
        .{ .kind = .upsert, .doc_id = "private", .body = "{\"_enrichment\":{\"chunk_embeddings_checkpoint\":{\"format\":1,\"parent\":{}}}}" },
    }) |private| {
        try std.testing.expectError(error.InvalidDocumentMutation, service.ingestBatch(.{ .namespace = "docs", .timestamp_ns = 1, .mutations = &.{ .{ .kind = .upsert, .doc_id = "valid", .body = "{}" }, private } }));
    }
}

pub fn validatePublicMutation(alloc: Allocator, mutation: api_types.DocumentMutation) !void {
    if (mutation.kind != .upsert and mutation.kind != .delete) return error.InvalidDocumentMutation;
    if (mutation.body) |bytes| {
        if (@import("../build/document_facts.zig").isInternalBody(bytes)) return error.InvalidDocumentMutation;
        // Check the whole batch before appending any mutation. JSON
        // ancestry is private too, including the legacy representation.
        if (containsPrivateCheckpoint(alloc, bytes) catch |err| switch (err) {
            error.OutOfMemory => return err,
            else => false, // Plain text is a supported document body.
        }) return error.InvalidDocumentMutation;
    }
}

test "serverless seed acceptance fences the source while unrelated writes proceed" {
    const a = std.testing.allocator;
    var memory = @import("objectstore").MemoryClient.init(a);
    defer memory.deinit();
    var client = memory.client();
    try client.makeBucket("db");
    var indexed = try wal_mod.IndexedObjectStore.init(a, client, "db", "seeded");
    defer indexed.deinit();
    indexed.catalog_fences_enabled = true;
    var wal = indexed.walStore();
    var service = Service.init(a, &wal, undefined);
    var cut = try wal.catalogFence("docs");
    defer cut.deinit(a);
    var request: api_types.IngestBatchRequest = .{ .namespace = "docs", .timestamp_ns = 1, .mutations = &.{.{ .kind = .upsert, .doc_id = "row", .body = "{}" }}, .catalog_fence = cut.fence };
    var first = try service.ingestBatch(request);
    defer first.deinit(a);
    try std.testing.expectError(error.VersionConflict, service.ingestBatch(request));
    request.operation_id = "guarded-write";
    try std.testing.expectError(error.VersionConflict, service.ingestBatch(request));
    request.mutations = &.{.{ .kind = .upsert, .doc_id = "other", .body = "{}" }};
    var unrelated = try service.ingestBatch(request);
    defer unrelated.deinit(a);
    try std.testing.expectEqual(@as(u64, 2), unrelated.end_lsn);
    var retry = try service.ingestBatch(request);
    defer retry.deinit(a);
    try std.testing.expectEqual(unrelated.end_lsn, retry.end_lsn);
}

test "commit requirements serverless prepared batch commits source outputs and deletes atomically" {
    const a = std.testing.allocator;
    const objectstore = @import("objectstore");
    var memory = objectstore.MemoryClient.init(a);
    defer memory.deinit();
    var client = memory.client();
    try client.makeBucket("db");
    var indexed = try wal_mod.IndexedObjectStore.init(a, client, "db", "prepared");
    defer indexed.deinit();
    indexed.catalog_fences_enabled = true;
    var wal = indexed.walStore();
    var service = Service.init(a, &wal, undefined);
    var initial = try service.ingestBatch(.{ .namespace = "docs", .timestamp_ns = 1, .mutations = &.{.{ .kind = .upsert, .doc_id = "victim", .body = "{}" }} });
    defer initial.deinit(a);
    const body = "{\"text\":\"source\",\"generated\":\"ready\"}";
    const prepared = try @import("../build/document_facts.zig").encodeEnrichedBodyAlloc(a, body, 6);
    defer a.free(prepared);
    const request: api_types.IngestBatchRequest = .{ .namespace = "docs", .timestamp_ns = 2, .operation_id = "gate", .mutations = &.{ .{ .kind = .prepared, .doc_id = "new", .body = prepared }, .{ .kind = .delete, .doc_id = "victim" } } };
    try std.testing.expectError(error.VersionConflict, service.ingestPreparedBatchWithReadSet(request, .{ .latest_lsn = 0 }, &.{"victim"}));
    try std.testing.expectEqual(@as(u64, 1), try wal.latestLsn("docs"));
    const invalid_body = try @import("../build/document_facts.zig").encodeEnrichedBodyAlloc(a, "{\"text\":\"source\",\"chunk_embeddings\":[4]}", 6);
    defer a.free(invalid_body);
    try std.testing.expectError(error.InvalidDocumentBody, service.ingestPreparedBatch(.{ .namespace = "docs", .timestamp_ns = 2, .operation_id = "invalid", .mutations = &.{.{ .kind = .prepared, .doc_id = "poison", .body = invalid_body }} }, .{ .latest_lsn = 1 }));
    try std.testing.expectEqual(@as(u64, 1), try wal.latestLsn("docs"));
    var result = try service.ingestPreparedBatch(request, .{ .latest_lsn = 1 });
    defer result.deinit(a);
    try std.testing.expectEqual(@as(u64, 2), result.start_lsn);
    try std.testing.expectEqual(@as(u64, 3), result.end_lsn);
    var replay = try service.ingestPreparedBatch(request, .{ .latest_lsn = 1 });
    defer replay.deinit(a);
    try std.testing.expectEqual(result.start_lsn, replay.start_lsn);
    try std.testing.expectEqual(result.end_lsn, replay.end_lsn);
    const records = try wal.readFromAlloc("docs", 2);
    defer wal_mod.freeRecords(a, records);
    try std.testing.expectEqual(@as(usize, 2), records.len);
    const first = try api_codec.decodeMutationView(records[0].payload);
    try std.testing.expectEqual(api_types.MutationKind.prepared, first.kind);
    const postimage = try @import("../build/document_facts.zig").parseEnrichedBody(first.body.?);
    try std.testing.expectEqualStrings(body, postimage.body);
    try std.testing.expectEqual(@as(u64, 6), postimage.source_input_bytes);
    try std.testing.expectEqual(api_types.MutationKind.delete, (try api_codec.decodeMutationView(records[1].payload)).kind);
    try std.testing.expectError(error.InvalidDocumentMutation, service.ingestBatch(request));
}
