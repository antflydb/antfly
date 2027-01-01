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

//! Server-written native cursor capabilities; physical owners retain immutable
//! generations. Store location, incarnation and recipes are checked each page.
const std = @import("std");
const stable_sort = @import("antfly_local_sources").common_stable_sort;
const record_reader = @import("antfly-json").records;
const local = @import("antfly_local_sources");
const stores = @import("../serverless/artifacts/store.zig");
const A = std.mem.Allocator;
const Digest = [32]u8;
pub const prefix = "native2:";
const Request = @typeInfo(@FieldType(local.storage_db_types.SearchRequest, "native_query_cut")).optional.child;
const Range = @typeInfo(@FieldType(Request, "cover")).pointer.child;
/// Full cuts keep their existing format. A primary-only member cursor must
/// fail closed on older coordinators, which would otherwise request all indexes.
pub const Selection = enum(u16) {
    all = 3,
    published_members = 4,

    pub fn forQuery(req: *const local.storage_db_types.SearchRequest, row_filter: ?[]const u8) Selection {
        const children = req.hierarchy_children orelse return .all;
        // An unfiltered source-key probe and ordered member iteration use the
        // same primary snapshot. Predicate plans and literal accelerators may
        // need projections, so retain their existing complete cut.
        if (children.artifact_name == null or children.literal_hint != null or req.return_mode != .member or
            row_filter != null or req.authorization_filter_query_json.len != 0 or req.filter_query_json.len != 0 or
            req.exclusion_query_json.len != 0 or req.filter_text != null or req.exclusion_text != null or
            req.resolved_doc_filter != null or req.filter_doc_ids_positive or req.filter_doc_ids.len != 0 or
            req.exclude_doc_ids.len != 0) return .all;
        return .published_members;
    }
};

pub const Descriptor = struct { version: u16, expires_ms: u64, table_id: u64, desired: Digest, id: []const u8, cover: []const Range };
/// A generation belongs to its durable location, independently of rotating
/// credentials or the process that happens to serve its next page.
pub fn storeIdentity(a: A, locator: local.metadata_lake_index_catalog.StoreLocator) !Digest {
    const bytes = try std.json.Stringify.valueAlloc(a, locator, .{});
    defer a.free(bytes);
    var digest: Digest = undefined;
    std.crypto.hash.Blake3.hash(bytes, &digest, .{});
    return digest;
}
fn domain(table: u64, identity: Digest) Digest {
    var hash = std.crypto.hash.Blake3.init(.{});
    hash.update("native-retained-query-cuts-v1");
    hash.update(&identity);
    var bytes: [8]u8 = undefined;
    std.mem.writeInt(u64, &bytes, table, .little);
    hash.update(&bytes);
    var digest: Digest = undefined;
    hash.final(&digest);
    return digest;
}
fn recipe(table: anytype) Digest {
    var hash = std.crypto.hash.Blake3.init(.{});
    for ([_][]const u8{ table.schema_json, table.read_schema_json, table.indexes_json }) |bytes| {
        var length: [8]u8 = undefined;
        std.mem.writeInt(u64, &length, bytes.len, .little);
        hash.update(&length);
        hash.update(bytes);
    }
    // Pre-cutover distributed capabilities never established a common
    // logical instant. A new lineage must not accept those descriptors.
    if (comptime @hasField(@TypeOf(table), "statement_timeline")) {
        if (table.statement_timeline) |timeline| {
            hash.update("antfly/native-query-timeline/v1");
            hash.update(&timeline.lineage);
        }
    }
    if (textReadIndex(table)) |name| {
        hash.update("antfly/native-query-text-generation/v1");
        var encoded: [8]u8 = undefined;
        std.mem.writeInt(u64, &encoded, name.len, .little);
        hash.update(&encoded);
        hash.update(name);
    }
    var digest: Digest = undefined;
    hash.final(&digest);
    return digest;
}
fn textReadIndex(table: anytype) ?[]const u8 {
    return if (@hasField(@TypeOf(table), "full_text_read_index")) table.full_text_read_index else null;
}

test "schema validation publication retained query recipes bind exact primary text selection" {
    const a = std.testing.allocator;
    var table: @import("antfly_local_sources").common_topology_records.TableRecord = .{ .table_id = 7, .name = "rows", .schema_json = "{\"version\":3}", .indexes_json = "{\"body\":{\"type\":\"full_text\"},\"title\":{\"type\":\"full_text\"}}" };
    const legacy = recipe(table);
    table.full_text_read_index = "body";
    const body = recipe(table);
    table.full_text_read_index = "title";
    const title = recipe(table);
    try std.testing.expect(!std.mem.eql(u8, &legacy, &body));
    try std.testing.expect(!std.mem.eql(u8, &body, &title));
    const value: @import("antfly_local_sources").storage_db_native_query_cut_contract.Recipe = .{ .schema_json = table.schema_json, .read_schema_json = "", .indexes_json = table.indexes_json, .full_text_read_index = table.full_text_read_index };
    const bytes = try std.json.Stringify.valueAlloc(a, value, .{});
    defer a.free(bytes);
    var decoded = try std.json.parseFromSlice(@TypeOf(value), a, bytes, .{});
    defer decoded.deinit();
    try std.testing.expectEqualStrings("title", decoded.value.full_text_read_index.?);
    const borrowed = .{ .schema_json = table.schema_json, .read_schema_json = "", .indexes_json = table.indexes_json };
    try std.testing.expectEqualSlices(u8, &legacy, &recipe(borrowed));
    table.statement_timeline = try @TypeOf(table).StatementTimeline.derive(@splat('1'), 7, 1);
    const first = recipe(table);
    try std.testing.expect(!std.mem.eql(u8, &title, &first));
    table.statement_timeline = try @TypeOf(table).StatementTimeline.derive(@splat('1'), 7, 2);
    try std.testing.expect(!std.mem.eql(u8, &first, &recipe(table)));
}

pub fn saveWithCover(a: A, store: *stores.ArtifactStore, identity: Digest, io: std.Io, table: anytype, now: u64, retention_ms: u64, cover: []const Range, cancellation: @import("antfly_cancellation").CancellationToken) ![]const u8 {
    return saveSelectedWithCover(a, store, identity, io, table, now, retention_ms, cover, .all, cancellation);
}
pub fn saveSelectedWithCover(a: A, store: *stores.ArtifactStore, identity: Digest, io: std.Io, table: anytype, now: u64, retention_ms: u64, cover: []const Range, selection: Selection, cancellation: @import("antfly_cancellation").CancellationToken) ![]const u8 {
    if (selection != .all and cover.len == 0) return error.InvalidQueryRequest;
    if (cover.len == 0) return error.CatalogGenerationChanged;
    if (retention_ms == 0 or retention_ms > @import("lake_retained_cut.zig").max_ttl_ms) return error.InvalidQueryRequest;
    // Expired capabilities are collected by the maintenance owner. Capture
    // must not enumerate retained history or depend on deletion availability.
    try cancellation.check();
    var nonce: [32]u8 = undefined;
    try io.randomSecure(&nonce);
    const id = std.fmt.bytesToHex(nonce, .lower);
    const physical_cover = try a.dupe(Range, cover);
    defer a.free(physical_cover);
    var initialized: usize = 0;
    defer for (physical_cover[0..initialized]) |range| a.free(range.generation_id.?);
    for (physical_cover) |*range| {
        var hash = std.crypto.hash.Blake3.init(.{});
        hash.update("native-physical-range-cut-v1");
        hash.update(&id);
        var group: [8]u8 = undefined;
        std.mem.writeInt(u64, &group, range.group_id, .big);
        hash.update(&group);
        var digest: Digest = undefined;
        hash.final(&digest);
        range.generation_id = try a.dupe(u8, &std.fmt.bytesToHex(digest, .lower));
        initialized += 1;
    }
    const descriptor: Descriptor = .{ .expires_ms = now +| retention_ms, .table_id = table.table_id, .desired = recipe(table), .id = &id, .version = @backingInt(selection), .cover = physical_cover };
    const bytes = try std.json.Stringify.valueAlloc(a, descriptor, .{});
    defer a.free(bytes);
    if (bytes.len > 4 * 1024 * 1024) return error.QueryCandidateBudgetExceeded;
    const validation: Request = .{ .id = descriptor.id, .table_id = table.table_id, .expires_ms = descriptor.expires_ms, .cover = physical_cover, .recipe = .{ .full_text_read_index = textReadIndex(table), .schema_json = table.schema_json, .read_schema_json = table.read_schema_json, .indexes_json = table.indexes_json } };
    try validation.validate(now);
    const scope = try stores.UploadScope.forPublication(domain(table.table_id, identity), descriptor.expires_ms, io);
    var metadata = try store.putScoped(scope, bytes, cancellation);
    defer metadata.deinit(store.allocator);
    return @import("lake_generation_envelope.zig").encode(a, prefix, metadata);
}
pub fn load(a: A, store: *stores.ArtifactStore, identity: Digest, token: []const u8, table: anytype, now: u64, cancellation: @import("antfly_cancellation").CancellationToken) !Descriptor {
    if (!std.mem.startsWith(u8, token, prefix)) return error.InvalidQueryRequest;
    const envelope = try @import("lake_generation_envelope.zig").decode(a, prefix, token, 4 * 1024 * 1024);
    defer if (envelope.generation) |value| a.free(value);
    const artifact = envelope.id;
    const scope = (stores.uploadScopeFromArtifactId(artifact) catch return error.InvalidQueryRequest) orelse return error.InvalidQueryRequest;
    if (scope.fencingToken() <= now or !std.mem.eql(u8, &scope.domain, &domain(table.table_id, identity))) return error.CatalogGenerationChanged;
    const bytes = @import("lake_generation_envelope.zig").read(store, envelope, cancellation) catch |err| switch (err) {
        error.NotFound, error.ObjectNotFound, error.FileNotFound, error.ArtifactIntegrityMismatch => return error.CatalogGenerationChanged,
        else => return err,
    };
    defer store.allocator.free(bytes);
    const descriptor = record_reader.parseFromSliceLeaky(Descriptor, a, bytes, .{ .allocate = .alloc_always }) catch |err| switch (err) {
        error.OutOfMemory => return err,
        else => return error.CatalogGenerationChanged,
    };
    if ((descriptor.version != @backingInt(Selection.all) and descriptor.version != @backingInt(Selection.published_members)) or descriptor.cover.len == 0 or descriptor.expires_ms != scope.fencingToken() or descriptor.expires_ms > now +| @import("lake_retained_cut.zig").max_ttl_ms or descriptor.table_id != table.table_id or !std.mem.eql(u8, &descriptor.desired, &recipe(table)) or descriptor.id.len != 64) return error.CatalogGenerationChanged;
    for (descriptor.cover) |range| if (range.generation_id == null) return error.CatalogGenerationChanged;
    const request: Request = .{ .id = descriptor.id, .table_id = descriptor.table_id, .expires_ms = descriptor.expires_ms, .cover = descriptor.cover, .recipe = .{ .full_text_read_index = textReadIndex(table), .schema_json = table.schema_json, .read_schema_json = table.read_schema_json, .indexes_json = table.indexes_json } };
    try request.validate(now);
    return descriptor;
}

pub fn collect(store: *stores.ArtifactStore, table: u64, store_identity: Digest, now: u64, cancellation: @import("antfly_cancellation").CancellationToken) !void {
    _ = try collectBounded(store, table, store_identity, now, 128, cancellation);
}
pub fn collectBounded(store: *stores.ArtifactStore, table: u64, store_identity: Digest, now: u64, limit: usize, cancellation: @import("antfly_cancellation").CancellationToken) !usize {
    if (limit == 0) return 0;
    const Visitor = struct {
        store: *stores.ArtifactStore,
        now: u64,
        limit: usize,
        deleted: usize = 0,
        fn visit(raw: *anyopaque, scope: stores.UploadScope, artifact_id: []const u8) !void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            if (scope.fencingToken() +| 30_000 >= self.now) return;
            if (self.deleted == self.limit) return error.RetainedCutCollectionBound;
            try self.store.delete(artifact_id);
            self.deleted += 1;
        }
    };
    var visitor: Visitor = .{ .store = store, .now = now, .limit = limit };
    store.visitScopedUploads(domain(table, store_identity), .{ .ptr = &visitor, .visit = Visitor.visit, .fencing_cutoff = now -| 30_000, .max_entries = limit }, cancellation) catch |err| switch (err) {
        error.RetainedCutCollectionBound, error.ArtifactEnumerationPaused => {},
        else => return err,
    };
    return visitor.deleted;
}

/// A capability can only escape once the sealed owners prove one common
/// instant. Results can arrive in any order. Bind each contribution to the
/// specific immutable generation in the authenticated original cover.
pub fn validateCapture(a: A, request: Request, results: []const local.storage_db_types.SearchResult) !void {
    const expected = request.visibility orelse return;
    if (!request.create or request.cover.len <= 1) return;
    if (request.cover.len != results.len) return error.CatalogGenerationChanged;
    const Capture = local.storage_db_native_query_cut_contract.Capture;
    var pending: std.AutoHashMapUnmanaged([32]u8, void) = .empty;
    defer pending.deinit(a);
    try pending.ensureTotalCapacity(a, @intCast(request.cover.len));
    for (request.cover) |range| {
        const id = range.generation_id orelse return error.CatalogGenerationChanged;
        const key = Capture.generationId(id) catch return error.CatalogGenerationChanged;
        if (pending.getOrPutAssumeCapacity(key).found_existing) return error.CatalogGenerationChanged;
    }
    var pins: local.storage_statement_read_fence.timeline.PinnedIntersection = .{ .lineage = expected.lineage };
    for (results) |result| {
        const proof = result.retained_capture orelse return error.CatalogGenerationChanged;
        if (!pending.remove(proof.generation)) return error.CatalogGenerationChanged;
        // The storage owner validated the original incarnation against the
        // ordered apply receipt, independently of the current carrier.
        pins.include(proof.window, proof.window.incarnation, true) catch return error.CatalogGenerationChanged;
    }
    if (pins.latest(0) == null) return error.CatalogGenerationChanged;
}

/// The caller must supply a linearizable catalog view. Clones all key bounds
/// into the request arena; no borrowed metadata survives release of that view.
pub fn captureCover(a: A, snapshot: @import("../metadata/api.zig").AdminSnapshot, table_name: []const u8, table_id: u64) ![]const Range {
    const catalog = @import("table_catalog.zig");
    var plan = (try catalog.routePlanFromSnapshot(a, .{ .tables = snapshot.tables, .ranges = snapshot.ranges }, table_name, .all_ranges)) orelse return error.CatalogGenerationChanged;
    defer plan.deinit(a);
    if (plan.table_id != table_id) return error.CatalogGenerationChanged;
    const cover = try a.alloc(Range, plan.groups.len);
    for (plan.groups, cover) |group, *range| {
        const record = for (snapshot.ranges) |candidate| {
            if (candidate.table_id == table_id and candidate.group_id == group.group_id) break candidate;
        } else return error.CatalogGenerationChanged;
        range.* = .{ .group_id = group.group_id, .namespace = .{ .table_id = group.identity_namespace.table_id, .shard_id = group.identity_namespace.shard_id, .range_id = group.identity_namespace.range_id }, .start_key = try a.dupe(u8, record.start_key), .end_key = if (record.end_key) |end| try a.dupe(u8, end) else null };
    }
    stable_sort.sort(Range, cover, {}, struct {
        fn less(_: void, left: Range, right: Range) bool {
            return std.mem.lessThan(u8, left.start_key, right.start_key);
        }
    }.less);
    return cover;
}

test "external lake native split cover binds distinct physical generations for a shared document namespace" {
    const a = std.testing.allocator;
    const namespace: @FieldType(Range, "namespace") = .{ .table_id = 7, .shard_id = 1, .range_id = 1 };
    const logical: [64]u8 = @splat('a');
    const left: [64]u8 = @splat('b');
    const right: [64]u8 = @splat('c');
    const request: Request = .{ .visibility = .{ .lineage = @splat(17) }, .id = &logical, .table_id = 7, .expires_ms = 9999, .create = true, .recipe = .{ .schema_json = "{}", .read_schema_json = "{}", .indexes_json = "{}" }, .cover = &.{
        .{ .group_id = 11, .namespace = namespace, .start_key = "", .end_key = "m", .generation_id = &left },
        .{ .group_id = 12, .namespace = namespace, .start_key = "m", .end_key = null, .generation_id = &right },
    } };
    try request.validate(1);
    try std.testing.expectEqualStrings(&left, (try request.forGroup(11)).id);
    try std.testing.expectEqualStrings(&right, (try request.forGroup(12)).id);
    try std.testing.expectEqual(@as(usize, 0), (try request.forGroup(11)).cover.len);
    try std.testing.expectError(error.CatalogGenerationChanged, request.forGroup(13));
    const body = try std.json.Stringify.valueAlloc(a, .{ .query_request = .{ ._native_cut = request } }, .{});
    defer a.free(body);
    const rebound = (try local.api_table_read_source.bindNativeCutBodyAlloc(a, body, 12)).?;
    defer a.free(rebound);
    const parsed = try std.json.parseFromSlice(std.json.Value, a, rebound, .{});
    defer parsed.deinit();
    const bound = parsed.value.object.get("query_request").?.object.get("_native_cut").?;
    var decoded = try std.json.parseFromValue(Request, a, bound, .{});
    defer decoded.deinit();
    try decoded.value.validate(1);
    try std.testing.expectEqualStrings(&right, decoded.value.id);
    try std.testing.expect(decoded.value.visibility.?.contribute);
    var replay = request;
    replay.create = false;
    try std.testing.expect(!(try replay.forGroup(12)).visibility.?.contribute);

    // A physical lease can be valid on both sides of a commit without the
    // two leases ever describing the same logical statement.
    const tl = local.storage_statement_read_fence.timeline;
    const Capture = local.storage_db_native_query_cut_contract.Capture;
    const blank: local.storage_db_types.SearchResult = .{ .alloc = a, .hits = &.{}, .total_hits = 0 };
    var results = [_]local.storage_db_types.SearchResult{ blank, blank };
    try std.testing.expectError(error.CatalogGenerationChanged, validateCapture(a, request, &results));
    const lineage = request.visibility.?.lineage;
    results[0].retained_capture = .{
        .generation = try Capture.generationId(&right),
        .window = tl.Window.init(lineage, @splat(4), .{ .since = tl.Time.tick(3), .upper = tl.Time.tick(6) }, 8, 10),
    };
    results[1].retained_capture = .{
        .generation = try Capture.generationId(&left),
        .window = tl.Window.init(lineage, @splat(3), .{ .since = tl.Time.tick(1), .upper = tl.Time.tick(3) }, 11, 11),
    };
    try std.testing.expectError(error.CatalogGenerationChanged, validateCapture(a, request, &results));
    results[1].retained_capture.?.window = tl.Window.init(lineage, @splat(3), .{ .since = tl.Time.tick(1), .upper = tl.Time.tick(4) }, 12, 12);
    try validateCapture(a, request, &results);
    try std.testing.expectError(error.CatalogGenerationChanged, validateCapture(a, request, results[0..1]));
    results[1].retained_capture.?.window.lineage = @splat(99);
    try std.testing.expectError(error.CatalogGenerationChanged, validateCapture(a, request, &results));
    results[1] = results[0];
    try std.testing.expectError(error.CatalogGenerationChanged, validateCapture(a, request, &results));
    try validateCapture(a, replay, &.{});
}
