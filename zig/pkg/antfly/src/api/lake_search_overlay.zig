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

//! Query-owned accepted-WAL suffix. Stable keys resolve visibility before
//! native ranking and pagination; one composed corpus supplies global BM25.
const std = @import("std");
const local = @import("antfly_local_sources");
const ingestion = @import("../serverless/lake_ingestion.zig");
const search = local.storage_db_query_search_exec;
const mapper = local.storage_db_document_mapper;
const A = std.mem.Allocator;
const V = std.json.Value;
const Bitmap = local.encoding_roaring.RoaringBitmap;
pub const Overlay = struct {
    pending: ingestion.Pending,
    rows: @import("lake_wal_image.zig").Rows = .empty,
    key_filter: []const u8,
    physical: ?@import("lake_index_physical_set.zig").Set = null,
    pub fn valueDigest(value: anytype) [32]u8 {
        var buffer: [4096]u8 = undefined;
        var writer: std.Io.Writer.Hashing(std.crypto.hash.Blake3) = .init(&buffer);
        std.json.Stringify.value(value, .{}, &writer.writer) catch unreachable;
        writer.writer.flush() catch unreachable;
        var digest: [32]u8 = undefined;
        writer.hasher.final(&digest);
        return digest;
    }
    pub fn contentIdentity(self: *const Overlay) [32]u8 {
        if (self.pending.cut_identity) |digest| return digest;
        // Legacy descriptors and hand-built overlays have no immutable head.
        // Hash row images without allocating a second encoded suffix.
        var combined: [32]u8 = @splat(0);
        var rows = self.rows.iterator();
        while (rows.next()) |entry| {
            const digest = valueDigest(.{ entry.key_ptr.*, entry.value_ptr.* });
            for (&combined, digest) |*out, byte| out.* ^= byte;
        }
        return valueDigest(.{ self.pending, self.rows.count(), combined });
    }
    pub fn init(a: A, pending: ingestion.Pending) !Overlay {
        const normalized = try pending.materialized(a);
        var result: Overlay = .{ .pending = normalized, .key_filter = "" };
        var disjunction: std.ArrayList(V) = .empty;
        for (normalized.changes) |change| {
            var conjunction: std.ArrayList(V) = .empty;
            var identity: std.ArrayList(V) = .empty;
            for (pending.key_fields) |key| {
                const value = change.row.object.get(key) orelse return error.InvalidWal;
                try identity.append(a, value);
                const clause = try std.json.Stringify.valueAlloc(a, .{ .term = .{ .path = try std.fmt.allocPrint(a, "/{s}", .{key}), .value = value } }, .{});
                try conjunction.append(a, try std.json.parseFromSliceLeaky(V, a, clause, .{}));
            }
            const clause = try std.json.Stringify.valueAlloc(a, .{ .conjuncts = conjunction.items }, .{});
            try disjunction.append(a, try std.json.parseFromSliceLeaky(V, a, clause, .{}));
            if (change.op == .upsert) {
                const id = try ingestion.rowId(a, pending.key_fields, change.row);
                try result.rows.put(a, id, change.row);
            }
        }
        result.key_filter = try std.json.Stringify.valueAlloc(a, .{ .disjuncts = disjunction.items }, .{});
        if (result.pending.cut_identity == null) result.pending.cut_identity = result.contentIdentity();
        return result;
    }
    pub fn row(self: *const Overlay, key: []const u8) ?V {
        return self.rows.get(key);
    }
    /// Build the recent corpus once, independently of archive admission. Its
    /// immutable statistics are added to published base statistics, matching
    /// compose's existing BM25 contract (tombstones do not subtract statistics).
    pub fn recent(self: *const Overlay, a: A, name: []const u8, analysis: local.introducer.TextAnalysisConfig, schema: ?local.storage_schema.TableSchema, field: ?[]const u8, context: local.serverless_query_lake_read_context.Context) !search.PinnedTextSource {
        return self.recentBounded(a, name, analysis, schema, field, context, 64 * 1024 * 1024);
    }
    pub const RecentPartition = struct { prefix: u16, digest: [32]u8, first: usize, count: usize, run: *RecentRun };
    pub const RecentMetadata = struct { partitions: []const RecentPartition = &.{}, rebuilt_rows: usize = 0, reused_segments: usize = 0 };
    const RecentRun = struct {
        refs: std.atomic.Value(usize) = .init(1),
        budget: local.sql_memory_budget,
        locked: local.sql_parallel_scheduler.LockedAllocator = undefined,
        snapshot: ?*local.index.IndexSnapshot = null,
        fn retainedBytes(self: *RecentRun) usize {
            @import("antfly_platform").sync.lockYielding(&self.budget.mutex);
            defer self.budget.mutex.unlock();
            return self.budget.live;
        }
        fn release(self: *RecentRun) void {
            if (self.refs.fetchSub(1, .acq_rel) != 1) return;
            if (self.snapshot) |snapshot| snapshot.release();
            std.debug.assert(self.budget.live == 0);
            self.budget.backing.destroy(self);
        }
    };
    const RecentOwner = struct {
        a: A,
        budget: local.sql_memory_budget,
        locked: local.sql_parallel_scheduler.LockedAllocator = undefined,
        metadata_arena: std.heap.ArenaAllocator = undefined,
        metadata: RecentMetadata = .{},
        runs: std.ArrayList(*RecentRun) = .empty,
        fn release(raw: *anyopaque) void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            for (self.runs.items) |run| run.release();
            self.runs.deinit(self.locked.allocator());
            self.metadata_arena.deinit();
            std.debug.assert(self.budget.live == 0);
            self.a.destroy(self);
        }
    };
    fn recentBounded(self: *const Overlay, a: A, name: []const u8, analysis: local.introducer.TextAnalysisConfig, schema: ?local.storage_schema.TableSchema, field: ?[]const u8, context: local.serverless_query_lake_read_context.Context, limit: usize) !search.PinnedTextSource {
        const owner = try a.create(RecentOwner);
        owner.* = .{ .a = a, .budget = .{ .backing = a, .limit = limit } };
        owner.locked = .{ .backing = owner.budget.allocator() };
        owner.metadata_arena = .init(owner.locked.allocator());
        return self.buildRecent(owner, name, analysis, schema, field, context, null) catch |err| {
            const exhausted = owner.budget.isLocallyExhausted();
            RecentOwner.release(owner);
            if (err == error.OutOfMemory and exhausted) return error.LakeOverlayTooLarge;
            return err;
        };
    }
    fn buildRecent(self: *const Overlay, owner: *RecentOwner, name: []const u8, analysis: local.introducer.TextAnalysisConfig, schema: ?local.storage_schema.TableSchema, field: ?[]const u8, context: local.serverless_query_lake_read_context.Context, previous: ?search.PinnedTextSource) !search.PinnedTextSource {
        const a = owner.locked.allocator();
        var writer = try local.index.IndexWriter.init(a);
        defer writer.deinit();
        try self.appendPartitions(a, owner, &writer, previous, analysis, schema, field, context);
        return .{ .snapshot = writer.acquireSnapshot(), .name = name, .text_analysis = analysis, .runtime_schema = schema, .selected_field = field, .value_projection_scope = if (field) |path| .{ .only = path } else .all, .provider_metadata = &owner.metadata, .owner = owner, .release_owner = RecentOwner.release };
    }
    pub fn recentIncremental(self: *const Overlay, a: A, name: []const u8, analysis: local.introducer.TextAnalysisConfig, schema: ?local.storage_schema.TableSchema, field: ?[]const u8, context: local.serverless_query_lake_read_context.Context, previous: ?search.PinnedTextSource) !search.PinnedTextSource {
        const owner = try a.create(RecentOwner);
        owner.* = .{ .a = a, .budget = .{ .backing = a, .limit = 64 * 1024 * 1024 } };
        owner.locked = .{ .backing = owner.budget.allocator() };
        owner.metadata_arena = .init(owner.locked.allocator());
        // buildRecent releases its writer before this owner on failure.
        return self.buildRecent(owner, name, analysis, schema, field, context, previous) catch |err| {
            const exhausted = owner.budget.isLocallyExhausted();
            RecentOwner.release(owner);
            if (err == error.OutOfMemory and exhausted) return error.LakeOverlayTooLarge;
            return err;
        };
    }
    fn prefix(id: []const u8) u16 {
        const tail = if (std.mem.startsWith(u8, id, "wal1:")) id[5..] else id;
        return (@as(u16, if (tail.len != 0) tail[0] else 0) << 8) | (if (tail.len > 1) @as(u16, tail[1]) else 0);
    }
    pub const Partition = struct { prefix: u16, digest: [32]u8, ids: []const []const u8 };
    pub fn partitions(self: *const Overlay, a: A) ![]const Partition {
        var result: std.ArrayList(Partition) = .empty;
        if (self.rows.image) |image| {
            for (image.parts) |part| if (part) |held| if (held.ids.len != 0) {
                try result.append(a, .{ .prefix = prefix(held.ids[0]), .digest = held.fingerprint, .ids = held.ids });
            };
        } else {
            const ids = try a.alloc([]const u8, self.rows.count());
            var it = self.rows.keyIterator();
            for (ids) |*id| id.* = it.next().?.*;
            std.mem.sort([]const u8, ids, {}, struct {
                fn less(_: void, l: []const u8, r: []const u8) bool {
                    return std.mem.lessThan(u8, l, r);
                }
            }.less);
            var start: usize = 0;
            while (start < ids.len) {
                var end = start + 1;
                while (end < ids.len and prefix(ids[end]) == prefix(ids[start])) : (end += 1) {}
                var hash = std.crypto.hash.Blake3.init(.{});
                for (ids[start..end]) |id| hash.update(&valueDigest(.{ id, self.rows.get(id).? }));
                var fingerprint: [32]u8 = undefined;
                hash.final(&fingerprint);
                try result.append(a, .{ .prefix = prefix(ids[start]), .digest = fingerprint, .ids = ids[start..end] });
                start = end;
            }
        }
        return result.toOwnedSlice(a);
    }
    fn appendPartitions(self: *const Overlay, a: A, owner: *RecentOwner, writer: *local.index.IndexWriter, previous: ?search.PinnedTextSource, analysis: local.introducer.TextAnalysisConfig, schema: ?local.storage_schema.TableSchema, field: ?[]const u8, context: local.serverless_query_lake_read_context.Context) !void {
        var arena = std.heap.ArenaAllocator.init(a);
        defer arena.deinit();
        const scratch = arena.allocator();
        const prior: ?*const RecentMetadata = if (previous) |pin| if (pin.provider_metadata) |raw| @ptrCast(@alignCast(raw)) else null else null;
        var parts: std.ArrayList(RecentPartition) = .empty;
        var sources: std.ArrayList(local.index.IndexWriter.ImmutableSegment) = .empty;
        var retained_bytes: usize = 0;
        for (try self.partitions(scratch)) |partition_| {
            try context.ensureActive();
            const ids = partition_.ids;
            const p = partition_.prefix;
            const digest = partition_.digest;
            const matching: ?RecentPartition = if (prior != null) blk: {
                for (prior.?.partitions) |part| if (part.prefix == p and std.mem.eql(u8, &part.digest, &digest)) break :blk part;
                break :blk null;
            } else null;
            const first = sources.items.len;
            const run: *RecentRun = if (matching) |part| reused: {
                _ = part.run.refs.fetchAdd(1, .monotonic);
                owner.metadata.reused_segments += part.count;
                break :reused part.run;
            } else fresh: {
                const built = try owner.a.create(RecentRun);
                built.* = .{ .budget = .{ .backing = owner.a, .limit = 64 * 1024 * 1024 } };
                built.locked = .{ .backing = built.budget.allocator() };
                errdefer built.release();
                var subset: Overlay = .{ .pending = self.pending, .key_filter = "" };
                for (ids) |id| try subset.rows.put(scratch, id, self.rows.get(id).?);
                var build = try local.index.IndexWriter.init(built.locked.allocator());
                defer build.deinit();
                subset.appendRecent(built.locked.allocator(), &build, analysis, schema, field, context) catch |err| {
                    if (err == error.OutOfMemory and built.budget.isLocallyExhausted()) return error.LakeOverlayTooLarge;
                    return err;
                };
                built.snapshot = build.acquireSnapshot();
                owner.metadata.rebuilt_rows += ids.len;
                break :fresh built;
            };
            owner.runs.append(a, run) catch |err| {
                run.release();
                return err;
            };
            retained_bytes = std.math.add(usize, retained_bytes, run.retainedBytes()) catch return error.LakeOverlayTooLarge;
            if (retained_bytes > 64 * 1024 * 1024) return error.LakeOverlayTooLarge;
            const snapshot = run.snapshot.?;
            for (snapshot.segments, 0..) |_, ordinal| try sources.append(scratch, .{ .snapshot = snapshot, .ordinal = ordinal, .target_id = sources.items.len + 1 });
            try parts.append(scratch, .{ .prefix = p, .digest = digest, .first = first, .count = sources.items.len - first, .run = run });
        }
        owner.metadata.partitions = try owner.metadata_arena.allocator().dupe(RecentPartition, parts.items);
        try writer.shareImmutableSegments(sources.items);
    }
    fn appendRecent(self: *const Overlay, a: A, writer: *local.index.IndexWriter, analysis: local.introducer.TextAnalysisConfig, schema: ?local.storage_schema.TableSchema, field: ?[]const u8, context: local.serverless_query_lake_read_context.Context) !void {
        var arena = std.heap.ArenaAllocator.init(a);
        defer arena.deinit();
        const scratch = arena.allocator();
        var builder = mapper.TextProjectionBatchBuilder.initWithSelectedField(scratch, analysis, schema, null, field);
        const ids = try scratch.alloc([]const u8, self.rows.count());
        var iterator = self.rows.keyIterator();
        for (ids) |*id| id.* = iterator.next().?.*;
        std.mem.sort([]const u8, ids, {}, struct {
            fn less(_: void, l: []const u8, r: []const u8) bool {
                return std.mem.lessThan(u8, l, r);
            }
        }.less);
        for (ids) |id| {
            try context.ensureActive();
            try builder.appendSourceDoc(.{ .key = id, .root = self.rows.get(id).?, .stored_data = "", .typed_source = null });
        }
        try context.ensureActive();
        const encoded = try mapper.buildTextSegmentsFromProjectionBatch(a, builder.batch(), analysis, .{ .target_segment_bytes = 8 * 1024 * 1024, .target_build_memory_bytes = 32 * 1024 * 1024, .store_document_source = false });
        defer mapper.freeTextSegments(a, encoded);
        for (encoded) |bytes| {
            try context.ensureActive();
            try writer.addSegment(bytes);
        }
    }
    /// Transfers base only on success. Global frequencies come from immutable
    /// preparation, while exact per-segment bounds keep their original owner.
    pub fn window(base: search.PinnedTextSource, excluded: *const Bitmap, collection: @import("lake_index_native_text.zig").Collection, preparation: *const local.search_search.TextNavigationPlan, context: local.serverless_query_lake_read_context.Context) !search.PinnedTextSource {
        const a = base.snapshot.inventoryAllocator();
        var writer = try local.index.IndexWriter.init(a);
        defer writer.deinit();
        try shareMasked(a, &writer, base, excluded, context);
        const fields = try a.alloc(local.index.IndexWriter.CollectionField, collection.fields.len);
        defer a.free(fields);
        for (fields, collection.fields) |*out, field| out.* = .{ .name = field.name, .total_length = field.total_length };
        try writer.sealImmutableCollection(collection.documents, fields);
        const owner = try a.create(Owner);
        errdefer a.destroy(owner);
        owner.* = .{ .a = a, .base = base, .preparation = preparation, .context = context };
        // Range binders interpret the opaque capability using their own type.
        // Preserve the exact admitted base capability; the statistics owner is
        // a separate interface and must never replace the reader's context.
        const snapshot = if (base.snapshot.read_context_check) |check|
            try writer.acquireSnapshotWithReadCapability(.{ .ptr = base.snapshot.read_context.?, .check = check, .io = base.snapshot.read_context_io })
        else if (base.read_context) |read_context|
            try writer.acquireSnapshotWithReadContext(read_context)
        else
            try writer.acquireSnapshotWithReadCapability(.{ .ptr = owner, .check = Owner.check, .io = context.io });
        snapshot.text_statistics = .{ .ptr = owner, .check = Owner.check, .frequencies = Owner.frequencies, .summary = Owner.summary };
        return .{ .snapshot = snapshot, .logical_tie_rank = base.logical_tie_rank, .read_context = snapshot.read_context, .name = base.name, .text_analysis = base.text_analysis, .runtime_schema = base.runtime_schema, .selected_field = base.selected_field, .value_projection_scope = base.valueProjectionScope(), .provider_metadata = base.provider_metadata, .owner = owner, .release_owner = Owner.release };
    }
    fn shareMasked(a: A, writer: *local.index.IndexWriter, base: search.PinnedTextSource, excluded: *const Bitmap, context: local.serverless_query_lake_read_context.Context) !void {
        const sources = try a.alloc(local.index.IndexWriter.ImmutableSegment, base.snapshot.segments.len);
        defer a.free(sources);
        const masks = try a.alloc(Bitmap, sources.len);
        defer a.free(masks);
        var made: usize = 0;
        defer for (masks[0..made]) |*mask| mask.deinit();
        var offset: u32 = 0;
        var iterator = excluded.iterator();
        var next = iterator.next();
        for (sources, masks, base.snapshot.segments, 0..) |*source, *mask, segment, ordinal| {
            try context.ensureActive();
            source.* = .{ .snapshot = base.snapshot, .ordinal = ordinal, .target_id = ordinal + 1 };
            mask.* = Bitmap.init(a);
            made += 1;
            while (next) |doc| {
                if (doc >= @as(u64, offset) + segment.reader.doc_count) break;
                if (doc >= offset) try mask.add(doc - offset);
                next = iterator.next();
            }
            offset = try std.math.add(u32, offset, segment.reader.doc_count);
        }
        try writer.shareMaskedImmutableSegments(sources, masks);
    }
    /// Corpus owners and range capability outlive the composed facade.
    const Owner = struct {
        a: A,
        base: search.PinnedTextSource,
        recent: ?search.PinnedTextSource = null,
        preparation: ?*const local.search_search.TextNavigationPlan = null,
        context: local.serverless_query_lake_read_context.Context = .{},
        fn check(raw: *anyopaque) !void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            try self.context.ensureActive();
            try self.base.snapshot.checkScoringReadContext();
        }
        fn frequencies(raw: *anyopaque, _: A, field: []const u8, terms: []const []const u8, out: []u32) !void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            try self.context.ensureActive();
            try self.preparation.?.preparedFrequencies(field, terms, out);
        }
        fn summary(raw: *anyopaque, a: A, segment: usize, field: []const u8, term: []const u8, avg: f32, config: local.section_inverted.BM25Config) !local.index.IndexSnapshot.TextTermSummary {
            const self: *@This() = @ptrCast(@alignCast(raw));
            try self.context.ensureActive();
            if (self.base.snapshot.text_statistics) |provider| return provider.summary(provider.ptr, a, segment, field, term, avg, config);
            return .{ .frequency = self.base.snapshot.segments[segment].reader.doc_count, .tf_upper = std.math.inf(f32) };
        }
        fn release(raw: *anyopaque) void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            const a = self.a;
            var base = self.base;
            var held_recent = self.recent;
            a.destroy(self);
            base.deinit();
            if (held_recent) |*pin| pin.deinit();
        }
    };
    /// The input pin transfers only on success. Tombstones have private shared
    /// cells, so archive readers cannot see another query's pending deletes.
    pub fn compose(self: *const Overlay, base: search.PinnedTextSource, excluded: *const Bitmap, context: local.serverless_query_lake_read_context.Context) !search.PinnedTextSource {
        var recent_pin = try self.recent(std.heap.page_allocator, base.name, base.text_analysis, base.runtime_schema, base.selected_field, context);
        defer recent_pin.deinit();
        recent_pin = try recent_pin.share(std.heap.page_allocator);
        return composeRecent(base, excluded, recent_pin, context);
    }
    pub fn composeRecent(base: search.PinnedTextSource, excluded: *const Bitmap, recent_pin: search.PinnedTextSource, context: local.serverless_query_lake_read_context.Context) !search.PinnedTextSource {
        const a = base.snapshot.inventoryAllocator();
        var writer = try local.index.IndexWriter.init(a);
        defer writer.deinit();
        try shareMasked(a, &writer, base, excluded, context);
        const sources = try a.alloc(local.index.IndexWriter.ImmutableSegment, recent_pin.snapshot.segments.len);
        defer a.free(sources);
        for (sources, 0..) |*source, ordinal| source.* = .{ .snapshot = recent_pin.snapshot, .ordinal = ordinal, .target_id = base.snapshot.segments.len + ordinal + 1 };
        try writer.shareImmutableSegments(sources);
        const owner = try a.create(Owner);
        errdefer a.destroy(owner);
        var held = try recent_pin.clone();
        errdefer held.deinit();
        owner.* = .{ .a = a, .base = base, .recent = held };
        const snapshot = if (base.snapshot.read_context_check) |check|
            try writer.acquireSnapshotWithReadCapability(.{ .ptr = base.snapshot.read_context.?, .check = check, .io = base.snapshot.read_context_io })
        else if (base.read_context) |read_context|
            try writer.acquireSnapshotWithReadContext(read_context)
        else
            writer.acquireSnapshot();
        return .{ .snapshot = snapshot, .logical_tie_rank = base.logical_tie_rank, .read_context = base.read_context, .name = base.name, .text_analysis = base.text_analysis, .runtime_schema = base.runtime_schema, .selected_field = base.selected_field, .value_projection_scope = base.valueProjectionScope().intersect(recent_pin.valueProjectionScope()), .owner = owner, .release_owner = Owner.release };
    }
};
/// Coverage is an attribute of each snapshot, not the current table watermark.
/// Pre-native snapshots have no WAL changes. Older native snapshots missing the
/// proof fail closed instead of silently double-applying an accepted prefix.
/// Bind a WAL image to the archive selected for this statement. Neither
/// the newest metadata snapshot nor a high enough receipt proves adjacency.
pub fn requireFrontier(coverage: u64, pending: ingestion.Pending, published_only: bool) !void {
    if (published_only) {
        // Earlier published-only cursors omitted the redundant base.
        if (pending.lsn != coverage or (pending.base_lsn != 0 and pending.base_lsn != coverage) or pending.count() != 0)
            return error.CatalogGenerationChanged;
    } else if (pending.base_lsn != coverage or pending.lsn < coverage or (pending.lsn == coverage and pending.count() != 0)) {
        return error.CatalogGenerationChanged;
    }
}

test "external lake global frontier binds WAL to the selected archive during replacement" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const root = try std.json.parseFromSliceLeaky(V, arena.allocator(),
        \\{"current-snapshot-id":22,"snapshots":[{"snapshot-id":21,"summary":{"antfly.wal.coverage":"4"}},{"snapshot-id":22,"summary":{"antfly.wal.coverage":"7"}}]}
    , .{});
    const selected = try snapshotCoverage(root, "21");
    const replacement = try snapshotCoverage(root, "22");
    var pending: ingestion.Pending = .{ .base_lsn = 4, .lsn = 9, .key_fields = &.{"id"} };
    try requireFrontier(selected, pending, false);
    try std.testing.expectError(error.CatalogGenerationChanged, requireFrontier(replacement, pending, false));
    pending.base_lsn = 7;
    try std.testing.expectError(error.CatalogGenerationChanged, requireFrontier(selected, pending, false));
    pending.lsn = 6;
    try std.testing.expectError(error.CatalogGenerationChanged, requireFrontier(replacement, pending, false));
    pending.lsn = 7;
    try requireFrontier(replacement, pending, true);
    pending.base_lsn = 0;
    try requireFrontier(replacement, pending, true);
    try std.testing.expectError(error.CatalogGenerationChanged, requireFrontier(replacement, pending, false));
    pending.base_lsn = 7;
    pending.changes = &.{.{ .op = .upsert, .row = root }};
    try std.testing.expectError(error.CatalogGenerationChanged, requireFrontier(replacement, pending, true));
    try std.testing.expectError(error.CatalogGenerationChanged, requireFrontier(replacement, pending, false));
}

pub fn snapshotCoverage(metadata: V, snapshot_id: []const u8) !u64 {
    const catalog = local.serverless_external_source_mod.lake_catalog;
    if (try emptySnapshot(metadata, snapshot_id)) return 0;
    const id = try std.fmt.parseInt(i64, snapshot_id, 10);
    for ((try catalog.metadata.get(metadata, "snapshots")).array.items) |snapshot| {
        if (try catalog.metadata.int(try catalog.metadata.get(snapshot, "snapshot-id")) != id) continue;
        const summary = (try catalog.metadata.get(snapshot, "summary")).object;
        if (summary.get("antfly.wal.coverage")) |value| return std.fmt.parseInt(u64, try catalog.metadata.str(value), 10);
        if (!summary.contains("antfly.batch-id") and !summary.contains("antfly.compaction")) return 0;
        if (try catalog.metadata.int(try catalog.metadata.get(metadata, "current-snapshot-id")) == id) {
            const value = (try catalog.metadata.get(metadata, "properties")).object.get("antfly.wal.coverage") orelse return error.LakeOverlayCoverageUnavailable;
            return std.fmt.parseInt(u64, try catalog.metadata.str(value), 10);
        }
        return error.LakeOverlayCoverageUnavailable;
    }
    return error.ExternalLakeSnapshotMismatch;
}

/// Pending rows reconstruct only native transitions. An unpublished external
/// commit must rebuild its archive index before this overlay can serve it.
pub fn requireNativeAncestry(metadata: V, base_id: []const u8) !void {
    const m = local.serverless_external_source_mod.lake_catalog.metadata;
    if (try emptySnapshot(metadata, base_id)) {
        if ((try m.get(metadata, "snapshots")).array.items.len == 0) return;
        return error.LakeOverlayCoverageUnavailable;
    }
    const base = try std.fmt.parseInt(i64, base_id, 10);
    var current = try m.int(try m.get(metadata, "current-snapshot-id"));
    const snapshots = (try m.get(metadata, "snapshots")).array.items;
    for (0..snapshots.len + 1) |_| {
        if (current == base) return;
        var found = false;
        for (snapshots) |snapshot| {
            if (try m.int(try m.get(snapshot, "snapshot-id")) != current) continue;
            const summary = (try m.get(snapshot, "summary")).object;
            if (!summary.contains("antfly.wal.coverage") or (!summary.contains("antfly.batch-id") and !summary.contains("antfly.compaction"))) return error.LakeOverlayCoverageUnavailable;
            current = try m.int(snapshot.object.get("parent-snapshot-id") orelse return error.LakeOverlayCoverageUnavailable);
            found = true;
            break;
        }
        if (!found) break;
    }
    return error.LakeOverlayCoverageUnavailable;
}

test "external lake vacuum keeps accepted overlay ancestry across snapshot expiry" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var root = try std.json.parseFromSliceLeaky(V, a,
        \\{"current-snapshot-id":3,"snapshots":[{"snapshot-id":1,"summary":{"antfly.wal.coverage":"1","antfly.batch-id":"one"}},{"snapshot-id":9},{"snapshot-id":2,"parent-snapshot-id":1,"summary":{"antfly.wal.coverage":"2","antfly.batch-id":"two"}},{"snapshot-id":3,"parent-snapshot-id":2,"summary":{"antfly.wal.coverage":"3","antfly.batch-id":"three"}}]}
    , .{});
    try std.testing.expectEqual(@as(u64, 1), try snapshotCoverage(root, "1"));
    try requireNativeAncestry(root, "1");
    var before = try std.json.parseFromSliceLeaky(V, a, try std.json.Stringify.valueAlloc(a, root, .{}), .{});
    var base_only = std.json.Array.init(a);
    for ((try local.serverless_external_source_mod.lake_catalog.metadata.get(before, "snapshots")).array.items) |snapshot| {
        const id = try local.serverless_external_source_mod.lake_catalog.metadata.int(try local.serverless_external_source_mod.lake_catalog.metadata.get(snapshot, "snapshot-id"));
        if (id == 1 or id == 3) try base_only.append(snapshot);
    }
    try before.object.put(a, "snapshots", .{ .array = base_only });
    try std.testing.expectEqual(@as(u64, 1), try snapshotCoverage(before, "1"));
    try std.testing.expectError(error.LakeOverlayCoverageUnavailable, requireNativeAncestry(before, "1"));
    const protected = try @import("../serverless/lake_vacuum.zig").protectOverlayAncestry(a, root, &.{"1"});
    var retained = std.json.Array.init(a);
    // Model expiration of old snapshots, retaining the current main ref and
    // the maintenance API's protected set. Snapshot 9 is an unrelated branch.
    for ((try local.serverless_external_source_mod.lake_catalog.metadata.get(root, "snapshots")).array.items) |snapshot| {
        const id = try local.serverless_external_source_mod.lake_catalog.metadata.int(try local.serverless_external_source_mod.lake_catalog.metadata.get(snapshot, "snapshot-id"));
        const text = try std.fmt.allocPrint(a, "{d}", .{id});
        const keep = id == 3 or for (protected) |value| {
            if (std.mem.eql(u8, value, text)) break true;
        } else false;
        if (keep) try retained.append(snapshot);
    }
    try root.object.put(a, "snapshots", .{ .array = retained });
    try requireNativeAncestry(root, "1");
    try std.testing.expectEqual(@as(usize, 3), retained.items.len);
}

test "external lake overlays reject unpublished external ancestry and cycles" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const root = try std.json.parseFromSliceLeaky(V, a,
        \\{"current-snapshot-id":3,"snapshots":[{"snapshot-id":3,"parent-snapshot-id":2,"summary":{"antfly.wal.coverage":"2","antfly.compaction":"c"}},{"snapshot-id":2,"parent-snapshot-id":1,"summary":{"antfly.wal.coverage":"1","antfly.batch-id":"b"}},{"snapshot-id":1,"summary":{"operation":"append"}}]}
    , .{});
    try requireNativeAncestry(root, "1");
    try std.testing.expectEqual(@as(u64, 2), try snapshotCoverage(root, "3"));
    try std.testing.expectEqual(@as(u64, 0), try snapshotCoverage(root, "1"));
    try std.testing.expectError(error.LakeOverlayCoverageUnavailable, requireNativeAncestry(root, "0"));
    var changed = root;
    var summary = changed.object.get("snapshots").?.array.items[1].object.get("summary").?;
    _ = summary.object.swapRemove("antfly.wal.coverage");
    try changed.object.get("snapshots").?.array.items[1].object.put(a, "summary", summary);
    try std.testing.expectError(error.LakeOverlayCoverageUnavailable, requireNativeAncestry(changed, "1"));
}

fn emptySnapshot(metadata: V, id: []const u8) !bool {
    if (!std.mem.startsWith(u8, id, "empty:")) return false;
    const m = local.serverless_external_source_mod.lake_catalog.metadata;
    const uuid = try m.str(try m.get(metadata, "table-uuid"));
    const identity = id["empty:".len..];
    if (identity.len != uuid.len + 1 + 64 or !std.mem.startsWith(u8, identity, uuid) or identity[uuid.len] != ':') return error.ExternalLakeSnapshotMismatch;
    return true;
}

test "external lake overlay recognizes the synthetic empty baseline without assuming ancestry" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const root = try std.json.parseFromSliceLeaky(V, a, "{\"table-uuid\":\"table-1\",\"current-snapshot-id\":null,\"snapshots\":[]}", .{});
    const id = "empty:table-1:" ++ "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
    try std.testing.expectEqual(@as(u64, 0), try snapshotCoverage(root, id));
    try requireNativeAncestry(root, id);
    try std.testing.expectError(error.ExternalLakeSnapshotMismatch, snapshotCoverage(root, "empty:other-1:" ++ "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"));
}

test "external lake bounded WAL windows preserve composed BM25 and private masks" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const sa = arena.allocator();
    var archive: Overlay = .{ .pending = undefined, .key_filter = "" };
    var writer = try local.index.IndexWriter.init(a);
    defer writer.deinit();
    // Independent source segments exercise per-window document ordinals.
    for (0..67) |i| {
        const id = try std.fmt.allocPrint(sa, "base-{d:0>3}", .{i});
        const row = try std.json.parseFromSliceLeaky(V, sa, if (i % 3 == 0) "{\"body\":\"common rare rare\"}" else "{\"body\":\"common\"}", .{});
        archive.rows.clearRetainingCapacity();
        try archive.rows.put(sa, id, row);
        try archive.appendRecent(a, &writer, .{}, null, "body", .{});
    }
    var changes: Overlay = .{ .pending = undefined, .key_filter = "" };
    try changes.rows.put(sa, "wal1:new", try std.json.parseFromSliceLeaky(V, sa, "{\"body\":\"common recent recent recent\"}", .{}));
    try changes.rows.put(sa, "wal1:replacement", try std.json.parseFromSliceLeaky(V, sa, "{\"body\":\"common rare\"}", .{}));
    var base = try (search.PinnedTextSource{ .snapshot = writer.acquireSnapshot(), .name = "text", .text_analysis = .{}, .runtime_schema = null, .selected_field = "body" }).share(a);
    defer base.deinit();
    var excluded = Bitmap.init(a);
    defer excluded.deinit();
    try excluded.add(0);
    try excluded.add(65);
    var reference = try changes.compose(try base.clone(), &excluded, .{});
    defer reference.deinit();
    try std.testing.expect(!reference.valueProjectionScope().permits("body"));
    const Stats = struct {
        fn average(raw: *anyopaque, field: []const u8) f32 {
            const snapshot: *local.index.IndexSnapshot = @ptrCast(@alignCast(raw));
            return snapshot.textAvgDocLen(field);
        }
        fn frequencies(raw: *anyopaque, alloc: A, field: []const u8, terms: []const []const u8, output: []u32) !void {
            const snapshot: *local.index.IndexSnapshot = @ptrCast(@alignCast(raw));
            try snapshot.termDocFreqs(alloc, field, terms, output);
        }
    };
    var collection_fields: std.ArrayList(@import("lake_index_native_text.zig").Collection.Field) = .empty;
    var totals = reference.snapshot.global_total_field_len.iterator();
    while (totals.next()) |field| try collection_fields.append(sa, .{ .name = field.key_ptr.*, .total_length = field.value_ptr.* });
    const collection: @import("lake_index_native_text.zig").Collection = .{ .documents = reference.snapshot.scoringDocCount(), .fields = collection_fields.items };
    try std.testing.expectError(error.LakeOverlayTooLarge, changes.recentBounded(a, "text", .{}, null, "body", .{}, 1024));
    var recent_pin = try (try changes.recent(a, "text", .{}, null, "body", .{})).share(a);
    defer recent_pin.deinit();
    const queries = [_]local.search_search.SearchQuery{
        .{ .term = .{ .field = "body", .term = "common" } },
        .{ .match = .{ .field = "body", .text = "rare recent" } },
        .{ .phrase = .{ .field = "body", .text = "rare rare" } },
        .{ .bool_query = .{ .must = &.{.{ .term = .{ .field = "body", .term = "common", .boost = 2 } }}, .should = &.{.{ .term = .{ .field = "body", .term = "rare", .boost = 3 } }} } },
    };
    for (queries) |query| {
        const prepared = (try local.search_search.TextNavigationPlan.prepare(a, query, .{ .ptr = reference.snapshot, .count = collection.documents, .average = Stats.average, .frequencies = Stats.frequencies }, .{})).?;
        defer prepared.deinit();
        var expected = try local.search_search.execute(a, reference.snapshot, .{ .query = query, .k = 100, .include_stored = false });
        defer expected.deinit();
        var seen: usize = 0;
        for (0..68) |window_index| {
            var pin: search.PinnedTextSource = undefined;
            var mask = Bitmap.init(a);
            defer mask.deinit();
            if (window_index == 67) {
                pin = try recent_pin.clone();
            } else {
                var window_writer = try local.index.IndexWriter.init(a);
                defer window_writer.deinit();
                try window_writer.shareImmutableSegments(&.{.{ .snapshot = base.snapshot, .ordinal = window_index, .target_id = 1 }});
                pin = .{ .snapshot = window_writer.acquireSnapshot(), .name = "text", .text_analysis = .{}, .runtime_schema = null, .selected_field = "body" };
                if (excluded.contains(@intCast(window_index))) try mask.add(0);
            }
            const window = Overlay.window(pin, &mask, collection, prepared, .{}) catch |err| {
                pin.deinit();
                return err;
            };
            var owned = window;
            defer owned.deinit();
            try std.testing.expectEqual(window_index == 67, window.valueProjectionScope().permits("body"));
            try std.testing.expect(!window.valueProjectionScope().permits("other"));
            try std.testing.expectEqual(collection.documents, window.snapshot.scoringDocCount());
            var result = try local.search_search.execute(a, window.snapshot, .{ .query = query, .k = 100, .include_stored = false, .text_navigation_plan = prepared });
            defer result.deinit();
            for (result.hits) |hit| {
                const offset: u32 = if (window_index == 67) 67 else @intCast(window_index);
                const original = offset + hit.doc_id;
                const matched = for (expected.hits) |candidate| {
                    if (candidate.doc_id == original) break candidate;
                } else return error.UnexpectedWindowMatch;
                try std.testing.expectEqual(matched.score, hit.score);
                seen += 1;
            }
        }
        try std.testing.expectEqual(expected.hits.len, seen);
    }
    // Another query retains the unmasked archive generation.
    try std.testing.expectEqual(@as(u32, 67), base.snapshot.liveDocCount());
}

test "external lake masked overlays retain physical allocation ownership and query cancellation" {
    const a = std.testing.allocator;
    var writer = try local.index.IndexWriter.init(a);
    var writer_open = true;
    defer if (writer_open) writer.deinit();
    var segment = local.segment.SegmentWriter.init(a);
    defer segment.deinit();
    try segment.addStoredDoc("one", "{}");
    try segment.addStoredDoc("two", "{}");
    const bytes = try segment.build();
    defer a.free(bytes);
    try writer.addSegment(bytes);
    const Control = struct {
        cancelled: bool = false,
        checks: usize = 0,
        fn check(raw: *anyopaque) !void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.checks += 1;
            if (self.cancelled) return error.Canceled;
        }
    };
    var control: Control = .{};
    const facade = try writer.acquireSnapshotWithReadCapability(.{ .ptr = &control, .check = Control.check });
    var base: search.PinnedTextSource = .{ .snapshot = facade, .read_context = &control, .name = "text", .text_analysis = .{}, .runtime_schema = null };
    var transferred = false;
    defer if (!transferred) base.deinit();
    try std.testing.expect(facade.alloc.ptr != a.ptr or facade.alloc.vtable != a.vtable);
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const overlay = try Overlay.init(arena.allocator(), .{ .lsn = 1, .key_fields = &.{"id"}, .changes = &.{} });
    var mask = Bitmap.init(a);
    defer mask.deinit();
    try mask.add(1);
    var joined = try overlay.compose(base, &mask, .{});
    transferred = true;
    defer joined.deinit();
    try std.testing.expect(joined.snapshot.read_context_check != null);
    try std.testing.expectEqual(@as(u32, 1), joined.snapshot.segments[0].shared.deleted_count.load(.acquire));
    try std.testing.expectEqual(@as(u32, 0), base.snapshot.segments[0].shared.deleted_count.load(.acquire));
    writer.deinit();
    writer_open = false;
    try joined.snapshot.checkScoringReadContext();
    try std.testing.expect(control.checks > 0);
    control.cancelled = true;
    try std.testing.expectError(error.Canceled, joined.snapshot.checkScoringReadContext());
}

test "external lake bounded WAL windows retain the range reader capability type" {
    const a = std.testing.allocator;
    var segment = local.segment.SegmentWriter.init(a);
    defer segment.deinit();
    try segment.addStoredDoc("one", "{}");
    const bytes = try segment.build();
    defer a.free(bytes);
    const Control = struct {
        binds: usize = 0,
        cancelled: bool = false,
        fn check(raw: *anyopaque) !void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            if (self.cancelled) return error.Canceled;
        }
    };
    const Source = struct {
        bytes: []const u8,
        expected: *Control,
        fn read(raw: *anyopaque, offset: u64, output: []u8) !void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            @memcpy(output, self.bytes[@intCast(offset)..][0..output.len]);
        }
        fn close(_: *anyopaque) void {}
        fn bind(raw: *anyopaque, _: A, context: *anyopaque) !local.index.SegmentSource {
            const self: *@This() = @ptrCast(@alignCast(raw));
            if (context != @as(*anyopaque, @ptrCast(self.expected))) return error.InvalidReadCapabilityType;
            try Control.check(context);
            self.expected.binds += 1;
            return .{ .ranges = .{ .ptr = self, .length = self.bytes.len, .read_into = read, .close = close } };
        }
    };
    var control: Control = .{};
    var source: Source = .{ .bytes = bytes, .expected = &control };
    var writer = try local.index.IndexWriter.init(a);
    defer writer.deinit();
    var replacements = [_]local.index.ReplacementSegmentData{.{ .id = 1, .data = .fromNative(.{ .ranges = .{ .ptr = &source, .length = bytes.len, .read_into = Source.read, .close = Source.close, .bind_read_context = Source.bind } }) }};
    try writer.replaceSegmentsManyData(&.{}, &replacements);
    var base: search.PinnedTextSource = .{ .snapshot = try writer.acquireSnapshotWithReadCapability(.{ .ptr = &control, .check = Control.check }), .read_context = &control, .name = "text", .text_analysis = .{}, .runtime_schema = null };
    var transferred = false;
    defer if (!transferred) base.deinit();
    const Stats = struct {
        fn average(_: *anyopaque, _: []const u8) f32 {
            return 1;
        }
        fn frequencies(_: *anyopaque, _: A, _: []const u8, _: []const []const u8, out: []u32) !void {
            @memset(out, 0);
        }
    };
    const prepared = (try local.search_search.TextNavigationPlan.prepare(a, .match_all, .{ .ptr = &control, .count = 1, .average = Stats.average, .frequencies = Stats.frequencies }, .{})).?;
    defer prepared.deinit();
    var mask = Bitmap.init(a);
    defer mask.deinit();
    var window = try Overlay.window(base, &mask, .{ .documents = 1, .fields = &.{} }, prepared, .{});
    transferred = true;
    defer window.deinit();
    var lease = try window.snapshot.leaseSegment(0);
    defer lease.deinit();
    try std.testing.expectEqual(@as(usize, 1), control.binds);
    const id = (try window.snapshot.storedIdScoped(a, 0)).?;
    defer a.free(id);
    try std.testing.expectEqualStrings("one", id);
    control.cancelled = true;
    try std.testing.expectError(error.Canceled, window.snapshot.checkScoringReadContext());
}
