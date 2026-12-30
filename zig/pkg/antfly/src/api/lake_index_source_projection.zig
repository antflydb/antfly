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

//! A text snapshot may cover part, never implicitly all, of a source row.
//! Keep ordinary fields on the shared Parquet path and bind stored values to
//! both the authenticated field coverage and the query's native row identity.
const std = @import("std");
const stable_sort = @import("antfly_local_sources").common_stable_sort;
const local = @import("antfly_local_sources");
const A = std.mem.Allocator;
pub const Plan = struct { parquet: []const []const u8, sidecar: []const []const u8 };
pub fn plan(a: A, wanted: []const []const u8, available: []const []const u8) !Plan {
    var coverage: std.StringHashMapUnmanaged(void) = .empty;
    defer coverage.deinit(a);
    for (available) |field| try coverage.put(a, field, {});
    var parquet: std.ArrayList([]const u8) = .empty;
    errdefer parquet.deinit(a);
    var sidecar: std.ArrayList([]const u8) = .empty;
    errdefer sidecar.deinit(a);
    for (wanted) |field| {
        const covered = coverage.contains(field);
        if (covered) try sidecar.append(a, field) else try parquet.append(a, field);
    }
    const source_fields = try parquet.toOwnedSlice(a);
    errdefer a.free(source_fields);
    return .{ .parquet = source_fields, .sidecar = try sidecar.toOwnedSlice(a) };
}
pub fn appendStored(a: A, snapshot: *const local.index.IndexSnapshot, doc: u32, expected_key: []const u8, fields: []const []const u8, target: *std.json.Value) !void {
    const stored = (try snapshot.storedDocDecompressed(a, doc)) orelse return error.InvalidNativeLakeTextCorpus;
    defer a.free(stored.data);
    try appendStoredValue(a, stored.id, stored.data, expected_key, fields, target);
}

/// One scope per result batch, not per hit or server. Reuses decompression for
/// nearby/interleaved ranked hits without retaining unbounded decoded bodies.
pub const Hydrator = struct {
    const Cursor = @import("antfly_local_sources").section_source_column.Cursor;
    const Column = struct { reader: *const local.segment.SegmentReader, name: []u8, cursor: Cursor, used: u64 };
    blocks: local.index.IndexSnapshot.StoredDocBlockCache,
    columns: [4]?Column = @splat(null),
    tick: u64 = 0,
    column_values: usize = 0,
    column_opens: usize = 0,
    retired_decodes: usize = 0,
    pub fn decodeCount(self: *const Hydrator) usize {
        var count = self.retired_decodes;
        for (self.columns) |column_| if (column_) |value| {
            count += value.cursor.decode_count;
        };
        return count;
    }

    pub fn init(a: A) Hydrator {
        return .{ .blocks = .init(a, 1024 * 1024) };
    }

    pub fn deinit(self: *Hydrator) void {
        for (&self.columns) |*slot| if (slot.*) |*value| {
            value.cursor.deinit();
            self.blocks.allocator.free(value.name);
        };
        self.blocks.deinit();
        self.* = undefined;
    }

    fn column(self: *Hydrator, reader: *const local.segment.SegmentReader, name: []const u8) !?*Cursor {
        self.tick +|= 1;
        var oldest: usize = 0;
        for (&self.columns, 0..) |*slot, i| {
            if (slot.*) |*value| {
                if (value.reader == reader and std.mem.eql(u8, value.name, name)) {
                    value.used = self.tick;
                    return &value.cursor;
                }
                if (self.columns[oldest] != null and value.used < self.columns[oldest].?.used) oldest = i;
            } else oldest = i;
        }
        const a = self.blocks.allocator;
        var scoped = (try reader.storedColumnScoped(a, name)) orelse return null;
        errdefer scoped.deinit();
        const owned = try a.dupe(u8, name);
        if (self.columns[oldest]) |*previous| {
            self.retired_decodes += previous.cursor.decode_count;
            previous.cursor.deinit();
            a.free(previous.name);
        }
        self.column_opens += 1;
        self.columns[oldest] = .{ .reader = reader, .name = owned, .cursor = Cursor.init(scoped), .used = self.tick };
        return &self.columns[oldest].?.cursor;
    }
    pub const batch_limit = 64;
    /// Borrowed result-row capability; metadata scales with returned hits, never
    /// the archive. Field-major traversal keeps four cursors across all tiles.
    pub const Input = struct {
        ptr: *anyopaque,
        len: usize,
        document: *const fn (*anyopaque, usize) u32,
        key: *const fn (*anyopaque, A, usize) anyerror![]const u8,
        checkpoint: ?*const fn (*anyopaque) anyerror!void = null,
        fn checkToken(raw: *const anyopaque) !void {
            try @as(*const Input, @ptrCast(@alignCast(raw))).check();
        }
        fn check(self: Input) !void {
            if (self.checkpoint) |call| try call(self.ptr);
        }
    };
    pub fn appendBatch(self: *Hydrator, a: A, snapshot: *const local.index.IndexSnapshot, docs: []const u32, expected_keys: []const []const u8, fields: []const []const u8, targets: []?std.json.Value) !void {
        if (docs.len > batch_limit or docs.len != expected_keys.len) return error.InvalidNativeLakeTextCorpus;
        const Rows = struct {
            docs: []const u32,
            keys: []const []const u8,
            fn doc(raw: *anyopaque, i: usize) u32 {
                return @as(*@This(), @ptrCast(@alignCast(raw))).docs[i];
            }
            fn key(raw: *anyopaque, _: A, i: usize) ![]const u8 {
                return @as(*@This(), @ptrCast(@alignCast(raw))).keys[i];
            }
        };
        var rows: Rows = .{ .docs = docs, .keys = expected_keys };
        return self.appendRows(a, snapshot, .{ .ptr = &rows, .len = docs.len, .document = Rows.doc, .key = Rows.key }, fields, targets);
    }
    pub fn appendRows(self: *Hydrator, a: A, snapshot: *const local.index.IndexSnapshot, input: Input, fields: []const []const u8, targets: []?std.json.Value) !void {
        if (input.len != targets.len) return error.InvalidNativeLakeTextCorpus;
        const Output = struct {
            allocator: A,
            targets: []?std.json.Value,
            fn accept(raw: *anyopaque, _: A, i: usize, field: []const u8, value: std.json.Value) !void {
                const output: *@This() = @ptrCast(@alignCast(raw));
                const target = &output.targets[i].?;
                if (target.object.contains(field)) return error.InvalidNativeLakeTextCorpus;
                const key = try output.allocator.dupe(u8, field);
                errdefer output.allocator.free(key);
                var owned = try local.storage_db_types.cloneJsonValue(output.allocator, value);
                errdefer local.storage_db_types.deinitJsonValue(output.allocator, &owned);
                try target.object.put(output.allocator, key, owned);
            }
        };
        for (targets) |target| if (target == null or target.? != .object) return error.InvalidNativeLakeTextCorpus;
        var output: Output = .{ .allocator = a, .targets = targets };
        return self.visitRows(a, snapshot, input, fields, .{ .ptr = &output, .accept = Output.accept });
    }
    /// Each value and its scratch allocator are borrowed for one callback.
    /// Consumers retain only their output, never a batch of hidden source.
    pub const Visitor = struct {
        ptr: *anyopaque,
        accept: *const fn (*anyopaque, A, usize, []const u8, std.json.Value) anyerror!void,
        text: ?*const fn (*anyopaque, A, usize, []const u8, local.section_source_column.Text) anyerror!bool = null,
        retain: ?*const fn (*anyopaque, local.storage_rowsource_types.ColumnOwner) anyerror!void = null,
        decode_allocator: ?A = null,
        fn stored(self: Visitor, a: A, i: usize, data: []const u8, fields: []const []const u8) !void {
            const parsed = try std.json.parseFromSliceLeaky(std.json.Value, self.decode_allocator orelse a, data, .{ .allocate = .alloc_always });
            if (parsed != .object) return error.InvalidNativeLakeTextCorpus;
            for (fields) |field| try self.accept(self.ptr, a, i, field, local.api_json_helpers.extractJsonPathValue(parsed, field) orelse return error.InvalidNativeLakeTextCorpus);
        }
    };
    fn prefetchTile(self: *Hydrator, snapshot: *const local.index.IndexSnapshot, fields: []const []const u8, docs: []const u32) !void {
        var planned: usize = 0;
        var remaining_columns = self.columns.len;
        while (planned < docs.len) {
            const resolved = snapshot.resolveDocId(docs[planned]) orelse return error.InvalidNativeLakeTextCorpus;
            const segment = try snapshot.readSegment(resolved.seg_idx);
            const base = docs[planned] - resolved.local_id;
            const end = base + segment.reader.doc_count;
            var next = planned + 1;
            while (next < docs.len and docs[next] < end) : (next += 1) {}
            const physical = segment.reader.encoded().source();
            if (physical == .ranges and physical.ranges.prefetch != null) {
                for (fields[0..@min(fields.len, remaining_columns)]) |field| {
                    remaining_columns -= 1;
                    var cursor = try self.column(segment.reader.encoded(), field);
                    if (cursor == null) if (std.mem.indexOfScalar(u8, field, '.')) |dot| {
                        cursor = try self.column(segment.reader.encoded(), field[0..dot]);
                    };
                    if (cursor) |value| _ = value.prefetchSelected(docs[planned..next], base, end);
                }
                try segment.reader.encoded().prefetchStoredIdentities(docs[planned..next], base, end);
            }
            planned = next;
        }
    }
    pub fn visitRows(self: *Hydrator, a: A, snapshot: *const local.index.IndexSnapshot, input: Input, fields: []const []const u8, visitor: Visitor) !void {
        var scratch = std.heap.ArenaAllocator.init(a);
        defer scratch.deinit();
        const Entry = struct { doc: u32, position: usize };
        const legacy = try scratch.allocator().alloc(bool, input.len);
        @memset(legacy, false);
        const permutation = try scratch.allocator().alloc(Entry, input.len);
        var row = std.heap.ArenaAllocator.init(a);
        defer row.deinit();
        for (permutation, 0..) |*entry, i| entry.* = .{ .doc = input.document(input.ptr, i), .position = i };
        stable_sort.sort(Entry, permutation, {}, struct {
            fn less(_: void, l: Entry, r: Entry) bool {
                return l.doc < r.doc;
            }
        }.less);
        const sorted_docs = try scratch.allocator().alloc(u32, permutation.len);
        for (permutation, sorted_docs) |entry, *doc| doc.* = entry.doc;
        // Validate identities in physical order, planning one bounded tile
        // before any of its reads. Output positions still refer to ranked rows.
        for (permutation, 0..) |entry, at| {
            if (at % batch_limit == 0) {
                try input.check();
                try self.prefetchTile(snapshot, fields, sorted_docs[at..@min(input.len, at + batch_limit)]);
            }
            const i = entry.position;
            const doc = entry.doc;
            _ = row.reset(.retain_capacity);
            const resolved = snapshot.resolveDocId(doc) orelse return error.InvalidNativeLakeTextCorpus;
            const segment = try snapshot.readSegment(resolved.seg_idx);
            const id = (try segment.reader.storedIdScoped(row.allocator(), resolved.local_id)) orelse return error.InvalidNativeLakeTextCorpus;
            if (!std.mem.eql(u8, id, (try input.key(input.ptr, row.allocator(), i)))) return error.ExternalLakeSnapshotMismatch;
            const columnar = block: {
                for (segment.reader.encoded().fields) |field| for (field.sections) |section| {
                    if (section.section_type == .columnar_stored) break :block true;
                };
                break :block false;
            };
            if (!columnar) {
                legacy[i] = true;
                const stored = (try snapshot.storedDocWithBlockCache(&self.blocks, doc)) orelse return error.InvalidNativeLakeTextCorpus;
                if (!std.mem.eql(u8, stored.id, try input.key(input.ptr, row.allocator(), i))) return error.ExternalLakeSnapshotMismatch;
                try visitor.stored(row.allocator(), i, stored.data, fields);
            }
        }
        for (fields) |field| for (permutation, 0..) |entry, at| {
            if (at % batch_limit == 0) try input.check();
            const i = entry.position;
            if (legacy[i]) continue;
            _ = row.reset(.retain_capacity);
            const resolved = snapshot.resolveDocId(entry.doc).?;
            const segment = try snapshot.readSegment(resolved.seg_idx);
            var tail: ?[]const u8 = null;
            var cursor = try self.column(segment.reader.encoded(), field);
            if (cursor == null) if (std.mem.indexOfScalar(u8, field, '.')) |dot| {
                tail = field[dot + 1 ..];
                cursor = try self.column(segment.reader.encoded(), field[0..dot]);
            };
            if (cursor) |value| value.control = .{ .ptr = &input, .check_fn = Input.checkToken };
            defer if (cursor) |value| {
                value.control = .none;
            };
            if (cursor) |value| if (at == 0 or (snapshot.resolveDocId(permutation[at - 1].doc) orelse return error.InvalidNativeLakeTextCorpus).seg_idx != resolved.seg_idx) {
                const base = entry.doc - resolved.local_id;
                _ = value.prefetchSelected(sorted_docs[at..], base, base + segment.reader.doc_count);
            };
            const previous_chunk = if (cursor) |value| value.chunk else null;
            if (tail == null) if (cursor) |value| if (try value.text(resolved.local_id)) |text| {
                if (value.chunk != previous_chunk) {
                    const base = entry.doc - resolved.local_id;
                    _ = value.prefetchSelected(sorted_docs[at + 1 ..], base, base + segment.reader.doc_count);
                }
                if (visitor.text) |consume| if (try consume(visitor.ptr, row.allocator(), i, field, text)) {
                    self.column_values += 1;
                    continue;
                };
                // Unsupported highlight programs still consume original bytes
                // directly, without a full AJV1 encode/decode round trip.
                const bytes = try text.read(visitor.decode_allocator orelse row.allocator(), 0, text.length, value.control);
                try visitor.accept(visitor.ptr, row.allocator(), i, field, .{ .string = bytes });
                self.column_values += 1;
                continue;
            };
            if (if (cursor) |value| try value.get(resolved.local_id) else null) |encoded| {
                if (cursor) |value| if (value.chunk != previous_chunk) {
                    const base = entry.doc - resolved.local_id;
                    _ = value.prefetchSelected(sorted_docs[at + 1 ..], base, base + segment.reader.doc_count);
                };
                if (visitor.retain) |retain| try retain(visitor.ptr, try cursor.?.directory.retainChunk());
                const root = if (visitor.retain != null) try local.storage_typed_json.decodeBinaryBorrowed(visitor.decode_allocator orelse row.allocator(), encoded) else try local.storage_typed_json.decodeBinary(row.allocator(), encoded);
                const value = if (tail) |suffix| local.api_json_helpers.extractJsonPathValue(root, suffix) orelse return error.InvalidNativeLakeTextCorpus else root;
                try visitor.accept(visitor.ptr, row.allocator(), i, field, value);
                self.column_values += 1;
            } else {
                const stored = (try snapshot.storedDocWithBlockCache(&self.blocks, entry.doc)) orelse return error.InvalidNativeLakeTextCorpus;
                if (!std.mem.eql(u8, stored.id, try input.key(input.ptr, row.allocator(), i))) return error.ExternalLakeSnapshotMismatch;
                try visitor.stored(row.allocator(), i, stored.data, &.{field});
            }
        };
    }
    /// Result vectors retain decoded chunk leases. Large text pages decode
    /// directly into the result page, avoiding AJV1 and JSON ownership copies.
    pub fn columnRows(self: *Hydrator, a: A, snapshot: *const local.index.IndexSnapshot, input: Input, fields: []const []const u8) !*local.storage_db_column_source.Page {
        const Page = local.storage_db_column_source.Page;
        const page = try Page.native(a, fields, input.len);
        errdefer page.release();
        var indices: std.StringHashMapUnmanaged(usize) = .empty;
        defer indices.deinit(a);
        for (fields, 0..) |field, i| {
            const entry = try indices.getOrPut(a, field);
            if (!entry.found_existing) entry.value_ptr.* = i;
        }
        const Output = struct {
            page: *Page,
            input: Input,
            indices: *const std.StringHashMapUnmanaged(usize),
            fn index(output: *@This(), name: []const u8) !usize {
                return output.indices.get(name) orelse error.InvalidNativeLakeTextCorpus;
            }
            fn accept(raw: *anyopaque, _: A, row: usize, name: []const u8, value: std.json.Value) !void {
                const output: *@This() = @ptrCast(@alignCast(raw));
                try output.page.setNative(row, try output.index(name), value);
            }
            fn retain(raw: *anyopaque, lease: local.storage_rowsource_types.ColumnOwner) !void {
                try @as(*@This(), @ptrCast(@alignCast(raw))).page.adoptNativeLease(lease);
            }
            fn adoptText(raw: *anyopaque, transfer: *?local.segment_source.Decoded) !void {
                const lease = transfer.* orelse return error.InvalidArgument;
                transfer.* = null;
                const output: *@This() = @ptrCast(@alignCast(raw));
                const Pin = struct {
                    lease: local.segment_source.Decoded,
                    fn release(context: *anyopaque) void {
                        const pin: *@This() = @ptrCast(@alignCast(context));
                        pin.lease.release();
                    }
                };
                const pin = output.page.arena.allocator().create(Pin) catch |err| {
                    lease.release();
                    return err;
                };
                pin.* = .{ .lease = lease };
                try output.page.adoptNativeLease(.{ .ptr = pin, .release_fn = Pin.release, .retained_bytes = lease.retained_bytes });
            }
            fn text(raw: *anyopaque, _: A, row: usize, name: []const u8, value: local.section_source_column.Text) !bool {
                const output: *@This() = @ptrCast(@alignCast(raw));
                const control: @import("antfly_cancellation").CancellationToken = .{ .ptr = &output.input, .check_fn = Input.checkToken };
                const parts = try value.readChunksRetained(output.page.arena.allocator(), control, .{ .ptr = output, .adopt = adoptText });
                try output.page.setNativeChunks(row, try output.index(name), parts);
                return true;
            }
        };
        var output: Output = .{ .page = page, .input = input, .indices = &indices };
        try self.visitRows(a, snapshot, input, fields, .{ .ptr = &output, .accept = Output.accept, .text = Output.text, .retain = Output.retain, .decode_allocator = page.arena.allocator() });
        try page.finishNative();
        return page;
    }
    pub fn append(self: *Hydrator, a: A, snapshot: *const local.index.IndexSnapshot, doc: u32, expected_key: []const u8, fields: []const []const u8, target: *std.json.Value) !void {
        var targets = [_]?std.json.Value{target.*};
        defer target.* = targets[0].?;
        try self.appendBatch(a, snapshot, &.{doc}, &.{expected_key}, fields, &targets);
    }
};

fn appendStoredValue(a: A, id: []const u8, data: []const u8, expected_key: []const u8, fields: []const []const u8, target: *std.json.Value) !void {
    if (!std.mem.eql(u8, id, expected_key)) return error.ExternalLakeSnapshotMismatch;
    var parsed = try std.json.parseFromSlice(std.json.Value, a, data, .{});
    defer parsed.deinit();
    if (parsed.value != .object or target.* != .object) return error.InvalidNativeLakeTextCorpus;
    for (fields) |field| {
        if (target.object.contains(field)) return error.InvalidNativeLakeTextCorpus;
        const value = local.api_json_helpers.extractJsonPathValue(parsed.value, field) orelse return error.InvalidNativeLakeTextCorpus;
        const key = try a.dupe(u8, field);
        errdefer a.free(key);
        var owned = try local.storage_db_types.cloneJsonValue(a, value);
        errdefer local.storage_db_types.deinitJsonValue(a, &owned);
        try target.object.put(a, key, owned);
    }
}

test "external lake bounded window profiles sidecar coverage keeps unrelated source fields on Parquet" {
    const a = std.testing.allocator;
    const projection = try plan(a, &.{ "label", "body", "nested.text", "nested", "counter" }, &.{ "body", "nested.text" });
    defer a.free(projection.parquet);
    defer a.free(projection.sidecar);
    try std.testing.expectEqualSlices([]const u8, &.{ "label", "nested", "counter" }, projection.parquet);
    try std.testing.expectEqualSlices([]const u8, &.{ "body", "nested.text" }, projection.sidecar);
}

test "external lake bounded window profiles sidecar hydration binds identities and preserves typed fields under allocation faults" {
    const a = std.testing.allocator;
    const encoded = (try local.storage_db_document_mapper.buildTextSegmentFromDocuments(a, &.{.{ .key = "row", .value = "{\"body\":\"a needle\",\"nested\":{\"text\":\"detail\"},\"counter\":9007199254740993}" }}, .{}, null)).?;
    defer a.free(encoded);
    var writer = try local.index.IndexWriter.init(a);
    defer writer.deinit();
    try writer.addSegmentWithId(1, encoded);
    const Run = struct {
        fn run(alloc: A, snapshot: *const local.index.IndexSnapshot) !void {
            var hydrator = Hydrator.init(alloc);
            defer hydrator.deinit();
            var row: std.json.Value = .{ .object = .empty };
            defer local.storage_db_types.deinitJsonValue(alloc, &row);
            try hydrator.append(alloc, snapshot, 0, "row", &.{ "body", "nested.text", "counter" }, &row);
            try std.testing.expectEqualStrings("a needle", row.object.get("body").?.string);
            try std.testing.expectEqualStrings("detail", row.object.get("nested.text").?.string);
            try std.testing.expectEqual(@as(i64, 9007199254740993), row.object.get("counter").?.integer);
        }
    };
    try Run.run(a, writer.snapshot());
    // Heap remaps depend on surrounding allocation addresses. Disable them
    // so each exhaustive fault-injection run has the same allocation count.
    var stable = std.testing.FailingAllocator.init(a, .{ .resize_fail_index = 0 });
    try std.testing.checkAllAllocationFailures(stable.allocator(), Run.run, .{writer.snapshot()});
    var row: std.json.Value = .{ .object = .empty };
    defer local.storage_db_types.deinitJsonValue(a, &row);
    try std.testing.expectError(error.ExternalLakeSnapshotMismatch, appendStored(a, writer.snapshot(), 0, "different-generation-row", &.{"body"}, &row));
    try std.testing.expectError(error.InvalidNativeLakeTextCorpus, appendStored(a, writer.snapshot(), 0, "row", &.{"missing"}, &row));
}

test "external lake bounded window profiles ranked sidecar hydration reuses bounded decoded blocks across segments" {
    const a = std.testing.allocator;
    const first = (try local.storage_db_document_mapper.buildTextSegmentFromDocuments(a, &.{
        .{ .key = "one", .value = "{\"body\":\"first needle\"}" },
        .{ .key = "two", .value = "{\"body\":\"second needle\"}" },
    }, .{}, null)).?;
    defer a.free(first);
    const second = (try local.storage_db_document_mapper.buildTextSegmentFromDocuments(a, &.{
        .{ .key = "three", .value = "{\"body\":\"third needle\"}" },
    }, .{}, null)).?;
    defer a.free(second);
    var writer = try local.index.IndexWriter.init(a);
    defer writer.deinit();
    try writer.addSegmentWithId(1, first);
    try writer.addSegmentWithId(2, second);
    const Run = struct {
        fn run(alloc: A, snapshot: *const local.index.IndexSnapshot, repetitions: usize) !void {
            var hydrator = Hydrator.init(alloc);
            defer hydrator.deinit();
            // Alternate segment/block owners and preserve non-physical order.
            const docs = [_]u32{ 2, 1, 0, 2, 0, 1 };
            const keys = [_][]const u8{ "one", "two", "three" };
            const bodies = [_][]const u8{ "first needle", "second needle", "third needle" };
            for (0..repetitions) |_| for (docs) |doc| {
                var row: std.json.Value = .{ .object = .empty };
                defer local.storage_db_types.deinitJsonValue(alloc, &row);
                try hydrator.append(alloc, snapshot, doc, keys[doc], &.{"body"}, &row);
                try std.testing.expectEqualStrings(bodies[doc], row.object.get("body").?.string);
            };
            try std.testing.expectEqual(@as(usize, 2), hydrator.blocks.decode_count);
            try std.testing.expect(hydrator.blocks.live_bytes <= 1024 * 1024);
            var row: std.json.Value = .{ .object = .empty };
            defer local.storage_db_types.deinitJsonValue(alloc, &row);
            if (hydrator.append(alloc, snapshot, 0, "three", &.{"body"}, &row)) |_| return error.ExpectedIdentityMismatch else |err| {
                if (err == error.OutOfMemory) return err;
                try std.testing.expect(err == error.ExternalLakeSnapshotMismatch);
            }
            try std.testing.expectEqual(@as(usize, 0), row.object.count());
            if (hydrator.append(alloc, snapshot, 99, "missing", &.{"body"}, &row)) |_| return error.ExpectedInvalidOrdinal else |err| {
                if (err == error.OutOfMemory) return err;
                try std.testing.expect(err == error.InvalidNativeLakeTextCorpus);
            }
        }
    };
    try Run.run(a, writer.snapshot(), 16);
    // Heap remaps may succeed or fall back depending on surrounding allocation
    // addresses. Disable them so exhaustive failure indexes are reproducible.
    var stable = std.testing.FailingAllocator.init(a, .{ .resize_fail_index = 0 });
    // One full interleaving covers all ownership paths; repeated cache hits
    // above exercise reuse without quadratically growing the fault sweep.
    try std.testing.checkAllAllocationFailures(stable.allocator(), Run.run, .{ writer.snapshot(), 1 });
}

test "external lake bounded window profiles typed source columns project without whole rows and survive both compaction orders" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const sa = arena.allocator();
    const payload = try sa.alloc(u8, 256 * 1024);
    @memset(payload, 'x');
    var docs: [4]local.introducer.TextDocument = undefined;
    for (&docs, [_][]const u8{ "a", "c", "b", "d" }) |*doc, id| {
        var row: std.json.ObjectMap = .empty;
        try row.put(sa, "body", .{ .string = id });
        try row.put(sa, "counter", .{ .integer = 9007199254740993 });
        try row.put(sa, "flag", .{ .bool = true });
        try row.put(sa, "bucket", .{ .integer = 37 });
        try row.put(sa, "payload", .{ .string = payload });
        var nested: std.json.ObjectMap = .empty;
        try nested.put(sa, "text", .{ .string = id });
        try row.put(sa, "nested", .{ .object = nested });
        const root: std.json.Value = .{ .object = row };
        doc.* = .{ .id = id, .stored_data = try std.json.Stringify.valueAlloc(sa, root, .{}), .stored_source = root, .text_fields = &.{} };
    }
    const sort = [_]local.segment.SegmentIndexSortField{.{ .field = "_id" }};
    const first = try local.introducer.buildSegmentFromTextWithAnalysisOptions(a, docs[0..2], &local.search_analysis.default_analyzer, .{}, .{ .store_source_columns = true, .index_sort = &sort });
    defer a.free(first);
    const second = try local.introducer.buildSegmentFromTextWithAnalysisOptions(a, docs[2..4], &local.search_analysis.default_analyzer, .{}, .{ .store_source_columns = true, .index_sort = &sort });
    defer a.free(second);
    var r1 = try local.segment.SegmentReader.init(a, first);
    defer r1.deinit();
    var r2 = try local.segment.SegmentReader.init(a, second);
    defer r2.deinit();
    var deleted = local.encoding_roaring.RoaringBitmap.init(a);
    defer deleted.deinit();
    try deleted.add(1);
    for ([_]bool{ false, true }) |ordered| {
        const merged = try local.segment.mergeSegmentInputsWithOptions(a, &.{ .{ .reader = &r1, .deleted = deleted }, .{ .reader = &r2 } }, .{ .index_sort = if (ordered) &sort else &.{} });
        defer a.free(merged);
        var writer = try local.index.IndexWriter.init(a);
        defer writer.deinit();
        try writer.addSegmentWithId(1, merged);
        const snapshot = writer.snapshot();
        const Run = struct {
            fn run(alloc: A, snap: *const local.index.IndexSnapshot) !void {
                var hydrator = Hydrator.init(alloc);
                defer hydrator.deinit();
                for ([_]u32{ 2, 0, 1 }) |doc| {
                    var scratch = std.heap.ArenaAllocator.init(alloc);
                    defer scratch.deinit();
                    const key = (try snap.storedIdScoped(scratch.allocator(), doc)).?;
                    var row: std.json.Value = .{ .object = .empty };
                    defer local.storage_db_types.deinitJsonValue(alloc, &row);
                    try hydrator.append(alloc, snap, doc, key, &.{ "body", "counter", "nested.text" }, &row);
                    try std.testing.expectEqualStrings(key, row.object.get("body").?.string);
                    try std.testing.expectEqualStrings(key, row.object.get("nested.text").?.string);
                    try std.testing.expectEqual(@as(i64, 9007199254740993), row.object.get("counter").?.integer);
                }
                try std.testing.expectEqual(@as(usize, 9), hydrator.column_values);
                try std.testing.expectEqual(@as(usize, 0), hydrator.blocks.decode_count);
                for (hydrator.columns) |column| if (column) |value| try std.testing.expect(!std.mem.eql(u8, value.name, "payload"));
            }
        };
        try Run.run(a, snapshot);
        const Batch = struct {
            fn run(alloc: A, snap: *const local.index.IndexSnapshot) !void {
                var hydrator = Hydrator.init(alloc);
                defer hydrator.deinit();
                var scratch = std.heap.ArenaAllocator.init(alloc);
                defer scratch.deinit();
                const ordinals = [_]u32{ 2, 0, 1 };
                var keys: [3][]const u8 = undefined;
                for (ordinals, &keys) |doc, *key| key.* = (try snap.storedIdScoped(scratch.allocator(), doc)).?;
                var targets: [3]?std.json.Value = @splat(std.json.Value{ .object = .empty });
                defer for (&targets) |*value| if (value.*) |*row| local.storage_db_types.deinitJsonValue(alloc, row);
                try hydrator.appendBatch(alloc, snap, &ordinals, &keys, &.{ "body", "counter", "nested.text", "flag", "bucket" }, &targets);
                for (targets, keys) |row, key| {
                    try std.testing.expectEqualStrings(key, row.?.object.get("body").?.string);
                    try std.testing.expectEqualStrings(key, row.?.object.get("nested.text").?.string);
                    try std.testing.expect(row.?.object.get("flag").?.bool);
                    try std.testing.expectEqual(@as(i64, 37), row.?.object.get("bucket").?.integer);
                }
                try std.testing.expectEqual(@as(usize, 5), hydrator.column_opens);
                try std.testing.expectEqual(@as(usize, 15), hydrator.column_values);
                try std.testing.expectEqual(@as(usize, 0), hydrator.blocks.decode_count);
            }
        };
        try Batch.run(a, snapshot);
        var batch_stable = std.testing.FailingAllocator.init(a, .{ .resize_fail_index = 0 });
        try std.testing.checkAllAllocationFailures(batch_stable.allocator(), Batch.run, .{snapshot});
        var stable = std.testing.FailingAllocator.init(a, .{ .resize_fail_index = 0 });
        try std.testing.checkAllAllocationFailures(stable.allocator(), Run.run, .{snapshot});
        const full = (try snapshot.storedDocDecompressed(a, 0)).?;
        defer a.free(full.data);
        const parsed = try std.json.parseFromSlice(std.json.Value, a, full.data, .{});
        defer parsed.deinit();
        try std.testing.expectEqual(@as(usize, payload.len), parsed.value.object.get("payload").?.string.len);
        const reader = try snapshot.readSegment(0);
        try std.testing.expectEqual(@as(?u32, 5), try reader.reader.encoded().storedDocLength(0));
    }
}

test "external lake bounded window profiles field-major returned rows reuse chunks across tiles and preserve rank" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const sa = arena.allocator();
    const count = 256;
    const fields = [_][]const u8{ "a", "b", "c", "d", "e", "f", "g", "h" };
    var documents: [count]local.introducer.TextDocument = undefined;
    var ordinals: [count]u32 = undefined;
    var keys: [count][]const u8 = undefined;
    for (&documents, 0..) |*doc, i| {
        var value: std.json.ObjectMap = .empty;
        for (fields, 0..) |field, column_| try value.put(sa, field, .{ .integer = @intCast(9007199254740993 + i * 8 + column_) });
        doc.* = .{ .id = try std.fmt.allocPrint(sa, "row-{d:0>4}", .{i}), .stored_data = "", .stored_source = .{ .object = value }, .typed_source = .{ .object = value }, .stored_source_bytes = try local.storage_typed_json.encodedSize(.{ .object = value }), .text_fields = &.{} };
    }
    for (&ordinals, &keys, 0..) |*doc, *key, i| {
        doc.* = @intCast(count - i - 1);
        key.* = documents[doc.*].id;
    }
    const encoded = try local.introducer.buildSegmentFromTextWithAnalysisOptions(a, &documents, &local.search_analysis.default_analyzer, .{}, .{ .store_source_columns = true });
    defer a.free(encoded);
    var writer = try local.index.IndexWriter.init(a);
    defer writer.deinit();
    try writer.addSegmentWithId(1, encoded);
    const Rows = struct {
        docs: []const u32,
        keys: []const []const u8,
        calls: usize = 0,
        cancel: bool = false,
        wrong: bool = false,
        fn doc(raw: *anyopaque, i: usize) u32 {
            return @as(*@This(), @ptrCast(@alignCast(raw))).docs[i];
        }
        fn key(raw: *anyopaque, _: A, i: usize) ![]const u8 {
            const self: *@This() = @ptrCast(@alignCast(raw));
            return if (self.wrong and i + 1 == self.keys.len) "wrong" else self.keys[i];
        }
        fn check(raw: *anyopaque) !void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.calls += 1;
            if (self.cancel and self.calls > 1) return error.Timeout;
        }
        fn input(self: *@This()) Hydrator.Input {
            return .{ .ptr = self, .len = self.docs.len, .document = doc, .key = key, .checkpoint = check };
        }
    };
    const Run = struct {
        fn run(alloc: A, snapshot: *const local.index.IndexSnapshot, input: *Rows, tiled: bool) ![2]usize {
            var hydrator = Hydrator.init(alloc);
            defer hydrator.deinit();
            const targets = try alloc.alloc(?std.json.Value, input.docs.len);
            defer alloc.free(targets);
            @memset(targets, std.json.Value{ .object = .empty });
            defer for (targets) |*target| if (target.*) |*value| local.storage_db_types.deinitJsonValue(alloc, value);
            if (tiled) {
                var offset: usize = 0;
                while (offset < input.docs.len) {
                    const end = @min(input.docs.len, offset + Hydrator.batch_limit);
                    try hydrator.appendBatch(alloc, snapshot, input.docs[offset..end], input.keys[offset..end], &fields, targets[offset..end]);
                    offset = end;
                }
            } else try hydrator.appendRows(alloc, snapshot, input.input(), &fields, targets);
            for (targets, input.docs) |target, doc| for (fields, 0..) |field, i| try std.testing.expectEqual(@as(i64, @intCast(9007199254740993 + @as(usize, doc) * 8 + i)), target.?.object.get(field).?.integer);
            try std.testing.expectEqual(@as(usize, 0), hydrator.blocks.decode_count);
            return .{ hydrator.column_opens, hydrator.decodeCount() };
        }
        fn stream(alloc: A, snapshot: *const local.index.IndexSnapshot, rows: *Rows) ![2]usize {
            const Output = struct {
                docs: []const u32,
                count: usize = 0,
                fn accept(raw: *anyopaque, _: A, i: usize, field: []const u8, value: std.json.Value) !void {
                    const self: *@This() = @ptrCast(@alignCast(raw));
                    const column_ = for (fields, 0..) |name, at| {
                        if (std.mem.eql(u8, name, field)) break at;
                    } else return error.TestUnexpectedResult;
                    try std.testing.expectEqual(@as(i64, @intCast(9007199254740993 + @as(usize, self.docs[i]) * 8 + column_)), value.integer);
                    self.count += 1;
                }
            };
            var output: Output = .{ .docs = rows.docs };
            var hydrator = Hydrator.init(alloc);
            defer hydrator.deinit();
            try hydrator.visitRows(alloc, snapshot, rows.input(), &fields, .{ .ptr = &output, .accept = Output.accept });
            try std.testing.expectEqual(rows.docs.len * fields.len, output.count);
            return .{ hydrator.column_opens, hydrator.decodeCount() };
        }
        fn streamFaults(alloc: A, snapshot: *const local.index.IndexSnapshot, docs: []const u32, ids: []const []const u8) !void {
            var rows: Rows = .{ .docs = docs, .keys = ids };
            _ = try stream(alloc, snapshot, &rows);
        }
        fn faults(alloc: A, snapshot: *const local.index.IndexSnapshot, docs: []const u32, ids: []const []const u8) !void {
            var rows: Rows = .{ .docs = docs, .keys = ids };
            _ = try run(alloc, snapshot, &rows, false);
        }
    };
    var input: Rows = .{ .docs = &ordinals, .keys = &keys };
    const before = try Run.run(a, writer.snapshot(), &input, true);
    const after = try Run.run(a, writer.snapshot(), &input, false);
    try std.testing.expectEqual(@as(usize, 32), before[0]);
    try std.testing.expectEqual(@as(usize, 32), before[1]);
    try std.testing.expectEqual(@as(usize, 8), after[0]);
    try std.testing.expectEqual(@as(usize, 8), after[1]);
    const streamed = try Run.stream(a, writer.snapshot(), &input);
    try std.testing.expectEqual(after, streamed);
    try std.testing.checkAllAllocationFailures(a, Run.streamFaults, .{ writer.snapshot(), ordinals[0..3], keys[0..3] });
    std.debug.print("SOURCE_FIELD_MAJOR rows=256 fields=8 opens={d}->{d} decodes={d}->{d}\n", .{ before[0], after[0], before[1], after[1] });
    try std.testing.checkAllAllocationFailures(a, Run.faults, .{ writer.snapshot(), ordinals[0..3], keys[0..3] });
    var canceled: Rows = .{ .docs = ordinals[0..3], .keys = keys[0..3], .cancel = true };
    try std.testing.expectError(error.Timeout, Run.run(a, writer.snapshot(), &canceled, false));
    var wrong: Rows = .{ .docs = ordinals[0..3], .keys = keys[0..3], .wrong = true };
    try std.testing.expectError(error.ExternalLakeSnapshotMismatch, Run.run(a, writer.snapshot(), &wrong, false));
}

test "external lake bounded window profiles native result vectors outlive cursor eviction and own allocation failures" {
    const a = std.testing.allocator;
    var data = std.heap.ArenaAllocator.init(a);
    defer data.deinit();
    const da = data.allocator();
    var value: std.json.ObjectMap = .empty;
    for ([_][]const u8{ "one", "two", "three", "four", "five", "six" }) |name| try value.put(da, name, .{ .string = name });
    try value.put(da, "integer", .{ .integer = 9007199254740993 });
    try value.put(da, "float", .{ .float = 1.25 });
    try value.put(da, "bool", .{ .bool = true });
    var nested: std.json.ObjectMap = .empty;
    try nested.put(da, "text", .{ .string = "borrowed nested string" });
    try value.put(da, "nested", .{ .object = nested });
    const large = try da.alloc(u8, 128 * 1024);
    @memset(large, 'x');
    try value.put(da, "large", .{ .string = large });
    const root: std.json.Value = .{ .object = value };
    const docs = [_]local.introducer.TextDocument{.{ .id = "row", .stored_data = try std.json.Stringify.valueAlloc(da, root, .{}), .stored_source = root, .text_fields = &.{} }};
    const bytes = try local.introducer.buildSegmentFromTextWithAnalysisOptions(a, &docs, &local.search_analysis.default_analyzer, .{}, .{ .store_source_columns = true });
    defer a.free(bytes);
    var writer = try local.index.IndexWriter.init(a);
    defer writer.deinit();
    try writer.addSegmentWithId(1, bytes);
    const Run = struct {
        fn doc(_: *anyopaque, _: usize) u32 {
            return 0;
        }
        fn key(_: *anyopaque, _: A, _: usize) ![]const u8 {
            return "row";
        }
        fn run(alloc: A, snapshot: *const local.index.IndexSnapshot, names: []const []const u8) !void {
            var state: u8 = 0;
            const page = block: {
                var hydrator = Hydrator.init(alloc);
                defer hydrator.deinit();
                break :block try hydrator.columnRows(alloc, snapshot, .{ .ptr = &state, .len = 1, .document = doc, .key = key }, names);
            };
            defer page.release();
            try std.testing.expectEqual(@as(usize, 10), page.native_leases.items.len);
            try std.testing.expect(page.columns[6].values == .i64);
            const row = page.row(0);
            defer row.deinit();
            var scratch = std.heap.ArenaAllocator.init(alloc);
            defer scratch.deinit();
            const parsed = try row.value(&scratch);
            try std.testing.expectEqual(@as(i64, 9007199254740993), parsed.object.get("integer").?.integer);
            try std.testing.expectEqualStrings("one", parsed.object.get("one").?.string);
            try std.testing.expectEqualStrings("borrowed nested string", parsed.object.get("nested").?.object.get("text").?.string);
            try std.testing.expectEqual(@as(usize, 128 * 1024), parsed.object.get("large").?.string.len);
            var clone_arena = std.heap.ArenaAllocator.init(alloc);
            defer clone_arena.deinit();
            const cloned = try row.cloneInto(clone_arena.allocator());
            defer cloned.deinit();
            const clone_bytes = try std.json.Stringify.valueAlloc(alloc, cloned, .{});
            defer alloc.free(clone_bytes);
            const encoded = try std.json.Stringify.valueAlloc(alloc, row, .{});
            defer alloc.free(encoded);
            try std.testing.expectEqualStrings(encoded, clone_bytes);
            try std.testing.expect(std.mem.indexOf(u8, encoded, "9007199254740993") != null);
        }
    };
    try Run.run(a, writer.snapshot(), value.keys());
    var stable = std.testing.FailingAllocator.init(a, .{ .resize_fail_index = 0 });
    try std.testing.checkAllAllocationFailures(stable.allocator(), Run.run, .{ writer.snapshot(), value.keys() });
}

test "external lake bounded window profiles winner tile plans native identities and columns before delivery" {
    const a = std.testing.allocator;
    const docs = [_]local.introducer.TextDocument{
        .{ .id = "one", .stored_data = "{\"body\":\"one\",\"counter\":1}", .stored_source = .{ .object = .empty }, .text_fields = &.{} },
        .{ .id = "two", .stored_data = "{\"body\":\"two\",\"counter\":2}", .stored_source = .{ .object = .empty }, .text_fields = &.{} },
    };
    var data = std.heap.ArenaAllocator.init(a);
    defer data.deinit();
    var inputs = docs;
    for (&inputs) |*doc| doc.stored_source = try std.json.parseFromSliceLeaky(std.json.Value, data.allocator(), doc.stored_data, .{});
    const bytes = try local.introducer.buildSegmentFromTextWithAnalysisOptions(a, &inputs, &local.search_analysis.default_analyzer, .{}, .{ .store_source_columns = true });
    defer a.free(bytes);
    const Probe = struct {
        bytes: []const u8,
        hints: usize = 0,
        fn read(raw: *anyopaque, offset: u64, out: []u8) !void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            if (offset > self.bytes.len or out.len > self.bytes.len - offset) return error.InvalidData;
            @memcpy(out, self.bytes[@intCast(offset)..][0..out.len]);
        }
        fn prefetch(raw: *anyopaque, offset: u64, length: u64) void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            std.debug.assert(offset <= self.bytes.len and length <= self.bytes.len - offset);
            self.hints += 1;
        }
        fn close(_: *anyopaque) void {}
    };
    var probe: Probe = .{ .bytes = bytes };
    var writer = try local.index.IndexWriter.init(a);
    defer writer.deinit();
    try writer.addSegmentWithIdData(1, .{ .native = .{ .ranges = .{ .ptr = &probe, .length = bytes.len, .read_into = Probe.read, .prefetch = Probe.prefetch, .close = Probe.close } } });
    probe.hints = 0;
    const Rows = struct {
        probe: *Probe,
        delivered: usize = 0,
        fn doc(_: *anyopaque, i: usize) u32 {
            return @intCast(1 - i % 2);
        }
        fn key(_: *anyopaque, _: A, i: usize) ![]const u8 {
            return if (i % 2 == 0) "two" else "one";
        }
        fn accept(raw: *anyopaque, _: A, i: usize, field: []const u8, value: std.json.Value) !void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            try std.testing.expect(self.probe.hints != 0);
            if (std.mem.eql(u8, field, "body")) try std.testing.expectEqualStrings(if (i % 2 == 0) "two" else "one", value.string) else try std.testing.expectEqual(@as(i64, if (i % 2 == 0) 2 else 1), value.integer);
            self.delivered += 1;
        }
    };
    var rows: Rows = .{ .probe = &probe };
    var hydrator = Hydrator.init(a);
    defer hydrator.deinit();
    try hydrator.visitRows(a, writer.snapshot(), .{ .ptr = &rows, .len = 4, .document = Rows.doc, .key = Rows.key }, &.{ "body", "counter" }, .{ .ptr = &rows, .accept = Rows.accept });
    try std.testing.expectEqual(@as(usize, 8), rows.delivered);
    try std.testing.expectEqual(@as(usize, 2), hydrator.column_opens);
}
