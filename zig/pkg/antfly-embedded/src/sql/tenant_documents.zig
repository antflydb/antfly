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

//! Build a bounded, request-local projection from the owner-filtered range.
//! This module has no storage handle and cannot hydrate an invisible ID.
const std = @import("std");
const stable_sort = @import("../common/stable_sort.zig");
const record_reader = @import("antfly-json").records;
pub const scoring = @import("exact_search.zig");
const retrieval = @import("tenant_retrieval.zig");
const A = std.mem.Allocator;
const Json = std.json.Value;
const S = []const u8;
fn eq(l: S, r: S) bool {
    return std.mem.eql(u8, l, r);
}

pub const search_statement = "SEARCH TENANT DOCUMENTS $1 ON $2";
pub const change_log = @import("tenant_changes.zig");
pub const partitions = @import("tenant_partitions.zig");
pub const changes_statement = "POLL TENANT CHANGES $1 ON $2";

pub const Query = struct {
    indexed: bool = false,
    index_stats: bool = false,
    audit_recall: bool = false,
    full_text: ?S = null,
    table: ?S = null,
    query: ?Json = null,
    filter_query: ?Json = null,
    text: ?S = null,
    vector: ?Json = null,
    fields: []const S = &.{},
    limit: usize = 10,
    offset: usize = 0,
    count: bool = false,
    search_after: ?[]const S = null,
    search_before: ?[]const S = null,
    aggregations: ?Json = null,
};
pub const Input = union(enum) {
    search: retrieval.Request,
    query: Query,
    pub fn parse(a: A, raw: S, search: bool, table: S) !Input {
        if (raw.len > 65536) return error.SqlProgramLimitExceeded;
        if (search) {
            const req = record_reader.parseFromSliceLeaky(retrieval.Request, a, raw, .{}) catch return error.InvalidQueryRequest;
            try req.validate();
            return .{ .search = req };
        }
        const q = record_reader.parseFromSliceLeaky(Query, a, raw, .{}) catch return error.InvalidQueryRequest;
        if (q.full_text) |native| {
            if (native.len == 0 or native.len > 4096 or q.vector != null or q.text != null or q.indexed or
                q.query != null or q.filter_query != null) return error.InvalidQueryRequest;
        }
        if (q.indexed and (q.query != null or q.filter_query != null or (q.text == null and q.vector == null))) return error.InvalidQueryRequest;
        if (q.audit_recall and (!q.index_stats or !q.indexed or q.vector == null or q.offset != 0 or q.count or q.limit == 0)) return error.InvalidQueryRequest;
        if (q.table) |name| if (!eq(table, name)) return error.Forbidden;
        if (q.limit > 1000 or q.offset > retrieval.row_limit or q.fields.len > 128 or (q.search_after != null and q.search_before != null)) return error.InvalidQueryRequest;
        if (q.search_after orelse q.search_before) |cursor| {
            if (cursor.len != 1 or q.offset != 0 or q.count or q.vector != null or q.text != null) return error.InvalidQueryRequest;
        }
        if (q.vector) |v| {
            _ = try scoring.cosine(v, v);
            if (q.indexed and v.array.items.len > 1024) return error.InvalidQueryRequest;
        }
        if (q.text) |text| {
            if (text.len > 4096) return error.InvalidQueryRequest;
            _ = try scoring.coverage("", text);
        }
        if (q.aggregations) |aggs| if (aggs != .object or aggs.object.count() > 64) return error.InvalidQueryRequest;
        return .{ .query = q };
    }

    pub fn scanBody(self: Input, a: A) !S {
        if (self == .search) return "{}";
        const q = self.query;
        const filter = if (q.query) |query| blk: {
            if (query != .object) return error.InvalidQueryRequest;
            if (query.object.count() == 1 and query.object.contains("match_all")) break :blk q.filter_query;
            if (q.filter_query != null) return error.InvalidQueryRequest;
            break :blk query;
        } else q.filter_query;
        return std.json.Stringify.valueAlloc(a, .{ .filter_query = filter }, .{ .emit_null_optional_fields = false });
    }
};
const Hit = struct {
    _id: S,
    _score: f64,
    _source: ?Json = null,
    _sort: ?[]const S = null,
    fn earlier(_: void, left: Hit, right: Hit) bool {
        if (left._score != right._score) return left._score > right._score;
        return std.mem.lessThan(u8, left._id, right._id);
    }
};
// Keys in a tenant's private posting directory. Text and vector paths use
// the same tokenizer, numeric checks and angular projections as scoring.
pub const Terms = std.StringArrayHashMapUnmanaged(void);
pub fn terms(a: A, text: ?S, embedding: ?Json) !Terms {
    var result: Terms = .empty;
    if (text) |label| {
        var tokens = std.mem.tokenizeAny(u8, label, scoring.separators);
        while (tokens.next()) |word| {
            if (word.len > 4096) return error.SqlProgramLimitExceeded;
            const lower = try std.ascii.allocLowerString(a, word);
            var digest: [32]u8 = undefined;
            std.crypto.hash.sha2.Sha256.hash(lower, &digest, .{});
            try result.put(a, try std.fmt.allocPrint(a, "t/{x}", .{&digest}), {});
            if (result.count() > 256) return error.SqlProgramLimitExceeded;
        }
    }
    if (embedding) |raw| {
        const v = try value(a, raw);
        if (v != .array or v.array.items.len > 1024) return error.InvalidQueryRequest;
        const data = try a.alloc(f64, v.array.items.len);
        for (data, v.array.items) |*cell, item| cell.* = try scoring.component(item);
        for (try retrieval.angularBuckets(a, data), 0..) |bucket, band| {
            try result.put(a, try std.fmt.allocPrint(a, "a/{d}/{d}/{d}", .{ data.len, band, bucket }), {});
        }
    }
    return result;
}

fn value(a: A, raw: Json) !Json {
    return if (raw == .string) try std.json.parseFromSliceLeaky(Json, a, raw.string, .{}) else raw;
}
fn textOf(row: Json, field: S) !S {
    const raw = row.object.get(field) orelse return error.InvalidQueryRequest;
    if (raw != .string) return error.InvalidQueryRequest;
    return raw.string;
}
fn listOf(a: A, row: Json, field: S, default: ?S) !S {
    const raw = row.object.get(field) orelse return default orelse return error.InvalidQueryRequest;
    return switch (raw) {
        .string => raw.string,
        .array => try std.json.Stringify.valueAlloc(a, raw, .{}),
        else => error.InvalidQueryRequest,
    };
}

fn aggregate(a: A, rows: []const Hit, aggs: Json) !Json {
    var result: Json = .{ .object = .empty };
    var iter = aggs.object.iterator();
    while (iter.next()) |entry| {
        const spec = record_reader.parseFromValueLeaky(struct { type: enum { count, sum, min, max, avg, cardinality }, field: ?S = null }, a, entry.value_ptr.*, .{}) catch return error.InvalidQueryRequest;
        if (spec.type != .count and spec.field == null) return error.InvalidQueryRequest;
        var n: usize = 0;
        var number: f64 = 0;
        var distinct: std.StringHashMapUnmanaged(void) = .empty;
        for (rows) |hit| {
            const cell = if (spec.field) |name| hit._source.?.object.get(name) orelse continue else Json{ .bool = true };
            if (cell == .null) continue;
            if (spec.type == .cardinality) {
                if (cell != .string) return error.InvalidQueryRequest;
                try distinct.put(a, cell.string, {});
            } else if (spec.type != .count) {
                const v: f64 = switch (cell) {
                    .integer => @floatFromInt(cell.integer),
                    .float => cell.float,
                    else => return error.InvalidQueryRequest,
                };
                number = switch (spec.type) {
                    .sum, .avg => number + v,
                    .min => if (n == 0) v else @min(v, number),
                    .max => if (n == 0) v else @max(v, number),
                    else => unreachable,
                };
                if (!std.math.isFinite(number)) return error.InvalidQueryRequest;
            }
            n += 1;
        }
        const metric: Json = switch (spec.type) {
            .count => .{ .integer = @intCast(n) },
            .cardinality => .{ .integer = distinct.count() },
            .sum => .{ .float = number },
            else => if (n == 0) .null else .{ .float = if (spec.type == .avg) number / @as(f64, @floatFromInt(n)) else number },
        };
        var output: Json = .{ .object = .empty };
        try output.object.put(a, "value", metric);
        try result.object.put(a, entry.key_ptr.*, output);
    }
    return result;
}

pub fn run(a: A, ndjson: S, input: Input, tenant: S, prefix: S, column: S, table: S, ctx: anytype) !S {
    var lines = std.mem.tokenizeScalar(u8, ndjson, '\n');
    var rows: std.ArrayList([]const Json) = .empty;
    var hits: std.ArrayList(Hit) = .empty;
    var visited: std.StringHashMapUnmanaged(void) = .empty;
    while (lines.next()) |line| {
        try ctx.ensureActive();
        const doc = try std.json.parseFromSliceLeaky(Json, a, line, .{});
        if (doc != .object or !eq(try textOf(doc, column), tenant)) return error.Forbidden;
        const id = try textOf(doc, "_id");
        if (!std.mem.startsWith(u8, id, prefix) or (try visited.getOrPut(a, id)).found_existing) return error.Forbidden;
        if (visited.count() >= retrieval.row_limit) return error.SqlProgramLimitExceeded;
        if (input == .search) {
            const cells = try a.alloc(Json, 7);
            const values = [_]S{ tenant, "documents", id, id, try textOf(doc, "label"), try listOf(a, doc, "embedding", null), try listOf(a, doc, "neighbors", "[]") };
            for (cells, values) |*out, s| out.* = .{ .string = s };
            try rows.append(a, cells);
            continue;
        }
        const q = input.query;
        var score: f64 = 0;
        if (q.text) |text| {
            const term = try scoring.coverage(try textOf(doc, "label"), text);
            if (term == 0 and q.vector == null) continue;
            score += term;
        }
        if (q.vector) |v| score += try scoring.cosine(v, try value(a, doc.object.get("embedding") orelse return error.InvalidQueryRequest));
        try hits.append(a, .{ ._id = id, ._score = score, ._source = doc });
    }
    if (input == .search) {
        const result = try retrieval.search(a, input.search, tenant, "documents", rows.items, ctx);
        return std.json.Stringify.valueAlloc(a, result, .{ .emit_null_optional_fields = false });
    }
    const q = input.query;
    const aggs = if (q.aggregations) |spec| try aggregate(a, hits.items, spec) else null;
    stable_sort.sort(Hit, hits.items, {}, Hit.earlier);
    const total = hits.items.len;
    var start = @min(q.offset, total);
    var end = total;
    if (q.search_after orelse q.search_before) |cursor| {
        if (!std.mem.startsWith(u8, cursor[0], prefix)) return error.Forbidden;
        if (q.search_after != null) {
            while (start < end and !std.mem.lessThan(u8, cursor[0], hits.items[start]._id)) start += 1;
        } else {
            while (end > 0 and !std.mem.lessThan(u8, hits.items[end - 1]._id, cursor[0])) end -= 1;
            start = end -| q.limit;
        }
    }
    const page = hits.items[start..if (q.count) start else @min(start + q.limit, end)];
    for (page) |*hit| {
        const original = hit._source.?;
        hit._source = null;
        if (q.fields.len > 0) {
            var projected: Json = .{ .object = .empty };
            for (q.fields) |field| {
                if (eq(field, "*")) {
                    projected = original;
                    break;
                }
                if (original.object.get(field)) |item| try projected.object.put(a, field, item);
            }
            hit._source = projected;
        }
        if (q.text == null and q.vector == null) hit._sort = (&hit._id)[0..1];
    }
    const result = .{ .status = 200, .took = 0, .table = table, .hits = .{ .total = .{ .value = total, .relation = "exact" }, .hits = page }, .aggregations = aggs };
    return std.json.Stringify.valueAlloc(a, .{ .responses = .{result} }, .{ .emit_null_optional_fields = false });
}

const TestContext = struct {
    pub fn ensureActive(_: @This()) !void {}
};
test "authorized documents count before pagination and keep cursor bounds and vector ranking" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const raw =
        \\{"_id":"t/YQ/MQ","tenant_id":"a","label":"green tea","embedding":"[0,1]","price":7,"neighbors":["t/YQ/Mg","t/Yg/Mg"]}
        \\{"_id":"t/YQ/Mg","tenant_id":"a","label":"green","embedding":[1,0],"price":9}
    ;
    const q = try Input.parse(a,
        \\{"text":"green","vector":[1,0],"fields":["label"],"limit":1,"aggregations":{"items":{"type":"count"},"cost":{"type":"sum","field":"price"}}}
    , false, "docs");
    const page = try run(a, raw, q, "a", "t/YQ/", "tenant_id", "docs", TestContext{});
    const parsed = (try std.json.parseFromSliceLeaky(Json, a, page, .{})).object.get("responses").?.array.items[0].object;
    const hits = parsed.get("hits").?.object.get("hits").?.array.items;
    try std.testing.expectEqual(@as(usize, 1), hits.len);
    try std.testing.expectEqualStrings("t/YQ/Mg", try textOf(hits[0], "_id"));
    try std.testing.expect(!hits[0].object.get("_source").?.object.contains("price"));
    const aggs = parsed.get("aggregations").?.object;
    try std.testing.expectEqual(@as(i64, 2), aggs.get("items").?.object.get("value").?.integer);
    try std.testing.expectEqual(@as(i64, 16), aggs.get("cost").?.object.get("value").?.integer);
    const cursor = try Input.parse(a, "{\"search_after\":[\"t/YQ/MQ\"]}", false, "docs");
    const next = try run(a, raw, cursor, "a", "t/YQ/", "tenant_id", "docs", TestContext{});
    try std.testing.expect(std.mem.indexOf(u8, next, "t/YQ/MQ") == null);
    try std.testing.expectError(error.Forbidden, run(a, raw, q, "b", "t/YQ/", "tenant_id", "docs", TestContext{}));
    try std.testing.expectError(error.Forbidden, run(a, raw, q, "a", "t/Yg/", "tenant_id", "docs", TestContext{}));
    const traversal = try Input.parse(a,
        \\{"vector":[1,0],"exact":true,"anchor":"t/YQ/MQ","max_depth":1}
    , true, "docs");
    const graph = try run(a, raw, traversal, "a", "t/YQ/", "tenant_id", "docs", TestContext{});
    try std.testing.expect(std.mem.indexOf(u8, graph, "t/Yg/Mg") == null);
    try std.testing.expect(std.mem.indexOf(u8, graph, "t/YQ/Mg") != null);
}

/// Version two is a strict sequence of little-endian u16 byte-run
/// lengths and one repeated byte. Reject noncanonical or oversized runs
/// before applying any permission to a posting.
pub fn decodeVisibility(a: A, version: u8, encoded: S, rows: usize) !S {
    if (rows > 65536 or encoded.len > 10924) return error.Forbidden;
    const decoder = std.base64.standard.Decoder;
    const n = decoder.calcSizeForSlice(encoded) catch return error.Forbidden;
    const size = (rows + 7) / 8;
    if (n > size) return error.Forbidden;
    const raw = try a.alloc(u8, n);
    decoder.decode(raw, encoded) catch return error.Forbidden;
    const bits = switch (version) {
        1 => if (n == size) raw else return error.Forbidden,
        2 => blk: {
            if (n % 3 != 0 or n >= size) return error.Forbidden;
            const decoded = try a.alloc(u8, size);
            var offset: usize = 0;
            var i: usize = 0;
            while (i < n) : (i += 3) {
                const length = std.mem.readInt(u16, raw[i..][0..2], .little);
                if (length == 0 or length > size - offset or (offset > 0 and decoded[offset - 1] == raw[i + 2])) return error.Forbidden;
                @memset(decoded[offset..][0..length], raw[i + 2]);
                offset += length;
            }
            if (offset != size) return error.Forbidden;
            break :blk decoded;
        },
        else => return error.Forbidden,
    };
    if (rows % 8 != 0 and bits[size - 1] >> @intCast(rows % 8) != 0) return error.Forbidden;
    return bits;
}

test "visibility runs cannot overrun a directory or set its unused bits" {
    var region = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer region.deinit();
    const a = region.allocator();
    const full = try decodeVisibility(a, 2, "ACD/", 65536);
    try std.testing.expectEqual(@as(usize, 8192), full.len);
    try std.testing.expect(std.mem.allEqual(u8, full, 255));
    for ([_]S{ "AAD/", "AQD/", "ACD/", "//8/", "AgAAAgAA" }) |raw| try std.testing.expectError(error.Forbidden, decodeVisibility(a, 2, raw, 65535));
    try std.testing.expectError(error.Forbidden, decodeVisibility(a, 1, "Aw==", 1));
    try std.testing.expectError(error.Forbidden, decodeVisibility(a, 3, "AQ==", 1));
}

test "tenant posting keys share tokenizer and scoped angular projections" {
    var region = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer region.deinit();
    const a = region.allocator();
    const first = try terms(a, "Tea, tea!", .{ .string = "[1,0]" });
    const second = try terms(a, "TEA", try std.json.parseFromSliceLeaky(Json, a, "[2,0]", .{}));
    try std.testing.expectEqual(@as(usize, 5), first.count());
    for (first.keys()) |name| try std.testing.expect(second.contains(name));
    const opposite = try terms(a, null, .{ .string = "[-1,0]" });
    for (opposite.keys()) |name| try std.testing.expect(!first.contains(name));
}
