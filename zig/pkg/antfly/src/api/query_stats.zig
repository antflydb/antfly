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

//! Per-node query-pattern statistics and slow query log.
//!
//! A query's pattern is its table plus its shape: the set of top-level query
//! features it uses (full-text, semantic, filter, aggregations, ...). For
//! each pattern the node keeps counts, errors, a log2 latency histogram and
//! response bytes; queries over the slow threshold also enter a bounded ring.
//! Memory is fixed: patterns beyond the capacity fold into one overflow
//! pattern. Records hold table names, shapes and timings only, never query
//! bodies or results. Policies and the optimizer agent read these as
//! inputs; see `zig/POLICY_HOOKS.md`.
const std = @import("std");

/// Top-level query request fields that define a shape.
pub const Feature = enum(u4) {
    full_text_search,
    semantic_search,
    embeddings,
    query,
    filter_query,
    exclusion_query,
    graph_queries,
    tree_search,
    aggregations,
    count,
    order_by,
    reranker,
    join,
};

pub const Shape = u16;
/// The overflow pattern's shape: patterns that did not fit.
pub const overflow_shape: Shape = std.math.maxInt(Shape);

/// The shape of a JSON query body, from its top-level keys only. Values are
/// skipped without being decoded; a malformed body has the features read
/// before the error.
pub fn shapeOf(alloc: std.mem.Allocator, body: []const u8) Shape {
    var scanner = std.json.Scanner.initCompleteInput(alloc, body);
    defer scanner.deinit();
    var shape: Shape = 0;
    if ((scanner.next() catch return 0) != .object_begin) return 0;
    while (true) {
        const key: []const u8 = switch (scanner.nextAlloc(alloc, .alloc_if_needed) catch return shape) {
            .string => |k| k,
            .allocated_string => |k| blk: {
                defer alloc.free(k);
                if (std.meta.stringToEnum(Feature, k)) |f| shape |= @as(Shape, 1) << @backingInt(f);
                break :blk "";
            },
            else => return shape,
        };
        if (std.meta.stringToEnum(Feature, key)) |f| shape |= @as(Shape, 1) << @backingInt(f);
        scanner.skipValue() catch return shape;
    }
}

/// Feature names of a shape; "overflow" for the overflow pattern.
pub fn shapeNames(arena: std.mem.Allocator, shape: Shape) ![]const []const u8 {
    if (shape == overflow_shape) return arena.dupe([]const u8, &.{"overflow"});
    var names: std.ArrayList([]const u8) = .empty;
    inline for (comptime std.enums.values(Feature)) |f| {
        if (shape & (@as(Shape, 1) << @backingInt(f)) != 0) try names.append(arena, @tagName(f));
    }
    return names.toOwnedSlice(arena);
}

pub const max_indexes_per_query = 8;

/// Names in the body's top-level `indexes` array (at most
/// `max_indexes_per_query`), copied into `arena`.
pub fn indexesOf(arena: std.mem.Allocator, body: []const u8) []const []const u8 {
    var scanner = std.json.Scanner.initCompleteInput(arena, body);
    defer scanner.deinit();
    if ((scanner.next() catch return &.{}) != .object_begin) return &.{};
    while (true) {
        const key = switch (scanner.nextAlloc(arena, .alloc_if_needed) catch return &.{}) {
            .string, .allocated_string => |k| k,
            else => return &.{},
        };
        if (!std.mem.eql(u8, key, "indexes")) {
            scanner.skipValue() catch return &.{};
            continue;
        }
        if ((scanner.next() catch return &.{}) != .array_begin) return &.{};
        var names: std.ArrayList([]const u8) = .empty;
        while (names.items.len < max_indexes_per_query) {
            switch (scanner.nextAlloc(arena, .alloc_always) catch return names.items) {
                .allocated_string => |name| names.append(arena, name) catch return names.items,
                else => return names.items,
            }
        }
        return names.items;
    }
}

const name_cap = 128;
const buckets = 24;

fn bucketOf(latency_us: u64) usize {
    // Bucket 0 is under 1 ms; bucket b covers [2^(b-1), 2^b) ms.
    const ms = latency_us / 1000;
    if (ms == 0) return 0;
    return @min(buckets - 1, std.math.log2_int(u64, ms) + 1);
}

/// Upper bound in ms of bucket `b`.
fn bucketUpperMs(b: usize) u64 {
    return @as(u64, 1) << @intCast(b);
}

const Name = struct {
    buf: [name_cap]u8 = undefined,
    len: u8 = 0,

    fn set(n: *Name, s: []const u8) void {
        const v = if (s.len <= name_cap) s else s[0..name_cap];
        @memcpy(n.buf[0..v.len], v);
        n.len = @intCast(v.len);
    }
    fn get(n: *const Name) []const u8 {
        return n.buf[0..n.len];
    }
};

const Pattern = struct {
    table: Name = .{},
    shape: Shape = 0,
    count: u64 = 0,
    errors: u64 = 0,
    total_us: u64 = 0,
    max_us: u64 = 0,
    response_bytes: u64 = 0,
    histogram: [buckets]u64 = @splat(0),
};

/// Latency of queries naming an index, and recall@k from eval runs that
/// named it. A query naming several indexes counts its whole latency for each.
const IndexStat = struct {
    table: Name = .{},
    index: Name = .{},
    count: u64 = 0,
    errors: u64 = 0,
    total_us: u64 = 0,
    max_us: u64 = 0,
    histogram: [buckets]u64 = @splat(0),
    recall_samples: u64 = 0,
    /// Sum of recall@k in thousandths.
    recall_milli_sum: u64 = 0,
    last_recall_milli: u64 = 0,
};

pub const IndexSnapshot = struct {
    table: []const u8,
    index: []const u8,
    count: u64,
    errors: u64,
    mean_ms: f64,
    p50_ms: u64,
    p95_ms: u64,
    p99_ms: u64,
    recall_samples: u64,
    mean_recall: ?f64,
    last_recall: ?f64,
};

pub const SlowQuery = struct {
    table: Name = .{},
    shape: Shape = 0,
    latency_us: u64 = 0,
    status: u16 = 0,
    at_unix_s: i64 = 0,
    request_id: Name = .{},
};

pub const PatternSnapshot = struct {
    table: []const u8,
    shape: Shape,
    count: u64,
    errors: u64,
    mean_ms: f64,
    p50_ms: u64,
    p95_ms: u64,
    p99_ms: u64,
    max_ms: f64,
    response_bytes: u64,
};

pub const SlowSnapshot = struct {
    table: []const u8,
    shape: Shape,
    latency_ms: f64,
    status: u16,
    at_unix_s: i64,
    request_id: ?[]const u8,
};

pub const Snapshot = struct {
    patterns: []const PatternSnapshot,
    indexes: []const IndexSnapshot,
    slow_queries: []const SlowSnapshot,
    slow_threshold_ms: u64,
    slow_queries_total: u64,
    overflowed: bool,
};

pub const Stats = struct {
    pub const capacity = 512;
    pub const slow_capacity = 64;

    lock: std.atomic.Mutex = .unlocked,
    /// The final slot is the overflow pattern.
    patterns: [capacity]Pattern = undefined,
    len: usize = 0,
    overflowed: bool = false,
    slow: [slow_capacity]SlowQuery = undefined,
    slow_next: usize = 0,
    slow_total: u64 = 0,
    slow_threshold_us: u64 = 1_000_000,
    /// The final slot is the overflow index.
    indexes: [index_capacity]IndexStat = undefined,
    index_len: usize = 0,
    index_overflowed: bool = false,

    pub const index_capacity = 256;

    fn acquire(s: *Stats) void {
        while (!s.lock.tryLock()) std.atomic.spinLoopHint();
    }

    pub fn setSlowThresholdMs(s: *Stats, ms: u64) void {
        s.acquire();
        defer s.lock.unlock();
        s.slow_threshold_us = ms *| 1000;
    }

    fn find(s: *Stats, table: []const u8, shape: Shape) *Pattern {
        const t = if (table.len <= name_cap) table else table[0..name_cap];
        for (s.patterns[0..s.len]) |*p| {
            if (p.shape == shape and std.mem.eql(u8, p.table.get(), t)) return p;
        }
        if (s.len < capacity - 1) {
            const p = &s.patterns[s.len];
            p.* = .{ .shape = shape };
            p.table.set(t);
            s.len += 1;
            return p;
        }
        const o = &s.patterns[capacity - 1];
        if (!s.overflowed) {
            o.* = .{ .shape = overflow_shape };
            o.table.set("other");
            s.overflowed = true;
        }
        return o;
    }

    /// Records one query. `status` is the HTTP status; 0 when the request
    /// failed before a response.
    pub fn record(s: *Stats, table: []const u8, shape: Shape, latency_us: u64, status: u16, response_bytes: usize, request_id: []const u8, now_unix_s: i64) void {
        s.acquire();
        defer s.lock.unlock();
        const p = s.find(table, shape);
        p.count +|= 1;
        if (status == 0 or status >= 400) p.errors +|= 1;
        p.total_us +|= latency_us;
        p.max_us = @max(p.max_us, latency_us);
        p.response_bytes +|= response_bytes;
        p.histogram[bucketOf(latency_us)] +|= 1;
        if (latency_us >= s.slow_threshold_us) {
            const q = &s.slow[s.slow_next % slow_capacity];
            q.* = .{ .shape = shape, .latency_us = latency_us, .status = status, .at_unix_s = now_unix_s };
            q.table.set(table);
            q.request_id.set(request_id);
            s.slow_next +%= 1;
            s.slow_total +|= 1;
        }
    }

    fn findIndex(s: *Stats, table: []const u8, index: []const u8) *IndexStat {
        const t = if (table.len <= name_cap) table else table[0..name_cap];
        const i = if (index.len <= name_cap) index else index[0..name_cap];
        for (s.indexes[0..s.index_len]) |*x| {
            if (std.mem.eql(u8, x.index.get(), i) and std.mem.eql(u8, x.table.get(), t)) return x;
        }
        if (s.index_len < index_capacity - 1) {
            const x = &s.indexes[s.index_len];
            x.* = .{};
            x.table.set(t);
            x.index.set(i);
            s.index_len += 1;
            return x;
        }
        const o = &s.indexes[index_capacity - 1];
        if (!s.index_overflowed) {
            o.* = .{};
            o.table.set("other");
            o.index.set("other");
            s.index_overflowed = true;
        }
        return o;
    }

    /// Records one query's latency for each index it named.
    pub fn recordIndexes(s: *Stats, table: []const u8, indexes: []const []const u8, latency_us: u64, status: u16) void {
        if (indexes.len == 0) return;
        s.acquire();
        defer s.lock.unlock();
        for (indexes) |index| {
            const x = s.findIndex(table, index);
            x.count +|= 1;
            if (status == 0 or status >= 400) x.errors +|= 1;
            x.total_us +|= latency_us;
            x.max_us = @max(x.max_us, latency_us);
            x.histogram[bucketOf(latency_us)] +|= 1;
        }
    }

    /// Records recall@k (0-1) measured by an eval run against an index.
    pub fn recordRecall(s: *Stats, table: []const u8, index: []const u8, recall: f64) void {
        if (std.math.isNan(recall)) return;
        const milli: u64 = @intFromFloat(@round(std.math.clamp(recall, 0, 1) * 1000));
        s.acquire();
        defer s.lock.unlock();
        const x = s.findIndex(table, index);
        x.recall_samples +|= 1;
        x.recall_milli_sum +|= milli;
        x.last_recall_milli = milli;
    }

    fn histogramPercentile(histogram: *const [buckets]u64, count: u64, max_us: u64, pct: u64) u64 {
        if (count == 0) return 0;
        const target = (count * pct + 99) / 100;
        var seen: u64 = 0;
        for (histogram, 0..) |n, b| {
            seen += n;
            if (seen >= target) return @min(bucketUpperMs(b), (max_us + 999) / 1000);
        }
        return (max_us + 999) / 1000;
    }

    fn percentile(p: *const Pattern, pct: u64) u64 {
        return histogramPercentile(&p.histogram, p.count, p.max_us, pct);
    }

    /// Copies the stats, patterns by descending total time, slow queries
    /// newest first.
    pub fn snapshot(s: *Stats, arena: std.mem.Allocator) !Snapshot {
        const patterns = try arena.alloc(Pattern, capacity);
        const slow = try arena.alloc(SlowQuery, slow_capacity);
        const indexes = try arena.alloc(IndexStat, index_capacity);
        s.acquire();
        const index_total = s.index_len + @intFromBool(s.index_overflowed);
        @memcpy(indexes[0..s.index_len], s.indexes[0..s.index_len]);
        if (s.index_overflowed) indexes[s.index_len] = s.indexes[index_capacity - 1];
        const n = s.len;
        const overflowed = s.overflowed;
        @memcpy(patterns[0..n], s.patterns[0..n]);
        if (overflowed) patterns[n] = s.patterns[capacity - 1];
        const slow_total = s.slow_total;
        const slow_next = s.slow_next;
        const threshold = s.slow_threshold_us;
        const slow_n = @min(slow_total, slow_capacity);
        for (0..slow_n) |i| slow[i] = s.slow[(slow_next -% 1 -% i) % slow_capacity];
        s.lock.unlock();

        const total = n + @intFromBool(overflowed);
        std.mem.sort(Pattern, patterns[0..total], {}, struct {
            fn lt(_: void, a: Pattern, b: Pattern) bool {
                return a.total_us > b.total_us;
            }
        }.lt);
        const out = try arena.alloc(PatternSnapshot, total);
        for (patterns[0..total], out) |*p, *o| o.* = .{
            .table = try arena.dupe(u8, p.table.get()),
            .shape = p.shape,
            .count = p.count,
            .errors = p.errors,
            .mean_ms = if (p.count == 0) 0 else @as(f64, @floatFromInt(p.total_us)) / @as(f64, @floatFromInt(p.count)) / 1000.0,
            .p50_ms = percentile(p, 50),
            .p95_ms = percentile(p, 95),
            .p99_ms = percentile(p, 99),
            .max_ms = @as(f64, @floatFromInt(p.max_us)) / 1000.0,
            .response_bytes = p.response_bytes,
        };
        const slow_out = try arena.alloc(SlowSnapshot, slow_n);
        for (slow[0..slow_n], slow_out) |*q, *o| o.* = .{
            .table = try arena.dupe(u8, q.table.get()),
            .shape = q.shape,
            .latency_ms = @as(f64, @floatFromInt(q.latency_us)) / 1000.0,
            .status = q.status,
            .at_unix_s = q.at_unix_s,
            .request_id = if (q.request_id.len == 0) null else try arena.dupe(u8, q.request_id.get()),
        };
        std.mem.sort(IndexStat, indexes[0..index_total], {}, struct {
            fn lt(_: void, a: IndexStat, b: IndexStat) bool {
                return a.total_us > b.total_us;
            }
        }.lt);
        const index_out = try arena.alloc(IndexSnapshot, index_total);
        for (indexes[0..index_total], index_out) |*x, *o| o.* = .{
            .table = try arena.dupe(u8, x.table.get()),
            .index = try arena.dupe(u8, x.index.get()),
            .count = x.count,
            .errors = x.errors,
            .mean_ms = if (x.count == 0) 0 else @as(f64, @floatFromInt(x.total_us)) / @as(f64, @floatFromInt(x.count)) / 1000.0,
            .p50_ms = histogramPercentile(&x.histogram, x.count, x.max_us, 50),
            .p95_ms = histogramPercentile(&x.histogram, x.count, x.max_us, 95),
            .p99_ms = histogramPercentile(&x.histogram, x.count, x.max_us, 99),
            .recall_samples = x.recall_samples,
            .mean_recall = if (x.recall_samples == 0) null else @as(f64, @floatFromInt(x.recall_milli_sum)) / @as(f64, @floatFromInt(x.recall_samples)) / 1000.0,
            .last_recall = if (x.recall_samples == 0) null else @as(f64, @floatFromInt(x.last_recall_milli)) / 1000.0,
        };
        return .{ .patterns = out, .indexes = index_out, .slow_queries = slow_out, .slow_threshold_ms = threshold / 1000, .slow_queries_total = slow_total, .overflowed = overflowed };
    }

    /// Patterns of one table, for policy inputs.
    pub fn tableTotals(s: *Stats, table: []const u8) struct { queries: u64, errors: u64, total_us: u64 } {
        s.acquire();
        defer s.lock.unlock();
        var q: u64 = 0;
        var e: u64 = 0;
        var t: u64 = 0;
        for (s.patterns[0..s.len]) |*p| if (std.mem.eql(u8, p.table.get(), table)) {
            q +|= p.count;
            e +|= p.errors;
            t +|= p.total_us;
        };
        return .{ .queries = q, .errors = e, .total_us = t };
    }

    pub fn reset(s: *Stats) void {
        s.acquire();
        defer s.lock.unlock();
        s.len = 0;
        s.overflowed = false;
        s.slow_next = 0;
        s.slow_total = 0;
        s.index_len = 0;
        s.index_overflowed = false;
    }
};

/// Process-wide statistics for public table queries on this node.
pub var shared: Stats = .{};

// ---------------------------------------------------------------- tests

const testing = std.testing;

test "query stats shape reads top-level features only" {
    const shape = shapeOf(testing.allocator,
        \\{"full_text_search":{"match":"x","semantic_search":"ignored"},"filter_query":{"term":"a"},"limit":10,"aggregations":{"x":{}},"unknown":[1,2]}
    );
    const names = try shapeNames(testing.allocator, shape);
    defer testing.allocator.free(names);
    try testing.expectEqual(@as(usize, 3), names.len);
    try testing.expectEqualStrings("full_text_search", names[0]);
    try testing.expectEqualStrings("filter_query", names[1]);
    try testing.expectEqualStrings("aggregations", names[2]);
    try testing.expectEqual(@as(Shape, 0), shapeOf(testing.allocator, "not json"));
    // Escaped keys are decoded before matching.
    try testing.expect(shapeOf(testing.allocator, "{\"coun\\u0074\":true}") != 0);
}

test "query stats aggregate patterns, percentiles, slow log and overflow" {
    var arena_impl = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena_impl.deinit();
    const arena = arena_impl.allocator();
    const stats = try testing.allocator.create(Stats);
    defer testing.allocator.destroy(stats);
    stats.* = .{};
    stats.setSlowThresholdMs(100);
    for (0..98) |_| stats.record("docs", 1, 3_000, 200, 10, "", 0);
    stats.record("docs", 1, 250_000, 200, 10, "req-1", 7);
    stats.record("docs", 1, 900_000, 500, 10, "req-2", 8);
    const snap = try stats.snapshot(arena);
    try testing.expectEqual(@as(usize, 1), snap.patterns.len);
    const p = snap.patterns[0];
    try testing.expectEqual(@as(u64, 100), p.count);
    try testing.expectEqual(@as(u64, 1), p.errors);
    try testing.expectEqual(@as(u64, 4), p.p50_ms);
    try testing.expectEqual(@as(u64, 256), p.p99_ms);
    try testing.expectEqual(@as(f64, 900), p.max_ms);
    try testing.expectEqual(@as(usize, 2), snap.slow_queries.len);
    try testing.expectEqualStrings("req-2", snap.slow_queries[0].request_id.?);
    try testing.expectEqual(@as(u16, 500), snap.slow_queries[0].status);

    for (0..Stats.capacity + 5) |i| {
        var buf: [16]u8 = undefined;
        stats.record(std.fmt.bufPrint(&buf, "t{d}", .{i}) catch unreachable, 2, 1_000, 200, 0, "", 0);
    }
    const full = try stats.snapshot(arena);
    try testing.expect(full.overflowed);
    try testing.expectEqual(@as(usize, Stats.capacity), full.patterns.len);
    try testing.expectEqual(@as(u64, 100), stats.tableTotals("docs").queries);
}

test "query stats track latency and eval recall per index" {
    var arena_impl = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena_impl.deinit();
    const arena = arena_impl.allocator();
    const names = indexesOf(arena,
        \\{"semantic_search":"x","indexes":["emb","emb_\u0032"],"limit":3}
    );
    try testing.expectEqual(@as(usize, 2), names.len);
    try testing.expectEqualStrings("emb_2", names[1]);
    try testing.expectEqual(@as(usize, 0), indexesOf(arena, "{\"indexes\":\"emb\"}").len);
    try testing.expectEqual(@as(usize, 0), indexesOf(arena, "[]").len);

    const s = try testing.allocator.create(Stats);
    defer testing.allocator.destroy(s);
    s.* = .{};
    s.recordIndexes("docs", names, 3_000, 200);
    s.recordIndexes("docs", names[0..1], 9_000, 500);
    s.recordRecall("docs", "emb", 0.75);
    s.recordRecall("docs", "emb", 1.0);
    const snap = try s.snapshot(arena);
    try testing.expectEqual(@as(usize, 2), snap.indexes.len);
    const emb = snap.indexes[0];
    try testing.expectEqualStrings("emb", emb.index);
    try testing.expectEqual(@as(u64, 2), emb.count);
    try testing.expectEqual(@as(u64, 1), emb.errors);
    try testing.expectEqual(@as(f64, 6), emb.mean_ms);
    try testing.expectEqual(@as(u64, 2), emb.recall_samples);
    try testing.expectApproxEqAbs(@as(f64, 0.875), emb.mean_recall.?, 1e-9);
    try testing.expectEqual(@as(f64, 1), emb.last_recall.?);
    try testing.expect(snap.indexes[1].mean_recall == null);
    s.reset();
    try testing.expectEqual(@as(usize, 0), (try s.snapshot(arena)).indexes.len);
}
