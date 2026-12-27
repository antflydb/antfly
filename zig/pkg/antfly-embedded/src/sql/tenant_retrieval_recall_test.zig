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

//! Deterministic recall experiment for the scoped angular index. The
//! reference reranks the entire eligible set. No data downloads required.
const std = @import("std");
const engine = @import("tenant_retrieval.zig");
const Json = std.json.Value;
const Context = struct {
    pub fn ensureActive(_: @This()) !void {}
};
test "scoped angular recall against exact cosine over a deterministic matrix" {
    var data = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer data.deinit();
    const a = data.allocator();
    var random = std.Random.DefaultPrng.init(42);
    const rng = random.random();
    var rows: [512][]const Json = undefined;
    for (&rows, 0..) |*row, i| {
        const key = try std.fmt.allocPrint(a, "e{d}", .{i});
        var vector: [16]f64 = undefined;
        for (&vector) |*v| v.* = rng.float(f64) * 2 - 1;
        const encoded = try std.json.Stringify.valueAlloc(a, vector, .{});
        const cells = try a.alloc(Json, 7);
        for (cells, [_][]const u8{ "t", "red", key, key, key, encoded, "[]" }) |*cell, s| cell.* = .{ .string = s };
        row.* = cells;
    }
    var scratch = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer scratch.deinit();
    var hits: usize = 0;
    var inspected: usize = 0;
    var fallback: usize = 0;
    var peak_bytes: usize = 0;
    for (0..100) |_| {
        _ = scratch.reset(.retain_capacity);
        var query: [16]f64 = undefined;
        for (&query) |*v| v.* = rng.float(f64) * 2 - 1;
        const actual = try engine.search(scratch.allocator(), .{ .vector = &query, .k = 10 }, "t", "red", &rows, Context{});
        peak_bytes = @max(peak_bytes, scratch.queryCapacity());
        var reference_arena = std.heap.ArenaAllocator.init(std.testing.allocator);
        defer reference_arena.deinit();
        const truth = try engine.search(reference_arena.allocator(), .{ .vector = &query, .k = 10, .exact = true }, "t", "red", &rows, Context{});
        try std.testing.expectEqual(@as(usize, 10), actual.hits.len);
        if (actual.exact) fallback += 1;
        inspected += actual.candidates;
        for (actual.hits) |item| {
            for (truth.hits) |reference| {
                if (std.mem.eql(u8, item.entity_id, reference.entity_id)) {
                    try std.testing.expectEqual(item.score, reference.score);
                    hits += 1;
                    break;
                }
            }
        }
    }
    std.debug.print("tenant_recall queries=100 k=10 hits={d}/1000 candidates={d}/51200 fallback={d} peak_scratch_bytes={d}\n", .{ hits, inspected, fallback, peak_bytes });
    try std.testing.expect(hits >= 900);
    try std.testing.expect(inspected < 40000);
    try std.testing.expectEqual(@as(usize, 0), fallback);
}

test "full audiences refuse partial results and support deterministic exact fallback" {
    var data = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer data.deinit();
    const a = data.allocator();
    const rows = try a.alloc([]const Json, engine.row_limit);
    for (rows, 0..) |*row, i| {
        const id = try std.fmt.allocPrint(a, "source-{d}", .{i});
        const cells = try a.alloc(Json, 7);
        for (cells, [_][]const u8{ "t", "red", id, id, id, "[-1,0]", "[]" }) |*cell, s| cell.* = .{ .string = s };
        row.* = cells;
    }
    const req: engine.Request = .{ .vector = &.{ 1, 0 }, .k = 100 };
    try std.testing.expectError(error.SqlProgramLimitExceeded, engine.search(a, req, "t", "red", rows, Context{}));
    const max = rows[0 .. engine.row_limit - 1];
    var scratch = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer scratch.deinit();
    // Antipodal vectors miss every bucket, forcing exact fallback.
    const result = try engine.search(scratch.allocator(), req, "t", "red", max, Context{});
    try std.testing.expect(result.exact);
    try std.testing.expectEqual(max.len, result.candidates);
    try std.testing.expectEqual(@as(usize, 100), result.hits.len);
    try std.testing.expectEqualStrings("source-0", result.hits[0].entity_id);
    try std.testing.expectEqual(@as(f64, -1), result.hits[0].score);
    std.debug.print("tenant_limit rows={d} fallback={} scratch_bytes={d}\n", .{ max.len, result.exact, scratch.queryCapacity() });

    const Stopped = struct {
        pub fn ensureActive(_: @This()) !void {
            return error.Canceled;
        }
    };
    try std.testing.expectError(error.Canceled, engine.search(a, req, "t", "red", max, Stopped{}));
    const duplicate = [_][]const Json{ rows[0], rows[0] };
    try std.testing.expectError(error.InvalidSqlParameters, engine.search(a, req, "t", "red", &duplicate, Context{}));
}

test "published postings exceed the SQL result cap and track retractions by original ordinal" {
    var source = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer source.deinit();
    const a = source.allocator();
    const rows = try a.alloc([]const Json, 10000);
    const mask = try a.alloc(engine.Match, rows.len);
    for (rows, mask, 0..) |*row, *match, i| {
        const id = try std.fmt.allocPrint(a, "e{d}", .{i});
        const label = if (i == 9999) "handbook" else "other";
        const cells = try a.alloc(Json, 7);
        for (cells, [_][]const u8{ "t", "red", id, id, label, "[1,0]", "[]" }) |*cell, s| cell.* = .{ .string = s };
        row.* = cells;
        match.* = .{ .angular = i % 2 == 0, .text = i == 9999 };
    }
    var scratch = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer scratch.deinit();
    const req: engine.Request = .{ .vector = &.{ 1, 0 }, .text = "handbook", .k = 5 };
    const result = try engine.run(scratch.allocator(), req, "t", "red", &.{ "e0", "e1" }, rows, mask, Context{});
    try std.testing.expectEqual(@as(usize, 9998), result.eligible);
    try std.testing.expectEqual(@as(usize, 5000), result.candidates);
    try std.testing.expectEqualStrings("e9999", result.hits[0].entity_id);
    try std.testing.expectEqual(@as(f64, 2), result.hits[0].score);
    try std.testing.expect(!result.exact);
    try std.testing.expect(scratch.queryCapacity() < 128 << 20);
    std.debug.print("tenant_published rows={d} eligible={d} candidates={d} scratch_bytes={d}\n", .{ rows.len, result.eligible, result.candidates, scratch.queryCapacity() });
}

test "vector block bounds keep evidence ties and graph reachability and choose fallback before reading" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const Provider = struct {
        seen: u8 = 0,
        fn load(ptr: *anyopaque, i: usize) ![]const f64 {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            const bit = @as(u8, 1) << @intCast(i);
            if (self.seen >= bit) return error.RepeatedOrOutOfOrderLoad;
            self.seen |= bit;
            return if (i == 4) &.{ -1, 0 } else &.{ 1, 0 };
        }
    };
    var vectors: Provider = .{};
    const reader = engine.Vectors{ .ptr = &vectors, .load = Provider.load };
    var rows: [6][]const Json = undefined;
    for ([_][5][]const u8{
        .{ "r", "root", "seed", "/4A=", "[\"b\",\"a\",\"c\"]" },
        .{ "b", "b", "second", "/4A=", "[]" },
        .{ "z", "a", "late", "/4A=", "[]" },
        .{ "a", "a", "first", "/4A=", "[]" },
        .{ "c", "c", "other", "AYA=", "[]" },
        .{ "x", "hidden", "unreachable", "/4A=", "[]" },
    }, &rows) |fields, *row| {
        const cells = try a.alloc(Json, 7);
        cells[0] = .{ .string = "t" };
        cells[1] = .{ .string = "red" };
        for (cells[2..], fields) |*cell, v| cell.* = .{ .string = v };
        row.* = cells;
    }
    var selected: [6]engine.Match = @splat(.{ .angular = true });
    const req: engine.Request = .{ .vector = &.{ 1, 0 }, .k = 1, .anchor = "root", .max_depth = 1 };
    const result = try engine.runPaged(a, req, "t", "red", &.{}, &rows, &selected, reader, Context{});
    try std.testing.expectEqual(3, result.eligible);
    try std.testing.expectEqual(3, result.candidates);
    try std.testing.expectEqual(0b001110, vectors.seen);
    try std.testing.expectEqualStrings("first", result.hits[0].label);
    try std.testing.expectEqual(2, result.hits[0].evidence.len);
    vectors.seen = 0;
    @memset(&selected, .{});
    const fallback = try engine.runPaged(a, req, "t", "red", &.{"a"}, &rows, &selected, reader, Context{});
    try std.testing.expect(fallback.exact);
    try std.testing.expectEqual(0b010110, vectors.seen);
    try std.testing.expectEqualStrings("late", fallback.hits[0].label);
    vectors.seen = 0;
    const withdrawn = try engine.runPaged(a, req, "t", "red", &.{"r"}, &rows, &selected, reader, Context{});
    try std.testing.expectEqual(0, withdrawn.eligible);
    try std.testing.expectEqual(0, vectors.seen);
}

test "paged cosine bounds agree with exhaustive ranking over the same candidate pool" {
    const Provider = struct {
        vectors: [300][19]f64 = undefined,
        loads: usize = 0,
        fn load(ptr: *anyopaque, ordinal: usize) ![]const f64 {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.loads += 1;
            return &self.vectors[ordinal];
        }
    };
    var reader: Provider = .{};
    var data = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer data.deinit();
    const a = data.allocator();
    var random = std.Random.DefaultPrng.init(181);
    const rng = random.random();
    const selected: [300]engine.Match = @splat(.{ .angular = true, .text = true });
    var rows: [300][]const Json = undefined;
    for (&rows, &reader.vectors, 0..) |*row, *v, i| {
        var sum: f64 = 0;
        for (v) |*x| {
            x.* = rng.float(f64) * 2 - 1;
            sum += x.* * x.*;
        }
        var codes: [19]u8 = undefined;
        for (v, &codes) |x, *code| code.* = @intFromFloat(128 + @round(127 * x / @sqrt(sum)));
        const encoder = std.base64.standard.Encoder;
        const encoded = encoder.encode(try a.alloc(u8, encoder.calcSize(codes.len)), &codes);
        const id = try std.fmt.allocPrint(a, "e{d}", .{i});
        const key = try std.fmt.allocPrint(a, "k{d}", .{i % 179});
        const cells = try a.alloc(Json, 7);
        for (cells, [_][]const u8{ "t", "red", id, key, if (i % 7 == 0) "term" else "x", encoded, "[]" }) |*cell, s| cell.* = .{ .string = s };
        row.* = cells;
    }
    for (0..30) |i| {
        var scratch = std.heap.ArenaAllocator.init(std.testing.allocator);
        defer scratch.deinit();
        var q: [19]f64 = undefined;
        for (&q) |*x| x.* = rng.float(f64) * 2 - 1;
        var req: engine.Request = .{ .vector = &q, .k = 9, .text = if (i % 2 == 0) "term" else null };
        const provider = engine.Vectors{ .ptr = &reader, .load = Provider.load };
        reader.loads = 0;
        const got = try engine.runPaged(scratch.allocator(), req, "t", "red", &.{ "e1", "e2" }, &rows, &selected, provider, Context{});
        try std.testing.expect(reader.loads < 50);
        req.exact = true;
        const oracle = try engine.runPaged(scratch.allocator(), req, "t", "red", &.{ "e1", "e2" }, &rows, &selected, provider, Context{});
        try std.testing.expectEqualDeep(oracle.hits, got.hits);
    }
}
