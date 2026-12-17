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

//! Test-only append-only HBC layout experiment. No production routing changes.
const std = @import("std");
const hbc = @import("hbc_adapter.zig");
const platform = @import("antfly_platform");
const Directory = @import("../common/test_directory.zig").TestDirectory;
const now = platform.time.monotonicNs;
const io = std.testing.io;
const k = 100;
const Top = [k]u64;
const Mode = enum { incremental, bulk, segmented };

const Hit = struct {
    id: u64,
    distance: f32,
    fn less(_: void, a: Hit, b: Hit) bool {
        return a.distance < b.distance or (a.distance == b.distance and a.id < b.id);
    }
};

const Data = struct {
    rows: usize,
    dims: usize,
    train: []f32,
    queries: []f32,
    truth: []Top,

    fn init(alloc: std.mem.Allocator, rows: usize, dims: usize, count: usize) !Data {
        if (rows < 4 * k or rows > 5_000_000 or dims < 2 or dims > 1536 or count == 0 or count > 1000) return error.BadShape;
        const train = try alloc.alloc(f32, rows * dims);
        errdefer alloc.free(train);
        const queries = try alloc.alloc(f32, count * dims);
        errdefer alloc.free(queries);
        return .{ .rows = rows, .dims = dims, .train = train, .queries = queries, .truth = try alloc.alloc(Top, count) };
    }
    fn deinit(self: Data, alloc: std.mem.Allocator) void {
        alloc.free(self.truth);
        alloc.free(self.queries);
        alloc.free(self.train);
    }
    fn synthetic(alloc: std.mem.Allocator) !Data {
        const data = try init(alloc, 1024, 64, 16);
        errdefer data.deinit(alloc);
        var rand = std.Random.DefaultPrng.init(42);
        for ([_][]f32{ data.train, data.queries }) |values| {
            for (values) |*v| v.* = rand.random().float(f32) * 2 - 1;
        }
        const hits = try alloc.alloc(Hit, data.rows);
        defer alloc.free(hits);
        for (data.truth, 0..) |*truth, q| {
            const query = data.queries[q * data.dims ..][0..data.dims];
            for (hits, 0..) |*hit, i| {
                const vector = data.train[i * data.dims ..][0..data.dims];
                var dot: f64 = 0;
                var norm: f64 = 0;
                for (query, vector) |x, y| {
                    dot += @as(f64, x) * y;
                    norm += @as(f64, y) * y;
                }
                // The query norm is constant within this ranking.
                hit.* = .{ .id = i + 1, .distance = @floatCast(-dot / @sqrt(norm)) };
            }
            std.mem.sort(Hit, hits, {}, Hit.less);
            for (truth, hits[0..k]) |*id, hit| id.* = hit.id;
        }
        return data;
    }
    fn load(alloc: std.mem.Allocator, path: []const u8) !Data {
        if (@import("builtin").cpu.arch.endian() != .little) return error.UnsupportedEndian;
        const file = try std.Io.Dir.cwd().openFile(io, path, .{});
        defer file.close(io);
        var header: [4]u32 = undefined;
        if (try file.readPositionalAll(io, std.mem.asBytes(&header), 0) != 16 or header[0] != 0x31434248) return error.InvalidHeader;
        const size = 16 +| (@as(u64, header[1]) + header[3]) *| header[2] *| 4 +| @as(u64, header[3]) * @sizeOf(Top);
        if ((try file.stat(io)).size != size) return error.BadSize;
        const data = try init(alloc, header[1], header[2], header[3]);
        errdefer data.deinit(alloc);
        var pos: u64 = 16;
        for ([_][]u8{ std.mem.sliceAsBytes(data.train), std.mem.sliceAsBytes(data.queries), std.mem.sliceAsBytes(data.truth) }) |bytes| {
            if (try file.readPositionalAll(io, bytes, pos) != bytes.len) return error.ShortRead;
            pos += bytes.len;
        }
        for (data.truth) |truth| for (truth, 0..) |id, i| {
            if (id == 0 or id > data.rows or std.mem.indexOfScalar(u64, truth[0..i], id) != null) return error.BadOracle;
        };
        return data;
    }
};

fn rank(indexes: []hbc.HBCIndex, query: []const f32, rows: usize) !Top {
    var candidates: [4 * k]Hit = undefined;
    for (indexes, 0..) |*idx, i| {
        var result = try idx.searchWithRequest(.{ .query = query, .k = k, .search_effort = 0.5 });
        defer result.deinit();
        if (result.getHits().len != k) return error.ShortRanking;
        for (result.getHits(), 0..) |hit, j| {
            const id = hit.vector_id;
            if (id <= i * rows / indexes.len or id > (i + 1) * rows / indexes.len or !std.math.isFinite(hit.distance)) return error.InvalidSegmentHit;
            for (candidates[i * k ..][0..j]) |prior| if (prior.id == id) return error.DuplicateHit;
            candidates[i * k + j] = .{ .id = id, .distance = hit.distance };
        }
    }
    std.mem.sort(Hit, candidates[0 .. indexes.len * k], {}, Hit.less);
    var ids: Top = undefined;
    for (&ids, candidates[0..k]) |*id, hit| id.* = hit.id;
    return ids;
}

fn measure(alloc: std.mem.Allocator, data: Data, mode: Mode) !void {
    const count: usize = if (mode == .segmented) 4 else 1;
    const dirs = try alloc.alloc(Directory, count);
    defer alloc.free(dirs);
    var created: usize = 0;
    defer for (dirs[0..created]) |*dir| dir.cleanup();
    const indexes = try alloc.alloc(hbc.HBCIndex, count);
    defer alloc.free(indexes);
    var opened: usize = 0;
    defer for (indexes[0..opened]) |*idx| idx.close();
    const items = try alloc.alloc(hbc.BatchInsertItem, data.rows);
    defer alloc.free(items);
    for (items, 0..) |*item, i| item.* = .{ .vector_id = i + 1, .vector = data.train[i * data.dims ..][0..data.dims] };
    const config: hbc.HBCConfig = .{ .dims = @intCast(data.dims), .metric = .cosine, .leaf_size = 128, .branching_factor = 128, .quantization_bits = 4, .use_random_ortho_trans = true, .storage_backend = .lsm };
    const expected = try alloc.alloc(Top, data.truth.len);
    defer alloc.free(expected);
    const times = try alloc.alloc(u64, data.truth.len);
    defer alloc.free(times);
    const start = now();
    var first: u64 = 0;
    for (indexes, dirs, 0..) |*idx, *dir, i| {
        dir.* = try Directory.init("segmented-hbc");
        created += 1;
        idx.* = try hbc.HBCIndex.open(alloc, dir.path().ptr, config);
        opened += 1;
        const part = items[i * items.len / count .. (i + 1) * items.len / count];
        if (mode == .incremental) {
            var offset: usize = 0;
            while (offset < part.len) : (offset += 128) {
                try idx.batchInsertWithMetadata(part[offset..@min(offset + 128, part.len)]);
                if (offset == 0) first = now() - start;
            }
        } else {
            try idx.bulkBuildWithMetadata(part);
            if (i == 0) first = now() - start;
        }
    }
    const built = now() - start;
    var correct: usize = 0;
    for (data.truth, 0..) |truth, q| {
        const begin = now();
        expected[q] = try rank(indexes, data.queries[q * data.dims ..][0..data.dims], data.rows);
        times[q] = now() - begin;
        for (expected[q]) |id| correct += @intFromBool(std.mem.indexOfScalar(u64, &truth, id) != null);
    }
    std.mem.sort(u64, times, {}, std.sort.asc(u64));
    const closing = now();
    for (indexes) |*idx| idx.close();
    opened = 0;
    const opening = now();
    for (indexes, dirs) |*idx, *dir| {
        idx.* = try hbc.HBCIndex.open(alloc, dir.path().ptr, config);
        opened += 1;
    }
    const reopened = now();
    for (expected, 0..) |ids, q| {
        const actual = try rank(indexes, data.queries[q * data.dims ..][0..data.dims], data.rows);
        try std.testing.expectEqualSlices(u64, &ids, &actual);
    }
    if (correct == 0) return error.NoOracleMatches;
    std.debug.print("segment_trial mode={s} rows={} dims={} queries={} segments={} first_batch_ns={} build_ns={} p50_ns={} p95_ns={} close_ns={} reopen_ns={} recall_hits={} recall_total={} restart_changes=0\n", .{ @tagName(mode), data.rows, data.dims, data.truth.len, count, first, built, times[(times.len - 1) / 2], times[(times.len * 95 - 1) / 100], opening - closing, reopened - opening, correct, data.truth.len * k });
}

pub fn run() !void {
    var state: @import("test_allocator.zig").TestAllocator = .{};
    defer state.deinit();
    const alloc = state.allocator();
    const data = if (platform.env.getenv("ANTFLY_SEGMENT_FIXTURE")) |path| try Data.load(alloc, path) else try Data.synthetic(alloc);
    defer data.deinit(alloc);
    const only = platform.env.getenv("ANTFLY_SEGMENT_MODE");
    if (only) |value| return measure(alloc, data, std.meta.stringToEnum(Mode, value) orelse return error.InvalidMode);
    for ([_]Mode{ .incremental, .bulk, .segmented }) |mode| try measure(alloc, data, mode);
}
