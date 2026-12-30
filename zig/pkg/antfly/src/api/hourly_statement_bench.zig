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
const db_mod = @import("antfly_source_root").antfly_sources.selected_db;
const TestDirectory = @import("antfly_local_sources").common_test_directory.TestDirectory;
const query_api = @import("antfly_local_sources").api_query;
const sc = @import("search_cohort.zig");
const Group = @import("local_search_cohort.zig").Group(db_mod.DB, db_mod.types.SearchRequest);
const time = @import("antfly_platform").time;
const a = std.heap.smp_allocator;
const rows = 120_000;

const Clock = struct {
    wall: u64,
    cpu: u64,
    fn now() !Clock {
        var ts: std.posix.timespec = undefined;
        if (std.posix.errno(std.posix.system.clock_gettime(.PROCESS_CPUTIME_ID, &ts)) != .SUCCESS) return error.NoProcessClock;
        return .{ .wall = time.monotonicNs(), .cpu = @intCast(@as(i128, ts.sec) * std.time.ns_per_s + ts.nsec) };
    }
    fn report(start: Clock, phase: []const u8, n: usize, i: usize, worker: u64, commits: usize) !void {
        const end = try now();
        std.debug.print("hourly_bench mode={s} phase={s} shards={d} rows={d} sample={d} wall_ns={d} process_cpu_ns={d} fold_cpu_ns={d} commits={d}\n", .{ @tagName(@import("builtin").mode), phase, n, rows, i, end.wall - start.wall, end.cpu - start.cpu, worker, commits });
    }
};

const Measured = struct {
    pin: *db_mod.DB.RankedStatement,
    cpu: u64 = 0,
    pub fn temporalReduceTraced(self: *@This(), alloc: std.mem.Allocator, body: ?[]const u8, context: @import("antfly_local_sources").api_query_contract.operation_trace.Context) ![]u8 {
        const begin = time.threadCpuNs() orelse return error.NoThreadClock;
        const data = try self.pin.temporalReduceTraced(alloc, body, context);
        self.cpu = (time.threadCpuNs() orelse return error.NoThreadClock) - begin;
        return data;
    }
};
const Writer = struct {
    db: *db_mod.DB,
    stop: std.atomic.Value(bool) = .init(false),
    commits: std.atomic.Value(usize) = .init(0),
    failure: ?anyerror = null,
    fn run(self: *Writer) void {
        var key: [16]u8 = undefined;
        var i: usize = 0;
        while (!self.stop.load(.acquire)) : (i += 1) {
            const id = std.fmt.bufPrint(&key, "k{d:0>8}", .{i % 7500}) catch unreachable;
            self.db.batch(.{ .writes = &.{.{ .key = id, .value =
                \\{"at":"2026-12-01T01:00:00Z","other":"2026-12-01T01:00:00Z"}
            }}, .sync_level = .full_index }) catch |err| {
                self.failure = err;
                return;
            };
            _ = self.commits.fetchAdd(1, .release);
        }
    }
};

pub fn run(comptime Runner: type, n: usize) !void {
    var io = std.Io.Threaded.init(a, .{ .async_limit = .limited(4) });
    defer io.deinit();
    var parsed = try query_api.parsePublicQueryRequest(a, null, "docs",
        \\{"limit":0,"count":true,"profile":true,"aggregations":{"h":{"type":"date_histogram","field":"at","calendar_interval":"hour","min_doc_count":1}},"filter_query":{"term":{"path":"/other","value":"2026-12-01T00:00:00Z"}},"exclusion_query":{"term":{"path":"/other","value":"2026-12-01T01:00:00Z"}}}
    );
    defer parsed.deinit(a);
    var shard = try @import("table_reads.zig").rankedShardRequest(a, parsed.req) orelse return error.MissingWindow;
    // The public planner caps a single owner at 100k candidates. Measure
    // storage at the same total cardinality without changing that policy.
    if (n == 1) shard.limit = rows;
    const stores = try a.alloc(db_mod.DB, n);
    defer a.free(stores);
    var paths: [16]TestDirectory = undefined;
    var ids: [16]u64 = undefined;
    var groups: [16]Group = undefined;
    var participants: [16]sc.Participant(db_mod.DB.RankedStatement) = undefined;
    var opened: usize = 0;
    defer for (stores[0..opened], paths[0..opened]) |*db, *path| {
        db.close();
        path.cleanup();
    };
    for (stores, 0..) |*db, j| {
        ids[j] = 21 + j;
        paths[j] = try TestDirectory.init("hourly-bench");
        db.* = db_mod.DB.open(a, paths[j].path(), .{ .identity_namespace = .{ .table_id = 7, .shard_id = ids[j], .range_id = ids[j] }, .start_optional_runtimes = false, .start_index_workers = false }) catch |err| {
            paths[j].cleanup();
            return err;
        };
        opened += 1;
        groups[j] = .{ .db = db, .request = &shard, .group_id = ids[j], .table_id = 7, .topology_epoch = 5 };
        participants[j] = groups[j].participant();
        for (0..rows / n / 500) |chunk| {
            var keys: [500][16]u8 = undefined;
            var values: [500][96]u8 = undefined;
            var writes: [500]db_mod.types.BatchWrite = undefined;
            for (&writes, 0..) |*write, k| {
                const id = j * (rows / n) + 500 * chunk + k;
                write.* = .{ .key = try std.fmt.bufPrint(&keys[k], "k{d:0>8}", .{id}), .value = try std.fmt.bufPrint(&values[k],
                    \\{{"at":"2026-12-01T{d:0>2}:00:00Z","other":"2026-12-01T00:00:00Z"}}
                , .{id % 24}) };
            }
            try db.batch(.{ .writes = &writes, .sync_level = .full_index });
        }
    }
    for (0..21) |i| {
        const start = try Clock.now();
        var pins = try sc.acquireRouted(db_mod.DB.RankedStatement, a, participants[0..n], ids[0..n], .{ .table_id = 7, .topology_epoch = 5 });
        defer pins.deinit();
        try start.report("local_acquire", n, i, 0, 0);
        if (i != 20) continue;
        var writer = Writer{ .db = &stores[0] };
        for (0..if (n == 1) @as(usize, 1) else 2) |mixed| {
            const thread = if (mixed == 1) try std.Thread.spawn(.{}, Writer.run, .{&writer}) else null;
            {
                defer if (thread) |t| {
                    writer.stop.store(true, .release);
                    t.join();
                };
                for (0..11) |sample| {
                    var arena = std.heap.ArenaAllocator.init(a);
                    defer arena.deinit();
                    var readers: [16]struct { value: Measured, proof: struct { group_id: u64 } } = undefined;
                    for (pins.readers, 0..) |*reader, j| readers[j] = .{ .value = .{ .pin = &reader.value }, .proof = .{ .group_id = reader.proof.group_id } };
                    const before = writer.commits.load(.acquire);
                    const clock = try Clock.now();
                    const parts = try Runner.fold(arena.allocator(), parsed.req, readers[0..n], &io);
                    var cpu: u64 = 0;
                    for (readers[0..n]) |entry| cpu += entry.value.cpu;
                    try clock.report(if (mixed == 1) "mixed" else "pinned", n, sample, cpu, writer.commits.load(.acquire) - before);
                    var counts: [24]u64 = @splat(0);
                    const base = @import("antfly_local_sources").datetime.parseRfc3339ToSignedNs("2026-12-01T00:00:00Z").?;
                    for (parts) |part| {
                        if (part.total != rows / n or part.histograms.len != 1) return error.InvalidMass;
                        for (part.histograms[0]) |bin| {
                            const delta = bin.instant - base;
                            if (delta < 0 or delta >= std.time.ns_per_day or @mod(delta, std.time.ns_per_hour) != 0) return error.InvalidHour;
                            counts[@intCast(@divExact(delta, std.time.ns_per_hour))] += bin.count;
                        }
                    }
                    for (counts) |count| if (count != rows / 24) return error.MixedRevision;
                }
            }
            if (writer.failure) |err| return err;
            if (mixed == 1 and writer.commits.load(.acquire) == 0) return error.WriterStalled;
        }
    }
}
