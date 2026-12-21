// Copyright 2026 Antfly, Inc.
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

//! Database counterpart to tools/bench_hbc_segments.zig. Use a fresh output
//! directory per trial. Input rows and oracle IDs are one-based and immutable.
const std = @import("std");
const antfly = @import("antfly-zig");
const db_mod = antfly.db;
const clock = antfly.platform_time.monotonicNs;
const a = std.heap.c_allocator;
const k = 100;
const identity: db_mod.DocIdentityNamespace = .{ .table_id = 1, .shard_id = 1, .range_id = 1 };
const Top = [k]u64;

fn load(comptime T: type, io: std.Io, dir: std.Io.Dir, name: []const u8, max: usize) ![]T {
    const f = try dir.openFile(io, name, .{});
    defer f.close(io);
    const size = try f.length(io);
    if (size == 0 or size % @sizeOf(T) != 0 or size / @sizeOf(T) > max) return error.BadFixture;
    const values = try a.alloc(T, @intCast(size / @sizeOf(T)));
    errdefer a.free(values);
    if (try f.readPositionalAll(io, std.mem.sliceAsBytes(values), 0) != size) return error.BadFixture;
    return values;
}

fn timings(stage: []const u8, ns: []u64) void {
    if (ns.len == 0) return;
    std.mem.sort(u64, ns, {}, std.sort.asc(u64));
    std.debug.print("latency stage={s} n={} p50_ns={} p95_ns={} p99_ns={} max_ns={}\n", .{
        stage, ns.len, ns[(ns.len - 1) / 2], ns[(ns.len * 95 - 1) / 100], ns[(ns.len * 99 - 1) / 100], ns[ns.len - 1],
    });
}

fn query(db: *db_mod.DB, q: []const f32, max_id: usize) !Top {
    return queryEffort(db, q, max_id, 0.5);
}

fn queryEffort(db: *db_mod.DB, q: []const f32, max_id: usize, effort: f32) !Top {
    var result = try db.search(a, .{
        .index_name = "dense_idx",
        .query = .{ .dense_knn = .{ .vector = q, .k = k } },
        .limit = k,
        .include_stored = false,
        .search_effort = effort,
    });
    defer result.deinit();
    if (result.hits.len != k) {
        std.debug.print("short_ranking returned={} total={} requested={}\n", .{ result.hits.len, result.total_hits, k });
        return error.ShortRanking;
    }
    var ids: Top = undefined;
    for (result.hits, 0..) |hit, i| {
        const id = try std.fmt.parseInt(u64, hit.id, 10);
        if (id == 0 or id > max_id or std.mem.indexOfScalar(u64, ids[0..i], id) != null) return error.InvalidHit;
        ids[i] = id;
    }
    return ids;
}

fn effortSweep(io: std.Io, queries: []const f32, truth: []const Top, rows: usize, dims: usize, paths: [2][]const u8, fine: bool, rankings_path: ?[]const u8) !void {
    const efforts: []const u8 = if (fine) &.{ 45, 46, 47, 48, 49, 50 } else &.{ 20, 25, 30, 35, 40, 45, 50 };
    var dbs: [paths.len]db_mod.DB = undefined;
    var opened: usize = 0;
    defer for (dbs[0..opened]) |*db| db.close();
    for (paths, &dbs) |path, *db| {
        try std.Io.Dir.cwd().access(io, path, .{});
        db.* = try db_mod.DB.open(a, path, .{ .identity_namespace = identity, .online_source_authority = .native, .open_mode = .writer_no_replay, .start_index_workers = false, .ttl_cleanup = .{ .enabled = false } });
        opened += 1;
        const entry = db.core.index_manager.denseIndex("dense_idx") orelse return error.MissingIndex;
        const stats = entry.index.stats();
        const links = try entry.index.verifyTreeLinks();
        if (stats.active_count != rows or !links.consistent()) return error.IncompleteReplay;
        std.debug.print("effort_tree arm={} nodes={} rows={}\n", .{ opened - 1, links.nodes_visited, stats.active_count });
    }
    // Warm both trees on identical requests. Alternate the first tree and
    // rotate the first effort so no setting always sees the cold query.
    for (truth, 0..) |_, i| {
        for (&dbs) |*db| _ = try query(db, queries[i * dims ..][0..dims], rows);
    }
    if (rankings_path) |path| {
        // Keep all ordered IDs, not just recall totals. Compare files only for
        // the same pair of immutable trees and the same query input.
        const rankings = try a.alloc([2]Top, truth.len);
        defer a.free(rankings);
        for (0..3) |round| {
            for (truth, 0..) |oracle, i| {
                for (0..2) |side| {
                    const arm = (side + i + round) % 2;
                    const start = clock();
                    const top = try query(&dbs[arm], queries[i * dims ..][0..dims], rows);
                    const elapsed = clock() - start;
                    if (round == 0) {
                        rankings[i][arm] = top;
                    } else if (!std.mem.eql(u64, &rankings[i][arm], &top)) return error.UnstableRanking;
                    var hits: usize = 0;
                    for (top) |id| hits += @intFromBool(std.mem.indexOfScalar(u64, &oracle, id) != null);
                    std.debug.print("fixed arm={} query={} round={} hits={} ns={}\n", .{ arm, i, round, hits, elapsed });
                }
            }
        }
        const out = try std.Io.Dir.cwd().createFile(io, path, .{ .exclusive = true });
        defer out.close(io);
        try out.writePositionalAll(io, std.mem.sliceAsBytes(rankings), 0);
        return;
    }
    for (truth, 0..) |oracle, i| {
        for (0..efforts.len) |offset| {
            const pct = efforts[(offset + i) % efforts.len];
            for (0..2) |side| {
                const arm = (side + i + offset) % 2;
                const start = clock();
                const top = try queryEffort(&dbs[arm], queries[i * dims ..][0..dims], rows, @as(f32, @floatFromInt(pct)) / 100.0);
                const elapsed = clock() - start;
                var hits: usize = 0;
                for (top) |id| hits += @intFromBool(std.mem.indexOfScalar(u64, &oracle, id) != null);
                std.debug.print("effort arm={} query={} pct={} hits={} ns={}\n", .{ arm, i, pct, hits, elapsed });
            }
        }
    }
}

const Probes = struct {
    io: std.Io,
    db: *db_mod.DB,
    queries: []const f32,
    dims: usize,
    rows: usize,
    stop: std.atomic.Value(bool) = .init(false),
    ok: usize = 0,
    failed: usize = 0,
    skipped: usize = 0,
    samples: []u64,

    fn run(self: *Probes) void {
        const period = std.time.ns_per_s / 2;
        var due = clock();
        var slot: usize = 0;
        while (!self.stop.load(.acquire)) {
            const t = clock();
            if (t < due) {
                self.io.sleep(.fromNanoseconds(@intCast(@min(due - t, 10 * std.time.ns_per_ms))), .awake) catch {
                    self.failed += 1;
                    return;
                };
                continue;
            }
            const first = (slot % (self.queries.len / self.dims)) * self.dims;
            if (query(self.db, self.queries[first..][0..self.dims], self.rows)) |_| {
                self.samples[self.ok % self.samples.len] = clock() - t;
                self.ok += 1;
            } else |err| {
                if (self.failed == 0) std.debug.print("probe error={s}\n", .{@errorName(err)});
                self.failed += 1;
            }
            slot += 1;
            due += period;
            const now = clock();
            if (now > due) {
                const missed = (now - due + period - 1) / period;
                due += missed * period;
                slot += missed;
                self.skipped += missed;
            }
        }
    }
};

/// Stream the source one batch at a time. Both arms use the same write
/// schedule and document encoding. Include encoding in end-to-end time.
pub fn run(init: anytype, path: []const u8, dims: usize, batch_size: usize) !void {
    if (dims < 2 or dims > 16384 or batch_size < k or batch_size > 16384 or dims * batch_size > 16 * 1024 * 1024) return error.InvalidShape;
    const io = init.io;
    const dir = try std.Io.Dir.cwd().openDir(io, path, .{});
    defer dir.close(io);
    const file = try dir.openFile(io, "train.f32", .{});
    defer file.close(io);
    const row_size = dims * @sizeOf(f32);
    const bytes = try file.length(io);
    const rows: usize = @intCast(bytes / row_size);
    if (bytes % row_size != 0 or rows < batch_size * 2) return error.BadFixture;
    const truth = try load(Top, io, dir, "truth.u64", 8192);
    defer a.free(truth);
    const queries = try load(f32, io, dir, "queries.f32", 16 * 1024 * 1024);
    defer a.free(queries);
    if (truth.len * dims != queries.len) return error.BadFixture;
    for (truth) |ids| for (ids, 0..) |id, i| {
        if (id == 0 or id > rows or std.mem.indexOfScalar(u64, ids[0..i], id) != null) return error.InvalidTruth;
    };
    const output = init.environ_map.get("ANTFLY_DENSE_FIXTURE_OUTPUT") orelse return error.MissingOutput;
    if (init.environ_map.get("ANTFLY_DENSE_FIXTURE_SWEEP")) |attached| {
        if (std.mem.eql(u8, output, attached)) return error.InvalidShape;
        return effortSweep(io, queries, truth, rows, dims, .{ output, attached }, init.environ_map.get("ANTFLY_DENSE_FIXTURE_FINE") != null, init.environ_map.get("ANTFLY_DENSE_FIXTURE_RANKINGS"));
    }
    if (init.environ_map.get("ANTFLY_SEGMENT_ROWS")) |target| {
        return @import("segmented_bench.zig").run(io, file, output, rows, dims, batch_size, try std.fmt.parseInt(usize, target, 10), init.environ_map.get("ANTFLY_SEGMENT_LIVE") == null, queries, truth);
    }
    try std.Io.Dir.cwd().createDir(io, output, .fromMode(0o700));
    const cfg = try std.fmt.allocPrint(a, "{{\"field\":\"embedding\",\"dims\":{d},\"external\":true,\"metric\":\"cosine\",\"leaf_size\":128,\"branching_factor\":16,\"quantization_bits\":4}}", .{dims});
    defer a.free(cfg);
    const expected = try a.alloc(Top, truth.len);
    defer a.free(expected);
    const delays = try a.alloc(u64, truth.len);
    defer a.free(delays);
    const writes = try a.alloc(db_mod.types.BatchWrite, batch_size);
    defer a.free(writes);
    const buf = try a.alloc(u8, row_size * batch_size);
    defer a.free(buf);
    const latencies = try a.alloc(u64, try std.math.divCeil(usize, rows, batch_size));
    defer a.free(latencies);
    const samples = try a.alloc(u64, 65536);
    defer a.free(samples);
    var probe_errors: usize = 0;
    var through: u64 = 0;
    {
        var db = try db_mod.DB.open(a, output, .{ .identity_namespace = identity, .online_source_authority = .native, .ttl_cleanup = .{ .enabled = false } });
        defer db.close();
        try db.addIndex(.{ .name = "dense_idx", .kind = .dense_vector, .config_json = cfg });
        var monitor = Probes{ .io = io, .db = &db, .queries = queries, .dims = dims, .rows = rows, .samples = samples };
        var reader: ?std.Thread = null;
        defer if (reader) |thread| {
            monitor.stop.store(true, .release);
            thread.join();
        };
        var arena = std.heap.ArenaAllocator.init(a);
        defer arena.deinit();
        const start = clock();
        var offset: usize = 0;
        while (offset < rows) : (offset += batch_size) {
            const n = @min(batch_size, rows - offset);
            if (try file.readPositionalAll(io, buf[0 .. row_size * n], offset * row_size) != row_size * n) return error.BadFixture;
            const tmp = arena.allocator();
            for (writes[0..n], 0..) |*w, i| {
                const enc = std.base64.standard.Encoder;
                const prefix = "{\"title\":\"fixture\",\"_embeddings\":{\"dense_idx\":\"";
                const suffix = "\"}}";
                const len = enc.calcSize(row_size);
                const value = try tmp.alloc(u8, prefix.len + len + suffix.len);
                @memcpy(value[0..prefix.len], prefix);
                _ = enc.encode(value[prefix.len..][0..len], buf[i * row_size ..][0..row_size]);
                @memcpy(value[prefix.len + len ..], suffix);
                w.* = .{ .key = try std.fmt.allocPrint(tmp, "{d:0>12}", .{offset + i + 1}), .value = value };
            }
            const t = clock();
            try db.batch(.{ .writes = writes[0..n], .sync_level = .write });
            latencies[offset / batch_size] = clock() - t;
            _ = arena.reset(.retain_capacity);
            if (offset == 0) {
                try db.executor.waitForAll(db.core.nextDerivedSequence());
                std.debug.print("seed rows={} ready_ns={}\n", .{ n, clock() - start });
                reader = try std.Thread.spawn(.{}, Probes.run, .{&monitor});
            }
            if ((offset / batch_size) % 64 == 63) std.debug.print("ack rows={} elapsed_ns={}\n", .{ offset + n, clock() - start });
        }
        const ack = clock();
        through = db.core.nextDerivedSequence();
        try db.executor.waitForAll(through);
        const searchable = clock();
        monitor.stop.store(true, .release);
        reader.?.join();
        reader = null;
        const stats = try db.stats(a);
        defer db_mod.types.freeDBStats(a, stats);
        const info = stats.indexes[0];
        if (info.doc_count != rows or info.replay_applied_sequence != through) return error.IncompleteReplay;
        const profile = db.core.index_manager.denseWriteProfileByName("dense_idx").?;
        std.debug.print("database rows={} target={} applied={} ack_ns={} searchable_ns={} attached_runs={} attached_rows={} accepted={} errors={} skipped={}\n", .{
            rows, through, info.replay_applied_sequence, ack - start, searchable - start, profile.appended_run_count, profile.appended_run_rows, monitor.ok, monitor.failed, monitor.skipped,
        });
        probe_errors = monitor.failed;
        timings("write", latencies);
        timings("serving", samples[0..@min(monitor.ok, samples.len)]);
        if (init.environ_map.get("ANTFLY_DENSE_FIXTURE_REQUIRE_ATTACH") != null and profile.appended_run_count == 0) return error.MissingTreatment;
        var hits: usize = 0;
        for (truth, expected, 0..) |oracle, *top, i| {
            const t = clock();
            top.* = try query(&db, queries[i * dims ..][0..dims], rows);
            delays[i] = clock() - t;
            for (top.*) |id| hits += @intFromBool(std.mem.indexOfScalar(u64, &oracle, id) != null);
        }
        timings("searchable", delays);
        std.debug.print("recall hits={} total={}\n", .{ hits, truth.len * k });
        try db.core.index_manager.syncAll(true);
    }
    const restart = clock();
    var reopened = try db_mod.DB.open(a, output, .{ .identity_namespace = identity, .online_source_authority = .native, .open_mode = .writer_no_replay, .start_index_workers = false, .ttl_cleanup = .{ .enabled = false } });
    defer reopened.close();
    const entry = reopened.core.index_manager.denseIndex("dense_idx") orelse return error.MissingIndex;
    if (entry.index.stats().active_count != rows or !(try entry.index.verifyTreeLinks()).consistent()) return error.IncompleteReplay;
    for (expected, 0..) |ids, i| {
        const actual = try query(&reopened, queries[i * dims ..][0..dims], rows);
        if (!std.mem.eql(u64, &actual, &ids)) return error.RankingChangedAfterRestart;
        if (i == 0) std.debug.print("reopen first_verified_ns={}\n", .{clock() - restart});
    }
    std.debug.print("verified queries={} ordered=true through={}\n", .{ truth.len, through });
    if (probe_errors != 0) return error.ServingErrors;
}
