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
const platform = @import("antfly_platform");
const local = @import("antfly_local_sources");
const types = local.storage_db_types;
const Quota = platform.allocator.reclamation.Quota;
const A = std.mem.Allocator;
const Mode = enum { independent, charged, incremental, capped };
const hits_per_shard = 4;
const window = 4;
const cap = 64 << 20;

const Slot = struct {
    arena: std.heap.ArenaAllocator,
    result: types.SearchResult = undefined,
    failure: ?anyerror = null,

    fn fill(self: *Slot, shard: usize, bytes: usize) void {
        self.result = makeResult(self.arena.allocator(), shard, bytes) catch |err| {
            self.failure = err;
            return;
        };
    }
};

fn makeResult(a: A, shard: usize, bytes: usize) !types.SearchResult {
    const hits = try a.alloc(types.SearchHit, hits_per_shard);
    for (hits, 0..) |*hit, i| {
        const ordinal = shard * hits_per_shard + i;
        const body = try a.alloc(u8, bytes);
        @memset(body, @truncate(ordinal));
        hit.* = .{ .id = try std.fmt.allocPrint(a, "doc-{d:0>4}", .{ordinal}), .stored_data = body, .score = @floatFromInt(ordinal) };
    }
    return .{ .hits = hits, .total_hits = @intCast(hits.len), .alloc = a };
}

const Peaks = struct { children: usize = 0, coordinator: usize = 0, charged: usize = 0 };

fn query(io: std.Io, mode: Mode, shards: usize, width: usize, bytes: usize, peaks: *Peaks) !u64 {
    var caller = Quota.init(std.heap.page_allocator, std.math.maxInt(usize));
    defer caller.deinit();
    var children = Quota.init(if (mode == .independent) std.heap.page_allocator else caller.allocator(), if (mode == .capped) cap else std.math.maxInt(usize));
    defer children.deinit();
    var coordinator = Quota.init(caller.allocator(), std.math.maxInt(usize));
    defer coordinator.deinit();
    defer {
        peaks.children = @max(peaks.children, children.peak_bytes);
        peaks.coordinator = @max(peaks.coordinator, coordinator.peak_bytes);
        peaks.charged = @max(peaks.charged, caller.peak_bytes);
    }
    var scratch = platform.allocator.SynchronizedAllocator.forScratch(children.allocator());
    const a = coordinator.allocator();
    var slots: [64]Slot = undefined;
    var results: [65]types.SearchResult = undefined;
    var live: usize = 0;
    defer for (slots[0..live]) |*slot| slot.arena.deinit();
    var previous: ?types.SearchResult = null;
    defer if (previous) |*result| result.deinit();
    var start: usize = 0;
    while (start < shards) {
        const count = @min(width, shards - start);
        var group: std.Io.Group = .init;
        for (0..count) |i| {
            const slot = &slots[live + i];
            slot.* = .{ .arena = .init(if (mode == .independent) children.allocator() else scratch.allocator()) };
            group.async(io, Slot.fill, .{ slot, start + i, bytes });
        }
        live += count;
        try group.await(io);
        for (slots[live - count .. live]) |slot| if (slot.failure) |err| {
            if (err == error.OutOfMemory and children.limit_exceeded) return error.QueryCandidateBudgetExceeded;
            return err;
        };
        start += count;
        if (mode != .incremental and start < shards) continue;
        for (slots[0..live], 0..) |slot, i| results[i] = slot.result;
        if (previous) |prior| results[live] = prior;
        const next = try local.api_query.mergeSearchResults(a, .{}, results[0 .. live + @intFromBool(previous != null)], 0, window);
        if (previous) |*prior| prior.deinit();
        previous = next;
        for (slots[0..live]) |*slot| slot.arena.deinit();
        live = 0;
    }
    const result = previous.?;
    try std.testing.expectEqual(shards * hits_per_shard, result.total_hits);
    try std.testing.expectEqual(window, result.hits.len);
    var digest = std.hash.Wyhash.init(0);
    for (result.hits) |hit| {
        digest.update(hit.id);
        digest.update(hit.stored_data.?);
    }
    return digest.final();
}

// A short one-shard read is offered every millisecond while a separate
// coordinator repeatedly merges 64 large shards on the same I/O pool.
fn foreground(io: std.Io, mode: Mode) !void {
    const Load = struct {
        io: std.Io,
        mode: Mode,
        ready: std.Io.Event = .unset,
        stop: std.atomic.Value(bool) = .init(false),

        fn run(self: *@This()) !usize {
            defer self.ready.set(self.io);
            var completed: usize = 0;
            var peaks: Peaks = .{};
            while (!self.stop.load(.acquire)) {
                _ = try query(self.io, self.mode, 64, 8, 256 << 10, &peaks);
                completed += 1;
                self.ready.set(self.io);
            }
            return completed;
        }
    };
    var load = Load{ .io = io, .mode = mode };
    var background = try io.concurrent(Load.run, .{&load});
    defer {
        load.stop.store(true, .release);
        _ = background.cancel(io) catch {};
    }
    try load.ready.wait(io);
    var samples: [256]u64 = undefined;
    const started = platform.time.monotonicNs();
    var peaks: Peaks = .{};
    for (&samples, 0..) |*sample, i| {
        const offered = started + i * std.time.ns_per_ms;
        const now = platform.time.monotonicNs();
        if (offered > now) try io.sleep(.fromNanoseconds(@intCast(offered - now)), .awake);
        _ = try query(io, mode, 1, 1, 256, &peaks);
        sample.* = platform.time.monotonicNs() - offered;
    }
    load.stop.store(true, .release);
    const completed = try background.await(io);
    std.mem.sort(u64, &samples, {}, std.sort.asc(u64));
    std.debug.print("foreground mode={s} offers={d} interval_us=1000 p99_us={d} background_completed={d}\n", .{
        @tagName(mode), samples.len, samples[(99 * samples.len + 99) / 100 - 1] / std.time.ns_per_us, completed,
    });
}

test "benchmark distributed fanout retained bytes and merge latency" {
    var threaded = std.Io.Threaded.init(std.testing.allocator, .{ .async_limit = .limited(8) });
    defer threaded.deinit();
    const io = threaded.io();
    for ([_]usize{ 1, 8, 64 }) |shards| for ([_]usize{ 1, 8 }) |width| {
        if (width > shards) continue;
        for ([_]usize{ 256, 256 << 10 }) |bytes| {
            var reference: ?u64 = null;
            for (std.enums.values(Mode)) |mode| {
                var peaks: Peaks = .{};
                var samples: [32]u64 = undefined;
                var refused: usize = 0;
                const started = platform.time.monotonicNs();
                for (&samples) |*sample| {
                    const t = platform.time.monotonicNs();
                    const digest = query(io, mode, shards, width, bytes, &peaks) catch |err| switch (err) {
                        error.QueryCandidateBudgetExceeded => value: {
                            refused += 1;
                            break :value @as(?u64, null);
                        },
                        else => return err,
                    };
                    sample.* = platform.time.monotonicNs() - t;
                    if (digest) |value| {
                        if (reference) |expected| try std.testing.expectEqual(expected, value) else reference = value;
                    } else try std.testing.expectEqual(Mode.capped, mode);
                }
                const elapsed = platform.time.monotonicNs() - started;
                std.mem.sort(u64, &samples, {}, std.sort.asc(u64));
                std.debug.print("fanout mode={s} shards={d} width={d} bytes_per_hit={d} child_peak={d} merge_peak={d} caller_peak={d} refused={d} completed_qps={d} p99_us={d}\n", .{
                    @tagName(mode),                                                 shards,                                        width, bytes, peaks.children, peaks.coordinator, peaks.charged, refused,
                    (samples.len - refused) * std.time.ns_per_s / @max(elapsed, 1), samples[samples.len - 1] / std.time.ns_per_us,
                });
            }
        }
    };
    for ([_]Mode{ .independent, .charged, .incremental }) |mode| try foreground(io, mode);
}
