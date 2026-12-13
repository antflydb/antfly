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

//! Compare lock granularity for the sorted ordinal batches used by filtered searches.
//! Build from zig/: zig build-exe -O ReleaseFast --dep antfly_platform
//! -Mroot=pkg/antfly-embedded/src/storage/dense_cache_contention_bench.zig
//! -Mantfly_platform=lib/platform/src/root.zig -lc -femit-bin=zig-out/dense-cache-bench
const std = @import("std");
const Cache = @import("db/catalog/dense_ordinal_cache.zig").Cache(u32, u64);
const striped = @hasDecl(Cache, "stripe");
const now = @import("antfly_platform").time.monotonicNs;

const alloc = std.heap.c_allocator;
const operations = 512;
const readers = 4;
const cold_rows = 1 << 20;
const warm_rows = 1 << 16;

fn trial(skew: bool) !void {
    const Work = struct {
        cache: Cache = .{},
        ready: std.atomic.Value(u32) = .init(0),
        start: std.atomic.Value(bool) = .init(false),
        samples: [readers][operations]u64 = undefined,
        skew: bool,

        fn reader(ctx: *@This(), id: usize) void {
            _ = ctx.ready.fetchAdd(1, .release);
            while (!ctx.start.load(.acquire)) std.atomic.spinLoopHint();
            for (&ctx.samples[id], 0..) |*sample, i| {
                const base: u32 = @intCast(((i * 23 + id * 7) % (warm_rows / 256)) * 256);
                const first = if (ctx.skew) base * 16 else base;
                const begin = now();
                const stripe = if (striped) ctx.cache.stripe(first) else &ctx.cache;
                stripe.gate.lockShared();
                for (first..first + 256) |k| {
                    if (stripe.values.get(@intCast(k)) != k) @panic("incorrect cached ordinal");
                }
                stripe.gate.unlockShared();
                sample.* = now() - begin;
            }
        }
    };
    var ctx: Work = .{ .skew = skew };
    defer ctx.cache.deinit(alloc);
    for (0..warm_rows) |i| {
        const key: u32 = @intCast(if (skew) (i / 256) * 4096 + i % 256 else i);
        try ctx.cache.put(alloc, key, key);
    }
    var threads: [readers]std.Thread = undefined;
    var started: usize = 0;
    defer {
        ctx.start.store(true, .release);
        for (threads[0..started]) |t| t.join();
    }
    for (&threads, 0..) |*t, i| {
        t.* = try std.Thread.spawn(.{}, Work.reader, .{ &ctx, i });
        started += 1;
    }
    while (ctx.ready.load(.acquire) != readers) std.atomic.spinLoopHint();
    const begin = now();
    ctx.start.store(true, .release);
    var offset: usize = 0;
    while (offset < cold_rows) {
        const key: u32 = @intCast((1 << 24) + if (skew) offset / 256 * 4096 + offset % 256 else offset);
        const s = if (striped) ctx.cache.stripe(key) else &ctx.cache;
        const count = @min(cold_rows - offset, if (striped) 256 else 8192);
        s.gate.lockExclusive();
        defer s.gate.unlockExclusive();
        for (offset..offset + count) |i| {
            const k: u32 = @intCast((1 << 24) + if (skew) i / 256 * 4096 + i % 256 else i);
            try s.values.put(alloc, k, k);
        }
        offset += count;
    }
    const fill_ns = now() - begin;
    for (threads) |t| t.join();
    started = 0;
    const samples: []u64 = @as(*[readers * operations]u64, @ptrCast(&ctx.samples));
    std.mem.sort(u64, samples, {}, std.sort.asc(u64));
    std.debug.print("striped={} skew={} fill_ms={d:.2} read_p99_us={d:.2} read_max_us={d:.2}\n", .{ striped, skew, @as(f64, @floatFromInt(fill_ns)) / 1e6, @as(f64, @floatFromInt(samples[samples.len * 99 / 100])) / 1e3, @as(f64, @floatFromInt(samples[samples.len - 1])) / 1e3 });
}

// Reverse probes use scattered IDs and commonly run with a warm cache.
fn reverseTrial() !void {
    const maps = @import("db/catalog/dense_ordinal_cache.zig");
    const Reverse = if (@hasDecl(maps, "ReverseCache")) maps.ReverseCache(u64, u32) else maps.Cache(u64, u32);
    var cache: Reverse = .{};
    defer cache.deinit(alloc);
    const factor: u64 = 0x9e3779b97f4a7c15;
    for (0..warm_rows) |i| try cache.put(alloc, @as(u64, i) *% factor, @intCast(i));
    for ([_]usize{ 1, 10, 64, 128 }) |count| {
        var keys: [128]u64 = undefined;
        var checksum: u64 = 0;
        const begin = now();
        for (0..40000) |batch| {
            for (keys[0..count], 0..) |*key, i| key.* = @as(u64, (batch * 11 + i * 3117) % warm_rows) *% factor;
            const part = if (@hasDecl(maps, "ReverseCache")) &cache.stripes[0] else &cache;
            part.gate.lockShared();
            defer part.gate.unlockShared();
            for (keys[0..count]) |key| checksum += part.values.get(key).?;
        }
        std.debug.print("reverse_batch={} ns_batch={} checksum={}\n", .{ count, (now() - begin) / 40000, checksum });
    }
}

// Full replacement filter size on the retained shard. Separate map and
// stripe costs from cold primary access, with a nonidentity mapping and
// a stride of eight ordinals in the sparse control.
fn broadTrial(stride: u32) !void {
    const rows = 454665;
    const factor: u64 = 0x9e3779b97f4a7c15;
    var cache: Cache = .{};
    defer cache.deinit(alloc);
    const keys = try alloc.alloc(u32, rows);
    defer alloc.free(keys);
    const ids = try alloc.alloc(u64, rows);
    defer alloc.free(ids);
    for (keys, 0..) |*key, i| {
        key.* = @as(u32, @intCast(i)) * stride + 1;
        try cache.put(alloc, key.*, @as(u64, key.*) *% factor);
    }
    var samples: [11]u64 = undefined;
    for (&samples) |*ns| {
        const start = now();
        const epoch = cache.revision();
        var pos: usize = 0;
        while (pos < keys.len) {
            const part = cache.stripe(keys[pos]);
            const page = Cache.page(keys[pos]);
            part.gate.lockShared();
            defer part.gate.unlockShared();
            while (pos < keys.len and Cache.page(keys[pos]) == page) : (pos += 1) {
                ids[pos] = part.values.get(keys[pos]) orelse return error.MissingOrdinal;
            }
        }
        if (cache.revision() != epoch) return error.ChangedOrdinalEpoch;
        ns.* = now() - start;
        for (ids, keys) |id, key| {
            if (id != @as(u64, key) *% factor) return error.WrongVectorId;
        }
    }
    std.mem.sort(u64, &samples, {}, std.sort.asc(u64));
    std.debug.print("warm_ordinals={} stride={} median_ns={} max_ns={}\n", .{ rows, stride, samples[5], samples[10] });
}

pub fn main() !void {
    if (striped and @hasDecl(Cache, "revision")) {
        try broadTrial(1);
        try broadTrial(8);
    }
    try reverseTrial();
    for ([_]bool{ false, true }) |skew| try trial(skew);
}
