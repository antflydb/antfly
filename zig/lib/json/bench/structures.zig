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

//! Small models of the metadata hot paths. Keep server dependencies out of
//! the probe and compare both versions on identical data in alternating runs.
const std = @import("std");
const builtin = @import("builtin");
const baseline = @import("options").baseline;
const Row = struct { group: u64, ordinal: u64 };

fn less(_: void, a: Row, b: Row) bool {
    return a.group < b.group;
}

fn sortProbe(comptime now: fn () u64, comptime count: usize, shape: enum { random, sorted, reverse, ties }) !void {
    var input: [count]Row = undefined;
    var rows: [count]Row = undefined;
    var state: u64 = 123;
    for (&input, 0..) |*row, i| {
        state = state *% 6364136223846793005 +% 1;
        row.* = .{ .group = switch (shape) {
            .random => (state >> 32) % (count / 4),
            .sorted => i,
            .reverse => count - i,
            .ties => (state >> 32) % 5,
        }, .ordinal = i };
    }
    const rounds = @max(1, (if (builtin.mode == .debug) 8192 else 65536) / count);
    const start = now();
    for (0..rounds) |i| {
        @memcpy(&rows, &input);
        // Four equivalent comparator declarations instantiate four block sorts.
        switch (@as(u2, @truncate(i))) {
            inline else => |site| {
                const local = struct {
                    const id = site;
                    fn compare(_: void, a: Row, b: Row) bool {
                        return a.group < b.group;
                    }
                };
                if (baseline) std.mem.sort(Row, &rows, {}, local.compare) else @import("stable").sort(Row, &rows, {}, less);
            },
        }
        std.mem.doNotOptimizeAway(&rows);
    }
    const elapsed = now() - start;
    for (rows[1..], rows[0 .. count - 1]) |row, prev| {
        if (row.group < prev.group or (row.group == prev.group and row.ordinal <= prev.ordinal)) return error.UnstableOrder;
    }
    std.debug.print("sort-{d}-{s} {d} {d}\n", .{ count, @tagName(shape), elapsed / rounds, std.hash.Wyhash.hash(0, std.mem.asBytes(&rows)) });
}

const Intent = struct { group: u64, rank: u8 };
const Topology = struct {
    members: usize = 0,
    nodes: [5]u64 = @splat(0),
    fingerprint: [32]u8 = @splat(0),
    source: if (baseline) void else ?*const Intent = if (baseline) {} else null,
};

fn placementProbe(comptime now: fn () u64) !void {
    const groups = 256;
    var intents: [groups * 3]Intent = undefined;
    for (&intents, 0..) |*intent, i| intent.* = .{ .group = i % groups, .rank = @intCast((i / groups + i) % 4) };
    var buf: [512 * 1024]u8 = undefined;
    const rounds = if (builtin.mode == .debug) 16 else 128;
    var checksum: u64 = 0;
    var build_ns: u64 = 0;
    var lookup_ns: u64 = 0;
    for (0..rounds) |_| {
        var pool = std.heap.FixedBufferAllocator.init(&buf);
        const a = pool.allocator();
        var counts: std.AutoHashMapUnmanaged(u64, usize) = .empty;
        var sources: std.AutoHashMapUnmanaged(u64, *const Intent) = .empty;
        var topology: std.AutoHashMapUnmanaged(u64, Topology) = .empty;
        const start = now();
        for (&intents) |*intent| {
            if (baseline) {
                const entry = try counts.getOrPut(a, intent.group);
                if (!entry.found_existing) entry.value_ptr.* = 0;
                entry.value_ptr.* += 1;
            }
            const slot = try topology.getOrPut(a, intent.group);
            if (!slot.found_existing) slot.value_ptr.* = .{};
            slot.value_ptr.members += 1;
            if (baseline) {
                const entry = try sources.getOrPut(a, intent.group);
                if (!entry.found_existing or intent.rank > entry.value_ptr.*.rank) entry.value_ptr.* = intent;
            } else if (!slot.found_existing or intent.rank > slot.value_ptr.source.?.rank) {
                slot.value_ptr.source = intent;
            }
        }
        const mid = now();
        for (0..groups) |group| {
            const n = if (baseline) counts.get(group).? else topology.getPtr(group).?.members;
            const source = if (baseline) sources.get(group).? else topology.getPtr(group).?.source.?;
            checksum +%= n + source.rank;
        }
        lookup_ns += now() - mid;
        build_ns += mid - start;
    }
    std.debug.print("placement-index {d} {d}\nplacement-lookup {d} {d}\n", .{ build_ns / rounds, checksum, lookup_ns / rounds, checksum });
}

pub fn run(comptime now: fn () u64) !void {
    inline for (.{ 8, 64, 512, 4096, 32768 }) |n| {
        inline for (.{ .random, .sorted, .reverse, .ties }) |shape| try sortProbe(now, n, shape);
    }
    try placementProbe(now);
}
