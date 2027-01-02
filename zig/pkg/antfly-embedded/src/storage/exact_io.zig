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

//! Cost, locality and speculative read coordination for exact reranking.
//! No addresses, file handles or caller-owned buffers survive a batch.
const std = @import("std");

// Never extrapolate a small hot scan to a much larger cold selection.
// Transfer only a measured cost per external miss, never the HBC hit rate,
// filter/queue time or total latency. A comparable scan owns its estimate.
pub fn externalPrior(dimensions: u64) u64 {
    return @max(@as(u64, 1_000), dimensions *| 8);
}

pub fn priceExternalMisses(cost: anytype, candidates: u64, k: u32, dims: u64) void {
    if (cost.hbc_observations == 0 or candidates <= @as(u64, k) * 4 or
        (cost.exact_observations != 0 and candidates <= cost.last_exact_candidates *| 2)) return;
    const observed = cost.artifact_read_decode_ns_per_vector;
    if (observed <= externalPrior(dims)) return;
    cost.exact_artifact_read_decode_ns_per_vector = @max(cost.exact_artifact_read_decode_ns_per_vector, observed);
    cost.exact_cache_hit_permille = 0;
}

// One manager-wide table. Bound speculative duplicate hints, not demand
// reads. Hash conflicts can at worst drop an optional hint. The kernel
// coalesces concurrent faults into the same immutable file page.
pub const Hints = struct {
    const slots = 512;
    entries: [slots]std.atomic.Value(u64) = @splat(.init(0)),

    pub fn claim(self: *Hints, file: u64, page: usize, now_ns: u64) bool {
        const tick = now_ns / (8 * std.time.ns_per_ms);
        const hash = std.hash.Wyhash.hash(file, std.mem.asBytes(&page));
        const slot = &self.entries[hash % slots];
        const tag = (hash & ~@as(u64, 0xffff)) | (tick & 0xffff);
        return slot.swap(tag, .monotonic) != tag;
    }
};

pub const Span = struct {
    file: u64,
    offset: usize,
    len: usize,

    fn less(_: void, a: Span, b: Span) bool {
        if (a.file != b.file) return a.file < b.file;
        if (a.offset != b.offset) return a.offset < b.offset;
        return a.len < b.len;
    }
};

// Work on bounded copies. Counting must never reorder scoring requests.
// Page unions are local to a window, not device-read counts.
pub const Counts = struct {
    windows: u64 = 0,
    wal: u64 = 0,
    blocks: u64 = 0,
    cache_hits: u64 = 0,
    payload_bytes: u64 = 0,
    repeated_payloads: u64 = 0,
    page_touches: u64 = 0,
    distinct_pages: u64 = 0,
    contiguous_ranges: u64 = 0,
    backwards: u64 = 0,
    hints: u64 = 0,
    hints_avoided: u64 = 0,

    pub fn measure(self: *Counts, spans: []Span, page: usize) void {
        if (spans.len == 0) return;
        self.windows += 1;
        for (spans[1..], spans[0 .. spans.len - 1]) |a, b| {
            if (a.file == b.file and a.offset < b.offset) self.backwards += 1;
        }
        std.mem.sort(Span, spans, {}, Span.less);
        var last: ?Span = null;
        var end: usize = 0;
        for (spans) |s| {
            if (s.len == 0) continue;
            self.payload_bytes += s.len;
            const lo = s.offset / page;
            const hi = (s.offset +| (s.len - 1)) / page + 1;
            self.page_touches += hi - lo;
            if (last == null or last.?.file != s.file or lo > end) {
                self.contiguous_ranges += 1;
                end = lo;
            }
            if (last != null and std.meta.eql(last.?, s)) self.repeated_payloads += 1;
            self.distinct_pages += hi -| end;
            end = @max(end, hi);
            last = s;
        }
    }
};

pub const Meter = struct {
    const fields = @typeInfo(Counts).@"struct".field_names;
    values: [fields.len]std.atomic.Value(u64) = @splat(.init(0)),

    pub fn add(self: *Meter, counts: Counts) void {
        inline for (fields, 0..) |name, i| {
            const n = @field(counts, name);
            if (n != 0) _ = self.values[i].fetchAdd(n, .monotonic);
        }
    }

    // Call only after joining all serving callers for the phase.
    pub fn take(self: *Meter) Counts {
        var counts: Counts = .{};
        inline for (fields, 0..) |name, i| @field(counts, name) = self.values[i].swap(0, .monotonic);
        return counts;
    }
};

test "a broad cold scan inherits the rerank miss cost until a comparable exact scan" {
    var cost: struct {
        hbc_observations: u64,
        artifact_read_decode_ns_per_vector: u64,
        exact_observations: u64,
        last_exact_candidates: u64,
        exact_cache_hit_permille: u64,
        exact_artifact_read_decode_ns_per_vector: u64,
    } = .{
        .hbc_observations = @as(u64, 5),
        .artifact_read_decode_ns_per_vector = @as(u64, 3_000_000),
        .exact_observations = @as(u64, 1),
        .last_exact_candidates = @as(u64, 8),
        .exact_cache_hit_permille = @as(u64, 990),
        .exact_artifact_read_decode_ns_per_vector = @as(u64, 50),
    };
    priceExternalMisses(&cost, 16, 100, 768);
    try std.testing.expectEqual(990, cost.exact_cache_hit_permille);
    cost.last_exact_candidates = 4000;
    priceExternalMisses(&cost, 6554, 100, 768);
    try std.testing.expectEqual(50, cost.exact_artifact_read_decode_ns_per_vector);
    cost.last_exact_candidates = 8;
    cost.artifact_read_decode_ns_per_vector = 100;
    priceExternalMisses(&cost, 6554, 100, 768);
    try std.testing.expectEqual(50, cost.exact_artifact_read_decode_ns_per_vector);
    cost.artifact_read_decode_ns_per_vector = 3_000_000;
    priceExternalMisses(&cost, 6554, 100, 768);
    try std.testing.expectEqual(0, cost.exact_cache_hit_permille);
    try std.testing.expectEqual(3_000_000, cost.exact_artifact_read_decode_ns_per_vector);
}

test "locality distinguishes duplicate vectors, page overlap, holes and files" {
    var spans = [_]Span{
        .{ .file = 1, .offset = 4096, .len = 4096 },
        .{ .file = 1, .offset = 4000, .len = 128 },
        .{ .file = 1, .offset = 4096, .len = 4096 },
        .{ .file = 1, .offset = 12288, .len = 1 },
        .{ .file = 2, .offset = 4096, .len = 4096 },
    };
    var counts: Counts = .{};
    counts.measure(&spans, 4096);
    var meter: Meter = .{};
    meter.add(counts);
    const sample = meter.take();
    try std.testing.expectEqual(6, sample.page_touches);
    try std.testing.expectEqual(4, sample.distinct_pages);
    try std.testing.expectEqual(3, sample.contiguous_ranges);
    try std.testing.expectEqual(1, sample.backwards);
    try std.testing.expectEqual(1, sample.repeated_payloads);
    try std.testing.expectEqual(Counts{}, meter.take());
}

test "hints are short lived and scoped to file identity" {
    var hints = Hints{};
    try std.testing.expect(hints.claim(1, 10, 1));
    try std.testing.expect(!hints.claim(1, 10, 2));
    try std.testing.expect(hints.claim(2, 10, 2));
    try std.testing.expect(hints.claim(1, 10, 9 * std.time.ns_per_ms));
}

test "eight callers sharing a cold page emit one hint and retain all demand observations" {
    const Group = struct {
        hints: Hints = .{},
        meter: Meter = .{},

        fn issue(self: *@This()) void {
            const elected = self.hints.claim(42, 17, std.time.ns_per_ms);
            self.meter.add(.{ .blocks = 1, .hints = @intFromBool(elected), .hints_avoided = @intFromBool(!elected) });
        }
    };
    var group: Group = .{};
    {
        var threads: [8]std.Thread = undefined;
        var started: usize = 0;
        defer for (threads[0..started]) |thread| thread.join();
        for (&threads) |*thread| {
            thread.* = try std.Thread.spawn(.{}, Group.issue, .{&group});
            started += 1;
        }
    }
    const sample = group.meter.take();
    try std.testing.expectEqual(8, sample.blocks);
    try std.testing.expectEqual(1, sample.hints);
    try std.testing.expectEqual(7, sample.hints_avoided);
}
