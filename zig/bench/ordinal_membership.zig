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

//! Compare the current request hash sets to a hypothetical, already
//! verified ordinal column. This times CPU selection only. It does not
//! predict device reads or replace the database visibility proof.
const std = @import("std");
const alloc = std.heap.smp_allocator;
const group_sizes = [_]usize{ 8, 16, 32, 64, 128 };
const n = 3_901_463;
const visited = 212_159;
const leaf_size = 192;
const rounds = 9;

fn now() i128 {
    return std.Io.Clock.awake.now(std.testing.io).nanoseconds;
}

// Bijective for these ordinals. Never infer an ordinal from a real vector ID.
fn member(o: u32) u64 {
    return (@as(u64, o) *% 0x9e3779b97f4a7c15) ^ 0xd1b54a32d192ed03;
}

const View = struct {
    identity: u64,
    posting: u64,
    // Partial or stale override coverage requires ordinary membership lookup.
    complete: bool = true,

    fn matches(self: View, request: View) bool {
        return self.complete and request.complete and self.identity == request.identity and self.posting == request.posting;
    }
};

const Measurement = struct {
    nanos: i128,
    selected: usize,
};
const Sidecar = struct {
    view: View,
    ordinals: []const u32,

    fn select(self: Sidecar, request: View, allowed: []const u32, denied: []const u32, out: []u32) !Measurement {
        if (!self.view.matches(request)) return error.NeedsPrimary;
        const start = now();
        var bits = try std.DynamicBitSetUnmanaged.initEmpty(alloc, n);
        defer bits.deinit(alloc);
        for (allowed) |o| bits.set(o);
        for (denied) |o| bits.unset(o);
        var len: usize = 0;
        for (self.ordinals, 0..) |o, i| {
            if (o >= n) return error.NeedsPrimary;
            if (!bits.isSet(o)) continue;
            out[len] = @intCast(i);
            len += 1;
        }
        return .{ .nanos = now() - start, .selected = len };
    }
};

fn reference(ids: []const u64, allowed: []const u64, denied: []const u64, out: []u32) !Measurement {
    const start = now();
    var include = std.AutoHashMapUnmanaged(u64, void).empty;
    defer include.deinit(alloc);
    var exclude = std.AutoHashMapUnmanaged(u64, void).empty;
    defer exclude.deinit(alloc);
    try include.ensureTotalCapacity(alloc, @intCast(allowed.len));
    try exclude.ensureTotalCapacity(alloc, @intCast(denied.len));
    for (allowed) |id| try include.put(alloc, id, {});
    for (denied) |id| try exclude.put(alloc, id, {});
    var len: usize = 0;
    for (ids, 0..) |id, i| {
        if (exclude.contains(id) or !include.contains(id)) continue;
        out[len] = @intCast(i);
        len += 1;
    }
    return .{ .nanos = now() - start, .selected = len };
}

fn emptyGroups(selected: []const u32, width: usize) usize {
    var start: usize = 0;
    var cursor: usize = 0;
    var empty: usize = 0;
    while (start < visited) {
        const end = @min(visited, start + leaf_size - start % leaf_size, start + width);
        const before = cursor;
        while (cursor < selected.len and selected[cursor] < end) cursor += 1;
        if (cursor == before) empty += 1;
        start = end;
    }
    return empty;
}

fn trial(count: usize, clustered: bool) !void {
    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();
    const a = arena.allocator();
    const ordinals = try a.alloc(u32, visited);
    const ids = try a.alloc(u64, visited);
    const allowed = try a.alloc(u32, count);
    const allowed_ids = try a.alloc(u64, count);
    const denied = try a.alloc(u32, count / 127);
    const denied_ids = try a.alloc(u64, denied.len);
    for (allowed, allowed_ids, 0..) |*o, *id, i| {
        o.* = @intCast(i);
        id.* = member(o.*);
    }
    for (denied, denied_ids, 0..) |*o, *id, i| {
        o.* = @intCast(i * 127);
        id.* = member(o.*);
    }
    var prng = std.Random.DefaultPrng.init(8721);
    const random = prng.random();
    for (ordinals) |*o| o.* = random.uintLessThan(u32, n);
    // Move rows only within their original leaf. The baseline and the
    // sidecar always see the same physical order, including duplicates.
    if (clustered) {
        var start: usize = 0;
        while (start < visited) : (start += leaf_size)
            std.mem.sort(u32, ordinals[start..@min(visited, start + leaf_size)], {}, std.sort.asc(u32));
    }
    for (ids, ordinals) |*id, o| id.* = member(o);
    const oracle = try a.alloc(u32, visited);
    const actual = try a.alloc(u32, visited);
    const view = View{ .identity = 5, .posting = 6 };
    const sidecar = Sidecar{ .view = view, .ordinals = ordinals };
    var base: [rounds]i128 = undefined;
    var bitmap: [rounds]i128 = undefined;
    var selected: usize = 0;
    for (0..rounds) |round| {
        const first = round % 2 == 0;
        var ref: Measurement = undefined;
        if (first) ref = try reference(ids, allowed_ids, denied_ids, oracle);
        const candidate = try sidecar.select(view, allowed, denied, actual);
        if (!first) ref = try reference(ids, allowed_ids, denied_ids, oracle);
        try std.testing.expectEqualSlices(u32, oracle[0..ref.selected], actual[0..candidate.selected]);
        base[round] = ref.nanos;
        bitmap[round] = candidate.nanos;
        selected = candidate.selected;
    }
    std.mem.sort(i128, &base, {}, std.sort.asc(i128));
    std.mem.sort(i128, &bitmap, {}, std.sort.asc(i128));
    std.debug.print("allowed={d} clustered={} candidates={d} hash_median_us={d} bitmap_median_us={d} empty_groups=", .{
        count, clustered, selected, @divTrunc(base[rounds / 2], 1000), @divTrunc(bitmap[rounds / 2], 1000),
    });
    for (group_sizes) |width| std.debug.print("{d}:{d}/{d} ", .{ width, emptyGroups(actual[0..selected], width), emptyGroups(&.{}, width) });
    std.debug.print("\n", .{});
}

test "verified ordinal membership against exact vector ID sets" {
    for ([_]usize{ 3901, 352320 }) |count| {
        try trial(count, false);
        try trial(count, true);
    }
}

test "partial coverage and stale cuts cannot select members" {
    const view = View{ .identity = 1, .posting = 2 };
    const sidecar = Sidecar{ .view = view, .ordinals = &.{ 1, 0, 1, 2 } };
    var out: [4]u32 = undefined;
    for ([_]View{ .{ .identity = 2, .posting = 2 }, .{ .identity = 1, .posting = 3 }, .{ .identity = 1, .posting = 2, .complete = false } }) |stale| {
        try std.testing.expectError(error.NeedsPrimary, sidecar.select(stale, &.{1}, &.{}, &out));
    }
    const m = try sidecar.select(view, &.{ 1, 2 }, &.{2}, &out);
    try std.testing.expectEqualSlices(u32, &.{ 0, 2 }, out[0..m.selected]);
}
