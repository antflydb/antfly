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

//! Test-only frontend selection for complete SQL requests. One fixture runs
//! at a time. The mounted HTTP worker may parse on a different thread.
const std = @import("std");
const time = @import("antfly_platform").time;
pub const StatementParser = @import("grammar").StatementParser;
pub const selected: Trial = if (@import("selection").shared) .shared else .scratch;
pub const linked = false;
const A = std.mem.Allocator;
pub const Trial = enum(u8) { original, scratch, shared };
var mode: std.atomic.Value(Trial) = .init(.original);
var calls: std.atomic.Value(usize) = .init(0);

pub fn statementTrial() Trial {
    _ = calls.fetchAdd(1, .monotonic);
    return mode.load(.acquire);
}

const Counter = struct {
    child: A,
    count: std.atomic.Value(usize) = .init(0),
    bytes: std.atomic.Value(usize) = .init(0),

    pub fn allocator(self: *Counter) A {
        return .{ .ptr = self, .vtable = &.{ .alloc = alloc, .resize = resize, .remap = remap, .free = free } };
    }
    fn from(raw: *anyopaque) *Counter {
        return @ptrCast(@alignCast(raw));
    }
    fn alloc(raw: *anyopaque, len: usize, alignment: std.mem.Alignment, ra: usize) ?[*]u8 {
        const self = from(raw);
        const ptr = self.child.rawAlloc(len, alignment, ra) orelse return null;
        _ = self.count.fetchAdd(1, .monotonic);
        _ = self.bytes.fetchAdd(len, .monotonic);
        return ptr;
    }
    fn resize(raw: *anyopaque, buf: []u8, alignment: std.mem.Alignment, len: usize, ra: usize) bool {
        const self = from(raw);
        if (!self.child.rawResize(buf, alignment, len, ra)) return false;
        _ = self.bytes.fetchAdd(len -| buf.len, .monotonic);
        return true;
    }
    fn remap(raw: *anyopaque, buf: []u8, alignment: std.mem.Alignment, len: usize, ra: usize) ?[*]u8 {
        const self = from(raw);
        const ptr = self.child.rawRemap(buf, alignment, len, ra) orelse return null;
        _ = self.bytes.fetchAdd(len -| buf.len, .monotonic);
        return ptr;
    }
    fn free(raw: *anyopaque, buf: []u8, alignment: std.mem.Alignment, ra: usize) void {
        from(raw).child.rawFree(buf, alignment, ra);
    }
};

// The SQL plan cache can retain its allocator after query completion.
// The test owns one counter per cold plan until the server is closed.
// Only instrument statement preparation in the untimed pass, excluding
// unrelated background work and client-side JSON parsing.
pub const Counters = [2][2]Counter;
var capture: std.atomic.Value(?*Counter) = .init(null);

pub fn statementAllocator(backing: A) A {
    const counter = capture.swap(null, .acq_rel) orelse return backing;
    counter.* = .{ .child = backing };
    return counter.allocator();
}

const Workload = enum { point, ranked };

pub const create = "CREATE TABLE qualification (id TEXT PRIMARY KEY, n BIGINT)";
pub const insert = "INSERT INTO qualification (id, n) VALUES ('a',7),('b',1),('c',7),('d',4)";
// The statement cache uses the source text. Change only a fixed-width
// projection alias. Generate it outside the timer and require a real parse.
fn statement(work: Workload, buf: *[128]u8, serial: usize) ![]const u8 {
    if (work == .point) return std.fmt.bufPrint(buf, "SELECT id AS k{d} FROM qualification WHERE id = 'a'", .{1000 + serial});
    return std.fmt.bufPrint(buf, "SELECT id AS k{d} FROM qualification WHERE n >= 4 ORDER BY n DESC, id LIMIT 2", .{1000 + serial});
}
pub fn check(a: A, sql: []const u8, body: []const u8) !void {
    const parsed = try std.json.parseFromSlice(std.json.Value, a, body, .{});
    defer parsed.deinit();
    const rows = (parsed.value.object.get("rows") orelse return error.MissingRows).array.items;
    const ids = [_][]const u8{ "a", "c" };
    const expected = ids[0..if (std.mem.endsWith(u8, sql, "'a'")) @as(usize, 1) else ids.len];
    try std.testing.expectEqual(expected.len, rows.len);
    for (rows, expected) |row, id| {
        try std.testing.expectEqual(1, row.array.items.len);
        try std.testing.expectEqualStrings(id, row.array.items[0].string);
    }
}

const pairs = 31;
fn median(values: *[pairs]u64) u64 {
    std.mem.sort(u64, values, {}, std.sort.asc(u64));
    return values[pairs / 2];
}

pub fn measure(label: []const u8, candidate: Trial, counters: *Counters, client: anytype) !void {
    for ([_]Workload{ .point, .ranked }, counters) |work, *per_plan| try compare(label, candidate, work, per_plan, client);
}

fn compare(label: []const u8, candidate: Trial, work: Workload, per_plan: *[2]Counter, client: anytype) !void {
    const trials = [_]Trial{ .original, candidate };
    defer mode.store(.original, .release);
    var buf: [128]u8 = undefined;
    for (trials, 0..) |trial, idx| {
        mode.store(trial, .release);
        try client.query(try statement(work, &buf, idx));
    }
    var samples: [2][pairs]u64 = undefined;
    var deltas: [pairs]i64 = undefined;
    var allocations: [2]usize = undefined;
    var requested: [2]usize = undefined;
    for (trials, 0..) |trial, idx| {
        mode.store(trial, .release);
        const sql = try statement(work, &buf, 2 + idx);
        calls.store(0, .monotonic);
        const counter = &per_plan[idx];
        capture.store(counter, .release);
        defer capture.store(null, .release);
        try client.query(sql);
        try std.testing.expectEqual(1, calls.load(.acquire));
        try std.testing.expect(capture.load(.acquire) == null);
        allocations[idx] = counter.count.load(.monotonic);
        requested[idx] = counter.bytes.load(.monotonic);
        try std.testing.expect(allocations[idx] != 0);
    }
    for (0..pairs) |i| {
        for (0..2) |pos| {
            const idx = (i + pos) % 2;
            mode.store(trials[idx], .release);
            calls.store(0, .monotonic);
            const sql = try statement(work, &buf, 4 + i * 2 + pos);
            const start = time.monotonicNs();
            try client.query(sql);
            samples[idx][i] = @intCast(time.monotonicNs() - start);
            try std.testing.expectEqual(1, calls.load(.acquire));
        }
        deltas[i] = @as(i64, @intCast(samples[1][i])) - @as(i64, @intCast(samples[0][i]));
    }
    std.mem.sort(i64, &deltas, {}, std.sort.asc(i64));
    for (trials, 0..) |trial, idx| {
        const ns = median(&samples[idx]);
        std.debug.print("SQL request {s} {s} {s} pairs={d} ns/op={d} ops/s={d} preparation_allocs={d} preparation_bytes={d} paired_delta_ns={d} interval=[{d},{d}]\n", .{ label, @tagName(work), @tagName(trial), pairs, ns, std.time.ns_per_s / ns, allocations[idx], requested[idx], deltas[pairs / 2], deltas[9], deltas[pairs - 10] });
    }
}
