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

pub const Counter = struct {
    child: A,
    count: std.atomic.Value(usize) = .init(0),
    bytes: std.atomic.Value(usize) = .init(0),
    active: std.atomic.Value(bool) = .init(false),

    pub fn allocator(self: *Counter) A {
        return .{ .ptr = self, .vtable = &.{ .alloc = alloc, .resize = resize, .remap = remap, .free = free } };
    }
    fn from(raw: *anyopaque) *Counter {
        return @ptrCast(@alignCast(raw));
    }
    fn alloc(raw: *anyopaque, len: usize, alignment: std.mem.Alignment, ra: usize) ?[*]u8 {
        const self = from(raw);
        const ptr = self.child.rawAlloc(len, alignment, ra) orelse return null;
        if (self.active.load(.monotonic)) {
            _ = self.count.fetchAdd(1, .monotonic);
            _ = self.bytes.fetchAdd(len, .monotonic);
        }
        return ptr;
    }
    fn resize(raw: *anyopaque, buf: []u8, alignment: std.mem.Alignment, len: usize, ra: usize) bool {
        return from(raw).child.rawResize(buf, alignment, len, ra);
    }
    fn remap(raw: *anyopaque, buf: []u8, alignment: std.mem.Alignment, len: usize, ra: usize) ?[*]u8 {
        return from(raw).child.rawRemap(buf, alignment, len, ra);
    }
    fn free(raw: *anyopaque, buf: []u8, alignment: std.mem.Alignment, ra: usize) void {
        from(raw).child.rawFree(buf, alignment, ra);
    }
};

pub var preparation: Counter = .{ .child = std.heap.c_allocator };

pub const create = "CREATE TABLE qualification (id TEXT PRIMARY KEY, n BIGINT)";
pub const insert = "INSERT INTO qualification (id, n) VALUES ('a',7),('b',1),('c',7),('d',4)";
// The statement cache uses the source text. Change only a fixed-width
// projection alias. Generate it outside the timer and require a real parse.
fn statement(buf: *[128]u8, serial: usize) ![]const u8 {
    return std.fmt.bufPrint(buf, "SELECT id AS k{d} FROM qualification WHERE n >= 4 ORDER BY n DESC, id LIMIT 2", .{1000 + serial});
}
pub fn check(a: A, body: []const u8) !void {
    const parsed = try std.json.parseFromSlice(std.json.Value, a, body, .{});
    defer parsed.deinit();
    const rows = (parsed.value.object.get("rows") orelse return error.MissingRows).array.items;
    try std.testing.expectEqual(2, rows.len);
    for (rows, [_][]const u8{ "a", "c" }) |row, id| {
        try std.testing.expectEqual(1, row.array.items.len);
        try std.testing.expectEqualStrings(id, row.array.items[0].string);
    }
}

const pairs = 31;
fn median(values: *[pairs]u64) u64 {
    std.mem.sort(u64, values, {}, std.sort.asc(u64));
    return values[pairs / 2];
}

pub fn measure(label: []const u8, candidate: Trial, counter: *Counter, client: anytype) !void {
    const trials = [_]Trial{ .original, candidate };
    defer mode.store(.original, .release);
    var buf: [128]u8 = undefined;
    for (trials, 0..) |trial, idx| {
        mode.store(trial, .release);
        try client.query(try statement(&buf, idx));
    }
    var samples: [2][pairs]u64 = undefined;
    var deltas: [pairs]i64 = undefined;
    var allocations: [2]usize = undefined;
    var requested: [2]usize = undefined;
    for (trials, 0..) |trial, idx| {
        mode.store(trial, .release);
        counter.count.store(0, .monotonic);
        counter.bytes.store(0, .monotonic);
        const sql = try statement(&buf, 2 + idx);
        counter.active.store(true, .release);
        defer counter.active.store(false, .release);
        try client.query(sql);
        allocations[idx] = counter.count.load(.monotonic);
        requested[idx] = counter.bytes.load(.monotonic);
        try std.testing.expect(allocations[idx] != 0);
    }
    for (0..pairs) |i| {
        for (0..2) |pos| {
            const idx = (i + pos) % 2;
            mode.store(trials[idx], .release);
            calls.store(0, .monotonic);
            const sql = try statement(&buf, 4 + i * 2 + pos);
            const start = time.monotonicNs();
            try client.query(sql);
            samples[idx][i] = @intCast(time.monotonicNs() - start);
            if (calls.load(.monotonic) == 0) return error.FrontendWasNotExercised;
        }
        deltas[i] = @as(i64, @intCast(samples[1][i])) - @as(i64, @intCast(samples[0][i]));
    }
    std.mem.sort(i64, &deltas, {}, std.sort.asc(i64));
    for (trials, 0..) |trial, idx| {
        const ns = median(&samples[idx]);
        std.debug.print("SQL request {s} {s} pairs={d} ns/op={d} ops/s={d} allocs={d} bytes={d} paired_delta_ns={d} interval=[{d},{d}]\n", .{ label, @tagName(trial), pairs, ns, std.time.ns_per_s / ns, allocations[idx], requested[idx], deltas[15], deltas[9], deltas[21] });
    }
}
