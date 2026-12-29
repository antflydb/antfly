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

//! Commit timeline admission. Only versioned range state may supply these
//! bounds. Local Raft indexes and recovery timestamps are not logical times.
const std = @import("std");

// High 64 bits are physical ticks, low 64 bits break ties. Zero is the
// baseline. Reserve maxInt for an exclusive end even at clock exhaustion.
pub const Time = enum(u128) {
    _,

    pub fn tick(physical: u64) Time {
        return @fromBackingInt(@intCast(@as(u128, physical) << 64));
    }

    pub fn next(t: Time) !Time {
        if (@backingInt(t) >= std.math.maxInt(u128) - 1) return error.ClockExhausted;
        return @fromBackingInt(@intCast(@backingInt(t) + 1));
    }

    pub fn later(a: Time, b: Time) Time {
        return @fromBackingInt(@intCast(@max(@backingInt(a), @backingInt(b))));
    }
};

/// Fast writes and prepare votes share the same lower bound. Validate
/// proposals against replicated state again at apply. Already reserved
/// intents instead constrain the close until locally resolved.
pub fn earliest(physical: u64, dependency: Time, last: Time, closed: Time) !Time {
    return Time.tick(physical).later(try dependency.later(last).later(closed).next());
}

/// Votes must already be bound to the unique ordered participant set by 2PC.
pub fn decision(expected: usize, votes: []const Time) !Time {
    if (expected == 0 or votes.len != expected) return error.IncompletePrepare;
    var result = Time.tick(0);
    for (votes) |vote| {
        if (@backingInt(vote) == 0 or @backingInt(vote) == std.math.maxInt(u128)) return error.InvalidVote;
        result = result.later(vote);
    }
    return result;
}

pub const Interval = struct {
    since: Time,
    upper: Time,

    pub fn point(t: Time) !Interval {
        if (@backingInt(t) == std.math.maxInt(u128)) return error.InvalidInstant;
        return .{ .since = t, .upper = @fromBackingInt(@intCast(@backingInt(t) + 1)) };
    }
};

/// A contiguous interval for the exact retained primary and all operators
/// pinned to it. Encode logical instants as fixed-width big-endian bytes so
/// the internal RPC never round-trips a 128-bit value through JSON numbers.
pub const Window = struct {
    lineage: [16]u8,
    incarnation: [16]u8,
    close_position: u64,
    applied_position: u64,
    since: [16]u8,
    upper: [16]u8,

    pub fn init(lineage: [16]u8, incarnation: [16]u8, span: Interval, closed_at: u64, applied_at: u64) Window {
        var value = Window{ .close_position = closed_at, .applied_position = applied_at, .lineage = lineage, .incarnation = incarnation, .since = undefined, .upper = undefined };
        std.mem.writeInt(u128, &value.since, @backingInt(span.since), .big);
        std.mem.writeInt(u128, &value.upper, @backingInt(span.upper), .big);
        return value;
    }

    pub fn interval(self: Window, expected: [16]u8) !?Interval {
        const zero: [16]u8 = @splat(0);
        if (std.meta.eql(zero, self.lineage) or std.meta.eql(zero, expected) or !std.meta.eql(expected, self.incarnation))
            return error.IncompatibleTimeline;
        const lower = std.mem.readInt(u128, &self.since, .big);
        const upper = std.mem.readInt(u128, &self.upper, .big);
        if (lower == 0 and upper == 0) return null;
        if (lower >= upper) return error.InvalidHistory;
        return .{ .since = @fromBackingInt(lower), .upper = @fromBackingInt(upper) };
    }
};

fn requireApplied(close_position: u64, applied_position: u64) !void {
    if (close_position == 0 or applied_position < close_position) return error.CloseNotApplied;
}

/// A pin contributes one contiguous interval. Intersect it directly for
/// both in-flight statements and sealed paging generations. Keep checking
/// every owner even when an earlier pin has no usable coverage.
pub const PinnedIntersection = struct {
    lineage: ?[16]u8 = null,
    since: u128 = 0,
    upper: u128 = std.math.maxInt(u128),

    pub fn include(self: *@This(), window: Window, expected: [16]u8, covered: bool) !void {
        const span = try window.interval(expected);
        try requireApplied(window.close_position, window.applied_position);
        if (self.lineage) |lineage| {
            if (!std.meta.eql(lineage, window.lineage)) return error.IncompatibleTimeline;
        }
        self.lineage = window.lineage;
        if (!covered or span == null) {
            self.upper = 0;
            return;
        }
        self.since = @max(self.since, @backingInt(span.?.since));
        self.upper = @min(self.upper, @backingInt(span.?.upper));
    }

    pub fn latest(self: @This(), minimum: u128) ?Time {
        if (self.lineage == null or @max(minimum, self.since) >= self.upper) return null;
        return @fromBackingInt(@intCast(self.upper - 1));
    }
};

pub const Component = struct {
    lineage: [16]u8,
    closed: Time,
    close_position: u64,
    applied_position: u64,
    unresolved_min: ?Time,
    // Sorted, non-overlapping native coverage. Gaps are significant.
    history: []const Interval,

    fn validate(c: Component, lineage: [16]u8) !void {
        if (!std.meta.eql(c.lineage, lineage)) return error.IncompatibleTimeline;
        try requireApplied(c.close_position, c.applied_position);
        if (@backingInt(c.closed) == std.math.maxInt(u128)) return error.InvalidInstant;
        var end: u128 = 0;
        for (c.history) |span| {
            if (@backingInt(span.since) < end or @backingInt(span.since) >= @backingInt(span.upper))
                return error.InvalidHistory;
            end = @backingInt(span.upper);
        }
    }
};

/// Call after checking exact route and component membership. The returned
/// time is a candidate until every owner has successfully pinned it.
/// Each pass either terminates or removes at least one disjoint span.
pub fn select(components: []const Component, minimum: Time, cursors: []usize) !?Time {
    if (components.len == 0 or cursors.len != components.len) return error.IncompleteCoverage;
    var upper: u128 = std.math.maxInt(u128);
    for (components, cursors) |c, *cursor| {
        try c.validate(components[0].lineage);
        upper = @min(upper, @backingInt(c.closed) + 1);
        if (c.unresolved_min) |debt| upper = @min(upper, @backingInt(debt));
        cursor.* = c.history.len;
    }
    while (upper > @backingInt(minimum)) {
        var since = @backingInt(minimum);
        for (components, cursors) |c, *cursor| {
            while (cursor.* > 0 and @backingInt(c.history[cursor.* - 1].since) >= upper) cursor.* -= 1;
            if (cursor.* == 0) return null;
            const span = c.history[cursor.* - 1];
            upper = @min(upper, @backingInt(span.upper));
            since = @max(since, @backingInt(span.since));
        }
        if (since < upper) return @fromBackingInt(@intCast(upper - 1));
    }
    return null;
}

test "sparse logical coverage matches exhaustive intersection" {
    const timeline = @This();
    const base = timeline.Time.tick(77);
    const span = timeline.Interval;
    var backing: [3][4]span = undefined;
    var sets: [3]timeline.Component = undefined;
    var scratch: [3]usize = undefined;
    for (0..4096) |bits| {
        var mask: usize = bits;
        var intersection: usize = 15;
        for (&sets, &backing) |*owner, *history| {
            const coverage = mask & 15;
            mask >>= 4;
            intersection &= coverage;
            var count: usize = 0;
            for (0..4) |i| {
                if ((coverage & (@as(usize, 1) << @intCast(i))) == 0) continue;
                history[count] = try span.point(@fromBackingInt(@intCast(@backingInt(base) + i)));
                count += 1;
            }
            owner.* = .{
                .lineage = @splat(2),
                .closed = timeline.Time.tick(78),
                .close_position = 1,
                .applied_position = 1,
                .unresolved_min = null,
                .history = history[0..count],
            };
        }
        for (0..5) |floor| {
            var expected: ?timeline.Time = null;
            for (floor..4) |i| {
                if ((intersection & (@as(usize, 1) << @intCast(i))) != 0)
                    expected = @fromBackingInt(@intCast(@backingInt(base) + i));
            }
            const actual = try timeline.select(&sets, @fromBackingInt(@intCast(@backingInt(base) + floor)), &scratch);
            try std.testing.expectEqual(expected, actual);
        }
    }
}

test "logical time rejects invalid coverage and reserved timestamps" {
    const end: Time = @fromBackingInt(@intCast(std.math.maxInt(u128)));
    const last: Time = @fromBackingInt(@intCast(std.math.maxInt(u128) - 1));
    const first = Time.tick(1);
    try std.testing.expectError(error.ClockExhausted, earliest(2, last, first, first));
    try std.testing.expectError(error.InvalidInstant, Interval.point(end));
    try std.testing.expectError(error.InvalidVote, decision(1, &.{end}));
    try std.testing.expectError(error.InvalidVote, decision(1, &.{Time.tick(0)}));
    var scratch: [1]usize = undefined;
    const point = try Interval.point(first);
    var owner = Component{
        .lineage = @splat(1),
        .closed = last,
        .close_position = 4,
        .applied_position = 4,
        .unresolved_min = null,
        .history = &.{ point, point },
    };
    try std.testing.expectError(error.InvalidHistory, select(&.{owner}, first, &scratch));
    owner.history = &.{try Interval.point(last)};
    try std.testing.expectEqual(@as(?Time, last), try select(&.{owner}, last, &scratch));
}

test "pinned visibility agrees with sparse selection, checks empty and invalid pins and enforces the floor" {
    const origin: [16]u8 = @splat(5);
    const a: [16]u8 = @splat(1);
    const b: [16]u8 = @splat(2);
    const first = Window.init(origin, a, .{ .since = Time.tick(1), .upper = Time.tick(7) }, 2, 3);
    var second = Window.init(origin, b, .{ .since = Time.tick(5), .upper = Time.tick(8) }, 11, 11);
    var pins: PinnedIntersection = .{};
    try std.testing.expect(pins.latest(0) == null);
    try pins.include(first, a, true);
    try pins.include(second, b, true);
    var spans = [_]Interval{ (try first.interval(a)).?, (try second.interval(b)).? };
    const components = [_]Component{
        .{ .history = spans[0..1], .closed = @fromBackingInt(@backingInt(Time.tick(7)) - 1), .close_position = 2, .applied_position = 3, .lineage = origin, .unresolved_min = null },
        .{ .history = spans[1..2], .closed = @fromBackingInt(@backingInt(Time.tick(8)) - 1), .close_position = 11, .applied_position = 11, .lineage = origin, .unresolved_min = null },
    };
    var cursors: [2]usize = undefined;
    for (0..9) |n| {
        const floor = Time.tick(n);
        try std.testing.expectEqual(try select(&components, floor, &cursors), pins.latest(@backingInt(floor)));
    }
    try pins.include(first, a, false);
    try std.testing.expect(pins.latest(0) == null);
    second.applied_position = 10;
    try std.testing.expectError(error.CloseNotApplied, pins.include(second, b, true));
    second.applied_position = 11;
    second.lineage = a;
    try std.testing.expectError(error.IncompatibleTimeline, pins.include(second, b, true));
}
