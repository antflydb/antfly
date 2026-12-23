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

//! On-disk transition from the bounded ring to a durable stream. A cursor
//! is the last consumed sequence, so its successor must still exist.
const std = @import("std");
const S = []const u8;
pub const slots = 256;
pub const event_keys = 128;

/// Each insert-only restore page fits in one change event. The caller
/// conditions publication on the same control record, grant and stream.
pub const RestoreProgress = struct {
    archive: S,
    scope: S,
    total: u64,
    rows: u64 = 0,
    head: u64 = 0,
    last: S = "",

    pub fn validate(self: RestoreProgress, archive: S, stamp: S, total: u64, head: u64) !void {
        if (!std.mem.eql(u8, self.archive, archive) or !std.mem.eql(u8, self.scope, stamp) or
            self.total != total or self.rows > total or self.head != head or
            self.head > self.rows or (self.rows == 0) != (self.last.len == 0) or
            self.head < self.rows / event_keys + @as(u64, @intFromBool(self.rows % event_keys != 0)))
            return error.VersionConflict;
    }

    /// A read-only probe reads the head before the checkpoint. An in-flight
    /// page may commit between the two reads. Confirm a newer checkpoint
    /// against one fresh head without relaxing the exact sequence check.
    pub fn validateProbe(self: RestoreProgress, archive: S, stamp: S, total: u64, observed: u64, context: anytype, comptime readHead: anytype) !void {
        if (self.head <= observed) return self.validate(archive, stamp, total, observed);
        // Never refresh a foreign or malformed checkpoint.
        try self.validate(archive, stamp, total, self.head);
        if (try readHead(context) != self.head) return error.VersionConflict;
    }

    pub fn advance(self: RestoreProgress, stamp: S, after: ?u64, keys: []const S) !RestoreProgress {
        if (after != self.rows or !std.mem.eql(u8, self.scope, stamp)) return error.VersionConflict;
        if (keys.len == 0 or keys.len > event_keys or self.rows > self.total or keys.len > self.total - self.rows)
            return error.InvalidQueryRequest;
        var next = self;
        for (keys) |key| {
            if (!std.mem.lessThan(u8, next.last, key)) return error.InvalidQueryRequest;
            next.last = key;
        }
        next.head = std.math.add(u64, self.head, 1) catch return error.SqlProgramLimitExceeded;
        next.rows += keys.len;
        return next;
    }
};

pub const Head = struct {
    write_bytes: ?u64 = null,
    sequence: u64 = 0,
    durable_from: ?u64 = null,
    indexed: bool = false,
    search: ?@import("tenant_partitions.zig").State = null,
    raw_from: ?u64 = null,

    pub fn admitRaw(self: *Head, enabled: bool) !void {
        if (self.raw_from) |first| {
            if (first == 0 or first > self.sequence or first < (self.durable_from orelse return error.CursorExpired)) return error.CursorExpired;
            if (!enabled) return error.Forbidden;
        } else if (enabled) {
            if (self.durable_from == null) return error.Forbidden;
            self.raw_from = std.math.add(u64, self.sequence, 1) catch return error.SqlProgramLimitExceeded;
        }
    }

    pub fn admit(self: *Head, durable: bool, indexed: bool) !void {
        if (self.durable_from) |first| {
            if (first == 0 or first > self.sequence) return error.CursorExpired;
            if (!durable) return error.Forbidden;
        } else if (durable) {
            self.durable_from = std.math.add(u64, self.sequence, 1) catch return error.SqlProgramLimitExceeded;
        }
        if (self.indexed and !indexed) return error.Forbidden;
    }

    pub fn ringEnd(self: Head) u64 {
        return if (self.durable_from) |first| first - 1 else self.sequence;
    }

    pub fn validate(self: Head, pos: u64) !void {
        if (pos > self.sequence or self.ringEnd() -| pos > slots) return error.CursorExpired;
    }

    pub fn slot(self: Head, a: std.mem.Allocator, prefix: S, seq: u64) !S {
        if (self.durable_from) |start| if (seq >= start) return std.fmt.allocPrint(a, "{s}log/{d}", .{ prefix, seq });
        return std.fmt.allocPrint(a, "{s}{d}", .{ prefix, seq % slots });
    }
};

pub const Ack = struct {
    from: u64,
    through: u64,
    scope: S,

    pub fn validate(self: Ack, stamp: S, pos: u64, last: u64) !void {
        if (!std.mem.eql(u8, self.scope, stamp) or pos != self.from or self.through <= pos or self.through > last or self.through - pos > 32) return error.VersionConflict;
    }
};

test "restore probe confirms only a checkpoint committed between its reads" {
    const Reader = struct {
        calls: usize = 0,
        current: ?u64 = 2,

        fn head(r: *@This()) !u64 {
            r.calls += 1;
            return r.current orelse error.ReadUnavailable;
        }
    };
    var reader: Reader = .{};
    const page = RestoreProgress{ .archive = "archive", .scope = "scope", .total = 130, .rows = 128, .head = 2, .last = "b" };
    try page.validateProbe("archive", "scope", 130, 2, &reader, Reader.head);
    try std.testing.expectError(error.VersionConflict, page.validateProbe("archive", "scope", 130, 3, &reader, Reader.head));
    try std.testing.expectError(error.VersionConflict, page.validateProbe("other", "scope", 130, 1, &reader, Reader.head));
    try std.testing.expectError(error.VersionConflict, page.validateProbe("archive", "revoked", 130, 1, &reader, Reader.head));
    try std.testing.expectEqual(@as(usize, 0), reader.calls);
    try page.validateProbe("archive", "scope", 130, 1, &reader, Reader.head);
    try std.testing.expectEqual(@as(usize, 1), reader.calls);
    for ([_]u64{ 1, 3 }) |seq| {
        reader.current = seq;
        try std.testing.expectError(error.VersionConflict, page.validateProbe("archive", "scope", 130, 1, &reader, Reader.head));
    }
    reader.current = null;
    try std.testing.expectError(error.ReadUnavailable, page.validateProbe("archive", "scope", 130, 1, &reader, Reader.head));
    try std.testing.expectEqual(@as(usize, 4), reader.calls);
    // A write must still match the original guarded head.
    try std.testing.expectError(error.VersionConflict, page.validate("archive", "scope", 130, 1));
}

test "restore requires consecutive sorted insert pages and the original destination scope" {
    const start = RestoreProgress{ .archive = "archive", .scope = "scope", .total = 130 };
    const page = try start.advance("scope", 0, &.{ "a", "b" });
    try page.validate("archive", "scope", 130, 1);
    try std.testing.expectEqual(@as(u64, 2), page.rows);
    try std.testing.expectError(error.VersionConflict, page.validate("other", "scope", 130, 1));
    try std.testing.expectError(error.VersionConflict, page.validate("archive", "scope", 131, 1));
    try std.testing.expectError(error.VersionConflict, page.validate("archive", "scope", 130, 2));
    try std.testing.expectError(error.VersionConflict, page.advance("new-scope", 2, &.{"c"}));
    try std.testing.expectError(error.VersionConflict, page.advance("scope", 0, &.{"c"}));
    try std.testing.expectError(error.InvalidQueryRequest, page.advance("scope", 2, &.{}));
    try std.testing.expectError(error.InvalidQueryRequest, page.advance("scope", 2, &.{"b"}));
    try std.testing.expectError(error.InvalidQueryRequest, page.advance("scope", 2, &.{ "d", "c" }));
    try std.testing.expectError(error.InvalidQueryRequest, page.advance("scope", 2, &.{ "d", "d" }));
    const impossible = RestoreProgress{ .archive = "archive", .scope = "scope", .total = 130, .rows = 129, .head = 1, .last = "z" };
    try std.testing.expectError(error.VersionConflict, impossible.validate("archive", "scope", 130, 1));
}

test "upgrade freezes ring horizon while the durable stream wraps repeatedly" {
    var region = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer region.deinit();
    const a = region.allocator();
    var head = try std.json.parseFromSliceLeaky(Head, a, "{\"sequence\":300}", .{});
    try head.admit(true, false);
    try std.testing.expectEqual(@as(?u64, 301), head.durable_from);
    head.sequence = 2057;
    try head.validate(44);
    try std.testing.expectError(error.CursorExpired, head.validate(43));
    try std.testing.expectError(error.CursorExpired, head.validate(2058));
    try std.testing.expectEqualStrings("p/44", try head.slot(a, "p/", 300));
    try std.testing.expectEqualStrings("p/log/301", try head.slot(a, "p/", 301));
    try std.testing.expectEqualStrings("p/log/557", try head.slot(a, "p/", 557));
    try std.testing.expectError(error.Forbidden, head.admit(false, false));
    try head.admit(true, false);
    try std.testing.expectEqual(@as(?u64, 301), head.durable_from);
}

test "job acknowledgments compare position and incarnation and never skip the page limit" {
    const ack: Ack = .{ .from = 11, .through = 43, .scope = "reader-v1" };
    try ack.validate("reader-v1", 11, 43);
    try std.testing.expectError(error.VersionConflict, ack.validate("reader-v1", 43, 43));
    try std.testing.expectError(error.VersionConflict, ack.validate("reader-v1", 11, 42));
    try std.testing.expectError(error.VersionConflict, ack.validate("reader-v2", 11, 43));
    try std.testing.expectError(error.VersionConflict, (Ack{ .from = 0, .through = 33, .scope = "s" }).validate("s", 0, 33));
}

test "tenant raw capture starts at the durable suffix and cannot silently stop" {
    var head: Head = .{ .sequence = 51 };
    try std.testing.expectError(error.Forbidden, head.admitRaw(true));
    try head.admit(true, false);
    try head.admitRaw(true);
    try std.testing.expectEqual(@as(?u64, 52), head.raw_from);
    head.sequence = 54;
    try head.admitRaw(true);
    try std.testing.expectEqual(@as(?u64, 52), head.raw_from);
    try std.testing.expectError(error.Forbidden, head.admitRaw(false));
    head.raw_from = 51;
    try std.testing.expectError(error.CursorExpired, head.admitRaw(true));
    head.raw_from = 55;
    try std.testing.expectError(error.CursorExpired, head.admitRaw(true));
}
