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

pub const Head = struct {
    sequence: u64 = 0,
    durable_from: ?u64 = null,
    indexed: bool = false,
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
