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

//! Borrow a bounded slice of a merge's scratch for adjacent physical blocks.
//! The cursor still decodes and verifies each block as it reaches it.
const std = @import("std");
const Window = @This();

buffer: []u8 = &.{},
first: usize = 0,
loaded: usize = 0,

/// Only whole forward scans opt in. The caller keeps the same backing file
/// for this window's lifetime. Returned bytes expire at the next read.
pub fn read(self: *Window, reader: anytype, base: usize, blocks: anytype, index: usize) !?[]const u8 {
    return self.readPaced(reader, base, blocks, index, null);
}

pub fn readPaced(self: *Window, reader: anytype, base: usize, blocks: anytype, index: usize, pacer: anytype) !?[]const u8 {
    if (self.buffer.len == 0) return null;
    const block = blocks[index].window;
    const start: usize = block.physicalRelativeOffset();
    const len: usize = block.physicalLen();
    if (len == 0 or len > self.buffer.len) return null;
    if (start >= self.first) {
        const offset = start - self.first;
        if (offset <= self.loaded and len <= self.loaded - offset)
            return self.buffer[offset..][0..len];
    }
    var extent = len;
    for (blocks[index + 1 ..]) |next| {
        const size: usize = next.window.physicalLen();
        if (size == 0 or size > self.buffer.len - extent) break;
        if (@as(u64, start) + extent != next.window.physicalRelativeOffset()) break;
        extent += size;
    }
    if (extent == len) return null;
    if (comptime @TypeOf(pacer) != @TypeOf(null)) {
        if (pacer) |p| try p.beforeRead(extent);
    }
    self.loaded = 0;
    reader.readRangeInto(try std.math.add(u64, base, start), self.buffer[0..extent]) catch |err| {
        // A reader may need another allocation for aligned I/O or to
        // emulate read-into. Stop speculating on this stream under pressure.
        switch (@as(anyerror, err)) {
            error.OutOfMemory, error.ResourceBudgetExceeded => {
                self.buffer = &.{};
                return null;
            },
            else => return err,
        }
    };
    self.first = start;
    self.loaded = extent;
    return self.buffer[0..len];
}

const FakeBlock = struct {
    window: struct {
        offset: u32,
        size: u32,

        fn physicalRelativeOffset(self: @This()) u32 {
            return self.offset;
        }
        fn physicalLen(self: @This()) u32 {
            return self.size;
        }
    },
    fn block(offset: u32, size: u32) FakeBlock {
        return .{ .window = .{ .offset = offset, .size = size } };
    }
};

const FakeReader = struct {
    calls: usize = 0,
    fail: bool = false,
    limit: usize = std.math.maxInt(usize),
    fn readRangeInto(self: *@This(), start: u64, bytes: []u8) !void {
        self.calls += 1;
        @memset(bytes, 0);
        if (bytes.len > self.limit) return error.OutOfMemory;
        if (self.fail) return error.ReadFailed;
        for (bytes, 0..) |*p, i| p.* = @intCast(start + i);
    }
};

test "merge reads join only adjacent complete blocks and respect the byte limit" {
    var bytes: [8]u8 = undefined;
    var w: Window = .{ .buffer = &bytes };
    var r: FakeReader = .{};
    const b = [_]FakeBlock{ FakeBlock.block(3, 3), FakeBlock.block(6, 5), FakeBlock.block(11, 1), FakeBlock.block(14, 9) };
    try std.testing.expectEqualSlices(u8, &.{ 13, 14, 15 }, (try w.read(&r, 10, &b, 0)).?);
    try std.testing.expectEqualSlices(u8, &.{ 16, 17, 18, 19, 20 }, (try w.read(&r, 10, &b, 1)).?);
    try std.testing.expect(try w.read(&r, 10, &b, 2) == null);
    try std.testing.expect(try w.read(&r, 10, &b, 3) == null);
    try std.testing.expectEqual(1, r.calls);
}

test "merge read failure invalidates old contents and never hides a short read" {
    var bytes: [4]u8 = undefined;
    var w: Window = .{ .buffer = &bytes };
    var r: FakeReader = .{};
    const b = [_]FakeBlock{ FakeBlock.block(0, 2), FakeBlock.block(2, 2), FakeBlock.block(4, 2), FakeBlock.block(6, 2) };
    _ = try w.read(&r, 0, &b, 0);
    r.fail = true;
    try std.testing.expectError(error.ReadFailed, w.read(&r, 0, &b, 2));
    r.fail = false;
    try std.testing.expectEqualSlices(u8, &.{ 0, 1 }, (try w.read(&r, 0, &b, 0)).?);
    try std.testing.expectEqual(3, r.calls);
}

test "merge read falls back once when the reader cannot allocate a larger extent" {
    var bytes: [6]u8 = undefined;
    var w: Window = .{ .buffer = &bytes };
    var r: FakeReader = .{ .limit = 2 };
    const b = [_]FakeBlock{ FakeBlock.block(0, 2), FakeBlock.block(2, 2), FakeBlock.block(4, 2) };
    for (0..b.len) |i| try std.testing.expect(try w.read(&r, 0, &b, i) == null);
    try std.testing.expectEqual(1, r.calls);
}
