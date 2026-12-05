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

//! Credential discovery checks the original request between bounded reads.
const std = @import("std");

pub fn readAlloc(alloc: std.mem.Allocator, io: std.Io, path: []const u8, max_bytes: usize, control: anytype) ![]u8 {
    try control.checkFileRead(io);
    const file = try std.Io.Dir.cwd().openFile(io, path, .{});
    defer file.close(io);
    var bytes: std.ArrayList(u8) = .empty;
    defer bytes.deinit(alloc);
    var buffer: [16 * 1024]u8 = undefined;
    while (true) {
        try control.checkFileRead(io);
        const room = max_bytes - bytes.items.len;
        const dest = buffer[0..@min(buffer.len, room +| 1)];
        const count = file.readStreaming(io, &.{dest}) catch |err| switch (err) {
            error.EndOfStream => 0,
            else => return err,
        };
        try control.checkFileRead(io);
        if (count == 0) return bytes.toOwnedSlice(alloc);
        if (count > room) return error.StreamTooLong;
        try bytes.appendSlice(alloc, dest[0..count]);
    }
}

test "credential file read observes cancellation between chunks" {
    const Gate = struct {
        calls: usize = 0,
        failure: anyerror = error.Cancelled,
        pub fn checkFileRead(self: *@This(), _: std.Io) !void {
            self.calls += 1;
            if (self.calls == 4) return self.failure;
        }
    };
    const a = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const data: [32 * 1024]u8 = @splat('x');
    try tmp.dir.writeFile(io, .{ .sub_path = "config", .data = &data });
    const path = try tmp.dir.realPathFileAlloc(io, "config", a);
    defer a.free(path);
    var uninterrupted: Gate = .{ .calls = 5 };
    const actual = try readAlloc(a, io, path, data.len, &uninterrupted);
    defer a.free(actual);
    try std.testing.expectEqualSlices(u8, &data, actual);
    var gate: Gate = .{};
    try std.testing.expectError(error.Cancelled, readAlloc(a, io, path, data.len, &gate));
    try std.testing.expectEqual(@as(usize, 4), gate.calls);
    var expired: Gate = .{ .failure = error.Timeout };
    try std.testing.expectError(error.Timeout, readAlloc(a, io, path, data.len, &expired));
}
