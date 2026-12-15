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

//! Private backing for archive schema history. Only a compact offset directory
//! stays in memory; hosts seal serialized schemas with a task-local key.
//! Freestanding callers have no filesystem and use the same interface in memory.
const std = @import("std");
const builtin = @import("builtin");
const platform = @import("antfly_platform");
const RecordFile = platform.scratch.RecordFile;

pub const Spool = struct {
    pub const Ref = RecordFile.Ref;
    alloc: std.mem.Allocator,
    io_impl: ?*std.Io.Threaded = null,
    records: ?RecordFile = null,
    memory: std.ArrayListUnmanaged(u8) = .empty,

    pub fn deinit(self: *Spool) void {
        if (comptime builtin.os.tag == .freestanding) {
            std.crypto.secureZero(u8, self.memory.items);
            self.memory.deinit(self.alloc);
        } else if (self.io_impl) |impl| {
            self.records.?.deinit();
            impl.deinit();
            self.alloc.destroy(impl);
        }
        self.* = undefined;
    }

    fn ensureFile(self: *Spool) !void {
        if (self.records != null) return;
        const impl = try self.alloc.create(std.Io.Threaded);
        errdefer self.alloc.destroy(impl);
        impl.* = std.Io.Threaded.init(self.alloc, .{});
        errdefer impl.deinit();
        const directory = platform.env.getenv("TMPDIR") orelse platform.env.getenv("TEMP") orelse "/tmp";
        self.records = try RecordFile.create(self.alloc, impl.io(), directory);
        self.io_impl = impl;
    }

    pub fn append(self: *Spool, bytes: []const u8) !Ref {
        if (comptime builtin.os.tag == .freestanding) {
            const ref: Ref = .{ .offset = self.memory.items.len, .len = bytes.len };
            try self.memory.appendSlice(self.alloc, bytes);
            return ref;
        }
        try self.ensureFile();
        return self.records.?.append(bytes);
    }

    pub fn read(self: *Spool, alloc: std.mem.Allocator, ref: Ref) ![]u8 {
        if (comptime builtin.os.tag == .freestanding) {
            if (ref.offset > self.memory.items.len or ref.len > self.memory.items.len - ref.offset) return error.InvalidMetadataBatch;
            return alloc.dupe(u8, self.memory.items[@intCast(ref.offset)..][0..ref.len]);
        }
        const records = if (self.records) |*r| r else return error.InvalidMetadataBatch;
        return records.read(alloc, ref) catch |err| switch (err) {
            error.InvalidRecord, error.AuthenticationFailed => error.InvalidMetadataBatch,
            else => return err,
        };
    }
};

test "portable archive schema scratch authenticates ciphertext and record positions" {
    if (comptime builtin.os.tag == .freestanding) return error.SkipZigTest;
    const alloc = std.testing.allocator;
    const schema = "private layout definition";
    const other_schema = "another layout definition";
    var spool: Spool = .{ .alloc = alloc };
    defer spool.deinit();
    var other: Spool = .{ .alloc = alloc };
    defer other.deinit();

    const first = try spool.append(schema);
    const second = try spool.append(other_schema);
    const independent = try other.append(schema);
    const io = spool.io_impl.?.io();
    const file = spool.records.?.fileForTest();
    var wire: [schema.len + RecordFile.overhead]u8 = undefined;
    try std.testing.expectEqual(wire.len, try file.readPositionalAll(io, &wire, first.offset));
    try std.testing.expect(std.mem.indexOf(u8, &wire, schema) == null);

    for ([_]Spool.Ref{ second, first, second }, [_][]const u8{ other_schema, schema, other_schema }) |ref, expected| {
        const actual = try spool.read(alloc, ref);
        defer alloc.free(actual);
        try std.testing.expectEqualStrings(expected, actual);
    }

    wire[0] ^= 1;
    try file.writePositionalAll(io, &wire, first.offset);
    try std.testing.expectError(error.InvalidMetadataBatch, spool.read(alloc, first));
    wire[0] ^= 1;
    try file.writePositionalAll(io, &wire, second.offset);
    try std.testing.expectError(error.InvalidMetadataBatch, spool.read(alloc, second));
    try other.records.?.fileForTest().writePositionalAll(other.io_impl.?.io(), &wire, independent.offset);
    try std.testing.expectError(error.InvalidMetadataBatch, other.read(alloc, independent));
    try file.setLength(io, second.offset - 1);
    try std.testing.expectError(error.InvalidMetadataBatch, spool.read(alloc, first));
}
