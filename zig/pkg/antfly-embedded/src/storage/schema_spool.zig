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
const FileCipher = @import("lite/file_cipher.zig").FileCipher;
const domain = "antfly/portable-schema-spool/v1";

pub const Spool = struct {
    pub const Ref = struct { offset: u64, len: usize };
    alloc: std.mem.Allocator,
    io_impl: ?*std.Io.Threaded = null,
    file: ?std.Io.File = null,
    cipher: ?FileCipher = null,
    path: ?[]u8 = null,
    size: u64 = 0,
    memory: std.ArrayListUnmanaged(u8) = .empty,

    pub fn deinit(self: *Spool) void {
        if (self.cipher) |*cipher| cipher.deinit();
        if (comptime builtin.os.tag != .freestanding) if (self.io_impl) |impl| {
            if (self.file) |file| file.close(impl.io());
            if (self.path) |path| {
                std.Io.Dir.cwd().deleteFile(impl.io(), path) catch {};
                self.alloc.free(path);
            }
            impl.deinit();
            self.alloc.destroy(impl);
        };
        self.memory.deinit(self.alloc);
        self.* = undefined;
    }

    fn ensureFile(self: *Spool) !void {
        if (self.file != null) return;
        const impl = try self.alloc.create(std.Io.Threaded);
        errdefer self.alloc.destroy(impl);
        impl.* = std.Io.Threaded.init(self.alloc, .{});
        errdefer impl.deinit();
        const io = impl.io();
        var cipher = try FileCipher.create(io);
        defer cipher.deinit();
        const directory = platform.env.getenv("TMPDIR") orelse platform.env.getenv("TEMP") orelse "/tmp";
        const path = try std.fmt.allocPrint(self.alloc, "{s}/antfly-schema-{x}.tmp", .{ directory, cipher.file_id });
        errdefer self.alloc.free(path);
        const file = try std.Io.Dir.cwd().createFile(io, path, .{ .read = true, .exclusive = true, .permissions = .fromMode(0o600) });
        self.io_impl = impl;
        self.path = path;
        self.file = file;
        self.cipher = cipher;
        // POSIX permits unlinking an open file: cancellation and process death
        // then reclaim it without requiring an orphan-file scavenger.
        if (comptime builtin.os.tag != .windows) {
            std.Io.Dir.cwd().deleteFile(io, path) catch return;
            self.alloc.free(path);
            self.path = null;
        }
    }

    pub fn append(self: *Spool, bytes: []const u8) !Ref {
        const ref: Ref = .{ .offset = self.size, .len = bytes.len };
        if (comptime builtin.os.tag == .freestanding) {
            const next = try std.math.add(u64, self.size, bytes.len);
            try self.memory.appendSlice(self.alloc, bytes);
            self.size = next;
        } else {
            const wire_len = try std.math.add(usize, bytes.len, FileCipher.overhead);
            const next = try std.math.add(u64, self.size, wire_len);
            try self.ensureFile();
            const io = self.io_impl.?.io();
            const wire = try self.alloc.alloc(u8, wire_len);
            defer self.alloc.free(wire);
            try self.cipher.?.sealAt(io, domain, ref.offset, &[0]u8{}, bytes, wire);
            try self.file.?.writePositionalAll(io, wire, ref.offset);
            self.size = next;
        }
        return ref;
    }

    pub fn read(self: *Spool, alloc: std.mem.Allocator, ref: Ref) ![]u8 {
        const overhead = if (comptime builtin.os.tag == .freestanding) 0 else FileCipher.overhead;
        const wire_len = std.math.add(usize, ref.len, overhead) catch return error.InvalidMetadataBatch;
        if (ref.offset > self.size or wire_len > self.size - ref.offset) return error.InvalidMetadataBatch;
        const bytes = try alloc.alloc(u8, ref.len);
        errdefer alloc.free(bytes);
        if (comptime builtin.os.tag == .freestanding) {
            @memcpy(bytes, self.memory.items[@intCast(ref.offset)..][0..ref.len]);
        } else {
            const wire = try self.alloc.alloc(u8, wire_len);
            defer self.alloc.free(wire);
            if (try self.file.?.readPositionalAll(self.io_impl.?.io(), wire, ref.offset) != wire.len)
                return error.InvalidMetadataBatch;
            self.cipher.?.openAt(domain, ref.offset, &[0]u8{}, wire, bytes) catch return error.InvalidMetadataBatch;
        }
        return bytes;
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
    const file = spool.file.?;
    var wire: [schema.len + FileCipher.overhead]u8 = undefined;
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
    try other.file.?.writePositionalAll(other.io_impl.?.io(), &wire, independent.offset);
    try std.testing.expectError(error.InvalidMetadataBatch, other.read(alloc, independent));
    try file.setLength(io, second.offset - 1);
    try std.testing.expectError(error.InvalidMetadataBatch, spool.read(alloc, first));
}
