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

//! A logical table-file view for LSM readers. Manifests, checkpoints, file
//! accounting and removal keep the original physical storage capability.
const std = @import("std");
const io = @import("storage_io.zig");
const repository = @import("repository.zig");
const segments = @import("../../segment_source.zig");
const Allocator = std.mem.Allocator;
pub const View = struct {
    allocator: Allocator,
    physical: io.Storage,
    protection: *const repository.RunProtection,

    pub fn storage(self: *View) io.Storage {
        return .{ .ptr = self, .vtable = &.{
            .read_file_alloc = readAll,
            .read_file_range_alloc = readRange,
            .read_file_range_into = readInto,
            .read_file_trailer_alloc = trailer,
            .file_size = size,
            .open_leased_immutable_source = leasedSource,
            .open_pinned_windowed_file = coldReader,
            .create_dir_path = denyPath,
            .delete_file_absolute = denyPath,
            .delete_tree = denyPath,
            .rename_absolute = denyRename,
            .write_file_absolute = denyWrite,
            .now_ns = now,
        } };
    }
    fn context(ptr: *anyopaque) *View {
        return @ptrCast(@alignCast(ptr));
    }
    fn denyPath(_: *anyopaque, _: []const u8) !void {
        return error.ReadOnly;
    }
    fn denyWrite(_: *anyopaque, _: []const u8, _: []const u8) !void {
        return error.ReadOnly;
    }
    fn denyRename(_: *anyopaque, _: []const u8, _: []const u8) !void {
        return error.ReadOnly;
    }
    fn now(ptr: *anyopaque) u64 {
        return context(ptr).physical.nowNs();
    }

    fn open(self: *View, a: Allocator, path: []const u8) !repository.ProtectedRunFile {
        const name = std.fs.path.basename(path);
        if (!std.mem.endsWith(u8, name, ".tbl")) return error.InvalidTableFile;
        const id = std.fmt.parseUnsigned(u64, name[0 .. name.len - 4], 10) catch return error.InvalidTableFile;
        return repository.ProtectedRunFile.openPath(self.physical, a, path, id, self.protection);
    }

    fn readAll(ptr: *anyopaque, a: Allocator, path: []const u8, limit: usize) ![]u8 {
        var file = try context(ptr).open(a, path);
        defer file.deinit();
        if (file.reader.length > limit) return error.FileTooBig;
        return file.readAlloc(a, 0, @intCast(file.reader.length));
    }
    fn readRange(ptr: *anyopaque, a: Allocator, path: []const u8, offset: u64, len: usize) ![]u8 {
        var file = try context(ptr).open(a, path);
        defer file.deinit();
        return file.readAlloc(a, offset, len);
    }
    fn readInto(ptr: *anyopaque, path: []const u8, offset: u64, out: []u8) !void {
        const self = context(ptr);
        var file = try self.open(self.allocator, path);
        defer file.deinit();
        return file.readInto(offset, out);
    }
    fn trailer(ptr: *anyopaque, a: Allocator, path: []const u8, len: usize) !io.Storage.Trailer {
        var file = try context(ptr).open(a, path);
        defer file.deinit();
        if (len > file.reader.length) return error.EndOfStream;
        return .{ .file_size = file.reader.length, .bytes = try file.readAlloc(a, file.reader.length - len, len) };
    }
    fn size(ptr: *anyopaque, path: []const u8) !u64 {
        const self = context(ptr);
        var file = try self.open(self.allocator, path);
        defer file.deinit();
        return file.reader.length;
    }

    const Pin = struct {
        allocator: Allocator,
        file: repository.ProtectedRunFile,

        fn from(ptr: *anyopaque) *Pin {
            return @ptrCast(@alignCast(ptr));
        }
        fn read(ptr: *anyopaque, offset: u64, out: []u8) !void {
            return from(ptr).file.readInto(offset, out);
        }
        fn readAlloc(ptr: *anyopaque, a: Allocator, offset: u64, len: usize) ![]u8 {
            return from(ptr).file.readAlloc(a, offset, len);
        }
        fn readRanges(ptr: *anyopaque, ranges: []const io.ColdReadRange) !io.ColdReadStats {
            const file = &from(ptr).file;
            var stats: io.ColdReadStats = .{};
            for (ranges) |range| {
                try file.readInto(range.offset, range.destination);
                stats.add(file.reader.rangeStats(range.offset, range.destination.len));
            }
            return stats;
        }
        fn releaseScratch(_: *anyopaque) void {}
        fn close(ptr: *anyopaque) void {
            const self = from(ptr);
            self.file.deinit();
            self.allocator.destroy(self);
        }
    };
    fn pin(ptr: *anyopaque, a: Allocator, path: []const u8) !*Pin {
        const held = try a.create(Pin);
        errdefer a.destroy(held);
        held.* = .{ .allocator = a, .file = try context(ptr).open(a, path) };
        return held;
    }
    fn leasedSource(ptr: *anyopaque, a: Allocator, path: []const u8) !segments.Source {
        const held = try pin(ptr, a, path);
        return .{ .ranges = .{ .ptr = held, .length = held.file.reader.length, .read_into = Pin.read, .close = Pin.close } };
    }
    fn coldReader(ptr: *anyopaque, a: Allocator, path: []const u8) !io.PinnedWindowedFile {
        const held = try pin(ptr, a, path);
        return .{
            .length = held.file.reader.length,
            .reader = .{ .ptr = held, .vtable = &.{ .read_range_alloc = Pin.readAlloc, .read_range_into = Pin.read, .read_ranges_into = Pin.readRanges, .release_scratch = Pin.releaseScratch, .deinit = Pin.close } },
        };
    }
};

pub fn view(backend: anytype) ?*View {
    return if (@hasField(@TypeOf(backend.*), "protected_run_reads")) backend.protected_run_reads else null;
}
pub fn storage(backend: anytype) ?io.Storage {
    if (view(backend)) |reads| return reads.storage();
    return backend.storage;
}
pub fn protection(backend: anytype) ?*const repository.RunProtection {
    return if (view(backend)) |reads| reads.protection else null;
}
