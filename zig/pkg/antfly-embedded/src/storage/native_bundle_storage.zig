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

const std = @import("std");
const Allocator = std.mem.Allocator;
const Storage = @import("lsm_backend/storage_io.zig").Storage;
const Source = @import("../segment_source.zig").Source;
const bundle = @import("backup_bundle.zig");
const Index = @import("backup_bundle_io.zig").FileBundleIndex;

/// The index binds each logical file to the authenticated archive. All readers
/// share its frame cache, so reads and blob cleanup use the same mutex.
pub const View = struct {
    index: *const Index,
    objects: []const bundle.ObjectDescriptor,
    mutex: std.Io.Mutex = .init,

    pub fn storage(self: *View) Storage {
        return .{ .ptr = self, .vtable = &.{
            .virtual_directories = true,
            .authenticated_immutable_ranges = true,
            .private_scratch_directory = noScratch,
            .create_dir_path = readOnly,
            .read_file_alloc = readFile,
            .read_file_range_alloc = readRange,
            .read_file_range_into = readInto,
            .file_size = fileSize,
            .write_file_absolute = writeFile,
            .rename_absolute = rename,
            .delete_file_absolute = readOnly,
            .delete_tree = readOnly,
            .list_file_names_alloc = listFiles,
            .list_directory_names_alloc = listDirectories,
            .open_immutable_source = openSource,
            .open_leased_immutable_source = openSource,
            .now_ns = now,
        } };
    }

    fn get(ptr: *anyopaque) *View {
        return @ptrCast(@alignCast(ptr));
    }

    fn noScratch(_: *anyopaque) ?[]const u8 {
        return null;
    }

    fn now(_: *anyopaque) u64 {
        return @import("antfly_platform").time.monotonicNs();
    }

    fn readOnly(_: *anyopaque, _: []const u8) !void {
        return error.ReadOnly;
    }

    fn writeFile(_: *anyopaque, _: []const u8, _: []const u8) !void {
        return error.ReadOnly;
    }

    fn rename(_: *anyopaque, _: []const u8, _: []const u8) !void {
        return error.ReadOnly;
    }

    fn find(self: *const View, path: []const u8) ?bundle.ObjectDescriptor {
        var buffer: [bundle.max_path_bytes]u8 = undefined;
        const normalized = if (comptime std.fs.path.sep == '/') path else blk: {
            if (path.len > buffer.len) return null;
            @memcpy(buffer[0..path.len], path);
            std.mem.replaceScalar(u8, buffer[0..path.len], std.fs.path.sep, '/');
            break :blk buffer[0..path.len];
        };
        return bundle.findObject(self.objects, normalized);
    }

    fn fileSize(ptr: *anyopaque, path: []const u8) !u64 {
        return (get(ptr).find(path) orelse return error.FileNotFound).size_bytes;
    }

    fn readFile(ptr: *anyopaque, a: Allocator, path: []const u8, max: usize) ![]u8 {
        const size = try fileSize(ptr, path);
        if (size > max) return error.FileTooBig;
        return readRange(ptr, a, path, 0, @intCast(size));
    }

    fn readRange(ptr: *anyopaque, a: Allocator, path: []const u8, offset: u64, len: usize) ![]u8 {
        const size = try fileSize(ptr, path);
        if (offset > size or len > size - offset) return error.EndOfStream;
        const out = try a.alloc(u8, len);
        errdefer a.free(out);
        try readInto(ptr, path, offset, out);
        return out;
    }

    fn readInto(ptr: *anyopaque, path: []const u8, offset: u64, out: []u8) !void {
        const self = get(ptr);
        const object = self.find(path) orelse return error.FileNotFound;
        var blob = try self.index.openBlob(object.sha256, object.size_bytes);
        const io = self.index.source.io;
        self.mutex.lockUncancelable(io);
        defer self.mutex.unlock(io);
        defer blob.deinit();
        if (try blob.reader().readAt(out, offset) != out.len) return error.EndOfStream;
    }

    fn listFiles(ptr: *anyopaque, a: Allocator, path: []const u8) ![][]u8 {
        return list(ptr, a, path, false);
    }

    fn listDirectories(ptr: *anyopaque, a: Allocator, path: []const u8) ![][]u8 {
        return list(ptr, a, path, true);
    }

    fn list(ptr: *anyopaque, a: Allocator, path: []const u8, directories: bool) ![][]u8 {
        const self = get(ptr);
        const prefix = try std.fmt.allocPrint(a, "{s}/", .{path});
        defer a.free(prefix);
        if (comptime std.fs.path.sep != '/') std.mem.replaceScalar(u8, prefix, std.fs.path.sep, '/');
        var names: std.ArrayList([]u8) = .empty;
        errdefer {
            for (names.items) |name| a.free(name);
            names.deinit(a);
        }
        for (self.objects[bundle.objectLowerBound(self.objects, prefix)..]) |object| {
            if (!std.mem.startsWith(u8, object.logical_path, prefix)) break;
            const relative = object.logical_path[prefix.len..];
            const slash = std.mem.indexOfScalar(u8, relative, '/');
            if ((slash != null) != directories) continue;
            const member = relative[0 .. slash orelse relative.len];
            if (names.items.len != 0 and std.mem.eql(u8, names.items[names.items.len - 1], member)) continue;
            const name = try a.dupe(u8, member);
            errdefer a.free(name);
            try names.append(a, name);
        }
        return names.toOwnedSlice(a);
    }

    const File = struct {
        alloc: Allocator,
        view: *View,
        blob: Index.Blob,

        fn read(ptr: *anyopaque, offset: u64, out: []u8) !void {
            const self: *File = @ptrCast(@alignCast(ptr));
            const io = self.view.index.source.io;
            self.view.mutex.lockUncancelable(io);
            defer self.view.mutex.unlock(io);
            if (try self.blob.reader().readAt(out, offset) != out.len) return error.EndOfStream;
        }

        fn close(ptr: *anyopaque) void {
            const self: *File = @ptrCast(@alignCast(ptr));
            const io = self.view.index.source.io;
            self.view.mutex.lockUncancelable(io);
            self.blob.deinit();
            self.view.mutex.unlock(io);
            self.alloc.destroy(self);
        }
    };

    fn openSource(ptr: *anyopaque, a: Allocator, path: []const u8) !Source {
        const self = get(ptr);
        const object = self.find(path) orelse return error.FileNotFound;
        const file = try a.create(File);
        errdefer a.destroy(file);
        file.* = .{ .alloc = a, .view = self, .blob = try self.index.openBlob(object.sha256, object.size_bytes) };
        return .{ .ranges = .{ .ptr = file, .length = object.size_bytes, .read_into = File.read, .close = File.close } };
    }
};
