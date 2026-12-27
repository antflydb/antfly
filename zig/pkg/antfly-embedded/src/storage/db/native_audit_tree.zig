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
const Storage = @import("../lsm_backend/storage_io.zig").Storage;
const Source = @import("../../segment_source.zig").Source;

/// A sealed tree addressed by relative paths. Archive-backed readers own the
/// handles returned by Storage just as local readers own their descriptors.
pub const Tree = struct {
    allocator: Allocator,
    io: std.Io,
    root: union(enum) {
        directory: std.Io.Dir,
        archive: struct { storage: Storage, path: []const u8 },
    },

    const File = struct {
        allocator: Allocator,
        io: std.Io,
        file: std.Io.File,

        fn read(ptr: *anyopaque, offset: u64, out: []u8) !void {
            const self: *File = @ptrCast(@alignCast(ptr));
            if (try self.file.readPositionalAll(self.io, out, offset) != out.len) return error.SourceFileChanged;
        }

        fn close(ptr: *anyopaque) void {
            const self: *File = @ptrCast(@alignCast(ptr));
            self.file.close(self.io);
            self.allocator.destroy(self);
        }
    };

    pub fn open(self: Tree, path: []const u8) !Source {
        switch (self.root) {
            .directory => |dir| {
                const file = try dir.openFile(self.io, path, .{ .follow_symlinks = false, .allow_directory = false });
                errdefer file.close(self.io);
                const stat = try file.stat(self.io);
                if (stat.kind != .file) return error.UnsupportedFileType;
                const pinned = try self.allocator.create(File);
                pinned.* = .{ .allocator = self.allocator, .io = self.io, .file = file };
                return .{ .ranges = .{ .ptr = pinned, .length = stat.size, .read_into = File.read, .close = File.close } };
            },
            .archive => |archive| {
                const full = try std.fs.path.join(self.allocator, &.{ archive.path, path });
                defer self.allocator.free(full);
                return archive.storage.openImmutableSource(self.allocator, full);
            },
        }
    }
};
