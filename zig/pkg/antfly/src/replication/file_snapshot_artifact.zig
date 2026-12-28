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
const snapshot_files = @import("../storage/snapshot_files.zig");
const checkpoint = @import("replication_checkpoint");

/// Owns deletion of the immutable spool file after successful construction.
pub const FileSnapshotArtifact = struct {
    alloc: std.mem.Allocator,
    io: std.Io,
    source: snapshot_files.Published,
    application_manifest: []u8,

    pub fn create(
        alloc: std.mem.Allocator,
        io: std.Io,
        path: []const u8,
        size: u64,
    ) !checkpoint.Artifact {
        return createWithApplicationManifest(alloc, io, path, size, "");
    }

    pub fn createWithApplicationManifest(alloc: std.mem.Allocator, io: std.Io, path: []const u8, size: u64, manifest: []const u8) !checkpoint.Artifact {
        if (manifest.len > checkpoint.Artifact.max_application_manifest_bytes) return error.SnapshotPayloadTooLarge;
        const self = try alloc.create(FileSnapshotArtifact);
        errdefer alloc.destroy(self);
        const owned_path = try alloc.dupe(u8, path);
        errdefer alloc.free(owned_path);
        // The manifest and both readers must describe the same generation,
        // even when a retry replaces the spool under its original name.
        const source = try snapshot_files.Published.openFile(io, .cwd(), owned_path, null, error.InvalidSnapshotStagingFile);
        errdefer source.file.close(io);
        if (source.before.size != size) return error.SnapshotArtifactSizeMismatch;
        self.* = .{
            .alloc = alloc,
            .io = io,
            .source = source,
            .application_manifest = try alloc.dupe(u8, manifest),
        };
        return .{
            .ptr = self,
            .vtable = &.{
                .len = len,
                .write_to = writeTo,
                .read_all = readAll,
                .application_manifest = applicationManifest,
                .deinit = deinit,
            },
        };
    }

    fn applicationManifest(ptr: *anyopaque) []const u8 {
        const self: *FileSnapshotArtifact = @ptrCast(@alignCast(ptr));
        return self.application_manifest;
    }

    fn len(ptr: *anyopaque) u64 {
        const self: *FileSnapshotArtifact = @ptrCast(@alignCast(ptr));
        return self.source.before.size;
    }

    fn writeTo(ptr: *anyopaque, writer: *std.Io.Writer) !void {
        const self: *FileSnapshotArtifact = @ptrCast(@alignCast(ptr));
        try self.source.requireCurrent(self.io, .cwd());
        const size = self.source.before.size;
        var buffer: [64 * 1024]u8 = undefined;
        var offset: u64 = 0;
        while (offset < size) {
            const wanted: usize = @intCast(@min(buffer.len, size - offset));
            const read = try self.source.file.readPositionalAll(self.io, buffer[0..wanted], offset);
            if (read != wanted) return error.SnapshotArtifactTruncated;
            try writer.writeAll(buffer[0..read]);
            offset += read;
        }
        try self.source.requireCurrent(self.io, .cwd());
    }

    fn readAll(ptr: *anyopaque, alloc: std.mem.Allocator) ![]u8 {
        const self: *FileSnapshotArtifact = @ptrCast(@alignCast(ptr));
        try self.source.requireCurrent(self.io, .cwd());
        const size = std.math.cast(usize, self.source.before.size) orelse return error.SnapshotArtifactTooLarge;
        const data = try alloc.alloc(u8, size);
        errdefer alloc.free(data);
        if (try self.source.file.readPositionalAll(self.io, data, 0) != size) return error.SnapshotArtifactTruncated;
        try self.source.requireCurrent(self.io, .cwd());
        return data;
    }

    pub fn deinit(ptr: *anyopaque) void {
        const self: *FileSnapshotArtifact = @ptrCast(@alignCast(ptr));
        // A failed read can mean a successor owns this name. Release the
        // descriptor on every path and only unlink the captured generation.
        const io = self.io;
        const previous = io.swapCancelProtection(.blocked);
        defer _ = io.swapCancelProtection(previous);
        const current = if (self.source.requireCurrent(io, .cwd())) |_| true else |_| false;
        self.source.file.close(io);
        if (current) snapshot_files.discardFile(io, .cwd(), self.source.path);
        self.alloc.free(self.source.path);
        self.alloc.free(self.application_manifest);
        const alloc = self.alloc;
        self.* = undefined;
        alloc.destroy(self);
    }
};

test "snapshot spool transfers cleanup only after accepting the declared size" {
    const t = std.testing;
    const io = t.io;
    var tmp = t.tmpDir(.{});
    defer tmp.cleanup();
    const image = "snapshot";
    try tmp.dir.writeFile(io, .{ .sub_path = "image", .data = image });
    const path = try tmp.dir.realPathFileAlloc(io, "image", t.allocator);
    defer t.allocator.free(path);

    try t.expectError(error.SnapshotArtifactSizeMismatch, FileSnapshotArtifact.create(t.allocator, io, path, image.len - 1));
    {
        const artifact = try FileSnapshotArtifact.createWithApplicationManifest(t.allocator, io, path, image.len, "manifest");
        defer artifact.deinit();
        try t.expectEqualStrings("manifest", artifact.applicationManifest());
        const bytes = try artifact.readAll(t.allocator);
        defer t.allocator.free(bytes);
        try t.expectEqualStrings(image, bytes);
        var short = std.Io.Writer.fixed(&.{});
        try t.expectError(error.WriteFailed, artifact.writeTo(&short));
        var buffer: [image.len]u8 = undefined;
        var retry = std.Io.Writer.fixed(&buffer);
        try artifact.writeTo(&retry);
        try t.expectEqualStrings(image, &buffer);
    }
    try t.expectError(error.FileNotFound, tmp.dir.access(io, "image", .{}));
}

test "snapshot spool rejects replacement during streaming and leaves the successor intact" {
    if (@import("builtin").os.tag == .windows) return error.SkipZigTest;
    const t = std.testing;
    const io = t.io;
    var tmp = t.tmpDir(.{});
    defer tmp.cleanup();
    const bytes = try t.allocator.alloc(u8, 64 * 1024 + 1);
    defer t.allocator.free(bytes);
    @memset(bytes, 'a');
    try tmp.dir.writeFile(io, .{ .sub_path = "image", .data = bytes });
    @memset(bytes, 'b');
    try tmp.dir.writeFile(io, .{ .sub_path = "next", .data = bytes });
    const path = try tmp.dir.realPathFileAlloc(io, "image", t.allocator);
    defer t.allocator.free(path);
    const Swap = struct {
        dir: std.Io.Dir,
        seen: usize = 0,
        writer: std.Io.Writer = .{ .buffer = &.{}, .vtable = &.{ .drain = drain } },

        fn drain(w: *std.Io.Writer, data: []const []const u8, splat: usize) std.Io.Writer.Error!usize {
            const self: *@This() = @fieldParentPtr("writer", w);
            if (self.seen == 0) self.dir.rename("next", self.dir, "image", std.testing.io) catch return error.WriteFailed;
            for (data) |part| if (!std.mem.allEqual(u8, part, 'a')) return error.WriteFailed;
            const count = std.Io.Writer.countSplat(data, splat);
            self.seen += count;
            return count;
        }
    };
    {
        const artifact = try FileSnapshotArtifact.create(t.allocator, io, path, bytes.len);
        defer artifact.deinit();
        var swap = Swap{ .dir = tmp.dir };
        try t.expectError(error.SourceFileChanged, artifact.writeTo(&swap.writer));
        try t.expectEqual(bytes.len, swap.seen);
        // A later retry must fail before sending any bytes or allocating a copy.
        var retry = std.Io.Writer.fixed(bytes);
        try t.expectError(error.SourceFileChanged, artifact.writeTo(&retry));
        try t.expectEqual(0, retry.end);
        try t.expectError(error.SourceFileChanged, artifact.readAll(t.failing_allocator));
    }
    const current = try tmp.dir.readFileAlloc(io, "image", t.allocator, .limited(bytes.len + 1));
    defer t.allocator.free(current);
    try t.expectEqualSlices(u8, bytes, current);
}
