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

//! Immutable directory text segments use authenticated run pages. Builders
//! patch offsets and compute CRCs before publication, so a streaming build
//! stages mutable bytes in an encrypted, single-use spool.
const std = @import("std");
const Allocator = std.mem.Allocator;
const sources = @import("../segment_source.zig");
const cipher = @import("lsm_backend/run_cipher.zig");
const storage_io = @import("lsm_backend/storage_io.zig");
const ArtifactFile = @import("artifact_spool.zig").ArtifactFile;
pub const Protection = cipher.Protection;
const DirectoryProtection = @import("lsm_backend/wal_cipher.zig").Protection;

pub fn directoryMainScope(owner: *const DirectoryProtection, index_name: []const u8) DirectoryProtection {
    return @import("lsm_backend/wal_cipher.zig").IndexLsmScope.text_catalog.derive(owner, index_name);
}

pub fn directorySegmentProtection(main: *const DirectoryProtection) Protection {
    return .{
        .io = main.io,
        .key = main.controlTag("antfly/directory/text-segments/key/v1", &main.runs.?.key),
        .write_suite = main.runWriteSuite(),
    };
}
const Source = sources.Source;

const Pinned = struct {
    allocator: Allocator,
    mapping: sources.MappedArtifact,
    reader: cipher.Reader,

    fn read(raw: *anyopaque, offset: u64, out: []u8) !void {
        const self: *Pinned = @ptrCast(@alignCast(raw));
        try self.reader.readInto(offset, out);
    }

    fn close(raw: *anyopaque) void {
        const self: *Pinned = @ptrCast(@alignCast(raw));
        self.reader.deinit();
        self.mapping.deinit();
        self.allocator.destroy(self);
    }
};

pub fn open(allocator: Allocator, storage: storage_io.Storage, path: []const u8, scope: *const Protection, id: u64) !Source {
    var mapping = try storage.mapFreshImmutableArtifact(allocator, path, .preserve_cached);
    errdefer mapping.deinit();
    const pinned = try allocator.create(Pinned);
    errdefer allocator.destroy(pinned);
    pinned.* = .{ .allocator = allocator, .mapping = mapping, .reader = try cipher.Reader.open(.{ .contiguous = mapping.bytes }, scope, id) };
    return .{ .ranges = .{ .ptr = pinned, .length = pinned.reader.length, .read_into = Pinned.read, .close = Pinned.close } };
}

/// Native checkpoints must retain the ciphertext of the selected inode.
fn pinnedOwner(source: Source) !*Pinned {
    if (source != .ranges or source.ranges.read_into != Pinned.read or source.ranges.close != Pinned.close)
        return error.InvalidProtectedSegment;
    return @ptrCast(@alignCast(source.ranges.ptr));
}

pub fn ciphertext(source: Source) !Source {
    return .{ .contiguous = (try pinnedOwner(source)).mapping.bytes };
}

pub fn fileIdentity(source: Source) !storage_io.NativeFileIdentity {
    return storage_io.mappedFileIdentity((try pinnedOwner(source)).mapping);
}

pub fn publish(allocator: Allocator, storage: storage_io.Storage, path: []const u8, scope: *const Protection, id: u64, data: []const u8) !Source {
    var atomic = try storage.beginAtomicWrite(allocator, path);
    var active = true;
    defer if (active) atomic.abort();
    const encoder = try allocator.create(cipher.Writer);
    defer allocator.destroy(encoder);
    try encoder.init(&atomic, scope, id);
    defer encoder.deinit();
    var sink = encoder.sink();
    try sink.appendSlice(data);
    try encoder.finish();
    active = false;
    try atomic.finish();
    return open(allocator, storage, path, scope, id);
}

const Builder = struct {
    allocator: Allocator,
    // A compaction work allocator expires before the published generation.
    source_allocator: Allocator,
    storage: storage_io.Storage,
    scope: *const Protection,
    id: u64,
    path: []const u8,
    cleanup_path: ?[]const u8,
    file: std.Io.File,
    permit: storage_io.ProcessNativeFdPermit,
    spool: *ArtifactFile,
    length: usize = 0,

    fn from(raw: *anyopaque) *Builder {
        return @ptrCast(@alignCast(raw));
    }

    fn len(raw: *anyopaque) usize {
        return from(raw).length;
    }

    fn append(raw: *anyopaque, data: []const u8) !void {
        const self = from(raw);
        const end = try std.math.add(usize, self.length, data.len);
        try self.spool.append(self.file, self.scope.io, self.length, data);
        self.length = end;
    }

    fn patch(raw: *anyopaque, offset: usize, data: []const u8) !void {
        const self = from(raw);
        try self.spool.patch(self.file, self.scope.io, self.length, offset, data);
    }

    fn prefix(raw: *anyopaque, length: usize) !u32 {
        return checksum(raw, 0, length);
    }

    fn checksum(raw: *anyopaque, offset: usize, length: usize) !u32 {
        const self = from(raw);
        if (offset > self.length or length > self.length - offset) return error.EndOfStream;
        var scratch: [16 * 1024]u8 = undefined;
        defer std.crypto.secureZero(u8, &scratch);
        var crc = std.hash.Crc32.init();
        var pos = offset;
        const end = offset + length;
        while (pos < end) {
            const part = scratch[0..@min(scratch.len, end - pos)];
            try self.spool.read(self.file, self.scope.io, self.length, pos, part);
            crc.update(part);
            pos += part.len;
        }
        return crc.final();
    }

    fn destroy(raw: *anyopaque) void {
        const self = from(raw);
        const io = self.scope.io;
        self.file.close(io);
        self.permit.release();
        if (self.cleanup_path) |path| {
            const previous = io.swapCancelProtection(.blocked);
            defer _ = io.swapCancelProtection(previous);
            std.Io.Dir.cwd().deleteFile(io, path) catch {};
            self.allocator.free(path);
        }
        self.spool.destroy(self.allocator);
        self.allocator.free(self.path);
        self.allocator.destroy(self);
    }

    fn finishSource(raw: *anyopaque) !Source {
        const self = from(raw);
        defer destroy(raw);
        var atomic = try self.storage.beginAtomicWrite(self.allocator, self.path);
        var active = true;
        defer if (active) atomic.abort();
        atomic.setCacheIntent(.cold_sequential);
        const encoder = try self.allocator.create(cipher.Writer);
        defer self.allocator.destroy(encoder);
        try encoder.init(&atomic, self.scope, self.id);
        defer encoder.deinit();
        var sink = encoder.sink();
        var scratch: [64 * 1024]u8 = undefined;
        defer std.crypto.secureZero(u8, &scratch);
        var pos: usize = 0;
        while (pos < self.length) {
            const part = scratch[0..@min(scratch.len, self.length - pos)];
            try self.spool.read(self.file, self.scope.io, self.length, pos, part);
            try sink.appendSlice(part);
            pos += part.len;
        }
        try encoder.finish();
        active = false;
        try atomic.finish();
        return open(self.source_allocator, self.storage, self.path, self.scope, self.id);
    }

    fn finish(raw: *anyopaque) !void {
        var source = try finishSource(raw);
        source.close();
    }

    const vtable = storage_io.AtomicWriteSink.VTable{
        .len = len,
        .append_slice = append,
        .write_at = patch,
        .crc32_prefix = prefix,
        .crc32_range = checksum,
        .finish = finish,
        .finish_source = finishSource,
        .abort = destroy,
    };
};

pub fn begin(allocator: Allocator, source_allocator: Allocator, storage: storage_io.Storage, path: []const u8, scope: *const Protection, id: u64) !storage_io.AtomicWriteSink {
    if (comptime @import("builtin").os.tag == .freestanding) return error.UnsupportedPlatform;
    const builder = try allocator.create(Builder);
    errdefer allocator.destroy(builder);
    const target = try allocator.dupe(u8, path);
    errdefer allocator.free(target);
    const spool = try ArtifactFile.create(allocator, scope.io);
    errdefer spool.destroy(allocator);
    var nonce: [16]u8 = undefined;
    try scope.io.randomSecure(&nonce);
    const temporary = try std.fmt.allocPrint(allocator, "{s}/.text-spool-{x}", .{ std.fs.path.dirname(path) orelse ".", nonce });
    errdefer allocator.free(temporary);
    var permit = try storage_io.ProcessNativeFdPermit.acquire(scope.io);
    errdefer permit.release();
    const dir = std.Io.Dir.cwd();
    const file = try dir.createFile(scope.io, temporary, .{ .exclusive = true, .read = true, .permissions = .fromMode(0o600) });
    builder.* = .{ .allocator = allocator, .source_allocator = source_allocator, .path = target, .storage = storage, .scope = scope, .id = id, .cleanup_path = temporary, .file = file, .permit = permit, .spool = spool };
    if (comptime @import("builtin").os.tag != .windows) {
        if (dir.deleteFile(scope.io, temporary)) |_| {
            allocator.free(temporary);
            builder.cleanup_path = null;
        } else |_| {}
    }
    return .{ .ptr = builder, .vtable = &Builder.vtable };
}

test "protected directory text builder authenticates spill pages and pins replacement generations" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const dir = try tmp.dir.realPathFileAlloc(io, ".", a);
    defer a.free(dir);
    const target = try std.fs.path.join(a, &.{ dir, "5.seg" });
    defer a.free(target);
    var storage = try storage_io.NativeStorage.initWithPool(a, .threaded, null);
    defer storage.deinit();
    var protection = Protection.initForStore(io, &@as([32]u8, @splat(83)), @splat(91));
    defer protection.deinit();
    const data = try a.alloc(u8, 160 * 1024);
    defer a.free(data);
    @memset(data, 't');
    var writer = try begin(a, a, storage.storage(), target, &protection, 5);
    var active = true;
    defer if (active) writer.abort();
    try writer.appendSlice(data);
    const patch_offset = 65533;
    const patch = "cross-block-marker";
    try writer.writeAt(patch_offset, patch);
    @memcpy(data[patch_offset..][0..patch.len], patch);
    try std.testing.expectEqual(std.hash.Crc32.hash(data[720..]), try writer.crc32Range(720, data.len - 720));
    active = false;
    var first = try writer.finishSource();
    defer first.close();
    var part: [70 * 1024]u8 = undefined;
    try first.readInto(4109, &part);
    try std.testing.expectEqualSlices(u8, data[4109..][0..part.len], &part);
    const physical = (try ciphertext(first)).contiguous;
    try std.testing.expect(std.mem.indexOf(u8, physical, patch) == null);
    var next = try publish(a, storage.storage(), target, &protection, 5, "new contents");
    defer next.close();
    try first.readInto(4109, &part);
    try std.testing.expectEqualSlices(u8, data[4109..][0..part.len], &part);
    const corrupt = try a.dupe(u8, physical);
    defer a.free(corrupt);
    corrupt[4096] ^= 1;
    // Replaying a pre-patch scratch page must abort publication. The last
    // successfully published segment remains available to new readers.
    {
        var pending = try begin(a, a, storage.storage(), target, &protection, 5);
        var pending_active = true;
        defer if (pending_active) pending.abort();
        try pending.appendSlice(data);
        const builder = Builder.from(pending.ptr);
        const snapshot = try a.alloc(u8, @intCast((try builder.file.stat(io)).size));
        defer a.free(snapshot);
        try std.testing.expect(snapshot.len > 0);
        try std.testing.expectEqual(snapshot.len, try builder.file.readPositionalAll(io, snapshot, 0));
        try std.testing.expect(std.mem.indexOf(u8, snapshot, patch) == null);
        try pending.writeAt(patch_offset, "updated marker");
        try builder.file.writePositionalAll(io, snapshot, 0);
        pending_active = false;
        try std.testing.expectError(error.AuthenticationFailed, pending.finish());
        var retained = try open(a, storage.storage(), target, &protection, 5);
        defer retained.close();
        try retained.readInto(0, part[0.."new contents".len]);
        try std.testing.expectEqualStrings("new contents", part[0.."new contents".len]);
    }
    var replacement = try storage.storage().beginAtomicWrite(a, target);
    replacement.appendSlice(corrupt) catch |err| {
        replacement.abort();
        return err;
    };
    try replacement.finish();
    var damaged = try open(a, storage.storage(), target, &protection, 5);
    defer damaged.close();
    try std.testing.expectError(error.AuthenticationFailed, damaged.readInto(0, &part));
    try std.testing.expect(std.mem.allEqual(u8, &part, 0));
}
