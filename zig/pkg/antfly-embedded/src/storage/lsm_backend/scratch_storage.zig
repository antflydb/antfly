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

//! Private, disposable storage for one build. The filesystem sees sealed
//! pages, never keys. Leases keep the file identities and keys alive through
//! checkpoint reads. The owner removes the directory after the final lease.
const std = @import("std");
const port = @import("storage_io.zig");
const artifact = @import("../artifact_spool.zig");
const Storage = port.Storage;
const A = std.mem.Allocator;
const Crc32 = @import("antfly_hash").Crc32;
const lock = @import("antfly_platform").sync.lockYielding;

pub const ScratchStorage = struct {
    a: A,
    io: std.Io,
    host: port.IoStorage,
    refs: std.atomic.Value(usize) = .init(1),
    mutex: std.atomic.Mutex = .unlocked,
    files: std.StringHashMapUnmanaged(*Entry) = .empty,
    workspace: artifact.Spool,

    const Entry = struct {
        state: artifact.Spool.State,
        length: usize,
        inode: std.Io.File.INode,
        poisoned: bool = false,

        fn validate(self: *Entry, stat: std.Io.File.Stat) !void {
            if (stat.kind != .file or stat.inode != self.inode or stat.nlink != 1 or
                stat.size != artifact.wireLength(self.length)) return self.poison();
        }

        fn checkPath(self: *Entry, io: std.Io, path: []const u8) !void {
            const stat = std.Io.Dir.cwd().statFile(io, path, .{ .follow_symlinks = false }) catch |err| switch (err) {
                error.FileNotFound => return self.poison(),
                else => return err,
            };
            try self.validate(stat);
        }

        fn poison(self: *Entry) error{AuthenticationFailed} {
            self.poisoned = true;
            return error.AuthenticationFailed;
        }
    };

    pub fn init(a: A, io: std.Io) !*ScratchStorage {
        const self = try a.create(ScratchStorage);
        self.* = .{ .a = a, .io = io, .host = .init(io), .workspace = .{ .allocator = a, .state = .{ .key = .{ .bytes = @splat(0) } } } };
        return self;
    }

    pub fn deinit(self: *ScratchStorage) void {
        if (self.refs.fetchSub(1, .acq_rel) != 1) return;
        var it = self.files.iterator();
        while (it.next()) |item| self.dispose(item.key_ptr.*, item.value_ptr.*);
        self.files.deinit(self.a);
        std.crypto.secureZero(u8, &self.workspace.block);
        self.a.destroy(self);
    }

    fn dispose(self: *ScratchStorage, path: []const u8, entry: *Entry) void {
        self.a.free(path);
        entry.state.deinit(self.a);
        self.a.destroy(entry);
    }

    fn forget(self: *ScratchStorage, path: []const u8) void {
        if (self.files.fetchRemove(path)) |old| self.dispose(old.key, old.value);
    }

    pub fn storage(self: *ScratchStorage) Storage {
        return .{ .ptr = self, .vtable = &vtable };
    }

    fn from(raw: *anyopaque) *ScratchStorage {
        return @ptrCast(@alignCast(raw));
    }
    fn acquire(raw: *anyopaque) !Storage.Lease {
        const self = from(raw);
        _ = self.refs.fetchAdd(1, .monotonic);
        return .{ .view = self.storage(), .release = release };
    }
    fn release(raw: *anyopaque) void {
        from(raw).deinit();
    }

    fn lookup(self: *ScratchStorage, path: []const u8) !*Entry {
        const entry = self.files.get(path) orelse return error.FileNotFound;
        if (entry.poisoned) return error.AuthenticationFailed;
        return entry;
    }

    // The expected length comes exclusively from this process. A missing
    // enrolled file must never fall through to an older remote generation.
    fn open(self: *ScratchStorage, path: []const u8, entry: *Entry, writable: bool) !std.Io.File {
        const file = std.Io.Dir.cwd().openFile(self.io, path, .{ .mode = if (writable) .read_write else .read_only, .follow_symlinks = false, .allow_directory = false }) catch |err| switch (err) {
            error.FileNotFound, error.SymLinkLoop, error.IsDir => return entry.poison(),
            else => return err,
        };
        errdefer file.close(self.io);
        try entry.validate(try file.stat(self.io));
        return file;
    }

    fn exchange(self: *ScratchStorage, entry: *Entry) void {
        self.workspace.cached_start = null;
        std.mem.swap(artifact.Spool.State, &self.workspace.state, &entry.state);
    }

    fn read(self: *ScratchStorage, path: []const u8, entry: *Entry, offset: u64, out: []u8) !void {
        // Caller bounds errors are recoverable. A short physical read after
        // this check means the enrolled file changed during verification.
        if (offset > entry.length or out.len > entry.length - offset) return error.EndOfStream;
        const file = try self.open(path, entry, false);
        defer file.close(self.io);
        self.exchange(entry);
        defer self.exchange(entry);
        self.workspace.read(file, self.io, entry.length, @intCast(offset), out) catch |err| switch (err) {
            error.AuthenticationFailed, error.EndOfStream => return entry.poison(),
            else => return err,
        };
    }

    fn readAll(raw: *anyopaque, a: A, path: []const u8, limit: usize) ![]u8 {
        const self = from(raw);
        lock(&self.mutex);
        defer self.mutex.unlock();
        const entry = try self.lookup(path);
        if (entry.length > limit) return error.FileTooBig;
        const out = try a.alloc(u8, entry.length);
        errdefer a.free(out);
        try self.read(path, entry, 0, out);
        return out;
    }
    fn readInto(raw: *anyopaque, path: []const u8, offset: u64, bytes: []u8) !void {
        const self = from(raw);
        lock(&self.mutex);
        defer self.mutex.unlock();
        try self.read(path, try self.lookup(path), offset, bytes);
    }
    fn readRange(raw: *anyopaque, a: A, path: []const u8, offset: u64, length: usize) ![]u8 {
        const out = try a.alloc(u8, length);
        errdefer a.free(out);
        try readInto(raw, path, offset, out);
        return out;
    }
    fn size(raw: *anyopaque, path: []const u8) !u64 {
        const self = from(raw);
        lock(&self.mutex);
        defer self.mutex.unlock();
        const entry = try self.lookup(path);
        try entry.checkPath(self.io, path);
        return entry.length;
    }

    fn append(raw: *anyopaque, path: []const u8, bytes: []const u8, sync: bool) !void {
        const self = from(raw);
        lock(&self.mutex);
        defer self.mutex.unlock();
        const entry = self.files.get(path) orelse {
            var sink = try Writer.create(self, self.a, path);
            defer sink.destroy();
            try Writer.appendSlice(sink, bytes);
            return sink.publish(sync);
        };
        if (entry.poisoned) return error.AuthenticationFailed;
        const end = try std.math.add(usize, entry.length, bytes.len);
        const file = try self.open(path, entry, true);
        defer file.close(self.io);
        self.exchange(entry);
        defer self.exchange(entry);
        errdefer entry.poisoned = true;
        try self.workspace.appendSealed(file, self.io, entry.length, bytes);
        if (sync) try file.sync(self.io);
        entry.length = end;
    }

    fn write(raw: *anyopaque, path: []const u8, bytes: []const u8) !void {
        const self = from(raw);
        const sink = try Writer.create(self, self.a, path);
        defer sink.destroy();
        try Writer.appendSlice(sink, bytes);
        lock(&self.mutex);
        defer self.mutex.unlock();
        try sink.publish(false);
    }

    fn rename(raw: *anyopaque, old: []const u8, new: []const u8) !void {
        const self = from(raw);
        lock(&self.mutex);
        defer self.mutex.unlock();
        const entry = try self.lookup(old);
        try entry.checkPath(self.io, old);
        if (std.mem.eql(u8, old, new)) return;
        const name = try self.a.dupe(u8, new);
        errdefer self.a.free(name);
        try self.host.storage().renameAbsolute(old, new);
        self.a.free(self.files.fetchRemove(old).?.key);
        self.forget(new);
        self.files.putAssumeCapacity(name, entry);
    }
    fn erase(raw: *anyopaque, path: []const u8) !void {
        const self = from(raw);
        lock(&self.mutex);
        defer self.mutex.unlock();
        try self.host.storage().deleteFileAbsolute(path);
        self.forget(path);
    }
    fn eraseTree(raw: *anyopaque, path: []const u8) !void {
        const self = from(raw);
        lock(&self.mutex);
        defer self.mutex.unlock();
        try self.host.storage().deleteTree(path);
        var it = self.files.iterator();
        while (it.next()) |item| {
            const key = item.key_ptr.*;
            if (std.mem.startsWith(u8, key, path) and (key.len == path.len or key[path.len] == '/')) self.forget(key);
        }
    }
    fn mkdir(raw: *anyopaque, path: []const u8) !void {
        try from(raw).host.storage().createDirPath(path);
    }
    fn syncFile(raw: *anyopaque, path: []const u8) !void {
        const self = from(raw);
        lock(&self.mutex);
        defer self.mutex.unlock();
        const file = try self.open(path, try self.lookup(path), true);
        defer file.close(self.io);
        try file.sync(self.io);
    }
    fn syncParent(raw: *anyopaque, path: []const u8) !void {
        try from(raw).host.storage().syncParentAbsolute(path);
    }
    fn list(raw: *anyopaque, a: A, path: []const u8) ![][]u8 {
        return from(raw).host.storage().listFileNamesAlloc(a, path);
    }
    fn dirs(raw: *anyopaque, a: A, path: []const u8) ![][]u8 {
        return from(raw).host.storage().listDirectoryNamesAlloc(a, path);
    }
    fn identity(raw: *anyopaque, a: A, path: []const u8) ![]u8 {
        return from(raw).host.storage().rootIdentityAlloc(a, path);
    }
    fn now(raw: *anyopaque) u64 {
        return from(raw).host.storage().nowNs();
    }
    fn atomic(raw: *anyopaque, a: A, path: []const u8) !port.AtomicWriteSink {
        return .{ .ptr = try Writer.create(from(raw), a, path), .vtable = &Writer.methods };
    }
    // Callers must not open a second plaintext file via a path fallback.
    pub fn noDirectScratch(_: *anyopaque) ?[]const u8 {
        return null;
    }
    const vtable: Storage.VTable = .{
        .private_scratch_directory = noDirectScratch,
        .acquire_lease = acquire,
        .create_dir_path = mkdir,
        .read_file_alloc = readAll,
        .read_file_range_alloc = readRange,
        .read_file_range_into = readInto,
        .file_size = size,
        .write_file_absolute = write,
        .append_file_absolute = append,
        .begin_atomic_write = atomic,
        .rename_absolute = rename,
        .delete_file_absolute = erase,
        .delete_tree = eraseTree,
        .sync_contents_absolute = syncFile,
        .sync_parent_absolute = syncParent,
        .list_file_names_alloc = list,
        .list_directory_names_alloc = dirs,
        .root_identity_alloc = identity,
        .now_ns = now,
        .rename_is_atomic = true,
        .supports_native_path_locks = true,
    };
};

const Writer = struct {
    owner: *ScratchStorage,
    allocator: A,
    path: []const u8,
    temp: []const u8,
    file: std.Io.File,
    run: *artifact.ArtifactFile,
    length: usize = 0,
    published: bool = false,

    fn create(owner: *ScratchStorage, a: A, path: []const u8) !*Writer {
        const self = try a.create(Writer);
        errdefer a.destroy(self);
        const name = try owner.a.dupe(u8, path);
        errdefer owner.a.free(name);
        var random: [16]u8 = undefined;
        try owner.io.randomSecure(&random);
        const temp = try std.fmt.allocPrint(a, "{s}.scratch-{s}", .{ path, std.fmt.bytesToHex(random, .lower) });
        errdefer a.free(temp);
        const run = try artifact.ArtifactFile.createWithStateAllocator(a, owner.a, owner.io);
        errdefer run.destroy(a);
        const file = try std.Io.Dir.cwd().createFile(owner.io, temp, .{ .read = true, .exclusive = true, .permissions = .fromMode(0o600) });
        _ = owner.refs.fetchAdd(1, .monotonic);
        self.* = .{ .owner = owner, .allocator = a, .path = name, .temp = temp, .file = file, .run = run };
        return self;
    }
    fn destroy(self: *Writer) void {
        self.file.close(self.owner.io);
        if (!self.published) {
            std.Io.Dir.cwd().deleteFile(self.owner.io, self.temp) catch {};
            self.owner.a.free(self.path);
        }
        self.run.destroy(self.allocator);
        self.owner.deinit();
        self.allocator.free(self.temp);
        self.allocator.destroy(self);
    }
    fn from(raw: *anyopaque) *Writer {
        return @ptrCast(@alignCast(raw));
    }
    fn len(raw: *anyopaque) usize {
        return from(raw).length;
    }
    fn appendSlice(raw: *anyopaque, data: []const u8) !void {
        const self = from(raw);
        try self.run.append(self.file, self.owner.io, self.length, data);
        self.length += data.len;
    }
    fn patch(raw: *anyopaque, offset: usize, data: []const u8) !void {
        const self = from(raw);
        try self.run.patch(self.file, self.owner.io, self.length, offset, data);
    }
    fn prefix(raw: *anyopaque, length: usize) !u32 {
        return range(raw, 0, length);
    }
    fn range(raw: *anyopaque, offset: usize, length: usize) !u32 {
        const self = from(raw);
        if (offset > self.length or length > self.length - offset) return error.InvalidAtomicWriteOffset;
        return self.run.checksum(self.file, self.owner.io, self.length, offset, length, Crc32);
    }
    // Called with the namespace locked. Allocate all metadata before rename.
    fn publish(self: *Writer, sync: bool) !void {
        const owner = self.owner;
        const entry = try owner.a.create(ScratchStorage.Entry);
        errdefer owner.a.destroy(entry);
        entry.* = .{ .length = self.length, .state = undefined, .inode = (try self.file.stat(owner.io)).inode };
        try self.run.sealForPublication(self.file, owner.io, self.length, &entry.state);
        errdefer entry.state.deinit(owner.a);
        if (sync) try self.file.sync(owner.io);
        try owner.files.ensureUnusedCapacity(owner.a, 1);
        try entry.checkPath(owner.io, self.temp);
        try owner.host.storage().renameAbsolute(self.temp, self.path);
        owner.forget(self.path);
        owner.files.putAssumeCapacity(self.path, entry);
        self.published = true;
    }
    fn finish(raw: *anyopaque) !void {
        const self = from(raw);
        defer self.destroy();
        lock(&self.owner.mutex);
        defer self.owner.mutex.unlock();
        try self.publish(true);
    }
    fn abort(raw: *anyopaque) void {
        from(raw).destroy();
    }
    const methods: port.AtomicWriteSink.VTable = .{
        .len = len,
        .append_slice = appendSlice,
        .write_at = patch,
        .crc32_prefix = prefix,
        .crc32_range = range,
        .finish = finish,
        .abort = abort,
    };
};

test "scratch storage seals atomic patches, protects appends and retires keys with leases" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const root = try tmp.dir.realPathFileAlloc(io, ".", a);
    defer a.free(root);
    const path = try std.fs.path.join(a, &.{ root, "file" });
    defer a.free(path);
    const other = try std.fs.path.join(a, &.{ root, "other" });
    defer a.free(other);
    const owner = try ScratchStorage.init(a, io);
    var lease = owner.storage().acquireLease() catch |err| {
        owner.deinit();
        return err;
    };
    owner.deinit();
    defer lease.deinit();
    const fs = lease.view;
    try std.testing.expect(fs.privateScratchDirectory("fallback") == null);
    const data = try a.alloc(u8, artifact.block_size * 2 + 71);
    defer a.free(data);
    @memset(data, 0x63);
    try fs.writeFileAbsolute(path, "previous");
    {
        var writer = try fs.beginAtomicWrite(a, path);
        defer writer.abort();
        try writer.appendSlice(data);
    }
    try std.testing.expectEqual(8, try fs.fileSize(path));
    {
        var failed = try fs.beginAtomicWrite(a, path);
        {
            errdefer failed.abort();
            try failed.appendSlice(data[0..artifact.block_size]);
            try std.testing.expectError(error.EndOfStream, failed.writeAt(artifact.block_size, "x"));
            try std.testing.expectError(error.EndOfStream, failed.appendSlice("retry"));
        }
        try std.testing.expectError(error.EndOfStream, failed.finish());
        try std.testing.expectEqual(8, try fs.fileSize(path));
    }
    var sink = try fs.beginAtomicWrite(a, path);
    {
        errdefer sink.abort();
        try sink.appendSlice(data[0..13]);
        try sink.appendSlice(data[13..]);
        const patch = "sensitive-patch";
        const start = artifact.block_size - 5;
        try sink.writeAt(start, patch);
        @memcpy(data[start..][0..patch.len], patch);
        try std.testing.expectEqual(Crc32.hash(data), try sink.crc32Prefix(data.len));
        try std.testing.expectEqual(Crc32.hash(data[5..17]), try sink.crc32Range(5, 12));
    }
    try sink.finish();
    const raw = try tmp.dir.readFileAlloc(io, "file", a, .limited(data.len + 100));
    defer a.free(raw);
    try std.testing.expectEqual(artifact.wireLength(data.len), raw.len);
    try std.testing.expect(std.mem.indexOf(u8, raw, "sensitive-patch") == null);
    try fs.appendFileAbsolute(a, path, data, true);
    const joined = try fs.readFileAlloc(a, path, data.len * 2);
    defer a.free(joined);
    try std.testing.expectEqualSlices(u8, data, joined[0..data.len]);
    try std.testing.expectEqualSlices(u8, data, joined[data.len..]);
    try fs.renameAbsolute(path, other);
    try std.testing.expectError(error.FileNotFound, fs.fileSize(path));
    var sample: [16]u8 = undefined;
    try fs.readFileRangeInto(a, other, artifact.block_size - 4, &sample);
    try std.testing.expectEqualSlices(u8, data[artifact.block_size - 4 ..][0..16], &sample);
    const file = try tmp.dir.openFile(io, "other", .{ .mode = .read_write });
    defer file.close(io);
    try std.testing.expectError(error.EndOfStream, fs.readFileRangeInto(a, other, joined.len - 1, &sample));
    try std.testing.expectEqual(joined.len, try fs.fileSize(other));
    try file.writePositionalAll(io, raw[raw.len - 87 ..], raw.len - 87);
    @memset(&sample, 9);
    try std.testing.expectError(error.AuthenticationFailed, fs.readFileRangeInto(a, other, artifact.block_size * 2 - 4, &sample));
    try std.testing.expectEqualSlices(u8, &.{ 0, 0, 0, 0, 9 }, sample[0..5]);
    // Do not let an unaffected page, a new lease, or a tail append revive
    // the failed generation. Only a fresh atomic publication may replace it.
    var second = try fs.acquireLease();
    defer second.deinit();
    try std.testing.expectError(error.AuthenticationFailed, second.view.readFileRangeInto(a, other, 0, &sample));
    try std.testing.expectError(error.AuthenticationFailed, fs.appendFileAbsolute(a, other, "new tail", false));
    try std.testing.expectError(error.AuthenticationFailed, fs.renameAbsolute(other, path));
    try fs.writeFileAbsolute(other, "fresh");
    try std.testing.expectEqual(5, try fs.fileSize(other));
    const replacement = try tmp.dir.openFile(io, "other", .{ .mode = .read_write });
    defer replacement.close(io);
    try replacement.setLength(io, 1);
    try std.testing.expectError(error.AuthenticationFailed, fs.readFileRangeInto(a, other, 0, sample[0..5]));
    try std.testing.expectError(error.AuthenticationFailed, fs.fileSize(other));
    try fs.deleteFileAbsolute(other);
    try fs.appendFileAbsolute(a, path, "new", false);
    // Replacing a file must retire its previous key even at the same
    // physical offset and logical length.
    const prior = try tmp.dir.readFileAlloc(io, "file", a, .limited(128));
    defer a.free(prior);
    try fs.writeFileAbsolute(path, "two");
    try tmp.dir.writeFile(io, .{ .sub_path = "file", .data = prior });
    try std.testing.expectError(error.AuthenticationFailed, fs.readFileRangeInto(a, path, 0, sample[0..3]));
    try fs.writeFileAbsolute(path, "three");
    try tmp.dir.deleteFile(io, "file");
    try std.testing.expectError(error.AuthenticationFailed, fs.readFileRangeInto(a, path, 0, sample[0..3]));
    try fs.deleteTree(root);
    try std.testing.expectError(error.FileNotFound, fs.fileSize(path));
}

test "scratch storage rejects same-byte replacements across metadata and data operations" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const root = try tmp.dir.realPathFileAlloc(io, ".", a);
    defer a.free(root);
    const path = try std.fs.path.join(a, &.{ root, "file" });
    defer a.free(path);
    const dst = try std.fs.path.join(a, &.{ root, "destination" });
    defer a.free(dst);
    const owner = try ScratchStorage.init(a, io);
    defer owner.deinit();
    const fs = owner.storage();
    try fs.writeFileAbsolute(dst, "keep");
    // Sealing the open descriptor must not authorize a different path
    // to replace an already published file of the same logical size.
    {
        const staged = try Writer.create(owner, a, dst);
        defer staged.destroy();
        try Writer.appendSlice(staged, "next");
        const name = std.fs.path.basename(staged.temp);
        try tmp.dir.rename(name, tmp.dir, "detached", io);
        const sealed = try tmp.dir.readFileAlloc(io, "destination", a, .limited(128));
        defer a.free(sealed);
        try tmp.dir.writeFile(io, .{ .sub_path = name, .data = sealed });
        try std.testing.expectError(error.AuthenticationFailed, staged.publish(true));
        const current = try fs.readFileAlloc(a, dst, 128);
        defer a.free(current);
        try std.testing.expectEqualStrings("keep", current);
    }
    inline for (0..5) |operation| {
        try fs.writeFileAbsolute(path, "private");
        const sealed = try tmp.dir.readFileAlloc(io, "file", a, .limited(128));
        defer a.free(sealed);
        try tmp.dir.rename("file", tmp.dir, "original", io);
        try tmp.dir.writeFile(io, .{ .sub_path = "file", .data = sealed });
        switch (operation) {
            0 => try std.testing.expectError(error.AuthenticationFailed, fs.fileSize(path)),
            1 => try std.testing.expectError(error.AuthenticationFailed, fs.renameAbsolute(path, dst)),
            2 => try std.testing.expectError(error.AuthenticationFailed, fs.syncFileContentsAbsolute(path)),
            3 => try std.testing.expectError(error.AuthenticationFailed, fs.appendFileAbsolute(a, path, "tail", false)),
            4 => try std.testing.expectError(error.AuthenticationFailed, fs.readFileAlloc(a, path, 128)),
            else => unreachable,
        }
        try tmp.dir.rename("original", tmp.dir, "file", io);
        try std.testing.expectError(error.AuthenticationFailed, fs.fileSize(path));
        try std.testing.expectEqual(4, try fs.fileSize(dst));
    }
}
