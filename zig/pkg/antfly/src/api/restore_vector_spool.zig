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

//! Authenticated physical source-vector files for the read-only restore decoder.
const std = @import("std");
const local = @import("antfly_local_sources");
const native = local.storage_db_native_backup;
const source_mod = local.segment_source;
const Storage = local.storage_lsm_backend.Storage;
const staging = local.storage_db_restore_staging_contract;
const spool = @import("restore_spool.zig");
const fs = @import("antfly_runtime_fs").fs_paths;
const sha = std.crypto.hash.sha2.Sha256;
const materialization = @import("restore_materialization.zig");

pub const basename = ".restore-vector-spool";
pub const marker_name = "scope.enc";
const marker_domain = "antfly/restore/vector-tree/v1";

pub fn openTree(alloc: std.mem.Allocator, io: std.Io, path: []const u8, scope: staging.Scope, key: local.common_directory_key.Managed, create: bool) !spool.Cipher {
    const marker = try std.fs.path.join(alloc, &.{ path, marker_name });
    defer alloc.free(marker);
    const binding = scope.digest();
    const record = native.readFileAlloc(alloc, io, marker, spool.overhead) catch |err| switch (err) {
        error.FileNotFound => if (create) null else return err,
        else => return err,
    };
    defer if (record) |bytes| alloc.free(bytes);
    if (create) try fs.createDirPathPortable(io, path);
    var cipher = try spool.openCipher(alloc, io, path, marker, key);
    errdefer cipher.deinit();
    if (record) |bytes| {
        if (bytes.len != spool.overhead) return error.InvalidRestoreSourceCheckpoint;
        cipher.openAt(marker_domain, 0, &binding, bytes, &.{}) catch return error.InvalidRestoreSourceCheckpoint;
    } else {
        var sealed: [spool.overhead]u8 = undefined;
        try cipher.sealAt(io, marker_domain, 0, &binding, &.{}, &sealed);
        // A protected marker, envelope and their directory must survive before
        // any durable cursor can acknowledge this tree.
        try materialization.writeAtomic(alloc, io, marker, &sealed);
        const parent = std.fs.path.dirname(path).?;
        try fs.syncDirPortable(io, parent);
        try fs.syncDirPortable(io, std.fs.path.dirname(parent).?);
    }
    return cipher;
}

fn partPath(alloc: std.mem.Allocator, root: []const u8, identity: []const u8) ![]u8 {
    var digest: [32]u8 = undefined;
    sha.hash(identity, &digest, .{});
    return std.fs.path.join(alloc, &.{ root, &std.fmt.bytesToHex(digest, .lower) });
}

pub fn stepPart(alloc: std.mem.Allocator, io: std.Io, location: *@import("backups.zig").BackupLocation, snapshot: []const u8, root: []const u8, artifact: native.Artifact, scope: staging.Scope, cipher: *const spool.Cipher, cancellation: @import("antfly_cancellation").CancellationToken, limit: usize) !materialization.DownloadProgress {
    const part = try partPath(alloc, root, artifact.install_path);
    defer alloc.free(part);
    try fs.createDirPathPortable(io, part);
    const path = try std.fs.path.join(alloc, &.{ part, "body.enc" });
    defer alloc.free(path);
    const from = try std.fmt.allocPrint(alloc, "{s}/{s}", .{ snapshot, artifact.path });
    defer alloc.free(from);
    var digest: [32]u8 = undefined;
    _ = std.fmt.hexToBytes(&digest, artifact.sha256) catch return error.InvalidNativeBackupManifest;
    var file = try spool.Spool.openTreeFile(alloc, io, path, artifact.size_bytes, cipher, artifact.install_path, false);
    defer file.deinit();
    const progress = try materialization.stepVerifiedDownload(alloc, io, location, .{
        .path = from,
        .size = artifact.size_bytes,
        .digest = digest,
    }, scope, part, &file, cancellation, limit);
    if (progress.status != .pending) try fs.syncDirPortable(io, root);
    return progress;
}

/// Keep the resumable transfer intact until the logical decoder publishes.
/// Link only immutable ciphertext and its credentials into the candidate.
fn retainTree(alloc: std.mem.Allocator, io: std.Io, source_root: []const u8, decoder: []const u8, manifest: *const native.Manifest, cancellation: @import("antfly_cancellation").CancellationToken) !void {
    const destination = try std.fs.path.join(alloc, &.{ decoder, basename });
    defer alloc.free(destination);
    try fs.createDirPathPortable(io, destination);
    for ([_][]const u8{ marker_name, spool.key_name }) |control| try link(alloc, io, source_root, destination, control);
    for (manifest.artifacts) |artifact| {
        if (!native.isSourceVectorPath(artifact.install_path)) continue;
        try cancellation.check();
        const from = try partPath(alloc, source_root, artifact.install_path);
        defer alloc.free(from);
        const to = try partPath(alloc, destination, artifact.install_path);
        defer alloc.free(to);
        try fs.createDirPathPortable(io, to);
        try link(alloc, io, from, to, "body.enc");
    }
}

fn link(alloc: std.mem.Allocator, io: std.Io, from: []const u8, to: []const u8, name: []const u8) !void {
    const source = try std.fs.path.join(alloc, &.{ from, name });
    defer alloc.free(source);
    const destination = try std.fs.path.join(alloc, &.{ to, name });
    defer alloc.free(destination);
    try std.Io.Dir.hardLink(.cwd(), source, .cwd(), destination, io, .{});
}

pub const View = struct {
    alloc: std.mem.Allocator,
    io: std.Io,
    root: []u8,
    db_prefix: []u8,
    manifest: native.LoadedManifest,
    files: std.StringHashMapUnmanaged(u64) = .empty,
    cipher: spool.Cipher,
    refs: std.atomic.Value(usize) = .init(1),
    mutex: std.Io.Mutex = .init,
    active_identity: []const u8 = "",
    active: ?spool.Spool = null,

    pub fn open(alloc: std.mem.Allocator, io: std.Io, decoder: []const u8, staged_tree: ?[]const u8, loaded: *?native.LoadedManifest, scope: staging.Scope, key: local.common_directory_key.Managed) !*View {
        const root = if (staged_tree) |path| try alloc.dupe(u8, path) else try std.fs.path.join(alloc, &.{ decoder, basename });
        errdefer alloc.free(root);
        const db_prefix = try std.fmt.allocPrint(alloc, "{s}/", .{decoder});
        errdefer alloc.free(db_prefix);
        const manifest = loaded.* orelse return error.RestoreSourceProofMissing;
        var cipher = try openTree(alloc, io, root, scope, key, false);
        errdefer cipher.deinit();
        var files: std.StringHashMapUnmanaged(u64) = .empty;
        errdefer files.deinit(alloc);
        for (manifest.value().artifacts) |artifact| {
            if (native.isSourceVectorPath(artifact.install_path)) try files.put(alloc, artifact.install_path, artifact.size_bytes);
        }
        if (files.count() == 0) return error.InvalidRestoreSourceCheckpoint;
        const self = try alloc.create(View);
        self.* = .{ .alloc = alloc, .io = io, .root = root, .db_prefix = db_prefix, .manifest = manifest, .files = files, .cipher = cipher };
        std.crypto.secureZero(u8, &cipher.key);
        loaded.* = null;
        return self;
    }

    pub fn linkInto(self: *const View, decoder: []const u8, cancellation: @import("antfly_cancellation").CancellationToken) !void {
        try retainTree(self.alloc, self.io, self.root, decoder, self.manifest.value(), cancellation);
    }

    pub fn release(self: *View) void {
        if (self.refs.fetchSub(1, .acq_rel) != 1) return;
        if (self.active) |*file| file.deinit();
        self.cipher.deinit();
        self.files.deinit(self.alloc);
        self.manifest.deinit();
        self.alloc.free(self.db_prefix);
        self.alloc.free(self.root);
        self.alloc.destroy(self);
    }

    pub fn storage(self: *View) Storage {
        return .{ .ptr = self, .vtable = &vtable };
    }

    fn cast(ptr: *anyopaque) *View {
        return @ptrCast(@alignCast(ptr));
    }

    fn lease(ptr: *anyopaque) !Storage.Lease {
        const self = cast(ptr);
        _ = self.refs.fetchAdd(1, .monotonic);
        return .{ .view = self.storage(), .release = drop };
    }

    fn drop(ptr: *anyopaque) void {
        cast(ptr).release();
    }

    fn find(self: *View, path: []const u8) !struct { []const u8, u64 } {
        if (!std.mem.startsWith(u8, path, self.db_prefix)) return error.FileNotFound;
        const entry = self.files.getEntry(path[self.db_prefix.len..]) orelse return error.FileNotFound;
        return .{ entry.key_ptr.*, entry.value_ptr.* };
    }

    fn size(ptr: *anyopaque, path: []const u8) !u64 {
        return (try cast(ptr).find(path))[1];
    }

    fn readPart(self: *View, identity: []const u8, total: u64, offset: u64, out: []u8) !void {
        if (offset > total or out.len > total - offset) return error.EndOfStream;
        try self.mutex.lock(self.io);
        defer self.mutex.unlock(self.io);
        if (self.active == null or !std.mem.eql(u8, self.active_identity, identity)) {
            if (self.active) |*file| file.deinit();
            self.active = null;
            const part = try partPath(self.alloc, self.root, identity);
            defer self.alloc.free(part);
            const path = try std.fs.path.join(self.alloc, &.{ part, "body.enc" });
            defer self.alloc.free(path);
            self.active = try spool.Spool.openTreeFile(self.alloc, self.io, path, total, &self.cipher, identity, true);
            self.active_identity = identity;
        }
        var reader = self.active.?.reader();
        if (try reader.readAt(out, offset) != out.len) return error.EndOfStream;
    }

    fn readInto(ptr: *anyopaque, path: []const u8, offset: u64, out: []u8) !void {
        const self = cast(ptr);
        const identity, const total = try self.find(path);
        try self.readPart(identity, total, offset, out);
    }

    fn readRange(ptr: *anyopaque, alloc: std.mem.Allocator, path: []const u8, offset: u64, len: usize) ![]u8 {
        const bytes = try alloc.alloc(u8, len);
        errdefer alloc.free(bytes);
        try readInto(ptr, path, offset, bytes);
        return bytes;
    }

    fn readAll(ptr: *anyopaque, alloc: std.mem.Allocator, path: []const u8, limit: usize) ![]u8 {
        const total = try size(ptr, path);
        if (total > limit) return error.FileTooBig;
        return readRange(ptr, alloc, path, 0, @intCast(total));
    }

    const Range = struct {
        view: *View,
        alloc: std.mem.Allocator,
        identity: []const u8,
        size: u64,

        fn read(ptr: *anyopaque, offset: u64, out: []u8) !void {
            const self: *Range = @ptrCast(@alignCast(ptr));
            try self.view.readPart(self.identity, self.size, offset, out);
        }
        fn close(ptr: *anyopaque) void {
            const self: *Range = @ptrCast(@alignCast(ptr));
            self.view.release();
            self.alloc.destroy(self);
        }
    };

    fn openRange(ptr: *anyopaque, alloc: std.mem.Allocator, path: []const u8) !source_mod.Source {
        const self = cast(ptr);
        const identity, const total = try self.find(path);
        const range = try alloc.create(Range);
        _ = self.refs.fetchAdd(1, .monotonic);
        range.* = .{ .view = self, .alloc = alloc, .identity = identity, .size = total };
        return .{ .ranges = .{ .ptr = range, .length = total, .read_into = Range.read, .close = Range.close } };
    }

    fn readonly(_: *anyopaque, _: []const u8) !void {
        return error.ReadOnly;
    }
    fn write(_: *anyopaque, _: []const u8, _: []const u8) !void {
        return error.ReadOnly;
    }
    fn now(ptr: *anyopaque) u64 {
        const value = std.Io.Clock.awake.now(cast(ptr).io).toNanoseconds();
        return if (value <= 0) 0 else @intCast(@min(value, std.math.maxInt(u64)));
    }

    const vtable: Storage.VTable = .{
        .acquire_lease = lease,
        .create_dir_path = readonly,
        .read_file_alloc = readAll,
        .read_file_range_alloc = readRange,
        .read_file_range_into = readInto,
        .open_leased_immutable_source = openRange,
        .authenticated_immutable_ranges = true,
        .file_size = size,
        .write_file_absolute = write,
        .rename_absolute = write,
        .delete_file_absolute = readonly,
        .delete_tree = readonly,
        .now_ns = now,
    };
};
