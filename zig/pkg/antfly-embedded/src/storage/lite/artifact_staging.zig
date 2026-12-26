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

//! Lite artifact staging inherits the mounted file's protection. A protected
//! in-memory writer pays for a spool only when it first needs disk space.
const std = @import("std");
const builtin = @import("builtin");
const Allocator = std.mem.Allocator;
const artifact_spool = @import("../artifact_spool.zig");
const docstore = @import("docstore.zig");
const native = @import("native.zig");
const storage_io = @import("../lsm_backend/storage_io.zig");

pub const Staging = struct {
    const Mode = union(enum) {
        plaintext,
        pending,
        sealed: *artifact_spool.Spool,
    };

    // The writer borrows its store until publication or abort. A detached
    // builder can publish through another handle to the same encrypted file.
    owner: *const native.NativeFile,
    mode: Mode,
    file: ?std.Io.File = null,
    fd_permit: ?storage_io.ProcessNativeFdPermit = null,
    tmp_path: ?[]u8 = null,

    pub fn inherit(mount: *const native.NativeFile) Staging {
        return .{ .owner = mount, .mode = if (mount.requiresArtifactProtection()) .pending else .plaintext };
    }

    pub fn protected(self: *const Staging) bool {
        return self.mode != .plaintext;
    }

    pub fn materialized(self: *const Staging) bool {
        return self.file != null;
    }

    pub fn wireLength(self: *const Staging, length: usize) u64 {
        return if (self.protected()) artifact_spool.wireLength(length) else length;
    }

    pub fn deinit(self: *Staging, allocator: Allocator, io: std.Io) void {
        if (self.mode == .sealed) self.mode.sealed.destroy(allocator);
        if (self.file) |file| file.close(io);
        if (self.fd_permit) |*permit| permit.release();
        if (self.tmp_path) |path| {
            // A staging path can remain if its initial unlink failed.
            // Abort and failed publication must remove it even if canceled.
            const previous = io.swapCancelProtection(.blocked);
            defer _ = io.swapCancelProtection(previous);
            std.Io.Dir.cwd().deleteFile(io, path) catch {};
            allocator.free(path);
        }
        self.* = undefined;
    }

    pub fn open(self: *Staging, allocator: Allocator, mount: *native.NativeFile) !void {
        if (self.protected() != mount.requiresArtifactProtection()) return error.ArtifactProtectionChanged;
        if (mount != self.owner) try self.owner.requireSameFileKey(mount);
        if (self.materialized()) return;
        const io = mount.runtime();
        var random: [16]u8 = undefined;
        try io.randomSecure(&random);
        // Keep the basename independent of the database name so every valid
        // database basename can spill. Retain sibling placement and exclusive
        // creation; the random name is private to this writer.
        const basename = try std.fmt.allocPrint(allocator, ".aflite-write-{x}", .{random});
        defer allocator.free(basename);
        const parent = std.fs.path.dirname(mount.path) orelse ".";
        const path = try std.fs.path.join(allocator, &.{ parent, basename });
        errdefer allocator.free(path);
        var fd_permit = try storage_io.ProcessNativeFdPermit.acquire(io);
        errdefer fd_permit.release();
        const mode: Mode = switch (self.mode) {
            .plaintext => .plaintext,
            .pending => .{ .sealed = try artifact_spool.Spool.create(allocator, io) },
            .sealed => unreachable,
        };
        errdefer if (mode == .sealed) mode.sealed.destroy(allocator);
        const file = try std.Io.Dir.cwd().createFile(io, path, .{ .read = true, .exclusive = true, .permissions = .fromMode(0o600) });
        self.mode = mode;
        self.file = file;
        self.fd_permit = fd_permit;
        self.tmp_path = path;
        // On POSIX the descriptor owns the staging file after unlink. Abort,
        // cancellation, and process death then reclaim it without a scavenger.
        if (comptime builtin.os.tag != .windows) {
            std.Io.Dir.cwd().deleteFile(io, path) catch return;
            allocator.free(path);
            self.tmp_path = null;
        }
    }

    pub fn writeBlock(self: *Staging, io: std.Io, offset: usize, data: []const u8) !void {
        const file = self.file orelse return error.ArtifactNotStaged;
        switch (self.mode) {
            .pending => return error.ArtifactNotStaged,
            .sealed => |spool| try spool.writeBlock(file, io, offset, data),
            .plaintext => try file.writePositionalAll(io, data, offset),
        }
    }

    pub fn patch(self: *Staging, io: std.Io, total: usize, offset: usize, data: []const u8) !void {
        const file = self.file orelse return error.ArtifactNotStaged;
        switch (self.mode) {
            .pending => return error.ArtifactNotStaged,
            .sealed => |spool| try spool.patch(file, io, total, offset, data),
            .plaintext => try file.writePositionalAll(io, data, offset),
        }
    }

    pub fn read(self: *Staging, io: std.Io, total: usize, offset: u64, out: []u8) !usize {
        const file = self.file orelse return error.ArtifactNotStaged;
        switch (self.mode) {
            .pending => return error.ArtifactNotStaged,
            .sealed => |spool| {
                try spool.read(file, io, total, @intCast(offset), out);
                return out.len;
            },
            .plaintext => return file.readPositionalAll(io, out, offset),
        }
    }

    pub fn prepareImport(self: *Staging, destination: *const native.NativeFile) !void {
        if (self.protected() != destination.requiresArtifactProtection()) return error.ArtifactProtectionChanged;
        if (destination != self.owner) try self.owner.requireSameFileKey(destination);
        // Reauthenticate the last cached page from disk during publication.
        if (self.mode == .sealed) self.mode.sealed.cached_start = null;
    }

    pub fn map(self: *Staging, length: usize) ![]align(std.heap.page_size_min) u8 {
        if (self.protected()) return error.MappedArtifactUnsupported;
        return mapArtifact(self.file orelse return error.ArtifactNotStaged, length);
    }
};

/// A private, unlinked file is a lease for exactly one immutable artifact.
/// Closing Lite or vacuuming/reusing its native pages cannot change a mapping.
/// Mapping pages are clean and reclaimable; no anonymous full-segment buffer
/// or checkpoint-wide pin survives this synchronous materialization.
fn privateArtifactFile(allocator: Allocator, docs: *docstore.Store) !std.Io.File {
    const io = docs.file.runtime();
    var random: [16]u8 = undefined;
    try io.randomSecure(&random);
    const basename = try std.fmt.allocPrint(allocator, ".aflite-view-{x}", .{random});
    defer allocator.free(basename);
    const path = try std.fs.path.join(allocator, &.{ std.fs.path.dirname(docs.file.path) orelse ".", basename });
    defer allocator.free(path);
    const file = try std.Io.Dir.cwd().createFile(io, path, .{ .read = true, .exclusive = true, .permissions = .fromMode(0o600) });
    errdefer file.close(io);
    errdefer std.Io.Dir.cwd().deleteFile(io, path) catch {};
    try std.Io.Dir.cwd().deleteFile(io, path);
    return file;
}

fn mapArtifact(file: std.Io.File, length: usize) ![]align(std.heap.page_size_min) u8 {
    if (length == 0) return error.EmptySegment;
    return std.posix.mmap(null, length, .{ .READ = true }, .{ .TYPE = .SHARED }, file.handle, 0);
}

pub fn mapSnapshot(allocator: Allocator, docs: *docstore.Store, snapshot: *docstore.Txn, value: native.NativeFile.IndexValue) ![]align(std.heap.page_size_min) u8 {
    if (docs.file.requiresArtifactProtection() or (try snapshot.readFile()).requiresArtifactProtection()) return error.MappedArtifactUnsupported;
    var fd_permit = try storage_io.ProcessNativeFdPermit.acquire(docs.file.runtime());
    defer fd_permit.release();
    const file = privateArtifactFile(allocator, docs) catch |err| switch (err) {
        error.AccessDenied, error.ReadOnlyFileSystem => if (docs.read_only) return error.MappedArtifactUnavailable else return err,
        else => return err,
    };
    defer file.close(docs.file.runtime());
    try snapshot.copyIndexValueTo(value, file);
    return mapArtifact(file, value.length);
}
