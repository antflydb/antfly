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

//! A shared spool is one payload root with one fencing inventory. Keep the
//! original directory handles open so a detach, replacement or ABA rename
//! cannot redirect a lock, floor read, journal update or publication.
const std = @import("std");
const builtin = @import("builtin");
const Io = std.Io;
const native = @import("antfly_local_sources").storage_lsm_backend_storage_io;
const paths = @import("antfly_runtime_fs").fs_paths;
const protected = @import("protected_file.zig");
const unavailable = error.PgSpoolStorageUnsupported;
const inventory_name = ".upload-inventory";
const fences_name = ".upload-fences-v1";

const Directory = struct {
    dir: Io.Dir,
    identity: native.NativeFileIdentity,

    fn open(io: Io, parent: Io.Dir, path: []const u8) !Directory {
        if (comptime builtin.os.tag == .windows or builtin.os.tag == .wasi or builtin.os.tag == .freestanding or
            (builtin.os.tag != .linux and !builtin.link_libc)) return unavailable;
        const dir = try parent.openDir(io, path, .{ .follow_symlinks = false });
        errdefer dir.close(io);
        return .{ .dir = dir, .identity = try native.nativeFileIdentity(dir.handle) };
    }

    fn check(self: Directory, io: Io, parent: Io.Dir, path: []const u8) !void {
        const current = try Directory.open(io, parent, path);
        defer current.dir.close(io);
        if (!std.meta.eql(current.identity, self.identity)) return unavailable;
    }
};

fn requireBytes(io: Io, dir: Io.Dir, name: []const u8, expected: []const u8) !void {
    const file = try dir.openFile(io, name, .{ .follow_symlinks = false });
    defer file.close(io);
    const info = try file.stat(io);
    if (info.kind != .file or info.nlink != 1 or info.size != expected.len) return unavailable;
    var offset: usize = 0;
    var buffer: [512]u8 = undefined;
    while (offset < expected.len) {
        const chunk = buffer[0..@min(buffer.len, expected.len - offset)];
        if (try file.readPositionalAll(io, chunk, offset) != chunk.len or
            !std.mem.eql(u8, chunk, expected[offset..][0..chunk.len])) return unavailable;
        offset += chunk.len;
    }
}

pub const Pin = struct {
    path: []const u8,
    mount: ?*const protected.Mount,
    marker: [68]u8,
    physical: [32]u8,
    logical: [32]u8,
    root: Directory,
    inventory: Directory,
    fences: Directory,
    locks: Directory,
    floors: Directory,

    /// The caller authenticated marker and logical identity against physical.
    /// Compare the exact bytes again through the pinned handles before writes.
    pub fn open(io: Io, path: []const u8, mount: ?*const protected.Mount, marker: [68]u8, physical: [32]u8, logical: [32]u8) !Pin {
        const root = try Directory.open(io, .cwd(), path);
        errdefer root.dir.close(io);
        const inventory = try Directory.open(io, root.dir, inventory_name);
        errdefer inventory.dir.close(io);
        const fences = try Directory.open(io, root.dir, fences_name);
        errdefer fences.dir.close(io);
        const locks = try Directory.open(io, fences.dir, "locks");
        errdefer locks.dir.close(io);
        try checkMarkers(io, root.dir, inventory.dir, mount, marker);
        // Released plaintext spools created this directory lazily. Protected
        // spools establish it before enrollment and must never repair its loss.
        if (mount == null) {
            fences.dir.createDir(io, "floors", .default_dir) catch |err| switch (err) {
                error.PathAlreadyExists => {},
                else => return err,
            };
            try paths.syncDirectoryHandlePortable(io, fences.dir);
        }
        const floors = try Directory.open(io, fences.dir, "floors");
        errdefer floors.dir.close(io);
        const result: Pin = .{
            .path = path,
            .mount = mount,
            .marker = marker,
            .physical = physical,
            .logical = logical,
            .root = root,
            .inventory = inventory,
            .fences = fences,
            .locks = locks,
            .floors = floors,
        };
        try result.check(io);
        return result;
    }

    pub fn close(self: *const Pin, io: Io) void {
        self.floors.dir.close(io);
        self.locks.dir.close(io);
        self.fences.dir.close(io);
        self.inventory.dir.close(io);
        self.root.dir.close(io);
    }

    fn checkMarkers(io: Io, root: Io.Dir, inventory: Io.Dir, mount: ?*const protected.Mount, marker: [68]u8) !void {
        try requireBytes(io, inventory, ".spool-identity-v1", &marker);
        if (mount) |owner| {
            // Compare the enrolled envelope without resolving the key again.
            try requireBytes(io, root, protected.marker, owner.encoded);
            // A caller may hold the envelope lock for audit or rewrap. Do
            // not open and close a second descriptor for that lock inode.
            const lock = try root.statFile(io, protected.lock_name, .{ .follow_symlinks = false });
            if (lock.kind != .file or lock.nlink != 1 or lock.size != 0) return unavailable;
        } else {
            for ([_][]const u8{ protected.marker, protected.lock_name }) |name| {
                if (root.statFile(io, name, .{ .follow_symlinks = false })) |_| return unavailable else |err| {
                    if (err != error.FileNotFound) return err;
                }
            }
        }
    }

    fn validate(self: *const Pin, io: Io) !void {
        try self.root.check(io, .cwd(), self.path);
        try self.inventory.check(io, self.root.dir, inventory_name);
        try self.fences.check(io, self.root.dir, fences_name);
        try self.locks.check(io, self.fences.dir, "locks");
        try self.floors.check(io, self.fences.dir, "floors");
        try checkMarkers(io, self.root.dir, self.inventory.dir, self.mount, self.marker);
    }

    pub fn check(self: *const Pin, io: Io) !void {
        self.validate(io) catch |err| switch (err) {
            error.Canceled => return err,
            else => return unavailable,
        };
    }

    pub fn member(self: *const Pin, full_path: []const u8) !Member {
        const rel = relative(std.mem.trimEnd(u8, self.path, "/"), full_path) orelse return unavailable;
        var parts = std.mem.tokenizeScalar(u8, rel, '/');
        while (parts.next()) |part| {
            if (std.mem.eql(u8, part, "..")) return unavailable;
        }
        if (relative(inventory_name, rel)) |path| return .{ .dir = self.inventory.dir, .path = path, .pin = self };
        if (relative(fences_name ++ "/locks", rel)) |path| return .{ .dir = self.locks.dir, .path = path, .pin = self };
        if (relative(fences_name ++ "/floors", rel)) |path| return .{ .dir = self.floors.dir, .path = path, .pin = self };
        return .{ .dir = self.root.dir, .path = rel, .pin = self };
    }
};

fn relative(parent: []const u8, path: []const u8) ?[]const u8 {
    if (!std.mem.startsWith(u8, path, parent)) return null;
    if (path.len == parent.len) return ".";
    if (path[parent.len] != '/') return null;
    const suffix = std.mem.trimStart(u8, path[parent.len..], "/");
    return if (suffix.len == 0) "." else suffix;
}

pub const Member = struct {
    dir: Io.Dir,
    path: []const u8,
    pin: ?*const Pin = null,

    pub fn syncParent(self: Member, io: Io) !void {
        const parent = std.fs.path.dirname(self.path) orelse ".";
        if (self.pin == null) return paths.syncDirPortable(io, parent);
        const dir = try self.dir.openDir(io, parent, .{ .follow_symlinks = false });
        defer dir.close(io);
        try paths.syncDirectoryHandlePortable(io, dir);
    }
};
