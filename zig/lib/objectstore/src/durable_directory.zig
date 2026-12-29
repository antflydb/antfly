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

//! A bounded cache of directories whose complete ancestor chain was synced.
//! Merely observing that a directory exists is not a durability proof: another
//! process may have created it but not synced its parent yet. Cache misses
//! establish that proof locally; immutable object writes then only sync their
//! immediate rename directories. Owners must invalidate after directory removal.
const std = @import("std");
const builtin = @import("builtin");

pub const Cache = struct {
    mutex: std.Io.Mutex = .init,
    entries: [64]?[]u8 = @splat(null),
    next: usize = 0,
    invalidations: u64 = 0,

    pub fn deinit(self: *Cache, alloc: std.mem.Allocator) void {
        for (self.entries) |entry| if (entry) |path| alloc.free(path);
        self.* = .{};
    }

    /// Drop proofs for a removed directory and its descendants.
    pub fn invalidate(self: *Cache, alloc: std.mem.Allocator, io: std.Io, path: []const u8) !void {
        try self.mutex.lock(io);
        defer self.mutex.unlock(io);
        self.invalidations +%= 1;
        for (&self.entries) |*entry| if (entry.*) |known| {
            if (std.mem.eql(u8, known, path) or (known.len > path.len and std.mem.startsWith(u8, known, path) and known[path.len] == std.fs.path.sep)) {
                alloc.free(known);
                entry.* = null;
            }
        };
    }

    fn containsLocked(self: *const Cache, path: []const u8) bool {
        for (self.entries) |entry| if (entry) |known| {
            if (std.mem.eql(u8, known, path)) return true;
        };
        return false;
    }

    pub fn ensure(self: *Cache, alloc: std.mem.Allocator, io: std.Io, path: []const u8) !void {
        return self.ensureAt(alloc, io, .cwd(), path, path);
    }

    /// Keep the caller's full invalidation key when working relative to a
    /// pinned directory. The handle must remain stable for the cache lifetime.
    pub fn ensureAt(self: *Cache, alloc: std.mem.Allocator, io: std.Io, base: std.Io.Dir, path: []const u8, key: []const u8) !void {
        const generation = lookup: {
            try self.mutex.lock(io);
            defer self.mutex.unlock(io);
            if (self.containsLocked(key)) return;
            break :lookup self.invalidations;
        };
        try createPath(io, base, path);
        var current = if (path.len == 0) "." else path;
        while (true) {
            try syncAt(io, base, current);
            const parent = std.fs.path.dirname(current) orelse {
                if (!std.mem.eql(u8, current, ".")) try syncAt(io, base, ".");
                break;
            };
            if (std.mem.eql(u8, parent, current)) break;
            current = parent;
        }
        try self.mutex.lock(io);
        defer self.mutex.unlock(io);
        // An invalidation during the proof may have removed an ancestor.
        // Leave this miss uncached so the next use must prove it again.
        if (self.invalidations != generation or self.containsLocked(key)) return;
        const owned = try alloc.dupe(u8, key);
        if (self.entries[self.next]) |old| alloc.free(old);
        self.entries[self.next] = owned;
        self.next = (self.next + 1) % self.entries.len;
    }
};

fn createPath(io: std.Io, base: std.Io.Dir, path: []const u8) anyerror!void {
    if (path.len == 0 or std.mem.eql(u8, path, ".")) return;
    if (base.openDir(io, path, .{})) |opened| {
        var dir = opened;
        dir.close(io);
        return;
    } else |err| switch (err) {
        error.FileNotFound => {},
        else => return err,
    }
    if (std.fs.path.dirname(path)) |parent| {
        if (!std.mem.eql(u8, parent, path)) try createPath(io, base, parent);
    }
    base.createDir(io, path, .default_dir) catch |err| switch (err) {
        error.PathAlreadyExists => {
            var dir = try base.openDir(io, path, .{});
            dir.close(io);
        },
        else => return err,
    };
}

pub fn sync(io: std.Io, path: []const u8) anyerror!void {
    return syncAt(io, .cwd(), path);
}

fn syncAt(io: std.Io, base: std.Io.Dir, path: []const u8) anyerror!void {
    if (builtin.os.tag == .windows or builtin.os.tag == .wasi or builtin.os.tag == .freestanding)
        return error.DurableDirectorySyncUnsupported;
    var dir = try base.openDir(io, if (path.len == 0) "." else path, .{ .iterate = true });
    defer dir.close(io);
    const file = std.Io.File{ .handle = dir.handle, .flags = .{ .nonblocking = false } };
    try file.sync(io);
}

test "durable directory cache proves ancestor durability once and retries failed sync" {
    const State = struct {
        syncs: usize = 0,
        fail: bool = false,
        fn open(_: ?*anyopaque, _: std.Io.Dir, _: []const u8, _: std.Io.Dir.OpenOptions) std.Io.Dir.OpenError!std.Io.Dir {
            return .{ .handle = 99 };
        }
        fn close(_: ?*anyopaque, _: []const std.Io.Dir) void {}
        fn flush(ptr: ?*anyopaque, _: std.Io.File) std.Io.File.SyncError!void {
            const self: *@This() = @ptrCast(@alignCast(ptr.?));
            self.syncs += 1;
            if (self.fail) return error.InputOutput;
        }
    };
    if (builtin.os.tag == .windows or builtin.os.tag == .wasi or builtin.os.tag == .freestanding) return error.SkipZigTest;
    var state = State{};
    var vtable = std.Io.failing.vtable.*;
    vtable.dirOpenDir = State.open;
    vtable.dirClose = State.close;
    vtable.fileSync = State.flush;
    const io = std.Io{ .userdata = &state, .vtable = &vtable };
    var cache = Cache{};
    defer cache.deinit(std.testing.allocator);
    try cache.ensure(std.testing.allocator, io, "root/domain/attempt");
    try std.testing.expectEqual(@as(usize, 4), state.syncs);
    try cache.ensure(std.testing.allocator, io, "root/domain/attempt");
    try std.testing.expectEqual(@as(usize, 4), state.syncs);
    state.fail = true;
    try std.testing.expectError(error.InputOutput, cache.ensure(std.testing.allocator, io, "root/domain/other"));
    state.fail = false;
    try cache.ensure(std.testing.allocator, io, "root/domain/other");
    try std.testing.expectEqual(@as(usize, 9), state.syncs);
    try cache.ensure(std.testing.allocator, io, "root/domain/other");
    try std.testing.expectEqual(@as(usize, 9), state.syncs);
}

test "durable directory cache serves unrelated hits and discards invalidated in-flight proofs" {
    if (builtin.os.tag == .windows or builtin.os.tag == .wasi or builtin.os.tag == .freestanding) return error.SkipZigTest;
    const Fixture = struct {
        var delay_next = std.atomic.Value(bool).init(false);
        var entered: std.Io.Event = .unset;
        var resume_proof: std.Io.Event = .unset;
        var syncs = std.atomic.Value(usize).init(0);
        fn open(_: ?*anyopaque, _: std.Io.Dir, _: []const u8, _: std.Io.Dir.OpenOptions) std.Io.Dir.OpenError!std.Io.Dir {
            return .{ .handle = 99 };
        }
        fn close(_: ?*anyopaque, _: []const std.Io.Dir) void {}
        fn flush(_: ?*anyopaque, _: std.Io.File) std.Io.File.SyncError!void {
            _ = syncs.fetchAdd(1, .monotonic);
            if (delay_next.swap(false, .acq_rel)) {
                entered.set(std.testing.io);
                try resume_proof.wait(std.testing.io);
            }
        }
    };
    var vtable = std.testing.io.vtable.*;
    vtable.dirOpenDir = Fixture.open;
    vtable.dirClose = Fixture.close;
    vtable.fileSync = Fixture.flush;
    const io: std.Io = .{ .userdata = std.testing.io.userdata, .vtable = &vtable };
    const a = std.testing.allocator;
    var cache: Cache = .{};
    defer cache.deinit(a);
    try cache.ensure(a, io, "hot");
    Fixture.entered = .unset;
    Fixture.resume_proof = .unset;
    Fixture.delay_next.store(true, .release);
    var slow = try std.testing.io.concurrent(Cache.ensure, .{ &cache, a, io, "cold" });
    defer _ = slow.cancel(std.testing.io) catch {};
    defer Fixture.resume_proof.set(std.testing.io);
    try Fixture.entered.wait(std.testing.io);
    // Avoid hanging the regression if a miss starts holding the mutex again.
    try std.testing.expect(cache.mutex.tryLock());
    cache.mutex.unlock(io);
    const before = Fixture.syncs.load(.monotonic);
    try cache.ensure(a, io, "hot");
    try std.testing.expectEqual(before, Fixture.syncs.load(.monotonic));
    try cache.invalidate(a, io, "cold");
    Fixture.resume_proof.set(std.testing.io);
    try slow.await(std.testing.io);
    const after = Fixture.syncs.load(.monotonic);
    try cache.ensure(a, io, "cold");
    try std.testing.expect(Fixture.syncs.load(.monotonic) > after);
}
