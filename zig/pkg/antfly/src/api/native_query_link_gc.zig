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

//! Incremental collection of filesystem query links. Directory retirement uses
//! the publication lock; traversal and unlinking use a separate collector lease.
//! The only durable progress required after a crash is the retired tree itself.
const std = @import("std");
const record_reader = @import("antfly-json").records;
const fs = @import("antfly_runtime_fs").fs_paths;
const Cancellation = @import("antfly_cancellation").CancellationToken;
const A = std.mem.Allocator;
pub const Page = struct { complete: bool, visited: usize = 0 };

/// Aliased cursors keep an expiry bucket's physical generations past the
/// bucket's own expiry. The horizon only grows, in whole retention steps, so
/// a steady stream of aliases rewrites it about once per step.
pub const retention_file = ".retain";
pub const retention_step_ms: u64 = std.time.ms_per_min;
const Retention = struct { version: u16 = 1, retain_until_ms: u64 };

/// The retention horizon recorded for an expiry bucket, or null without one.
pub fn readRetention(a: A, io: std.Io, bucket: []const u8) !?u64 {
    const path = try std.fs.path.join(a, &.{ bucket, retention_file });
    defer a.free(path);
    const bytes = std.Io.Dir.cwd().readFileAlloc(io, path, a, .limited(1024)) catch |err| switch (err) {
        error.FileNotFound => return null,
        else => return err,
    };
    defer a.free(bytes);
    const parsed = record_reader.parseFromSlice(Retention, a, bytes, .{}) catch |err| switch (err) {
        error.OutOfMemory => return err,
        else => return error.CatalogGenerationChanged,
    };
    defer parsed.deinit();
    if (parsed.value.version != 1) return error.CatalogGenerationChanged;
    return parsed.value.retain_until_ms;
}

/// Raise an expiry bucket's retention horizon to cover `until_ms`. Callers
/// hold the namespace publication lock, which the collector also takes before
/// retiring a bucket.
pub fn extendRetention(a: A, io: std.Io, bucket: []const u8, until_ms: u64) !void {
    const pending = try std.fs.path.join(a, &.{ bucket, ".retain.pending" });
    defer a.free(pending);
    if (try readRetention(a, io, bucket)) |current| {
        if (current >= until_ms) {
            std.Io.Dir.cwd().access(io, pending, .{}) catch |err| switch (err) {
                error.FileNotFound => return,
                else => return err,
            };
            // A failed directory sync can leave a visible but uncommitted
            // horizon. Finish its publication before issuing another alias.
            try fs.syncDirPortable(io, bucket);
            try std.Io.Dir.cwd().deleteFile(io, pending);
            return;
        }
    }
    // Keep a durable witness across the rename until the new directory entry
    // is synced. The common path above does not sync an already durable horizon.
    {
        const witness = try std.Io.Dir.cwd().createFile(io, pending, .{ .truncate = false });
        witness.close(io);
        try fs.syncDirPortable(io, bucket);
    }
    const horizon = (std.math.divCeil(u64, until_ms, retention_step_ms) catch unreachable) *| retention_step_ms;
    const bytes = try std.json.Stringify.valueAlloc(a, Retention{ .retain_until_ms = horizon }, .{});
    defer a.free(bytes);
    const path = try std.fs.path.join(a, &.{ bucket, retention_file });
    defer a.free(path);
    try replaceFileDurable(a, io, path, bytes);
    try std.Io.Dir.cwd().deleteFile(io, pending);
}

/// Atomically replace a small file: readers see the old or the new bytes.
pub fn replaceFileDurable(a: A, io: std.Io, path: []const u8, bytes: []const u8) !void {
    const staging = try std.fmt.allocPrint(a, "{s}.staging", .{path});
    defer a.free(staging);
    {
        const file = try std.Io.Dir.cwd().createFile(io, staging, .{ .truncate = true });
        defer file.close(io);
        var buffer: [1024]u8 = undefined;
        var writer = file.writer(io, &buffer);
        try writer.interface.writeAll(bytes);
        try writer.end();
        try file.sync(io);
    }
    try std.Io.Dir.rename(.cwd(), staging, .cwd(), path, io);
    try fs.syncDirPortable(io, std.fs.path.dirname(path).?);
}

/// A bucket whose retention still covers aliased cursors stays live. An
/// unreadable horizon is kept too: retirement cannot prove it unreferenced.
fn retainedBeyond(a: A, io: std.Io, bucket: []const u8, now: u64) bool {
    const horizon = readRetention(a, io, bucket) catch return true;
    return if (horizon) |value| value +| 30_000 >= now else false;
}

pub const Collector = struct {
    a: A,
    io: std.Io,
    root: []u8,
    trash: []u8,
    lease: std.Io.File,
    live_dir: std.Io.Dir,
    live: std.Io.Dir.Iterator,
    trash_dir: std.Io.Dir,
    retired: std.Io.Dir.Iterator,
    phase: enum { retired, live, done } = .retired,
    pending: ?[]u8 = null,
    reaper: ?Reaper = null,

    pub fn init(a: A, io: std.Io, root: []const u8) !?Collector {
        const lease_path = try std.fs.path.join(a, &.{ root, ".gc.lock" });
        defer a.free(lease_path);
        const lease = try std.Io.Dir.cwd().createFile(io, lease_path, .{ .truncate = false });
        errdefer lease.close(io);
        if (!try lease.tryLock(io, .exclusive)) {
            lease.close(io);
            return null;
        }
        defer lease.unlock(io);
        const owned_root = try a.dupe(u8, root);
        errdefer a.free(owned_root);
        const trash = try std.fs.path.join(a, &.{ root, ".trash" });
        errdefer a.free(trash);
        try fs.createDirPathPortable(io, trash);
        try fs.syncDirPortable(io, root);
        const live_dir = try std.Io.Dir.cwd().openDir(io, root, .{ .iterate = true });
        errdefer live_dir.close(io);
        const trash_dir = try std.Io.Dir.cwd().openDir(io, trash, .{ .iterate = true });
        return .{ .a = a, .io = io, .root = owned_root, .trash = trash, .lease = lease, .live_dir = live_dir, .live = live_dir.iterate(), .trash_dir = trash_dir, .retired = trash_dir.iterate() };
    }
    pub fn deinit(self: *Collector) void {
        if (self.reaper) |*value| value.deinit();
        if (self.pending) |value| self.a.free(value);
        self.live_dir.close(self.io);
        self.trash_dir.close(self.io);
        self.lease.close(self.io);
        self.a.free(self.root);
        self.a.free(self.trash);
    }
    pub fn step(self: *Collector, now: u64, budget: usize, cancellation: Cancellation) !Page {
        try cancellation.check();
        if (!try self.lease.tryLock(self.io, .exclusive)) return .{ .complete = false };
        defer self.lease.unlock(self.io);
        var visited: usize = 0;
        while (visited < budget) {
            try cancellation.check();
            if (self.reaper) |*value| {
                visited += 1;
                if (try value.step()) {
                    value.deinit();
                    self.reaper = null;
                    try fs.syncDirPortable(self.io, self.trash);
                }
                continue;
            }
            if (self.pending) |name| {
                // Contention with a publisher yields this maintenance turn.
                // Never wait behind a large publication or copy under GC.
                const path = try std.fs.path.join(self.a, &.{ self.root, ".lock" });
                defer self.a.free(path);
                const lock = try std.Io.Dir.cwd().createFile(self.io, path, .{ .truncate = false });
                defer lock.close(self.io);
                if (!try lock.tryLock(self.io, .exclusive)) return .{ .complete = false, .visited = visited };
                {
                    defer lock.unlock(self.io);
                    const bucket = try std.fs.path.join(self.a, &.{ self.root, name });
                    defer self.a.free(bucket);
                    if (retainedBeyond(self.a, self.io, bucket, now)) {
                        self.pending = null;
                        self.a.free(name);
                        visited += 1;
                        continue;
                    }
                    // Reader admission also holds the publication lock while
                    // acquiring this shared lease. Never retire an expiry tree
                    // whose files are still addressed by a lazy reader.
                    const lease_path = try std.fs.path.join(self.a, &.{ self.root, name, ".lease" });
                    defer self.a.free(lease_path);
                    const reader_lease = try std.Io.Dir.cwd().createFile(self.io, lease_path, .{ .truncate = false });
                    defer reader_lease.close(self.io);
                    if (!try reader_lease.tryLock(self.io, .exclusive)) {
                        self.pending = null;
                        self.a.free(name);
                        visited += 1;
                        continue;
                    }
                    try std.Io.Dir.rename(self.live_dir, name, self.trash_dir, name, self.io);
                    try fs.syncDirPortable(self.io, self.trash);
                    try fs.syncDirPortable(self.io, self.root);
                }
                visited += 1;
                self.pending = null;
                defer self.a.free(name);
                const retired_path = try std.fs.path.join(self.a, &.{ self.trash, name });
                defer self.a.free(retired_path);
                self.reaper = try Reaper.init(self.a, self.io, retired_path);
                continue;
            }
            switch (self.phase) {
                .done => return .{ .complete = true, .visited = visited },
                .retired => {
                    const entry = try self.retired.next(self.io);
                    visited += 1;
                    if (entry) |item| {
                        if (item.kind != .directory) continue;
                        _ = std.fmt.parseInt(u64, item.name, 10) catch continue;
                        const path = try std.fs.path.join(self.a, &.{ self.trash, item.name });
                        defer self.a.free(path);
                        self.reaper = try Reaper.init(self.a, self.io, path);
                    } else self.phase = .live;
                },
                .live => {
                    const entry = try self.live.next(self.io);
                    visited += 1;
                    if (entry) |item| {
                        if (item.kind != .directory) continue;
                        const expires = std.fmt.parseInt(u64, item.name, 10) catch continue;
                        if (expires +| 30_000 < now) self.pending = try self.a.dupe(u8, item.name);
                    } else self.phase = .done;
                },
            }
        }
        return .{ .complete = self.phase == .done and self.reaper == null and self.pending == null, .visited = visited };
    }
};

/// One directory handle, regardless of tree depth. Every descent, unlink and
/// ascent consumes one work unit. Reopening a parent enumerates only remaining
/// entries, so neither a million-file tree nor a long prefix is rescanned on
/// every maintenance page. Restart simply resumes the still-present trash.
const Reaper = struct {
    a: A,
    io: std.Io,
    root_len: usize,
    path: []u8,
    dir: ?std.Io.Dir,
    iterator: std.Io.Dir.Iterator,
    fn init(a: A, io: std.Io, root: []const u8) !Reaper {
        const path = try a.dupe(u8, root);
        errdefer a.free(path);
        const dir = try std.Io.Dir.cwd().openDir(io, path, .{ .iterate = true, .follow_symlinks = false });
        return .{ .a = a, .io = io, .root_len = path.len, .path = path, .dir = dir, .iterator = dir.iterate() };
    }
    fn deinit(self: *Reaper) void {
        if (self.dir) |dir| dir.close(self.io);
        self.a.free(self.path);
    }
    fn step(self: *Reaper) !bool {
        const dir = self.dir.?;
        if (try self.iterator.next(self.io)) |entry| {
            if (entry.kind == .directory) {
                const path = try std.fs.path.join(self.a, &.{ self.path, entry.name });
                errdefer self.a.free(path);
                const child = try dir.openDir(self.io, entry.name, .{ .iterate = true, .follow_symlinks = false });
                dir.close(self.io);
                self.a.free(self.path);
                self.path = path;
                self.dir = child;
                self.iterator = child.iterate();
            } else try dir.deleteFile(self.io, entry.name);
            return false;
        }
        // Removing entries can invalidate filesystem directory cookies. Retry
        // a nonempty directory from its beginning instead of dropping work.
        std.Io.Dir.cwd().deleteDir(self.io, self.path) catch |err| switch (err) {
            error.DirNotEmpty => {
                self.iterator = dir.iterate();
                return false;
            },
            else => return err,
        };
        dir.close(self.io);
        self.dir = null;
        if (self.path.len == self.root_len) return true;
        const parent = try self.a.dupe(u8, std.fs.path.dirname(self.path).?);
        self.a.free(self.path);
        self.path = parent;
        const opened = try std.Io.Dir.cwd().openDir(self.io, parent, .{ .iterate = true, .follow_symlinks = false });
        self.dir = opened;
        self.iterator = opened.iterate();
        return false;
    }
};

test "external lake native linked GC bounds scans and deletion outside publication locks and resumes after restart" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    const Probe = struct {
        var root: []const u8 = "";
        var unlinks: usize = 0;
        fn unlink(raw: ?*anyopaque, dir: std.Io.Dir, name: []const u8) std.Io.Dir.DeleteFileError!void {
            const original = std.testing.io;
            var buffer: [std.fs.max_path_bytes]u8 = undefined;
            const path = std.fmt.bufPrint(&buffer, "{s}/.lock", .{root}) catch return error.Unexpected;
            const lock = std.Io.Dir.cwd().createFile(original, path, .{ .truncate = false }) catch return error.Unexpected;
            defer lock.close(original);
            const available = lock.tryLock(original, .exclusive) catch return error.Unexpected;
            if (!available) return error.Unexpected;
            lock.unlock(original);
            if (!std.mem.eql(u8, name, ".lease")) unlinks += 1;
            return original.vtable.dirDeleteFile(raw, dir, name);
        }
    };
    var directory = try @import("antfly_local_sources").common_test_directory.TestDirectory.init("linked-gc-pages");
    defer directory.cleanup();
    const root = try std.fs.path.join(a, &.{ directory.path(), "links" });
    defer a.free(root);
    const expired = try std.fs.path.join(a, &.{ root, "00000000000000000001" });
    defer a.free(expired);
    const nested = try std.fs.path.join(a, &.{ expired, "query", "nested" });
    defer a.free(nested);
    try fs.createDirPathPortable(io, nested);
    for (0..120) |i| {
        const path = try std.fmt.allocPrint(a, "{s}/file-{d}", .{ nested, i });
        defer a.free(path);
        try std.Io.Dir.cwd().writeFile(io, .{ .sub_path = path, .data = "immutable" });
    }
    for (0..200) |i| {
        const path = try std.fmt.allocPrint(a, "{s}/{d:0>20}", .{ root, 100000 + i });
        defer a.free(path);
        try fs.createDirPathPortable(io, path);
    }
    Probe.root = root;
    Probe.unlinks = 0;
    var vtable = io.vtable.*;
    vtable.dirDeleteFile = Probe.unlink;
    const measured: std.Io = .{ .userdata = io.userdata, .vtable = &vtable };
    var collector = (try Collector.init(a, measured, root)).?;
    var open = true;
    defer if (open) collector.deinit();
    // Contention yields instead of waiting on the publisher. Scanning hundreds
    // of unexpired entries must also resume rather than restart its prefix.
    const lock_path = try std.fs.path.join(a, &.{ root, ".lock" });
    defer a.free(lock_path);
    const publisher = try std.Io.Dir.cwd().createFile(io, lock_path, .{ .truncate = false });
    defer publisher.close(io);
    try std.testing.expect(try publisher.tryLock(io, .exclusive));
    var turns: usize = 0;
    while (collector.pending == null) : (turns += 1) {
        const page = try collector.step(60000, 7, .none);
        try std.testing.expect(page.visited <= 7);
        try std.testing.expect(turns < 1000);
    }
    const busy = try collector.step(60000, 7, .none);
    try std.testing.expect(!busy.complete);
    try std.testing.expectEqual(@as(usize, 0), busy.visited);
    publisher.unlock(io);
    while (Probe.unlinks == 0) : (turns += 1) {
        const before = Probe.unlinks;
        const page = try collector.step(60000, 7, .none);
        try std.testing.expect(page.visited <= 7 and Probe.unlinks - before <= 7);
        try std.testing.expect(turns < 1000);
    }
    try std.testing.expect(Probe.unlinks < 120);
    // Simulate process loss mid-tree: discovery starts with durable trash.
    collector.deinit();
    open = false;
    collector = (try Collector.init(a, measured, root)).?;
    open = true;
    const Stop = struct {
        fn check(_: *const anyopaque) !void {
            return error.Canceled;
        }
    };
    var stop: u8 = 0;
    try std.testing.expectError(error.Canceled, collector.step(60000, 7, .{ .ptr = &stop, .check_fn = Stop.check }));
    while (true) : (turns += 1) {
        const before = Probe.unlinks;
        const page = try collector.step(60000, 7, .none);
        try std.testing.expect(page.visited <= 7 and Probe.unlinks - before <= 7);
        try std.testing.expect(turns < 1000);
        if (page.complete) break;
    }
    try std.testing.expectEqual(@as(usize, 120), Probe.unlinks);
    try std.testing.expectError(error.FileNotFound, std.Io.Dir.accessAbsolute(io, expired, .{}));
    const retained = try std.fs.path.join(a, &.{ root, "00000000000000100000" });
    defer a.free(retained);
    try std.Io.Dir.accessAbsolute(io, retained, .{});
}
