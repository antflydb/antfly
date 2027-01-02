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

//! Consensus snapshots and the embedded online-copy paths use the same
//! private staging, recovery and immutable-file retention rules.
const std = @import("std");
const files = @import("antfly_runtime_fs").snapshot_files;
pub const Published = files.Published;
pub const sameVersion = files.sameVersion;
pub const permissions = files.permissions;
pub const create = files.createFile;
pub const stagingSize = files.stagingSize;
pub const canLink = files.canLink;
pub const retain = files.retain;

fn requirePrivate(stat: std.Io.File.Stat) !void {
    if (!canLink(stat)) return error.InvalidSnapshotStagingFile;
    if (comptime @import("builtin").os.tag != .windows) {
        if (stat.nlink != 1) return error.InvalidSnapshotStagingFile;
    }
}

/// Bind a completed private spool to the descriptor that received the bytes.
/// The caller keeps that descriptor open through authentication and replay.
/// Another attempt can have replaced the name during a network round trip.
pub fn pinStaging(io: std.Io, dir: std.Io.Dir, name: []const u8, file: std.Io.File) !Published {
    const selected = Published{ .file = file, .before = try file.stat(io), .path = name };
    try selected.requireCurrent(io, dir);
    try requirePrivate(selected.before);
    return selected;
}

/// APFS can update ctime on unmapping a shared region of a writable
/// descriptor, even with read-only pages. Keep the verified writer open
/// until the reader proves it sees exactly that publication.
pub fn reopenForMapping(io: std.Io, dir: std.Io.Dir, published: Published) !Published {
    try published.requireCurrent(io, dir);
    const reader = try Published.openFile(io, dir, published.path, null, error.SourceFileChanged);
    errdefer reader.file.close(io);
    if (!sameVersion(published.before, reader.before)) return error.SourceFileChanged;
    try reader.requireCurrent(io, dir);
    return reader;
}

/// A rename changes ctime. Rebind the same open descriptor to its new name
/// before opening an installer or publishing recovery evidence. Threaded
/// I/O opens files with delete sharing on Windows. The caller owns the
/// descriptor on both rename and rebind errors.
pub fn moveStaging(io: std.Io, dir: std.Io.Dir, selected: Published, target: std.Io.Dir, name: []const u8, mode: enum { replace, preserve }) !Published {
    try requirePrivate(selected.before);
    try selected.requireCurrent(io, dir);
    switch (mode) {
        .replace => try std.Io.Dir.rename(dir, selected.path, target, name, io),
        .preserve => try std.Io.Dir.renamePreserve(dir, selected.path, target, name, io),
    }
    return rebindStaging(io, selected, target, name);
}

/// Some owners must account for publication as soon as rename succeeds,
/// including when a subsequent check fails.
pub fn rebindStaging(io: std.Io, selected: Published, target: std.Io.Dir, name: []const u8) !Published {
    const moved = try pinStaging(io, target, name, selected.file);
    if (selected.before.size != moved.before.size or !std.meta.eql(selected.before.mtime, moved.before.mtime))
        return error.SourceFileChanged;
    return moved;
}

/// A failed producer still owns its descriptor, but the staging name may
/// already belong to a retry. Run before closing the producer's handle.
pub fn discardStaging(io: std.Io, dir: std.Io.Dir, name: []const u8, file: std.Io.File) void {
    const previous = io.swapCancelProtection(.blocked);
    defer _ = io.swapCancelProtection(previous);
    _ = pinStaging(io, dir, name, file) catch |err| switch (err) {
        error.SourceFileChanged => return,
        else => {
            std.log.warn("snapshot staging cleanup skipped err={s}", .{@errorName(err)});
            return;
        },
    };
    discardFile(io, dir, name);
}

/// Publish recovery cursors and explicitly selected offline control records.
/// Application payloads and managed watermarks stay in their protected stores. Once replacement
/// is attempted, recovery must consult the directory even if the sync fails.
pub fn replaceControl(
    io: std.Io,
    dir: std.Io.Dir,
    path: []const u8,
    bytes: []const u8,
    replacement_attempted: ?*bool,
) !void {
    if (replacement_attempted) |started| std.debug.assert(!started.*);
    var staged = try dir.createFileAtomic(io, path, .{ .permissions = permissions, .replace = true });
    defer {
        const previous = io.swapCancelProtection(.blocked);
        defer _ = io.swapCancelProtection(previous);
        staged.deinit(io);
    }
    try staged.file.writeStreamingAll(io, bytes);
    try staged.file.sync(io);
    if (replacement_attempted) |started| started.* = true;
    try staged.replace(io);
    try @import("antfly_runtime_fs").fs_paths.syncDirectoryHandlePortable(io, staged.dir);
}

/// Only for a name already owned by the caller. Preserve cancellation for
/// the outer operation, but finish rollback even when it was canceled.
pub fn discardFile(io: std.Io, dir: std.Io.Dir, path: []const u8) void {
    const previous = io.swapCancelProtection(.blocked);
    defer _ = io.swapCancelProtection(previous);
    dir.deleteFile(io, path) catch |err| switch (err) {
        error.FileNotFound => {},
        else => std.log.warn("snapshot file cleanup failed err={s}", .{@errorName(err)}),
    };
}

/// Remove an exclusively created scratch directory. Durable generation
/// retirement and orphan sweeps must still check ownership and return errors.
pub fn discardScratch(io: std.Io, path: []const u8) void {
    const previous = io.swapCancelProtection(.blocked);
    defer _ = io.swapCancelProtection(previous);
    std.Io.Dir.cwd().deleteTree(io, path) catch |err|
        std.log.warn("snapshot scratch cleanup failed err={s}", .{@errorName(err)});
}
