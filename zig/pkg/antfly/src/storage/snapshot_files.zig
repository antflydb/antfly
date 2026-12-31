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
