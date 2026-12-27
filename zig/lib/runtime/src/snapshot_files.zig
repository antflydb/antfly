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

//! Shared checkpoint and rewrite file ownership. Staging and retained copies
//! must stay private independently of the snapshot format and process umask.
const std = @import("std");
const builtin = @import("builtin");
const Dir = std.Io.Dir;
const File = std.Io.File;

pub const permissions: File.Permissions = .fromMode(0o600);

/// Hard links inherit inode permissions. Older published donors may be
/// readable outside their owner, so preserve them and make a private copy.
pub fn canLink(stat: File.Stat) bool {
    if (stat.kind != .file) return false;
    if (comptime builtin.os.tag == .windows) return true;
    return stat.permissions.toMode() & 0o077 == 0;
}

/// Retrying an interrupted upload can reopen a partial file created by an
/// older binary. Creation permissions do not affect that inode. Check the
/// open handle before writing any more bytes or publishing a resumed file.
pub fn stagingSize(io: std.Io, file: File) !u64 {
    const stat = try file.stat(io);
    if (stat.kind != .file) return error.InvalidSnapshotStagingFile;
    if (comptime builtin.os.tag != .windows) {
        if (stat.nlink != 1) return error.InvalidSnapshotStagingFile;
        if (!canLink(stat)) try file.setPermissions(io, permissions);
    }
    return stat.size;
}

pub fn createFile(io: std.Io, dir: Dir, path: []const u8, mode: enum { exclusive, replace, preserve }) !File {
    // Preserved spools reopen on every accepted chunk. Avoid a failed
    // exclusive-create syscall on the steady-state path.
    if (mode != .exclusive) {
        if (dir.openFile(io, path, .{ .mode = .read_write, .follow_symlinks = false })) |file| {
            errdefer file.close(io);
            _ = try stagingSize(io, file);
            if (mode == .replace) try file.setLength(io, 0);
            return file;
        } else |err| if (err != error.FileNotFound) return err;
    }
    return dir.createFile(io, path, .{ .read = true, .exclusive = true, .permissions = permissions });
}

/// The caller holds the immutable donor cut and authenticates the selected
/// bytes before publication. It also owns the destination directory sync.
pub fn retain(io: std.Io, source: Dir, name: []const u8, target: Dir, destination: []const u8) !void {
    const stat = try source.statFile(io, name, .{ .follow_symlinks = false });
    if (stat.kind != .file) return error.InvalidSnapshotStagingFile;
    if (canLink(stat)) {
        if (Dir.hardLink(source, name, target, destination, io, .{})) |_| {
            return;
        } else |err| switch (err) {
            error.AccessDenied, error.PermissionDenied, error.OperationUnsupported, error.CrossDevice, error.LinkQuotaExceeded => {},
            else => return err,
        }
    }
    try Dir.copyFile(source, name, target, destination, io, .{ .permissions = permissions, .replace = false });
    const copy = try target.openFile(io, destination, .{ .follow_symlinks = false });
    defer copy.close(io);
    try copy.sync(io);
}
