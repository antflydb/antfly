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

//! Standalone startup and the offline target collector use the same immutable
//! activation record as a cross-process lease. A live runtime can have readers
//! on the paired generation long after ACTIVE.json selects another generation.
const std = @import("std");
const validation = @import("validation.zig");

pub const generation_receipt_name = ".antfly-ha-active-generation.json";

pub fn retain(alloc: std.mem.Allocator, io: std.Io, target: []const u8, generation: []const u8) !std.Io.File {
    if (!validation.isAbsoluteNormalizedPath(target)) return error.InvalidActivationTarget;
    if (!validation.isIdentifier(generation)) return error.InvalidSeedGeneration;
    const raw = try std.fs.path.join(alloc, &.{ target, "generations", generation });
    defer alloc.free(raw);
    return lock(io, raw, false);
}

pub fn tryReclaim(io: std.Io, raw: []const u8) !?std.Io.File {
    return lock(io, raw, true) catch |err| switch (err) {
        error.WouldBlock => null,
        else => return err,
    };
}

fn lock(io: std.Io, raw: []const u8, exclusive: bool) !std.Io.File {
    const dir = try std.Io.Dir.cwd().openDir(io, raw, .{ .follow_symlinks = false });
    defer dir.close(io);
    const file = try dir.openFile(io, generation_receipt_name, .{
        .allow_directory = false,
        .follow_symlinks = false,
        .lock = if (exclusive) .exclusive else .shared,
        .lock_nonblocking = true,
    });
    errdefer file.close(io);
    const held = try file.stat(io);
    const named = try dir.statFile(io, generation_receipt_name, .{ .follow_symlinks = false });
    if (held.kind != .file or named.kind != .file or held.inode != named.inode or held.nlink != 1)
        return error.ActiveGenerationConflict;
    return file;
}
