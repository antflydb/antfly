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

const std = @import("std");
const Dir = std.Io.Dir;

pub fn localArtifactStatsEqual(
    lhs: std.Io.File.Stat,
    rhs: std.Io.File.Stat,
) bool {
    return lhs.inode == rhs.inode and
        lhs.size == rhs.size and
        std.meta.eql(lhs.mtime, rhs.mtime) and
        std.meta.eql(lhs.ctime, rhs.ctime);
}

pub fn verifySourcePath(io: std.Io, path: []const u8, initial: std.Io.File.Stat) !void {
    // Backup rotation can replace the name while an open reader still has a
    // complete authenticated old inode. Bind evidence to the selected path.
    const current = Dir.cwd().statFile(io, path, .{}) catch |err| switch (err) {
        error.FileNotFound => return error.SourceFileChanged,
        else => return err,
    };
    if (!localArtifactStatsEqual(initial, current)) return error.SourceFileChanged;
}

// Follow mounted secret projections, but check the selected keyring generation
// again before reporting recovery evidence or publishing a rotated archive.
pub fn keyringStat(io: std.Io, path: []const u8) !std.Io.File.Stat {
    const initial = Dir.cwd().statFile(io, path, .{}) catch return error.Unavailable;
    if (initial.kind != .file) return error.Unavailable;
    return initial;
}

/// Borrowed for the lifetime of an authenticated archive view.
pub const Binding = struct {
    source_path: ?[]const u8,
    keyring_path: []const u8,
    keyring_stat: std.Io.File.Stat,

    pub fn capture(io: std.Io, path: ?[]const u8, keyring: []const u8) !Binding {
        return .{ .source_path = path, .keyring_path = keyring, .keyring_stat = try keyringStat(io, keyring) };
    }

    pub fn check(self: *const Binding, io: std.Io, initial: std.Io.File.Stat) !void {
        if (self.source_path) |path| try verifySourcePath(io, path, initial);
        try verifySourcePath(io, self.keyring_path, self.keyring_stat);
    }
};
