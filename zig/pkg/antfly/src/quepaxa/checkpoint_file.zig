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

//! Checkpoint paths are private to the replica. Inspect the entry before
//! opening it so a FIFO cannot block recovery, even for a read-only file.
const std = @import("std");

pub const Kind = enum {
    cursor,
    result,

    fn invalid(self: Kind) error{ InvalidApplicationCheckpoint, InvalidApplicationResult } {
        return switch (self) {
            .cursor => error.InvalidApplicationCheckpoint,
            .result => error.InvalidApplicationResult,
        };
    }

    pub fn exists(self: Kind, io: std.Io, dir: std.Io.Dir, path: []const u8) !bool {
        const stat = dir.statFile(io, path, .{ .follow_symlinks = false }) catch |err| switch (err) {
            error.FileNotFound => return false,
            else => return err,
        };
        if (stat.kind != .file) return self.invalid();
        return true;
    }

    pub fn open(self: Kind, io: std.Io, dir: std.Io.Dir, path: []const u8, mode: std.Io.Dir.OpenFileOptions.Mode) !std.Io.File {
        if (!try self.exists(io, dir, path)) return error.FileNotFound;
        return dir.openFile(io, path, .{ .mode = mode, .follow_symlinks = false, .allow_directory = false }) catch |err| switch (err) {
            error.IsDir, error.SymLinkLoop => self.invalid(),
            else => err,
        };
    }
};
