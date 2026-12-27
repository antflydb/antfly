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

//! HA seeds contain raw catalog and user state. Keep every staging file
//! private from creation, including copies of older, less restrictive files.
//! The staging and publication roots still require encrypted volumes.
const std = @import("std");
const fs_paths = @import("antfly_runtime_fs").fs_paths;

pub const permissions: std.Io.File.Permissions = .fromMode(0o600);

pub fn atomic(io: std.Io, path: []const u8, comptime mode: enum { create, replace }) !std.Io.File.Atomic {
    return std.Io.Dir.cwd().createFileAtomic(io, path, .{
        .permissions = permissions,
        .replace = mode == .replace,
    });
}

pub fn copy(io: std.Io, source: []const u8, destination: []const u8) !void {
    try std.Io.Dir.copyFile(std.Io.Dir.cwd(), source, std.Io.Dir.cwd(), destination, io, .{
        .permissions = permissions,
        .make_path = true,
        .replace = false,
    });
    try fs_paths.syncFileAndParentPortable(io, destination);
}
