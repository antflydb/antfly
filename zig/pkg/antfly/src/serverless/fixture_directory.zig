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

//! Plaintext serverless stores are fixtures. Runtime storage goes through
//! the configured object provider and its storage policy.
const std = @import("std");
const fs_paths = @import("antfly_runtime_fs").fs_paths;
const Allocator = std.mem.Allocator;
const Directory = @This();

path: []u8,

pub fn forTest(alloc: Allocator, root: []const u8) !Directory {
    if (!@import("builtin").is_test) @compileError("use the configured object provider for runtime storage");
    var threaded = std.Io.Threaded.init(std.heap.page_allocator, .{});
    defer threaded.deinit();
    return create(alloc, threaded.io(), root);
}

/// The publication benchmark measures the plaintext filesystem baseline.
/// Its only roots are fixed children of its own disposable scratch tree.
pub fn forPublicationBenchmark(alloc: Allocator, io: std.Io, tmp: *const std.testing.TmpDir, kind: enum { manifests, wal }) !Directory {
    const root = try std.fmt.allocPrint(alloc, ".zig-cache/tmp/{s}/publication/{s}", .{ tmp.sub_path, @tagName(kind) });
    defer alloc.free(root);
    return create(alloc, io, root);
}

fn create(alloc: Allocator, io: std.Io, root: []const u8) !Directory {
    try fs_paths.createDirPathPortable(io, root);
    return .{ .path = try alloc.dupe(u8, root) };
}

pub fn clone(self: Directory, alloc: Allocator) !Directory {
    return .{ .path = try alloc.dupe(u8, self.path) };
}

pub fn deinit(self: Directory, alloc: Allocator) void {
    alloc.free(self.path);
}
