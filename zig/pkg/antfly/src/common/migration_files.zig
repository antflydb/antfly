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
const fs = @import("antfly_runtime_fs").fs_paths;

const snapshot_files = @import("../storage/snapshot_files.zig");

/// These are stopped-server control records. Protected catalog mutations
/// belong to the mounted native store and never use the JSON fallback.
pub const Control = union(enum) {
    released_catalog: []const u8,
    vector_maintenance: []const u8,
};

pub fn writeAtomic(io: std.Io, path: []const u8, control: Control) !void {
    const bytes = switch (control) {
        .released_catalog, .vector_maintenance => |encoded| encoded,
    };
    var parent = try std.Io.Dir.cwd().openDir(io, std.fs.path.dirname(path) orelse ".", .{});
    defer parent.close(io);
    try snapshot_files.replaceControl(io, parent, std.fs.path.basename(path), bytes, null);
}

/// Shared by standalone metadata and stopped-server tooling. Lock a stable
/// sibling inode because atomic catalog publication replaces the catalog file.
pub fn lockCatalog(alloc: std.mem.Allocator, io: std.Io, path: []const u8) !std.Io.File {
    const lock_path = try std.fmt.allocPrint(alloc, "{s}.operator-lock", .{path});
    defer alloc.free(lock_path);
    if (std.fs.path.dirname(lock_path)) |parent| try fs.createDirPathPortable(io, parent);
    return std.Io.Dir.cwd().createFile(io, lock_path, .{
        .read = true,
        .truncate = false,
        .permissions = snapshot_files.permissions,
        .lock = .exclusive,
        .lock_nonblocking = true,
    }) catch |err| switch (err) {
        error.WouldBlock => error.VectorMigrationCatalogInUse,
        else => err,
    };
}

// The released stopped-server operator only understands JSON catalogs. New
// standalone instances migrate authority into this sibling durable store;
// changing their obsolete JSON file would leave native and catalog ownership
// inconsistent. Reject before admitting a job or touching its source root.
pub fn requireJsonCatalogAuthority(alloc: std.mem.Allocator, io: std.Io, catalog_path: []const u8) !void {
    const authority_path = try std.fs.path.join(alloc, &.{ std.fs.path.dirname(catalog_path) orelse ".", "local-state" });
    defer alloc.free(authority_path);
    std.Io.Dir.cwd().access(io, authority_path, .{}) catch |err| switch (err) {
        error.FileNotFound => return,
        else => return err,
    };
    return error.VectorMigrationAuthoritativeCatalogUnsupported;
}

test "source vector migration publishes private control records without reusing a stale stage" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try tmp.dir.realPathFileAlloc(io, ".", a);
    defer a.free(path);
    const name = "catalog.json";
    const target = try std.fs.path.join(a, &.{ path, name });
    defer a.free(target);
    try tmp.dir.writeFile(io, .{ .sub_path = name ++ ".migration-tmp", .data = "unrelated" });
    try writeAtomic(io, target, .{ .released_catalog = "{\"epoch\":1}" });
    const held = try tmp.dir.openFile(io, name, .{});
    defer held.close(io);
    try writeAtomic(io, target, .{ .released_catalog = "{\"epoch\":2}" });
    var bytes: [64]u8 = undefined;
    const first = try held.readPositionalAll(io, &bytes, 0);
    try std.testing.expectEqualStrings("{\"epoch\":1}", bytes[0..first]);
    try std.testing.expectEqualStrings("{\"epoch\":2}", try tmp.dir.readFile(io, name, &bytes));
    try std.testing.expectEqualStrings("unrelated", try tmp.dir.readFile(io, name ++ ".migration-tmp", &bytes));
    if (@import("builtin").os.tag != .windows) {
        const stat = try tmp.dir.statFile(io, name, .{});
        try std.testing.expect(stat.permissions.toMode() & 0o077 == 0);
    }
}

test "offline migration rejects authoritative metadata before changing legacy catalog" {
    const alloc = std.testing.allocator;
    const io = std.Options.debug_io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const catalog_path = try std.fmt.allocPrint(alloc, ".zig-cache/tmp/{s}/catalog.json", .{tmp.sub_path});
    defer alloc.free(catalog_path);
    const original = "{\"epoch\":7,\"tables\":[],\"ranges\":[]}";
    try tmp.dir.writeFile(io, .{ .sub_path = "catalog.json", .data = original });
    try requireJsonCatalogAuthority(alloc, io, catalog_path);
    try tmp.dir.createDir(io, "local-state", .default_dir);
    try std.testing.expectError(error.VectorMigrationAuthoritativeCatalogUnsupported, requireJsonCatalogAuthority(alloc, io, catalog_path));
    const unchanged = try tmp.dir.readFileAlloc(io, "catalog.json", alloc, .limited(1024));
    defer alloc.free(unchanged);
    try std.testing.expectEqualStrings(original, unchanged);
}
