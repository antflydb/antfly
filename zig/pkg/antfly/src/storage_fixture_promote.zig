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
const fixture_format = @import("storage_sim_fixture");

const DestinationSpec = struct {
    root_dir: []const u8,
    category: []const u8,
};

pub fn main(init: std.process.Init) !void {
    const alloc = init.gpa;
    var args = try std.process.Args.Iterator.initAllocator(init.minimal.args, alloc);
    defer args.deinit();

    _ = args.next() orelse return error.InvalidArguments;

    var force = false;
    var use_latest = false;
    var override_stem: ?[]const u8 = null;
    var source_path_arg: ?[]const u8 = null;
    while (args.next()) |arg| {
        if (std.mem.eql(u8, arg, "--force")) {
            force = true;
            continue;
        }
        if (std.mem.eql(u8, arg, "--latest")) {
            use_latest = true;
            continue;
        }
        if (use_latest) {
            if (override_stem != null) {
                printUsage();
                return error.InvalidArguments;
            }
            override_stem = arg;
            continue;
        }
        if (source_path_arg == null) {
            source_path_arg = arg;
            continue;
        }
        if (override_stem != null) {
            printUsage();
            return error.InvalidArguments;
        }
        override_stem = arg;
    }

    const source_path = blk: {
        if (use_latest) {
            if (source_path_arg != null) {
                printUsage();
                return error.InvalidArguments;
            }
            const dir = try std.Io.Dir.openDirAbsolute(init.io, "/tmp", .{ .iterate = true });
            defer dir.close(init.io);
            const name = try latestFixtureName(alloc, init.io, dir);
            defer alloc.free(name);
            break :blk try std.fs.path.join(alloc, &.{ "/tmp", name });
        }
        break :blk try alloc.dupe(u8, source_path_arg orelse {
            printUsage();
            return error.InvalidArguments;
        });
    };
    defer alloc.free(source_path);

    const raw = try std.Io.Dir.cwd().readFileAlloc(init.io, source_path, alloc, .limited(64 * 1024));
    defer alloc.free(raw);

    var fixture = try fixture_format.parse(alloc, raw);
    defer fixture.deinit(alloc);

    const mode = fixture.mode orelse return error.InvalidFixture;
    const destination = try destinationSpec(mode);
    const stem = override_stem orelse fixture.case_label orelse fixture.label orelse return error.InvalidFixture;
    const normalized_stem = try fixture_format.normalizeStem(alloc, stem);
    defer alloc.free(normalized_stem);

    const dest_dir = try std.fmt.allocPrint(alloc, "{s}/{s}", .{ destination.root_dir, destination.category });
    defer alloc.free(dest_dir);
    try std.Io.Dir.cwd().createDirPath(init.io, dest_dir);

    const dest_rel_path = try std.fmt.allocPrint(alloc, "{s}/{s}.fixture", .{ dest_dir, normalized_stem });
    defer alloc.free(dest_rel_path);

    const normalized = try fixture_format.render(alloc, &fixture);
    defer alloc.free(normalized);

    const cwd = std.Io.Dir.cwd();
    const existing = cwd.readFileAlloc(init.io, dest_rel_path, alloc, .limited(64 * 1024)) catch |err| switch (err) {
        error.FileNotFound => null,
        else => return err,
    };
    defer if (existing) |bytes| alloc.free(bytes);

    if (existing) |bytes| {
        if (std.mem.eql(u8, bytes, normalized)) {
            std.debug.print("fixture already up to date: {s}\n", .{dest_rel_path});
            return;
        }
        if (!force) {
            std.debug.print("destination exists and differs: {s}\nuse --force to overwrite\n", .{dest_rel_path});
            return error.PathAlreadyExists;
        }
    }

    try fixture_format.writeArtifact(init.io, cwd, dest_rel_path, normalized, force);
    std.debug.print("promoted {s} -> {s}\n", .{ source_path, dest_rel_path });
}

fn destinationSpec(mode: []const u8) !DestinationSpec {
    if (std.mem.eql(u8, mode, "wal")) {
        return .{
            .root_dir = "pkg/antfly-embedded/src/storage/wal_sim_fixtures",
            .category = "replay",
        };
    }
    if (std.mem.eql(u8, mode, "wal_crash")) {
        return .{
            .root_dir = "pkg/antfly-embedded/src/storage/wal_sim_fixtures",
            .category = "crash",
        };
    }
    if (std.mem.eql(u8, mode, "persistent")) {
        return .{
            .root_dir = "pkg/antfly-embedded/src/storage/persistent_sim_fixtures",
            .category = "replay",
        };
    }
    if (std.mem.eql(u8, mode, "persistent_crash")) {
        return .{
            .root_dir = "pkg/antfly-embedded/src/storage/persistent_sim_fixtures",
            .category = "crash",
        };
    }
    if (std.mem.eql(u8, mode, "index_manager")) {
        return .{
            .root_dir = "pkg/antfly-embedded/src/storage/db/catalog/index_manager_sim_fixtures",
            .category = "replay",
        };
    }
    if (std.mem.eql(u8, mode, "index_manager_crash")) {
        return .{
            .root_dir = "pkg/antfly-embedded/src/storage/db/catalog/index_manager_sim_fixtures",
            .category = "crash",
        };
    }
    if (std.mem.eql(u8, mode, "db_split")) {
        return .{
            .root_dir = "pkg/antfly-embedded/src/storage/db/db_sim_fixtures",
            .category = "replay",
        };
    }
    return error.InvalidFixture;
}

fn latestFixtureName(allocator: std.mem.Allocator, io: std.Io, dir: std.Io.Dir) ![]u8 {
    var it = dir.iterate();
    var best_name: ?[]u8 = null;
    var best_mtime: i96 = 0;
    errdefer if (best_name) |name| allocator.free(name);

    while (try it.next(io)) |entry| {
        if (entry.kind != .file or !isReplayFixtureName(entry.name)) continue;
        const stat = dir.statFile(io, entry.name, .{ .follow_symlinks = false }) catch |err| switch (err) {
            error.FileNotFound => continue,
            else => return err,
        };
        if (stat.kind != .file) continue;
        const mtime = stat.mtime.toNanoseconds();
        if (best_name) |name| {
            if (mtime < best_mtime or (mtime == best_mtime and std.mem.order(u8, entry.name, name) != .gt)) continue;
        }
        const next = try allocator.dupe(u8, entry.name);
        if (best_name) |name| allocator.free(name);
        best_name = next;
        best_mtime = mtime;
    }

    return best_name orelse error.FileNotFound;
}

fn isReplayFixtureName(path: []const u8) bool {
    const prefixes = [_][]const u8{
        "antfly-wal-replay-",
        "antfly-persistent-replay-",
        "antfly-index-manager-replay-",
        "antfly-db-split-replay-",
    };

    for (prefixes) |prefix| {
        if (!std.mem.startsWith(u8, path, prefix)) continue;
        if (!std.mem.endsWith(u8, path, ".fixture")) return false;

        const trimmed = path[prefix.len .. path.len - ".fixture".len];
        var parts = std.mem.splitScalar(u8, trimmed, '-');
        const run = parts.next() orelse return false;
        _ = std.fmt.parseUnsigned(u64, parts.next() orelse return false, 10) catch return false;
        return run.len != 0 and parts.rest().len != 0;
    }

    return false;
}

fn printUsage() void {
    std.debug.print(
        "usage: storage_fixture_promote <source_fixture> [dest_stem] [--force]\n" ++
            "       storage_fixture_promote --latest [dest_stem] [--force]\n",
        .{},
    );
}

test "latest replay uses modification time across runs" {
    var tmp = std.testing.tmpDir(.{ .iterate = true });
    defer tmp.cleanup();
    const io = std.testing.io;
    const older = "antfly-wal-replay-40000-99-old.fixture";
    const newer = "antfly-persistent-replay-0123abcd-0-new.fixture";
    for ([_][]const u8{ older, newer, "unrelated.fixture" }, 1..) |name, tick| {
        try tmp.dir.writeFile(io, .{ .sub_path = name, .data = "" });
        try tmp.dir.setTimestamps(io, name, .{ .modify_timestamp = .{ .new = .fromNanoseconds(@as(i96, @intCast(tick)) * std.time.ns_per_s) } });
    }
    const name = try latestFixtureName(std.testing.allocator, io, tmp.dir);
    defer std.testing.allocator.free(name);
    try std.testing.expectEqualStrings(newer, name);
}

/// Server fixtures retain this compilation root's source and type identity.
pub const local_test_sources = if (@import("builtin").is_test) @import("local_test_sources.zig") else struct {};
