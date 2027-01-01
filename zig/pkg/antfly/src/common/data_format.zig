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
const record_reader = @import("antfly-json").records;
const fs_paths = @import("antfly_runtime_fs").fs_paths;

pub const marker_file_name = "ANTFLY_FORMAT";
pub const current_storage_format: u32 = 2;

const marker_contents =
    \\{
    \\  "product": "antfly",
    \\  "engine": "zig",
    \\  "storage_format": 2,
    \\  "min_reader_storage_format": 2,
    \\  "migration": "The v0.4 server accepts existing v0.3.x data directories. To roll back, restore a backup taken before upgrading."
    \\}
    \\
;

const FormatMarker = struct {
    product: []const u8,
    engine: []const u8,
    storage_format: u32,
    min_reader_storage_format: u32 = 1,
};

var marker_tmp_counter = std.atomic.Value(u64).init(0);

pub const Error = error{
    IncompatibleAntflyDataDir,
    UnsupportedAntflyDataFormat,
    InvalidAntflyFormatMarker,
};

pub fn ensureCompatible(alloc: std.mem.Allocator, io: std.Io, data_dir: []const u8) !void {
    const marker_path = try std.fs.path.join(alloc, &.{ data_dir, marker_file_name });
    defer alloc.free(marker_path);

    if (pathExists(io, marker_path)) {
        _ = try validateMarker(alloc, io, marker_path);
        return;
    }

    if (try looksLikeLegacyGoDataDir(alloc, io, data_dir)) {
        printLegacyGoDataDirError(data_dir);
        return Error.IncompatibleAntflyDataDir;
    }

    try fs_paths.createDirPathPortable(io, data_dir);
    try writeMarkerAtomically(alloc, io, marker_path);
}

fn validateMarker(alloc: std.mem.Allocator, io: std.Io, marker_path: []const u8) !u32 {
    const raw = std.Io.Dir.cwd().readFileAlloc(io, marker_path, alloc, .limited(16 * 1024)) catch |err| {
        std.debug.print("failed to read Antfly data-dir format marker {s}: {}\n", .{ marker_path, err });
        return err;
    };
    defer alloc.free(raw);

    const parsed = record_reader.parseFromSlice(FormatMarker, alloc, raw, .{ .ignore_unknown_fields = true }) catch |err| {
        std.debug.print(
            \\invalid Antfly data-dir format marker: {s}
            \\
            \\The marker could not be parsed. Refusing to start so the data directory is not modified.
            \\
        , .{marker_path});
        return switch (err) {
            error.OutOfMemory => error.OutOfMemory,
            else => Error.InvalidAntflyFormatMarker,
        };
    };
    defer parsed.deinit();
    const marker = parsed.value;

    if (!std.mem.eql(u8, marker.product, "antfly") or !std.mem.eql(u8, marker.engine, "zig")) {
        std.debug.print(
            \\incompatible Antfly data directory marker: {s}
            \\
            \\Expected product "antfly" and engine "zig"; found product "{s}" and engine "{s}".
            \\Use a fresh --data-dir, or migrate by taking a portable backup with the previous runtime and restoring into a fresh Zig data directory.
            \\
        , .{ marker_path, marker.product, marker.engine });
        return Error.IncompatibleAntflyDataDir;
    }

    if (marker.storage_format == 0 or marker.min_reader_storage_format == 0) return Error.InvalidAntflyFormatMarker;

    if (marker.storage_format < current_storage_format) {
        std.debug.print("unsupported Antfly data directory format {d} at {s}. Upgrade this directory with a v0.3.x server before starting v0.4.\n", .{ marker.storage_format, marker_path });
        return Error.UnsupportedAntflyDataFormat;
    }
    if (marker.storage_format > current_storage_format or marker.min_reader_storage_format > current_storage_format) {
        std.debug.print(
            \\unsupported Antfly data directory format: {s}
            \\
            \\This binary supports Zig storage format {d}; the data directory requires format {d}.
            \\Use a newer Antfly binary, or restore a compatible portable backup into a fresh data directory.
            \\
        , .{ marker_path, current_storage_format, marker.storage_format });
        return Error.UnsupportedAntflyDataFormat;
    }
    return marker.storage_format;
}

fn looksLikeLegacyGoDataDir(alloc: std.mem.Allocator, io: std.Io, data_dir: []const u8) !bool {
    const store_path = try std.fs.path.join(alloc, &.{ data_dir, "store" });
    defer alloc.free(store_path);
    if (pathExists(io, store_path)) return true;

    const metadata_path = try std.fs.path.join(alloc, &.{ data_dir, "metadata" });
    defer alloc.free(metadata_path);
    return try metadataLooksLikeGoRuntime(alloc, io, metadata_path);
}

fn metadataLooksLikeGoRuntime(alloc: std.mem.Allocator, io: std.Io, metadata_path: []const u8) !bool {
    var metadata_dir = std.Io.Dir.cwd().openDir(io, metadata_path, .{ .iterate = true }) catch |err| switch (err) {
        error.FileNotFound, error.NotDir => return false,
        else => return err,
    };
    defer metadata_dir.close(io);

    var iter = metadata_dir.iterateAssumeFirstIteration();
    while (try iter.next(io)) |entry| {
        if (entry.kind != .directory) continue;
        inline for (.{ "storage", "log", "snap" }) |child| {
            const child_path = try std.fs.path.join(alloc, &.{ metadata_path, entry.name, child });
            defer alloc.free(child_path);
            if (pathExists(io, child_path)) return true;
        }
    }
    return false;
}

fn writeMarkerAtomically(alloc: std.mem.Allocator, io: std.Io, marker_path: []const u8) !void {
    const pid = std.posix.system.getpid();
    const counter = marker_tmp_counter.fetchAdd(1, .monotonic);
    const tmp_path = try std.fmt.allocPrint(alloc, "{s}.{d}.{d}.tmp", .{ marker_path, pid, counter });
    defer alloc.free(tmp_path);

    {
        var file = try fs_paths.createFilePortable(io, tmp_path, .{ .truncate = true });
        defer file.close(io);
        var buf: [1024]u8 = undefined;
        var writer = file.writer(io, &buf);
        try writer.interface.writeAll(marker_contents);
        try writer.end();
        try file.sync(io);
    }

    std.Io.Dir.rename(std.Io.Dir.cwd(), tmp_path, std.Io.Dir.cwd(), marker_path, io) catch |err| {
        std.Io.Dir.cwd().deleteFile(io, tmp_path) catch {};
        return err;
    };
    try fs_paths.syncDirPortable(io, std.fs.path.dirname(marker_path) orelse ".");
}

fn pathExists(io: std.Io, path: []const u8) bool {
    std.Io.Dir.cwd().access(io, path, .{}) catch return false;
    return true;
}

fn printLegacyGoDataDirError(data_dir: []const u8) void {
    std.debug.print(
        \\incompatible Antfly data directory: found legacy Go runtime data at {s}
        \\
        \\This Antfly binary uses the Zig storage engine and cannot open Go runtime data in place.
        \\No files were modified.
        \\
        \\To migrate:
        \\  1. Run the previous Go/omni Antfly binary against this data directory.
        \\  2. Create a portable backup with `antfly backup`.
        \\  3. Start this Zig Antfly binary with an empty --data-dir.
        \\  4. Restore the backup with `antfly restore`.
        \\
    , .{data_dir});
}

test "ensureCompatible writes marker for new data dir" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const alloc = std.testing.allocator;
    const data_dir = try std.fmt.allocPrint(alloc, ".zig-cache/tmp/{s}/data", .{tmp.sub_path});
    defer alloc.free(data_dir);

    var io_impl = std.Io.Threaded.init(alloc, .{});
    defer io_impl.deinit();
    try ensureCompatible(alloc, io_impl.io(), data_dir);

    const marker_path = try std.fs.path.join(alloc, &.{ data_dir, marker_file_name });
    defer alloc.free(marker_path);
    try std.testing.expect(pathExists(io_impl.io(), marker_path));
}

test "ensureCompatible rejects legacy Go store dir" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const alloc = std.testing.allocator;
    const data_dir = try std.fmt.allocPrint(alloc, ".zig-cache/tmp/{s}/data", .{tmp.sub_path});
    defer alloc.free(data_dir);
    const store_dir = try std.fs.path.join(alloc, &.{ data_dir, "store", "1", "2", "storage" });
    defer alloc.free(store_dir);

    var io_impl = std.Io.Threaded.init(alloc, .{});
    defer io_impl.deinit();
    try fs_paths.createDirPathPortable(io_impl.io(), store_dir);

    try std.testing.expectError(Error.IncompatibleAntflyDataDir, ensureCompatible(alloc, io_impl.io(), data_dir));
}

test "ensureCompatible accepts existing marker" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const alloc = std.testing.allocator;
    const data_dir = try std.fmt.allocPrint(alloc, ".zig-cache/tmp/{s}/data", .{tmp.sub_path});
    defer alloc.free(data_dir);

    var io_impl = std.Io.Threaded.init(alloc, .{});
    defer io_impl.deinit();
    try ensureCompatible(alloc, io_impl.io(), data_dir);
    try ensureCompatible(alloc, io_impl.io(), data_dir);
}

test "ensureCompatible tolerates concurrent marker creation" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const alloc = std.testing.allocator;
    const data_dir = try std.fmt.allocPrint(alloc, ".zig-cache/tmp/{s}/data", .{tmp.sub_path});
    defer alloc.free(data_dir);

    const Worker = struct {
        data_dir: []const u8,
        io: std.Io,
        result: ?anyerror = null,

        fn run(self: *@This()) void {
            ensureCompatible(std.heap.smp_allocator, self.io, self.data_dir) catch |err| {
                self.result = err;
            };
        }
    };

    var io_impl = std.Io.Threaded.init(alloc, .{});
    defer io_impl.deinit();
    var workers: [8]Worker = undefined;
    var threads: [8]std.Io.Future(void) = undefined;
    var started_tasks: usize = 0;
    defer {
        for (threads[0..started_tasks]) |*task| task.await(std.testing.io);
    }
    for (&workers, &threads) |*worker, *thread| {
        worker.* = .{ .data_dir = data_dir, .io = io_impl.io() };
        thread.* = try std.testing.io.concurrent(Worker.run, .{worker});
        started_tasks += 1;
    }
    for (&threads) |*thread| thread.await(std.testing.io);
    for (&workers) |worker| {
        if (worker.result) |err| return err;
    }

    const marker_path = try std.fs.path.join(alloc, &.{ data_dir, marker_file_name });
    defer alloc.free(marker_path);
    try std.testing.expect(pathExists(io_impl.io(), marker_path));
}

test "ensureCompatible rejects newer storage format" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const alloc = std.testing.allocator;
    const data_dir = try std.fmt.allocPrint(alloc, ".zig-cache/tmp/{s}/data", .{tmp.sub_path});
    defer alloc.free(data_dir);
    const marker_path = try std.fs.path.join(alloc, &.{ data_dir, marker_file_name });
    defer alloc.free(marker_path);

    var io_impl = std.Io.Threaded.init(alloc, .{});
    defer io_impl.deinit();
    try fs_paths.createDirPathPortable(io_impl.io(), data_dir);
    {
        var file = try fs_paths.createFilePortable(io_impl.io(), marker_path, .{ .truncate = true });
        defer file.close(io_impl.io());
        var buf: [256]u8 = undefined;
        var writer = file.writer(io_impl.io(), &buf);
        try writer.interface.writeAll(
            \\{"product":"antfly","engine":"zig","storage_format":99,"min_reader_storage_format":99}
        );
        try writer.end();
    }

    try std.testing.expectError(Error.UnsupportedAntflyDataFormat, ensureCompatible(alloc, io_impl.io(), data_dir));
}

test "ensureCompatible preserves v03 markers and rejects v02 and future markers before writing" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const alloc = std.testing.allocator;
    const data_dir = try std.fmt.allocPrint(alloc, ".zig-cache/tmp/{s}/data", .{tmp.sub_path});
    defer alloc.free(data_dir);
    const marker_path = try std.fs.path.join(alloc, &.{ data_dir, marker_file_name });
    defer alloc.free(marker_path);
    const io = std.testing.io;
    try fs_paths.createDirPathPortable(io, data_dir);
    const released = "{\"product\":\"antfly\",\"engine\":\"zig\",\"storage_format\":1,\"min_reader_storage_format\":1}";
    try std.Io.Dir.cwd().writeFile(io, .{ .sub_path = marker_path, .data = released });
    try std.testing.expectError(Error.UnsupportedAntflyDataFormat, ensureCompatible(alloc, io, data_dir));
    const unchanged = try std.Io.Dir.cwd().readFileAlloc(io, marker_path, alloc, .limited(16384));
    defer alloc.free(unchanged);
    try std.testing.expectEqualStrings(released, unchanged);
    const v03 = "{\"product\":\"antfly\",\"engine\":\"zig\",\"storage_format\":2,\"min_reader_storage_format\":2}";
    try std.Io.Dir.cwd().writeFile(io, .{ .sub_path = marker_path, .data = v03 });
    try ensureCompatible(alloc, io, data_dir);
    const after = try std.Io.Dir.cwd().readFileAlloc(io, marker_path, alloc, .limited(16384));
    defer alloc.free(after);
    try std.testing.expectEqualStrings(v03, after);
    const future = "{\"product\":\"antfly\",\"engine\":\"zig\",\"storage_format\":99,\"min_reader_storage_format\":99}";
    try std.Io.Dir.cwd().writeFile(io, .{ .sub_path = marker_path, .data = future });
    try std.testing.expectError(Error.UnsupportedAntflyDataFormat, ensureCompatible(alloc, io, data_dir));
    const rejected = try std.Io.Dir.cwd().readFileAlloc(io, marker_path, alloc, .limited(16384));
    defer alloc.free(rejected);
    try std.testing.expectEqualStrings(future, rejected);
}
