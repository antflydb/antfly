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

//! Bounded provider transfers and private file publication.

const std = @import("std");
const parallel = @import("parallel.zig");
const types = @import("types.zig");

const cancellable_file_read_chunk_bytes: usize = 1024 * 1024;
const failed_upload_cleanup_timeout_ns: i96 = 2 * std.time.ns_per_s;

const private_permissions: std.Io.File.Permissions = .fromMode(0o600);

/// Downloads may contain decoded data. Hold the directory and the private
/// temporary file until all workers and integrity checks have completed.
pub fn stageDownload(io: std.Io, path: []const u8, cancellation: ?types.CancellationToken) !std.Io.File.Atomic {
    if (cancellation) |token| try token.check();
    return std.Io.Dir.cwd().createFileAtomic(io, path, .{
        .permissions = private_permissions,
        .make_path = true,
        .replace = true,
    });
}

pub fn publishDownload(file: *std.Io.File.Atomic, io: std.Io, cancellation: ?types.CancellationToken) !void {
    if (cancellation) |token| try token.check();
    try file.replace(io);
}

/// Filesystem provider uploads use a named staging area so another process
/// can reclaim abandoned uploads while respecting the writer's file lock.
pub fn createUploadStage(io: std.Io, path: []const u8) !std.Io.File {
    return std.Io.Dir.cwd().createFile(io, path, .{
        .exclusive = true,
        .permissions = private_permissions,
    });
}

/// Buffer memory one transfer may hold, unless a single part needs more. A
/// directory transfer shares it among all of its files.
pub const memory_budget: u64 = 64 * 1024 * 1024;
/// Smallest part of a multi-part upload. Smaller files are sent as one request.
pub const upload_part_bytes: u64 = 16 * 1024 * 1024;
/// Largest range of a file download.
pub const download_part_bytes: u64 = 8 * 1024 * 1024;

/// Buffer memory that uploading a file of this size holds at most.
pub fn uploadMemory(size: u64) u64 {
    return fileMemory(size, upload_part_bytes);
}

/// Buffer memory that downloading a file of this size holds at most.
pub fn downloadMemory(size: u64) u64 {
    return fileMemory(size, download_part_bytes);
}

fn fileMemory(size: u64, part_bytes: u64) u64 {
    if (size <= part_bytes) return size;
    if (size >= memory_budget) return memory_budget;
    return std.mem.alignForward(u64, size, part_bytes);
}

test "publication cancellation discards a completed download without replacing the destination" {
    const alloc = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{ .iterate = true });
    defer tmp.cleanup();
    const dest = try std.fmt.allocPrint(alloc, ".zig-cache/tmp/{s}/current", .{tmp.sub_path});
    defer alloc.free(dest);
    try tmp.dir.writeFile(io, .{ .sub_path = "current", .data = "previous" });
    var stop: std.atomic.Value(bool) = .init(false);
    const token = types.CancellationToken.fromAtomic(&stop);
    {
        var staged = try stageDownload(io, dest, token);
        defer staged.deinit(io);
        try staged.file.writePositionalAll(io, "latest", 0);
        stop.store(true, .release);
        try std.testing.expectError(error.Canceled, publishDownload(&staged, io, token));
    }
    var buf: [16]u8 = undefined;
    try std.testing.expectEqualStrings("previous", try tmp.dir.readFile(io, "current", &buf));
    var iter = tmp.dir.iterate();
    try std.testing.expectEqualStrings("current", (try iter.next(io)).?.name);
    try std.testing.expect(try iter.next(io) == null);
}

test "file memory counts whole parts within the budget" {
    const mib = 1024 * 1024;
    try std.testing.expectEqual(@as(u64, 5), uploadMemory(5));
    try std.testing.expectEqual(@as(u64, 32 * mib), uploadMemory(17 * mib));
    try std.testing.expectEqual(@as(u64, 24 * mib), downloadMemory(17 * mib));
    try std.testing.expectEqual(memory_budget, uploadMemory(std.math.maxInt(u64)));
}

/// How many parts of this size one upload may hold in memory at a time.
pub fn partWorkers(part_bytes: u64) usize {
    return @intCast(std.math.clamp(memory_budget / part_bytes, 1, parallel.max_workers));
}

test "part concurrency keeps upload buffers within budget" {
    const mib = 1024 * 1024;
    try std.testing.expectEqual(@as(usize, 4), partWorkers(16 * mib));
    try std.testing.expectEqual(@as(usize, 2), partWorkers(32 * mib));
    try std.testing.expectEqual(@as(usize, 1), partWorkers(512 * mib));
    try std.testing.expectEqual(@as(usize, 4), partWorkers(5));
}

pub const CleanupDeadline = struct {
    io: std.Io,
    started_at: std.Io.Timestamp,

    pub fn init(io: std.Io) @This() {
        return .{
            .io = io,
            .started_at = std.Io.Timestamp.now(io, .awake),
        };
    }

    pub fn token(self: *const @This()) types.CancellationToken {
        return .{
            .ptr = self,
            .is_cancelled_fn = struct {
                fn call(raw: *const anyopaque) bool {
                    const deadline: *const CleanupDeadline = @ptrCast(@alignCast(raw));
                    return std.Io.Timestamp.durationTo(
                        deadline.started_at,
                        std.Io.Timestamp.now(deadline.io, .awake),
                    ).toNanoseconds() >= failed_upload_cleanup_timeout_ns;
                }
            }.call,
        };
    }
};

pub fn readPositionalAllWithCancellation(
    file: std.Io.File,
    io: std.Io,
    destination: []u8,
    offset: u64,
    cancellation: ?types.CancellationToken,
) !usize {
    var read: usize = 0;
    while (read < destination.len) {
        if (cancellation) |token| try token.check();
        const chunk_len = @min(cancellable_file_read_chunk_bytes, destination.len - read);
        const count = try file.readPositionalAll(
            io,
            destination[read..][0..chunk_len],
            offset + read,
        );
        read += count;
        if (count != chunk_len) break;
    }
    if (cancellation) |token| try token.check();
    return read;
}
