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

//! Shared bounded-I/O primitives for provider upload implementations.

const std = @import("std");
const parallel = @import("parallel.zig");
const types = @import("types.zig");

const cancellable_file_read_chunk_bytes: usize = 1024 * 1024;
const failed_upload_cleanup_timeout_ns: i96 = 2 * std.time.ns_per_s;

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
