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

//! Run directly with zig test as documented in scripts/bench/vdb_scale.md.
//! Zero-length tombstones isolate the final directory from payload I/O.
const std = @import("std");
const segment = @import("posting_segment.zig");

const FileSink = struct {
    file: std.Io.File,
    offset: usize = 0,
    writes: usize = 0,

    pub fn len(self: *const FileSink) usize {
        return self.offset;
    }

    pub fn appendSlice(self: *FileSink, bytes: []const u8) !void {
        if (bytes.len == 0) return;
        try self.file.writePositionalAll(std.testing.io, bytes, self.offset);
        self.offset += bytes.len;
        self.writes += 1;
    }
};

test "measure posting directory file writes" {
    const io = std.testing.io;
    const alloc = std.testing.allocator;
    const entries = 200_000;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    for (0..3) |trial| {
        var writer = segment.StreamingWriter.init(alloc);
        defer writer.deinit();
        const file = try tmp.dir.createFile(io, "directory", .{ .read = true, .truncate = true });
        defer file.close(io);
        var sink: FileSink = .{ .file = file };
        for (0..entries) |i| try writer.appendValueAt(&sink, i, .tombstone, 1, "");
        try std.testing.expectEqual(0, sink.writes);
        const started = std.Io.Timestamp.now(io, .awake);
        const result = try writer.finish(&sink);
        const write_ns = started.untilNow(io, .awake).nanoseconds;
        const sync_started = std.Io.Timestamp.now(io, .awake);
        try file.sync(io);
        const sync_ns = sync_started.untilNow(io, .awake).nanoseconds;
        const data = try tmp.dir.readFileAlloc(io, "directory", alloc, .limited(result.bytes + 1));
        defer alloc.free(data);
        try std.testing.expectEqual(result.bytes, data.len);
        try std.testing.expectEqual(result.admission_checksum, try segment.admissionChecksum(data));
        const reader = try segment.Reader.init(data);
        try std.testing.expectEqual(entries, reader.entry_count);
        std.debug.print("directory trial={} records={} bytes={} checksum={} writes={} write_ns={} sync_ns={}\n", .{ trial, entries, result.bytes, result.admission_checksum, sink.writes, write_ns, sync_ns });
    }
}
