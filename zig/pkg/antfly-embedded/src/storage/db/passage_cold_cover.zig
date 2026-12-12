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

//! Single-process, immutable benchmark image. The digest and sequence
//! fences live with the builder and never come from the file being checked.
const std = @import("std");
const io = std.testing.io;
const max_bytes = 128 << 20;
const Digest = std.crypto.hash.sha2.Sha256;
const Allocator = std.mem.Allocator;

fn word(data: []const u8, offset: usize) usize {
    return std.mem.readInt(u32, data[offset..][0..4], .little);
}

pub const Builder = struct {
    bytes: std.ArrayList(u8) = .empty,
    count: usize,
    written: usize = 0,

    pub fn init(a: Allocator, count: usize) !Builder {
        if (count == 0 or count > 1 << 20) return error.InvalidProjectionCount;
        var b = Builder{ .count = count };
        try b.bytes.resize(a, 4 * (count + 1));
        return b;
    }

    pub fn deinit(b: *Builder, a: Allocator) void {
        b.bytes.deinit(a);
    }

    pub fn add(b: *Builder, a: Allocator, key: []const u8, projection: []const u8) !void {
        if (b.written >= b.count or key.len == 0 or projection.len == 0) return error.InvalidProjectionRow;
        const offset = b.bytes.items.len;
        if (offset +| 4 +| key.len +| projection.len > max_bytes) return error.CoverBudgetExceeded;
        if (b.written > 0) {
            const prev = word(b.bytes.items, (b.written - 1) * 4);
            if (std.mem.order(u8, b.bytes.items[prev + 4 ..][0..word(b.bytes.items, prev)], key) != .lt) return error.UnsortedProjectionKeys;
        }
        try b.bytes.ensureUnusedCapacity(a, 4 + key.len + projection.len);
        std.mem.writeInt(u32, b.bytes.items[b.written * 4 ..][0..4], @intCast(offset), .little);
        b.bytes.appendSliceAssumeCapacity(&std.mem.toBytes(std.mem.nativeToLittle(u32, @intCast(key.len))));
        b.bytes.appendSliceAssumeCapacity(key);
        b.bytes.appendSliceAssumeCapacity(projection);
        b.written += 1;
    }

    pub fn seal(b: *Builder, file: std.Io.File, primary: u64, dense: u64) !Image {
        if (b.written != b.count) return error.IncompleteProjection;
        const data = b.bytes.items;
        std.mem.writeInt(u32, data[b.count * 4 ..][0..4], @intCast(data.len), .little);
        var digest: [32]u8 = undefined;
        Digest.hash(data, &digest, .{});
        try file.writeStreamingAll(io, data);
        try file.sync(io);
        return .{ .file = file, .size = data.len, .count = b.count, .digest = digest, .primary = primary, .dense = dense };
    }
};

pub const Image = struct {
    file: std.Io.File,
    size: usize,
    count: usize,
    digest: [32]u8,
    primary: u64,
    dense: u64,
    mutex: std.Io.Mutex = .init,
    data: ?[]u8 = null,
    load_ns: u64 = 0,

    pub fn check(image: *const Image, primary: u64, dense: u64, count: usize) !void {
        if (image.primary != primary or image.dense != dense or image.count != count) return error.StaleProjectionImage;
    }

    pub fn deinit(image: *Image) void {
        if (image.data) |bytes| std.heap.page_allocator.free(bytes);
    }

    // One reader pays for sequential I/O. Other callers wait for the
    // digest, then do their own exact-key lookups without the mutex.
    pub fn acquire(image: *Image) ![]const u8 {
        image.mutex.lockUncancelable(io);
        defer image.mutex.unlock(io);
        if (image.data) |data| return data;
        const clock = @import("antfly_platform").time;
        const start = clock.monotonicNs();
        const bytes = try std.heap.page_allocator.alloc(u8, image.size);
        errdefer std.heap.page_allocator.free(bytes);
        var pos: usize = 0;
        while (pos < image.size) {
            const part = bytes[pos..@min(pos + (1 << 20), image.size)];
            if (try image.file.readPositionalAll(io, part, pos) != part.len) return error.ShortProjectionRead;
            pos += part.len;
        }
        var digest: [32]u8 = undefined;
        Digest.hash(bytes, &digest, .{});
        if (!std.mem.eql(u8, &digest, &image.digest)) return error.ProjectionChecksumMismatch;
        image.load_ns = clock.monotonicNs() -| start;
        image.data = bytes;
        return bytes;
    }

    pub fn lookup(image: *const Image, bytes: []const u8, key: []const u8) ![]const u8 {
        var left: usize = 0;
        var right = image.count;
        while (left < right) {
            const mid = left + (right - left) / 2;
            const base = word(bytes, mid * 4);
            const end = base + 4 + word(bytes, base);
            switch (std.mem.order(u8, bytes[base + 4 .. end], key)) {
                .lt => left = mid + 1,
                .gt => right = mid,
                .eq => return bytes[end..word(bytes, (mid + 1) * 4)],
            }
        }
        return error.MissingCoverKey;
    }
};

test "cold projection image binds full keys, version fences and verified bytes" {
    const a = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const f = try tmp.dir.createFile(io, "image", .{ .read = true });
    defer f.close(io);
    var b = try Builder.init(a, 2);
    defer b.deinit(a);
    try b.add(a, "a/document", "one");
    try std.testing.expectError(error.UnsortedProjectionKeys, b.add(a, "a/document", "invalid"));
    try std.testing.expectError(error.IncompleteProjection, b.seal(f, 7, 8));
    try b.add(a, "b/document", "two");
    var image = try b.seal(f, 7, 8);
    defer image.deinit();
    try std.testing.expectError(error.StaleProjectionImage, image.check(6, 8, 2));
    try std.testing.expectError(error.StaleProjectionImage, image.check(7, 9, 2));
    try std.testing.expectError(error.StaleProjectionImage, image.check(7, 8, 1));
    try image.check(7, 8, 2);
    try f.writePositionalAll(io, "!", image.size - 1);
    try std.testing.expectError(error.ProjectionChecksumMismatch, image.acquire());
    try std.testing.expect(image.data == null);
    try f.writePositionalAll(io, "o", image.size - 1);
    const raw = try image.acquire();
    try std.testing.expectEqualStrings("one", try image.lookup(raw, "a/document"));
    try std.testing.expectEqualStrings("two", try image.lookup(raw, "b/document"));
    try std.testing.expectError(error.MissingCoverKey, image.lookup(raw, "document"));
    try std.testing.expectEqual(raw.ptr, (try image.acquire()).ptr);
}
