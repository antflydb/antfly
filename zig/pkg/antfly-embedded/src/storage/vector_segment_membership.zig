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

/// One blocked Bloom filter per immutable segment. Every stored version,
/// including tombstones, contributes its hash. A miss can skip that segment.
pub const Membership = struct {
    offsets: []usize,
    words: []u64,

    fn wordCount(rows: usize) usize {
        // Twelve bits per row rounded up to whole 64-bit words.
        return std.math.divCeil(usize, rows * 12, 64) catch unreachable;
    }

    pub fn build(alloc: std.mem.Allocator, readers: anytype, budget: usize) !?Membership {
        return buildReusing(alloc, readers, budget, NoPrevious{});
    }

    const NoPrevious = struct {
        pub fn copy(_: @This(), _: usize, _: []u64) bool {
            return false;
        }
    };

    pub fn buildReusing(alloc: std.mem.Allocator, readers: anytype, budget: usize, previous: anytype) !?Membership {
        const m = try initEmpty(alloc, readers, budget) orelse return null;
        for (readers, 0..) |reader, i| {
            const slice = m.words[m.offsets[i]..m.offsets[i + 1]];
            if (previous.copy(i, slice)) continue;
            for (0..reader.count) |row| m.add(i, reader.indexHashAt(row));
        }
        return m;
    }

    /// Allocate before streaming authenticated segment keys in file order.
    pub fn initEmpty(alloc: std.mem.Allocator, readers: anytype, budget: usize) !?Membership {
        const offsets_bytes = std.math.mul(usize, readers.len + 1, @sizeOf(usize)) catch return null;
        if (offsets_bytes > budget) return null;
        const limit = (budget - offsets_bytes) / @sizeOf(u64);
        var count: usize = 0;
        for (readers) |reader| {
            if (reader.count > std.math.maxInt(usize) / 12) return null;
            const n = wordCount(reader.count);
            if (n > limit - count) return null;
            count += n;
        }
        const offsets = try alloc.alloc(usize, readers.len + 1);
        errdefer alloc.free(offsets);
        const words = try alloc.alloc(u64, count);
        @memset(words, 0);
        offsets[0] = 0;
        for (readers, 0..) |reader, i| {
            offsets[i + 1] = offsets[i] + wordCount(reader.count);
        }
        return .{ .offsets = offsets, .words = words };
    }

    pub fn deinit(self: *Membership, alloc: std.mem.Allocator) void {
        alloc.free(self.words);
        alloc.free(self.offsets);
        self.* = undefined;
    }

    pub fn bytes(self: Membership) usize {
        return self.words.len * @sizeOf(u64) + self.offsets.len * @sizeOf(usize);
    }

    fn wordIndex(hash: u64, len: usize) usize {
        // The low bits select the storage shard and are shared by its rows.
        return @intCast((@as(u128, hash >> 32) * len) >> 32);
    }

    fn mask(hash: u64) u64 {
        var bits: u64 = 0;
        inline for (.{ 10, 16, 22, 28 }) |shift| bits |= @as(u64, 1) << @as(u6, @truncate(hash >> shift));
        return bits;
    }

    pub fn add(self: Membership, segment: usize, hash: u64) void {
        const slice = self.words[self.offsets[segment]..self.offsets[segment + 1]];
        slice[wordIndex(hash, slice.len)] |= mask(hash);
    }

    pub fn hashMemberId(id: u64) u64 {
        var key: [8]u8 = undefined;
        std.mem.writeInt(u64, &key, id, .little);
        return std.hash.Wyhash.hash(0, &key);
    }

    pub fn mayContain(self: Membership, segment: usize, hash: u64) bool {
        const slice = self.words[self.offsets[segment]..self.offsets[segment + 1]];
        if (slice.len == 0) return false;
        const bits = mask(hash);
        return slice[wordIndex(hash, slice.len)] & bits == bits;
    }
};

test "budgeted segment membership covers every row and empty segments" {
    const Reader = struct {
        count: usize,
        salt: u64,
        pub fn indexHashAt(self: @This(), row: usize) u64 {
            return std.hash.Wyhash.hash(self.salt, std.mem.asBytes(&row));
        }
    };
    const readers = [_]Reader{ .{ .count = 0, .salt = 1 }, .{ .count = 203, .salt = 2 }, .{ .count = 17, .salt = 3 } };
    const alloc = std.testing.allocator;
    var m = (try Membership.build(alloc, &readers, 512)).?;
    defer m.deinit(alloc);
    try std.testing.expect((try Membership.build(alloc, &readers, m.bytes() - 1)) == null);
    var exact = (try Membership.build(alloc, &readers, m.bytes())).?;
    defer exact.deinit(alloc);
    try std.testing.expect(!m.mayContain(0, 1));
    for (readers, 0..) |reader, i| for (0..reader.count) |row| try std.testing.expect(m.mayContain(i, reader.indexHashAt(row)));
    var misses: usize = 0;
    for (0..200) |row| misses += @intFromBool(!m.mayContain(1, readers[2].indexHashAt(row)));
    try std.testing.expect(misses > 150);
}
