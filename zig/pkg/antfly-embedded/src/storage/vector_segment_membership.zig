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
        const m = try initEmpty(alloc, readers, budget) orelse return null;
        m.populate(readers, NoPrevious{});
        return m;
    }

    const NoPrevious = struct {
        pub fn copy(_: @This(), _: usize, _: []u64) bool {
            return false;
        }
    };

    /// Keep negative probes useful when the catalog outgrows its target
    /// density. Power-of-two word counts let a successor fold a retained
    /// range without reading any keys from the old mapping. Never represent
    /// a nonempty segment by zero words (that means definitely empty).
    pub fn buildReusing(alloc: std.mem.Allocator, readers: anytype, budget: usize, previous: anytype) !?Membership {
        if (readers.len >= budget / @sizeOf(usize)) return null;
        const limit = (budget - (readers.len + 1) * @sizeOf(usize)) / @sizeOf(u64);
        const offsets = try alloc.alloc(usize, readers.len + 1);
        var owned = true;
        defer if (owned) alloc.free(offsets);
        const sizes = offsets[0..readers.len];
        var total: usize = 0;
        var nonempty: usize = 0;
        for (readers, sizes) |reader, *size| {
            // Target 8-16 bits per row before applying the catalog limit.
            size.* = if (reader.count == 0) 0 else std.math.floorPowerOfTwo(usize, 1 + (reader.count - 1) / 4);
            total = std.math.add(usize, total, size.*) catch return null;
            nonempty += @intFromBool(size.* != 0);
        }
        if (nonempty > limit) return null;
        // Reduce one level at a time, oldest segments first. New segments
        // see every negative probe in the newest-to-oldest lookup.
        while (total > limit) {
            for (sizes) |*size| {
                if (size.* <= 1) continue;
                size.* /= 2;
                total -= size.*;
                if (total <= limit) break;
            }
        }
        var start: usize = 0;
        for (sizes) |*size| {
            const len = size.*;
            size.* = start;
            start += len;
        }
        offsets[readers.len] = total;
        const words = try alloc.alloc(u64, total);
        owned = false;
        @memset(words, 0);
        const m = Membership{ .words = words, .offsets = offsets };
        m.populate(readers, previous);
        return m;
    }

    /// wordIndex partitions the high hash bits into equal intervals. A
    /// halving coalesces adjacent intervals. Doubling after compaction
    /// must copy the old mask to both children. Neither can lose a bit.
    pub fn copySegment(self: Membership, index: usize, dest: []u64) void {
        const src = self.words[self.offsets[index]..self.offsets[index + 1]];
        if (dest.len == src.len) return @memcpy(dest, src);
        if (!std.math.isPowerOfTwo(src.len) or !std.math.isPowerOfTwo(dest.len)) {
            // A fixed-width or unavailable predecessor is not proof of absence.
            return @memset(dest, std.math.maxInt(u64));
        }
        if (dest.len < src.len) {
            const step = src.len / dest.len;
            for (dest, 0..) |*word, i| {
                var mask_bits: u64 = 0;
                for (src[i * step ..][0..step]) |part| mask_bits |= part;
                word.* = mask_bits;
            }
        } else {
            const step = dest.len / src.len;
            for (src, 0..) |word, i| @memset(dest[i * step ..][0..step], word);
        }
    }

    fn populate(m: Membership, readers: anytype, previous: anytype) void {
        for (readers, 0..) |reader, i| {
            const slice = m.words[m.offsets[i]..m.offsets[i + 1]];
            if (previous.copy(i, slice)) continue;
            for (0..reader.count) |row| m.add(i, reader.indexHashAt(row));
        }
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

test "budgeted segment membership survives catalog growth and compaction without reading retained keys" {
    const Reader = struct {
        count: usize,
        salt: u64,
        cold: bool = false,

        pub fn indexHashAt(self: @This(), row: usize) u64 {
            std.debug.assert(!self.cold);
            return hash(self.salt, row);
        }

        fn hash(salt: u64, row: usize) u64 {
            return std.hash.Wyhash.hash(salt, std.mem.asBytes(&row));
        }
    };
    const Previous = struct {
        filters: Membership,
        pub fn copy(self: @This(), index: usize, dest: []u64) bool {
            if (index + 1 >= self.filters.offsets.len) return false;
            self.filters.copySegment(index, dest);
            return true;
        }
    };
    const a = std.testing.allocator;
    // One of 128 shards from a 68-generation, 3.9M-row catalog.
    var readers: [68]Reader = undefined;
    for (&readers, 0..) |*r, i| r.* = .{ .count = if (i == 2) 0 else 448, .salt = i };
    const budget = 4 * 1024 * 1024 / 128;
    try std.testing.expect(try Membership.build(a, &readers, budget) == null);
    var initial = (try Membership.buildReusing(a, readers[0..42], budget, Membership.NoPrevious{})).?;
    defer initial.deinit(a);
    for (readers[0..42]) |*r| r.cold = true;
    var grown = (try Membership.buildReusing(a, &readers, budget, Previous{ .filters = initial })).?;
    defer grown.deinit(a);
    try std.testing.expect(grown.bytes() <= budget);
    try std.testing.expect(grown.offsets[1] < initial.offsets[1]);
    var shrunk = (try Membership.buildReusing(a, readers[0..42], budget, Previous{ .filters = grown })).?;
    defer shrunk.deinit(a);
    try std.testing.expectEqual(initial.bytes(), shrunk.bytes());
    var rejected: usize = 0;
    for (readers, 0..) |r, i| {
        for (0..r.count) |row| {
            const h = Reader.hash(r.salt, row);
            try std.testing.expect(grown.mayContain(i, h));
            if (i < 42) {
                try std.testing.expect(initial.mayContain(i, h));
                try std.testing.expect(shrunk.mayContain(i, h));
            }
            rejected += @intFromBool(!grown.mayContain(i, Reader.hash(r.salt + 100, row)));
        }
    }
    try std.testing.expect(rejected > 27000);
    try std.testing.expect(!grown.mayContain(2, 0));
    const floor = (readers.len + 1) * @sizeOf(usize) + (readers.len - 1) * @sizeOf(u64);
    try std.testing.expect(try Membership.buildReusing(a, &readers, floor - 1, Previous{ .filters = grown }) == null);
    for (&readers) |*r| r.cold = true;
    var minimal = (try Membership.buildReusing(a, &readers, floor, Previous{ .filters = grown })).?;
    defer minimal.deinit(a);
    try std.testing.expectEqual(floor, minimal.bytes());
    for (readers, 0..) |r, i| {
        for (0..r.count) |row| try std.testing.expect(minimal.mayContain(i, Reader.hash(r.salt, row)));
    }
}
