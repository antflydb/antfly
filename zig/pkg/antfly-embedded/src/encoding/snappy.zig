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

//! Snappy block compression/decompression.
//!
//! Wire-compatible with Go's `github.com/golang/snappy` block format.
//! This is the raw block format (no framing), used for stored fields and doc
//! values compression.

const std = @import("std");
const Allocator = std.mem.Allocator;
const byte_copy = @import("../common/byte_copy.zig");

// Tag types (lower 2 bits of tag byte)
const tag_literal: u8 = 0;
const tag_copy1: u8 = 1;
const tag_copy2: u8 = 2;
const tag_copy4: u8 = 3;

// Max encoded length overhead constants
const max_block_size: usize = 1 << 16; // 65536
const hash_table_bits: u6 = 14;
const hash_table_size: usize = 1 << hash_table_bits; // 16384

/// Decode Snappy-compressed block data.
/// Returns decompressed bytes owned by caller.
pub fn decode(alloc: Allocator, src: []const u8) ![]u8 {
    return decodeWithControl(alloc, src, {});
}

/// Bound the decoded work between checkpoints for callers with a request deadline.
pub fn decodeWithControl(alloc: Allocator, src: []const u8, control: anytype) ![]u8 {
    if (@TypeOf(control) != void) try control.check();
    if (src.len == 0) return try alloc.alloc(u8, 0);

    // Read uncompressed length (varint preamble)
    var pos: usize = 0;
    const uncompressed_len = try readVarint(src, &pos);

    const dst = try alloc.alloc(u8, uncompressed_len);
    errdefer alloc.free(dst);

    if (@TypeOf(control) == void or dst.len <= 64 * 1024) try decodePayload(src, pos, dst, {}) else try decodePayload(src, pos, dst, control);
    if (@TypeOf(control) != void) try control.check();
    return dst;
}

/// Decode into final caller-owned storage without a second output allocation.
pub fn decodeInto(src: []const u8, dst: []u8) !void {
    if (src.len == 0) {
        if (dst.len != 0) return error.CorruptInput;
        return;
    }
    var pos: usize = 0;
    const uncompressed_len = try readVarint(src, &pos);
    if (uncompressed_len != dst.len) return error.CorruptInput;
    try decodePayload(src, pos, dst, {});
}

fn decodePayload(src: []const u8, start: usize, dst: []u8, control: anytype) !void {
    var pos = start;
    const uncompressed_len = dst.len;
    var d: usize = 0; // destination offset

    const quantum = 64 * 1024;
    var next_check: usize = quantum;
    while (pos < src.len) {
        if (@TypeOf(control) != void and d >= next_check) {
            try control.check();
            next_check = d +| quantum;
        }
        const tag = src[pos];
        pos += 1;
        const element_type: u2 = @truncate(tag);

        switch (element_type) {
            tag_literal => {
                var length: usize = @as(usize, tag >> 2) + 1;
                if (length <= 60) {
                    // Length is inline in tag
                } else {
                    // Length follows in 1-4 bytes
                    const extra_bytes = length - 60;
                    if (pos + extra_bytes > src.len) return error.CorruptInput;
                    length = 1;
                    for (0..extra_bytes) |i| {
                        length += @as(usize, src[pos + i]) << @intCast(i * 8);
                    }
                    pos += extra_bytes;
                }
                if (pos + length > src.len) return error.CorruptInput;
                if (d + length > dst.len) return error.CorruptInput;
                if (@TypeOf(control) != void) {
                    while (length > next_check - d) {
                        const chunk = next_check - d;
                        @memcpy(dst[d..][0..chunk], src[pos..][0..chunk]);
                        d += chunk;
                        pos += chunk;
                        length -= chunk;
                        try control.check();
                        next_check = d +| quantum;
                    }
                }
                @memcpy(dst[d..][0..length], src[pos..][0..length]);
                d += length;
                pos += length;
            },
            tag_copy1 => {
                // 2-byte element: tag + 1 offset byte
                if (pos >= src.len) return error.CorruptInput;
                const length: usize = @as(usize, (tag >> 2) & 0x07) + 4;
                const offset: usize = (@as(usize, tag & 0xe0) << 3) | @as(usize, src[pos]);
                pos += 1;
                if (offset == 0 or offset > d) return error.CorruptInput;
                if (d + length > dst.len) return error.CorruptInput;
                copyOverlapping(dst, d, offset, length);
                d += length;
            },
            tag_copy2 => {
                // 3-byte element: tag + 2 offset bytes
                if (pos + 2 > src.len) return error.CorruptInput;
                const length: usize = @as(usize, tag >> 2) + 1;
                const offset: usize = @as(usize, src[pos]) | (@as(usize, src[pos + 1]) << 8);
                pos += 2;
                if (offset == 0 or offset > d) return error.CorruptInput;
                if (d + length > dst.len) return error.CorruptInput;
                copyOverlapping(dst, d, offset, length);
                d += length;
            },
            tag_copy4 => {
                // 5-byte element: tag + 4 offset bytes
                if (pos + 4 > src.len) return error.CorruptInput;
                const length: usize = @as(usize, tag >> 2) + 1;
                const offset: usize = @as(usize, src[pos]) |
                    (@as(usize, src[pos + 1]) << 8) |
                    (@as(usize, src[pos + 2]) << 16) |
                    (@as(usize, src[pos + 3]) << 24);
                pos += 4;
                if (offset == 0 or offset > d) return error.CorruptInput;
                if (d + length > dst.len) return error.CorruptInput;
                copyOverlapping(dst, d, offset, length);
                d += length;
            },
        }
    }

    if (d != uncompressed_len) return error.CorruptInput;
}

/// Return the decoded length stored in the Snappy block preamble without
/// materializing the decoded bytes.
pub fn decodedLen(src: []const u8) !usize {
    if (src.len == 0) return 0;
    var pos: usize = 0;
    return try readVarint(src, &pos);
}

/// Decode a legacy block from bounded input windows. The required output is
/// charged to the caller allocator; no compressed-block-sized copy is made.
pub fn decodeFromView(alloc: Allocator, view: @import("../segment_source.zig").View, max_output_bytes: usize) ![]u8 {
    var input = RangeInput{ .view = view };
    const size = try input.decodedSize();
    if (size > max_output_bytes) return error.SegmentReadBudgetExceeded;
    const dst = try alloc.alloc(u8, size);
    errdefer alloc.free(dst);
    try decodeRangePayload(&input, dst, dst.len, true);
    return dst;
}

const RangeInput = RangeReader(@import("../segment_source.zig").View);
fn RangeReader(comptime View: type) type {
    return struct {
        view: View,
        pos: u64 = 0,
        start: u64 = 0,
        valid: usize = 0,
        window_bytes: usize = 8192,
        bytes: [8192]u8 = undefined,
        fn decodedSize(self: *@This()) !usize {
            if (self.view.length == 0) return 0;
            var prefix: [5]u8 = undefined;
            var length: usize = 0;
            while (true) {
                if (length == prefix.len) return error.CorruptInput;
                prefix[length] = try self.byte();
                length += 1;
                if (prefix[length - 1] & 128 == 0) break;
            }
            return try decodedLen(prefix[0..length]);
        }
        fn byte(self: *@This()) !u8 {
            if (self.pos >= self.view.length) return error.CorruptInput;
            if (self.valid == 0 or self.pos - self.start >= self.valid) {
                self.start = self.pos;
                self.valid = @intCast(@min(self.window_bytes, self.view.length - self.pos));
                try self.view.readInto(self.pos, self.bytes[0..self.valid]);
            }
            const value = self.bytes[@intCast(self.pos - self.start)];
            self.pos += 1;
            return value;
        }
        fn integer(self: *@This(), count: usize) !usize {
            var value: usize = 0;
            for (0..count) |i| value |= @as(usize, try self.byte()) << @intCast(i * 8);
            return value;
        }
        fn literal(self: *@This(), out: []u8) !void {
            if (out.len > self.view.length - self.pos) return error.CorruptInput;
            var copied: usize = 0;
            while (copied < out.len) {
                const first = try self.byte();
                out[copied] = first;
                copied += 1;
                const available = self.valid - @as(usize, @intCast(self.pos - self.start));
                const take = @min(available, out.len - copied);
                @memcpy(out[copied..][0..take], self.bytes[@intCast(self.pos - self.start)..][0..take]);
                copied += take;
                self.pos += take;
            }
        }
    };
}

/// Decode into reusable caller-owned output without allocating input or output.
pub fn decodeFromViewInto(view: @import("../segment_source.zig").View, dst: []u8) !void {
    if (view.length == 0) {
        if (dst.len != 0) return error.CorruptInput;
        return;
    }
    var input = RangeInput{ .view = view };
    if (try input.decodedSize() != dst.len) return error.CorruptInput;
    try decodeRangePayload(&input, dst, dst.len, true);
}

/// Compare a compressed block with borrowed expected spans. The already
/// verified prefix supplies COPY history, so neither an output buffer nor a
/// second encoding is needed. Equality validates the complete block.
pub fn equalsFromReader(view: anytype, parts: []const []const u8) !bool {
    const Expected = struct {
        parts: []const []const u8,
        fn span(self: @This(), offset: usize) []const u8 {
            var at = offset;
            for (self.parts) |part| {
                if (at < part.len) return part[at..];
                at -= part.len;
            }
            return &.{};
        }
    };
    const expected: Expected = .{ .parts = parts };
    var size: usize = 0;
    for (parts) |part| size = std.math.add(usize, size, part.len) catch return error.CorruptInput;
    var input: RangeReader(@TypeOf(view)) = .{ .view = view };
    if (try input.decodedSize() != size) return false;
    var written: usize = 0;
    var bytes: [4096]u8 = undefined;
    while (input.pos < input.view.length) {
        const tag = try input.byte();
        const kind: u2 = @truncate(tag);
        var count: usize = @as(usize, tag >> 2) + 1;
        var offset: usize = 0;
        switch (kind) {
            tag_literal => if (count > 60) {
                count = std.math.add(usize, 1, try input.integer(count - 60)) catch return error.CorruptInput;
            },
            tag_copy1 => {
                count = @as(usize, (tag >> 2) & 7) + 4;
                offset = (@as(usize, tag & 0xe0) << 3) | try input.byte();
            },
            tag_copy2 => offset = try input.integer(2),
            tag_copy4 => offset = try input.integer(4),
        }
        if (count > size - written) return error.CorruptInput;
        if (kind != tag_literal and (offset == 0 or offset > written)) return error.CorruptInput;
        var done: usize = 0;
        while (done < count) {
            const out = expected.span(written + done);
            if (kind == tag_literal) {
                const take = @min(@min(out.len, bytes.len), count - done);
                try input.literal(bytes[0..take]);
                if (!std.mem.eql(u8, bytes[0..take], out[0..take])) return false;
                done += take;
            } else {
                const prior = expected.span(written + done - offset);
                const take = @min(@min(out.len, prior.len), count - done);
                if (!std.mem.eql(u8, out[0..take], prior[0..take])) return false;
                done += take;
            }
        }
        written += count;
    }
    if (written != size) return error.CorruptInput;
    return true;
}

/// Decode only an admission prefix using a small input window. This does not
/// validate the suffix; callers must still fully decode before exposing data.
/// Returns the declared decoded size, without allocating input or output.
pub fn decodePrefixFromView(view: @import("../segment_source.zig").View, prefix: []u8) !usize {
    var input = RangeInput{ .view = view, .window_bytes = 32 };
    const size = try input.decodedSize();
    if (prefix.len > size) return error.CorruptInput;
    try decodeRangePayload(&input, prefix, size, false);
    return size;
}

fn decodeRangePayload(input: *RangeInput, dst: []u8, expected: usize, comptime complete: bool) !void {
    var written: usize = 0;
    while (input.pos < input.view.length) {
        if (!complete and written == dst.len) return;
        const tag = try input.byte();
        const kind: u2 = @truncate(tag);
        var count: usize = @as(usize, tag >> 2) + 1;
        var offset: usize = 0;
        switch (kind) {
            tag_literal => if (count > 60) {
                count = std.math.add(usize, 1, try input.integer(count - 60)) catch return error.CorruptInput;
            },
            tag_copy1 => {
                count = @as(usize, (tag >> 2) & 7) + 4;
                offset = (@as(usize, tag & 0xe0) << 3) | try input.byte();
            },
            tag_copy2 => offset = try input.integer(2),
            tag_copy4 => offset = try input.integer(4),
        }
        if (count > expected - written) return error.CorruptInput;
        const take = @min(count, dst.len - written);
        if (kind == tag_literal) try input.literal(dst[written..][0..take]) else {
            if (offset == 0 or offset > written) return error.CorruptInput;
            copyOverlapping(dst, written, offset, take);
        }
        written += take;
    }
    if (written != dst.len) return error.CorruptInput;
}

/// Valid Snappy payloads expand by at most 64 output bytes per three
/// encoded bytes (COPY_2). Literal, COPY_1 and COPY_4 tags expand less.
/// Counting the length preamble too makes this a conservative admission
/// bound without reading payload pages or allocating decoder output.
pub fn decodedSizeUpperBound(encoded_bytes: u64) !u64 {
    return try std.math.add(
        u64,
        try std.math.mul(u64, encoded_bytes / 3, 64),
        (encoded_bytes % 3) * 64 / 3,
    );
}

/// Encode data using Snappy block compression.
/// Returns compressed bytes owned by caller.
pub fn encode(alloc: Allocator, src: []const u8) ![]u8 {
    var out = std.ArrayListUnmanaged(u8).empty;
    errdefer out.deinit(alloc);
    _ = try encodeInto(alloc, &out, src);
    return try out.toOwnedSlice(alloc);
}

/// Encode data using Snappy block compression into a reusable output buffer.
/// Returns the written slice, backed by `out.items`.
pub fn encodeInto(alloc: Allocator, out: *std.ArrayListUnmanaged(u8), src: []const u8) ![]const u8 {
    out.clearRetainingCapacity();
    try out.ensureTotalCapacity(alloc, maxEncodedLen(src.len));

    // Write uncompressed length as varint preamble
    try writeVarint(alloc, out, src.len);

    if (src.len == 0) {
        return out.items;
    }

    // Hash table: maps 4-byte sequences to source positions (1-indexed, 0 = empty)
    var table: [hash_table_size]u32 = undefined;
    @memset(&table, 0);

    var s: usize = 0; // source position
    var lit_start: usize = 0; // start of current literal run

    // Process input
    while (s + 4 <= src.len) {
        // Hash current 4-byte sequence
        const h = hash4(src[s..][0..4]);

        // Check for match (table stores 1-indexed positions)
        const table_val = table[h];
        table[h] = @intCast(s + 1); // store 1-indexed

        if (table_val > 0 and blk: {
            const candidate = table_val - 1; // convert to 0-indexed
            break :blk s - candidate <= 65535 and
                std.mem.eql(u8, src[candidate..][0..4], src[s..][0..4]);
        }) {
            const candidate = table_val - 1;
            // Found match - emit pending literals first
            if (lit_start < s) {
                try emitLiteral(alloc, out, src[lit_start..s]);
            }

            // Extend match forward
            const match_len = 4 + byte_copy.commonPrefixBytes(src[s + 4 ..], src[candidate + 4 ..]);

            const offset = s - candidate;
            try emitCopy(alloc, out, offset, match_len);
            s += match_len;
            lit_start = s;
        } else {
            s += 1;
        }
    }

    // Emit remaining literals
    if (lit_start < src.len) {
        try emitLiteral(alloc, out, src[lit_start..]);
    }

    return out.items;
}

// -- Internal helpers --

fn hash4(data: *const [4]u8) usize {
    const v = std.mem.readInt(u32, data, .little);
    return @intCast((v *% 0x1e35a7bd) >> (32 - hash_table_bits));
}

fn maxEncodedLen(src_len: usize) usize {
    if (src_len == 0) return 1;
    return src_len + (src_len / 6) + 32;
}

fn emitLiteral(alloc: Allocator, out: *std.ArrayListUnmanaged(u8), lit: []const u8) !void {
    const n = lit.len;
    if (n == 0) return;

    if (n <= 60) {
        try out.append(alloc, @intCast((@as(u8, @intCast(n - 1)) << 2) | tag_literal));
    } else if (n <= 256) {
        try out.append(alloc, (60 << 2) | tag_literal);
        try out.append(alloc, @intCast(n - 1));
    } else if (n <= 65536) {
        try out.append(alloc, (61 << 2) | tag_literal);
        try out.append(alloc, @truncate(n - 1));
        try out.append(alloc, @truncate((n - 1) >> 8));
    } else if (n <= 16777216) {
        try out.append(alloc, (62 << 2) | tag_literal);
        try out.append(alloc, @truncate(n - 1));
        try out.append(alloc, @truncate((n - 1) >> 8));
        try out.append(alloc, @truncate((n - 1) >> 16));
    } else {
        try out.append(alloc, (63 << 2) | tag_literal);
        try out.append(alloc, @truncate(n - 1));
        try out.append(alloc, @truncate((n - 1) >> 8));
        try out.append(alloc, @truncate((n - 1) >> 16));
        try out.append(alloc, @truncate((n - 1) >> 24));
    }
    try out.appendSlice(alloc, lit);
}

fn emitCopy(alloc: Allocator, out: *std.ArrayListUnmanaged(u8), offset: usize, length: usize) !void {
    var remaining = length;
    // Full-width copies have identical tags. Fill their output geometrically,
    // preserving the old bitstream without per-tag allocation/capacity checks.
    const full_copies = remaining / 64;
    if (full_copies != 0) {
        const tag_len: usize = if (offset <= 65535) 3 else 5;
        const encoded_len = std.math.mul(usize, full_copies, tag_len) catch return error.OutOfMemory;
        const encoded = try out.addManyAsSlice(alloc, encoded_len);
        encoded[0] = (63 << 2) | (if (offset <= 65535) tag_copy2 else tag_copy4);
        encoded[1] = @truncate(offset);
        encoded[2] = @truncate(offset >> 8);
        if (tag_len == 5) {
            encoded[3] = @truncate(offset >> 16);
            encoded[4] = @truncate(offset >> 24);
        }
        var filled = tag_len;
        while (filled < encoded.len) {
            const count = @min(filled, encoded.len - filled);
            @memcpy(encoded[filled..][0..count], encoded[0..count]);
            filled += count;
        }
        remaining %= 64;
    }
    // Emit the final partial tag with the same Copy1/Copy2/Copy4 selection.
    // Copy elements can encode at most 64 bytes.
    while (remaining > 0) {
        if (remaining >= 4 and remaining <= 11 and offset <= 2047) {
            // Copy1: 2-byte tag, length 4-11, offset 0-2047
            const len3: u8 = @intCast(remaining - 4);
            const off_hi: u8 = @truncate(offset >> 8);
            try out.append(alloc, (off_hi << 5) | (len3 << 2) | tag_copy1);
            try out.append(alloc, @truncate(offset));
            return;
        } else if (offset <= 65535) {
            // Copy2: 3-byte tag, length 1-64
            const chunk = @min(remaining, 64);
            const len6: u8 = @intCast(chunk - 1);
            try out.append(alloc, (len6 << 2) | tag_copy2);
            try out.append(alloc, @truncate(offset));
            try out.append(alloc, @truncate(offset >> 8));
            remaining -= chunk;
        } else {
            // Copy4: 5-byte tag, length 1-64
            const chunk = @min(remaining, 64);
            const len6: u8 = @intCast(chunk - 1);
            try out.append(alloc, (len6 << 2) | tag_copy4);
            try out.append(alloc, @truncate(offset));
            try out.append(alloc, @truncate(offset >> 8));
            try out.append(alloc, @truncate(offset >> 16));
            try out.append(alloc, @truncate(offset >> 24));
            remaining -= chunk;
        }
    }
}

fn copyOverlapping(dst: []u8, d: usize, offset: usize, length: usize) void {
    if (length == 0) return;
    if (offset == 1) {
        @memset(dst[d..][0..length], dst[d - 1]);
        return;
    }
    // Each non-overlapping copy grows the available history. Short-period
    // repeats no longer perform a checked load/store for every output byte.
    var written: usize = 0;
    while (written < length) {
        const count = @min(offset + written, length - written);
        @memcpy(dst[d + written ..][0..count], dst[d - offset ..][0..count]);
        written += count;
    }
}

fn readVarint(data: []const u8, pos: *usize) !usize {
    var result: usize = 0;
    var shift: std.math.Log2Int(usize) = 0;
    while (pos.* < data.len) {
        const b = data[pos.*];
        pos.* += 1;
        const value: usize = b & 0x7f;
        if (value > @as(usize, std.math.maxInt(usize)) >> shift) return error.CorruptInput;
        result |= value << shift;
        if (b & 0x80 == 0) return result;
        if (shift > @bitSizeOf(usize) - 1 - 7) return error.CorruptInput;
        shift += 7;
    }
    return error.CorruptInput;
}

fn writeVarint(alloc: Allocator, out: *std.ArrayListUnmanaged(u8), value: usize) !void {
    var v = value;
    while (v >= 0x80) {
        try out.append(alloc, @as(u8, @truncate(v)) | 0x80);
        v >>= 7;
    }
    try out.append(alloc, @truncate(v));
}

// ============================================================================
// Tests
// ============================================================================

test "round-trip empty" {
    const alloc = std.testing.allocator;
    const compressed = try encode(alloc, &.{});
    defer alloc.free(compressed);
    const decompressed = try decode(alloc, compressed);
    defer alloc.free(decompressed);
    try std.testing.expectEqual(@as(usize, 0), decompressed.len);
}

test "round-trip small literal" {
    const alloc = std.testing.allocator;
    const input = "Hello, Snappy!";
    const compressed = try encode(alloc, input);
    defer alloc.free(compressed);
    const decompressed = try decode(alloc, compressed);
    defer alloc.free(decompressed);
    try std.testing.expectEqualStrings(input, decompressed);
}

test "round-trip with repetition" {
    const alloc = std.testing.allocator;
    // Repetitive data should compress well
    var input: [1024]u8 = undefined;
    for (&input, 0..) |*b, i| {
        b.* = @truncate(i % 10);
    }
    const compressed = try encode(alloc, &input);
    defer alloc.free(compressed);

    // Should actually compress
    try std.testing.expect(compressed.len < input.len);

    const decompressed = try decode(alloc, compressed);
    defer alloc.free(decompressed);
    try std.testing.expectEqualSlices(u8, &input, decompressed);
}

test "round-trip larger data" {
    const alloc = std.testing.allocator;
    // Generate data with some structure
    var input: [8192]u8 = undefined;
    for (&input, 0..) |*b, i| {
        b.* = @truncate(i *% 7 +% (i / 256));
    }
    const compressed = try encode(alloc, &input);
    defer alloc.free(compressed);
    const decompressed = try decode(alloc, compressed);
    defer alloc.free(decompressed);
    try std.testing.expectEqualSlices(u8, &input, decompressed);
}

test "encodeInto reuses output buffer across calls" {
    const alloc = std.testing.allocator;
    var out = std.ArrayListUnmanaged(u8).empty;
    defer out.deinit(alloc);

    const first = try encodeInto(alloc, &out, "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa");
    try std.testing.expect(first.len > 0);
    const capacity_after_first = out.capacity;

    const second = try encodeInto(alloc, &out, "bbbbbbbbbbbbbbbb");
    try std.testing.expect(second.len > 0);
    try std.testing.expect(out.capacity == capacity_after_first);

    const decoded = try decode(alloc, second);
    defer alloc.free(decoded);
    try std.testing.expectEqualStrings("bbbbbbbbbbbbbbbb", decoded);
}

test "round-trip all zeros" {
    const alloc = std.testing.allocator;
    const input = @as([4096]u8, @splat(0));
    const compressed = try encode(alloc, &input);
    defer alloc.free(compressed);
    // Should compress significantly (4096 -> under 300 bytes)
    try std.testing.expect(compressed.len < 300);
    const decompressed = try decode(alloc, compressed);
    defer alloc.free(decompressed);
    try std.testing.expectEqualSlices(u8, &input, decompressed);
}

test "decode corrupt input" {
    const alloc = std.testing.allocator;
    // Varint says 100 bytes but no data follows
    const bad = [_]u8{ 100, 0 };
    try std.testing.expectError(error.CorruptInput, decode(alloc, &bad));
}

test "decode Go snappy output" {
    const alloc = std.testing.allocator;

    // test1: "Hello, Snappy!" encoded by Go snappy
    const go_encoded1 = &[_]u8{ 0x0e, 0x34, 0x48, 0x65, 0x6c, 0x6c, 0x6f, 0x2c, 0x20, 0x53, 0x6e, 0x61, 0x70, 0x70, 0x79, 0x21 };
    const decoded1 = try decode(alloc, go_encoded1);
    defer alloc.free(decoded1);
    try std.testing.expectEqualStrings("Hello, Snappy!", decoded1);

    // test2: 100 bytes of [0,1,2,...,9,0,1,...] encoded by Go snappy
    const go_encoded2 = &[_]u8{ 0x64, 0x24, 0x00, 0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08, 0x09, 0xfe, 0x0a, 0x00, 0x66, 0x0a, 0x00 };
    const decoded2 = try decode(alloc, go_encoded2);
    defer alloc.free(decoded2);
    try std.testing.expectEqual(@as(usize, 100), decoded2.len);
    for (decoded2, 0..) |b, i| {
        try std.testing.expectEqual(@as(u8, @intCast(i % 10)), b);
    }

    // test3: 64 zeros encoded by Go snappy
    const go_encoded3 = &[_]u8{ 0x40, 0x00, 0x00, 0xfa, 0x01, 0x00 };
    const decoded3 = try decode(alloc, go_encoded3);
    defer alloc.free(decoded3);
    try std.testing.expectEqual(@as(usize, 64), decoded3.len);
    for (decoded3) |b| {
        try std.testing.expectEqual(@as(u8, 0), b);
    }
}

test "literal lengths > 60" {
    const alloc = std.testing.allocator;
    // 200 bytes of non-repeating data (no matches possible)
    var input: [200]u8 = undefined;
    for (&input, 0..) |*b, i| {
        b.* = @truncate(i *% 251 +% 37);
    }
    const compressed = try encode(alloc, &input);
    defer alloc.free(compressed);
    const decompressed = try decode(alloc, compressed);
    defer alloc.free(decompressed);
    try std.testing.expectEqualSlices(u8, &input, decompressed);
}

test "SQL bounded native delivery Snappy exact span comparison validates literals copies and cross-span history without output" {
    const Input = struct {
        bytes: []const u8,
        length: u64,
        pub fn readInto(self: @This(), at: u64, out: []u8) !void {
            if (at > self.bytes.len or out.len > self.bytes.len - at) return error.EndOfStream;
            @memcpy(out, self.bytes[@intCast(at)..][0..out.len]);
        }
    };
    const a = std.testing.allocator;
    const bytes = try a.alloc(u8, 100_000);
    defer a.free(bytes);
    for (bytes, 0..) |*value, i| value.* = @truncate((i % 1024) *% 37);
    const compressed = try encode(a, bytes);
    defer a.free(compressed);
    const input: Input = .{ .bytes = compressed, .length = compressed.len };
    for ([_]usize{ 0, 1, 63, 4095, 65536, bytes.len }) |split| {
        try std.testing.expect(try equalsFromReader(input, &.{ bytes[0..split], &.{}, bytes[split..] }));
    }
    // The final byte is covered by copy tags. An equal length/hash hint is
    // insufficient: the expected history and every literal must agree.
    bytes[bytes.len - 1] ^= 1;
    try std.testing.expect(!try equalsFromReader(input, &.{bytes}));
    bytes[bytes.len - 1] ^= 1;
    const corrupt = [_]u8{ 4, 1, 0 }; // COPY_1 with zero history/offset.
    try std.testing.expectError(error.CorruptInput, equalsFromReader(Input{ .bytes = &corrupt, .length = corrupt.len }, &.{"abcd"}));
    const trailing = [_]u8{ 1, 0, 'a', 0, 'b' };
    try std.testing.expectError(error.CorruptInput, equalsFromReader(Input{ .bytes = &trailing, .length = trailing.len }, &.{"a"}));
}

test "privacy repetitive Snappy history copies preserve overlap periods and boundaries" {
    var bytes: [384]u8 = undefined;
    for (1..65) |period| {
        for ([_]usize{ 0, 1, 2, 3, 7, 15, 16, 31, 32, 63, 64, 65, 127, 257 }) |length| {
            @memset(&bytes, 0xee);
            for (0..period) |i| bytes[i] = @truncate(i * 37 + 11);
            copyOverlapping(&bytes, period, period, length);
            for (0..period + length) |i| try std.testing.expectEqual(@as(u8, @truncate((i % period) * 37 + 11)), bytes[i]);
            for (bytes[period + length ..]) |byte| try std.testing.expectEqual(@as(u8, 0xee), byte);
        }
    }
}

test "privacy bulk Snappy copy tags remain byte identical to the scalar wire encoder" {
    const Reference = struct {
        fn emit(a: Allocator, out: *std.ArrayListUnmanaged(u8), offset: usize, length: usize) !void {
            var remaining = length;
            while (remaining > 0) {
                if (remaining >= 4 and remaining <= 11 and offset <= 2047) {
                    const len3: u8 = @intCast(remaining - 4);
                    const off_hi: u8 = @truncate(offset >> 8);
                    try out.append(a, (off_hi << 5) | (len3 << 2) | tag_copy1);
                    try out.append(a, @truncate(offset));
                    return;
                } else if (offset <= 65535) {
                    const chunk = @min(remaining, 64);
                    const len6: u8 = @intCast(chunk - 1);
                    try out.append(a, (len6 << 2) | tag_copy2);
                    try out.append(a, @truncate(offset));
                    try out.append(a, @truncate(offset >> 8));
                    remaining -= chunk;
                } else {
                    const chunk = @min(remaining, 64);
                    const len6: u8 = @intCast(chunk - 1);
                    try out.append(a, (len6 << 2) | tag_copy4);
                    try out.append(a, @truncate(offset));
                    try out.append(a, @truncate(offset >> 8));
                    try out.append(a, @truncate(offset >> 16));
                    try out.append(a, @truncate(offset >> 24));
                    remaining -= chunk;
                }
            }
        }
    };
    const a = std.testing.allocator;
    var expected: std.ArrayListUnmanaged(u8) = .empty;
    defer expected.deinit(a);
    var actual: std.ArrayListUnmanaged(u8) = .empty;
    defer actual.deinit(a);
    for ([_]usize{ 1, 2047, 2048, 65535, 65536, 0xffffffff }) |offset| {
        for ([_]usize{ 0, 1, 3, 4, 7, 11, 12, 63, 64, 65, 68, 75, 127, 128, 129, 257, 1_000_000 }) |length| {
            expected.clearRetainingCapacity();
            actual.clearRetainingCapacity();
            try Reference.emit(a, &expected, offset, length);
            try emitCopy(a, &actual, offset, length);
            try std.testing.expectEqualSlices(u8, expected.items, actual.items);
        }
    }
}

test "controlled Snappy decode releases interrupted literal and copy blocks" {
    const Check = struct {
        calls: usize = 0,
        stop_at: usize = std.math.maxInt(usize),
        pub fn check(self: *@This()) !void {
            self.calls += 1;
            if (self.calls == self.stop_at) return error.QueryCanceled;
        }
    };
    const a = std.testing.allocator;
    const raw = try a.alloc(u8, 256 * 1024);
    defer a.free(raw);
    @memset(raw, 42);
    var random = std.Random.DefaultPrng.init(7);
    for ([_]bool{ false, true }) |literal| {
        if (literal) random.random().bytes(raw);
        const encoded = try encode(a, raw);
        defer a.free(encoded);
        var check: Check = .{};
        const decoded = try decodeWithControl(a, encoded, &check);
        defer a.free(decoded);
        try std.testing.expectEqualSlices(u8, raw, decoded);
        try std.testing.expect(check.calls >= 4);
        check = .{ .stop_at = 2 };
        try std.testing.expectError(error.QueryCanceled, decodeWithControl(a, encoded, &check));
        check = .{};
        try std.testing.expectError(error.CorruptInput, decodeWithControl(a, encoded[0 .. encoded.len - 1], &check));
    }
}
