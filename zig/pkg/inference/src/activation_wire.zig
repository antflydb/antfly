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

//! Lossless transport for little-endian F32 stage activations. Independent
//! 64 KiB blocks bound scratch on streamed workers. A block whose stored
//! length equals its raw length is sent verbatim.
const std = @import("std");
const flate = std.compress.flate;
pub const block_bytes = 64 * 1024;

pub const Scratch = struct {
    high_bytes: [block_bytes / 4]u8,
    payload: [block_bytes]u8,
    window: [flate.max_window_len]u8,

    fn compress(self: *Scratch, raw: []const u8) ![]const u8 {
        const words = raw.len / 4;
        // Huffman.init requires more than eight bytes in its output buffer.
        if (words <= 8) return raw;
        for (self.high_bytes[0..words], 0..) |*high, i| {
            @memcpy(self.payload[3 * i ..][0..3], raw[4 * i ..][0..3]);
            high.* = raw[4 * i + 3];
        }
        // Only the most significant byte has low entropy in measured F32
        // activations. Preserve the other three bytes without compressing them.
        var out: std.Io.Writer = .fixed(self.payload[3 * words .. raw.len]);
        var encoder = flate.Compress.Huffman.init(&out, &self.window, .zlib) catch return raw;
        encoder.writer.writeAll(self.high_bytes[0..words]) catch return raw;
        encoder.finish() catch return raw;
        return if (out.end < words) self.payload[0 .. 3 * words + out.end] else raw;
    }

    pub fn write(self: *Scratch, w: *std.Io.Writer, bytes: []const u8) !void {
        if (bytes.len % 4 != 0) return error.InvalidActivationShape;
        var blocks = std.mem.window(u8, bytes, block_bytes, block_bytes);
        while (blocks.next()) |raw| {
            const stored = try self.compress(raw);
            try w.writeInt(u32, @intCast(stored.len), .little);
            try w.writeAll(stored);
        }
    }

    pub fn read(self: *Scratch, r: *std.Io.Reader, bytes: []u8) !void {
        if (bytes.len % 4 != 0) return error.InvalidActivationShape;
        var offset: usize = 0;
        while (offset < bytes.len) {
            const raw = bytes[offset..][0..@min(block_bytes, bytes.len - offset)];
            const n = try r.takeInt(u32, .little);
            if (n == 0 or n > raw.len) return error.InvalidActivationBlock;
            if (n == raw.len) {
                try r.readSliceAll(raw);
            } else {
                const words = raw.len / 4;
                if (n <= 3 * words) return error.InvalidActivationBlock;
                try r.readSliceAll(self.payload[0..n]);
                var input: std.Io.Reader = .fixed(self.payload[3 * words .. n]);
                var decoder: flate.Decompress = .init(&input, .zlib, &self.window);
                try decoder.reader.readSliceAll(self.high_bytes[0..words]);
                var extra: [1]u8 = undefined;
                if (try decoder.reader.readSliceShort(&extra) != 0 or input.seek != input.end) return error.InvalidActivationBlock;
                for (self.high_bytes[0..words], 0..) |high, i| {
                    @memcpy(raw[4 * i ..][0..3], self.payload[3 * i ..][0..3]);
                    raw[4 * i + 3] = high;
                }
            }
            offset += raw.len;
        }
    }
};

test "lossless F32 wire restores compressed and verbatim blocks including NaN payloads" {
    const alloc = std.testing.allocator;
    const scratch = try alloc.create(Scratch);
    defer alloc.destroy(scratch);
    const raw = try alloc.alloc(u8, 2 * block_bytes + 4);
    defer alloc.free(raw);
    @memset(raw[0..block_bytes], 0x7f);
    var random = std.Random.DefaultPrng.init(22);
    random.random().bytes(raw[block_bytes..]);
    @memcpy(raw[2 * block_bytes ..], &[_]u8{ 0x37, 0, 0xc0, 0x7f });
    var out: std.Io.Writer.Allocating = .init(alloc);
    defer out.deinit();
    try scratch.write(&out.writer, raw);
    const stored = out.written();
    const first = std.mem.readInt(u32, stored[0..4], .little);
    try std.testing.expect(first < block_bytes);
    try std.testing.expectEqual(block_bytes, std.mem.readInt(u32, stored[4 + first ..][0..4], .little));
    var in: std.Io.Reader = .fixed(stored);
    const result = try alloc.alloc(u8, raw.len);
    defer alloc.free(result);
    try scratch.read(&in, result);
    try std.testing.expectEqualSlices(u8, raw, result);
    var bad_input: std.Io.Reader = .fixed(&.{ 5, 0, 0, 0 });
    try std.testing.expectError(error.InvalidActivationBlock, scratch.read(&bad_input, result[0..4]));
}
