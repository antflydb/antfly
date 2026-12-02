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
const antfly_image = @import("antfly_image");

test {
    std.testing.refAllDecls(antfly_image);
}

test "CCITT Group 3 accepts zero fill before row end markers" {
    // Two white/black striped rows. EOLs have 4, 8, and 4 leading fill bits;
    // row codes are white(2), black(2), white(2), black(2).
    const encoded = [_]u8{ 0x00, 0x01, 0x7d, 0xf0, 0x00, 0x01, 0x7d, 0xf0, 0x00, 0x10 };
    const pixels = try antfly_image.ccitt.decodeGrayAlloc(std.testing.allocator, &encoded, .msb, .group3, 8, 2, .{});
    defer std.testing.allocator.free(pixels);
    try std.testing.expectEqualSlices(u8, &.{
        255, 255, 0, 0, 255, 255, 0, 0,
        255, 255, 0, 0, 255, 255, 0, 0,
    }, pixels);
}

test "CCITT Group 3 rejects short or unterminated end markers" {
    const alloc = std.testing.allocator;
    try std.testing.expectError(error.MissingCcittEol, antfly_image.ccitt.decodeGrayAlloc(alloc, &.{0x01}, .msb, .group3, 8, 1, .{}));
    try std.testing.expectError(error.EndOfStream, antfly_image.ccitt.decodeGrayAlloc(alloc, &.{ 0, 0, 0 }, .msb, .group3, 8, 1, .{}));
}

test "adaptive OCR retains full resolution at the exact WebP cap and remembers only a routing hint" {
    const alloc = std.testing.allocator;
    const width = 256;
    const raw = try alloc.alloc(u8, width * width * 4);
    defer alloc.free(raw);
    var rng = std.Random.DefaultPrng.init(42);
    for (0..width * width) |i| {
        const v = rng.random().int(u8);
        raw[i * 4 ..][0..4].* = .{ v, v, v, 255 };
    }
    const lossless = try antfly_image.ocr_transport.encode(.webp, null, alloc, alloc, width, width, raw, raw.len, .{});
    defer alloc.free(lossless.bytes);
    const cap = lossless.bytes.len;
    try std.testing.expectError(error.ImageTooLarge, antfly_image.ocr_transport.encode(.png, null, alloc, alloc, width, width, raw, cap, .{}));
    var slot: u32 = 0;
    for (0..2) |_| {
        const page = try antfly_image.ocr_transport.encode(.adaptive, &slot, alloc, alloc, width, width, raw, cap, .{});
        defer alloc.free(page.bytes);
        try std.testing.expect(page.webp);
        try std.testing.expectEqualSlices(u8, lossless.bytes, page.bytes);
        try std.testing.expect(slot & 1 != 0);
    }
    // A stale or colliding cache entry may prefer PNG. Its real overflow must
    // retry the advertised lossless representation at the original resolution.
    slot &= ~@as(u32, 1);
    const fallback = try antfly_image.ocr_transport.encode(.adaptive, &slot, alloc, alloc, width, width, raw, cap, .{});
    defer alloc.free(fallback.bytes);
    try std.testing.expect(fallback.webp);
    try std.testing.expectEqualSlices(u8, lossless.bytes, fallback.bytes);
    try std.testing.expect(slot & 1 != 0);
    try std.testing.expectError(error.ImageTooLarge, antfly_image.ocr_transport.encode(.adaptive, &slot, alloc, alloc, width, width, raw, cap - 1, .{}));
    const cheap = try antfly_image.ocr_transport.encode(.adaptive, &slot, alloc, alloc, width, width, raw, raw.len, .{});
    defer alloc.free(cheap.bytes);
    try std.testing.expect(!cheap.webp);
    const canceled = struct {
        fn check(_: ?*const anyopaque) bool {
            return true;
        }
    };
    try std.testing.expectError(error.Canceled, antfly_image.ocr_transport.encode(.adaptive, &slot, alloc, alloc, width, width, raw, cap, .{ .is_cancelled_fn = canceled.check }));
}

test "bounded lossless WebP preserves every RGBA byte across borders, prefix alphabets and long copies" {
    const a = std.testing.allocator;
    const width = 513;
    const height = 11;
    const raw = try a.alloc(u8, width * height * 4);
    defer a.free(raw);
    @memset(raw, 0x80);
    var random = std.Random.DefaultPrng.init(12);
    random.random().bytes(raw[0 .. width * 4 + 4]);
    raw[3] = 0;
    raw[raw.len - 4 ..][0..4].* = .{ 1, 2, 3, 0 };
    const encoded = try antfly_image.webp_encode.encodeRgba(a, width, height, raw, raw.len, .{});
    defer a.free(encoded);
    const decoded = try antfly_image.webp.decodeRgba(a, encoded);
    defer a.free(decoded.rgba);
    try std.testing.expectEqualSlices(u8, raw, decoded.rgba);
    try std.testing.expectError(error.ImageTooLarge, antfly_image.webp_encode.encodeRgba(std.testing.failing_allocator, width, height, raw, encoded.len - 1, .{}));
    const exact = try antfly_image.webp_encode.encodeRgba(a, width, height, raw, encoded.len, .{});
    defer a.free(exact);
    try std.testing.expectEqualSlices(u8, encoded, exact);
}

test "TIFF strip codecs and predictors share exact RGB pixels and bounded admission" {
    const a = std.testing.allocator;
    for ([_][]const u8{ @embedFile("src/testdata/rgb-lzw.tif"), @embedFile("src/testdata/rgb-deflate.tif"), @embedFile("src/testdata/rgb-packbits.tif") }) |data| {
        const info = try antfly_image.inspectEncoded(data);
        try std.testing.expectEqual(@as(u32, 31), info.width);
        try std.testing.expectEqual(@as(u32, 17), info.height);
        try std.testing.expectError(error.ImageTooLarge, antfly_image.decodeStillRgbaLimited(a, data, .{ .max_pixels = 526, .max_rgba_bytes = 4096 }));
        const image = try antfly_image.decodeStillRgbaLimited(a, data, antfly_image.DecodeLimits.inference_default);
        defer a.free(image.rgba);
        for (0..17) |y| for (0..31) |x| {
            const pixel = image.rgba[4 * (y * 31 + x) ..][0..4];
            for (0..3) |c| try std.testing.expectEqual(@as(u8, @truncate(x * 31 + y * 17 + c * 53)), pixel[c]);
            try std.testing.expectEqual(@as(u8, 255), pixel[3]);
        };
        try std.testing.expectError(error.InvalidImageEncoding, antfly_image.decodeStillRgbaLimited(a, data[0..16], antfly_image.DecodeLimits.inference_default));
    }
}

test "TIFF Group 3 and Group 4 bilevel strips" {
    const a = std.testing.allocator;
    for ([_][]const u8{ @embedFile("src/testdata/bilevel-g4.tif"), @embedFile("src/testdata/bilevel-g3.tif") }) |data| {
        const img = try antfly_image.decodeStillRgbaLimited(a, data, antfly_image.DecodeLimits.inference_default);
        defer a.free(img.rgba);
        for (0..9) |y| for (0..16) |x| {
            const black = ((x >= 4 and x < 12) != (y % 2 == 1));
            const pixel = img.rgba[4 * (y * 16 + x) ..][0..4];
            try std.testing.expectEqual(@as(u8, if (black) 0 else 255), pixel[0]);
            try std.testing.expectEqual(@as(u8, 255), pixel[3]);
        };
    }
}
