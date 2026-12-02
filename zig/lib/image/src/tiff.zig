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

//! Classic strip-based TIFF, first directory (the still-image contract).
const std = @import("std");
const values = @import("image_values");
const control = @import("image_work_control");
const Allocator = std.mem.Allocator;
const Endian = std.builtin.Endian;

fn integer(comptime T: type, data: []const u8, offset: usize, order: Endian) !T {
    if (offset > data.len or data.len - offset < @sizeOf(T)) return error.InvalidTiff;
    return std.mem.readInt(T, data[offset..][0..@sizeOf(T)], order);
}

const Field = struct {
    data: []const u8,
    size: usize,
    order: Endian,

    fn at(f: Field, i: usize) !u32 {
        if (i >= f.data.len / f.size) return error.InvalidTiff;
        return if (f.size == 2) try integer(u16, f.data, i * 2, f.order) else try integer(u32, f.data, i * 4, f.order);
    }
};

const Directory = struct {
    file: []const u8,
    entries: []const u8,
    order: Endian,

    fn open(file: []const u8) !Directory {
        const order: Endian = if (std.mem.startsWith(u8, file, "II*\x00")) .little else if (std.mem.startsWith(u8, file, "MM\x00*")) .big else return error.InvalidTiff;
        const offset: usize = try integer(u32, file, 4, order);
        const count: usize = try integer(u16, file, offset, order);
        const rest = file[offset + 2 ..];
        if (count * 12 > rest.len) return error.InvalidTiff;
        return .{ .file = file, .entries = rest[0 .. count * 12], .order = order };
    }

    fn field(d: Directory, tag: u16) !?Field {
        var entries = d.entries;
        while (entries.len != 0) : (entries = entries[12..]) {
            if (try integer(u16, entries, 0, d.order) != tag) continue;
            const size: usize = switch (try integer(u16, entries, 2, d.order)) {
                3 => 2,
                4 => 4,
                else => return error.UnsupportedTiff,
            };
            const len = std.math.mul(usize, try integer(u32, entries, 4, d.order), size) catch return error.InvalidTiff;
            const start: usize = if (len <= 4) 8 else try integer(u32, entries, 8, d.order);
            const source = if (len <= 4) entries else d.file;
            if (start > source.len or len > source.len - start) return error.InvalidTiff;
            return .{ .data = source[start..][0..len], .size = size, .order = d.order };
        }
        return null;
    }

    fn scalar(d: Directory, tag: u16, fallback: u32) !u32 {
        return if (try d.field(tag)) |f| try f.at(0) else fallback;
    }
    fn dimensions(d: Directory) !values.EncodedImageInfo {
        const info = values.EncodedImageInfo{ .width = try d.scalar(256, 0), .height = try d.scalar(257, 0) };
        if (info.width == 0 or info.height == 0) return error.InvalidTiff;
        return info;
    }
};

pub fn probe(data: []const u8) !values.EncodedImageInfo {
    return (try Directory.open(data)).dimensions();
}

// TIFF LZW packs codes MSB-first and increases code width one entry early.
// Dictionary entries reference an already decoded prefix in the bounded strip.
fn unpackLzw(src: []const u8, dst: []u8) !void {
    var offsets: [4096]usize = undefined;
    var lengths: [4096]usize = undefined;
    var next: usize = 258;
    var width: u4 = 9;
    var bit: usize = 0;
    var written: usize = 0;
    var previous: ?usize = null;
    while (true) {
        if (bit % 8192 < width) try control.check();
        var code: usize = 0;
        for (0..width) |_| {
            if (bit / 8 >= src.len) return error.InvalidTiff;
            code = (code << 1) | (src[bit / 8] >> @intCast(7 - bit % 8) & 1);
            bit += 1;
        }
        if (code == 257) break;
        if (code == 256) {
            next = 258;
            previous = null;
            width = 9;
            continue;
        }
        const start = written;
        if (code < 256) {
            if (written == dst.len) return error.InvalidTiff;
            dst[written] = @intCast(code);
            written += 1;
        } else {
            if (code > next or previous == null) return error.InvalidTiff;
            const offset = if (code == next) previous.? else offsets[code];
            const length = if (code == next) written - offset + 1 else lengths[code];
            if (length > dst.len - written) return error.InvalidTiff;
            for (0..length) |i| dst[written + i] = dst[offset + i];
            written += length;
        }
        if (previous) |p| if (next < 4096) {
            offsets[next] = p;
            lengths[next] = start - p + 1;
            next += 1;
            if (width < 12 and next == (@as(usize, 1) << width) - 1) width += 1;
        };
        previous = start;
    }
    if (written != dst.len) return error.InvalidTiff;
}

fn unpack(src: []const u8, scratch: []u8, compression: u32) !void {
    const dst = scratch[0 .. scratch.len - 1]; // Inflate can consume its terminal block after filling dst.
    switch (compression) {
        1 => {
            if (src.len != dst.len) return error.InvalidTiff;
            @memcpy(dst, src);
        },
        5 => try unpackLzw(src, dst),
        8, 32946 => {
            var input: std.Io.Reader = .fixed(src);
            var output: std.Io.Writer = .fixed(scratch);
            var dec: std.compress.flate.Decompress = .init(&input, .zlib, &.{});
            _ = dec.reader.streamRemaining(&output) catch return error.InvalidTiff;
            if (output.end != dst.len or dec.container_metadata.zlib.adler != @import("antfly_hash").Adler32.hash(dst)) return error.InvalidTiff;
        },
        32773 => {
            var input = src;
            var output = dst;
            while (input.len != 0) {
                const op = input[0];
                input = input[1..];
                if (op == 128) continue;
                const count: usize = if (op < 128) @as(usize, op) + 1 else 257 - @as(usize, op);
                if (count > output.len) return error.InvalidTiff;
                if (op < 128) {
                    if (count > input.len) return error.InvalidTiff;
                    @memcpy(output[0..count], input[0..count]);
                    input = input[count..];
                } else {
                    if (input.len == 0) return error.InvalidTiff;
                    @memset(output[0..count], input[0]);
                    input = input[1..];
                }
                output = output[count..];
            }
            if (output.len != 0) return error.InvalidTiff;
        },
        else => return error.UnsupportedTiff,
    }
}

pub fn decodeRgbaLimited(a: Allocator, data: []const u8, limits: values.DecodeLimits) !values.DecodedRgba {
    const d = try Directory.open(data);
    const info = try d.dimensions();
    try limits.validate(info.width, info.height);
    const samples = try d.scalar(277, 1);
    const photo = try d.scalar(262, 0);
    const bits = try d.scalar(258, 1);
    const predictor = try d.scalar(317, 1);
    if (try d.field(339)) |formats| {
        if (formats.data.len / formats.size != samples) return error.InvalidTiff;
        for (0..samples) |i| if (try formats.at(i) != 1) return error.UnsupportedTiff;
    }
    const extra = if (samples == 4) try d.scalar(338, 0) else 0;
    if (extra > 2) return error.UnsupportedTiff;
    if (try d.scalar(284, 1) != 1 or try d.scalar(274, 1) != 1) return error.UnsupportedTiff;
    if (photo == 2) {
        if ((samples != 3 and samples != 4) or bits != 8) return error.UnsupportedTiff;
    } else if (photo > 1 or samples != 1 or (bits != 1 and bits != 2 and bits != 4 and bits != 8)) return error.UnsupportedTiff;
    if (try d.field(258)) |depths| {
        if (depths.data.len / depths.size != samples) return error.InvalidTiff;
        for (0..samples) |i| if (try depths.at(i) != bits) return error.UnsupportedTiff;
    }
    if (predictor != 1 and (predictor != 2 or bits != 8)) return error.UnsupportedTiff;
    const compression = try d.scalar(259, 1);
    const fax = compression == 3 or compression == 4;
    const fill = try d.scalar(266, 1);
    const fax_options = try d.scalar(if (compression == 3) @as(u16, 292) else 293, 0);
    if (fax) {
        if (bits != 1 or samples != 1 or (fill != 1 and fill != 2)) return error.UnsupportedTiff;
        if (if (compression == 4) fax_options != 0 else fax_options & ~@as(u32, 5) != 0) return error.UnsupportedTiff;
    } else if (fill != 1) return error.UnsupportedTiff;
    const rows = @min(info.height, try d.scalar(278, info.height));
    if (rows == 0) return error.InvalidTiff;
    const offsets = try d.field(273) orelse return error.UnsupportedTiff;
    const counts = try d.field(279) orelse return error.InvalidTiff;
    const strip_count = (info.height - 1) / rows + 1;
    if (offsets.data.len / offsets.size != strip_count or counts.data.len / counts.size != strip_count) return error.InvalidTiff;
    const stride: usize = @intCast((@as(u64, info.width) * samples * bits + 7) / 8);
    const scratch = try a.alloc(u8, stride * rows + 1);
    defer a.free(scratch);
    const rgba = try a.alloc(u8, @as(usize, info.width) * info.height * 4);
    errdefer a.free(rgba);
    var out: usize = 0;
    for (0..strip_count) |i| {
        try control.check();
        const offset = try offsets.at(i);
        const size = try counts.at(i);
        if (offset > data.len or size > data.len - offset) return error.InvalidTiff;
        const nrows = @min(rows, info.height - i * rows);
        if (fax) {
            const gray = try @import("ccitt.zig").decodeGrayAlloc(a, data[offset..][0..size], if (fill == 1) .msb else .lsb, if (compression == 4) .group4 else .group3, info.width, nrows, .{ .mixed_2d = fax_options & 1 != 0, .byte_align = fax_options & 4 != 0 });
            defer a.free(gray);
            for (gray) |sample| {
                @memset(rgba[out..][0..3], if (photo == 0) sample else 255 - sample);
                rgba[out + 3] = 255;
                out += 4;
            }
            continue;
        }
        try unpack(data[offset..][0..size], scratch[0 .. nrows * stride + 1], compression);
        for (0..nrows) |y| {
            try control.check();
            const row = scratch[y * stride ..][0..stride];
            if (predictor == 2) for (samples..stride) |j| {
                row[j] +%= row[j - samples];
            };
            for (0..info.width) |x| {
                if (photo == 2) {
                    @memcpy(rgba[out..][0..3], row[x * samples ..][0..3]);
                    const alpha = if (extra != 0) row[x * samples + 3] else 255;
                    rgba[out + 3] = alpha;
                    if (extra == 1 and alpha != 255) {
                        for (rgba[out..][0..3]) |*channel| {
                            channel.* = if (alpha == 0) 0 else @intCast(@min(255, (@as(u32, channel.*) * 255 + alpha / 2) / alpha));
                        }
                    }
                } else {
                    const mask: u8 = @intCast((@as(u16, 1) << @intCast(bits)) - 1);
                    const raw = row[x * bits / 8] >> @intCast(8 - bits - x * bits % 8) & mask;
                    const gray = raw * (255 / mask);
                    @memset(rgba[out..][0..3], if (photo == 0) 255 - gray else gray);
                    rgba[out + 3] = 255;
                }
                out += 4;
            }
        }
    }
    return .{ .rgba = rgba, .width = info.width, .height = info.height };
}

test "TIFF strip codecs and predictors share exact RGB pixels and bounded admission" {
    const a = std.testing.allocator;
    for ([_][]const u8{ @embedFile("testdata/rgb-lzw.tif"), @embedFile("testdata/rgb-deflate.tif"), @embedFile("testdata/rgb-packbits.tif") }) |data| {
        const info = try probe(data);
        try std.testing.expectEqual(@as(u32, 31), info.width);
        try std.testing.expectEqual(@as(u32, 17), info.height);
        try std.testing.expectError(error.ImageTooLarge, decodeRgbaLimited(a, data, .{ .max_pixels = 526, .max_rgba_bytes = 4096 }));
        const image = try decodeRgbaLimited(a, data, values.DecodeLimits.inference_default);
        defer a.free(image.rgba);
        for (0..17) |y| for (0..31) |x| {
            const pixel = image.rgba[4 * (y * 31 + x) ..][0..4];
            for (0..3) |c| try std.testing.expectEqual(@as(u8, @truncate(x * 31 + y * 17 + c * 53)), pixel[c]);
            try std.testing.expectEqual(@as(u8, 255), pixel[3]);
        };
        try std.testing.expectError(error.InvalidTiff, decodeRgbaLimited(a, data[0..16], values.DecodeLimits.inference_default));
    }
}

test "TIFF group four bilevel strips" {
    const a = std.testing.allocator;
    const img = try decodeRgbaLimited(a, @embedFile("testdata/bilevel-g4.tif"), values.DecodeLimits.inference_default);
    defer a.free(img.rgba);
    for (0..9) |y| for (0..16) |x| {
        const black = ((x >= 4 and x < 12) != (y % 2 == 1));
        const pixel = img.rgba[4 * (y * 16 + x) ..][0..4];
        try std.testing.expectEqual(@as(u8, if (black) 0 else 255), pixel[0]);
        try std.testing.expectEqual(@as(u8, 255), pixel[3]);
    };
}
