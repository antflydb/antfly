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
const png = @import("antfly_image").png;

extern fn benchEncodeExactWebp(rgba: [*]const u8, width: u32, height: u32, method: c_int) usize;

extern fn WebPDecodeRGBAInto(data: [*]const u8, size: usize, out: [*]u8, out_size: usize, stride: c_int) ?[*]u8;

pub fn main(init: std.process.Init) !void {
    var args = try std.process.Args.Iterator.initAllocator(init.minimal.args, init.gpa);
    defer args.deinit();
    _ = args.next();
    const Codec = enum { png, webp, native_webp, verify_native, adaptive };
    const codec = std.meta.stringToEnum(Codec, args.next() orelse "") orelse return error.ExpectedPngOrWebp;
    const width = try std.fmt.parseInt(u32, args.next() orelse return error.ExpectedWidth, 10);
    const height = try std.fmt.parseInt(u32, args.next() orelse return error.ExpectedHeight, 10);
    const path = args.next() orelse return error.ExpectedRawRgbaFile;
    const iterations = try std.fmt.parseInt(u32, args.next() orelse "3", 10);
    const method = if (codec == .webp) try std.fmt.parseInt(u8, args.next() orelse "4", 10) else 0;
    const cap = if (codec == .adaptive) try std.fmt.parseInt(usize, args.next() orelse "8388608", 10) else 0;
    if (method > 6) return error.InvalidWebpMethod;
    if (args.next() != null or iterations == 0 or width == 0 or height == 0 or width > 16383 or height > 16383) return error.InvalidArguments;
    const size = @as(usize, width) * height * 4;
    const pixels = try std.Io.Dir.cwd().readFileAlloc(init.io, path, init.gpa, .limited(size + 1));
    defer init.gpa.free(pixels);
    if (pixels.len != size) return error.InvalidRaster;
    if (codec == .verify_native) {
        const encoded = try @import("antfly_image").webp_encode.encodeRgba(init.gpa, width, height, pixels, std.math.maxInt(usize), .{});
        defer init.gpa.free(encoded);
        const decoded = try init.gpa.alloc(u8, size);
        defer init.gpa.free(decoded);
        if (WebPDecodeRGBAInto(encoded.ptr, encoded.len, decoded.ptr, decoded.len, @intCast(width * 4)) == null or !std.mem.eql(u8, decoded, pixels)) return error.LosslessVerificationFailed;
        std.debug.print("verified {d} RGBA bytes with the reference decoder\n", .{size});
        return;
    }
    for (0..iterations) |_| {
        const start = std.Io.Clock.awake.now(init.io);
        var format: []const u8 = @tagName(codec);
        const bytes = switch (codec) {
            .verify_native => unreachable,
            .png => size: {
                const output = try png.encodeRgba(init.gpa, width, height, pixels);
                defer init.gpa.free(output);
                break :size output.len;
            },
            .adaptive => size: {
                const page = @import("antfly_image").ocr_transport.encode(.adaptive, null, init.gpa, init.gpa, width, height, pixels, cap, .{}) catch |err| switch (err) {
                    error.ImageTooLarge => {
                        format = "over-limit";
                        break :size 0;
                    },
                    else => return err,
                };
                defer init.gpa.free(page.bytes);
                format = if (page.webp) "webp" else "png";
                break :size page.bytes.len;
            },
            .native_webp => size: {
                const encoded = try @import("antfly_image").webp_encode.encodeRgba(init.gpa, width, height, pixels, std.math.maxInt(usize), .{});
                defer init.gpa.free(encoded);
                break :size encoded.len;
            },
            .webp => benchEncodeExactWebp(pixels.ptr, width, height, method),
        };
        if (bytes == 0 and codec != .adaptive) return error.EncodingFailed;
        const elapsed = std.Io.Clock.awake.now(init.io).nanoseconds - start.nanoseconds;
        if (codec == .adaptive) std.debug.print("adaptive {d} {d} {s}\n", .{ bytes, elapsed, format }) else std.debug.print("{s} {d} {d}\n", .{ @tagName(codec), bytes, elapsed });
    }
}
