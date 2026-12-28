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
const Budget = @import("json_order.zig").Budget;
const invalid = error.SqlInvalidParameterValue;
const too_large = error.SqlProgramLimitExceeded;
const Format = enum { hex, base64, escape };

pub fn convertAlloc(a: std.mem.Allocator, bytes: []const u8, label: []const u8, encode: bool, limit: usize, work: *Budget) ![]u8 {
    try work.consume(label.len);
    const format: Format = inline for (std.meta.tags(Format)) |tag| {
        if (std.ascii.eqlIgnoreCase(label, @tagName(tag))) break tag;
    } else return invalid;
    try work.consume(bytes.len);
    if (!encode and format == .escape) {
        // bytea literals also recognize a hex prefix. decode(...,'escape') never does.
        if (std.mem.startsWith(u8, bytes, "\\x")) return error.SqlInvalidTextRepresentation;
        try work.consume(bytes.len);
        return @import("bytea_value.zig").parseAlloc(a, bytes, limit);
    }
    const size = if (encode) switch (format) {
        .hex => std.math.mul(usize, bytes.len, 2) catch return too_large,
        .base64 => blk: {
            const groups = bytes.len / 3 + @as(usize, @intFromBool(bytes.len % 3 != 0));
            const n = std.math.mul(usize, groups, 4) catch return too_large;
            break :blk std.math.add(usize, n, bytes.len / 57) catch return too_large;
        },
        .escape => blk: {
            var n: usize = 0;
            for (bytes) |b| n = std.math.add(usize, n, switch (b) {
                0, 128...255 => 4,
                '\\' => 2,
                else => 1,
            }) catch return too_large;
            break :blk n;
        },
    } else try decodeBytes(bytes, format, null);
    if (size > limit) return too_large;
    try work.consume(if (encode) size else bytes.len);
    const out = try a.alloc(u8, size);
    errdefer a.free(out);
    if (!encode) {
        _ = try decodeBytes(bytes, format, out);
        return out;
    }
    var pos: usize = 0;
    switch (format) {
        .hex => {
            const alphabet = "0123456789abcdef";
            for (bytes, 0..) |b, i| {
                out[2 * i] = alphabet[b >> 4];
                out[2 * i + 1] = alphabet[b & 15];
            }
        },
        .base64 => {
            var rest = bytes;
            while (rest.len >= 57) : (rest = rest[57..]) {
                _ = std.base64.standard.Encoder.encode(out[pos..][0..76], rest[0..57]);
                out[pos + 76] = '\n';
                pos += 77;
            }
            _ = std.base64.standard.Encoder.encode(out[pos..], rest);
        },
        .escape => for (bytes) |b| {
            if (b == 0 or b >= 128) {
                out[pos..][0..4].* = .{ '\\', '0' + (b >> 6), '0' + ((b >> 3) & 7), '0' + (b & 7) };
                pos += 4;
            } else {
                if (b == '\\') {
                    out[pos] = b;
                    pos += 1;
                }
                out[pos] = b;
                pos += 1;
            }
        },
    }
    return out;
}

// Validate and measure before allocating. PostgreSQL remembers the first
// padding count even when additional base64 quartets follow.
fn decodeBytes(input: []const u8, format: Format, dest: ?[]u8) !usize {
    var n: usize = 0;
    var digits: usize = 0;
    var word: u32 = 0;
    var width: usize = 3;
    for (input) |c| {
        if (c == ' ' or c == '\t' or c == '\r' or c == '\n') {
            if (format == .hex and digits != 0) return invalid;
            continue;
        }
        if (format == .hex) {
            word = (word << 4) | (std.fmt.charToDigit(c, 16) catch return invalid);
            digits += 1;
            if (digits == 2) {
                if (dest) |out| out[n] = @truncate(word);
                n += 1;
                digits = 0;
            }
        } else {
            const value: u32 = switch (c) {
                'A'...'Z' => c - 'A',
                'a'...'z' => c - 'a' + 26,
                '0'...'9' => c - '0' + 52,
                '+' => 62,
                '/' => 63,
                '=' => blk: {
                    if (width == 3) {
                        if (digits < 2) return invalid;
                        width = digits - 1;
                    }
                    break :blk 0;
                },
                else => return invalid,
            };
            word = (word << 6) | value;
            digits += 1;
            if (digits == 4) {
                if (dest) |out| {
                    out[n] = @truncate(word >> 16);
                    if (width >= 2) out[n + 1] = @truncate(word >> 8);
                    if (width == 3) out[n + 2] = @truncate(word);
                }
                n += width;
                digits = 0;
            }
        }
    }
    if (digits != 0) return invalid;
    return n;
}
