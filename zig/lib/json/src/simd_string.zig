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

const builtin = @import("builtin");
const std = @import("std");
const json = std.json;

pub fn canBorrow(has_escapes: bool, has_string_controls: bool, content: []const u8) bool {
    if (!has_string_controls and !has_escapes) return true;
    // The x86 Debug backend lowers the vector search to costly scalar work.
    if (!has_string_controls and !(builtin.mode == .debug and builtin.target.cpu.arch == .x86_64)) {
        return std.mem.indexOfScalar(u8, content, '\\') == null;
    }
    for (content) |b| {
        if (has_escapes and b == '\\') return false;
        if (b <= 0x1F) return false;
    }
    return true;
}

// Input excludes quotes. Every valid escape decodes to at most its source length.
pub fn decodeAlloc(allocator: std.mem.Allocator, direct_content: []const u8, max_value_len: usize) json.ParseError(json.Scanner)![]u8 {
    var out = std.ArrayListUnmanaged(u8).empty;
    errdefer out.deinit(allocator);
    try out.ensureTotalCapacityPrecise(allocator, direct_content.len);

    var i: usize = 0;
    while (i < direct_content.len) {
        const plain_start = i;
        while (i < direct_content.len and direct_content[i] != '\\' and direct_content[i] > 0x1F) : (i += 1) {}
        out.appendSliceAssumeCapacity(direct_content[plain_start..i]);
        if (out.items.len > max_value_len) return error.ValueTooLong;
        if (i == direct_content.len) break;

        if (direct_content[i] <= 0x1F) return error.SyntaxError;
        i += 1;
        try appendEscapeSequenceFromSlice(&out, direct_content, &i);
        if (out.items.len > max_value_len) return error.ValueTooLong;
    }

    return try out.toOwnedSlice(allocator);
}

fn appendEscapeSequenceFromSlice(
    out: *std.ArrayListUnmanaged(u8),
    content: []const u8,
    index: *usize,
) json.ParseError(json.Scanner)!void {
    if (index.* >= content.len) return error.SyntaxError;

    const b = content[index.*];
    switch (b) {
        '"', '\\', '/' => {
            out.appendAssumeCapacity(b);
            index.* += 1;
        },
        'b' => {
            out.appendAssumeCapacity(0x08);
            index.* += 1;
        },
        'f' => {
            out.appendAssumeCapacity(0x0C);
            index.* += 1;
        },
        'n' => {
            out.appendAssumeCapacity('\n');
            index.* += 1;
        },
        'r' => {
            out.appendAssumeCapacity('\r');
            index.* += 1;
        },
        't' => {
            out.appendAssumeCapacity('\t');
            index.* += 1;
        },
        'u' => {
            index.* += 1;
            const codepoint = try decodeUnicodeEscapeFromSlice(content, index);
            var buf: [4]u8 = undefined;
            const len = std.unicode.utf8Encode(codepoint, &buf) catch unreachable;
            out.appendSliceAssumeCapacity(buf[0..len]);
        },
        else => return error.SyntaxError,
    }
}

pub fn decodeUnicodeEscapeFromSlice(content: []const u8, index: *usize) json.ParseError(json.Scanner)!u21 {
    const first = try parseHexQuadFromSlice(content, index);
    if (first >= 0xD800 and first <= 0xDBFF) {
        if (index.* + 2 > content.len) return error.SyntaxError;
        if (content[index.*] != '\\' or content[index.* + 1] != 'u') return error.SyntaxError;
        index.* += 2;
        const second = try parseHexQuadFromSlice(content, index);
        if (second < 0xDC00 or second > 0xDFFF) return error.SyntaxError;

        const high_ten = @as(u21, first - 0xD800);
        const low_ten = @as(u21, second - 0xDC00);
        return 0x10000 + ((high_ten << 10) | low_ten);
    }

    if (first >= 0xDC00 and first <= 0xDFFF) return error.SyntaxError;
    return @intCast(first);
}

fn parseHexQuadFromSlice(content: []const u8, index: *usize) json.ParseError(json.Scanner)!u16 {
    if (index.* + 4 > content.len) return error.SyntaxError;

    var value: u16 = 0;
    for (content[index.* .. index.* + 4]) |c| {
        const digit: u16 = switch (c) {
            '0'...'9' => c - '0',
            'a'...'f' => c - 'a' + 10,
            'A'...'F' => c - 'A' + 10,
            else => return error.SyntaxError,
        };
        value = (value << 4) | digit;
    }
    index.* += 4;
    return value;
}
