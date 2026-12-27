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

//! OCR Markdown rows use explicit blanks. Count cells before allocating
//! a grid so a missing delimiter cannot shift all subsequent values.
const std = @import("std");
const trim = std.mem.trim;
const ws = " \t\r\n";

pub const Row = struct {
    rest: ?[]const u8,

    pub fn init(line: []const u8) Row {
        var body = trim(u8, line, ws);
        if (body.len == 0) return .{ .rest = null };
        if (body[0] == '|') body = body[1..];
        return .{ .rest = body };
    }

    pub fn next(self: *Row) ?[]const u8 {
        const body = self.rest orelse return null;
        var i: usize = 0;
        while (i < body.len) : (i += 1) {
            if (body[i] == '\\' and i + 1 < body.len) {
                i += 1;
                continue;
            }
            if (body[i] == '|') {
                self.rest = if (i + 1 == body.len) null else body[i + 1 ..];
                return trim(u8, body[0..i], ws);
            }
        }
        self.rest = null;
        return trim(u8, body, ws);
    }
};

pub fn width(line: []const u8) usize {
    var row = Row.init(line);
    var n: usize = 0;
    while (row.next() != null) n += 1;
    return n;
}

pub fn dividerWidth(line: []const u8) ?usize {
    var row = Row.init(line);
    var n: usize = 0;
    while (row.next()) |field| {
        const dashes = trim(u8, field, ":");
        if (dashes.len == 0 or !std.mem.allEqual(u8, dashes, '-')) return null;
        n += 1;
    }
    return if (n == 0) null else n;
}

pub fn tableOpening(bytes: []const u8) ?usize {
    var pos: usize = 0;
    while (std.ascii.findIgnoreCase(bytes[pos..], "<table")) |offset| {
        pos += offset + "<table".len;
        if (pos == bytes.len or bytes[pos] == '>' or bytes[pos] == '/' or std.ascii.isWhitespace(bytes[pos])) return pos - "<table".len;
    }
    return null;
}

// A pipe-less line is a one-cell body row until a new block begins.
pub fn endsMarkdownTable(line: []const u8) bool {
    if (line.len == 0 or line[0] == '>' or Grounding.parse(line) != null) return true;
    if (tableOpening(line) != null or std.mem.startsWith(u8, line, "\x60\x60\x60") or std.mem.startsWith(u8, line, "~~~")) return true;
    if (line[0] == '#') {
        const tail = std.mem.trimStart(u8, line, "#");
        if (line.len - tail.len <= 6 and (tail.len == 0 or std.ascii.isWhitespace(tail[0]))) return true;
    }
    if (line[0] == '-' or line[0] == '*' or line[0] == '+') {
        if (line.len == 1 or std.ascii.isWhitespace(line[1])) return true;
    }
    if (line.len >= 3 and (line[0] == '-' or line[0] == '*' or line[0] == '_') and std.mem.allEqual(u8, line, line[0])) return true;
    var digits: usize = 0;
    while (digits < line.len and std.ascii.isDigit(line[digits])) digits += 1;
    return digits > 0 and digits <= 9 and digits + 1 < line.len and (line[digits] == '.' or line[digits] == ')') and std.ascii.isWhitespace(line[digits + 1]);
}

pub const Grounding = struct {
    label: []const u8,
    box: [4]u16,
    content_offset: usize,
    pub fn parse(input: []const u8) ?Grounding {
        if (!std.mem.startsWith(u8, input, "![")) return null;
        const end = (std.mem.indexOfScalar(u8, input, ')') orelse return null) + 1;
        if (end < input.len and !std.ascii.isWhitespace(input[end])) return null;
        const line = input[0..end];
        const split = std.mem.indexOf(u8, line, "](") orelse return null;
        const label = line[2..split];
        if (label.len == 0) return null;
        var parts = std.mem.splitScalar(u8, line[split + 2 .. line.len - 1], ',');
        var box: [4]u16 = undefined;
        for (&box) |*v| {
            v.* = std.fmt.parseInt(u16, trim(u8, parts.next() orelse return null, ws), 10) catch return null;
            if (v.* > 1000) return null;
        }
        if (parts.next() != null or box[0] > box[2] or box[1] > box[3]) return null;
        return .{ .label = label, .box = box, .content_offset = input.len - std.mem.trimStart(u8, input[end..], ws).len };
    }
};

test "inline grounding ends a Markdown table without consuming the footer" {
    try std.testing.expect(endsMarkdownTable("![footer+](100,900,990,980) A0001"));
    try std.testing.expect(!endsMarkdownTable("![footer](100,900,990,980)invalid"));
    try std.testing.expect(!endsMarkdownTable("![image](file.png) caption"));
}
