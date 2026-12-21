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

//! Validate OCR table geometry without materializing cell text.
const std = @import("std");
const xml = @import("ooxml.zig");
const A = std.mem.Allocator;
const markdown = @import("ocr_markdown.zig");

fn span(tag: xml.Tag, name: []const u8) !usize {
    var i = tag.name.len;
    var value: ?usize = null;
    while (i < tag.raw.len) {
        while (i < tag.raw.len and std.ascii.isWhitespace(tag.raw[i])) i += 1;
        if (i == tag.raw.len) break;
        const start = i;
        while (i < tag.raw.len and !std.ascii.isWhitespace(tag.raw[i]) and tag.raw[i] != '=') i += 1;
        if (i == start) return error.InvalidDocumentTable;
        const key = tag.raw[start..i];
        while (i < tag.raw.len and std.ascii.isWhitespace(tag.raw[i])) i += 1;
        if (i >= tag.raw.len or tag.raw[i] != '=') {
            if (std.ascii.eqlIgnoreCase(key, name)) return error.InvalidDocumentTable;
            continue;
        }
        i += 1;
        while (i < tag.raw.len and std.ascii.isWhitespace(tag.raw[i])) i += 1;
        if (i == tag.raw.len) return error.InvalidDocumentTable;
        const quote = tag.raw[i];
        const quoted = quote == '"' or quote == 39;
        i += @intFromBool(quoted);
        const begin = i;
        while (i < tag.raw.len and (if (quoted) tag.raw[i] != quote else !std.ascii.isWhitespace(tag.raw[i]))) i += 1;
        if (std.ascii.eqlIgnoreCase(key, name)) {
            for (tag.raw[begin..i]) |digit| if (!std.ascii.isDigit(digit)) return error.InvalidDocumentTable;
            const n = std.fmt.parseInt(usize, tag.raw[begin..i], 10) catch return error.InvalidDocumentTable;
            if (value != null or n == 0 or n > 65536) return error.InvalidDocumentTable;
            value = n;
        }
        i += @intFromBool(quoted);
    }
    return value orelse 1;
}

const tableOpening = markdown.tableOpening;

pub fn hasInvalidTable(a: A, bytes: []const u8) !bool {
    var found = false;
    return scanTables(a, bytes, &found);
}

pub fn scanTables(a: A, bytes: []const u8, found: *bool) !bool {
    found.* = false;
    if (tableOpening(bytes) == null and std.mem.indexOfScalar(u8, bytes, '|') == null) return false;
    var pos: usize = 0;
    while (pos < bytes.len) {
        const start = pos;
        pos = lineEnd(bytes, pos);
        const line = std.mem.trim(u8, bytes[start..pos], " \r\n\t");
        if (std.mem.startsWith(u8, line, "```") or std.mem.startsWith(u8, line, "~~~")) {
            const fence = line[0 .. line.len - std.mem.trimStart(u8, line, line[0..1]).len];
            while (pos < bytes.len) {
                const next = lineEnd(bytes, pos);
                const closing = std.mem.trim(u8, bytes[pos..next], " \r\n\t");
                pos = next;
                if (std.mem.startsWith(u8, closing, fence)) break;
            }
            continue;
        }
        const offset = tableOpening(bytes[start..pos]) orelse {
            const header = if (markdown.Grounding.parse(line)) |g| line[g.content_offset..] else line;
            if (pos == bytes.len or std.mem.indexOfScalar(u8, header, '|') == null) continue;
            const end = lineEnd(bytes, pos);
            const width = markdown.dividerWidth(bytes[pos..end]) orelse continue;
            found.* = true;
            if (width != markdown.width(header) or width > 1_000_000) return true;
            pos = end;
            var rows: usize = 1;
            while (pos < bytes.len) {
                const next = lineEnd(bytes, pos);
                const body = std.mem.trim(u8, bytes[pos..next], " \t\r\n");
                if (markdown.endsMarkdownTable(body)) break;
                rows += 1;
                if (rows > 1_000_000 / width or markdown.width(body) != width) return true;
                pos = next;
            }
            continue;
        };
        found.* = true;
        const open = start + offset;
        const close = std.ascii.findIgnoreCase(bytes[open..], "</table>") orelse return true;
        pos = open + close + "</table>".len;
        validate(a, bytes[open..pos]) catch |err| switch (err) {
            error.OutOfMemory => return err,
            else => return true,
        };
    }
    return false;
}

fn lineEnd(bytes: []const u8, start: usize) usize {
    return if (std.mem.indexOfScalarPos(u8, bytes, start, '\n')) |i| i + 1 else bytes.len;
}

fn validate(a: A, raw: []const u8) !void {
    var parser: xml.Xml = .{ .bytes = raw, .html = true };
    var occupied: std.ArrayList(usize) = .empty;
    defer occupied.deinit(a);
    var area: u64 = 0;
    var rows: usize = 0;
    var col: usize = 0;
    var in_row = false;
    var active = false;
    while (try parser.next()) |tok| switch (tok) {
        .text => |s| if (in_row and !active and !emptyTranscript(s)) return error.InvalidDocumentTable,
        .tag => |tag| {
            const name = tag.local();
            if (std.ascii.eqlIgnoreCase(name, "tr")) {
                if (active or in_row == !tag.closing or tag.empty) return error.InvalidDocumentTable;
                in_row = !tag.closing;
                if (in_row) {
                    rows += 1;
                    col = 0;
                }
            } else if (std.ascii.eqlIgnoreCase(name, "th") or std.ascii.eqlIgnoreCase(name, "td")) {
                if (!in_row) return error.InvalidDocumentTable;
                if (!tag.closing) {
                    if (active) return error.InvalidDocumentTable;
                    while (col < occupied.items.len and occupied.items[col] >= rows) col += 1;
                    const width = try span(tag, "colspan");
                    if (col + width > 65536) return error.InvalidDocumentTable;
                    if (occupied.items.len < col + width) try occupied.appendNTimes(a, 0, col + width - occupied.items.len);
                    const height = try span(tag, "rowspan");
                    // Bound cumulative span expansion as well as explicit cells.
                    area += @as(u64, height) * width;
                    if (area > 1_000_000) return error.InvalidDocumentTable;
                    for (occupied.items[col..][0..width]) |*until| {
                        if (until.* >= rows) return error.InvalidDocumentTable;
                        until.* = rows + height - 1;
                    }
                    col += width;
                }
                active = !tag.closing and !tag.empty;
            }
        },
    };
    for (occupied.items) |until| if (until > rows) return error.InvalidDocumentTable;
    if (area == 0 or area != @as(u64, rows) * occupied.items.len) return error.InvalidDocumentTable;
}

test "OCR grid requires explicit gaps and respects merged cells" {
    const a = std.testing.allocator;
    const header = "<table><tr><th>Hidden</th><th>Date</th></tr>";
    try std.testing.expect(try hasInvalidTable(a, header ++ "<tr><td>Monday</td></tr></table>"));
    try std.testing.expect(!try hasInvalidTable(a, header ++ "<tr><td></td><td>Monday</td></tr></table>"));
    try std.testing.expect(!try hasInvalidTable(a, header ++ "<tr><td colspan=2>Monday</td></tr></table>"));
    try std.testing.expect(!try hasInvalidTable(a, "<TABLE><tr><th rowspan=2>A<th>B<tr><td>C</TABLE>"));
    try std.testing.expect(try hasInvalidTable(a, "<table><tr><td rowspan=2>A</table>"));
    try std.testing.expect(try hasInvalidTable(a, header));
}

/// A model stop token alone cannot establish that a page was read.
pub fn emptyTranscript(bytes: []const u8) bool {
    // Include Unicode White_Space, control bytes and standalone BOM/zero-width spaces.
    const view = std.unicode.Utf8View.init(bytes) catch return true;
    var it = view.iterator();
    while (it.nextCodepoint()) |cp| switch (cp) {
        0...0x20, 0x7f...0xa0, 0x1680, 0x2000...0x200b, 0x2028, 0x2029, 0x202f, 0x205f, 0x3000, 0xfeff => {},
        else => return false,
    };
    return true;
}

pub fn unresolvedOcr(a: A, bytes: []const u8) !bool {
    return emptyTranscript(bytes) or try hasInvalidTable(a, bytes);
}

/// Recheck retained OCR before consuming its text. Native pages and silent
/// audio can legitimately have no transcript. Legacy plain segments have no kind.
pub fn validateReadPage(a: A, page: std.json.Value, text: []const u8) !void {
    if (page != .object) return error.InvalidDocumentArtifact;
    if (page.object.get("status")) |status| {
        if (status != .null and (status != .string or !std.mem.eql(u8, status.string, "complete"))) return error.DocumentUnresolved;
    }
    if (page.object.get("findings")) |findings| if (findings == .array) {
        for (findings.array.items) |code| {
            if (code == .string and std.mem.eql(u8, code.string, "unresolved_table_markup")) return error.DocumentUnresolved;
        }
    };
    const kind = page.object.get("kind") orelse .null;
    const origin = page.object.get("origin") orelse .null;
    if (kind == .string and std.mem.eql(u8, kind.string, "audio")) return;
    const image = kind == .string and std.mem.eql(u8, kind.string, "image");
    const transcribed = origin == .string and std.mem.eql(u8, origin.string, "transcription");
    if ((image or transcribed) and try unresolvedOcr(a, text)) return error.DocumentUnresolved;
}

test "OCR Markdown requires explicit cells and preserves escaped pipes and code" {
    const a = std.testing.allocator;
    const header = "|Hidden|Date|\n|:---|---:|\n";
    for ([_][]const u8{ "|Monday|", "Monday", "|a|b|c|", "|a\\|b|" }) |row| {
        const text = try std.mem.concat(a, u8, &.{ header, row });
        defer a.free(text);
        try std.testing.expect(try hasInvalidTable(a, text));
    }
    try std.testing.expect(try hasInvalidTable(a, "A|B\n---|---|---\n1|2|3"));
    try std.testing.expect(!try hasInvalidTable(a, header ++ "||Monday|\n|A\\|B|Tuesday|\n# Footer"));
    try std.testing.expect(!try hasInvalidTable(a, "~~~\n" ++ header ++ "|Monday|\n~~~"));
    try std.testing.expect(!try hasInvalidTable(a, "A|B\n---|---\nA|B\\\\|"));
}

test "OCR validation bounds span work and does not materialize Markdown cells" {
    const a = std.testing.allocator;
    try std.testing.expect(try hasInvalidTable(a, "<table><tr><td colspan>A</td></tr></table>"));
    try std.testing.expect(try hasInvalidTable(a, "<table><tr><td colspan=65536 rowspan=16>A</td></tr>" ++ "<tr></tr><tr></tr><tr></tr><tr></tr><tr></tr><tr></tr><tr></tr><tr></tr><tr></tr><tr></tr><tr></tr><tr></tr><tr></tr><tr></tr><tr></tr>" ++ "</table>"));
    try std.testing.expect(try hasInvalidTable(a, "Caption <table"));
    try std.testing.expect(try hasInvalidTable(a, "<table><tr><td>A</td>orphan</tr></table>"));
    try std.testing.expect(try hasInvalidTable(a, "A|B\n---|---\n|<tableau>|"));
    try std.testing.expect(!try hasInvalidTable(a, "A|B\n---|---\n|<tableau>|ok|"));
    try std.testing.expect(!try hasInvalidTable(std.testing.failing_allocator, "x|y\n---|---\n" ++ "1|2\n3|4\n"));
    try std.testing.expect(try unresolvedOcr(a, "\u{feff}\u{00a0}\u{3000}\u{200b}"));
    try std.testing.expect(!try unresolvedOcr(a, "\u{3000}文"));
}
