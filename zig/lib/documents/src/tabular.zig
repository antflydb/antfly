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

//! Source-preserving document structure. Parsed values borrow the caller's arena.
const std = @import("std");
const types = @import("types.zig");
const xml = @import("ooxml.zig");
const A = std.mem.Allocator;
const Table = types.Table;
const Cell = types.Cell;
const trim = std.mem.trim;
const ws = " \t\r\n";
const max_cells = 1_000_000;

pub const Block = types.MarkupBlock;

pub const Structure = struct {
    tables: []const Table = &.{},
    blocks: []const Block = &.{},
    findings: []const []const u8 = &.{},
};

const CsvField = struct { row: usize, column: usize, raw: []const u8, escaped: bool };
const CsvReader = struct {
    bytes: []const u8,
    pos: usize = 0,
    row: usize = 0,
    column: usize = 0,
    done: bool = false,

    fn next(self: *CsvReader) !?CsvField {
        if (self.done or self.bytes.len == 0) return null;
        const bytes = self.bytes;
        var start = self.pos;
        var end = start;
        var escaped = false;
        if (start < bytes.len and bytes[start] == '"') {
            start += 1;
            self.pos = start;
            while (true) {
                end = std.mem.indexOfScalarPos(u8, bytes, self.pos, '"') orelse return error.InvalidCsv;
                self.pos = end + 1;
                if (self.pos == bytes.len or bytes[self.pos] != '"') break;
                escaped = true;
                self.pos += 1;
            }
        } else {
            while (self.pos < bytes.len and std.mem.indexOfScalar(u8, ",\r\n", bytes[self.pos]) == null) : (self.pos += 1) {
                if (bytes[self.pos] == '"') return error.InvalidCsv;
            }
            end = self.pos;
        }
        const field: CsvField = .{ .row = self.row, .column = self.column, .raw = bytes[start..end], .escaped = escaped };
        if (self.pos == bytes.len) {
            self.done = true;
        } else switch (bytes[self.pos]) {
            ',' => {
                self.pos += 1;
                self.column += 1;
            },
            '\r', '\n' => {
                if (bytes[self.pos] == '\r') self.pos += 1;
                if (self.pos < bytes.len and bytes[self.pos] == '\n') self.pos += 1;
                self.done = self.pos == bytes.len;
                self.row += 1;
                self.column = 0;
            },
            else => return error.InvalidCsv,
        }
        return field;
    }
};

pub fn csv(a: A, input: []const u8, header: bool) !Structure {
    const bytes = if (std.mem.startsWith(u8, input, "\xef\xbb\xbf")) input[3..] else input;
    var reader: CsvReader = .{ .bytes = bytes };
    var count: usize = 0;
    var rows: usize = 0;
    var columns: usize = 0;
    // Count before allocating cells so oversized files can still publish text
    // even when the enrichment worker has a small working-set allowance.
    while (try reader.next()) |field| {
        if (count == max_cells) return .{ .findings = &.{"csv_cell_limit_exceeded"} };
        count += 1;
        rows = field.row + 1;
        columns = @max(columns, field.column + 1);
    }
    if (count == 0) return .{};
    reader = .{ .bytes = bytes };
    const cells = try a.alloc(Cell, count);
    for (cells) |*cell| {
        const field = (try reader.next()).?;
        cell.* = .{ .row = field.row, .column = field.column, .header = if (header and field.row == 0) true else null, .text = if (field.escaped) try std.mem.replaceOwned(u8, a, field.raw, "\"\"", "\"") else field.raw };
    }
    const tables = try a.alloc(Table, 1);
    tables[0] = .{ .id = 0, .rows = rows, .columns = columns, .cells = cells };
    return .{ .tables = tables };
}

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
        if (i >= tag.raw.len or tag.raw[i] != '=') continue;
        i += 1;
        while (i < tag.raw.len and std.ascii.isWhitespace(tag.raw[i])) i += 1;
        if (i == tag.raw.len) return error.InvalidDocumentTable;
        const quote = tag.raw[i];
        const quoted = quote == '"' or quote == 39;
        i += @intFromBool(quoted);
        const begin = i;
        while (i < tag.raw.len and (if (quoted) tag.raw[i] != quote else !std.ascii.isWhitespace(tag.raw[i]))) i += 1;
        if (std.ascii.eqlIgnoreCase(key, name)) {
            const n = std.fmt.parseInt(usize, tag.raw[begin..i], 10) catch return error.InvalidDocumentTable;
            if (value != null or n == 0 or n > 65536) return error.InvalidDocumentTable;
            value = n;
        }
        i += @intFromBool(quoted);
    }
    return value orelse 1;
}

fn htmlTable(a: A, raw: []const u8, id: usize, origin: types.Origin) !Table {
    var parser: xml.Xml = .{ .bytes = raw, .html = true };
    var cells: std.ArrayList(Cell) = .empty;
    // Each entry is the first free row for that column, including merged headers.
    var occupied: std.ArrayList(usize) = .empty;
    var rows: usize = 0;
    var col: usize = 0;
    var in_row = false;
    var active: ?Cell = null;
    var content: std.ArrayList(u8) = .empty;
    while (try parser.next()) |tok| switch (tok) {
        .text => |s| if (active != null) {
            const normalized = if (std.mem.indexOf(u8, s, "&nbsp;") != null) try std.mem.replaceOwned(u8, a, s, "&nbsp;", "&#160;") else s;
            try content.appendSlice(a, try xml.decodedText(a, normalized));
        },
        .tag => |tag| {
            const name = tag.local();
            if (std.ascii.eqlIgnoreCase(name, "tr")) {
                if (active != null or in_row == !tag.closing or tag.empty) return error.InvalidDocumentTable;
                in_row = !tag.closing;
                if (in_row) {
                    rows += 1;
                    col = 0;
                }
            } else if (std.ascii.eqlIgnoreCase(name, "th") or std.ascii.eqlIgnoreCase(name, "td")) {
                if (!in_row) return error.InvalidDocumentTable;
                if (!tag.closing) {
                    if (active != null or cells.items.len >= max_cells) return error.InvalidDocumentTable;
                    while (col < occupied.items.len and occupied.items[col] >= rows) col += 1;
                    const width = try span(tag, "colspan");
                    if (col + width > 65536) return error.InvalidDocumentTable;
                    if (occupied.items.len < col + width) try occupied.appendNTimes(a, 0, col + width - occupied.items.len);
                    const height = try span(tag, "rowspan");
                    for (occupied.items[col..][0..width]) |*until| {
                        if (until.* >= rows) return error.InvalidDocumentTable;
                        until.* = rows + height - 1;
                    }
                    active = .{ .row = rows - 1, .column = col, .text = "", .row_span = height, .column_span = width, .header = if (std.ascii.eqlIgnoreCase(name, "th")) true else null };
                    col += width;
                }
                if (tag.closing or tag.empty) {
                    var cell = active orelse return error.InvalidDocumentTable;
                    cell.text = content.items;
                    try cells.append(a, cell);
                    active = null;
                    content = .empty;
                }
            } else if (std.ascii.eqlIgnoreCase(name, "br") and active != null and !tag.closing) try content.append(a, '\n');
        },
    };
    const table: Table = .{ .id = id, .rows = rows, .columns = occupied.items.len, .cells = cells.items, .origin = origin };
    try table.validate();
    return table;
}

/// Completed image-reader text and retained OCR units share the same format,
/// regardless of the model name or deployment alias.
pub const TextFormat = enum {
    plain,
    ocr_markup,

    pub fn structure(self: TextFormat, a: A, bytes: []const u8) !Structure {
        return switch (self) {
            .plain => .{},
            .ocr_markup => transcription(a, bytes),
        };
    }
};

pub fn reportAlloc(allocator: A, bytes: []const u8) ![]u8 {
    var arena = std.heap.ArenaAllocator.init(allocator);
    defer arena.deinit();
    const structure = try TextFormat.ocr_markup.structure(arena.allocator(), bytes);
    return std.json.Stringify.valueAlloc(allocator, .{ .text = bytes, .tables = structure.tables, .blocks = structure.blocks, .findings = structure.findings }, .{ .emit_null_optional_fields = false });
}

fn lineEnd(bytes: []const u8, start: usize) usize {
    return if (std.mem.indexOfScalarPos(u8, bytes, start, '\n')) |end| end + 1 else bytes.len;
}

fn markdownRow(a: A, line: []const u8) ![]const []const u8 {
    var body = trim(u8, line, ws);
    if (body.len == 0) return &.{};
    if (body[0] == '|') body = body[1..];
    if (std.mem.endsWith(u8, body, "|") and !std.mem.endsWith(u8, body, "\\|")) body = body[0 .. body.len - 1];
    var fields: std.ArrayList([]const u8) = .empty;
    var start: usize = 0;
    var i: usize = 0;
    while (i <= body.len) : (i += 1) {
        if (i < body.len and body[i] == '\\' and i + 1 < body.len) {
            i += 1;
            continue;
        }
        if (i < body.len and body[i] != '|') continue;
        const field = trim(u8, body[start..i], ws);
        try fields.append(a, if (std.mem.indexOf(u8, field, "\\|") != null) try std.mem.replaceOwned(u8, a, field, "\\|", "|") else field);
        start = i + 1;
    }
    return fields.items;
}

// A pipe-less line is a one-cell body row until a new block begins.
fn endsMarkdownTable(line: []const u8) bool {
    if (line.len == 0 or line[0] == '>' or Grounding.parse(line) != null) return true;
    if (std.ascii.findIgnoreCase(line, "<table") != null or std.mem.startsWith(u8, line, "\x60\x60\x60") or std.mem.startsWith(u8, line, "~~~")) return true;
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

fn separator(fields: []const []const u8) bool {
    if (fields.len == 0) return false;
    for (fields) |field| {
        const dashes = trim(u8, field, ":");
        if (dashes.len == 0 or !std.mem.allEqual(u8, dashes, '-')) return false;
    }
    return true;
}

fn appendRow(a: A, cells: *std.ArrayList(Cell), fields: []const []const u8, width: usize, row: usize) !void {
    if (width > max_cells - cells.items.len) return error.DocumentRegionLimitExceeded;
    for (0..width) |col| try cells.append(a, .{ .row = row, .column = col, .text = if (col < fields.len) fields[col] else "", .header = if (row == 0) true else null });
}

const Grounding = struct {
    label: []const u8,
    box: [4]u16,
    fn parse(line: []const u8) ?Grounding {
        if (!std.mem.startsWith(u8, line, "![") or !std.mem.endsWith(u8, line, ")")) return null;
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
        return .{ .label = label, .box = box };
    }
};

pub fn transcription(a: A, bytes: []const u8) !Structure {
    var tables: std.ArrayList(Table) = .empty;
    var blocks: std.ArrayList(Block) = .empty;
    var pos: usize = 0;
    var malformed = false;
    var grounding: ?Grounding = null;
    while (pos < bytes.len) {
        const start = pos;
        pos = lineEnd(bytes, pos);
        const line = trim(u8, bytes[start..pos], ws);
        if (line.len == 0) continue;
        if (Grounding.parse(line)) |marker| {
            grounding = marker;
            continue;
        }
        var block: Block = .{ .start = start, .end = pos, .kind = .paragraph };
        const label = if (grounding) |g| std.mem.trimEnd(u8, g.label, "+") else "";
        if (grounding) |g| {
            block.grounding_label = g.label;
            block.bbox_1000 = g.box;
        }
        const origin: types.Origin = if (std.mem.eql(u8, label, "chart")) .interpretation else .transcription;
        if (std.mem.startsWith(u8, line, "\x60\x60\x60") or std.mem.startsWith(u8, line, "~~~")) {
            const fence = line[0 .. line.len - std.mem.trimStart(u8, line, line[0..1]).len];
            while (pos < bytes.len) {
                const next = lineEnd(bytes, pos);
                const closing = trim(u8, bytes[pos..next], ws);
                pos = next;
                if (std.mem.startsWith(u8, closing, fence)) break;
            }
            block.kind = .code;
        } else if (std.ascii.findIgnoreCase(bytes[start..pos], "<table")) |offset| {
            const open = start + offset;
            if (trim(u8, bytes[start..open], ws).len != 0) try blocks.append(a, .{ .kind = .paragraph, .start = start, .end = open });
            block.start = open;
            if (std.ascii.findIgnoreCase(bytes[open..], "</table>")) |close| {
                pos = open + close + "</table>".len;
                if (htmlTable(a, bytes[open..pos], tables.items.len, origin)) |table| {
                    block.kind = .table;
                    block.table_id = table.id;
                    try tables.append(a, table);
                } else |err| switch (err) {
                    error.OutOfMemory => return err,
                    else => malformed = true,
                }
            } else {
                malformed = true;
                pos = bytes.len;
            }
        } else if (pos < bytes.len and std.mem.indexOfScalar(u8, line, '|') != null and separator(try markdownRow(a, bytes[pos..lineEnd(bytes, pos)]))) {
            const header = try markdownRow(a, line);
            const divider = try markdownRow(a, bytes[pos..lineEnd(bytes, pos)]);
            const valid = divider.len == header.len;
            pos = lineEnd(bytes, pos);
            var cells: std.ArrayList(Cell) = .empty;
            try appendRow(a, &cells, header, header.len, 0);
            var rows: usize = 1;
            while (pos < bytes.len) {
                const next = lineEnd(bytes, pos);
                const body_line = trim(u8, bytes[pos..next], ws);
                if (endsMarkdownTable(body_line)) break;
                const fields = try markdownRow(a, body_line);
                try appendRow(a, &cells, fields, header.len, rows);
                rows += 1;
                pos = next;
            }
            if (valid) {
                block.kind = .table;
                block.table_id = tables.items.len;
                try tables.append(a, .{ .id = tables.items.len, .rows = rows, .columns = header.len, .cells = cells.items, .origin = origin });
            } else malformed = true;
        } else if (line[0] == '#' or std.mem.eql(u8, label, "title")) {
            block.kind = .heading;
        } else if (std.mem.eql(u8, label, "list") or std.mem.startsWith(u8, line, "- ") or std.mem.startsWith(u8, line, "* ") or std.mem.startsWith(u8, line, "+ ") or (std.ascii.isDigit(line[0]) and std.mem.indexOf(u8, line, ". ") != null)) block.kind = .list;
        block.end = pos;
        if (grounding == null and blocks.items.len > 0 and (block.kind == .paragraph or block.kind == .list)) {
            const last = &blocks.items[blocks.items.len - 1];
            if (last.kind == block.kind and last.grounding_label == null and last.end == block.start) {
                last.end = block.end;
                continue;
            }
        }
        try blocks.append(a, block);
        grounding = null;
    }
    return .{ .tables = tables.items, .blocks = blocks.items, .findings = if (malformed) &.{"unresolved_table_markup"} else &.{} };
}

test "CSV preserves literals, duplicates, quoting and trailing cells" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const result = try csv(arena.allocator(), "A,A,,\r\n0012,\"a,\"\"b\r\nc\",,\r\n", true);
    const table = result.tables[0];
    try std.testing.expectEqual(@as(usize, 8), table.cells.len);
    try std.testing.expectEqualStrings("0012", table.cells[4].text);
    try std.testing.expectEqualStrings("a,\"b\r\nc", table.cells[5].text);
    try std.testing.expectEqualStrings("", table.cells[7].text);
}

test "transcription keeps merged cells, interpreted charts, ordered references and findings" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const result = try transcription(arena.allocator(), "# Sales\n<table><tr><th rowspan=\"2\">A</th><td></td></tr><tr><td>0012</td></tr></table>\n![chart](0,0,10,10)\n|X|Y|\n|---|---|\n|1|2|\n<table><tr></table>");
    try std.testing.expectEqual(@as(usize, 2), result.tables.len);
    try std.testing.expectEqual(@as(usize, 1), result.tables[0].cells[2].column);
    try std.testing.expectEqualStrings("0012", result.tables[0].cells[2].text);
    try std.testing.expectEqual(types.Origin.interpretation, result.tables[1].origin);
    try std.testing.expectEqualStrings("unresolved_table_markup", result.findings[0]);
}

test "HTML void elements, unquoted spans and inline tables retain source boundaries" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const text = "Before <TABLE><tr><TH COLSPAN=2>one<br>two&nbsp;</th></tr></table> after";
    const report = try transcription(arena.allocator(), text);
    try std.testing.expectEqualStrings("one\ntwo\xc2\xa0", report.tables[0].cells[0].text);
    try std.testing.expectEqual(@as(usize, 2), report.tables[0].columns);
    try std.testing.expectEqual(@as(usize, 3), report.blocks.len);
    try std.testing.expectEqualStrings("Before ", text[report.blocks[0].start..report.blocks[0].end]);
}

test "plain markup preserves paragraphs, list and grounded region without inventing tables" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const report = try transcription(arena.allocator(), "![title](1,2,300,40)\nInventory\n\nNotes on\ntwo lines\n\n- first\n- second\n");
    try std.testing.expectEqual(@as(usize, 0), report.tables.len);
    try std.testing.expectEqual(@as(usize, 3), report.blocks.len);
    try std.testing.expectEqual(.heading, report.blocks[0].kind);
    try std.testing.expectEqual([4]u16{ 1, 2, 300, 40 }, report.blocks[0].bbox_1000.?);
    try std.testing.expectEqual(.list, report.blocks[2].kind);
}

test "Markdown table body rows use header width and preserve the source" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const source = "|SKU|Qty|\n|---|---|\n|0012|\n|0013|4|surplus|\n0014\n";
    const result = try transcription(arena.allocator(), source);
    try std.testing.expectEqual(@as(usize, 0), result.findings.len);
    const grid = result.tables[0];
    try std.testing.expectEqual(@as(usize, 8), grid.cells.len);
    try std.testing.expectEqualStrings("", grid.cells[3].text);
    try std.testing.expectEqualStrings("4", grid.cells[5].text);
    try std.testing.expectEqualStrings("0014", grid.cells[6].text);
    try std.testing.expectEqualStrings("", grid.cells[7].text);
    try std.testing.expectEqualStrings(source, source[result.blocks[0].start..result.blocks[0].end]);
}
