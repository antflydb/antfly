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
const markdown = @import("ocr_markdown.zig");
const Table = types.Table;
const Cell = types.Cell;
const trim = std.mem.trim;
const ws = " \t\r\n";
const max_cells = 1_000_000;

pub const Block = types.MarkupBlock;

pub const Structure = struct {
    pub fn status(self: Structure, bytes: []const u8) []const u8 {
        return if (emptyTranscript(bytes) or self.findings.len != 0) "unresolved" else "complete";
    }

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

const CsvGrid = struct {
    bytes: []const u8,
    rows: usize = 0,
    columns: usize = 0,
    count: usize = 0,

    fn scan(input: []const u8) !CsvGrid {
        var grid: CsvGrid = .{ .bytes = if (std.mem.startsWith(u8, input, "\xef\xbb\xbf")) input[3..] else input };
        var reader: CsvReader = .{ .bytes = grid.bytes };
        while (try reader.next()) |field| {
            if (grid.count == max_cells) return error.CsvCellLimitExceeded;
            grid.count += 1;
            grid.rows = field.row + 1;
            grid.columns = @max(grid.columns, field.column + 1);
        }
        return grid;
    }
};

fn csvCell(a: A, field: CsvField, header: bool) !Cell {
    return .{
        .row = field.row,
        .column = field.column,
        .header = if (header and field.row == 0) true else null,
        .text = if (field.escaped) try std.mem.replaceOwned(u8, a, field.raw, "\"\"", "\"") else field.raw,
    };
}

pub fn csv(a: A, input: []const u8, header: bool) !Structure {
    const grid = CsvGrid.scan(input) catch |err| switch (err) {
        error.CsvCellLimitExceeded => return .{ .findings = &.{"csv_cell_limit_exceeded"} },
        else => return err,
    };
    if (grid.count == 0) return .{};
    var reader: CsvReader = .{ .bytes = grid.bytes };
    const cells = try a.alloc(Cell, grid.count);
    for (cells) |*cell| cell.* = try csvCell(a, (try reader.next()).?, header);
    const tables = try a.alloc(Table, 1);
    tables[0] = .{ .id = 0, .rows = grid.rows, .columns = grid.columns, .cells = cells };
    return .{ .tables = tables };
}

/// Encode native publication directly, keeping at most one unescaped field
/// alongside the bounded output buffer. Row/column extents come from preflight.
pub fn csvTablesAlloc(a: A, input: []const u8, header: bool, limit: usize) ![]u8 {
    const grid = try CsvGrid.scan(input);
    if (grid.count == 0) return a.dupe(u8, "[]");
    var out = @import("output.zig").Writer.init(a, limit);
    defer out.deinit();
    try out.raw("[{\"id\":0,\"projection\":false,\"rows\":");
    try out.value(grid.rows);
    try out.raw(",\"columns\":");
    try out.value(grid.columns);
    try out.raw(",\"cells\":[");
    var reader: CsvReader = .{ .bytes = grid.bytes };
    while (try reader.next()) |field| {
        if (field.row != 0 or field.column != 0) try out.raw(",");
        const cell = try csvCell(a, field, header);
        defer if (field.escaped) a.free(cell.text);
        try out.value(cell);
    }
    try out.raw("],\"origin\":\"native\"}]");
    return out.toOwnedSlice();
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

// HTML data-state references differ from XML entities. Unknown names and bare
// ampersands remain literal. Only a legacy subset accepts a missing semicolon.
fn appendHtmlText(a: A, out: *std.ArrayList(u8), raw: []const u8) !void {
    if (!std.unicode.utf8ValidateSlice(raw)) return error.InvalidDocumentTable;
    var pos: usize = 0;
    while (std.mem.indexOfScalarPos(u8, raw, pos, '&')) |amp| {
        try out.appendSlice(a, raw[pos..amp]);
        pos = amp + 1;
        if (pos < raw.len and raw[pos] == '#') {
            var end = pos + 1;
            const hex = end < raw.len and std.ascii.toLower(raw[end]) == 'x';
            if (hex) end += 1;
            const start = end;
            const base: u8 = if (hex) 16 else 10;
            var scalar: u32 = 0;
            while (end < raw.len) : (end += 1) {
                const digit = std.fmt.charToDigit(raw[end], base) catch break;
                scalar = scalar *| base +| digit;
            }
            if (end > start) {
                // HTML's numeric reference replacements for Windows-1252.
                const c1 = [_]u21{ 0x20ac, 0x81, 0x201a, 0x192, 0x201e, 0x2026, 0x2020, 0x2021, 0x2c6, 0x2030, 0x160, 0x2039, 0x152, 0x8d, 0x17d, 0x8f, 0x90, 0x2018, 0x2019, 0x201c, 0x201d, 0x2022, 0x2013, 0x2014, 0x2dc, 0x2122, 0x161, 0x203a, 0x153, 0x9d, 0x17e, 0x178 };
                const cp: u21 = if (scalar == 0 or scalar > 0x10ffff or (scalar >= 0xd800 and scalar <= 0xdfff)) 0xfffd else if (scalar >= 0x80 and scalar <= 0x9f) c1[scalar - 0x80] else @intCast(scalar);
                var buf: [4]u8 = undefined;
                const len = try std.unicode.utf8Encode(cp, &buf);
                try out.appendSlice(a, buf[0..len]);
                pos = end + @intFromBool(end < raw.len and raw[end] == ';');
                continue;
            }
        } else {
            var end = pos;
            // The longest standard name has 31 letters and a semicolon.
            while (end < raw.len and end - pos < 31 and std.ascii.isAlphanumeric(raw[end])) end += 1;
            if (end < raw.len and raw[end] == ';') end += 1;
            while (end > pos) : (end -= 1) {
                if (@import("html_named_references.zig").lookup(raw[pos..end])) |decoded| {
                    try out.appendSlice(a, decoded);
                    pos = end;
                    break;
                }
            } else {
                try out.append(a, '&');
            }
            continue;
        }
        try out.append(a, '&');
    }
    try out.appendSlice(a, raw[pos..]);
}

fn htmlTable(a: A, raw: []const u8, id: usize, origin: types.Origin, comptime validate_only: bool) !Table {
    var parser: xml.Xml = .{ .bytes = raw, .html = true };
    var cells: std.ArrayList(Cell) = .empty;
    // Each entry is the first free row for that column, including merged headers.
    var occupied: std.ArrayList(usize) = .empty;
    defer occupied.deinit(a);
    var area: u64 = 0;
    var rows: usize = 0;
    var col: usize = 0;
    var in_row = false;
    var active: ?Cell = null;
    var content: std.ArrayList(u8) = .empty;
    while (try parser.next()) |tok| switch (tok) {
        .text => |s| if (active != null) {
            if (validate_only) {
                if (!std.unicode.utf8ValidateSlice(s)) return error.InvalidDocumentTable;
            } else try appendHtmlText(a, &content, s);
        } else if (in_row and !emptyTranscript(s)) return error.InvalidDocumentTable,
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
                    if (active != null) return error.InvalidDocumentTable;
                    while (col < occupied.items.len and occupied.items[col] >= rows) col += 1;
                    const width = try span(tag, "colspan");
                    if (col + width > 65536) return error.InvalidDocumentTable;
                    if (occupied.items.len < col + width) try occupied.appendNTimes(a, 0, col + width - occupied.items.len);
                    const height = try span(tag, "rowspan");
                    // Bound cumulative span expansion as well as explicit cells.
                    area += @as(u64, height) * width;
                    if (area > max_cells) return error.InvalidDocumentTable;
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
                    if (!validate_only) try cells.append(a, cell);
                    active = null;
                    content = .empty;
                }
            } else if (!validate_only and std.ascii.eqlIgnoreCase(name, "br") and active != null and !tag.closing) try content.append(a, '\n');
        },
    };
    const table: Table = .{ .id = id, .rows = rows, .columns = occupied.items.len, .cells = cells.items, .origin = origin };
    for (occupied.items) |until| if (until > rows) return error.InvalidDocumentTable;
    if (area == 0 or area != @as(u64, rows) * occupied.items.len) return error.InvalidDocumentTable;
    if (!validate_only) try table.validate();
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
            .ocr_markup => transcriptionWithCellLimit(a, bytes, max_cells, true),
        };
    }
};

pub const Report = struct { json: []u8, complete: bool };

pub fn reportAlloc(allocator: A, bytes: []const u8, index: usize) ![]u8 {
    return (try checkedReportAlloc(allocator, bytes, index)).json;
}

pub fn checkedReportAlloc(allocator: A, bytes: []const u8, index: usize) !Report {
    var arena = std.heap.ArenaAllocator.init(allocator);
    defer arena.deinit();
    const structure = try TextFormat.ocr_markup.structure(arena.allocator(), bytes);
    const status = structure.status(bytes);
    const json = try std.json.Stringify.valueAlloc(allocator, .{ .object = "read", .index = index, .status = status, .text = bytes, .tables = structure.tables, .blocks = structure.blocks, .findings = structure.findings }, .{ .emit_null_optional_fields = false });
    return .{ .json = json, .complete = std.mem.eql(u8, status, "complete") };
}

fn lineEnd(bytes: []const u8, start: usize) usize {
    return if (std.mem.indexOfScalarPos(u8, bytes, start, '\n')) |end| end + 1 else bytes.len;
}

fn markdownRow(a: A, line: []const u8) ![]const []const u8 {
    var row = markdown.Row.init(line);
    var fields: std.ArrayList([]const u8) = .empty;
    while (row.next()) |field| {
        try fields.append(a, if (std.mem.indexOf(u8, field, "\\|") != null) try std.mem.replaceOwned(u8, a, field, "\\|", "|") else field);
    }
    return fields.items;
}

fn appendRow(a: A, cells: *std.ArrayList(Cell), fields: []const []const u8, width: usize, row: usize) !void {
    for (0..width) |col| try cells.append(a, .{ .row = row, .column = col, .text = if (col < fields.len) fields[col] else "", .header = if (row == 0) true else null });
}

const Grounding = markdown.Grounding;

const tableOpening = markdown.tableOpening;

/// Check OCR before a candidate can replace the accepted text. Avoid
/// materializing blocks on the common path without table markup.
pub fn hasInvalidTable(a: A, bytes: []const u8) !bool {
    var found = false;
    return scanTables(a, bytes, &found);
}

pub fn scanTables(a: A, bytes: []const u8, found: *bool) !bool {
    found.* = false;
    if (tableOpening(bytes) == null and std.mem.indexOfScalar(u8, bytes, '|') == null) return false;
    const parsed = try scanMarkup(a, bytes, max_cells, true, true, found);
    return parsed.findings.len != 0;
}

pub fn transcription(a: A, bytes: []const u8) !Structure {
    return transcriptionWithCellLimit(a, bytes, max_cells, false);
}

fn transcriptionWithCellLimit(a: A, bytes: []const u8, markdown_cell_limit: usize, strict: bool) !Structure {
    return scanMarkup(a, bytes, markdown_cell_limit, strict, false, null);
}

fn scanMarkup(a: A, bytes: []const u8, markdown_cell_limit: usize, strict: bool, comptime validate_only: bool, found: ?*bool) !Structure {
    var tables: std.ArrayList(Table) = .empty;
    var blocks: std.ArrayList(Block) = .empty;
    var pos: usize = 0;
    var malformed = false;
    var grounding: ?Grounding = null;
    while (pos < bytes.len) {
        var start = pos;
        pos = lineEnd(bytes, pos);
        var line = trim(u8, bytes[start..pos], ws);
        if (line.len == 0) continue;
        // LightOn emits both standalone headers and inline content. Keep
        // offsets in the original response even when stripping the marker.
        if (Grounding.parse(line)) |marker| {
            grounding = marker;
            line = line[marker.content_offset..];
            if (line.len == 0) continue;
            start = @intFromPtr(line.ptr) - @intFromPtr(bytes.ptr);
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
        } else if (tableOpening(bytes[start..pos])) |offset| {
            const open = start + offset;
            if (!validate_only and trim(u8, bytes[start..open], ws).len != 0) try blocks.append(a, .{ .kind = .paragraph, .start = start, .end = open });
            block.start = open;
            if (std.ascii.findIgnoreCase(bytes[open..], "</table>")) |close| {
                pos = open + close + "</table>".len;
                if (htmlTable(a, bytes[open..pos], tables.items.len, origin, validate_only)) |table| {
                    if (found) |flag| flag.* = true;
                    block.kind = .table;
                    block.table_id = table.id;
                    if (!validate_only) try tables.append(a, table);
                } else |err| switch (err) {
                    error.OutOfMemory => return err,
                    else => malformed = true,
                }
            } else {
                malformed = true;
                pos = bytes.len;
            }
        } else if (if (pos < bytes.len and std.mem.indexOfScalar(u8, line, '|') != null) markdown.dividerWidth(bytes[pos..lineEnd(bytes, pos)]) else null) |divider| {
            const width = markdown.width(line);
            var rectangular = true;
            pos = lineEnd(bytes, pos);
            const body = pos;
            var rows: usize = 1;
            if (divider == width) {
                while (pos < bytes.len) {
                    const next = lineEnd(bytes, pos);
                    if (markdown.endsMarkdownTable(trim(u8, bytes[pos..next], ws))) break;
                    if (strict and markdown.width(bytes[pos..next]) != width) rectangular = false;
                    rows += 1;
                    pos = next;
                }
            }
            if (rectangular and divider == width and width <= markdown_cell_limit / rows) {
                if (found) |flag| flag.* = true;
                if (validate_only) continue;
                const header = try markdownRow(a, line);
                var cells = try std.ArrayList(Cell).initCapacity(a, rows * header.len);
                try appendRow(a, &cells, header, header.len, 0);
                var offset = body;
                for (1..rows) |row| {
                    const next = lineEnd(bytes, offset);
                    try appendRow(a, &cells, try markdownRow(a, bytes[offset..next]), header.len, row);
                    offset = next;
                }
                block.kind = .table;
                block.table_id = tables.items.len;
                try tables.append(a, .{ .id = tables.items.len, .rows = rows, .columns = header.len, .cells = cells.items, .origin = origin });
            } else malformed = true;
        } else if (line[0] == '#' or std.mem.eql(u8, label, "title")) {
            block.kind = .heading;
        } else if (std.mem.eql(u8, label, "list") or std.mem.startsWith(u8, line, "- ") or std.mem.startsWith(u8, line, "* ") or std.mem.startsWith(u8, line, "+ ") or (std.ascii.isDigit(line[0]) and std.mem.indexOf(u8, line, ". ") != null)) block.kind = .list;
        if (validate_only) {
            if (malformed) break;
            continue;
        }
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
    const source = "A,A,,\r\n0012,\"a,\"\"b\r\nc\",,\r\n";
    const wire = try csvTablesAlloc(arena.allocator(), source, true, 4096);
    const expected = try std.json.Stringify.valueAlloc(arena.allocator(), result.tables, .{});
    try std.testing.expectEqualStrings(expected, wire);
    try std.testing.expectError(error.DocumentOutputTooLarge, csvTablesAlloc(arena.allocator(), source, true, 16));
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

test "HTML table text follows named and numeric reference rules" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const source = "<table><tr><td>R&D &euro;5 &copy &#x80; &#0; &unknown; &NotEqualTilde;</td></tr></table>";
    const result = try transcription(arena.allocator(), source);
    try std.testing.expectEqual(@as(usize, 0), result.findings.len);
    try std.testing.expectEqualStrings("R&D €5 © € � &unknown; ≂̸", result.tables[0].cells[0].text);
    try std.testing.expectEqualStrings(source, source[result.blocks[0].start..result.blocks[0].end]);
}

test "HTML table name boundaries, implied ends and less-than signs preserve text" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const result = try transcription(arena.allocator(), "<tableau>\n<table><thead><tr><th>Value<tbody><tr><td>2 < 3<tr><td>yes</table>");
    try std.testing.expectEqual(@as(usize, 0), result.findings.len);
    try std.testing.expectEqualStrings("2 < 3", result.tables[0].cells[1].text);
    try std.testing.expectEqualStrings("yes", result.tables[0].cells[2].text);
}

test "oversized Markdown keeps text offsets and later valid tables" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const source = "a|b\n-| -\none\ntwo\n\nc|d\n-| -\n";
    const parsed = try transcriptionWithCellLimit(arena.allocator(), source, 4, false);
    try std.testing.expectEqualStrings("unresolved_table_markup", parsed.findings[0]);
    try std.testing.expectEqual(@as(usize, 1), parsed.tables.len);
    try std.testing.expectEqualStrings("c", parsed.tables[0].cells[0].text);
    try std.testing.expectEqualStrings("a|b\n-| -\none\ntwo\n", source[parsed.blocks[0].start..parsed.blocks[0].end]);
}

test "OCR rejects missing cells without shifting data across redacted columns" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const header = "<table><tr><th>Redacted</th><th>Date</th></tr>";
    const short = try transcription(a, header ++ "<tr><td>Monday</td></tr></table>");
    try std.testing.expectEqual(0, short.tables.len);
    try std.testing.expectEqualStrings("unresolved_table_markup", short.findings[0]);
    const explicit = try transcription(a, header ++ "<tr><td></td><td>Monday</td></tr></table>");
    try std.testing.expectEqual(0, explicit.findings.len);
    try std.testing.expectEqual(1, explicit.tables[0].cells[3].column);
    const merged = try transcription(a, header ++ "<tr><td colspan='2'>Monday</td></tr></table>");
    try std.testing.expectEqual(0, merged.findings.len);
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

test "OCR Markdown retains malformed source without emitting a padded grid" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const source = "A|B\n---|---\nMonday\n\nC|D\n---|---\nx|y";
    const result = try TextFormat.ocr_markup.structure(arena.allocator(), source);
    try std.testing.expectEqualStrings("unresolved", result.status(source));
    try std.testing.expectEqualStrings("A|B\n---|---\nMonday\n", source[result.blocks[0].start..result.blocks[0].end]);
    try std.testing.expectEqual(1, result.tables.len);
    try std.testing.expectEqualStrings("C", result.tables[0].cells[0].text);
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

test "inline grounding preserves content offsets and continuation labels" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const raw = "  ![title](1,2,300,40)  Inventory\n![footer+](100,900,990,980) A0001\n";
    const result = try transcription(arena.allocator(), raw);
    try std.testing.expectEqual(2, result.blocks.len);
    try std.testing.expectEqual(.heading, result.blocks[0].kind);
    try std.testing.expectEqualStrings("Inventory\n", raw[result.blocks[0].start..result.blocks[0].end]);
    try std.testing.expectEqualStrings("footer+", result.blocks[1].grounding_label.?);
    try std.testing.expectEqual([4]u16{ 100, 900, 990, 980 }, result.blocks[1].bbox_1000.?);
}
