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

//! Workbook parts are resolved in manifest order. Cell coordinates remain sparse.
const std = @import("std");
const xml = @import("ooxml.zig");
const types = @import("types.zig");
const A = std.mem.Allocator;
const eql = std.mem.eql;
const Sheet = struct { name: []const u8, path: []const u8 };
pub const Result = struct { name: []const u8, text: []const u8, tables: []const types.Table, findings: []const []const u8 };

fn optional(archive: xml.Archive, a: A, name: []const u8) ![]const u8 {
    if (!archive.index.contains(name)) return "";
    return archive.get(a, name);
}

fn manifest(a: A, archive: xml.Archive) ![]const Sheet {
    var sheets: std.ArrayList(Sheet) = .empty;
    var paths: std.StringHashMapUnmanaged([]const u8) = .empty;
    var rels: xml.Xml = .{ .bytes = try optional(archive, a, "xl/_rels/workbook.xml.rels") };
    while (try rels.next()) |token| {
        if (token != .tag or token.tag.closing or !eql(u8, token.tag.local(), "Relationship")) continue;
        const tag = token.tag;
        if (!std.mem.endsWith(u8, tag.attr("Type") orelse "", "/worksheet") or eql(u8, tag.attr("TargetMode") orelse "", "External")) continue;
        const target = try xml.decodedText(a, tag.attr("Target") orelse return error.InvalidWorkbook);
        const path = if (std.mem.startsWith(u8, target, "/")) target[1..] else try std.fmt.allocPrint(a, "xl/{s}", .{target});
        const entry = try paths.getOrPut(a, tag.attr("Id") orelse return error.InvalidWorkbook);
        if (entry.found_existing) return error.InvalidWorkbook;
        entry.value_ptr.* = path;
    }
    const book_xml = try optional(archive, a, "xl/workbook.xml");
    if (book_xml.len != 0) {
        var book = xml.QualifiedXml.init(a, book_xml);
        defer book.deinit();
        while (try book.next()) |token| {
            if (token != .tag) continue;
            const tag = token.tag.value;
            if (tag.closing or !eql(u8, tag.local(), "sheet")) continue;
            const name = try xml.decodedText(a, tag.attr("name") orelse return error.InvalidWorkbook);
            const id = try xml.decodedText(a, (try book.attribute(tag, .office_relationships, "id")) orelse return error.InvalidWorkbook);
            if (paths.get(id)) |path| try sheets.append(a, .{ .name = name, .path = path });
        }
    } else {
        // Older uploads can contain only the worksheet parts.
        for (archive.entries) |entry| {
            if (std.mem.startsWith(u8, entry.name, "xl/worksheets/sheet") and std.mem.endsWith(u8, entry.name, ".xml"))
                try sheets.append(a, .{ .name = std.fs.path.stem(entry.name), .path = entry.name });
        }
        std.mem.sort(Sheet, sheets.items, {}, struct {
            fn less(_: void, lhs: Sheet, rhs: Sheet) bool {
                const l = std.fmt.parseInt(usize, lhs.name[5..], 10) catch 0;
                const r = std.fmt.parseInt(usize, rhs.name[5..], 10) catch 0;
                return l < r;
            }
        }.less);
    }
    return sheets.items;
}

fn strings(a: A, bytes: []const u8) ![]const []const u8 {
    var parser: xml.Xml = .{ .bytes = bytes };
    var list: std.ArrayList([]const u8) = .empty;
    var current: std.ArrayList(u8) = .empty;
    var text = false;
    var phonetic = false;
    while (try parser.next()) |tok| switch (tok) {
        .tag => |tag| {
            if (eql(u8, tag.local(), "rPh")) phonetic = !tag.closing and !tag.empty;
            if (eql(u8, tag.local(), "t")) text = !phonetic and !tag.closing and !tag.empty;
            if (eql(u8, tag.local(), "si") and (tag.closing or tag.empty)) {
                try list.append(a, current.items);
                current = .empty;
            }
        },
        .text => |s| if (text) {
            try current.appendSlice(a, try xml.decodedText(a, s));
        },
    };
    return list.items;
}

const Styles = struct {
    date1904: bool = false,
    formats: std.AutoHashMapUnmanaged(usize, []const u8) = .empty,
    indices: std.ArrayList(usize) = .empty,

    fn parse(a: A, bytes: []const u8) !Styles {
        var self: Styles = .{};
        var parser: xml.Xml = .{ .bytes = bytes };
        var in_xfs = false;
        while (try parser.next()) |token| {
            if (token != .tag) continue;
            const tag = token.tag;
            if (eql(u8, tag.local(), "cellXfs")) in_xfs = !tag.closing and !tag.empty;
            if (tag.closing) continue;
            const raw = tag.attr("numFmtId") orelse "0";
            if (eql(u8, tag.local(), "numFmt")) {
                try self.formats.put(a, try std.fmt.parseInt(usize, raw, 10), try xml.decodedText(a, tag.attr("formatCode") orelse return error.InvalidWorkbook));
            } else if (in_xfs and eql(u8, tag.local(), "xf")) try self.indices.append(a, try std.fmt.parseInt(usize, raw, 10));
        }
        return self;
    }

    fn display(self: Styles, a: A, index: usize, raw: []const u8, unresolved: *bool) ![]const u8 {
        if (index >= self.indices.items.len) {
            if (index != 0) unresolved.* = true;
            return raw;
        }
        const id = self.indices.items[index];
        const fmt = self.formats.get(id) orelse switch (id) {
            0, 49 => return raw,
            1 => "0",
            2 => "0.00",
            3 => "#,##0",
            4 => "#,##0.00",
            5, 6 => "$#,##0;($#,##0)",
            7, 8 => "$#,##0.00;($#,##0.00)",
            9 => "0%",
            10 => "0.00%",
            14 => "m/d/yy",
            15 => "d-mmm-yy",
            16 => "d-mmm",
            17 => "mmm-yy",
            18 => "h:mm AM/PM",
            19 => "h:mm:ss AM/PM",
            20 => "h:mm",
            21 => "h:mm:ss",
            22 => "m/d/yy h:mm",
            37, 38 => "#,##0;(#,##0)",
            39, 40 => "#,##0.00;(#,##0.00)",
            45 => "mm:ss",
            else => {
                unresolved.* = true;
                return raw;
            },
        };
        if (eql(u8, fmt, "General") or eql(u8, fmt, "@")) return raw;
        if (std.mem.allEqual(u8, fmt, '0') and fmt.len <= 255 and raw.len > 0 and std.mem.indexOfNone(u8, raw, "0123456789") == null) {
            if (fmt.len <= raw.len) return raw;
            const padded = try a.alloc(u8, fmt.len);
            @memset(padded[0 .. fmt.len - raw.len], '0');
            @memcpy(padded[fmt.len - raw.len ..], raw);
            return padded;
        }
        if (std.mem.indexOfAny(u8, fmt, "ymdhsYMDHS") != null) {
            if (try @import("workbook_datetime.zig").display(a, fmt, try std.fmt.parseFloat(f64, raw), self.date1904)) |formatted| return formatted;
        }
        if (try @import("workbook_number.zig").display(a, fmt, try std.fmt.parseFloat(f64, raw))) |formatted| return formatted;
        unresolved.* = true;
        return raw;
    }
};

const Position = struct {
    row: usize,
    column: usize,

    fn parse(raw: []const u8) !Position {
        var col: usize = 0;
        var i: usize = 0;
        while (i < raw.len and std.ascii.isAlphabetic(raw[i])) : (i += 1) {
            col = col * 26 + (std.ascii.toUpper(raw[i]) - 'A' + 1);
            if (col > 16384) return error.InvalidWorkbook;
        }
        const row = try std.fmt.parseInt(usize, raw[i..], 10);
        if (col == 0 or row == 0 or row > 1048576) return error.InvalidWorkbook;
        return .{ .row = row - 1, .column = col - 1 };
    }
};

fn worksheet(a: A, name: []const u8, bytes: []const u8, shared: []const []const u8, styles: Styles, text_limit: usize) !Result {
    var parser: xml.Xml = .{ .bytes = bytes };
    var cells: std.ArrayList(types.Cell) = .empty;
    var positions: std.AutoHashMapUnmanaged(Position, usize) = .empty;
    var merges: std.ArrayList([]const u8) = .empty;
    var rows: usize = 0;
    var cols: usize = 0;
    var row: usize = 0;
    var col: usize = 0;
    var kind: []const u8 = "";
    var style: usize = 0;
    var active = false;
    var phonetic = false;
    var formula: ?[]const u8 = null;
    var shared_formula_id: ?u32 = null;
    // An anchor can occur after a follower in the worksheet.
    var shared_anchors: std.AutoHashMapUnmanaged(u32, bool) = .empty;
    var has_shared_references = false;
    var unresolved_shared_formula = false;
    var raw_value: ?[]const u8 = null;
    var inline_text: std.ArrayList(u8) = .empty;
    var unresolved = false;
    var plain = @import("output.zig").Writer.init(a, text_limit);
    defer plain.deinit();
    var last_row: ?usize = null;
    while (try parser.next()) |tok| switch (tok) {
        .text => |raw| {
            if (!active or parser.depth == 0) continue;
            const parent = parser.stack[parser.depth - 1];
            const local = if (std.mem.lastIndexOfScalar(u8, parent, ':')) |i| parent[i + 1 ..] else parent;
            if (eql(u8, local, "v")) raw_value = try xml.decodedText(a, raw);
            if (eql(u8, local, "f")) formula = try xml.decodedText(a, raw);
            if (!phonetic and eql(u8, local, "t")) try inline_text.appendSlice(a, try xml.decodedText(a, raw));
        },
        .tag => |tag| {
            const local = tag.local();
            if (eql(u8, local, "rPh")) phonetic = !tag.closing and !tag.empty;
            if (eql(u8, local, "mergeCell") and !tag.closing) try merges.append(a, tag.attr("ref") orelse return error.InvalidWorkbook);
            if (eql(u8, local, "row")) {
                if (!tag.closing) {
                    if (tag.attr("r")) |r| {
                        row = std.math.sub(usize, try std.fmt.parseInt(usize, r, 10), 1) catch return error.InvalidWorkbook;
                    }
                    col = 0;
                }
                if (row >= 1048576) return error.InvalidWorkbook;
                rows = @max(rows, row + 1);
                if (tag.closing or tag.empty) row += 1;
            }
            if (active and !tag.closing and eql(u8, local, "f") and eql(u8, tag.attr("t") orelse "", "shared")) {
                shared_formula_id = std.fmt.parseInt(u32, tag.attr("si") orelse "", 10) catch null;
                if (shared_formula_id == null) unresolved_shared_formula = true;
            }
            if (active and !tag.closing and eql(u8, local, "v") and eql(u8, kind, "str")) raw_value = "";
            if (!eql(u8, local, "c")) continue;
            if (!tag.closing) {
                if (active) return error.InvalidWorkbook;
                if (tag.attr("r")) |ref| {
                    const p = try Position.parse(ref);
                    row = p.row;
                    col = p.column;
                }
                kind = tag.attr("t") orelse "n";
                style = try std.fmt.parseInt(usize, tag.attr("s") orelse "0", 10);
                active = true;
                inline_text = .empty;
                formula = null;
                shared_formula_id = null;
                raw_value = null;
            }
            if (!tag.closing and !tag.empty) continue;
            if (!active or row >= 1048576 or col >= 16384 or cells.items.len >= 1_000_000) return error.InvalidWorkbook;
            var cell: types.Cell = .{ .row = row, .column = col, .text = "", .formula = formula, .shared_formula_id = shared_formula_id };
            if (shared_formula_id) |id| {
                const group = try shared_anchors.getOrPut(a, id);
                if (!group.found_existing) group.value_ptr.* = false;
                if (formula != null) group.value_ptr.* = true else has_shared_references = true;
            }
            if (eql(u8, kind, "inlineStr")) {
                cell.text = inline_text.items;
                cell.value = .{ .string = cell.text };
            } else if (raw_value) |raw| {
                cell.text = raw;
                if (eql(u8, kind, "s")) {
                    const idx = try std.fmt.parseInt(usize, raw, 10);
                    if (idx >= shared.len) return error.InvalidWorkbook;
                    cell.text = shared[idx];
                    cell.value = .{ .string = cell.text };
                } else if (eql(u8, kind, "n")) {
                    const value = try std.json.parseFromSliceLeaky(std.json.Value, a, raw, .{ .parse_numbers = false });
                    if (value != .number_string) return error.InvalidWorkbook;
                    cell.value = value;
                    cell.text = try styles.display(a, style, raw, &unresolved);
                } else if (eql(u8, kind, "b")) {
                    const b = if (eql(u8, raw, "1")) true else if (eql(u8, raw, "0")) false else return error.InvalidWorkbook;
                    cell.value = .{ .bool = b };
                    cell.text = if (b) "TRUE" else "FALSE";
                } else cell.value = .{ .string = raw };
            }
            if (cell.text.len > 0) {
                if (last_row) |prev| try plain.raw(if (prev == row) "\t" else "\n");
                try plain.raw(cell.text);
                last_row = row;
            }
            const entry = try positions.getOrPut(a, .{ .row = row, .column = col });
            if (entry.found_existing) return error.InvalidWorkbook;
            entry.value_ptr.* = cells.items.len;
            try cells.append(a, cell);
            active = false;
            col += 1;
            rows = @max(rows, row + 1);
            cols = @max(cols, col);
        },
    };
    for (merges.items) |ref| {
        const i = std.mem.indexOfScalar(u8, ref, ':') orelse return error.InvalidWorkbook;
        const start = try Position.parse(ref[0..i]);
        const end = try Position.parse(ref[i + 1 ..]);
        if (start.row > end.row or start.column > end.column) return error.InvalidWorkbook;
        const entry = try positions.getOrPut(a, start);
        if (!entry.found_existing) {
            if (cells.items.len >= 1_000_000) return error.InvalidWorkbook;
            entry.value_ptr.* = cells.items.len;
            try cells.append(a, .{ .row = start.row, .column = start.column, .text = "" });
        }
        const cell = &cells.items[entry.value_ptr.*];
        cell.row_span = end.row - start.row + 1;
        cell.column_span = end.column - start.column + 1;
        rows = @max(rows, end.row + 1);
        cols = @max(cols, end.column + 1);
    }
    const tables = try a.alloc(types.Table, if (cols > 0) 1 else 0);
    if (tables.len != 0) tables[0] = .{ .id = 0, .rows = rows, .columns = cols, .cells = cells.items };
    var findings: std.ArrayList([]const u8) = .empty;
    if (unresolved) try findings.append(a, "unsupported_number_format");
    if (has_shared_references) try findings.append(a, "shared_formula_reference");
    var anchors = shared_anchors.valueIterator();
    while (anchors.next()) |found| {
        if (!found.*) unresolved_shared_formula = true;
    }
    if (unresolved_shared_formula) try findings.append(a, "unresolved_shared_formula");
    return .{ .name = name, .tables = tables, .text = try plain.toOwnedSlice(), .findings = findings.items };
}

/// Workbook metadata lives in the caller's arena. Each worksheet can use a
/// separate arena that is released as soon as its unit has been consumed.
pub const Reader = struct {
    archive: xml.Archive,
    sheets: []const Sheet,
    shared: []const []const u8,
    styles: Styles,

    pub fn init(a: A, bytes: []const u8) !Reader {
        const archive = try xml.Archive.init(a, bytes, 256 << 20);
        const sheets = try manifest(a, archive);
        const shared = try strings(a, try optional(archive, a, "xl/sharedStrings.xml"));
        var styles = try Styles.parse(a, try optional(archive, a, "xl/styles.xml"));
        var book: xml.Xml = .{ .bytes = try optional(archive, a, "xl/workbook.xml") };
        while (try book.next()) |tok| {
            if (tok == .tag and !tok.tag.closing and eql(u8, tok.tag.local(), "workbookPr")) {
                styles.date1904 = try tok.tag.booleanAttr("date1904", false);
                break;
            }
        }
        return .{ .archive = archive, .sheets = sheets, .shared = shared, .styles = styles };
    }

    pub fn readSheet(self: Reader, a: A, index: usize, text_limit: usize) !Result {
        const sheet = self.sheets[index];
        return worksheet(a, sheet.name, try self.archive.get(a, sheet.path), self.shared, self.styles, text_limit);
    }
};

test "sheet preserves sparse cells, merges, formula cache and numeric display" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const styles = try Styles.parse(a, "<styleSheet><numFmts><numFmt numFmtId=\"164\" formatCode=\"0000\"/></numFmts><cellXfs><xf/><xf numFmtId=\"164\"/></cellXfs></styleSheet>");
    const s = try worksheet(a, "Sales", "<worksheet><row r=\"7\"><c r=\"C7\" s=\"1\"><f>3*4</f><v>12</v></c><c r=\"F7\"><f>A1</f></c></row><mergeCells><mergeCell ref=\"C7:D7\"/></mergeCells></worksheet>", &.{}, styles, 4096);
    const cells = s.tables[0].cells;
    try std.testing.expectEqualStrings("0012", cells[0].text);
    try std.testing.expectEqualStrings("12", cells[0].value.?.number_string);
    try std.testing.expectEqualStrings("3*4", cells[0].formula.?);
    try std.testing.expectEqual(@as(usize, 2), cells[0].column_span);
    try std.testing.expectEqual(@as(usize, 6), cells[0].row);
    try std.testing.expect(cells[1].value == null);
}

test "worksheet preserves cached values for a shared formula missing its anchor" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const sheet = try worksheet(a, "Sheet", "<worksheet><row><c><f t='shared' si='1'/><v>2</v></c></row></worksheet>", &.{}, try Styles.parse(a, ""), 4096);
    try std.testing.expectEqual(@as(u32, 1), sheet.tables[0].cells[0].shared_formula_id.?);
    try std.testing.expectEqualStrings("2", sheet.tables[0].cells[0].value.?.number_string);
    try std.testing.expectEqualStrings("unresolved_shared_formula", sheet.findings[1]);
}

test "phonetic guides stay out of shared and inline cell values" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const runs = "<r><t>東京</t></r><rPh sb='0' eb='2'><t>とうきょう</t></rPh>";
    const shared = try strings(a, "<sst><si>" ++ runs ++ "</si></sst>");
    const sheet = try worksheet(a, "Names", "<worksheet><row><c t='s'><v>0</v></c><c t='inlineStr'><is>" ++ runs ++ "</is></c></row></worksheet>", shared, try Styles.parse(a, ""), 4096);
    for (sheet.tables[0].cells) |cell| try std.testing.expectEqualStrings("東京", cell.value.?.string);
}

test "worksheet bounds expanded shared-string text" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const sheet = "<worksheet><row><c t='s'><v>0</v></c><c t='s'><v>0</v></c></row></worksheet>";
    try std.testing.expectError(error.DocumentOutputTooLarge, worksheet(a, "Sheet", sheet, &.{"label"}, .{}, 10));
    try std.testing.expectEqualStrings("label\tlabel", (try worksheet(a, "Sheet", sheet, &.{"label"}, .{}, 11)).text);
}
