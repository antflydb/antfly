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
const stable_sort = @import("../../../common/stable_sort.zig");
const record_reader = @import("antfly-json").records;
const document = @import("document_extraction.zig");

const PixelBox = [4]f64;
pub const Detection = struct {
    polygon: ?[]const [2]f64 = null,
    label: ?[]const u8 = null,
    bbox: PixelBox,
    confidence: f64,
    text: []const u8,
    coordinate_space: []const u8,
};
const Response = struct { text: []const u8, status: []const u8 = "complete", regions: []const Detection };
pub const Page = struct {
    version: u8 = 1,
    width: u32,
    height: u32,
    detector: []const u8 = "",
    detections: []const Detection = &.{},
    reader: []const u8 = "",
    generated: []const document.OcrReaderRegion = &.{},
    rejected_visual: bool = false,
    missing: []const PixelBox = &.{},
    // Indices into detections, kept for review rather than sent through
    // individual recognition calls without row or column context.
    ambiguous_table: []const u16 = &.{},
    candidates: []const Candidate = &.{},
    recovery_reader: []const u8 = "",
};

pub fn decode(a: std.mem.Allocator, raw: []const u8, model: []const u8, w: u32, h: u32) !Page {
    if (raw.len > 512 * 1024 or w == 0 or h == 0) return error.InvalidDetection;
    const rows = try record_reader.parseFromSliceLeaky([]const Response, a, raw, .{ .ignore_unknown_fields = true });
    if (rows.len != 1 or rows[0].regions.len > 1024 or !std.mem.eql(u8, rows[0].status, "complete") or std.mem.trim(u8, rows[0].text, &std.ascii.whitespace).len != 0) return error.InvalidDetection;
    for (rows[0].regions) |region| {
        if (region.text.len != 0 or !std.mem.eql(u8, region.coordinate_space, "image_pixels_top_left") or !(region.confidence >= 0 and region.confidence <= 1)) return error.InvalidDetection;
        if (region.polygon) |points| {
            if (points.len < 3 or points.len > 64) return error.InvalidDetection;
            for (points) |pt| if (!(pt[0] >= region.bbox[0] and pt[1] >= region.bbox[1] and pt[0] <= region.bbox[2] and pt[1] <= region.bbox[3])) return error.InvalidDetection;
        }
        _ = @import("ocr_routing.zig").translate(.{ 0, 0, w, h }, region.bbox) orelse return error.InvalidDetection;
    }
    return .{ .width = w, .height = h, .detector = model, .detections = rows[0].regions };
}

pub fn save(a: std.mem.Allocator, unit: *document.Unit, page: Page) !void {
    const raw = try std.json.Stringify.valueAlloc(a, page, .{});
    if (unit.grounded_page_json) |old| a.free(old);
    unit.grounded_page_json = raw;
}

// Coverage is deliberately asymmetric. A tiny stamp in a large detection,
// or an entire page block overlapping a small sign, proves nothing.
fn intersectionArea(box: PixelBox, text: PixelBox) f64 {
    return @max(0, @min(box[2], text[2]) - @max(box[0], text[0])) * @max(0, @min(box[3], text[3]) - @max(box[1], text[1]));
}

fn covered(box: PixelBox, text: PixelBox) bool {
    const intersection = intersectionArea(box, text);
    const area = (box[2] - box[0]) * (box[3] - box[1]);
    const ref = (text[2] - text[0]) * (text[3] - text[1]);
    return area > 0 and ref > 0 and intersection >= 0.7 * area and intersection >= 0.5 * ref;
}

pub fn coversNative(unit: document.Unit, page: Page) bool {
    const d = unit.native_text_diagnostics orelse return false;
    const g = d.glyph_mappings orelse return false;
    if (!d.extraction_complete or d.has_nontext_visual or document.footerIdentifier(unit.text) or d.semantic_coverage == .unknown or d.has_unrendered_annotations or d.actual_text_incomplete or d.outline_fallback or d.outside_page_runs != 0 or d.invisible_runs != 0 or d.unaligned_runs != 0 or d.unpositioned_spans != 0 or d.emitted_run_count == 0 or d.emitted_run_count != d.source_run_count or g.direct == 0 or g.fallback != 0 or g.unresolved != 0 or (unit.page_rotation orelse 0) != 0) return false;
    if (page.detections.len == 0 or unit.text_regions.len > 1024 or !document.hasMeaningfulOcrContent(unit.text) or document.uncertainIdentifier(unit.text) or std.ascii.findIgnoreCase(unit.text, "[redacted]") != null) return false;
    const b = unit.page_bbox orelse return false;
    const scale = @as(f64, @floatFromInt(unit.ocr_effective_render_dpi orelse return false)) / 72;
    const h: f64 = @floatFromInt(page.height);
    if (scale <= 0 or @ceil((b[2] - b[0]) * scale) != @as(f64, @floatFromInt(page.width)) or @ceil((b[3] - b[1]) * scale) != h) return false;
    const meaningful = retainedSpans(unit);
    for (page.detections) |det| {
        if (det.confidence < 0.9) return false;
        for (unit.text_regions, 0..) |region, i| {
            if (meaningful[i] == .invalid) continue;
            const t = region.bbox;
            if (covered(det.bbox, .{ (t[0] - b[0]) * scale, h - (t[3] - b[1]) * scale, (t[2] - b[0]) * scale, h - (t[1] - b[1]) * scale })) break;
        } else return false;
    }
    return true;
}

// A single quote inside a word is an apostrophe. Match pairs in one
// pass so a contraction cannot start a hint or truncate a quoted label.
fn missingSingleQuoted(description: []const u8, literal: []const u8, budget: *usize, open: []const u8, close: []const u8) bool {
    const boundary = " \t\r\n.,;:!?()[]{}-/";
    var start: ?usize = null;
    var pos: usize = 0;
    while (pos < description.len) {
        const mark = if (start == null) open else close;
        const at = std.mem.indexOfPos(u8, description, pos, mark) orelse break;
        pos = at + mark.len;
        if (start) |first| {
            if (pos < description.len and std.mem.indexOfScalar(u8, boundary, description[pos]) == null) continue;
            if (phraseMissing(description[first..at], literal, budget)) return true;
            start = null;
        } else if (pos < description.len and !std.ascii.isWhitespace(description[pos]) and
            (at == 0 or std.mem.indexOfScalar(u8, boundary, description[at - 1]) != null))
        {
            start = pos;
        }
    }
    return false;
}

// A caption may mention lettering that the literal pass missed. Treat such
// quotations as a reason to inspect the source, never as transcription.
// Bound the work across the page, including adversarial repeated prefixes.
fn mentionsMissingText(description: []const u8, literal: []const u8, budget: *usize) bool {
    for ([_][2][]const u8{ .{ "\"", "\"" }, .{ "“", "”" }, .{ "«", "»" } }) |quotes| {
        var rest = description;
        while (std.mem.indexOf(u8, rest, quotes[0])) |start| {
            rest = rest[start + quotes[0].len ..];
            const end = std.mem.indexOf(u8, rest, quotes[1]) orelse break;
            const phrase = std.mem.trim(u8, rest[0..end], &std.ascii.whitespace);
            rest = rest[end + quotes[1].len ..];
            if (phraseMissing(phrase, literal, budget)) return true;
        }
    }
    if (missingSingleQuoted(description, literal, budget, "'", "'") or
        missingSingleQuoted(description, literal, budget, "‘", "’")) return true;
    // Readers sometimes describe an unquoted label, e.g. "letter K".
    // Restrict hints to explicit cues and compact printed identifiers.
    // Never infer letters from ordinary prose or copy them to the index.
    var tokens = std.mem.tokenizeAny(u8, description, " \t\r\n,:;()");
    var map = false;
    var map_detail = false;
    var previous: []const u8 = "";
    while (tokens.next()) |raw| {
        const token = std.mem.trimEnd(u8, raw, ".!?");
        defer previous = token;
        if (token.len == 0 or token.len > 32) continue;
        // A described route map can contain street and landmark names
        // outside its title. A model number on equipment can be unquoted.
        // Both are leads for a bounded, independent read of this box.
        if (std.ascii.eqlIgnoreCase(token, "map")) map = true;
        if (std.ascii.eqlIgnoreCase(token, "route") or std.ascii.eqlIgnoreCase(token, "routes") or
            std.ascii.eqlIgnoreCase(token, "streets") or std.ascii.eqlIgnoreCase(token, "labels")) map_detail = true;
        // Some readers group an entire sheet into one image. A mixed-case
        // filename in its description can expose an omitted row even if
        // counting visual regions would suggest complete coverage.
        if ((modelNumber(token) or document.numberedLabel(token)) and phraseMissing(token, literal, budget)) return true;
        if (!(std.ascii.eqlIgnoreCase(previous, "letter") or std.ascii.eqlIgnoreCase(previous, "letters") or
            std.ascii.eqlIgnoreCase(previous, "number") or std.ascii.eqlIgnoreCase(previous, "labeled") or
            std.ascii.eqlIgnoreCase(previous, "labelled") or std.ascii.eqlIgnoreCase(previous, "marked"))) continue;
        if (!std.ascii.isAlphanumeric(token[0]) or !std.ascii.isAlphanumeric(token[token.len - 1])) continue;
        for (token) |c| {
            if (!std.ascii.isUpper(c) and !std.ascii.isDigit(c) and c != '-' and c != '_' and c != '.') break;
        } else if (phraseMissing(token, literal, budget)) return true;
    }
    return map and map_detail;
}

fn modelNumber(token: []const u8) bool {
    if (token.len < 5 or !std.ascii.isUpper(token[0]) or !std.ascii.isAlphanumeric(token[token.len - 1])) return false;
    var letters: usize = 0;
    var digits: usize = 0;
    var hyphen = false;
    for (token) |ch| switch (ch) {
        'A'...'Z' => letters += 1,
        '0'...'9' => digits += 1,
        '-' => hyphen = true,
        else => return false,
    };
    return hyphen and letters >= 2 and digits >= 2;
}

fn phraseMissing(phrase: []const u8, literal: []const u8, budget: *usize) bool {
    if (!document.hasMeaningfulOcrContent(phrase)) return false;
    if (budget.* == 0 or phrase.len > 512 or phrase.len > literal.len) return true;
    budget.* -= 1;
    var cursor: usize = 0;
    while (std.ascii.findIgnoreCasePos(literal, cursor, phrase)) |at| {
        const after = at + phrase.len;
        if ((at == 0 or !std.ascii.isAlphanumeric(literal[at - 1])) and (after == literal.len or !std.ascii.isAlphanumeric(literal[after]))) return false;
        cursor = after;
        if (cursor > literal.len - phrase.len) break;
    }
    return true;
}

test "content aware OCR caption hints require distinct uncorroborated words" {
    var budget: usize = 64;
    try std.testing.expect(mentionsMissingText("A form with 'SERIAL 123' and a cassette", "REF123", &budget));
    try std.testing.expect(mentionsMissingText("A device marked ‘ACME-17’", "ACME-16", &budget));
    try std.testing.expect(mentionsMissingText("The box's label reads 'O'Brien'.", "O", &budget));
    try std.testing.expect(!mentionsMissingText("The box's label reads 'O'Brien'.", "O'Brien", &budget));
    try std.testing.expect(!mentionsMissingText("It's someone's label on the drivers' door", "", &budget));
    try std.testing.expect(!mentionsMissingText("The box’s label reads ‘O’Brien’.", "O’Brien", &budget));
    try std.testing.expect(!mentionsMissingText("An unmatched 'quote", "", &budget));
    try std.testing.expect(!mentionsMissingText("A door", "", &budget));
    try std.testing.expect(mentionsMissingText("large black letter K with emblem", "BLACK", &budget));
    try std.testing.expect(!mentionsMissingText("large letter K", "K\nREF123", &budget));
    try std.testing.expect(!mentionsMissingText("labeled boxes, number plate", "", &budget));
    try std.testing.expect(mentionsMissingText("Door number 9.", "REF999", &budget));
    try std.testing.expect(mentionsMissingText("ACME ZX-300 chassis", "ABC123456", &budget));
    try std.testing.expect(!mentionsMissingText("ACME ZX-300 chassis", "Model ZX-300.", &budget));
    try std.testing.expect(!mentionsMissingText("A black-and-white photo dated 1998-01-02", "", &budget));
    try std.testing.expect(mentionsMissingText("Map showing route to city", "City", &budget));
    try std.testing.expect(!mentionsMissingText("A folded map in a box", "", &budget));
    try std.testing.expect(mentionsMissingText("Unit labeled EF-3", "EF-4", &budget));
    try std.testing.expect(!mentionsMissingText("rectangle labeled IMG_1540.JPG", "IMG_1540.JPG", &budget));
    try std.testing.expect(mentionsMissingText("Sheet labeled Shot021.JPG to Shot029.JPG.", "Shot027.JPG Shot028.JPG Shot029.JPG", &budget));
    try std.testing.expect(mentionsMissingText("Sheet labeled Shot021.JPG to Shot029.JPG.", "Shot021.JPG", &budget));
    try std.testing.expect(!mentionsMissingText("Photos Shot021.JPG and Shot029.JPG.", "shot021.jpg SHOT029.JPG", &budget));
    try std.testing.expect(!mentionsMissingText("The sign says \"Open\"", "OPEN now", &budget));
    try std.testing.expect(mentionsMissingText("The sign says “Open”", "unopened", &budget));
    try std.testing.expect(mentionsMissingText("The door says \"EXIT\"", "", &budget));
    try std.testing.expect(!mentionsMissingText("The sign says \"...\"", "", &budget));
}

pub fn withCaptionHints(a: std.mem.Allocator, page: Page, literal: []const u8) ![]const PixelBox {
    if (page.generated.len == 0) return page.missing;
    var result: std.ArrayList(PixelBox) = .empty;
    errdefer result.deinit(a);
    try result.appendSlice(a, page.missing);
    var budget: usize = 64;
    for (page.generated) |region| {
        if (!mentionsMissingText(region.text, literal, &budget)) continue;
        if (region.coordinate_space != .image_pixels_top_left) return error.InvalidVisualDescription;
        const box = @import("ocr_routing.zig").translate(.{ 0, 0, page.width, page.height }, region.bbox) orelse return error.InvalidVisualDescription;
        // Keep precise detector crops ahead of larger visual hints.
        for (result.items) |prior| {
            if (covered(box, prior)) break;
        } else try result.append(a, box);
    }
    return result.toOwnedSlice(a);
}

// Compare in page points after native/reader selection. A draft may be
// discarded or shortened, and a transcription-only reader can also return
// typed regions. Only text linked to retained bytes can satisfy a detection.
fn pageBox(unit: document.Unit, det: Detection) ?PixelBox {
    const box = unit.page_bbox orelse return null;
    const pdf = @import("antfly_pdf");
    return pdf.nativeRasterBboxToPagePoints(.{ .min_x = box[0], .min_y = box[1], .max_x = box[2], .max_y = box[3] }, unit.ocr_effective_render_dpi orelse return null, unit.ocr_rendered_width orelse return null, unit.ocr_rendered_height orelse return null, unit.page_rotation, det.bbox);
}

// Validate each span once per page. A malformed or oversized span list
// cannot authorize a skip. Bound total UTF-8 scanning even for aliases.
const SpanKind = enum { invalid, text, table };
fn retainedSpans(unit: document.Unit) [1024]SpanKind {
    var meaningful: [1024]SpanKind = @splat(.invalid);
    if (unit.text_regions.len > meaningful.len) return meaningful;
    var remaining = unit.text.len;
    for (unit.text_regions, 0..) |region, i| {
        const span = region.span;
        if (span[0] >= span[1] or span[1] > unit.text.len) continue;
        const bytes = unit.text[span[0]..span[1]];
        if (bytes.len > remaining) break;
        remaining -= bytes.len;
        if (!document.hasMeaningfulOcrContent(bytes)) continue;
        const literal = std.mem.trim(u8, bytes, &std.ascii.whitespace);
        meaningful[i] = if ((std.mem.startsWith(u8, literal, "<table>") or std.mem.startsWith(u8, literal, "<table ")) and std.mem.endsWith(u8, literal, "</table>")) .table else .text;
    }
    return meaningful;
}

pub fn matchesEmbeddedGrid(embedded: []const u8, ocr: []const u8) bool {
    const body = std.mem.trimStart(u8, ocr, &std.ascii.whitespace);
    if (!std.mem.startsWith(u8, body, "<table")) return false;
    return TableGrid.parseWithReference(body, embedded) != null;
}

// Only infer a geometric correspondence for a simple, completely filled
// grid. Never synthesize text, assign recovered cells, or use this on the
// native skip path. Uncertain tables keep their original review evidence.
const TableGrid = struct {
    rows: usize = 0,
    columns: usize = 0,

    fn take(s: *[]const u8, token: []const u8) bool {
        const input = std.mem.trimStart(u8, s.*, &std.ascii.whitespace);
        if (!std.mem.startsWith(u8, input, token)) return false;
        s.* = input[token.len..];
        return true;
    }

    fn parse(text: []const u8) ?TableGrid {
        return parseWithReference(text, null);
    }

    // Numeric recall tokenizes prose on whitespace. In a rendered HTML
    // grid a token can instead contain several adjacent tags and cells.
    // Only suppress the native supplement on exact, row-aligned evidence.
    fn parseWithReference(text: []const u8, reference: ?[]const u8) ?TableGrid {
        var lines = std.mem.tokenizeAny(u8, reference orelse "", "\r\n");
        var rest = text;
        if (!take(&rest, "<table>") and !take(&rest, "<table border=\"1\" class=\"dataframe\">")) return null;
        var grid = TableGrid{};
        const header = take(&rest, "<thead>");
        var in_header = header;
        var body = !header and take(&rest, "<tbody>");
        var filled_header = false;
        while (take(&rest, "<tr>") or take(&rest, "<tr style=\"text-align: right;\">")) {
            if (!in_header and grid.columns != 0 and grid.rows >= 1024 / grid.columns) return null;
            var words = std.mem.tokenizeAny(u8, "", &std.ascii.whitespace);
            var cols: usize = 0;
            while (take(&rest, if (in_header) "<th>" else "<td>")) {
                if (cols == 64) return null;
                const end = std.mem.indexOfScalar(u8, rest, '<') orelse return null;
                const cell = std.mem.trim(u8, rest[0..end], &std.ascii.whitespace);
                // A fully populated header needs its own row of detections
                // and its own exact native line when comparing transcripts.
                // Skip only a completely blank generated header. A mixed
                // row cannot establish cell-to-box correspondence.
                if (in_header and cols == 0) filled_header = cell.len != 0;
                if (in_header and !filled_header) {
                    if (cell.len != 0) return null;
                } else {
                    if (std.mem.indexOfAny(u8, cell, "0123456789abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ") == null) return null;
                    if (reference != null) {
                        if (cols == 0) words = std.mem.tokenizeAny(u8, lines.next() orelse return null, &std.ascii.whitespace);
                        if (!std.mem.eql(u8, cell, words.next() orelse return null)) return null;
                    }
                }
                rest = rest[end..];
                if (!take(&rest, if (in_header) "</th>" else "</td>")) return null;
                cols += 1;
            }
            if (words.next() != null) return null;
            if (!take(&rest, "</tr>") or cols < 2 or (grid.columns != 0 and grid.columns != cols)) return null;
            grid.columns = cols;
            if (in_header) {
                if (!take(&rest, "</thead>")) return null;
                in_header = false;
                body = take(&rest, "<tbody>");
            } else grid.rows += 1;
        }
        if (in_header or grid.rows < 2 or (body and !take(&rest, "</tbody>")) or !take(&rest, "</table>")) return null;
        if (filled_header) {
            if (grid.rows >= 1024 / grid.columns) return null;
            grid.rows += 1;
        }
        const suffix = std.mem.trim(u8, rest, &std.ascii.whitespace);
        if (reference != null) {
            if (lines.next()) |last| {
                if (!document.footerIdentifier(suffix) or !std.mem.eql(u8, suffix, std.mem.trim(u8, last, &std.ascii.whitespace)) or lines.next() != null) return null;
            } else if (suffix.len != 0 and !document.footerIdentifier(suffix)) return null;
        } else if (suffix.len != 0) return null;
        return grid;
    }

    fn lessY(_: void, a: PixelBox, b: PixelBox) bool {
        return a[1] + a[3] < b[1] + b[3];
    }
    fn lessX(_: void, a: PixelBox, b: PixelBox) bool {
        return a[0] < b[0];
    }

    fn matches(grid: TableGrid, boxes: []PixelBox) bool {
        if (grid.rows * grid.columns != boxes.len) return false;
        stable_sort.sort(PixelBox, boxes, {}, lessY);
        var left: [64]f64 = @splat(0);
        var right: [64]f64 = @splat(std.math.inf(f64));
        var last_center: f64 = -std.math.inf(f64);
        for (0..grid.rows) |i| {
            const row = boxes[i * grid.columns ..][0..grid.columns];
            stable_sort.sort(PixelBox, row, {}, lessX);
            var top: f64 = 0;
            var bottom = std.math.inf(f64);
            for (row, 0..) |box, j| {
                if (j != 0 and row[j - 1][2] > box[0]) return false;
                left[j] = @max(left[j], box[0]);
                right[j] = @min(right[j], box[2]);
                if (left[j] >= right[j]) return false;
                top = @max(top, box[1]);
                bottom = @min(bottom, box[3]);
            }
            if (top >= bottom or top <= last_center) return false;
            last_center = (top + bottom) * 0.5;
            for (row) |box| if (bottom - top < (box[3] - box[1]) * 0.5) return false;
        }
        return true;
    }
};

const Coverage = union(enum) { outside, ambiguous, matched, table: usize };

fn coverage(unit: document.Unit, det: Detection, meaningful: *const [1024]SpanKind) Coverage {
    const target = pageBox(unit, det) orelse return .outside;
    if (unit.text_regions.len > meaningful.len) return .outside;
    var status: Coverage = .outside;
    for (unit.text_regions, 0..) |region, i| {
        if (meaningful[i] == .invalid) continue;
        const overlap = intersectionArea(target, region.bbox);
        if (overlap <= 0) continue;
        if (meaningful[i] == .table and overlap >= 0.7 * (target[2] - target[0]) * (target[3] - target[1])) {
            status = if (status == .outside) .{ .table = i } else .ambiguous;
            continue;
        }
        if (covered(target, region.bbox)) return .matched;
        status = .ambiguous;
    }
    return status;
}

pub fn reconcile(a: std.mem.Allocator, unit: *document.Unit) !void {
    return reconcileWithHints(a, unit, &.{});
}

pub fn reconcileWithHints(a: std.mem.Allocator, unit: *document.Unit, hints: []const PixelBox) !void {
    const raw = unit.grounded_page_json orelse return;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const scratch = arena.allocator();
    const original = try record_reader.parseFromSliceLeaky(Page, scratch, raw, .{});
    const page = try withCoverage(scratch, unit, original, hints);
    if (page.missing.len != 0 or page.ambiguous_table.len != 0 or document.hasUncoveredDetection(unit.*)) try save(a, unit, page);
}

/// Compute coverage against the retained spans. The frame borrows the
/// original page and scratch space until the caller serializes it.
pub fn withCoverage(scratch: std.mem.Allocator, unit: *const document.Unit, original: Page, hints: []const PixelBox) !Page {
    var page = original;
    if (page.width != unit.ocr_rendered_width or page.height != unit.ocr_rendered_height or page.detections.len > 1024 or page.version != 1) return error.InvalidDetection;
    var boxes: std.ArrayList(PixelBox) = .empty;
    // Spend the crop budget on wholly unrepresented locations first.
    // Keep ambiguous overlaps for review, even when the budget runs out.
    var uncertain: std.ArrayList(u16) = .empty;
    if (page.detections.len != 0) {
        const meaningful = retainedSpans(unit.*);
        const groups = try scratch.alloc(std.ArrayList(u16), @min(unit.text_regions.len, meaningful.len));
        @memset(groups, .empty);
        var ambiguous: std.ArrayList(PixelBox) = .empty;
        for (page.detections, 0..) |det, index| switch (coverage(unit.*, det, &meaningful)) {
            .table => |id| try groups[id].append(scratch, @intCast(index)),
            .outside => try boxes.append(scratch, det.bbox),
            .ambiguous => try ambiguous.append(scratch, det.bbox),
            .matched => {},
        };
        for (groups, 0..) |group, i| {
            if (group.items.len == 0) continue;
            const span = unit.text_regions[i].span;
            if (TableGrid.parse(unit.text[span[0]..span[1]])) |grid| {
                const cells = try scratch.alloc(PixelBox, group.items.len);
                for (cells, group.items) |*cell, id| cell.* = page.detections[id].bbox;
                if (grid.matches(cells)) continue;
            }
            try uncertain.appendSlice(scratch, group.items);
        }
        try boxes.appendSlice(scratch, ambiguous.items);
    }
    // Never invent detector evidence for malformed visual blocks. Persist
    // only valid full-image boxes in the existing bounded recovery plan.
    if (hints.len > @import("visual_descriptions.zig").max_visual_regions) return error.InvalidVisualDescription;
    for (hints) |hint| {
        const box = @import("ocr_routing.zig").translate(.{ 0, 0, page.width, page.height }, hint) orelse return error.InvalidVisualDescription;
        for (boxes.items) |prior| {
            if (covered(box, prior)) break;
        } else try boxes.append(scratch, box);
    }
    page.ambiguous_table = uncertain.items;
    page.missing = boxes.items;
    page.missing = try withCaptionHints(scratch, page, unit.text);
    return page;
}

const recovery = @import("ocr_region_recovery.zig");
pub const Detail = struct {
    width: u32,
    height: u32,
    dpi: u16,
    rotation_ccw: u16,
    code128: ?[]const u8 = null,
    corroborated: bool = false,
};
pub const Candidate = struct {
    box: PixelBox,
    text: []const u8,
    detail: ?Detail = null,

    // Old readers decode candidates strictly. Keep legacy bytes and their
    // fingerprints unchanged unless the producer opted into detail.
    pub fn jsonStringify(self: @This(), w: *std.json.Stringify) std.json.Stringify.Error!void {
        if (self.detail) |detail| return w.write(.{ .box = self.box, .text = self.text, .detail = detail });
        return w.write(.{ .box = self.box, .text = self.text });
    }
};

test "content aware OCR preserves legacy review bytes until detail is requested" {
    const a = std.testing.allocator;
    const old = .{ .box = @as(PixelBox, .{ 1, 2, 3, 4 }), .text = @as([]const u8, "label") };
    const original = try std.json.Stringify.valueAlloc(a, old, .{});
    defer a.free(original);
    var c: Candidate = .{ .box = old.box, .text = old.text };
    const plain = try std.json.Stringify.valueAlloc(a, c, .{});
    defer a.free(plain);
    try std.testing.expectEqualStrings(original, plain);
    c.detail = .{ .width = 12, .height = 10, .dpi = 240, .rotation_ccw = 90 };
    const enhanced = try std.json.Stringify.valueAlloc(a, c, .{});
    defer a.free(enhanced);
    const decoded = try std.json.parseFromSlice(Candidate, a, enhanced, .{});
    defer decoded.deinit();
    try std.testing.expectEqual(@as(u16, 90), decoded.value.detail.?.rotation_ccw);
}
pub fn plan(a: std.mem.Allocator, unit: document.Unit, w: u32, h: u32, limit: u8) !?recovery.Plan {
    return planForRecovery(a, unit, w, h, limit, null, 0);
}

// Reuse the plan decoder. Runtime dispatch also binds the saved evidence
// to the unit and the current recipe. Detector-only reads have no reader.
pub fn planForRecovery(a: std.mem.Allocator, unit: document.Unit, w: u32, h: u32, limit: u8, config: ?document.Config, offset: u8) !?recovery.Plan {
    const raw = unit.grounded_page_json orelse return null;
    var decoded = try record_reader.parseFromSlice(Page, a, raw, .{});
    defer decoded.deinit();
    const page = decoded.value;
    if (page.version != 1 or page.width != w or page.height != h or page.missing.len == 0) return null;
    if (config) |recipe| {
        if (unit.ocr_rendered_width != w or unit.ocr_rendered_height != h or
            (page.reader.len == 0 and page.detector.len == 0) or
            (page.reader.len != 0 and !std.mem.eql(u8, page.reader, recipe.ocr_model)) or
            (page.detector.len != 0 and !std.mem.eql(u8, page.detector, recipe.detector_model)) or
            (page.detections.len != 0 and page.detector.len == 0) or
            page.candidates.len > offset or
            (page.candidates.len == 0) != (page.recovery_reader.len == 0) or
            (page.candidates.len != 0 and !std.mem.eql(u8, page.recovery_reader, recipe.ocr_recovery_model))) return null;
    }
    const crops = planBoxes(page.missing, w, h, limit) orelse return null;
    if (config != null) {
        if (offset >= crops.count) return null;
        // A rejected crop consumes a slot but leaves no candidate. Each
        // retained box must match a distinct earlier slot, in plan order.
        var next: usize = 0;
        for (page.candidates) |candidate| {
            while (next < offset and !std.meta.eql(candidate.box, crops.boxes[next].rasterBbox())) next += 1;
            if (next == offset) return null;
            next += 1;
        }
    }
    return crops;
}

test "content aware OCR binds a recovery crop to the original raster and models" {
    const a = std.testing.allocator;
    var unit = document.Unit{ .unit_id = &.{}, .unit_type = @constCast("page"), .method = @constCast("pdf_text"), .text = &.{}, .page_rotation = 270, .ocr_rendered_width = 80, .ocr_rendered_height = 100 };
    const config = document.Config{ .ocr_model = "primary", .detector_model = "detector", .ocr_recovery_model = "alternate" };
    try save(a, &unit, .{ .width = 80, .height = 100, .reader = "primary", .detector = "detector", .missing = &.{ .{ 2, 3, 20, 15 }, .{ 45, 77, 77, 95 } } });
    defer a.free(unit.grounded_page_json.?);
    const initial = (try planForRecovery(a, unit, 80, 100, 2, config, 0)).?;
    try std.testing.expectEqual(2, initial.count);
    var stale = unit;
    stale.ocr_rendered_width = 100;
    try std.testing.expect(try planForRecovery(a, stale, 80, 100, 2, config, 0) == null);
    inline for (.{ "ocr_model", "detector_model" }) |field| {
        var changed = config;
        @field(changed, field) = "different";
        try std.testing.expect(try planForRecovery(a, unit, 80, 100, 2, changed, 0) == null);
    }
    try addReview(a, a, &unit, initial.boxes[0].rasterBbox(), "candidate", "alternate");
    try std.testing.expect(try planForRecovery(a, unit, 80, 100, 2, config, 0) == null);
    try std.testing.expect(try planForRecovery(a, unit, 80, 100, 2, config, 1) != null);
    var changed = config;
    changed.ocr_recovery_model = "different";
    try std.testing.expect(try planForRecovery(a, unit, 80, 100, 2, changed, 1) == null);
    try save(a, &unit, .{ .width = 80, .height = 100, .reader = "primary", .missing = &.{ .{ 2, 3, 20, 15 }, .{ 45, 77, 77, 95 } } });
    try addReview(a, a, &unit, initial.boxes[1].rasterBbox(), "wrong slot", "alternate");
    try std.testing.expect(try planForRecovery(a, unit, 80, 100, 2, config, 1) == null);
}

fn planBoxes(boxes: []const PixelBox, w: u32, h: u32, limit: u8) ?recovery.Plan {
    var result = recovery.Plan{};
    for (boxes) |missing| {
        if (result.count >= @min(limit, recovery.max_regions)) break;
        const b = @import("ocr_routing.zig").translate(.{ 0, 0, w, h }, missing) orelse return null;
        const pad: u32 = 16;
        const box = recovery.Box{ .left = @as(u32, @intFromFloat(b[0])) -| pad, .top = @as(u32, @intFromFloat(b[1])) -| pad, .right = @min(w, @as(u32, @intFromFloat(@ceil(b[2]))) +| pad), .bottom = @min(h, @as(u32, @intFromFloat(@ceil(b[3]))) +| pad) };
        for (result.boxes[0..result.count]) |prior| {
            if (covered(box.rasterBbox(), prior.rasterBbox())) break;
        } else {
            result.boxes[result.count] = box;
            result.count += 1;
        }
    }
    return if (result.count > 0) result else null;
}

// A broad review crop may include the already transcribed stamp because
// caption boxes and context padding overlap the margin. Keep the original
// evidence and plan intact. Only separate a single review view, at an
// empty seam above ink matching the complete retained identifier.
pub fn separateFooter(unit: document.Unit, page: @import("antfly_pdf").RenderedPageRaster, box: recovery.Box, owner: anytype) !recovery.Box {
    const w = page.width;
    const h = page.height;
    if (w < 128 or h < 128 or w > 8192 or h > 8192 or page.stride < w * 4 or page.bytes.len / page.stride < h or
        box.left >= box.right or box.top >= box.bottom or box.right > w or box.bottom > h or
        box.right - box.left < w * 3 / 4 or box.bottom - box.top < h * 3 / 4 or box.bottom < h - h / 16 or
        unit.text_regions.len != 1 or !document.footerIdentifier(unit.text)) return box;
    const region = unit.text_regions[0];
    const span = region.span;
    if (span[0] >= span[1] or span[1] > unit.text.len or
        !std.mem.eql(u8, unit.text[span[0]..span[1]], std.mem.trim(u8, unit.text, &std.ascii.whitespace))) return box;
    const bounds = unit.page_bbox orelse return box;
    var ink = recovery.Box{ .left = w, .right = 0, .top = h, .bottom = 0 };
    var y = h;
    while (y > h - h / 16) {
        y -= 1;
        if ((h - y) % 16 == 1) try owner.check();
        const row = page.bytes[y * page.stride ..][0 .. w * 4];
        var x: u32 = 0;
        while (x < w) : (x += 1) {
            const p = row[x * 4 ..][0..4];
            if (p[3] == 0 or (p[0] == 255 and p[1] == 255 and p[2] == 255)) continue;
            ink.left = @min(ink.left, x);
            ink.right = @max(ink.right, x + 1);
            ink.bottom = @max(ink.bottom, y + 1);
            ink.top = y;
        }
        if (ink.bottom == 0 or ink.top - y < 2) continue;
        if (ink.top >= box.bottom or ink.right <= box.left or ink.left >= box.right or ink.right - ink.left > w / 3) return box;
        const stamp = page.bboxToPagePoints(.{
            .min_x = bounds[0],
            .min_y = bounds[1],
            .max_x = bounds[2],
            .max_y = bounds[3],
        }, unit.page_rotation, ink.rasterBbox()) orelse return box;
        if (!covered(stamp, region.bbox)) return box;
        var result = box;
        result.bottom = ink.top - 1;
        return result;
    }
    return box;
}

test "content aware OCR separates only an isolated bound footer in a review crop" {
    const Owner = struct {
        cancelled: bool = false,
        pub fn check(self: @This()) !void {
            if (self.cancelled) return error.Cancelled;
        }
    };
    const stride = 512 * 4 + 8;
    const pixels = try std.testing.allocator.alloc(u8, stride * 512);
    defer std.testing.allocator.free(pixels);
    @memset(pixels, 255);
    const page = @import("antfly_pdf").RenderedPageRaster{ .width = 512, .height = 512, .effective_dpi = 144, .requested_dpi = 144, .stride = stride, .bytes = pixels, .pixel_format = .rgba8 };
    var spans = [_]document.TextRegion{.{ .bbox = .{ 185, -15, 235, -10 }, .span = .{ 0, 8 } }};
    var unit = document.Unit{ .unit_id = &.{}, .unit_type = @constCast("page"), .text = @constCast("AB123456\n"), .method = @constCast("pdf_text"), .page_bbox = .{ -15, -20, 241, 236 }, .text_regions = &spans };
    const box = recovery.Box{ .left = 10, .right = 510, .top = 3, .bottom = 500 };
    for (492..502) |y| @memset(pixels[y * stride + 400 * 4 ..][0 .. 100 * 4], 60);
    @memset(pixels[489 * stride ..][0 .. 512 * 4], 42);
    var want = box;
    want.bottom = 491;
    try std.testing.expectEqual(want, try separateFooter(unit, page, box, Owner{}));
    try std.testing.expectError(error.Cancelled, separateFooter(unit, page, box, Owner{ .cancelled = true }));
    unit.page_rotation = 90;
    try std.testing.expectEqual(box, try separateFooter(unit, page, box, Owner{}));
    spans[0].bbox = .{ 231, 180, 236, 230 };
    try std.testing.expectEqual(want, try separateFooter(unit, page, box, Owner{}));
    spans[0].span[1] = 7;
    try std.testing.expectEqual(box, try separateFooter(unit, page, box, Owner{}));
    spans[0].span[1] = 8;
    // An extra mark makes the last band ambiguous.
    pixels[498 * stride + 100 * 4] = 254;
    try std.testing.expectEqual(box, try separateFooter(unit, page, box, Owner{}));
    pixels[498 * stride + 100 * 4] = 255;
    pixels[490 * stride] = 254;
    try std.testing.expectEqual(box, try separateFooter(unit, page, box, Owner{}));
}

// A truncated contact sheet has no grounded reader output to reconcile.
// Only when the whole-page band planner abstains, reuse high-confidence
// detector boxes unexplained by the retained native spans. These crops
// contribute review candidates only. Never clear the primary failure.
pub fn failedSheetPlan(a: std.mem.Allocator, work: std.mem.Allocator, unit: *document.Unit, detector: []const u8, w: u32, h: u32, limit: u8) !?recovery.Plan {
    const raw = unit.grounded_page_json orelse return null;
    if (detector.len == 0 or unit.tables_json != null or (@hasField(document.Unit, "page_review") and unit.page_review != null) or unit.ocr_used or
        !std.mem.eql(u8, unit.method, "pdf_text") or !std.mem.eql(u8, unit.extraction_status orelse "", "failed_ocr") or
        !document.hasNumberedPhotoLabels(unit.text) or unit.text_regions.len == 0 or unit.text_regions.len > 1024 or
        w != unit.ocr_rendered_width or h != unit.ocr_rendered_height) return null;
    var decoded = try record_reader.parseFromSlice(Page, work, raw, .{});
    defer decoded.deinit();
    var page = decoded.value;
    if (page.version != 1 or page.width != w or page.height != h or !std.mem.eql(u8, page.detector, detector) or
        page.detections.len > 1024 or page.candidates.len != 0 or page.generated.len != 0 or page.ambiguous_table.len != 0) return null;
    const meaningful = retainedSpans(unit.*);
    if (std.mem.indexOfScalar(SpanKind, &meaningful, .table) != null) return null;
    var boxes: std.ArrayList(PixelBox) = .empty;
    defer boxes.deinit(work);
    var ambiguous: std.ArrayList(PixelBox) = .empty;
    defer ambiguous.deinit(work);
    for (page.detections) |det| {
        if (!(det.confidence >= 0.8 and det.confidence <= 1) or pageBox(unit.*, det) == null) continue;
        switch (coverage(unit.*, det, &meaningful)) {
            .outside => try boxes.append(work, det.bbox),
            .ambiguous => try ambiguous.append(work, det.bbox),
            .matched, .table => {},
        }
    }
    try boxes.appendSlice(work, ambiguous.items);
    const crops = planBoxes(boxes.items, w, h, limit) orelse return null;
    page.missing = boxes.items;
    try save(a, unit, page);
    return crops;
}

// A review-only alternate lives in the grounding receipt, outside the
// searchable text. Only a single, attributable whole-page reading can
// corroborate a retained transcript. A crop cannot speak for the rest.
pub fn confirmsLiteral(a: std.mem.Allocator, unit: document.Unit, literal: []const u8) !bool {
    return confirmPage(a, unit, literal, false);
}

/// Failed primary reads have no complete literal of their own. Require
/// byte equality (including cell boundaries), a single attributable page
/// read and no outstanding region or layout ambiguity. This can retain a
/// disputed reading for review, never establish human verification.
pub fn confirmsFailedPage(a: std.mem.Allocator, unit: document.Unit, literal: []const u8) !bool {
    return confirmPage(a, unit, literal, true);
}

fn confirmPage(a: std.mem.Allocator, unit: document.Unit, literal: []const u8, failed: bool) !bool {
    const receipt = unit.ocr_recovery orelse return false;
    if (receipt.outcome != .review or receipt.route != .quality_retry or receipt.calls == 0 or receipt.calls > 2) return false;
    const raw = unit.grounded_page_json orelse return false;
    if (raw.len > 2 * 1024 * 1024) return false;
    // Skip the (potentially large) detection and generation arrays.
    const Witness = struct {
        version: u8,
        width: u32,
        height: u32,
        recovery_reader: []const u8,
        missing: []const PixelBox = &.{},
        ambiguous_table: []const u16 = &.{},
        rejected_visual: bool = false,
        candidates: [1]Candidate,
    };
    var parsed = record_reader.parseFromSlice(Witness, a, raw, .{ .ignore_unknown_fields = true }) catch |err| switch (err) {
        error.OutOfMemory => return err,
        else => return false,
    };
    defer parsed.deinit();
    const page = parsed.value;
    if (page.version != 1 or page.width == 0 or page.height == 0 or page.width != unit.ocr_rendered_width or page.height != unit.ocr_rendered_height or
        page.recovery_reader.len == 0 or page.recovery_reader.len > 1024 or
        !std.meta.eql(receipt, document.Recovery.init(page.recovery_reader, receipt.calls, .quality_retry, .review))) return false;
    const item = page.candidates[0];
    if (!std.meta.eql(item.box, PixelBox{ 0, 0, @floatFromInt(page.width), @floatFromInt(page.height) }) or item.text.len > 8192) return false;
    if (item.detail) |d| {
        const code = d.code128 orelse "";
        if (receipt.calls != 1 or d.width == 0 or d.height == 0 or d.width > 8192 or d.height > 8192 or d.dpi == 0 or d.dpi > 600 or
            d.rotation_ccw > 270 or d.rotation_ccw % 90 != 0 or code.len > 96 or
            (d.corroborated and !recovery.containsCode(item.text, code))) return false;
        // The reader may agree with a retained transcript yet miss an
        // independently decoded identifier. Leave that conflict for review.
        if (code.len != 0 and !d.corroborated) return false;
    }
    if (failed) return item.detail == null and receipt.calls == 1 and page.missing.len == 0 and page.ambiguous_table.len == 0 and
        !page.rejected_visual and literal.len != 0 and std.mem.eql(u8, literal, item.text);
    return sameLiteral(literal, item.text);
}

fn nextLine(text: *[]const u8) ?[]const u8 {
    while (text.*.len != 0) {
        const end = std.mem.indexOfScalar(u8, text.*, '\n') orelse text.*.len;
        const line = std.mem.trim(u8, text.*[0..end], " \r");
        text.* = text.*[@min(end + 1, text.*.len)..];
        if (line.len != 0) return line;
    }
    return null;
}

// Keep row boundaries, cell separators, punctuation and multiplicity.
// Permit a standalone navigation ornament added by the alternate on a
// sign, never a missing token from the retained text or an inline arrow.
fn sameLiteral(literal: []const u8, suggestion: []const u8) bool {
    return matchLiteral(literal, suggestion, true);
}

pub fn sameFrozenLiteral(left: []const u8, right: []const u8) bool {
    if (std.mem.eql(u8, left, right)) return true;
    if (std.mem.indexOfAny(u8, left, "|\t<") != null or std.mem.indexOfAny(u8, right, "|\t<") != null) return false;
    return matchLiteral(left, right, false);
}

fn matchLiteral(literal: []const u8, suggestion: []const u8, allow_ornament: bool) bool {
    const structured = std.mem.indexOfAny(u8, literal, "|\t<") != null or std.mem.indexOfAny(u8, suggestion, "|\t<") != null;
    var left = literal;
    var right = suggestion;
    var line = nextLine(&left) orelse return false;
    var compared = false;
    var ornament = false;
    while (nextLine(&right)) |other| {
        if (allow_ornament and !structured and compared and !ornament and std.mem.eql(u8, other, "← →") and !std.mem.eql(u8, line, other)) {
            ornament = true;
            continue;
        }
        if (structured) {
            if (!std.mem.eql(u8, line, other)) return false;
        } else {
            var a = std.mem.tokenizeScalar(u8, line, ' ');
            var b = std.mem.tokenizeScalar(u8, other, ' ');
            while (a.next()) |word| if (!std.mem.eql(u8, word, b.next() orelse return false)) return false;
            if (b.next() != null) return false;
        }
        compared = true;
        line = nextLine(&left) orelse return nextLine(&right) == null;
    }
    return false;
}

test "content aware OCR compares the whole review reading and preserves structure" {
    try std.testing.expect(sameLiteral("NO PARKING\nSTOP", " NO   PARKING  \r\n← →\n\n STOP "));
    for ([_][2][]const u8{
        .{ "not available", "available" },
        .{ "100", "-100" },
        .{ "100", "100 100" },
        .{ "exit right", "exit → right" },
        .{ "exit\n← →\nright", "exit\nright" },
        .{ "| A | B |\n| C | D |", "| A | B | | C | D |" },
        .{ "A\t\tB", "A\tB" },
        .{ "", "" },
    }) |pair| try std.testing.expect(!sameLiteral(pair[0], pair[1]));
}

pub fn addReview(a: std.mem.Allocator, work: std.mem.Allocator, unit: *document.Unit, box: PixelBox, line: []const u8, model: []const u8) !void {
    return addDetail(a, work, unit, box, line, model, null);
}
pub fn addDetail(a: std.mem.Allocator, work: std.mem.Allocator, unit: *document.Unit, box: PixelBox, line: []const u8, model: []const u8, detail: ?Detail) !void {
    var decoded = try record_reader.parseFromSlice(Page, work, unit.grounded_page_json.?, .{});
    defer decoded.deinit();
    var page = decoded.value;
    var entries: [recovery.max_regions]Candidate = undefined;
    if (page.candidates.len >= entries.len or line.len > 8192) return error.InvalidDetection;
    @memcpy(entries[0..page.candidates.len], page.candidates);
    entries[page.candidates.len] = .{ .box = box, .text = line, .detail = detail };
    page.candidates = entries[0 .. page.candidates.len + 1];
    page.recovery_reader = model;
    try save(a, unit, page);
}

test "content aware OCR rejects detector silence and finds omitted signs" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const page = try decode(a,
        \\[{"text":"","regions":[{"text":"","bbox":[1,2,21,12],"confidence":0.99,"coordinate_space":"image_pixels_top_left"}]}]
    , "sample", 100, 100);
    var regions = [_]document.TextRegion{.{ .span = .{ 0, 6 }, .bbox = .{ 1, 88, 21, 98 } }};
    var unit = document.Unit{ .unit_id = &.{}, .unit_type = @constCast("page"), .page_number = 1, .method = @constCast("ocr_text"), .text = @constCast("NOTICE"), .page_bbox = .{ 0, 0, 100, 100 }, .ocr_rendered_width = 100, .ocr_rendered_height = 100, .ocr_effective_render_dpi = 72, .text_regions = &regions, .ocr_attempted = true };
    try save(a, &unit, page);
    try reconcile(a, &unit);
    try std.testing.expect(!document.hasUncoveredDetection(unit));
    unit.text = &.{};
    try reconcile(a, &unit);
    try std.testing.expect(document.hasUncoveredDetection(unit));
    try std.testing.expect(document.pageTasks(unit).?.ocr == .partial);
    unit.text = @constCast("NOTICE");
    try reconcile(a, &unit);
    try std.testing.expect(!document.hasUncoveredDetection(unit));
    unit.native_text_diagnostics = .{ .source_run_count = 1, .emitted_run_count = 1, .glyph_mappings = .{ .direct = 6 } };
    try std.testing.expect(coversNative(unit, page));
    unit.native_text_diagnostics.?.has_nontext_visual = true;
    try std.testing.expect(!coversNative(unit, page));
    unit.native_text_diagnostics.?.has_nontext_visual = false;
    unit.text = @constCast("ABCD00000001");
    try std.testing.expect(!coversNative(unit, page));
    try std.testing.expectError(error.InvalidDetection, decode(a, "[]", "sample", 100, 100));
    try std.testing.expectError(error.InvalidDetection, decode(a,
        \\[{"text":"","regions":[{"text":"","bbox":[1,2,101,12],"confidence":0.99,"coordinate_space":"image_pixels_top_left"}]}]
    , "sample", 100, 100));
}

test "content aware OCR spends the last recovery slot outside a coarse text block" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var regions = [_]document.TextRegion{.{ .span = .{ 0, 6 }, .bbox = .{ 0, 60, 100, 100 } }};
    var unit = document.Unit{ .unit_id = &.{}, .unit_type = @constCast("page"), .page_number = 1, .method = @constCast("ocr_text"), .text = @constCast("NOTICE"), .page_bbox = .{ 0, 0, 100, 100 }, .ocr_rendered_width = 100, .ocr_rendered_height = 100, .ocr_effective_render_dpi = 72, .text_regions = &regions, .ocr_attempted = true };
    const first = Detection{ .bbox = .{ 2, 4, 24, 10 }, .text = "", .confidence = 0.97, .coordinate_space = "image_pixels_top_left" };
    var second = first;
    second.bbox = .{ 50, 70, 80, 90 };
    try save(a, &unit, .{ .width = 100, .height = 100, .detections = &.{ first, second } });
    try reconcile(a, &unit);
    const one = (try plan(a, unit, 100, 100, 1)).?;
    try std.testing.expectEqual(@as(u32, 54), one.boxes[0].top);
    const both = (try plan(a, unit, 100, 100, 2)).?;
    try std.testing.expectEqual(@as(usize, 2), both.count);
    try std.testing.expectEqual(@as(u32, 0), both.boxes[1].top);
    try std.testing.expect(document.hasUncoveredDetection(unit));
}

test "content aware OCR requires retained cells and aligned rows before clearing a coarse grid" {
    const html = "<table><tr><td>One</td><td>Two</td></tr><tr><td>Three</td><td>Four</td></tr></table>";
    try std.testing.expect(TableGrid.parse("<table><tr><td></td><td>2</td></tr><tr><td>3</td><td>4</td></tr></table>") == null);
    try std.testing.expect(TableGrid.parse("<table><tr><td colspan=\"2\">1</td></tr><tr><td>3</td><td>4</td></tr></table>") == null);
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var regions = [_]document.TextRegion{.{ .span = .{ 0, html.len }, .bbox = .{ 0, 60, 100, 100 } }};
    var unit = document.Unit{ .unit_id = &.{}, .unit_type = @constCast("page"), .page_number = 1, .method = @constCast("ocr_text"), .text = @constCast(html ++ " [REDACTED]"), .page_bbox = .{ 0, 0, 100, 100 }, .ocr_rendered_width = 100, .ocr_rendered_height = 100, .ocr_effective_render_dpi = 72, .text_regions = &regions, .ocr_attempted = true, .extraction_status = @constCast("completed"), .ocr_output_quality = @constCast("{}") };
    var cells: [5]Detection = @splat(.{ .bbox = .{ 2, 4, 24, 10 }, .text = "", .confidence = 0.95, .coordinate_space = "image_pixels_top_left" });
    cells[1].bbox = .{ 50, 4, 74, 10 };
    cells[2].bbox = .{ 5, 20, 23, 28 };
    cells[3].bbox = .{ 56, 20, 80, 28 };
    cells[4].bbox = .{ 2, 75, 35, 85 };
    for ([_]usize{ 4, 3, 5 }) |n| {
        try save(a, &unit, .{ .width = 100, .height = 100, .detections = cells[0..n] });
        try reconcile(a, &unit);
        try std.testing.expectEqual(n != 4, document.hasUncoveredDetection(unit));
        try std.testing.expectEqual(n == 5, (try plan(a, unit, 100, 100, 4)) != null);
        const reasons = document.pageQuality(unit).reasons;
        try std.testing.expectEqualStrings("redaction_marker", reasons[reasons.len - 1]);
        if (n == 3) try std.testing.expect(document.pageTasks(unit).?.ocr == .partial);
    }
    cells[3].bbox = .{ 80, 20, 90, 28 };
    try save(a, &unit, .{ .width = 100, .height = 100, .detections = cells[0..4] });
    try reconcile(a, &unit);
    try std.testing.expect(document.hasUncoveredDetection(unit));
    try std.testing.expect((try plan(a, unit, 100, 100, 4)) == null);
}

test "content aware OCR requires every populated header cell and aligned detector row" {
    const body = "<tbody><tr><td>124</td><td>3</td></tr><tr><td>124</td><td>3</td></tr></tbody></table>";
    const html = "<table><thead><tr><th>Item</th><th>Cost</th></tr></thead>" ++ body;
    const native = "Item Cost\n124 3\n124 3";
    try std.testing.expect(matchesEmbeddedGrid(native, html));
    try std.testing.expect(!matchesEmbeddedGrid("124 3\n124 3", html));
    try std.testing.expect(!matchesEmbeddedGrid("Cost Item\n124 3\n124 3", html));
    try std.testing.expect(TableGrid.parse("<table><thead><tr><th></th><th>Cost</th></tr></thead>" ++ body) == null);
    try std.testing.expect(TableGrid.parse("<table><thead><tr><th>Item</th><th></th></tr></thead>" ++ body) == null);
    const grid = TableGrid.parse(html).?;
    try std.testing.expectEqual(@as(usize, 3), grid.rows);
    var boxes = [_]PixelBox{
        .{ 3, 4, 21, 10 },  .{ 54, 4, 77, 10 },
        .{ 4, 21, 22, 28 }, .{ 55, 20, 73, 28 },
        .{ 5, 33, 24, 39 }, .{ 56, 33, 74, 39 },
    };
    try std.testing.expect(grid.matches(&boxes));
    try std.testing.expect(!grid.matches(boxes[1..]));
    try std.testing.expect(!grid.matches(boxes[2..]));
    boxes[1] = .{ 80, 4, 95, 10 };
    try std.testing.expect(!grid.matches(&boxes));
}

test "content aware OCR truncated sheet suggests unrepresented labels without replacing native text" {
    const a = std.testing.allocator;
    const label = "one01.jpg two02.jpg three03.jpg four04.jpg";
    var spans = [_]document.TextRegion{.{ .bbox = .{ 10, 80, 40, 90 }, .span = .{ 0, 9 } }};
    var unit = document.Unit{ .unit_id = &.{}, .unit_type = @constCast("page"), .page_number = 1, .text = @constCast(label), .text_regions = &spans, .page_bbox = .{ 0, 0, 100, 100 }, .ocr_effective_render_dpi = 72, .ocr_rendered_width = 100, .ocr_rendered_height = 100, .method = @constCast("pdf_text"), .ocr_attempted = true, .extraction_status = @constCast("failed_ocr"), .extraction_warning = @constCast("ReadOutputTruncated") };
    defer if (unit.grounded_page_json) |raw| a.free(raw);
    const region = Detection{ .bbox = .{ 10, 10, 40, 20 }, .confidence = 0.91, .text = "", .coordinate_space = "image_pixels_top_left" };
    var missing = region;
    missing.bbox = .{ 20, 60, 50, 70 };
    var weak = region;
    weak.bbox = .{ 80, 60, 95, 70 };
    weak.confidence = 0.2;
    try save(a, &unit, .{ .width = 100, .height = 100, .detector = "det@rev", .detections = &.{ region, weak, missing } });
    try std.testing.expect(try failedSheetPlan(a, a, &unit, "det@other", 100, 100, 4) == null);
    try std.testing.expect(try failedSheetPlan(a, a, &unit, "det@rev", 101, 100, 4) == null);
    unit.text = @constCast("ordinary native page");
    try std.testing.expect(try failedSheetPlan(a, a, &unit, "det@rev", 100, 100, 4) == null);
    unit.text = @constCast(label);
    const crops = (try failedSheetPlan(a, a, &unit, "det@rev", 100, 100, 4)).?;
    try std.testing.expectEqual(@as(usize, 1), crops.count);
    try std.testing.expectEqual(@as(u32, 44), crops.boxes[0].top);
    try addReview(a, a, &unit, crops.boxes[0].rasterBbox(), "label", "alternate");
    try std.testing.expect(try failedSheetPlan(a, a, &unit, "det@rev", 100, 100, 4) == null);
    try std.testing.expectEqualStrings(label, unit.text);
    try std.testing.expect(document.pageQuality(unit).status == .unresolved);
}
