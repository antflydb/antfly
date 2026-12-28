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
const Allocator = std.mem.Allocator;
const extraction = @import("document_extraction.zig");

/// A unique standalone stamped line in the native layer can disambiguate a
/// split prefix or dropped padding. Never derive digits from a file name.
pub fn nativeStamp(text: []const u8) ?[]const u8 {
    var lines = std.mem.tokenizeAny(u8, text, "\r\n");
    var found: ?[]const u8 = null;
    while (lines.next()) |line| {
        const id = std.mem.trim(u8, line, &std.ascii.whitespace);
        if (!extraction.footerIdentifier(id)) continue;
        if (found != null) return null;
        found = id;
    }
    return found;
}

fn stampStart(text: []const u8, id: []const u8) ?usize {
    var digits: usize = 0;
    while (std.ascii.isUpper(id[digits])) digits += 1;
    var zeros = digits;
    while (zeros < id.len and id[zeros] == '0') zeros += 1;
    var pos = text.len;
    var i = id.len;
    while (i > 0 and std.ascii.isDigit(id[i - 1])) {
        i -= 1;
        if (pos > 0 and text[pos - 1] == id[i]) {
            pos -= 1;
        } else if (i >= zeros or (pos > 0 and std.ascii.isDigit(text[pos - 1]))) return null;
    }
    if (text.len - pos < 6 or text.len - pos + 1 < id.len - digits) return null;
    while (i > 0) {
        while (pos > 0 and (text[pos - 1] == ' ' or text[pos - 1] == '\t')) pos -= 1;
        i -= 1;
        if (pos == 0 or text[pos - 1] != id[i]) return null;
        pos -= 1;
    }
    if (pos != 0 and !std.ascii.isWhitespace(text[pos - 1])) return null;
    return pos;
}

pub const Projection = struct {
    literal: []u8,
    figure: bool,
    repaired: bool,
    conflict: bool,
    unchanged_prefix: usize,
    review_crop: bool = false,

    pub fn quality(self: Projection, a: Allocator, base: []const u8, original: []const u8) ![]u8 {
        // Keep the original reader response out of literal text and chunks.
        // Bound repeated provenance for very large or malformed responses.
        if (base.len < 2 or base[0] != '{' or base[base.len - 1] != '}') return error.InvalidDocumentExtractionManifest;
        const detail = if (self.review_crop) try std.json.Stringify.valueAlloc(a, .{
            .review_crop = true,
            .reader_output = original,
            .reader_bytes = original.len,
        }, .{}) else try std.json.Stringify.valueAlloc(a, .{
            .generated_figure = self.figure,
            .native_stamp_restored = self.repaired,
            .native_stamp_conflict = self.conflict,
            .reader_output = if (self.figure and original.len <= 8192) original else null,
            .reader_bytes = original.len,
        }, .{});
        defer a.free(detail);
        return std.mem.concat(a, u8, &.{ base[0 .. base.len - 1], if (base.len == 2) "\"pdf_evidence\":" else ",\"pdf_evidence\":", detail, "}" });
    }
};

fn figureTag(text: []const u8) bool {
    const name = if (std.mem.startsWith(u8, text, "</")) @as([]const u8, "</figure") else "<figure";
    if (!std.ascii.startsWithIgnoreCase(text, name)) return false;
    return text.len == name.len or std.ascii.isWhitespace(text[name.len]) or text[name.len] == '>' or text[name.len] == '/';
}

// Escaped delimiters and nested links are part of the description. Never
// return the rest of a generated caption as literal text.
fn closingDelimiter(text: []const u8, open: u8, close: u8) ?usize {
    var depth: usize = 1;
    var escaped = false;
    for (text, 0..) |c, i| {
        if (escaped) {
            escaped = false;
        } else if (c == '\\') {
            escaped = true;
        } else if (c == open) {
            depth += 1;
        } else if (c == close) {
            depth -= 1;
            if (depth == 0) return i;
        }
    }
    return null;
}

fn nextMarker(text: []const u8) ?usize {
    for (text, 0..) |c, i| switch (c) {
        '!' => {
            if (!std.ascii.startsWithIgnoreCase(text[i..], "![image")) continue;
            const tail = text[i + 7 ..];
            if (std.mem.startsWith(u8, tail, ":") or std.ascii.startsWithIgnoreCase(tail, " description:") or std.ascii.startsWithIgnoreCase(tail, " of ") or (tail.len > 1 and tail[0] == ' ' and std.ascii.isDigit(tail[1]))) return i;
        },
        '<' => if (figureTag(text[i..])) return i,
        else => {},
    };
    return null;
}

pub fn hasFigure(text: []const u8) bool {
    return nextMarker(text) != null;
}

/// Plain readers can group several attachment placeholders on one line.
/// An inline link, prose or table cell makes the entire line literal.
fn attachmentLine(line: []const u8) bool {
    const prefix = "![image](image_";
    const suffix = ".png)";
    var entries = std.mem.tokenizeAny(u8, line, " \t\r");
    var found = false;
    while (entries.next()) |entry| {
        if (entry.len <= prefix.len + suffix.len or !std.mem.startsWith(u8, entry, prefix) or !std.mem.endsWith(u8, entry, suffix)) return false;
        for (entry[prefix.len .. entry.len - suffix.len]) |ch| if (!std.ascii.isDigit(ch)) return false;
        found = true;
    }
    return found;
}

test "content aware OCR projects only complete legacy attachment rows" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const row = "![image](image_1.png)\t ![image](image_22.png)";
    const projected = try legacyLiteral(arena.allocator(), @constCast("header\n " ++ row ++ "\r\nIMG_3312.JPG"));
    try std.testing.expectEqualStrings("header\n\nIMG_3312.JPG", projected);
    for ([_][]const u8{ " ", row ++ " 9", "ref " ++ row, "<td>" ++ row ++ "</td>", row ++ " ![image](image_.png)", row ++ "![image](image_3.png)" }) |literal| {
        try std.testing.expect(!attachmentLine(literal));
    }
}

/// Preserve every other byte, including line breaks at the join. Only
/// allocate if we encounter a placeholder. Callers use the page arena.
pub fn legacyLiteral(a: Allocator, text: []u8) ![]u8 {
    if (std.mem.indexOf(u8, text, "![image](image_") == null) return text;
    var lines = std.mem.splitScalar(u8, text, '\n');
    var out: std.ArrayList(u8) = .empty;
    var start: usize = 0;
    while (lines.next()) |line| {
        if (!attachmentLine(line)) continue;
        const offset = @intFromPtr(line.ptr) - @intFromPtr(text.ptr);
        try out.appendSlice(a, text[start..offset]);
        start = offset + line.len;
    }
    if (start == 0) return text;
    try out.appendSlice(a, text[start..]);
    return out.items;
}

/// A plain review reader can return a filename grid with generated
/// attachment targets. Remove only entire placeholder cells or standalone
/// placeholder lines within table cells. Keep all cell boundaries and
/// intervening text. This projection is never a publication candidate.
pub fn suggestionGrid(a: Allocator, raw: []const u8) !?[]u8 {
    if (raw.len > 8192 or std.mem.indexOf(u8, raw, "![") == null or
        !extraction.hasNumberedPhotoLabels(raw) or hasFigure(raw)) return null;
    var out: std.ArrayList(u8) = .empty;
    defer out.deinit(a);
    var copied: usize = 0;
    var rest = raw;
    var cells: usize = 0;
    while (std.mem.indexOf(u8, rest, "<td>")) |i| {
        rest = rest[i + 4 ..];
        const end = std.mem.indexOf(u8, rest, "</td>") orelse return null;
        if (std.mem.indexOf(u8, rest[0..end], "<td>") != null) return null;
        // Copy every delimiter verbatim, including both bytes of CRLF.
        var lines = std.mem.splitAny(u8, rest[0..end], "\r\n");
        while (lines.next()) |line| {
            if (!attachmentLine(line)) continue;
            const offset = @intFromPtr(line.ptr) - @intFromPtr(raw.ptr);
            try out.appendSlice(a, raw[copied..offset]);
            copied = offset + line.len;
            cells += 1;
        }
        rest = rest[end + 5 ..];
    }
    if (cells == 0) return null;
    try out.appendSlice(a, raw[copied..]);
    if (hasImageMarkup(out.items) or !extraction.hasNumberedPhotoLabels(out.items)) return null;
    return try out.toOwnedSlice(a);
}

test "content aware OCR projects attachments only in private filename suggestions" {
    const a = std.testing.allocator;
    const img = "![image](image_3.png)";
    const labels = "<td>01.JPG</td><td>02.JPG</td><td>03.JPG</td><td>04.JPG</td>";
    const grid = "<table><tr><td>" ++ img ++ "</td><td>\n  " ++ img ++ "\n<br />\n05.JPG\n</td></tr><tr>" ++ labels ++ "</tr></table>";
    const clean = (try suggestionGrid(a, grid)).?;
    defer a.free(clean);
    try std.testing.expectEqualStrings("<table><tr><td></td><td>\n\n<br />\n05.JPG\n</td></tr><tr>" ++ labels ++ "</tr></table>", clean);
    const mixed = "<td>05.JPG\r\n" ++ img ++ "\r\n06.JPG\r" ++ img ++ "\r07.JPG</td>";
    const kept = (try suggestionGrid(a, labels ++ mixed)) orelse return error.TestUnexpectedResult;
    defer a.free(kept);
    try std.testing.expectEqualStrings(labels ++ "<td>05.JPG\r\n\r\n06.JPG\r\r07.JPG</td>", kept);
    for ([_][]const u8{ grid ++ img, grid ++ "<td>" ++ img ++ " text</td>", grid ++ "<td>![image](x.png)</td>", "<td>" ++ img ++ "</td>", grid ++ "<figure>photo</figure>" }) |invalid|
        try std.testing.expect(try suggestionGrid(a, invalid) == null);
}

/// A legacy contact sheet may alternate rows of generated placeholders and
/// printed filenames. Preserve the complete grid only for a strict, ordered
/// subset of those labels. Never splice a new label or title into old text.
pub fn frozenContactGrid(a: Allocator, before: []const u8, after: []const u8) !?[]u8 {
    const tag = "<table>";
    const start = std.mem.indexOf(u8, before, tag) orelse return null;
    if (std.mem.indexOf(u8, before, "<td>![image](image_") == null or
        std.mem.indexOfAny(u8, before[0..start], "<>!|") != null or
        std.mem.indexOfAny(u8, after, "<>!|") != null) return null;
    const stamp = nativeStamp(after) orelse return null;
    if (!std.mem.endsWith(u8, std.mem.trimEnd(u8, after, &std.ascii.whitespace), stamp)) return null;
    if (extraction.identifiersConflict(stamp, before)) return null;
    var rest = before[start + tag.len ..];
    var labels = std.mem.tokenizeAny(u8, after, &std.ascii.whitespace);
    // The witness supplies an entire reading. Dropping or normalizing a
    // heading is a substitution even if every remaining filename matches.
    var prefix = std.mem.tokenizeAny(u8, before[0..start], &std.ascii.whitespace);
    while (prefix.next()) |word| {
        if (extraction.footerIdentifier(word) or extraction.numberedLabel(word) or
            !std.mem.eql(u8, word, labels.next() orelse return null)) return null;
    }
    var requested = labels.next() orelse return null;
    if (!extraction.numberedLabel(requested)) return null;
    var candidate_footer: ?[]const u8 = null;
    var matched: usize = 0;
    var total: usize = 0;
    var copied: usize = 0;
    var out: std.ArrayList(u8) = .empty;
    defer out.deinit(a);
    while (consumeTag(&rest, "<tr>")) {
        var width: usize = 0;
        while (consumeTag(&rest, "<td>")) {
            const end = std.mem.indexOfScalar(u8, rest, '<') orelse return null;
            const placeholder = rest[0..end];
            if (!attachmentLine(placeholder) or std.mem.indexOfAny(u8, placeholder, &std.ascii.whitespace) != null) return null;
            const offset = before.len - rest.len;
            try out.appendSlice(a, before[copied..offset]);
            copied = offset + end;
            rest = rest[end..];
            if (!consumeTag(&rest, "</td>")) return null;
            width += 1;
        }
        if (width == 0 or !consumeTag(&rest, "</tr>") or !consumeTag(&rest, "<tr>")) return null;
        for (0..width) |_| {
            if (!consumeTag(&rest, "<td>")) return null;
            const end = std.mem.indexOfScalar(u8, rest, '<') orelse return null;
            const label = std.mem.trim(u8, rest[0..end], &std.ascii.whitespace);
            if (!extraction.numberedLabel(label) or std.mem.indexOfAny(u8, label, " \t\r\n/\\:!|") != null) return null;
            if (std.mem.eql(u8, requested, label)) {
                matched += 1;
                const next = labels.next() orelse return null;
                if (extraction.numberedLabel(next)) {
                    requested = next;
                } else {
                    candidate_footer = next;
                    requested = "";
                }
            }
            total += 1;
            rest = rest[end..];
            if (!consumeTag(&rest, "</td>")) return null;
        }
        if (!consumeTag(&rest, "</tr>")) return null;
    }
    if (requested.len != 0 or total < 4 or matched == total or !consumeTag(&rest, "</table>")) return null;
    // Accept a page number before the shared identifier, on the same or
    // a separate line. Other trailing content needs independent review.
    var footer = std.mem.tokenizeAny(u8, rest, &std.ascii.whitespace);
    const first = footer.next() orelse return null;
    if (!std.mem.eql(u8, first, candidate_footer orelse return null)) return null;
    if (!std.mem.eql(u8, first, stamp)) {
        for (first) |byte| if (!std.ascii.isDigit(byte)) return null;
        if (!std.mem.eql(u8, footer.next() orelse return null, stamp) or
            !std.mem.eql(u8, labels.next() orelse return null, stamp)) return null;
    }
    if (footer.next() != null or labels.next() != null) return null;
    try out.appendSlice(a, before[copied..]);
    return try out.toOwnedSlice(a);
}

fn consumeTag(input: *[]const u8, tag: []const u8) bool {
    const rest = std.mem.trimStart(u8, input.*, &std.ascii.whitespace);
    if (!std.mem.startsWith(u8, rest, tag)) return false;
    input.* = rest[tag.len..];
    return true;
}

test "content aware OCR protects contact sheet cells only on bound ordered filename loss" {
    const a = std.testing.allocator;
    const tile = "<td>![image](image_1.png)</td>";
    const grid = "<table><tr>" ++ tile ++ tile ++ tile ++ tile ++ "</tr><tr><td>01.JPG</td><td>02.JPG</td><td>03.JPG</td><td>04.JPG</td></tr></table>\n7 TEST000012";
    const current = "01.JPG\n03.JPG\n7\nTEST000012";
    const result = (try frozenContactGrid(a, grid, current)).?;
    defer a.free(result);
    try std.testing.expectEqualStrings("<table><tr>" ++ "<td></td>" ++ "<td></td>" ++ "<td></td>" ++ "<td></td>" ++ "</tr><tr><td>01.JPG</td><td>02.JPG</td><td>03.JPG</td><td>04.JPG</td></tr></table>\n7 TEST000012", result);
    const titled = "Plate A-7\n\n" ++ grid;
    const agreed = (try frozenContactGrid(a, titled, "Plate\tA-7\r\n" ++ current)).?;
    defer a.free(agreed);
    try std.testing.expect(std.mem.startsWith(u8, agreed, "Plate A-7\n\n<table>"));
    for ([_][]const u8{ current, "Plate A-8\n" ++ current, "Plate a-7\n" ++ current, "Plate A-7\nextra\n" ++ current, "Plate A-7 00.J\n" ++ current }) |changed|
        try std.testing.expect(try frozenContactGrid(a, titled, changed) == null);
    try std.testing.expect(try frozenContactGrid(a, grid, "New heading\n" ++ current) == null);
    for ([_][]const u8{ "TEST000012", "01.JPG\n7 TEST000013", "01.JPG 02.JPG 03.JPG 04.JPG\n7\nTEST000012", "03.JPG 01.JPG\n7\nTEST000012", "03.JPG 33.JPG\n7\nTEST000012", "02.JPG 02.JPG\n7\nTEST000012", "02.JPG 03partial\n7\nTEST000012", "01.JPG\n8\nTEST000012", "01.JPG\n7\nTEST000013" }) |v|
        try std.testing.expect(try frozenContactGrid(a, grid, v) == null);
    for ([_][]const u8{ "image_1.pnX", "x1.png", "http://1.png", "image_1.png) word", "image_1.png)![image](image_1.png" }) |bad| {
        const mixed = try std.mem.replaceOwned(u8, a, grid, "image_1.png", bad);
        defer a.free(mixed);
        try std.testing.expect(try frozenContactGrid(a, mixed, current) == null);
    }
}

/// A frozen witness must be safe to publish as literal text. Unlike
/// ordinary parsing, unknown image syntax makes the whole witness ineligible.
pub fn hasImageMarkup(text: []const u8) bool {
    return hasFigure(text) or std.mem.indexOf(u8, text, "![") != null or
        std.ascii.findIgnoreCase(text, "<img") != null or std.ascii.findIgnoreCase(text, "</img") != null;
}

/// Only structured PDF OCR is projected. Native PDF text and explicit image
/// grounding remain verbatim. Never concatenate tokens across removed blocks.
pub fn project(a: Allocator, native: []const u8, raw: []const u8) !?Projection {
    const figure = hasFigure(raw);
    const stamp = nativeStamp(native);
    if (!figure and stamp == null) return null;
    var result: std.ArrayList(u8) = .empty;
    defer result.deinit(a);
    var prefix = raw.len;
    if (figure) {
        var rest = raw;
        while (nextMarker(rest)) |start| {
            prefix = @min(prefix, raw.len - rest.len + start);
            try result.appendSlice(a, rest[0..start]);
            rest = rest[start..];
            if (rest[0] == '!') {
                const end = closingDelimiter(rest[2..], '[', ']') orelse {
                    rest = "";
                    break;
                };
                rest = rest[end + 3 ..];
                if (std.mem.startsWith(u8, rest, "(")) {
                    const target = closingDelimiter(rest[1..], '(', ')') orelse {
                        rest = "";
                        break;
                    };
                    rest = rest[target + 2 ..];
                }
            } else {
                if (rest[1] == '/') {
                    result.clearRetainingCapacity();
                    prefix = 0;
                    rest = "";
                    break;
                }
                const end = std.ascii.findIgnoreCase(rest, "</figure>") orelse {
                    rest = "";
                    break;
                };
                if (std.ascii.findIgnoreCase(rest[7..end], "<figure") != null) {
                    rest = "";
                    break;
                }
                rest = rest[end + 9 ..];
            }
            if (result.items.len != 0 and rest.len != 0) try result.append(a, '\n');
        }
        try result.appendSlice(a, rest);
    }
    const text = if (figure) result.items else raw;
    const trimmed = std.mem.trimEnd(u8, text, &std.ascii.whitespace);
    var conflict = false;
    if (stamp) |id| {
        if (stampStart(trimmed, id)) |start| {
            if (!std.mem.eql(u8, trimmed[start..], id)) {
                return .{ .literal = try std.mem.concat(a, u8, &.{ text[0..start], id, text[trimmed.len..] }), .repaired = true, .figure = figure, .conflict = false, .unchanged_prefix = @min(prefix, start) };
            }
        } else {
            var tokens = std.mem.tokenizeAny(u8, text, &std.ascii.whitespace);
            conflict = true;
            while (tokens.next()) |token| if (matchesStampToken(token, id)) {
                conflict = false;
                break;
            };
        }
    }
    if (!figure and !conflict) return null;
    return .{ .literal = try a.dupe(u8, text), .repaired = false, .figure = figure, .conflict = conflict, .unchanged_prefix = prefix };
}

// A reader can place a stamp in its own table cell or emphasize it in
// Markdown. Require matching wrappers and a complete token. Attributes,
// adjacent prose and partial identifiers remain ambiguous.
pub fn matchesStampToken(token: []const u8, id: []const u8) bool {
    if (std.mem.eql(u8, token, id)) return true;
    inline for (.{ "th", "td" }) |cell| {
        const open = "<" ++ cell ++ ">";
        const close = "</" ++ cell ++ ">";
        if (token.len == id.len + open.len + close.len and
            std.ascii.eqlIgnoreCase(token[0..open.len], open) and
            std.mem.eql(u8, token[open.len..][0..id.len], id) and
            std.ascii.eqlIgnoreCase(token[token.len - close.len ..], close)) return true;
    }
    for ([_][]const u8{ "*", "**", "_", "__", "`" }) |wrapper| {
        if (token.len == id.len + 2 * wrapper.len and std.mem.startsWith(u8, token, wrapper) and std.mem.endsWith(u8, token, wrapper) and std.mem.eql(u8, token[wrapper.len..][0..id.len], id)) return true;
    }
    return false;
}

test "content aware OCR preserves exact table cell stamps without accepting partial identifiers" {
    const a = std.testing.allocator;
    const id = "TEST00001234";
    for ([_][]const u8{ "<th>TEST00001234</th>", "<TD>TEST00001234</TD>" }) |valid| {
        try std.testing.expect(try project(a, id, valid) == null);
    }
    for ([_][]const u8{ "<th>TEST00001234</td>", "<td>TEST000012345</td>", "<th>TEST00001235</th>", "<td>TEST00001234!</td>", "<th>TEST00001234" }) |invalid| {
        const check = (try project(a, id, invalid)).?;
        defer a.free(check.literal);
        try std.testing.expect(check.conflict);
        try std.testing.expectEqualStrings(invalid, check.literal);
    }
}
