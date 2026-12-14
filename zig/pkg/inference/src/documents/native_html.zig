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

//! Text-only HTML fragments. Never resolve links, images, styles or scripts.
const std = @import("std");
const c = @import("contract.zig");
const A = std.mem.Allocator;
const eq = std.ascii.eqlIgnoreCase;

fn block(tag: []const u8) ?[]const u8 {
    if (tag.len == 2 and std.ascii.toLower(tag[0]) == 'h' and tag[1] >= '1' and tag[1] <= '6') return "heading";
    if (eq(tag, "li")) return "list_item";
    if (eq(tag, "td") or eq(tag, "th")) return "table_cell";
    if (eq(tag, "header")) return "header";
    if (eq(tag, "footer")) return "footer";
    for ([_][]const u8{ "p", "br", "section", "article", "div", "tr", "blockquote", "pre" }) |name| if (eq(name, tag)) return "paragraph";
    return null;
}

pub fn analyze(a: A, html: []const u8, page: *c.Page, limit: usize, control: c.Control) !void {
    page.kind = .page;
    page.coordinate_space = .none;
    var regions: std.ArrayList(c.Region) = .empty;
    var text: std.ArrayList(u8) = .empty;
    var start: usize = 0;
    var label: []const u8 = "paragraph";
    var hidden: ?[]const u8 = null;
    var i: usize = 0;
    var space = false;
    while (i <= html.len) {
        if (i % 4096 == 0) try control.check();
        if (i < html.len and html[i] != '<') {
            const ch = html[i];
            i += 1;
            if (hidden != null) continue;
            if (std.ascii.isWhitespace(ch)) {
                space = true;
                continue;
            }
            if (text.items.len > start and space) try text.append(a, ' ');
            space = false;
            if (ch == '&') {
                if (std.mem.indexOfScalar(u8, html[i..@min(i + 12, html.len)], ';')) |n| {
                    const entity = html[i - 1 .. i + n + 1];
                    const decoded = if (eq(entity, "&nbsp;")) " " else @import("antfly_documents").ooxml.decodedText(a, entity) catch |err| switch (err) {
                        error.OutOfMemory => return err,
                        else => entity,
                    };
                    try text.appendSlice(a, decoded);
                    i += n + 1;
                    continue;
                }
            }
            try text.append(a, ch);
            continue;
        }
        var next: []const u8 = "paragraph";
        const done = i == html.len;
        if (!done) {
            if (std.mem.startsWith(u8, html[i..], "<!--")) {
                i = (std.mem.indexOfPos(u8, html, i + 4, "-->") orelse return error.InvalidDocumentSource) + 3;
                continue;
            }
            const from = i + 1;
            var quote: u8 = 0;
            i = from;
            while (i < html.len) : (i += 1) {
                if (quote != 0) {
                    if (html[i] == quote) quote = 0;
                } else if (html[i] == '"' or html[i] == 39) quote = html[i] else if (html[i] == '>') break;
            }
            if (i == html.len) return error.InvalidDocumentSource;
            const closing = html[from] == '/';
            const raw = html[from + @as(usize, @intFromBool(closing)) .. i];
            const tag = raw[0 .. std.mem.indexOfAny(u8, raw, " /\r\n\t") orelse raw.len];
            i += 1;
            if (hidden) |name| {
                if (closing and eq(name, tag)) hidden = null;
                continue;
            }
            if (!closing and (eq(tag, "script") or eq(tag, "style") or eq(tag, "head") or eq(tag, "template"))) {
                hidden = tag;
                continue;
            }
            const kind = block(tag) orelse continue;
            if (!closing) next = kind;
        }
        if (text.items.len > start) {
            if (regions.items.len >= limit) return error.DocumentRegionLimitExceeded;
            try regions.append(a, .{ .id = regions.items.len, .text = try a.dupe(u8, text.items[start..]), .label = label, .origin = .native, .text_start = start, .text_end = text.items.len });
            try text.append(a, '\n');
            start = text.items.len;
        }
        label = next;
        if (done) break;
    }
    page.native_text = std.mem.trimEnd(u8, text.items, "\n");
    page.regions = regions.items;
}
