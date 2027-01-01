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

//! Text ranking statistics of several document sets scored as one.
//!
//! An owner reports, for each text field a prepared search scores, its
//! document count, total field length and the document frequency of each
//! query term. Summed over owners and layers, and sent back with the search,
//! every part ranks with the same inverse document frequencies and average
//! length. The wire form is the search request's own statistics field.

const std = @import("std");
const A = std.mem.Allocator;

pub const Term = struct { term: []const u8, doc_freq: u32 = 0 };
pub const Field = struct { field: []const u8, global_doc_count: u32 = 0, global_total_field_len: u64 = 0, term_doc_freqs: []const Term = &.{} };
pub const request_field = "_distributed_text_stats";

/// Sums reports by field and term. Returns null when no part reports a field.
pub fn merge(a: A, parts: []const []const u8) !?[]const u8 {
    var fields: std.ArrayList(Field) = .empty;
    var terms: std.ArrayList(std.ArrayList(Term)) = .empty;
    for (parts) |part| {
        if (part.len == 0) continue;
        const reported = std.json.parseFromSliceLeaky([]const Field, a, part, .{ .ignore_unknown_fields = true }) catch return error.CypherInvalidSearchResult;
        for (reported) |item| {
            const index = for (fields.items, 0..) |known, position| {
                if (std.mem.eql(u8, known.field, item.field)) break position;
            } else added: {
                try fields.append(a, .{ .field = item.field });
                try terms.append(a, .empty);
                break :added fields.items.len - 1;
            };
            fields.items[index].global_doc_count +|= item.global_doc_count;
            fields.items[index].global_total_field_len +|= item.global_total_field_len;
            for (item.term_doc_freqs) |term| {
                const known = for (terms.items[index].items) |*entry| {
                    if (std.mem.eql(u8, entry.term, term.term)) break entry;
                } else null;
                if (known) |entry| entry.doc_freq +|= term.doc_freq else try terms.items[index].append(a, term);
            }
        }
    }
    if (fields.items.len == 0) return null;
    for (fields.items, terms.items) |*field, list| field.term_doc_freqs = list.items;
    return try std.json.Stringify.valueAlloc(a, fields.items, .{});
}

/// A prepared search request that scores with the given statistics.
pub fn inject(a: A, prepared_json: []const u8, statistics: []const u8) ![]const u8 {
    const body = std.mem.trimEnd(u8, prepared_json, " \t\r\n");
    if (body.len < 2 or body[0] != '{' or body[body.len - 1] != '}') return error.CypherSearchPreparationRequired;
    const inner = std.mem.trim(u8, body[1 .. body.len - 1], " \t\r\n");
    return std.fmt.allocPrint(a, "{{{s}{s}\"{s}\":{s}}}", .{ inner, if (inner.len == 0) "" else ",", request_field, statistics });
}

test "statistics of two layers sum by field and term" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const merged = (try merge(a, &.{
        "[{\"field\":\"text\",\"global_doc_count\":10,\"global_total_field_len\":100,\"term_doc_freqs\":[{\"term\":\"graph\",\"doc_freq\":4}]}]",
        "",
        "[{\"field\":\"text\",\"global_doc_count\":2,\"global_total_field_len\":30,\"term_doc_freqs\":[{\"term\":\"graph\",\"doc_freq\":1},{\"term\":\"code\",\"doc_freq\":2}]}]",
    })).?;
    const fields = try std.json.parseFromSliceLeaky([]const Field, a, merged, .{});
    try std.testing.expectEqual(@as(usize, 1), fields.len);
    try std.testing.expectEqual(@as(u32, 12), fields[0].global_doc_count);
    try std.testing.expectEqual(@as(u64, 130), fields[0].global_total_field_len);
    try std.testing.expectEqual(@as(u32, 5), fields[0].term_doc_freqs[0].doc_freq);
    try std.testing.expectEqual(@as(u32, 2), fields[0].term_doc_freqs[1].doc_freq);
    try std.testing.expect(try merge(a, &.{ "", "[]" }) == null);
    try std.testing.expectEqualStrings("{\"limit\":3,\"_distributed_text_stats\":[]}", try inject(a, "{\"limit\":3}", "[]"));
    try std.testing.expectEqualStrings("{\"_distributed_text_stats\":[]}", try inject(a, "{}", "[]"));
}
