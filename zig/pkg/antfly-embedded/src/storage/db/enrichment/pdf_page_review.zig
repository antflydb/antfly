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

//! A source-bound, partial observation of one published PDF page. The
//! authenticated retained unit owns the original text and failure state.
const std = @import("std");
const extraction = @import("document_extraction.zig");
const Allocator = std.mem.Allocator;

pub const Fragment = struct { text: []const u8, bbox: [4]f64 };
pub const Request = struct {
    artifact: []const u8,
    generation: u64,
    source_fingerprint: []const u8,
    pdf_sha256: []const u8,
    page: u32,
    reviewer: []const u8,
    fragments: []const Fragment,
};
const Envelope = struct { antfly_pdf_page_review: ?Request = null };

pub fn pending(a: Allocator, raw: []const u8, artifact: []const u8, generation: u64) !?std.json.Parsed(Envelope) {
    if (generation == 0 or std.mem.indexOf(u8, raw, "\"antfly_pdf_page_review\"") == null) return null;
    var parsed = std.json.parseFromSlice(Envelope, a, raw, .{ .ignore_unknown_fields = true }) catch |err| switch (err) {
        error.OutOfMemory => return err,
        else => return error.InvalidDocumentExtractionConfig,
    };
    errdefer parsed.deinit();
    if (parsed.value.antfly_pdf_page_review) |r| {
        if (generation == r.generation and std.mem.eql(u8, artifact, r.artifact)) {
            if (r.page == 0 or r.pdf_sha256.len != 64 or r.source_fingerprint.len == 0 or r.reviewer.len == 0 or r.reviewer.len > 256 or r.fragments.len > 256) return error.InvalidDocumentExtractionConfig;
            var total: usize = 0;
            for (r.fragments, 0..) |fragment, i| {
                if (std.mem.trim(u8, fragment.text, " \t").len == 0) return error.InvalidDocumentExtractionConfig;
                for (fragment.text) |byte| if (byte < 32) return error.InvalidDocumentExtractionConfig;
                total += fragment.text.len + @intFromBool(i != 0);
                if (total > 65536) return error.InvalidDocumentExtractionConfig;
                for (fragment.bbox) |v| if (!std.math.isFinite(v) or v < 0 or v > 1) return error.InvalidDocumentExtractionConfig;
                if (fragment.bbox[0] >= fragment.bbox[2] or fragment.bbox[1] >= fragment.bbox[3]) return error.InvalidDocumentExtractionConfig;
            }
            return parsed;
        }
    }
    parsed.deinit();
    return null;
}

fn pageBox(display: [4]f64, page: [4]f64, rotation: i32) ![4]f64 {
    const l, const t, const r, const b = display;
    const normalized: [4]f64 = switch (@mod(rotation, 360)) {
        0 => .{ l, 1 - b, r, 1 - t },
        90 => .{ t, l, b, r },
        180 => .{ 1 - r, t, 1 - l, b },
        270 => .{ 1 - b, 1 - r, 1 - t, 1 - l },
        else => return error.InvalidDocumentExtractionState,
    };
    const x, const y, const x1, const y1 = page;
    if (!(x < x1 and y < y1)) return error.InvalidDocumentExtractionState;
    return .{ x + normalized[0] * (x1 - x), y + normalized[1] * (y1 - y), x + normalized[2] * (x1 - x), y + normalized[3] * (y1 - y) };
}

/// The caller owns the unit through an arena. Its previous allocations are
/// kept until the synchronous sink returns. Retry replaces the same suffix.
pub fn apply(a: Allocator, r: Request, unit: *extraction.Unit) !void {
    if (unit.page_number != r.page or !std.mem.eql(u8, unit.extraction_status orelse "", "failed_ocr")) return error.InvalidDocumentExtractionState;
    const base_text = if (unit.page_review) |prior| prior.base_text_bytes else unit.text.len;
    const base_regions = if (unit.page_review) |prior| prior.base_region_count else unit.text_regions.len;
    if (base_text > unit.text.len or base_regions > unit.text_regions.len) return error.InvalidDocumentExtractionState;
    var text: std.ArrayList(u8) = .empty;
    try text.appendSlice(a, unit.text[0..base_text]);
    var regions: std.ArrayList(extraction.TextRegion) = .empty;
    try regions.appendSlice(a, unit.text_regions[0..base_regions]);
    for (r.fragments) |fragment| {
        if (text.items.len != 0) try text.append(a, '\n');
        const start = std.math.cast(u32, text.items.len) orelse return error.DocumentExtractionOffsetOverflow;
        try text.appendSlice(a, fragment.text);
        try regions.append(a, .{ .span = .{ start, std.math.cast(u32, text.items.len) orelse return error.DocumentExtractionOffsetOverflow }, .bbox = try pageBox(fragment.bbox, unit.page_bbox orelse return error.InvalidDocumentExtractionState, unit.page_rotation orelse 0) });
    }
    unit.text = text.items;
    unit.text_regions = regions.items;
    unit.page_review = if (r.fragments.len == 0) null else .{ .reviewer = r.reviewer, .source_generation = r.generation, .base_text_bytes = @intCast(base_text), .base_region_count = @intCast(base_regions) };
}

test "partial PDF review replaces and withdraws only the reviewed suffix" {
    const a = std.testing.allocator;
    const raw =
        \\{"antfly_pdf_page_review":{"artifact":"pages","generation":4,"pdf_sha256":"ffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff","source_fingerprint":"f","page":1,"reviewer":"reviewer","fragments":[{"text":"été","bbox":[0,0,0.25,0.5]}]}}
    ;
    try std.testing.expect((try pending(a, raw, "pages", 5)) == null);
    var parsed = (try pending(a, raw, "pages", 4)).?;
    defer parsed.deinit();
    var r = parsed.value.antfly_pdf_page_review.?;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    var unit: extraction.Unit = .{ .text = @constCast("native"), .unit_id = @constCast("page:1"), .unit_type = @constCast("page"), .method = @constCast("source"), .extraction_status = @constCast("failed_ocr"), .page_number = 1, .page_bbox = .{ 10, 20, 110, 220 }, .page_rotation = 90 };
    try apply(arena.allocator(), r, &unit);
    try apply(arena.allocator(), r, &unit);
    try std.testing.expectEqualStrings("native\nété", unit.text);
    try std.testing.expectEqual([2]u32{ 7, 12 }, unit.text_regions[0].span);
    try std.testing.expectEqual([4]f64{ 10, 20, 60, 70 }, unit.text_regions[0].bbox);
    const fingerprints = @import("document_unit_fingerprint.zig");
    const digest = try fingerprints.fingerprintAlloc(a, unit);
    defer a.free(digest);
    try std.testing.expectEqual(.v9, fingerprints.persistedVersion(digest).?);
    try std.testing.expect(try fingerprints.matchesPersistedFingerprint(a, unit, digest));
    unit.page_review.?.reviewer = "somebody else";
    try std.testing.expect(!try fingerprints.matchesPersistedFingerprint(a, unit, digest));
    r.fragments = &.{};
    try apply(arena.allocator(), r, &unit);
    try std.testing.expectEqualStrings("native", unit.text);
    try std.testing.expect(unit.page_review == null and unit.text_regions.len == 0);
    try std.testing.expectEqualStrings("failed_ocr", unit.extraction_status.?);
}
