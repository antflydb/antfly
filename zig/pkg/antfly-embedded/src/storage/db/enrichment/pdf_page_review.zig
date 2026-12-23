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

pub const max_fragments = 256;
pub const Fragment = struct { text: []const u8, bbox: [4]f64 };
pub const Review = struct {
    pdf_sha256: []const u8,
    reviewer: []const u8,
    fragments: []const Fragment,
};

pub fn validate(r: Review) !void {
    if (r.pdf_sha256.len != 64 or std.mem.trim(u8, r.reviewer, &std.ascii.whitespace).len == 0 or r.reviewer.len > 256 or r.fragments.len > max_fragments) return error.InvalidArtifactSeed;
    for (r.pdf_sha256) |c| if (!std.ascii.isDigit(c) and !(c >= 'a' and c <= 'f')) return error.InvalidArtifactSeed;
    var total: usize = 0;
    for (r.fragments, 0..) |fragment, i| {
        if (std.mem.trim(u8, fragment.text, " \t").len == 0) return error.InvalidArtifactSeed;
        for (fragment.text) |byte| if (byte < 32) return error.InvalidArtifactSeed;
        total +|= fragment.text.len +| @as(usize, @intFromBool(i != 0));
        if (total > 65536) return error.InvalidArtifactSeed;
        for (fragment.bbox) |v| if (!std.math.isFinite(v) or v < 0 or v > 1) return error.InvalidArtifactSeed;
        if (fragment.bbox[0] >= fragment.bbox[2] or fragment.bbox[1] >= fragment.bbox[3]) return error.InvalidArtifactSeed;
    }
}
pub fn pageBox(display: [4]f64, page: [4]f64, rotation: i32) ?[4]f64 {
    const l, const t, const r, const b = display;
    const normalized: [4]f64 = switch (@mod(rotation, 360)) {
        0 => .{ l, 1 - b, r, 1 - t },
        90 => .{ t, l, b, r },
        180 => .{ 1 - r, t, 1 - l, b },
        270 => .{ 1 - b, 1 - r, 1 - t, 1 - l },
        else => return null,
    };
    const x, const y, const x1, const y1 = page;
    const result: [4]f64 = .{ x + normalized[0] * (x1 - x), y + normalized[1] * (y1 - y), x + normalized[2] * (x1 - x), y + normalized[3] * (y1 - y) };
    for (result) |v| if (!std.math.isFinite(v)) return null;
    return if (result[0] < result[2] and result[1] < result[3]) result else null;
}

/// The caller owns the unit through an arena. Its previous allocations are
/// kept until the synchronous sink returns. Retry replaces the same suffix.
pub fn replayOwned(a: Allocator, r: Review, generation: u64, unit: *extraction.Unit) !void {
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    var copy = unit.*;
    try replay(arena.allocator(), r, generation, &copy);
    const text = try a.dupe(u8, copy.text);
    errdefer a.free(text);
    const regions = try a.dupe(extraction.TextRegion, copy.text_regions);
    errdefer a.free(regions);
    const review = if (copy.page_review) |value| try value.clone(a) else null;
    a.free(unit.text);
    a.free(unit.text_regions);
    if (unit.page_review) |old| a.free(old.reviewer);
    unit.text = text;
    unit.text_regions = regions;
    unit.page_review = review;
}

pub fn apply(a: Allocator, r: Review, generation: u64, unit: *extraction.Unit) !void {
    if (!std.mem.eql(u8, unit.extraction_status orelse "", "failed_ocr") and extraction.pageQuality(unit.*).status != .needs_review) return error.InvalidDocumentExtractionState;
    return replay(a, r, generation, unit);
}

/// Caller has authenticated the prior decision against the exact PDF hash.
pub fn replay(a: Allocator, r: Review, generation: u64, unit: *extraction.Unit) !void {
    if (std.mem.startsWith(u8, unit.method, "visual_")) return error.InvalidDocumentExtractionState;
    const base_text = if (unit.page_review) |prior| prior.base_text_bytes else unit.text.len;
    const base_regions = if (unit.page_review) |prior| prior.base_region_count else unit.text_regions.len;
    if (base_text > unit.text.len or base_regions > unit.text_regions.len) return error.InvalidDocumentExtractionState;
    if (r.fragments.len == 0) {
        unit.text = unit.text[0..base_text];
        unit.text_regions = unit.text_regions[0..base_regions];
        unit.page_review = null;
        return;
    }
    // Retained page text can dwarf the bounded review. Size each arena buffer
    // once so appending a line does not leave an extra page-sized copy live.
    var size: usize = base_text;
    for (r.fragments) |fragment| size = size +| @intFromBool(size != 0) +| fragment.text.len;
    if (size > std.math.maxInt(u32)) return error.DocumentExtractionOffsetOverflow;
    var text = try std.ArrayList(u8).initCapacity(a, size);
    text.appendSliceAssumeCapacity(unit.text[0..base_text]);
    var regions = try std.ArrayList(extraction.TextRegion).initCapacity(a, base_regions + r.fragments.len);
    regions.appendSliceAssumeCapacity(unit.text_regions[0..base_regions]);
    for (r.fragments) |fragment| {
        if (text.items.len != 0) text.appendAssumeCapacity('\n');
        const start: u32 = @intCast(text.items.len);
        text.appendSliceAssumeCapacity(fragment.text);
        regions.appendAssumeCapacity(.{ .span = .{ start, @intCast(text.items.len) }, .bbox = pageBox(fragment.bbox, unit.page_bbox orelse return error.InvalidDocumentExtractionState, unit.page_rotation orelse 0) orelse return error.InvalidDocumentExtractionState });
    }
    unit.text = text.items;
    unit.text_regions = regions.items;
    unit.page_review = .{ .reviewer = r.reviewer, .source_generation = generation, .base_text_bytes = @intCast(base_text), .base_region_count = @intCast(base_regions) };
}

test "partial PDF review replaces and withdraws only the reviewed suffix" {
    const a = std.testing.allocator;
    var r = Review{ .pdf_sha256 = "ffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff", .reviewer = "reviewer", .fragments = &.{.{ .text = "été", .bbox = .{ 0, 0, 0.25, 0.5 } }} };
    try validate(r);
    try std.testing.expect(pageBox(r.fragments[0].bbox, .{ 0, 0, 50, 100 }, 45) == null);
    try std.testing.expect(pageBox(r.fragments[0].bbox, .{ 0, 10, 50, 10 }, 0) == null);
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    var unit: extraction.Unit = .{ .text = @constCast("native"), .unit_id = @constCast("page:1"), .unit_type = @constCast("page"), .method = @constCast("source"), .extraction_status = @constCast("failed_ocr"), .page_number = 1, .page_bbox = .{ 10, 20, 110, 220 }, .page_rotation = 90 };
    try apply(arena.allocator(), r, 4, &unit);
    try apply(arena.allocator(), r, 4, &unit);
    try std.testing.expectEqualStrings("native\nété", unit.text);
    try std.testing.expectEqual([2]u32{ 7, 12 }, unit.text_regions[0].span);
    try std.testing.expectEqual([4]f64{ 10, 20, 60, 70 }, unit.text_regions[0].bbox);
    const fingerprints = @import("document_unit_fingerprint.zig");
    const digest = try fingerprints.fingerprintAlloc(a, unit);
    defer a.free(digest);
    try std.testing.expect(fingerprints.isCurrent(digest));
    try std.testing.expectEqual(.v9, fingerprints.persistedVersion(digest).?);
    try std.testing.expect(try fingerprints.matchesPersistedFingerprint(a, unit, digest));
    unit.page_review.?.reviewer = "somebody else";
    try std.testing.expect(!try fingerprints.matchesPersistedFingerprint(a, unit, digest));
    r.fragments = &.{};
    try apply(arena.allocator(), r, 4, &unit);
    try std.testing.expectEqualStrings("native", unit.text);
    try std.testing.expect(unit.page_review == null and unit.text_regions.len == 0);
    try std.testing.expectEqualStrings("failed_ocr", unit.extraction_status.?);
}
