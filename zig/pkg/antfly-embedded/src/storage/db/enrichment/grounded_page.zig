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
    missing: []const PixelBox = &.{},
    candidates: []const Candidate = &.{},
    recovery_reader: []const u8 = "",
};

pub fn decode(a: std.mem.Allocator, raw: []const u8, model: []const u8, w: u32, h: u32) !Page {
    if (raw.len > 512 * 1024 or w == 0 or h == 0) return error.InvalidDetection;
    const rows = try std.json.parseFromSliceLeaky([]const Response, a, raw, .{ .ignore_unknown_fields = true });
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
fn covered(box: PixelBox, text: PixelBox) bool {
    const intersection = @max(0, @min(box[2], text[2]) - @max(box[0], text[0])) * @max(0, @min(box[3], text[3]) - @max(box[1], text[1]));
    const area = (box[2] - box[0]) * (box[3] - box[1]);
    const ref = (text[2] - text[0]) * (text[3] - text[1]);
    return area > 0 and ref > 0 and intersection >= 0.7 * area and intersection >= 0.5 * ref;
}

pub fn coversNative(unit: document.Unit, page: Page) bool {
    const d = unit.native_text_diagnostics orelse return false;
    const g = d.glyph_mappings orelse return false;
    if (!d.extraction_complete or d.semantic_coverage == .unknown or d.has_unrendered_annotations or d.actual_text_incomplete or d.outline_fallback or d.outside_page_runs != 0 or d.invisible_runs != 0 or d.unaligned_runs != 0 or d.unpositioned_spans != 0 or d.emitted_run_count == 0 or d.emitted_run_count != d.source_run_count or g.direct == 0 or g.fallback != 0 or g.unresolved != 0 or (unit.page_rotation orelse 0) != 0) return false;
    if (page.detections.len == 0 or unit.text_regions.len > 1024 or !document.hasMeaningfulOcrContent(unit.text) or document.uncertainIdentifier(unit.text) or std.ascii.findIgnoreCase(unit.text, "[redacted]") != null) return false;
    const b = unit.page_bbox orelse return false;
    const scale = @as(f64, @floatFromInt(unit.ocr_effective_render_dpi orelse return false)) / 72;
    const h: f64 = @floatFromInt(page.height);
    if (scale <= 0 or @ceil((b[2] - b[0]) * scale) != @as(f64, @floatFromInt(page.width)) or @ceil((b[3] - b[1]) * scale) != h) return false;
    for (page.detections) |det| {
        if (det.confidence < 0.9) return false;
        for (unit.text_regions) |region| {
            const t = region.bbox;
            if (covered(det.bbox, .{ (t[0] - b[0]) * scale, h - (t[3] - b[1]) * scale, (t[2] - b[0]) * scale, h - (t[1] - b[1]) * scale })) break;
        } else return false;
    }
    return true;
}

pub fn missingRegions(a: std.mem.Allocator, page: Page, regions: []const document.OcrReaderRegion) ![]const PixelBox {
    var boxes: std.ArrayList(PixelBox) = .empty;
    errdefer boxes.deinit(a);
    for (page.detections) |det| {
        for (regions) |region| {
            if (region.coordinate_space == .image_pixels_top_left and document.hasMeaningfulOcrContent(region.text) and covered(det.bbox, region.bbox orelse continue)) break;
        } else try boxes.append(a, det.bbox);
    }
    return boxes.toOwnedSlice(a);
}

const recovery = @import("ocr_region_recovery.zig");
pub const Candidate = struct { box: PixelBox, text: []const u8 };
pub fn plan(a: std.mem.Allocator, unit: document.Unit, w: u32, h: u32, limit: u8) !?recovery.Plan {
    const raw = unit.grounded_page_json orelse return null;
    var decoded = try std.json.parseFromSlice(Page, a, raw, .{});
    defer decoded.deinit();
    const page = decoded.value;
    if (page.width != w or page.height != h or page.missing.len == 0) return null;
    var result = recovery.Plan{};
    for (page.missing) |missing| {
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

pub fn addReview(a: std.mem.Allocator, work: std.mem.Allocator, unit: *document.Unit, box: PixelBox, line: []const u8, model: []const u8) !void {
    var decoded = try std.json.parseFromSlice(Page, work, unit.grounded_page_json.?, .{});
    defer decoded.deinit();
    var page = decoded.value;
    var entries: [recovery.max_regions]Candidate = undefined;
    if (page.candidates.len >= entries.len or line.len > 8192) return error.InvalidDetection;
    @memcpy(entries[0..page.candidates.len], page.candidates);
    entries[page.candidates.len] = .{ .box = box, .text = line };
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
    try std.testing.expect((try missingRegions(a, page, &.{})).len == 1);
    try std.testing.expect((try missingRegions(a, page, &.{.{ .text = "NOTICE", .bbox = .{ 1, 2, 21, 12 }, .coordinate_space = .image_pixels_top_left }})).len == 0);
    try std.testing.expectError(error.InvalidDetection, decode(a, "[]", "sample", 100, 100));
    try std.testing.expectError(error.InvalidDetection, decode(a,
        \\[{"text":"","regions":[{"text":"","bbox":[1,2,101,12],"confidence":0.99,"coordinate_space":"image_pixels_top_left"}]}]
    , "sample", 100, 100));
}
