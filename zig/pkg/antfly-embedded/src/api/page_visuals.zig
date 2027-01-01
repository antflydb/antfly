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
const record_reader = @import("antfly-json").records;
const nav = @import("../storage/hierarchy_navigation.zig");
const V = std.json.Value;
const Allocator = std.mem.Allocator;
const invalid = error.InvalidDocumentExtractionState;

fn field(v: V, key: []const u8) !V {
    if (v != .object) return invalid;
    return v.object.get(key) orelse invalid;
}
fn string(v: V, key: []const u8) ![]const u8 {
    const s = try field(v, key);
    if (s != .string) return invalid;
    return s.string;
}

pub fn hits(root: V) ![]V {
    const rows = try field(root, "responses");
    if (rows != .array or rows.array.items.len != 1) return invalid;
    const h = try field(try field(rows.array.items[0], "hits"), "hits");
    if (h != .array or h.array.items.len > 100) return invalid;
    return h.array.items;
}

pub fn position(hit: V, name: []const u8) !nav.Position {
    const tuple = try field(hit, "_sort");
    if (tuple != .array or tuple.array.items.len != 2 or tuple.array.items[0] != .string or tuple.array.items[1] != .string) return invalid;
    return nav.parsePositionForArtifact(name, tuple.array.items[0].string) catch return invalid;
}

pub fn companion(req: anytype) !?[]const u8 {
    const children = req.hierarchy_children orelse return null;
    if (children.artifact_name != null or req.defer_hierarchy_child_hydration) return null;
    var result: ?[]const u8 = null;
    for (req.fields) |f| {
        if (!std.mem.startsWith(u8, f, "visuals:")) continue;
        const name = f["visuals:".len..];
        if (result != null or name.len == 0 or name.len > 128 or std.mem.eql(u8, children.unit_artifact_name orelse return error.InvalidQueryRequest, name)) return error.InvalidQueryRequest;
        for (name) |c| if (!std.ascii.isAlphanumeric(c) and c != '_' and c != '-') return error.InvalidQueryRequest;
        result = name;
    }
    return result;
}

// The two page streams can publish independently. Walk by position for speed,
// then prove identity against the content digest, canonical ID and page box.
pub fn attach(a: Allocator, literal: *V, visual: V, artifact: []const u8) !void {
    if (literal.* != .object) return invalid;
    const source = literal.object.getPtr("_source") orelse return invalid;
    const other = try field(visual, "_source");
    const l = try field(source.*, "provenance");
    const r = try field(other, "provenance");
    const digest = try string(l, "source_sha256");
    if (digest.len != 64 or !std.mem.eql(u8, digest, try string(r, "source_sha256"))) return error.HierarchyCursorStale;
    for (digest) |c| if (!std.ascii.isHex(c)) return invalid;
    const unit = try string(source.*, "unit_id");
    if (!std.mem.startsWith(u8, unit, "page:") or !std.mem.eql(u8, unit, try string(other, "unit_id"))) return error.HierarchyCursorStale;
    const Geometry = struct { page_number: u32, page_rotation: ?i32 = null, page_bbox: [4]f64 };
    const left = try record_reader.parseFromValueLeaky(Geometry, a, l, .{ .ignore_unknown_fields = true });
    const right = try record_reader.parseFromValueLeaky(Geometry, a, r, .{ .ignore_unknown_fields = true });
    if (!std.meta.eql(left, right) or left.page_number == 0 or (std.fmt.parseUnsigned(u32, unit[5..], 10) catch return invalid) != left.page_number) return error.HierarchyCursorStale;
    const method = try string(r, "method");
    const status = string(r, "extraction_status") catch "";
    const page = std.mem.eql(u8, method, "visual_page_description");
    const state: []const u8 = if (std.mem.eql(u8, method, "visual_failed") and std.mem.eql(u8, status, "failed_ocr")) "failed" else if (std.mem.eql(u8, method, "visual_skipped")) "skipped" else if (std.mem.eql(u8, method, "visual_abstained")) "abstained" else if ((page or std.mem.eql(u8, method, "visual_description")) and std.mem.eql(u8, status, "completed")) "completed" else return invalid;
    const generation = (try position(visual, artifact)).generation;
    const arr = try std.json.parseFromSliceLeaky(V, a, "[]", .{});
    var list = arr.array;
    if (std.mem.eql(u8, state, "completed")) {
        const text = try string(other, "text");
        const regions = try field(r, "text_regions");
        if (regions != .array or regions.array.items.len == 0 or regions.array.items.len > 8 or (page and regions.array.items.len != 1)) return invalid;
        const model = try string(r, "reader_model");
        if (model.len == 0 or model.len > 512) return invalid;
        const revision: ?[]const u8 = if (r.object.get("reader_revision")) |value| blk: {
            if (value == .null) break :blk null;
            if (value != .string or (value.string.len != 40 and value.string.len != 64)) return invalid;
            for (value.string) |c| if (!std.ascii.isHex(c)) return invalid;
            break :blk value.string;
        } else null;
        var offset: usize = 0;
        for (regions.array.items) |region| {
            const box = try record_reader.parseFromValueLeaky([4]f64, a, try field(region, "bbox"), .{});
            const span = try record_reader.parseFromValueLeaky([2]usize, a, try field(region, "span"), .{});
            if (box[0] >= box[2] or box[1] >= box[3] or span[0] != offset or span[1] <= offset or span[1] > text.len or span[1] - offset > 2048) return invalid;
            const caption = text[offset..span[1]];
            if (!std.unicode.utf8ValidateSlice(caption)) return invalid;
            offset = span[1];
            if (offset < text.len) {
                if (text[offset] != '\n' or offset + 1 == text.len) return invalid;
                offset += 1;
            }
            const value = try std.json.Stringify.valueAlloc(a, .{ .caption = caption, .generated = true, .quality = "needs_review", .model = model, .revision = revision, .method = method, .generation = generation, .artifact = artifact, .coordinate_space = "pdf_page_points", .bbox = box, .span = span }, .{});
            try list.append(try std.json.parseFromSliceLeaky(V, a, value, .{}));
        }
        if (offset != text.len) return invalid;
    }
    // Add the independently validated companion to the response only.
    // Legacy literal units may have no task summary.
    const provenance = source.object.getPtr("provenance") orelse return invalid;
    const entry = try provenance.object.getOrPut(a, "tasks");
    if (!entry.found_existing or entry.value_ptr.* == .null) entry.value_ptr.* = .{ .object = .empty };
    if (entry.value_ptr.* != .object) return invalid;
    const task: []const u8 = if (std.mem.eql(u8, state, "skipped")) "not_applicable" else if (std.mem.eql(u8, state, "abstained")) "completed" else state;
    try entry.value_ptr.object.put(a, "captioning", .{ .string = task });
    try source.object.put(a, "visuals", .{ .array = list });
    try source.object.put(a, "visual_status", .{ .string = state });
}
