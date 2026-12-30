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
const Allocator = std.mem.Allocator;
const types = @import("types.zig");

/// Manifests normally number unit ranges followed by chunk ranges, with
/// hundreds of payloads sharing each route. Keep the current ID inline and
/// look up dense inventories by ordinal. Older sparse or reordered inventories
/// still use the first matching (ID, kind, producer).
pub const Cursor = struct {
    const Range = types.DocumentArtifactChildRange;
    const Entry = struct {
        id: []const u8,
        previous: ?*const Range,
    };

    ranges: []const Range,
    kind: []const u8,
    producer: []const u8,
    dense: bool,
    index: ?usize = null,
    buffer: [32]u8 = undefined,
    len: usize = 0,
    previous: ?*const Range = null,

    fn format(buffer: *[32]u8, index: usize) []const u8 {
        return std.fmt.bufPrint(buffer, "range:{d:0>6}", .{index}) catch unreachable;
    }

    pub fn init(ranges: []const Range, kind: []const u8, producer: []const u8) Cursor {
        var buffer: [32]u8 = undefined;
        const dense = for (ranges, 0..) |range, i| {
            if (!std.mem.eql(u8, range.range_id, format(&buffer, i))) break false;
        } else true;
        return .{ .ranges = ranges, .kind = kind, .producer = producer, .dense = dense };
    }

    /// Returned IDs are borrowed until the next change of ordinal.
    pub fn at(self: *Cursor, index: usize) Entry {
        if (self.index != index) {
            self.index = index;
            const id = format(&self.buffer, index);
            self.len = id.len;
            const candidates = if (!self.dense) self.ranges else if (index < self.ranges.len) self.ranges[index..][0..1] else &.{};
            self.previous = for (candidates) |*candidate| {
                if ((self.dense or std.mem.eql(u8, candidate.range_id, id)) and
                    std.mem.eql(u8, candidate.range_kind, self.kind) and
                    std.mem.eql(u8, candidate.artifact_name, self.producer)) break candidate;
            } else null;
        }
        return .{ .id = self.buffer[0..self.len], .previous = self.previous };
    }

    pub fn route(self: *Cursor, index: usize) @import("enrichment/document_unit_payload.zig").Route {
        const entry = self.at(index);
        const range = entry.previous orelse return .{ .range_id = entry.id };
        return .{ .range_id = entry.id, .route_status = range.route_status orelse "local_committed", .owner_group_id = range.owner_group_id orelse 0 };
    }
};

pub fn jsonObjectStringDup(alloc: Allocator, object: std.json.ObjectMap, field_name: []const u8) ![]u8 {
    const value = object.get(field_name) orelse return "";
    if (value != .string) return "";
    return try alloc.dupe(u8, value.string);
}

pub fn jsonObjectOptionalStringDup(alloc: Allocator, object: std.json.ObjectMap, field_name: []const u8) !?[]u8 {
    const value = object.get(field_name) orelse return null;
    if (value != .string) return null;
    return try alloc.dupe(u8, value.string);
}

pub fn jsonObjectOptionalNestedStringDup(alloc: Allocator, object: std.json.ObjectMap, object_field: []const u8, string_field: []const u8) !?[]u8 {
    const value = object.get(object_field) orelse return null;
    if (value != .object) return null;
    return try jsonObjectOptionalStringDup(alloc, value.object, string_field);
}

pub fn jsonObjectU64(object: std.json.ObjectMap, field_name: []const u8) !u64 {
    const value = object.get(field_name) orelse return 0;
    if (value != .integer or value.integer < 0) return error.InvalidDocumentExtractionManifest;
    return std.math.cast(u64, value.integer) orelse return error.InvalidDocumentExtractionManifest;
}

pub fn jsonObjectUsize(object: std.json.ObjectMap, field_name: []const u8) !usize {
    return std.math.cast(usize, try jsonObjectU64(object, field_name)) orelse return error.InvalidDocumentExtractionManifest;
}

pub fn jsonObjectOptionalUsize(object: std.json.ObjectMap, field_name: []const u8) !?usize {
    const value = object.get(field_name) orelse return null;
    if (value != .integer or value.integer < 0) return error.InvalidDocumentExtractionManifest;
    return std.math.cast(usize, value.integer) orelse return error.InvalidDocumentExtractionManifest;
}

pub fn jsonObjectOptionalU64(object: std.json.ObjectMap, field_name: []const u8) !?u64 {
    const value = object.get(field_name) orelse return null;
    if (value != .integer or value.integer < 0) return error.InvalidDocumentExtractionManifest;
    return std.math.cast(u64, value.integer) orelse return error.InvalidDocumentExtractionManifest;
}

pub fn jsonObjectOptionalBool(object: std.json.ObjectMap, field_name: []const u8) !?bool {
    const value = object.get(field_name) orelse return null;
    if (value != .bool) return error.InvalidDocumentExtractionManifest;
    return value.bool;
}

pub fn documentArtifactChildRangesFromJsonAlloc(alloc: Allocator, object: std.json.ObjectMap) ![]types.DocumentArtifactChildRange {
    return decodeRanges(alloc, object.get("child_ranges") orelse .null);
}

fn decodeRanges(alloc: Allocator, value: std.json.Value) ![]types.DocumentArtifactChildRange {
    if (value != .array) return try alloc.alloc(types.DocumentArtifactChildRange, 0);

    const out = try alloc.alloc(types.DocumentArtifactChildRange, value.array.items.len);
    var initialized: usize = 0;
    errdefer {
        for (out[0..initialized]) |*range| range.deinit(alloc);
        if (out.len > 0) alloc.free(out);
    }

    for (value.array.items, 0..) |item, i| {
        if (item != .object) return error.InvalidDocumentExtractionManifest;
        var range: types.DocumentArtifactChildRange = .{
            .range_id = @constCast(""),
            .range_kind = @constCast(""),
            .artifact_name = @constCast(""),
            .split_boundary = @constCast(""),
            .placement = @constCast(""),
            .start_key = @constCast(""),
            .end_key_exclusive = @constCast(""),
            .last_key = @constCast(""),
        };
        errdefer range.deinit(alloc);
        range.range_id = try jsonObjectStringDup(alloc, item.object, "range_id");
        range.range_kind = try jsonObjectStringDup(alloc, item.object, "range_kind");
        range.artifact_name = try jsonObjectStringDup(alloc, item.object, "artifact_name");
        range.split_boundary = try jsonObjectStringDup(alloc, item.object, "split_boundary");
        range.placement = try jsonObjectStringDup(alloc, item.object, "placement");
        range.owner_group_id = try jsonObjectOptionalU64(item.object, "owner_group_id");
        range.placement_generation = try jsonObjectOptionalU64(item.object, "placement_generation");
        range.route_status = try jsonObjectOptionalStringDup(alloc, item.object, "route_status");
        range.split_eligible = try jsonObjectOptionalBool(item.object, "split_eligible");
        range.start_key = try jsonObjectStringDup(alloc, item.object, "start_key");
        range.end_key_exclusive = try jsonObjectStringDup(alloc, item.object, "end_key_exclusive");
        range.last_key = try jsonObjectStringDup(alloc, item.object, "last_key");
        range.child_count = try jsonObjectUsize(item.object, "child_count");
        range.text_bytes = try jsonObjectOptionalUsize(item.object, "text_bytes");
        out[i] = range;
        initialized += 1;
    }

    return out;
}

pub fn documentArtifactChildRangesFromManifestJsonAlloc(alloc: Allocator, manifest_json: []const u8) ![]types.DocumentArtifactChildRange {
    // Routing only consumes child_ranges. Skip potentially much larger
    // merge operations, provenance and OCR details in the same manifest.
    const Header = struct { child_ranges: std.json.Value = .null };
    const parsed = record_reader.parseFromSlice(Header, alloc, manifest_json, .{ .ignore_unknown_fields = true }) catch |err| switch (err) {
        error.UnexpectedToken => {
            // An arbitrary JSON asset may have a non-object root.
            var raw = try std.json.parseFromSlice(std.json.Value, alloc, manifest_json, .{});
            defer raw.deinit();
            if (raw.value != .object) return &.{};
            return documentArtifactChildRangesFromJsonAlloc(alloc, raw.value.object);
        },
        else => return err,
    };
    defer parsed.deinit();
    return decodeRanges(alloc, parsed.value.child_ranges);
}

pub fn freeDocumentArtifactChildRanges(alloc: Allocator, child_ranges: []types.DocumentArtifactChildRange) void {
    for (child_ranges) |*child_range| child_range.deinit(alloc);
    if (child_ranges.len > 0) alloc.free(child_ranges);
}

test "child range manifest releases partially parsed ranges" {
    try std.testing.checkAllAllocationFailures(std.testing.allocator, struct {
        fn run(alloc: Allocator) !void {
            const ranges = try documentArtifactChildRangesFromManifestJsonAlloc(alloc,
                \\{"child_ranges":[{"range_id":"range:1","range_kind":"unit","artifact_name":"units","split_boundary":"unit","placement":"remote","route_status":"remote_committed","start_key":"a","end_key_exclusive":"z","last_key":"y","child_count":1}]}
            );
            defer freeDocumentArtifactChildRanges(alloc, ranges);
            try std.testing.expectEqual(@as(usize, 1), ranges.len);
        }
    }.run, .{});
}

test "producer readiness local receipt migration budgets child ranges independently of merge operations" {
    const a = std.testing.allocator;
    var body: std.ArrayList(u8) = .empty;
    defer body.deinit(a);
    try body.appendSlice(a, "{\"merge_plan\":{\"operations\":[");
    for (0..512) |_| try body.appendSlice(a, "{\"op\":\"keep\",\"range_kind\":\"chunk\"},");
    try body.appendSlice(a,
        \\{}]},"child_ranges":[{"range_id":"one","range_kind":"unit","child_count":2}]}
    );
    var storage: [16384]u8 = undefined;
    var fixed = std.heap.FixedBufferAllocator.init(&storage);
    const ranges = try documentArtifactChildRangesFromManifestJsonAlloc(fixed.allocator(), body.items);
    defer freeDocumentArtifactChildRanges(fixed.allocator(), ranges);
    try std.testing.expectEqual(@as(usize, 1), ranges.len);
    try std.testing.expectEqualStrings("one", ranges[0].range_id);
    try std.testing.expectEqual(@as(usize, 2), ranges[0].child_count);
}
