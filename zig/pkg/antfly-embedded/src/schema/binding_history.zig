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
const json_helpers = @import("../api/json_helpers.zig");
const schema_mod = @import("table_schema_impl.zig");

const IndexLifetimes = struct {
    version: u32,
    births: std.json.ArrayHashMap(u32),
};
const index_lifetimes_field = "x-antfly-index-lifetimes";

/// These fields describe catalog object history and never change row semantics.
pub fn removeBindingHistory(root: *std.json.ObjectMap) void {
    _ = root.orderedRemove(index_lifetimes_field);
    _ = root.orderedRemove("x-antfly-column-lineage");
}
pub const IndexLifetimesProjection = struct {
    version: u32 = 0,
    @"x-antfly-index-lifetimes": ?IndexLifetimes = null,
    pub fn birth(self: @This(), name: []const u8) u32 {
        if (self.@"x-antfly-index-lifetimes") |stamp| {
            if (stamp.version == self.version) if (stamp.births.map.get(name)) |v| {
                if (v <= self.version) return v;
            };
        }
        return self.version;
    }
};

// Only a surviving relational row shape carries continuity across versions.
fn rowProperties(root: std.json.ObjectMap) ?std.json.ObjectMap {
    const mode = root.get("storage_mode") orelse return null;
    if (mode != .string or !std.mem.eql(u8, mode.string, "relational")) return null;
    const name = root.get("default_type") orelse return null;
    const definitions = root.get("document_schemas") orelse return null;
    if (name != .string or definitions != .object) return null;
    const row = definitions.object.get(name.string) orelse return null;
    if (row != .object) return null;
    const schema = row.object.get("schema") orelse return null;
    if (schema != .object) return null;
    const properties = schema.object.get("properties") orelse return null;
    return if (properties == .object) properties.object else null;
}

fn stampColumnLineage(a: std.mem.Allocator, root: *std.json.ObjectMap, old: std.json.ObjectMap, version: u32) !void {
    const prior = old.get("version") orelse std.json.Value{ .integer = 0 };
    const prior_version = switch (prior) {
        .integer => |v| std.math.cast(u32, v) orelse return,
        .number_string => |v| std.fmt.parseInt(u32, v, 10) catch return,
        else => return,
    };
    if (prior_version > version) return;
    // Equal versions already passed whole-schema semantic equality in
    // applySchemaRecord. Optional defaults can have different JSON spellings.
    if (prior_version < version) {
        const before = rowProperties(old) orelse return;
        const after = rowProperties(root.*) orelse return;
        if (!json_helpers.jsonValuesEqual(old.get("default_type").?, root.get("default_type").?)) return;
        var it = before.iterator();
        while (it.next()) |entry| {
            const current = after.get(entry.key_ptr.*) orelse return;
            if (!json_helpers.jsonValuesEqual(entry.value_ptr.*, current)) return;
        }
    }
    const start = schema_mod.columnLineage(old, prior_version);
    // A no-op carries forward only a lineage the predecessor actually had.
    if (start == version) return;
    var stamp: std.json.ObjectMap = .empty;
    try stamp.put(a, "version", .{ .integer = version });
    try stamp.put(a, "start", .{ .integer = start });
    try root.put(a, "x-antfly-column-lineage", .{ .object = stamp });
}

pub fn stampSchemaLifetimes(a: std.mem.Allocator, root: *std.json.ObjectMap, previous: []const u8, version: u32) !void {
    if (rowProperties(root.*) == null and root.get("relational_indexes") == null) return;
    const source = if (previous.len == 0) "{}" else previous;
    const old = std.json.parseFromSliceLeaky(std.json.Value, a, source, .{ .parse_numbers = false }) catch |err| switch (err) {
        error.OutOfMemory => return err,
        else => return,
    };
    if (old != .object) return;
    try stampColumnLineage(a, root, old.object, version);
    const indexes = root.get("relational_indexes") orelse return;
    if (indexes != .array or indexes.array.items.len == 0) return;
    const projection = record_reader.parseFromSliceLeaky(IndexLifetimesProjection, a, source, .{ .ignore_unknown_fields = true }) catch |err| switch (err) {
        error.OutOfMemory => return err,
        else => return,
    };
    var definitions: std.StringHashMapUnmanaged(std.json.Value) = .empty;
    if (old.object.get("relational_indexes")) |prior| if (prior == .array) {
        for (prior.array.items) |item| {
            if (item != .object) continue;
            const name = item.object.get("name") orelse continue;
            if (name == .string) try definitions.put(a, name.string, item);
        }
    };
    var births: std.json.ObjectMap = .empty;
    for (indexes.array.items) |item| {
        if (item != .object) return error.InvalidSchemaUpdateRequest;
        const key = item.object.get("name") orelse return error.InvalidSchemaUpdateRequest;
        if (key != .string) return error.InvalidSchemaUpdateRequest;
        const name = key.string;
        const prior = definitions.get(name) orelse continue;
        if (json_helpers.jsonValuesEqual(prior, item)) {
            try births.put(a, name, .{ .integer = projection.birth(name) });
        }
    }
    if (births.count() == 0) return;
    var stamp: std.json.ObjectMap = .empty;
    try stamp.put(a, "version", .{ .integer = version });
    try stamp.put(a, "births", .{ .object = births });
    try root.put(a, index_lifetimes_field, .{ .object = stamp });
}

/// Old catalogs may have no stamps. Once either image carries them, require
/// the exact successor derived from the predecessor and the new definitions.
pub fn validateSuccessor(a: std.mem.Allocator, before: std.json.ObjectMap, previous: []const u8, after: std.json.ObjectMap, successor: []const u8) !void {
    const fields = [_][]const u8{ index_lifetimes_field, "x-antfly-column-lineage" };
    for (fields) |key| {
        if (before.contains(key) or after.contains(key)) break;
    } else return;
    const version = after.get("version") orelse return error.InvalidIndexPublicationCandidate;
    if (version != .integer) return error.InvalidIndexPublicationCandidate;
    // Publication compares original JSON number spellings. Reconstruct its
    // exact input here, including nested column properties and index predicates.
    const parsed = try std.json.parseFromSliceLeaky(std.json.Value, a, successor, .{ .parse_numbers = false });
    var expected = parsed.object;
    removeBindingHistory(&expected);
    try stampSchemaLifetimes(a, &expected, previous, std.math.cast(u32, version.integer) orelse return error.InvalidIndexPublicationCandidate);
    for (fields) |key| {
        const wanted = expected.get(key);
        const supplied = after.get(key);
        if ((wanted == null) != (supplied == null)) return error.InvalidIndexPublicationCandidate;
        if (wanted) |value| if (!json_helpers.jsonValuesEqual(value, supplied.?)) return error.InvalidIndexPublicationCandidate;
    }
}
