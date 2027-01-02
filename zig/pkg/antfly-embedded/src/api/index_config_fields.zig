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

//! Read catalog metadata without importing native embedding providers.
const std = @import("std");
const db_types = @import("../storage/db/types.zig");
const coverage_policy_mod = @import("coverage_policy.zig");

pub fn parseIndexKind(value: std.json.Value) !db_types.IndexKind {
    if (value != .object) return .full_text;
    const type_value = value.object.get("type") orelse return .full_text;
    if (type_value != .string) return error.InvalidCreateTableRequest;
    if (std.mem.eql(u8, type_value.string, "full_text")) return .full_text;
    if (std.mem.eql(u8, type_value.string, "graph")) return .graph;
    if (std.mem.eql(u8, type_value.string, "algebraic")) return .algebraic;
    if (std.mem.eql(u8, type_value.string, "embeddings")) {
        const sparse = if (value.object.get("sparse")) |sparse_value| switch (sparse_value) {
            .bool => sparse_value.bool,
            else => return error.InvalidCreateTableRequest,
        } else false;
        return if (sparse) .sparse_vector else .dense_vector;
    }
    return error.UnsupportedCreateTableRequest;
}

pub fn runtimeJson(alloc: std.mem.Allocator, kind: db_types.IndexKind, value: std.json.Value) ![]u8 {
    if (value != .object) return alloc.dupe(u8, "{}");
    var out = std.ArrayListUnmanaged(u8).empty;
    defer out.deinit(alloc);
    try out.append(alloc, '{');
    var first = true;
    var it = value.object.iterator();
    while (it.next()) |entry| {
        if (isCatalogMetadataField(kind, entry.key_ptr.*)) continue;
        if (!first) try out.append(alloc, ',');
        first = false;
        try appendJsonString(alloc, &out, entry.key_ptr.*);
        try out.append(alloc, ':');
        const encoded = try std.fmt.allocPrint(alloc, "{f}", .{std.json.fmt(entry.value_ptr.*, .{})});
        defer alloc.free(encoded);
        try out.appendSlice(alloc, encoded);
    }
    try out.append(alloc, '}');
    return try out.toOwnedSlice(alloc);
}

/// Fields owned by the table/catalog API rather than an index runtime. Keep
/// this boundary centralized: leaking private lifecycle metadata into strict
/// runtime parsers changes config hashes and can strand an index incarnation.
pub fn isCatalogMetadataField(kind: db_types.IndexKind, field: []const u8) bool {
    if (std.mem.eql(u8, field, "type") or
        std.mem.eql(u8, field, "name") or
        std.mem.eql(u8, field, "description") or
        std.mem.eql(u8, field, "validation") or
        std.mem.eql(u8, field, "enrichments") or
        std.mem.eql(u8, field, "derive_from_schema") or
        (kind == .algebraic and std.mem.eql(u8, field, "aggregates")) or
        std.mem.eql(u8, field, coverage_policy_mod.metric_controls_field) or
        std.mem.eql(u8, field, coverage_policy_mod.incarnation_field) or
        std.mem.eql(u8, field, coverage_policy_mod.legacy_coverage_incarnation_field))
    {
        return true;
    }
    return kind != .algebraic and std.mem.eql(u8, field, "version");
}

pub fn appendJsonString(alloc: std.mem.Allocator, out: *std.ArrayListUnmanaged(u8), value: []const u8) !void {
    const escaped = try std.fmt.allocPrint(alloc, "{f}", .{std.json.fmt(value, .{})});
    defer alloc.free(escaped);
    try out.appendSlice(alloc, escaped);
}
