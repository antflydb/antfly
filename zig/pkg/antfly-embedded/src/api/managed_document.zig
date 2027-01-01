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

//! Wire grammar shared by remote clients, HTTP admission and the primary
//! owner. Only the owner can decide whether the referenced paths are public.
const std = @import("std");
const Value = std.json.Value;

pub const max_filter_bytes = 2048;
pub const max_name_bytes = 256;
pub const max_path_depth = 16;
const max_terms = 16;

pub fn validField(name: []const u8) bool {
    if (name.len == 0 or name.len > max_name_bytes or !std.ascii.isAlphabetic(name[0])) return false;
    for (name[1..]) |c| if (!std.ascii.isAlphanumeric(c) and c != '_') return false;
    return true;
}

pub fn validPath(path: []const u8, nested: bool) bool {
    if (!nested) return validField(path);
    if (path.len > max_name_bytes) return false;
    var parts = std.mem.splitScalar(u8, path, '.');
    var depth: usize = 0;
    while (parts.next()) |part| {
        depth += 1;
        if (depth > max_path_depth or !validField(part)) return false;
    }
    return true;
}

pub const Filter = struct {
    parsed: std.json.Parsed(Value),
    paths: [max_terms][]const u8,
    count: usize,

    pub fn referencedPaths(self: *const Filter) []const []const u8 {
        return self.paths[0..self.count];
    }

    pub fn deinit(self: *Filter) void {
        self.parsed.deinit();
        self.* = undefined;
    }
};

pub fn validateFilter(a: std.mem.Allocator, json: []const u8) !void {
    var filter = try parseFilter(a, json);
    defer filter.deinit();
}

pub fn parseFilter(a: std.mem.Allocator, json: []const u8) !Filter {
    if (json.len == 0 or json.len > max_filter_bytes) return error.InvalidQueryRequest;
    var parsed = std.json.parseFromSlice(Value, a, json, .{ .duplicate_field_behavior = .@"error", .max_value_len = max_filter_bytes }) catch |err| switch (err) {
        error.OutOfMemory => return err,
        else => return error.InvalidQueryRequest,
    };
    errdefer parsed.deinit();
    const root = parsed.value;
    if (root != .object or root.object.count() != 1) return error.InvalidQueryRequest;
    const terms: []const Value = if (root.object.get("conjuncts")) |list| blk: {
        if (list != .array or list.array.items.len == 0 or list.array.items.len > max_terms) return error.InvalidQueryRequest;
        break :blk list.array.items;
    } else &.{root};
    var seen: [max_terms][]const u8 = undefined;
    for (terms, 0..) |node, i| {
        const path = try termPath(node);
        for (seen[0..i]) |other| if (std.mem.eql(u8, path, other)) return error.InvalidQueryRequest;
        seen[i] = path;
    }
    return .{ .parsed = parsed, .paths = seen, .count = terms.len };
}

fn termPath(node: Value) ![]const u8 {
    if (node != .object or node.object.count() != 1) return error.InvalidQueryRequest;
    const term = node.object.get("term") orelse return error.InvalidQueryRequest;
    if (term != .object) return error.InvalidQueryRequest;
    const path, const scalar = switch (term.object.count()) {
        1 => blk: {
            const name = term.object.keys()[0];
            // Reserved members need the explicit shape. A missing operand
            // must never be reinterpreted as a shorthand field name.
            for ([_][]const u8{ "path", "field", "value", "term" }) |reserved|
                if (std.mem.eql(u8, name, reserved)) return error.InvalidQueryRequest;
            break :blk .{ name, term.object.values()[0] };
        },
        2 => blk: {
            const name = term.object.get("path") orelse return error.InvalidQueryRequest;
            if (name != .string) return error.InvalidQueryRequest;
            const value = term.object.get("value") orelse return error.InvalidQueryRequest;
            break :blk .{ name.string, value };
        },
        else => return error.InvalidQueryRequest,
    };
    if (!validPath(path, true)) return error.InvalidQueryRequest;
    switch (scalar) {
        .string, .integer, .bool => return path,
        else => return error.InvalidQueryRequest,
    }
}
