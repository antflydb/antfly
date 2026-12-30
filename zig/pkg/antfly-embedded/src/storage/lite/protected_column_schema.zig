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

//! Restricted native relational schema for encrypted-column point operations.
const std = @import("std");

const Kind = enum { keyword, integer, boolean, blob };
pub const Index = struct {
    name: []const u8,
    column: []const u8,
    read_role: ?[]const u8 = null,
};
pub const max_indexes = 64;
pub const IndexMask = std.StaticBitSet(max_indexes);

/// Resolve the permitted physical candidates before the storage planner
/// checks readiness or samples posting lists. Both native and retained
/// page readers use schema ordinals from the same signed owner grant.
pub const IndexAccess = struct {
    pub const Mode = enum { primary, automatic, ordered_equality };

    ordinals: IndexMask = .empty,
    candidates: [max_indexes][]const u8 = undefined,

    pub fn select(schema: Schema, granted: IndexMask, conditions: anytype, mode: Mode) IndexAccess {
        var result: IndexAccess = .{};
        if (mode == .primary) return result;
        var indexes = granted.iterator(.{});
        while (indexes.next()) |ordinal| {
            const index = schema.indexes[ordinal];
            if (mode == .ordered_equality) {
                // Only a fixed, non-null public tuple preserves primary
                // order inside a single posting list. The physical planner
                // confirms the equality and the captured READY generation.
                for (conditions) |condition| {
                    if (condition.op != .eq) continue;
                    // SQL requests can omit an operand. Native predicates
                    // already use typed values. Neither absence nor NULL
                    // establishes a fixed, ordered posting list.
                    const operand = if (@TypeOf(condition.value) == ?std.json.Value)
                        condition.value orelse continue
                    else
                        condition.value;
                    if (operand == .null) continue;
                    if (std.mem.eql(u8, index.column, condition.column)) break;
                } else continue;
            }
            result.candidates[result.ordinals.count()] = index.name;
            result.ordinals.set(ordinal);
        }
        return result;
    }

    pub fn names(self: *const IndexAccess) []const []const u8 {
        return self.candidates[0..self.ordinals.count()];
    }
};

const Value = std.json.Value;
const Object = std.json.ObjectMap;
pub const max_columns = 64;
pub const PublicMask = std.StaticBitSet(max_columns);

pub const Schema = struct {
    columns: std.array_hash_map.String(Kind),
    indexes: []const Index,
    private_count: usize,

    /// Translate names at the snapshot owner. Ordinals belong to this
    /// schema only and never cross a process or a catalog revision.
    pub fn publicProjection(self: Schema, fields: ?[]const []const u8) !?PublicMask {
        const names = fields orelse return null;
        if (names.len > max_columns) return error.InvalidArgument;
        var selected: PublicMask = .empty;
        for (names) |name| {
            const index = self.columns.getIndex(name) orelse return error.InvalidArgument;
            if (self.columns.values()[index] == .blob) return error.Forbidden;
            if (selected.isSet(index)) return error.InvalidArgument;
            selected.set(index);
        }
        return selected;
    }

    pub fn checkPublic(self: Schema, row: std.json.Value) !void {
        return self.checkProjection(row, null);
    }

    pub fn checkProjection(self: Schema, row: std.json.Value, projection: ?PublicMask) !void {
        const columns = self.columns;
        const count = if (projection) |mask| mask.count() else columns.count() - self.private_count;
        if (row != .object or row.object.count() != count) return error.InvalidProtectedRow;
        for (row.object.keys(), row.object.values()) |name, value| {
            const index = columns.getIndex(name) orelse return error.InvalidProtectedRow;
            if (projection) |mask| if (!mask.isSet(index)) return error.InvalidProtectedRow;
            const valid = switch (columns.values()[index]) {
                .keyword => value == .string,
                .integer => value == .integer,
                .boolean => value == .bool,
                .blob => false,
            };
            if (!valid) return error.InvalidProtectedRow;
        }
    }
};

fn object(value: Value, count: usize) !Object {
    if (value != .object or value.object.count() != count) return error.InvalidProtectedColumnPolicy;
    return value.object;
}

fn field(obj: Object, name: []const u8) !Value {
    return obj.get(name) orelse error.InvalidProtectedColumnPolicy;
}

fn text(obj: Object, name: []const u8) ![]const u8 {
    const value = try field(obj, name);
    if (value != .string) return error.InvalidProtectedColumnPolicy;
    return value.string;
}

/// Each map has an exact key set. This also requires literal JSON type names
/// and numeric versions, so an enum ordinal cannot be interpreted differently
/// by the public table-schema decoder and the column access policy.
pub fn parse(a: std.mem.Allocator, bytes: []const u8, private: []const u8) !Schema {
    return parseColumns(a, bytes, &.{private});
}

pub fn parseColumns(a: std.mem.Allocator, bytes: []const u8, private: []const []const u8) !Schema {
    if (private.len == 0 or bytes.len > 64 * 1024) return error.InvalidProtectedColumnPolicy;
    const value = std.json.parseFromSliceLeaky(Value, a, bytes, .{ .allocate = .alloc_always, .duplicate_field_behavior = .@"error" }) catch |err| switch (err) {
        error.OutOfMemory => return err,
        else => return error.InvalidProtectedColumnPolicy,
    };
    if (value != .object) return error.InvalidProtectedColumnPolicy;
    const declared = value.object.get("relational_indexes");
    const root = try object(value, if (declared == null) 4 else 5);
    const version = try field(root, "version");
    if (version != .integer or version.integer != 1 or !std.mem.eql(u8, try text(root, "storage_mode"), "relational") or
        !std.mem.eql(u8, try text(root, "default_type"), "row")) return error.InvalidProtectedColumnPolicy;
    const schemas = try object(try field(root, "document_schemas"), 1);
    const row = try object(try field(schemas, "row"), 1);
    const def = try object(try field(row, "schema"), 4);
    const extras = try field(def, "additionalProperties");
    if (!std.mem.eql(u8, try text(def, "type"), "object") or extras != .bool or extras.bool) return error.InvalidProtectedColumnPolicy;
    const props = try field(def, "properties");
    const required = try field(def, "required");
    if (props != .object or props.object.count() == 0 or props.object.count() > max_columns or
        required != .array or required.array.items.len != props.object.count()) return error.InvalidProtectedColumnPolicy;
    var columns: std.array_hash_map.String(Kind) = .empty;
    var private_count: usize = 0;
    for (required.array.items) |req| {
        if (req != .string) return error.InvalidProtectedColumnPolicy;
        const name = req.string;
        if (!identifier(name)) return error.InvalidProtectedColumnPolicy;
        const column = try object(try field(props.object, name), 1);
        const kind = std.meta.stringToEnum(Kind, try text(column, "type")) orelse return error.InvalidProtectedColumnPolicy;
        const protected = for (private) |candidate| {
            if (std.mem.eql(u8, name, candidate)) break true;
        } else false;
        if ((kind == .blob) != protected or columns.contains(name)) return error.InvalidProtectedColumnPolicy;
        if (protected) private_count += 1;
        try columns.put(a, name, kind);
    }
    if (private_count != private.len) return error.InvalidProtectedColumnPolicy;
    var indexes: std.ArrayList(Index) = .empty;
    if (declared) |list| {
        if (list != .array or list.array.items.len > max_indexes) return error.InvalidProtectedColumnPolicy;
        for (list.array.items) |item| {
            const index = try object(item, 2);
            const name = try text(index, "name");
            if (!identifier(name)) return error.InvalidProtectedColumnPolicy;
            const keys = try field(index, "keys");
            if (keys != .array or keys.array.items.len != 1) return error.InvalidProtectedColumnPolicy;
            const column = try text(try object(keys.array.items[0], 1), "column");
            const kind = columns.get(column) orelse return error.InvalidProtectedColumnPolicy;
            if (kind == .blob) return error.InvalidProtectedColumnPolicy;
            for (indexes.items) |prior| {
                if (std.mem.eql(u8, prior.name, name) or std.mem.eql(u8, prior.column, column)) return error.InvalidProtectedColumnPolicy;
            }
            try indexes.append(a, .{ .name = name, .column = column });
        }
    }
    return .{ .columns = columns, .indexes = indexes.items, .private_count = private_count };
}

fn identifier(name: []const u8) bool {
    if (name.len == 0 or name.len > 63 or !std.ascii.isLower(name[0])) return false;
    for (name[1..]) |c| if (!std.ascii.isLower(c) and !std.ascii.isDigit(c) and c != '_') return false;
    return true;
}

test "ordered index admission requires a granted, non-null equality across both condition formats" {
    const Sql = @import("../db/types.zig").RelationalRowQuery.Condition;
    const Native = @import("../read_reader_values.zig").Condition;
    const schema: Schema = .{
        .columns = .empty,
        .indexes = &.{.{ .name = "by_visible", .column = "visible" }},
        .private_count = 1,
    };
    var granted: IndexMask = .empty;
    granted.set(0);
    const missing: Sql = .{ .column = "visible", .op = .eq };
    const explicit_null: Sql = .{ .column = "visible", .op = .eq, .value = .null };
    const value: Sql = .{ .column = "visible", .op = .eq, .value = .{ .bool = false } };
    const native: Native = .{ .column = "visible", .op = .eq, .value = .{ .boolean = false } };
    const invalid: Native = .{ .column = "visible", .op = .eq, .value = .null };
    try std.testing.expect(IndexAccess.select(schema, granted, &[_]Sql{ missing, explicit_null }, .ordered_equality).ordinals.count() == 0);
    try std.testing.expect(IndexAccess.select(schema, granted, &[_]Native{invalid}, .ordered_equality).ordinals.count() == 0);
    try std.testing.expect(IndexAccess.select(schema, .empty, &[_]Sql{value}, .ordered_equality).ordinals.count() == 0);
    try std.testing.expect(IndexAccess.select(schema, granted, &[_]Sql{ missing, value }, .ordered_equality).ordinals.isSet(0));
    try std.testing.expect(IndexAccess.select(schema, granted, &[_]Native{native}, .ordered_equality).ordinals.isSet(0));
}

test "protected relational enrollment rejects nested expressions and ambiguous typed columns" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const schema =
        \\{"version":1,"storage_mode":"relational","default_type":"row","document_schemas":{"row":{"schema":{"type":"object","properties":{"visible":{"type":"boolean"},"secret":{"type":"blob"}},"required":["visible","secret"],"additionalProperties":false}}}}
    ;
    _ = try parse(a, schema, "secret");
    const index = "{\"name\":\"by_visible\",\"keys\":[{\"column\":\"visible\"}]}";
    const with_index = try std.fmt.allocPrint(a, "{{\"relational_indexes\":[{s}],{s}", .{ index, schema[1..] });
    const indexed = try parse(a, with_index, "secret");
    try std.testing.expectEqualStrings("visible", indexed.indexes[0].column);
    const invalid_indexes = [_][]const u8{
        "{\"name\":\"by_private\",\"keys\":[{\"column\":\"secret\"}]}",
        "{\"name\":\"by_visible\",\"keys\":[{\"column\":\"visible\"},{\"column\":\"secret\"}]}",
        "{\"name\":\"by_visible\",\"keys\":[{\"column\":\"visible\"}],\"include_columns\":[\"secret\"]}",
        "{\"name\":\"by_visible\",\"keys\":[{\"column\":\"visible\"}],\"where\":[{\"column\":\"secret\",\"op\":\"not_null\"}]}",
        "{\"name\":\"expr\",\"keys\":[{\"expression\":{\"op\":\"column\",\"column\":\"secret\"}}]}",
        "{\"name\":\"by_visible\",\"keys\":[{\"column\":\"visible\"}],\"unique\":true}",
        index ++ "," ++ index,
    };
    for (invalid_indexes) |declaration| {
        const candidate = try std.mem.replaceOwned(u8, a, with_index, index, declaration);
        try std.testing.expectError(error.InvalidProtectedColumnPolicy, parse(a, candidate, "secret"));
    }
    const invalid: []const struct { before: []const u8, after: []const u8 } = &.{
        .{ .before = "\"type\":\"blob\"", .after = "\"type\":\"blob\",\"index\":true" },
        .{ .before = "\"type\":\"blob\"", .after = "\"type\":\"blob\",\"default\":\"public\"" },
        .{ .before = "\"type\":\"boolean\"", .after = "\"type\":\"boolean\",\"generated\":{\"column\":\"secret\"}" },
        .{ .before = "\"type\":\"blob\"", .after = "\"type\":\"keyword\"" },
        .{ .before = "\"type\":\"blob\"", .after = "\"type\":3" },
        .{ .before = "\"type\":\"blob\"", .after = "\"type\":\"3\"" },
        .{ .before = "\"version\":1", .after = "\"version\":\"1\"" },
        .{ .before = "\"type\":\"boolean\"", .after = "\"type\":\"blob\"" },
        .{ .before = "\"visible\",\"secret\"", .after = "\"visible\",\"visible\"" },
        .{ .before = "\"additionalProperties\":false", .after = "\"additionalProperties\":true" },
    };
    for (invalid) |mutation| {
        const candidate = try std.mem.replaceOwned(u8, a, schema, mutation.before, mutation.after);
        try std.testing.expectError(error.InvalidProtectedColumnPolicy, parse(a, candidate, "secret"));
    }
}

test "relational protected column lists must match all blob columns" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const bytes =
        \\{"version":1,"storage_mode":"relational","default_type":"row","document_schemas":{"row":{"schema":{"type":"object","properties":{"visits":{"type":"integer"},"notes":{"type":"blob"},"attachment":{"type":"blob"}},"required":["visits","notes","attachment"],"additionalProperties":false}}}}
    ;
    const names: []const []const u8 = &.{ "attachment", "notes" };
    const schema = try parseColumns(a, bytes, names);
    try std.testing.expectEqual(@as(usize, 2), schema.private_count);
    const value = try std.json.parseFromSliceLeaky(Value, a, "{\"visits\":1}", .{});
    try schema.checkPublic(value);
    const leaked = try std.json.parseFromSliceLeaky(Value, a, "{\"notes\":\"disallowed\"}", .{});
    try std.testing.expectError(error.InvalidProtectedRow, schema.checkPublic(leaked));
    try std.testing.expectError(error.InvalidProtectedColumnPolicy, parse(a, bytes, "notes"));
    try std.testing.expectError(error.InvalidProtectedColumnPolicy, parseColumns(a, bytes, &.{ "notes", "notes" }));
    try std.testing.expectError(error.InvalidProtectedColumnPolicy, parseColumns(a, bytes, &.{ "notes", "attachment", "visits" }));
    const index = "\"relational_indexes\":[{\"name\":\"by_attachment\",\"keys\":[{\"column\":\"attachment\"}]}]";
    const indexed = try std.fmt.allocPrint(a, "{{{s},{s}", .{ index, bytes[1..] });
    try std.testing.expectError(error.InvalidProtectedColumnPolicy, parseColumns(a, indexed, names));
}
