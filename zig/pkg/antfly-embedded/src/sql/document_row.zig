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

//! Schema-bound SQL projection over native document snapshots. Shape is derived
//! only from declarations, never from sampled rows. All returned values belong
//! to the supplied request/page arena; a backend must retain its native read
//! transaction across pages and must not use this decoder to manufacture one.
const std = @import("std");
const stable_sort = @import("../common/stable_sort.zig");
const catalog = @import("catalog.zig");
const ast = @import("ast.zig");
const typed_json = @import("../storage/typed_json.zig");
const datetime = @import("../datetime.zig");
const Json = std.json.Value;

/// Generic over the parsed native schema to keep the SQL decoder independent
/// of native storage/build dependencies. Unspecified/dynamic fields are not
/// columns. Conflicting declarations have a stable JSON supertype.
pub fn deriveColumns(alloc: std.mem.Allocator, schema: anytype) ![]const catalog.Column {
    var scratch = std.heap.ArenaAllocator.init(alloc);
    defer scratch.deinit();
    const temporary = scratch.allocator();
    const Accumulator = struct { column: catalog.Column, required_count: usize, last_document: usize };
    var entries: std.StringArrayHashMapUnmanaged(Accumulator) = .empty;
    defer entries.deinit(temporary);
    const Collector = struct {
        fn hasAliases(properties: anytype) bool {
            for (properties) |property| {
                if (comptime @hasField(@TypeOf(property), "sql_column_name")) if (property.sql_column_name != null) return true;
                if (comptime @hasField(@TypeOf(property), "properties")) if (hasAliases(property.properties)) return true;
            }
            return false;
        }
        fn collect(a: std.mem.Allocator, out: *@TypeOf(entries), properties: anytype, required_fields: []const []const u8, prefix: @import("document_path.zig").Path, ancestors_required: bool, document_index: usize) anyerror!void {
            if (prefix.len >= @import("document_path.zig").max_depth) return error.SqlProgramLimitExceeded;
            for (properties) |property| {
                const alias: ?[]const u8 = if (comptime @hasField(@TypeOf(property), "sql_column_name")) property.sql_column_name else null;
                const required = ancestors_required and for (required_fields) |name| {
                    if (std.mem.eql(u8, name, property.name)) break true;
                } else false;
                const parts = try a.alloc([]const u8, prefix.len + 1);
                defer a.free(parts);
                @memcpy(parts[0..prefix.len], prefix);
                parts[prefix.len] = property.name;
                if (prefix.len == 0 or alias != null) {
                    const count: usize = if (prefix.len == 0 and alias != null and !std.mem.eql(u8, alias.?, property.name)) 2 else 1;
                    for (0..count) |variant| {
                        const use_alias = alias != null and (prefix.len != 0 or variant == 1);
                        const name = if (use_alias) alias.? else property.name;
                        if (std.mem.eql(u8, name, "_id") or std.mem.eql(u8, name, "_doc") or std.mem.eql(u8, name, "_version")) continue;
                        const kind = propertyType(property);
                        const element_type = if (comptime @hasField(@TypeOf(property), "sql_type"))
                            if (property.sql_type) |identity| @import("../common/sql_builtin_type.zig").Type.fromWire(identity) else null
                        else
                            null;
                        const nullable = !required or (kind != .json and (property.allows_null or property.field_type == null));
                        const null_is_absent = kind == .json or (!property.allows_null and property.field_type != null);
                        const entry = try out.getOrPut(a, name);
                        if (!entry.found_existing) {
                            const path = if (prefix.len != 0 or use_alias) try @import("document_path.zig").clone(a, parts) else &.{};
                            entry.value_ptr.* = .{
                                .column = .{ .name = name, .path = name, .document_path = path, .type = kind, .element_type = element_type, .nullable = nullable, .document_null_is_absent = null_is_absent },
                                .required_count = @intFromBool(!nullable),
                                .last_document = document_index,
                            };
                        } else {
                            const old = &entry.value_ptr.column;
                            if (entry.value_ptr.last_document == document_index or old.document_path.len != (if (prefix.len != 0 or use_alias) parts.len else @as(usize, 0))) return error.InvalidSqlBackendResponse;
                            if (old.document_path.len != 0) for (old.document_path, parts) |before, after| if (!std.mem.eql(u8, before, after)) return error.InvalidSqlBackendResponse;
                            if (old.type != kind or old.element_type != element_type) {
                                old.type = .json;
                                old.element_type = null;
                                old.nullable = true;
                            }
                            old.nullable = old.nullable or nullable;
                            old.document_null_is_absent = old.document_null_is_absent or null_is_absent or old.type == .json;
                            entry.value_ptr.required_count += @intFromBool(!nullable);
                            entry.value_ptr.last_document = document_index;
                        }
                    }
                }
                if (comptime @hasField(@TypeOf(property), "properties")) {
                    if (hasAliases(property.properties)) try collect(a, out, property.properties, property.required_fields, parts, required and !property.allows_null, document_index);
                }
            }
        }
    };
    for (schema.document_schemas, 0..) |document, document_index| try Collector.collect(temporary, &entries, document.properties, document.required_fields, &.{}, true, document_index);
    if (comptime @hasField(@TypeOf(schema), "document_sql_columns")) {
        if (schema.document_sql_columns) |declared| for (declared.value) |column| {
            const entry = try entries.getOrPut(temporary, column.name);
            // A declaration cannot shadow another typed/physical column or
            // silently change a schema-owned identity through lookup order.
            if (entry.found_existing) return error.DuplicateSqlColumn;
            entry.value_ptr.* = .{
                .column = .{ .name = column.name, .path = column.name, .document_path = column.path, .type = switch (column.type) {
                    .keyword, .text => .string,
                    .integer => .integer,
                    .number => .number,
                    .boolean => .boolean,
                    .json => .json,
                }, .nullable = true, .generated = true, .document_null_is_absent = column.type != .json, .read_type_guard = column.type != .json },
                .required_count = 0,
                .last_document = 0,
            };
        };
    }
    const columns = try alloc.alloc(catalog.Column, entries.count());
    var initialized: usize = 0;
    errdefer {
        for (columns[0..initialized]) |column| {
            if (column.path.ptr != column.name.ptr) alloc.free(column.path);
            alloc.free(column.name);
            @import("document_path.zig").deinit(alloc, column.document_path);
        }
        alloc.free(columns);
    }
    for (entries.values(), columns) |entry, *column| {
        column.* = entry.column;
        if (comptime @hasField(@TypeOf(schema), "generated_columns")) {
            if (schema.generated_columns) |generated| for (generated.value.array.items) |binding| {
                const target = binding.object.get("column").?.string;
                const physical_root = if (column.document_path.len != 0) column.document_path[0] else column.path;
                if (std.mem.eql(u8, target, physical_root)) column.generated = true;
            };
        }
        column.nullable = entry.column.nullable or entry.required_count != schema.document_schemas.len;
        column.name = try alloc.dupe(u8, entry.column.name);
        errdefer alloc.free(column.name);
        column.path = if (std.mem.eql(u8, entry.column.path, entry.column.name)) column.name else try alloc.dupe(u8, entry.column.path);
        errdefer if (column.path.ptr != column.name.ptr) alloc.free(column.path);
        column.document_path = try @import("document_path.zig").clone(alloc, entry.column.document_path);
        initialized += 1;
    }
    stable_sort.sort(catalog.Column, columns, {}, struct {
        fn lessThan(_: void, a: catalog.Column, b: catalog.Column) bool {
            return std.mem.lessThan(u8, a.name, b.name);
        }
    }.lessThan);
    return columns;
}

pub fn freeColumns(a: std.mem.Allocator, columns: []const catalog.Column) void {
    for (columns) |column| {
        if (column.path.ptr != column.name.ptr) a.free(column.path);
        a.free(column.name);
        @import("document_path.zig").deinit(a, column.document_path);
    }
    a.free(columns);
}

/// One owner for column strings, path segments and their borrowed name index.
/// Native read sessions retain the schema epoch and borrow this layout.
pub const Layout = struct {
    columns: []const catalog.Column,
    by_name: std.StringHashMapUnmanaged(usize) = .empty,

    pub fn create(a: std.mem.Allocator, schema: anytype) !*Layout {
        const columns = try deriveColumns(a, schema);
        errdefer freeColumns(a, columns);
        const result = try a.create(Layout);
        errdefer a.destroy(result);
        result.* = .{ .columns = columns };
        errdefer result.by_name.deinit(a);
        try result.by_name.ensureTotalCapacity(a, @intCast(columns.len));
        for (columns, 0..) |column, ordinal| try result.by_name.putNoClobber(a, column.name, ordinal);
        return result;
    }
    pub fn destroy(self: *Layout, a: std.mem.Allocator) void {
        self.by_name.deinit(a);
        freeColumns(a, self.columns);
        a.destroy(self);
    }
};

/// One declared-column derivation for query caches and durable dependency
/// admission. Output and partial allocations belong to the caller's arena.
pub fn deriveRelationalColumnsLeaky(owned: std.mem.Allocator, temporary: std.mem.Allocator, parsed: anytype, native: anytype) ![]const catalog.Column {
    if (native.storage_mode != .relational) return error.UnsupportedSqlExecution;
    var generated: std.StringHashMapUnmanaged(void) = .empty;
    defer generated.deinit(temporary);
    if (parsed.generated_columns) |items| {
        if (items.value != .array) return error.InvalidSqlBackendResponse;
        for (items.value.array.items) |item| {
            if (item != .object) return error.InvalidSqlBackendResponse;
            const name = item.object.get("column") orelse return error.InvalidSqlBackendResponse;
            if (name != .string) return error.InvalidSqlBackendResponse;
            try generated.put(temporary, name.string, {});
        }
    }
    const columns = try catalog.relationalColumnsLeaky(owned, native);
    for (native.relational_columns, columns) |column, *out| {
        out.generated = generated.contains(column.name);
        out.defaulted = out.defaulted or catalog.hasColumnDefault(parsed, column.name);
        out.clock_defaulted = catalog.columnDefaultUsesClock(parsed, column.name);
        if (parsed.column_defaults) |defaults| for (defaults.value.array.items) |entry| {
            if (!std.mem.eql(u8, entry.object.get("column").?.string, column.name)) continue;
            if (entry.object.get("sequence")) |reference| {
                var bound = try @import("../system_catalog/column_sequences.zig").Binding.parse(temporary, reference);
                defer bound.deinit();
                out.sequence_default = try bound.value.cloneLeaky(owned);
            }
            break;
        };
        out.type = relationalType(parsed, column.name, out.type);
    }
    return columns;
}

/// Recover logical UUID semantics without changing the physical keyword layout.
pub fn relationalType(schema: anytype, name: []const u8, physical: ast.ColumnType) ast.ColumnType {
    if (physical != .string) return physical;
    for (schema.document_schemas) |document_| for (document_.properties) |property| {
        if (std.mem.eql(u8, property.name, name) and propertyType(property) == .uuid) return .uuid;
    };
    return physical;
}

/// Shared declared-domain classification for document SQL reads and typed
/// preparation. JSON arrays are distinct from SQL arrays, including jsonb[].
pub fn propertyType(property: anytype) ast.ColumnType {
    if (property.field_type) |name| if (std.mem.eql(u8, name, "sql_array")) return .array;
    if (comptime @hasField(@TypeOf(property), "sql_type")) {
        if (property.sql_type == .uuid) return .uuid;
    }
    const name = property.field_type orelse return .json;
    if (std.meta.stringToEnum(@import("range/value.zig").Kind, name)) |kind| return @import("range/value.zig").typeFromKind(ast.ColumnType, kind);
    if (std.mem.eql(u8, name, "integer") or property.integer_only) return .integer;
    if (std.mem.eql(u8, name, "number") or std.mem.eql(u8, name, "numeric")) return .number;
    if (std.mem.eql(u8, name, "boolean")) return .boolean;
    if (std.mem.eql(u8, name, "datetime")) return .datetime;
    if (declaresTimestamp(property, name)) return .datetime;
    if (property.format != null and std.mem.eql(u8, property.format.?, "uuid") and
        (std.mem.eql(u8, name, "keyword") or std.mem.eql(u8, name, "string") or std.mem.eql(u8, name, "text"))) return .uuid;
    if (std.mem.eql(u8, name, "string") or std.mem.eql(u8, name, "text") or
        std.mem.eql(u8, name, "keyword") or std.mem.eql(u8, name, "html") or std.mem.eql(u8, name, "link")) return .string;
    return .json;
}

/// A JSON string that the document schema declares a timestamp: an
/// `x-antfly-field` of a temporal type (the names `parseAntflyType` in
/// storage/schema.zig maps to datetime, which field capabilities report) or
/// `format: date-time`. Indexing already treats these as timestamps; SQL reads
/// them as timestamptz so temporal functions apply without a cast.
fn declaresTimestamp(property: anytype, name: []const u8) bool {
    if (!std.mem.eql(u8, name, "string") and !std.mem.eql(u8, name, "keyword")) return false;
    if (comptime @hasField(@TypeOf(property), "antfly_field")) {
        if (property.antfly_field) |field| if (field.field_type) |declared| {
            for ([_][]const u8{ "datetime", "date", "timestamp" }) |temporal| {
                if (std.mem.eql(u8, declared, temporal)) return true;
            }
            return false;
        };
    }
    return property.format != null and std.mem.eql(u8, property.format.?, "date-time");
}

test "SQL document columns read declared timestamps as timestamptz" {
    const Field = struct { field_type: ?[]const u8 = null };
    const Property = struct { field_type: ?[]const u8 = "string", format: ?[]const u8 = null, integer_only: bool = false, antfly_field: ?Field = null };
    try std.testing.expectEqual(ast.ColumnType.datetime, propertyType(Property{ .antfly_field = .{ .field_type = "date" } }));
    try std.testing.expectEqual(ast.ColumnType.datetime, propertyType(Property{ .antfly_field = .{ .field_type = "timestamp" } }));
    try std.testing.expectEqual(ast.ColumnType.datetime, propertyType(Property{ .format = "date-time" }));
    // An explicit non-temporal field type wins over the JSON format.
    try std.testing.expectEqual(ast.ColumnType.string, propertyType(Property{ .format = "date-time", .antfly_field = .{ .field_type = "keyword" } }));
    try std.testing.expectEqual(ast.ColumnType.string, propertyType(Property{}));
    try std.testing.expectEqual(ast.ColumnType.number, propertyType(Property{ .field_type = "number", .format = "date-time" }));
    // Writes keep instants before 1970.
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const stored = try coerce(arena.allocator(), .{ .string = "1969-12-31T23:57:00Z" }, .datetime);
    try std.testing.expectEqualStrings("1969-12-31T23:57:00.000000000Z", stored.string);
}

test "SQL document assignments distinguish absent SQL NULL nullable scalars and raw JSON null" {
    const Property = struct { name: []const u8, field_type: ?[]const u8 = "keyword", format: ?[]const u8 = null, integer_only: bool = false, allows_null: bool = false };
    const Document = struct { properties: []const Property, required_fields: []const []const u8 = &.{ "nullable", "json" } };
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const columns = try deriveColumns(a, .{ .document_schemas = &[_]Document{.{ .properties = &.{ .{ .name = "optional" }, .{ .name = "nullable", .allows_null = true }, .{ .name = "json", .field_type = "object", .allows_null = true } } }} });
    var root = try std.json.parseFromSliceLeaky(Json, a, "{\"optional\":\"old\",\"nullable\":\"old\",\"json\":null,\"opaque\":null}", .{});
    for (columns) |column| {
        if (std.mem.eql(u8, column.name, "json")) {
            try std.testing.expect(!column.nullable);
            try column.assignStorageValue(a, &root.object, .null, false);
        } else {
            try std.testing.expect(column.nullable);
            try column.assignStorageValue(a, &root.object, .null, true);
        }
    }
    try std.testing.expect(!root.object.contains("optional"));
    try std.testing.expect(root.object.get("nullable").? == .null);
    try std.testing.expect(root.object.get("json").? == .null);
    try std.testing.expect(root.object.get("opaque").? == .null);
}

test "SQL document version is native envelope metadata not a schema property" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const table: catalog.Table = .{ .id = 1, .physical_name = "docs", .schema_version = 1, .storage_mode = .document, .columns = &.{.{ .name = "title", .path = "title", .type = .string }} };
    const raw = try std.json.parseFromSliceLeaky(Json, a, "{\"_version\":999,\"title\":\"visible\"}", .{});
    const row = try projectValue(a, table, "a", 42, raw, &.{ "_version", "title" });
    try std.testing.expectEqual(@as(i64, 42), (try row.cell("_version")).value.integer);
    try std.testing.expect(try row.hasField("_version"));
    const scan: catalog.Scan = .{ .fields = &.{ "_version", "title" }, .limit = 1 };
    const physical = try scan.physicalFields(a, table);
    try std.testing.expectEqual(@as(usize, 1), physical.len);
    try std.testing.expectEqualStrings("title", physical[0]);
    const relational: catalog.Row = .{ .id = "a", .version = 42, .value = raw };
    try std.testing.expectEqual(@as(i64, 999), (try relational.cell("_version")).value.integer);
}

test "SQL UUID schema projection retains typed column and canonical cell" {
    const Property = struct { name: []const u8, field_type: ?[]const u8 = "keyword", format: ?[]const u8 = "uuid", integer_only: bool = false, allows_null: bool = false };
    const Document = struct { properties: []const Property, required_fields: []const []const u8 = &.{"id"} };
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const alloc = arena.allocator();
    const columns = try deriveColumns(alloc, .{ .document_schemas = &[_]Document{.{ .properties = &.{.{ .name = "id" }} }} });
    try std.testing.expectEqual(ast.ColumnType.uuid, columns[0].type);
    const projected = try projectValue(alloc, .{ .id = 1, .physical_name = "rows", .schema_version = 1, .columns = columns }, "key", 1, .{ .object = blk: {
        var value: std.json.ObjectMap = .empty;
        try value.put(alloc, "id", .{ .string = "A0EEBC999C0B4EF8BB6D6BB9BD380A11" });
        break :blk value;
    } }, &.{"id"});
    try std.testing.expectEqualStrings("a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11", projected.value.object.get("id").?.string);
}

pub fn decode(alloc: std.mem.Allocator, table: catalog.Table, id: []const u8, version: u64, bytes: []const u8, fields: []const []const u8) !catalog.Row {
    return (try Projection.init(alloc, table, fields)).decode(alloc, id, version, bytes);
}

/// Native document nulls have no SQL-null bitmap. A missing field is SQL NULL;
/// an explicit null in a JSON column is a JSON datum. Scalar explicit null is
/// SQL NULL. Names are literal root members, not dotted path expressions.
pub fn projectValue(alloc: std.mem.Allocator, table: catalog.Table, id: []const u8, version: u64, root: Json, fields: []const []const u8) !catalog.Row {
    return (try Projection.init(alloc, table, fields)).projectValue(alloc, id, version, root);
}

/// Decode a declared storage cell once while its native page or prepared
/// mutation remains pinned. Already typed cells stay borrowed; exact payloads
/// never pass through the scalar JSON placeholder coercion path.
/// Only schema-owned read aliases may retain a closed typed failure. The row
/// remains owned and non-NULL; its scalar or direct-output consumer raises it.
fn readCell(a: std.mem.Allocator, column: catalog.Column, raw: catalog.Row.Cell) !catalog.Row.Cell {
    if (raw.read_failure != null) {
        try raw.validateCarrier();
        return raw;
    }
    if (column.type == .bytea) return storageBytes(a, raw);
    const normalized: catalog.Row.Cell = blk: {
        const value: Json = if (raw.sql_null) .null else if (column.type == .array) try typed_json.clone(a, raw.value) else if (column.element_type == .numeric and column.type == .number) raw.value else coerce(a, raw.value, column.type) catch |err| {
            if (column.read_type_guard) if (@import("scalar.zig").ReadFailure.fromError(err)) |cause| return .deferredReadFailure(cause);
            return err;
        };
        break :blk .{ .value = value, .sql_null = raw.sql_null };
    };
    return declaredCell(a, column, normalized) catch |err| {
        if (column.read_type_guard) if (@import("scalar.zig").ReadFailure.fromError(err)) |cause| return .deferredReadFailure(cause);
        return err;
    };
}

/// Relational blob cells use the document API's base64 representation. SQL
/// bytea values already decoded by the page owner can be borrowed directly.
pub fn storageBytes(a: std.mem.Allocator, raw: catalog.Row.Cell) !catalog.Row.Cell {
    try raw.validateCarrier();
    if (raw.sql_null or raw.bytes() != null) return raw;
    if (raw.value != .string or raw.extension != null) return error.SqlTypeMismatch;
    const bytes = try @import("bytea_value.zig").fromStorageAlloc(a, raw.value.string, (@import("array/value.zig").Limits{}).bytes);
    errdefer a.free(bytes);
    const owned = try a.create(@import("bytea_value.zig").Value);
    owned.* = .{ .bytes = bytes };
    return .typedBytes(owned);
}

pub fn declaredCell(alloc: std.mem.Allocator, column: catalog.Column, raw: catalog.Row.Cell) !catalog.Row.Cell {
    if (column.type == .bytea) return storageBytes(alloc, raw);
    if (column.enum_view != null) return @import("describe.zig").coerceDatumTyped(alloc, raw, @import("scalar.zig").columnType(column));
    if (column.type == .datetime and !raw.sql_null and raw.temporal() == null) {
        // Prepared native rows carry exact epoch nanos, while public/native
        // JSON readers may carry RFC3339. Decode once into the SQL temporal
        // datum; formatting and reparsing loses the declared temporal domain.
        if (raw.array != null or raw.numeric != null or raw.patterns() != null) return error.SqlTypeMismatch;
        const temporal = @import("temporal/value.zig");
        const kind = column.temporal_kind orelse .timestamp_tz;
        const value: temporal.Value = if (raw.value == .string) parsed: {
            const canonical = @import("temporal/text.zig").parseCanonical(kind, raw.value.string) catch |err| {
                if (kind != .timestamp_tz) return err;
                const nanos = datetime.parseDateTimeToSignedNs(raw.value.string) orelse return err;
                break :parsed .{ .timestamp_tz = try temporal.Timestamp.fromUnixNanoseconds(nanos) };
            };
            break :parsed canonical;
        } else parsed: {
            if (kind != .timestamp_tz) return error.SqlTypeMismatch;
            const nanos: i128 = switch (raw.value) {
                .integer => |nanos| nanos,
                .number_string => |bytes| std.fmt.parseInt(i128, bytes, 10) catch return error.InvalidSqlDateTime,
                else => return error.SqlTypeMismatch,
            };
            break :parsed .{ .timestamp_tz = try temporal.Timestamp.fromUnixNanoseconds(nanos) };
        };
        const owned = try alloc.create(temporal.Value);
        owned.* = value;
        return .typedTemporal(owned);
    }
    if (column.type == .array and !raw.sql_null and raw.array == null) {
        const kind = column.element_type orelse return error.InvalidSqlBackendResponse;
        const decoded = try @import("array/wire.zig").decodeBorrowed(alloc, kind, raw.value, .{});
        const array = try alloc.create(@import("array/value.zig").Value);
        array.* = decoded.value;
        return catalog.Row.Cell.typedArray(array);
    }
    return @import("describe.zig").coerceDatum(alloc, raw, column.type, column.element_type);
}

/// Compile once per scan, not once per row. Binding is O(schema + projection)
/// and decoding O(projected fields + selected JSON bytes), independent of the
/// width of the declared schema. The scan arena owns all names and slots.
pub const Projection = struct {
    columns: []const catalog.Column,
    has_typed_cells: bool = false,
    document_root: bool = false,
    source_slots: std.StringHashMapUnmanaged(usize) = .empty,
    next_source: []usize = &.{},

    pub fn init(alloc: std.mem.Allocator, table: catalog.Table, fields: []const []const u8) !Projection {
        var declared: std.StringHashMapUnmanaged(catalog.Column) = .empty;
        defer declared.deinit(alloc);
        if (table.column_index == null and fields.len != 0) {
            try declared.ensureTotalCapacity(alloc, @intCast(table.columns.len));
            for (table.columns) |column| try declared.put(alloc, column.name, column);
        }
        var selected: std.StringArrayHashMapUnmanaged(catalog.Column) = .empty;
        defer selected.deinit(alloc);
        for (fields) |name| {
            if (std.mem.eql(u8, name, "_id")) continue;
            const column = if (table.column_index != null or table.isDocumentRoot(name) or table.isDocumentVersion(name)) try table.column(name) else declared.get(name) orelse return error.UndefinedColumn;
            try selected.put(alloc, name, column);
        }
        const columns = try alloc.alloc(catalog.Column, selected.count());
        var initialized: usize = 0;
        errdefer {
            for (columns[0..initialized]) |column| {
                if (column.path.ptr != column.name.ptr) alloc.free(column.path);
                alloc.free(column.name);
                @import("document_path.zig").deinit(alloc, column.document_path);
            }
            alloc.free(columns);
        }
        var has_typed_cells = false;
        for (selected.values(), columns) |column, *out| {
            out.* = column;
            out.name = try alloc.dupe(u8, column.name);
            errdefer alloc.free(out.name);
            out.path = if (std.mem.eql(u8, column.name, column.path)) out.name else try alloc.dupe(u8, column.path);
            errdefer if (out.path.ptr != out.name.ptr) alloc.free(out.path);
            out.document_path = try @import("document_path.zig").clone(alloc, column.document_path);
            initialized += 1;
            has_typed_cells = has_typed_cells or column.type == .bytea or column.document_path.len != 0 or column.type == .array or column.type == .datetime or column.element_type == .numeric or @import("range/value.zig").kindFromType(column.type) != null;
        }
        return .{ .columns = columns, .has_typed_cells = has_typed_cells, .document_root = table.storage_mode == .document };
    }

    /// Ranked hits need a root-member routing plan; ordinary scan projections
    /// keep their existing initialization cost and do not build this directory.
    pub fn initSearch(alloc: std.mem.Allocator, table: catalog.Table, fields: []const []const u8) !Projection {
        var result = try init(alloc, table, fields);
        errdefer result.deinit(alloc);
        result.next_source = try alloc.alloc(usize, result.columns.len);
        for (result.columns, result.next_source, 0..) |column, *next, slot| {
            const entry = try result.source_slots.getOrPut(alloc, if (column.document_path.len != 0) column.document_path[0] else column.path);
            next.* = if (entry.found_existing) entry.value_ptr.* else std.math.maxInt(usize);
            entry.value_ptr.* = slot;
        }
        return result;
    }

    pub fn deinit(self: Projection, alloc: std.mem.Allocator) void {
        var slots = self.source_slots;
        slots.deinit(alloc);
        alloc.free(self.next_source);
        for (self.columns) |column| {
            if (column.path.ptr != column.name.ptr) alloc.free(column.path);
            alloc.free(column.name);
            @import("document_path.zig").deinit(alloc, column.document_path);
        }
        alloc.free(self.columns);
    }

    /// Prepared postimages are internal SQL rows even when their projection
    /// contains only scalars. Decode exact JSON integer lexemes once before
    /// expressions consume them; native typed cells retain the direct path.
    pub fn initPrepared(alloc: std.mem.Allocator, table: catalog.Table, fields: []const []const u8) !Projection {
        var result = try init(alloc, table, fields);
        result.has_typed_cells = true;
        return result;
    }

    /// The returned directory belongs to the page, not this scan/cursor. Bind
    /// once per page, and reuse across every row regardless of array length.
    pub fn pageLayout(self: Projection, alloc: std.mem.Allocator) !?*const catalog.Row.TypedLayout {
        if (!self.has_typed_cells) return null;
        const names = try alloc.alloc([]const u8, self.columns.len);
        for (self.columns, names) |column, *name| name.* = try alloc.dupe(u8, column.name);
        return try catalog.Row.TypedLayout.init(alloc, names);
    }

    /// Adapt an already parsed native projection. Metadata is page-owned and
    /// payloads borrow that same page's pinned JSON tree. No JSON reparsing or
    /// nested JSONB/string cloning occurs. Legacy scalar-only pages stay cheap.
    pub fn adaptBorrowed(self: Projection, alloc: std.mem.Allocator, layout: ?*const catalog.Row.TypedLayout, input: catalog.Row) !catalog.Row {
        var row = input;
        row.document_envelope = self.document_root;
        if (!self.has_typed_cells) return row;
        if (row.typed_cells) |native| {
            var direct = native.layout.names.len == self.columns.len;
            if (direct) for (self.columns, native.layout.names) |column, name| {
                if (!std.mem.eql(u8, column.name, name) or !std.mem.eql(u8, column.path, name)) {
                    direct = false;
                    break;
                }
                if (column.type == .json and (try row.frozenJson(name) != null or try row.encodedJson(name) != null)) continue;
                const cell = try row.cell(name);
                if (cell.sql_null and !column.nullable) return error.InvalidSqlBackendResponse;
                if (!cell.sql_null and ((column.type == .bytea and cell.bytes() == null) or
                    (column.type == .array and cell.array == null) or
                    (column.element_type == .numeric and column.type != .array and cell.numeric == null) or
                    (column.type == .datetime and cell.temporal() == null) or
                    (@import("range/value.zig").kindFromType(column.type) != null and cell.range() == null)))
                {
                    direct = false;
                    break;
                }
            };
            // Native storage already owns complete cells. Retain physical
            // column blocks and page directories through the projection seam.
            if (direct) return row;
        }
        const directory = layout orelse if (row.typed_cells) |cells| cells.layout else return error.InvalidSqlBackendResponse;
        if (directory.names.len != self.columns.len) return error.InvalidSqlBackendResponse;
        const cells = try alloc.alloc(catalog.Row.Cell, self.columns.len);
        const presence = try alloc.alloc(bool, self.columns.len);
        for (self.columns, cells, presence, directory.names) |column, *cell, *present, name| {
            if (!std.mem.eql(u8, column.name, name)) return error.InvalidSqlBackendResponse;
            const physical = if (column.document_path.len != 0) column.document_path[0] else column.path;
            present.* = try row.hasField(physical);
            var raw = try row.cell(physical);
            if (column.document_path.len != 0) {
                const value = if (present.*) @import("document_path.zig").get(raw.value, column.document_path[1..]) else null;
                present.* = value != null;
                raw = .{ .value = value orelse .null, .sql_null = value == null or (value.? == .null and column.type != .json) };
            }
            if (raw.sql_null and !column.nullable) return error.InvalidSqlBackendResponse;
            cell.* = if (column.read_type_guard) try readCell(alloc, column, raw) else try declaredCell(alloc, column, raw);
        }
        var result = row;
        result.value = .null;
        result.sql_nulls = null;
        result.pattern_sources = null;
        result.typed_cells = .{ .layout = directory, .values = cells, .presence = presence };
        return result;
    }

    /// Names a `projectSearchEncoded` metadata column: never read from the
    /// stored document even when a document happens to have a same-named
    /// property.
    pub fn isSearchMetadataName(name: []const u8) bool {
        inline for (.{ "score", "_score", "_highlights", "_hierarchy_level", "_hierarchy_parent", "_hierarchy_artifact", "_hierarchy_position" }) |known| {
            if (std.mem.eql(u8, name, known)) return true;
        }
        return false;
    }

    pub const SearchSource = union(enum) { value: Json, bytes: []const u8, fields: []const @import("../storage/document_projection.zig").FieldValue };
    /// Hierarchy fields mirror `score`/`highlights`: derived from the hit,
    /// never from the stored document, and absent (null) rather than SQL
    /// NULL-by-omission when a hit carries no containment information.
    pub const SearchMetadata = struct {
        score: ?f64 = null,
        highlights: ?Json = null,
        hierarchy_level: ?[]const u8 = null,
        hierarchy_parent: ?[]const u8 = null,
        hierarchy_artifact: ?[]const u8 = null,
        hierarchy_position: ?[]const u8 = null,
    };

    /// Copy only selected payloads into their final native cells. Raw stored
    /// hits validate every subtree/duplicate key while materializing selected
    /// root members only. Metadata overrides never mutate or copy the hit tree.
    pub fn projectSearch(self: Projection, alloc: std.mem.Allocator, scratch: std.mem.Allocator, layout: *const catalog.Row.TypedLayout, id: []const u8, source: SearchSource, metadata: SearchMetadata) !catalog.Row {
        return self.projectSearchEncoded(alloc, scratch, layout, id, source, metadata, null);
    }
    /// Optional canonical JSON columns. Placeholder cells are private to the
    /// native reader; ordinary cell access must parse that column on demand.
    pub fn projectSearchEncoded(self: Projection, alloc: std.mem.Allocator, scratch: std.mem.Allocator, layout: *const catalog.Row.TypedLayout, id: []const u8, source: SearchSource, metadata: SearchMetadata, encoded: ?[]?[]const u8) !catalog.Row {
        // Ranked hits lack a snapshot-bound primary version. A stored member
        // must not impersonate native concurrency metadata.
        if (self.document_root) for (self.columns) |column| if (std.mem.eql(u8, column.name, "_version")) return error.UnsupportedSqlShape;
        if (encoded) |slots| {
            if (slots.len != self.columns.len) return error.InvalidSqlBackendResponse;
            @memset(slots, null);
        }

        if (layout.names.len != self.columns.len or self.next_source.len != self.columns.len) return error.InvalidSqlBackendResponse;
        const cells = try alloc.alloc(catalog.Row.Cell, self.columns.len);
        @memset(cells, .{});
        const presence = try alloc.alloc(bool, self.columns.len);
        @memset(presence, false);
        const Sink = struct {
            projection: Projection,
            alloc: std.mem.Allocator,
            scratch: std.mem.Allocator,
            cells: []catalog.Row.Cell,
            presence: []bool,
            encoded: ?[]?[]const u8,
            fn put(target: *@This(), name: []const u8, value: Json) !void {
                var slot = target.projection.source_slots.get(name) orelse return;
                while (slot != std.math.maxInt(usize)) {
                    const column = target.projection.columns[slot];
                    const selected: ?Json = if (column.document_path.len != 0) @import("document_path.zig").get(value, column.document_path[1..]) else value;
                    const item = selected orelse .null;
                    const sql_null = selected == null or (item == .null and column.type != .json);
                    if (sql_null and !column.nullable) return error.InvalidSqlBackendResponse;
                    target.cells[slot] = try readCell(target.alloc, column, .{ .value = item, .sql_null = sql_null });
                    target.presence[slot] = selected != null;
                    slot = target.projection.next_source[slot];
                }
            }
            fn member(raw: *anyopaque, name: []const u8, bytes: []const u8) !void {
                const target: *@This() = @ptrCast(@alignCast(raw));
                if (isSearchMetadataName(name) or !target.projection.source_slots.contains(name)) return;
                const first = target.projection.source_slots.get(name).?;
                const column = target.projection.columns[first];
                const homogeneous = blk: {
                    var slot = first;
                    while (slot != std.math.maxInt(usize)) {
                        const definition = target.projection.columns[slot];
                        if (definition.document_path.len != 0 or definition.type != column.type or definition.element_type != column.element_type) break :blk false;
                        slot = target.projection.next_source[slot];
                    }
                    break :blk true;
                };
                if (homogeneous and column.type == .json and target.encoded != null and std.mem.indexOfScalar(u8, "{[", std.mem.trim(u8, bytes, " \t\r\n")[0]) != null) {
                    // The root scanner (or digest-bound directory) already
                    // admitted this subtree, including duplicate keys. The raw
                    // codec normalizes tokens without building a DOM.
                    const owned = try @import("json_bytes.zig").fromValidated(target.alloc, target.scratch, bytes);
                    var slot = first;
                    while (slot != std.math.maxInt(usize)) {
                        target.encoded.?[slot] = owned;
                        target.cells[slot] = catalog.Row.Cell.json(.null);
                        target.presence[slot] = true;
                        slot = target.projection.next_source[slot];
                    }
                    return;
                }
                if (homogeneous and column.type == .array and !std.mem.eql(u8, std.mem.trim(u8, bytes, " \t\r\n"), "null")) {
                    const decoded = try @import("array/wire.zig").decodeBytesLeakyMeasured(target.alloc, column.element_type orelse return error.InvalidSqlBackendResponse, bytes, .{});
                    const value = try target.alloc.create(@import("array/value.zig").Value);
                    value.* = decoded.value;
                    var slot = first;
                    while (slot != std.math.maxInt(usize)) {
                        const definition = target.projection.columns[slot];
                        if (definition.type != .array or definition.element_type != column.element_type) return error.InvalidSqlBackendResponse;
                        target.cells[slot] = catalog.Row.Cell.typedArray(value);
                        target.presence[slot] = true;
                        slot = target.projection.next_source[slot];
                    }
                    return;
                }
                const work = @import("memory_budget.zig").reclaimingAllocator(target.scratch);
                var scalar = std.json.Scanner.initCompleteInput(work, bytes);
                defer scalar.deinit();
                const type_ = try scalar.peekNextTokenType();
                if (type_ != .object_begin and type_ != .array_begin) {
                    const token = try scalar.nextAllocMax(work, .alloc_if_needed, bytes.len);
                    defer switch (token) {
                        .allocated_string, .allocated_number => |text| work.free(text),
                        else => {},
                    };
                    const value: Json = switch (token) {
                        .string, .allocated_string => |text| .{ .string = text },
                        .number, .allocated_number => |text| .{ .number_string = text },
                        .true => .{ .bool = true },
                        .false => .{ .bool = false },
                        .null => .null,
                        else => return error.UnexpectedToken,
                    };
                    if (try scalar.next() != .end_of_document) return error.UnexpectedToken;
                    return target.put(name, value);
                }
                // The temporary DOM dies after this selected field; put owns
                // all returned payloads, including exact NUMERIC coefficients.
                var parsed = try std.json.parseFromSlice(Json, @import("memory_budget.zig").reclaimingAllocator(target.scratch), bytes, .{ .parse_numbers = false });
                defer parsed.deinit();
                try target.put(name, parsed.value);
            }
        };
        var sink: Sink = .{ .projection = self, .alloc = alloc, .scratch = scratch, .cells = cells, .presence = presence, .encoded = encoded };
        switch (source) {
            // A revision-bound directory already validated the complete root;
            // range digests bind these selected fields to that immutable cut.
            .fields => |fields| for (fields) |field| try Sink.member(&sink, field.name, field.value),
            .value => |root| {
                if (root != .object) return error.InvalidSqlBackendResponse;
                var fields = self.source_slots.iterator();
                while (fields.next()) |entry| {
                    const name = entry.key_ptr.*;
                    if (isSearchMetadataName(name)) continue;
                    if (root.object.get(name)) |value| try sink.put(name, value);
                }
            },
            .bytes => |bytes| {
                var scanner = std.json.Scanner.initCompleteInput(scratch, bytes);
                defer scanner.deinit();
                if (try scanner.peekNextTokenType() != .object_begin) return error.InvalidSqlBackendResponse;
                try @import("antfly-json").scanValue(@import("memory_budget.zig").reclaimingAllocator(scratch), &scanner, bytes.len, .{ .ctx = &sink, .member_fn = Sink.member });
                if (try scanner.next() != .end_of_document) return error.InvalidSqlBackendResponse;
            },
        }
        try sink.put("score", if (metadata.score) |score| .{ .float = score } else .null);
        try sink.put("_score", if (metadata.score) |score| .{ .float = score } else .null);
        if (metadata.highlights) |value| try sink.put("_highlights", value);
        if (metadata.hierarchy_level) |value| try sink.put("_hierarchy_level", .{ .string = value });
        if (metadata.hierarchy_parent) |value| try sink.put("_hierarchy_parent", .{ .string = value });
        if (metadata.hierarchy_artifact) |value| try sink.put("_hierarchy_artifact", .{ .string = value });
        if (metadata.hierarchy_position) |value| try sink.put("_hierarchy_position", .{ .string = value });
        for (self.columns, layout.names, cells, presence) |column, name, cell, present| {
            if (!std.mem.eql(u8, column.name, name) or (!present and !column.nullable) or (cell.sql_null and !column.nullable)) return error.InvalidSqlBackendResponse;
        }
        return .{ .id = try alloc.dupe(u8, id), .version = 0, .value = .null, .typed_cells = .{ .layout = layout, .values = cells, .presence = presence } };
    }

    pub fn decode(self: Projection, alloc: std.mem.Allocator, id: []const u8, version: u64, bytes: []const u8) !catalog.Row {
        var parsed = std.json.parseFromSlice(Json, alloc, bytes, .{ .parse_numbers = false }) catch |err| switch (err) {
            error.OutOfMemory => return err,
            else => return error.InvalidSqlBackendResponse,
        };
        defer parsed.deinit();
        return self.projectValue(alloc, id, version, parsed.value);
    }

    pub fn projectValue(self: Projection, alloc: std.mem.Allocator, id: []const u8, version: u64, root: Json) !catalog.Row {
        if (root != .object) return error.InvalidSqlBackendResponse;
        if (self.has_typed_cells) {
            const layout = (try self.pageLayout(alloc)).?;
            const cells = try alloc.alloc(catalog.Row.Cell, self.columns.len);
            const presence = try alloc.alloc(bool, self.columns.len);
            for (self.columns, cells, presence) |column, *cell, *present| {
                const raw: ?Json = if (self.document_root and std.mem.eql(u8, column.name, "_doc")) root else if (self.document_root and std.mem.eql(u8, column.name, "_version")) .{ .integer = std.math.cast(i64, version) orelse return error.SqlNumericOutOfRange } else if (column.document_path.len != 0) @import("document_path.zig").get(root, column.document_path) else root.object.get(column.path);
                present.* = raw != null;
                const sql_null = raw == null or (raw.? == .null and column.type != .json);
                if (sql_null and !column.nullable) return error.InvalidSqlBackendResponse;
                cell.* = try readCell(alloc, column, .{ .value = raw orelse .null, .sql_null = sql_null });
            }
            return .{ .id = try alloc.dupe(u8, id), .version = version, .document_envelope = self.document_root, .value = .null, .typed_cells = .{ .layout = layout, .values = cells, .presence = presence } };
        }
        var object: std.json.ObjectMap = .empty;
        try object.ensureTotalCapacity(alloc, @intCast(self.columns.len));
        const nulls = try alloc.alloc(bool, self.columns.len);
        for (self.columns, nulls) |column, *sql_null| {
            const raw: ?Json = if (self.document_root and std.mem.eql(u8, column.name, "_doc")) root else if (self.document_root and std.mem.eql(u8, column.name, "_version")) .{ .integer = std.math.cast(i64, version) orelse return error.SqlNumericOutOfRange } else if (column.document_path.len != 0) @import("document_path.zig").get(root, column.document_path) else root.object.get(column.path);
            sql_null.* = raw == null or (raw.? == .null and column.type != .json);
            const value: Json = if (sql_null.*) .null else try coerce(alloc, raw.?, column.type);
            try object.put(alloc, try alloc.dupe(u8, column.name), value);
        }
        return .{ .id = try alloc.dupe(u8, id), .version = version, .document_envelope = self.document_root, .value = .{ .object = object }, .sql_nulls = nulls };
    }
};

fn coerce(alloc: std.mem.Allocator, value: Json, kind: ast.ColumnType) !Json {
    return switch (kind) {
        .void => error.SqlInvalidTableDefinition,
        .numrange, .daterange, .tsrange, .tstzrange => if (value == .null) .null else range: {
            if (value != .string) return error.SqlTypeMismatch;
            const ranges = @import("range/value.zig");
            var context: ranges.Context = .{ .alloc = alloc };
            break :range .{ .string = try ranges.formatLeaky(&context, try ranges.parseLeaky(&context, ranges.kindFromType(kind).?, value.string)) };
        },
        .array, .enumeration, .bytea => error.UnsupportedSqlShape,
        .json => typed_json.clone(alloc, value),
        .integer => switch (value) {
            .integer => value,
            .number_string => |text| .{ .integer = try exactInteger(text) },
            else => error.SqlTypeMismatch,
        },
        .number => blk: {
            const number: f64 = switch (value) {
                .integer => |integer| @floatFromInt(integer),
                .float => |number| number,
                .number_string => |text| std.fmt.parseFloat(f64, text) catch return error.SqlTypeMismatch,
                else => return error.SqlTypeMismatch,
            };
            if (!std.math.isFinite(number)) return error.SqlNumericOutOfRange;
            break :blk .{ .float = number };
        },
        .boolean => if (value == .bool) value else error.SqlTypeMismatch,
        .string => if (value == .string) typed_json.clone(alloc, value) else error.SqlTypeMismatch,
        .uuid => if (value == .string) .{ .string = @import("../common/uuid.zig").canonicalAlloc(alloc, value.string) catch |err| switch (err) {
            error.InvalidUuid => return error.SqlTypeMismatch,
            else => return err,
        } } else error.SqlTypeMismatch,
        .datetime => blk: {
            // Signed: documents may hold instants before 1970.
            const ns: i128 = switch (value) {
                .integer => |integer| integer,
                .number_string => |text| std.fmt.parseInt(i128, text, 10) catch return error.SqlTypeMismatch,
                .string => |text| datetime.parseDateTimeToSignedNs(text) orelse (std.fmt.parseInt(i128, text, 10) catch return error.SqlTypeMismatch),
                else => return error.SqlTypeMismatch,
            };
            break :blk .{ .string = datetime.formatDateTimeSignedNsAlloc(alloc, ns) catch |err| switch (err) {
                error.OutOfMemory => return error.OutOfMemory,
                else => return error.SqlTypeMismatch,
            } };
        },
    };
}

/// The input is an already validated JSON numeric token. Accept integral
/// decimal/exponent spellings without rounding through binary floating point.
fn exactInteger(text: []const u8) !i64 {
    if (text.len == 0) return error.SqlTypeMismatch;
    const negative = text[0] == '-';
    var at: usize = @intFromBool(negative);
    var digits: usize = 0;
    var before: ?usize = null;
    var first: ?usize = null;
    var last: usize = 0;
    var magnitude: u64 = 0;
    while (at < text.len and text[at] != 'e' and text[at] != 'E') : (at += 1) {
        if (text[at] == '.') {
            if (before != null) return error.SqlTypeMismatch;
            before = digits;
            continue;
        }
        if (!std.ascii.isDigit(text[at])) return error.SqlTypeMismatch;
        if (text[at] != '0') {
            if (first == null) first = digits;
            last = digits;
        }
        digits += 1;
    }
    if (digits == 0) return error.SqlTypeMismatch;
    if (first == null) return 0;
    const exponent: i64 = if (at < text.len) std.fmt.parseInt(i64, text[at + 1 ..], 10) catch return error.SqlNumericOutOfRange else 0;
    const scale = std.math.add(i64, exponent, @as(i64, @intCast(before orelse digits)) - @as(i64, @intCast(last + 1))) catch return error.SqlNumericOutOfRange;
    if (scale < 0) return error.SqlTypeMismatch;
    if (last - first.? + 1 > 19 or scale > 19 - (last - first.? + 1)) return error.SqlNumericOutOfRange;
    var position: usize = 0;
    for (text[@intFromBool(negative)..at]) |digit| {
        if (digit == '.') continue;
        if (position >= first.? and position <= last) magnitude = magnitude * 10 + digit - '0';
        position += 1;
    }
    for (0..@intCast(scale)) |_| magnitude *= 10;
    if (negative) {
        if (magnitude == @as(u64, 1) << 63) return std.math.minInt(i64);
        const signed = std.math.cast(i64, magnitude) orelse return error.SqlNumericOutOfRange;
        return -signed;
    }
    return std.math.cast(i64, magnitude) orelse error.SqlNumericOutOfRange;
}

test "SQL document projection preserves missing null exact JSON and literal names" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const table: catalog.Table = .{ .id = 1, .physical_name = "docs", .schema_version = 1, .storage_mode = .document, .columns = &.{
        .{ .name = "id", .path = "id", .type = .integer },
        .{ .name = "payload", .path = "payload", .type = .json },
        .{ .name = "absent", .path = "absent", .type = .json },
        .{ .name = "nested", .path = "nested", .type = .json },
        .{ .name = "a.b", .path = "a.b", .type = .integer },
        .{ .name = "scalar", .path = "scalar", .type = .string },
    } };
    const row = try decode(arena.allocator(), table, "key", 42,
        \\{"id":9007199254740993.0,"payload":null,"nested":{"n":18446744073709551615},"a.b":7,"a":{"b":9},"scalar":null,"ignored":false}
    , &.{ "_id", "id", "payload", "absent", "nested", "a.b", "scalar", "id" });
    try std.testing.expectEqual(@as(i64, 9007199254740993), (try row.cell("id")).value.integer);
    try std.testing.expect(!(try row.cell("payload")).sql_null);
    try std.testing.expect((try row.cell("absent")).sql_null);
    try std.testing.expect((try row.cell("scalar")).sql_null);
    try std.testing.expectEqualStrings("18446744073709551615", (try row.cell("nested")).value.object.get("n").?.number_string);
    try std.testing.expectEqual(@as(i64, 7), (try row.cell("a.b")).value.integer);
    try std.testing.expectEqualStrings("key", (try row.cell("_id")).value.string);
    try std.testing.expectEqual(@as(usize, 6), row.value.object.count());
    try std.testing.expectError(error.UndefinedColumn, decode(arena.allocator(), table, "key", 1, "{}", &.{"unknown"}));
    try std.testing.expectError(error.InvalidSqlBackendResponse, decode(arena.allocator(), table, "key", 1, "[]", &.{}));
}

test "SQL document integer decoding is exact and bounded" {
    for ([_]struct { text: []const u8, value: i64 }{
        .{ .text = "9007199254740993.0", .value = 9007199254740993 },
        .{ .text = "-9223372036854775808", .value = std.math.minInt(i64) },
        .{ .text = "9223372036854775807", .value = std.math.maxInt(i64) },
        .{ .text = "12.3400e2", .value = 1234 },
        .{ .text = "0e99999999999999999999999", .value = 0 },
    }) |case| try std.testing.expectEqual(case.value, try exactInteger(case.text));
    try std.testing.expectError(error.SqlTypeMismatch, exactInteger("1.0000000000000001"));
    try std.testing.expectError(error.SqlNumericOutOfRange, exactInteger("9223372036854775808"));
    try std.testing.expectError(error.SqlNumericOutOfRange, exactInteger("1e99999999999999999999999"));
}

test "SQL native array projection retains presence and page ownership" {
    var source = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer source.deinit();
    var retained = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer retained.deinit();
    const a = source.allocator();
    const table: catalog.Table = .{ .id = 1, .physical_name = "rows", .schema_version = 1, .columns = &.{
        .{ .name = "a", .path = "a", .type = .array, .element_type = .int64 },
        .{ .name = "j", .path = "j", .type = .json },
        .{ .name = "missing", .path = "missing", .type = .string },
    } };
    const projection = try Projection.init(std.testing.allocator, table, &.{ "a", "j", "missing" });
    defer projection.deinit(std.testing.allocator);
    const layout = try projection.pageLayout(a);
    const parsed = try std.json.parseFromSlice(std.json.Value, a,
        \\{"a":{"dimensions":[{"length":2,"lower_bound":-3}],"values":["9223372036854775807",null],"sql_nulls":[false,true]},"j":null}
    , .{ .allocate = .alloc_always });
    const row = try projection.adaptBorrowed(a, layout, .{ .id = "key", .version = 42, .value = parsed.value, .sql_nulls = &.{ false, false } });
    const second = try projection.adaptBorrowed(a, layout, .{ .id = "other", .version = 43, .value = parsed.value, .sql_nulls = &.{ false, false } });
    try std.testing.expect(row.typed_cells.?.layout.names.ptr == second.typed_cells.?.layout.names.ptr);
    try std.testing.expect(try row.hasField("j"));
    try std.testing.expect(!try row.hasField("missing"));
    try std.testing.expect(!(try row.cell("j")).sql_null);
    try std.testing.expect((try row.cell("missing")).sql_null);
    const owned = try row.cloneOwned(retained.allocator());
    _ = source.reset(.free_all);
    try std.testing.expectEqualStrings("key", owned.id);
    try std.testing.expectEqual(@as(u64, 42), owned.version);
    try std.testing.expect(!try owned.hasField("missing"));
    const array = (try owned.cell("a")).array.?;
    try std.testing.expectEqual(@as(i32, -3), array.dimensions[0].lower);
    try std.testing.expectEqual(std.math.maxInt(i64), array.flatCell(0).value.integer);
    try std.testing.expect(array.flatCell(1).sql_null);
    var malformed = owned;
    malformed.typed_cells.?.presence = &.{false};
    try std.testing.expectError(error.InvalidSqlBackendResponse, malformed.hasField("a"));
}

test "SQL NUMERIC native projection matches PostgreSQL senders without floating conversion" {
    const fixture = try std.json.parseFromSlice(struct {
        senders: []const struct { input: []const u8, binary: []const u8 },
    }, std.testing.allocator, @embedFile("fixtures/sql_exact_numeric_binary_reference.json"), .{ .ignore_unknown_fields = true });
    defer fixture.deinit();
    try std.testing.expectEqual(@as(usize, 65), fixture.value.senders.len);
    const table: catalog.Table = .{ .id = 1, .physical_name = "rows", .schema_version = 1, .columns = &.{
        .{ .name = "n", .path = "n", .type = .number, .element_type = .numeric },
    } };
    const projection = try Projection.init(std.testing.allocator, table, &.{"n"});
    defer projection.deinit(std.testing.allocator);
    for (fixture.value.senders) |entry| {
        var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
        defer arena.deinit();
        const a = arena.allocator();
        const json = try std.json.Stringify.valueAlloc(a, .{ .n = entry.input }, .{});
        const row = try projection.decode(a, "row", 9, json);
        const cell = try row.cell("n");
        try std.testing.expect(cell.numeric != null and !cell.sql_null and cell.value == .null);
        var ctx: @import("numeric/value.zig").Context = .{ .alloc = a };
        const wire = try @import("numeric/binary.zig").encodeAlloc(&ctx, cell.numeric.?.*);
        const expected = try a.alloc(u8, entry.binary.len / 2);
        _ = try std.fmt.hexToBytes(expected, entry.binary);
        try std.testing.expectEqualSlices(u8, expected, wire);
    }
}

test "SQL NUMERIC native projection owns exact coefficients presence and mixed typed fields" {
    const Run = struct {
        fn run(backing: std.mem.Allocator) !void {
            var source = std.heap.ArenaAllocator.init(backing);
            defer source.deinit();
            var retained = std.heap.ArenaAllocator.init(backing);
            defer retained.deinit();
            const a = source.allocator();
            const table: catalog.Table = .{ .id = 1, .physical_name = "rows", .schema_version = 1, .columns = &.{
                .{ .name = "n", .path = "n", .type = .number, .element_type = .numeric },
                .{ .name = "zero", .path = "zero", .type = .number, .element_type = .numeric },
                .{ .name = "missing", .path = "missing", .type = .number, .element_type = .numeric },
                .{ .name = "j", .path = "j", .type = .json },
                .{ .name = "a", .path = "a", .type = .array, .element_type = .text },
                .{ .name = "label", .path = "label", .type = .string },
            } };
            const projection = try Projection.init(a, table, &.{ "n", "zero", "missing", "j", "a", "label" });
            const row = try projection.decode(a, "row", 42,
                \\{"n":9007199254740993.1200,"zero":null,"j":null,"a":{"dimensions":[{"length":1,"lower_bound":-3}],"values":["owned"],"sql_nulls":[false]},"label":"retained"}
            );
            const owned = try row.cloneOwned(retained.allocator());
            _ = source.reset(.free_all);
            try std.testing.expectEqual(@as(u64, 42), owned.version);
            try std.testing.expect(try owned.hasField("zero"));
            try std.testing.expect(!try owned.hasField("missing"));
            try std.testing.expect((try owned.cell("zero")).sql_null);
            try std.testing.expect((try owned.cell("missing")).sql_null);
            try std.testing.expect(!(try owned.cell("j")).sql_null);
            const number = (try owned.cell("n")).numeric.?;
            try std.testing.expectEqual(@as(u16, 4), number.scale);
            var ctx: @import("numeric/value.zig").Context = .{ .alloc = retained.allocator() };
            const text = try @import("numeric/value.zig").format(&ctx, number.*);
            try std.testing.expectEqualStrings("9007199254740993.1200", text);
            const array = (try owned.cell("a")).array.?;
            try std.testing.expectEqual(@as(i32, -3), array.dimensions[0].lower);
            try std.testing.expectEqualStrings("owned", array.flatCell(0).value.string);
            try std.testing.expectEqualStrings("retained", (try owned.cell("label")).value.string);
        }
    };
    try Run.run(std.testing.allocator);
    // Arena growth can use address-dependent heap remaps. Force the fallback
    // allocation path so the exhaustive failure indexes are reproducible.
    var stable = std.testing.FailingAllocator.init(std.testing.allocator, .{ .resize_fail_index = 0 });
    try std.testing.checkAllAllocationFailures(stable.allocator(), Run.run, .{});
}

test "SQL NUMERIC borrowed projection shares page layout and rejects rounded backend cells" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const table: catalog.Table = .{ .id = 1, .physical_name = "rows", .schema_version = 1, .columns = &.{
        .{ .name = "n", .path = "n", .type = .number, .element_type = .numeric, .nullable = false },
        .{ .name = "cold", .path = "cold", .type = .json },
    } };
    const projection = try Projection.init(a, table, &.{"n"});
    const layout = try projection.pageLayout(a);
    const parsed = try std.json.parseFromSlice(Json, a, "{\"n\":1.2000}", .{ .parse_numbers = false });
    const first = try projection.adaptBorrowed(a, layout, .{ .id = "one", .version = 1, .value = parsed.value });
    const second = try projection.adaptBorrowed(a, layout, .{ .id = "two", .version = 2, .value = parsed.value });
    try std.testing.expect(first.typed_cells.?.layout.names.ptr == second.typed_cells.?.layout.names.ptr);
    try std.testing.expectEqual(@as(u16, 4), (try first.cell("n")).numeric.?.scale);
    try std.testing.expectEqual(@as(usize, 1), first.typed_cells.?.values.len);
    var object: std.json.ObjectMap = .empty;
    try object.put(a, "n", .{ .float = 1.2 });
    try std.testing.expectError(error.SqlTypeMismatch, projection.adaptBorrowed(a, layout, .{ .id = "bad", .version = 1, .value = .{ .object = object } }));
    try std.testing.expectError(error.InvalidSqlBackendResponse, projection.decode(a, "null", 1, "{\"n\":null}"));
}

test "SQL document declared shape and projection clean up allocation failures" {
    const Fixture = struct {
        const Property = struct { name: []const u8, field_type: ?[]const u8 = null, format: ?[]const u8 = null, integer_only: bool = false, allows_null: bool = false };
        const Document = struct { properties: []const Property, required_fields: []const []const u8 = &.{} };
        fn run(backing: std.mem.Allocator) !void {
            var arena = std.heap.ArenaAllocator.init(backing);
            defer arena.deinit();
            const alloc = arena.allocator();
            const columns = try deriveColumns(alloc, .{ .document_schemas = &[_]Document{
                .{ .properties = &.{ .{ .name = "id", .field_type = "integer" }, .{ .name = "mixed", .field_type = "integer" }, .{ .name = "nested", .field_type = "object" } }, .required_fields = &.{ "id", "mixed" } },
                .{ .properties = &.{ .{ .name = "id", .field_type = "integer" }, .{ .name = "mixed", .field_type = "string" } }, .required_fields = &.{ "id", "mixed" } },
            } });
            const table: catalog.Table = .{ .id = 1, .physical_name = "docs", .schema_version = 1, .storage_mode = .document, .columns = columns };
            try std.testing.expect(!(try table.column("id")).nullable);
            try std.testing.expectEqual(ast.ColumnType.json, (try table.column("mixed")).type);
            try std.testing.expect((try table.column("mixed")).nullable);
            try std.testing.expect((try table.column("nested")).nullable);
            const row = try decode(alloc, table, "one", 5, "{\"id\":1,\"mixed\":\"text\",\"nested\":{\"exact\":9007199254740993}}", &.{ "id", "mixed", "nested" });
            try std.testing.expectEqualStrings("9007199254740993", (try row.cell("nested")).value.object.get("exact").?.number_string);
        }
    };
    try std.testing.checkAllAllocationFailures(std.testing.allocator, Fixture.run, .{});
}

test "SQL document search projection owns only selected payloads with metadata and strict raw validation" {
    const Probe = struct {
        fn run(a: std.mem.Allocator, large: bool) !void {
            var source = std.heap.ArenaAllocator.init(a);
            defer source.deinit();
            const sa = source.allocator();
            const ignored = try sa.alloc(u8, if (large) 1024 * 1024 else 16);
            @memset(ignored, 'x');
            const bytes = try std.fmt.allocPrint(sa, "{{\"ignored\":\"{s}\",\"i\":9007199254740993,\"n\":9007199254740993.1200,\"a\":{{\"dimensions\":[{{\"length\":1,\"lower_bound\":-3}}],\"values\":[\"owned\"],\"sql_nulls\":[false]}},\"j\":[null,{{\"s\":\"kept\"}}],\"z\":null,\"score\":100,\"_highlights\":\"ignored\"}}", .{ignored});
            const root = try std.json.parseFromSliceLeaky(Json, sa, bytes, .{ .parse_numbers = false });
            const table: catalog.Table = .{ .id = 1, .physical_name = "rows", .schema_version = 1, .columns = &.{
                .{ .name = "i", .path = "i", .type = .integer },
                .{ .name = "n", .path = "n", .type = .number, .element_type = .numeric },
                .{ .name = "a", .path = "a", .type = .array, .element_type = .text },
                .{ .name = "j", .path = "j", .type = .json },
                .{ .name = "z", .path = "z", .type = .json },
                .{ .name = "missing", .path = "missing", .type = .string },
                .{ .name = "score", .path = "score", .type = .number },
                .{ .name = "_highlights", .path = "_highlights", .type = .json },
            } };
            const names = &[_][]const u8{ "i", "n", "a", "j", "z", "missing", "score", "_highlights" };
            const projection = try Projection.initSearch(a, table, names);
            defer projection.deinit(a);
            const FieldValue = @import("../storage/document_projection.zig").FieldValue;
            const Capture = struct {
                a: std.mem.Allocator,
                fields: std.ArrayList(FieldValue) = .empty,
                fn member(raw: *anyopaque, name: []const u8, value: []const u8) !void {
                    const capture: *@This() = @ptrCast(@alignCast(raw));
                    try capture.fields.append(capture.a, .{ .name = try capture.a.dupe(u8, name), .value = value });
                }
            };
            var capture: Capture = .{ .a = sa };
            var scanner = std.json.Scanner.initCompleteInput(sa, bytes);
            defer scanner.deinit();
            try @import("antfly-json").scanValue(sa, &scanner, bytes.len, .{ .ctx = &capture, .member_fn = Capture.member });
            for (0..3) |raw| {
                var budget: @import("memory_budget.zig") = .{ .backing = a, .limit = 64 * 1024 };
                var output = std.heap.ArenaAllocator.init(budget.allocator());
                defer output.deinit();
                var scratch = std.heap.ArenaAllocator.init(a);
                defer scratch.deinit();
                const oa = output.allocator();
                const layout = try catalog.Row.TypedLayout.init(oa, names);
                const row = try projection.projectSearch(oa, scratch.allocator(), layout, "row", if (raw == 1) .{ .bytes = bytes } else if (raw == 2) .{ .fields = capture.fields.items } else .{ .value = root }, .{ .score = 0.5, .highlights = .{ .string = "actual" } });
                _ = scratch.reset(.free_all);
                try std.testing.expect(row.typed_cells != null and row.value == .null);
                try std.testing.expectEqual(@as(i64, 9007199254740993), (try row.cell("i")).value.integer);
                try std.testing.expectEqualStrings("owned", (try row.cell("a")).array.?.flatCell(0).value.string);
                try std.testing.expectEqual(@as(u16, 4), (try row.cell("n")).numeric.?.scale);
                try std.testing.expectEqualStrings("kept", (try row.cell("j")).value.array.items[1].object.get("s").?.string);
                try std.testing.expect(!(try row.cell("z")).sql_null);
                try std.testing.expect(!try row.hasField("missing"));
                try std.testing.expectEqual(@as(f64, 0.5), (try row.cell("score")).value.float);
                try std.testing.expectEqualStrings("actual", (try row.cell("_highlights")).value.string);
                if (large) std.debug.print("document search {s}: output peak {d} bytes for {d}-byte hit\n", .{ switch (raw) {
                    0 => "parsed",
                    1 => "raw",
                    else => "ranges",
                }, budget.peak, bytes.len });
                for ([_][]const u8{ "{\"ignored\":{\"x\":0,\"\\u0078\":1}}", "{\"ignored\":[1,]}", "{} trailing", "[]" }) |invalid| {
                    if (projection.projectSearch(oa, scratch.allocator(), layout, "row", .{ .bytes = invalid }, .{})) |_| return error.ExpectedInvalidDocument else |err| switch (err) {
                        error.OutOfMemory => return err,
                        else => {},
                    }
                }
            }
        }
    };
    try Probe.run(std.testing.allocator, true);
    var stable = std.testing.FailingAllocator.init(std.testing.allocator, .{ .resize_fail_index = 0 });
    try @import("antfly_platform").allocator.checkAllAllocationFailures(stable.allocator(), Probe.run, .{false});
}

test "SQL projected document directory validates ranges identities corruption and allocation failures" {
    const Fixture = struct {
        fn run(a: std.mem.Allocator) !void {
            const module = @import("../storage/document_projection.zig");
            var arena = std.heap.ArenaAllocator.init(a);
            defer arena.deinit();
            const temp = arena.allocator();
            const ignored = try temp.alloc(u8, module.minimum_bytes);
            @memset(ignored, 'x');
            const bytes = try std.fmt.allocPrint(temp, "{{\"ignored\":\"{s}\",\"\\u0062ody\":{{\"z\":[1,null]}},\"a\":null}}", .{ignored});
            var digest: [32]u8 = undefined;
            std.crypto.hash.sha2.Sha256.hash(bytes, &digest, .{});
            const proof = .{ .bytes = @as(u64, bytes.len), .kind = @as(u8, 16), .digest = digest };
            const encoded = (try module.build(temp, bytes, 16, digest)).?;
            const directory = (try module.Directory.open(temp, encoded, proof)).?;
            const field = directory.find("body").?;
            try std.testing.expectEqualStrings("{\"z\":[1,null]}", bytes[@intCast(field.offset)..][0..@intCast(field.length)]);
            try std.testing.expect(directory.find("missing") == null);
            for (0..encoded.len) |end| try std.testing.expect(try module.Directory.open(temp, encoded[0..end], proof) == null);
            const altered = try temp.dupe(u8, encoded);
            altered[12] ^= 1;
            try std.testing.expect(try module.Directory.open(temp, altered, proof) == null);
            try std.testing.expect(try module.build(temp, "{}", 16, digest) == null);
            const duplicate = try std.fmt.allocPrint(temp, "{{\"ignored\":\"{s}\",\"a\":1,\"\\u0061\":2}}", .{ignored});
            try std.testing.expect(try module.build(temp, duplicate, 16, digest) == null);
            const unsupported = try module.buildAuthority(temp, ignored, 16, digest);
            try std.testing.expect(unsupported != null);
            const unsupported_proof = .{ .bytes = @as(u64, ignored.len), .kind = @as(u8, 16), .digest = digest };
            try std.testing.expect(try module.isCurrent(temp, unsupported.?, unsupported_proof));
            try std.testing.expect(try module.Directory.open(temp, unsupported.?, unsupported_proof) == null);
            const trailing = try std.fmt.allocPrint(temp, "{s} trailing", .{bytes});
            try std.testing.expect(try module.build(temp, trailing, 16, digest) == null);
        }
    };
    try Fixture.run(std.testing.allocator);
    try @import("antfly_platform").allocator.checkAllAllocationFailures(std.testing.allocator, Fixture.run, .{});
}

test "SQL document scanner scratch remains bounded across large sibling objects" {
    // This fixture measures retained scratch over hundreds of thousands of
    // escaped keys. Keep safety/leak checks without unwinding every arena
    // resize; ANTFLY_TEST_ALLOCATOR_TRACES restores allocation backtraces.
    var checked: @import("../storage/test_allocator.zig").TestAllocator = .{};
    defer checked.deinit();
    const a = checked.allocator();
    for ([_]usize{ 4, 32 }) |siblings| {
        var input: std.Io.Writer.Allocating = .init(a);
        defer input.deinit();
        try input.writer.writeAll("{\"body\":\"selected\",\"objects\":[");
        for (0..siblings) |n| {
            if (n != 0) try input.writer.writeByte(',');
            try input.writer.writeByte('{');
            for (0..8192) |i| {
                if (i != 0) try input.writer.writeByte(',');
                try input.writer.print("\"k\\u0065y{d}\":0", .{i});
            }
            try input.writer.writeByte('}');
        }
        try input.writer.writeAll("]}");
        var budget: @import("memory_budget.zig") = .{ .backing = a, .limit = 1024 * 1024 };
        const directory = (try @import("../storage/document_projection.zig").buildAuthority(budget.allocator(), input.written(), @import("../storage/internal_keys.zig").primary_kind, @splat(0))).?;
        budget.allocator().free(directory);
        try std.testing.expectEqual(@as(usize, 0), budget.live);
        const directory_peak = budget.peak;
        budget.peak = 0;
        var scratch = std.heap.ArenaAllocator.init(budget.allocator());
        defer scratch.deinit();
        var output = std.heap.ArenaAllocator.init(a);
        defer output.deinit();
        const table: catalog.Table = .{ .id = 1, .physical_name = "rows", .schema_version = 1, .columns = &.{.{ .name = "body", .path = "body", .type = .string }} };
        const projection = try Projection.initSearch(a, table, &.{"body"});
        defer projection.deinit(a);
        const layout = try catalog.Row.TypedLayout.init(output.allocator(), &.{"body"});
        const row = try projection.projectSearch(output.allocator(), scratch.allocator(), layout, "doc", .{ .bytes = input.written() }, .{});
        try std.testing.expectEqualStrings("selected", (try row.cell("body")).value.string);
        std.debug.print("BOUNDED_DIRECTORY siblings={d} source={d} directory_peak={d} raw_peak={d}\n", .{ siblings, input.written().len, directory_peak, budget.peak });
    }
}

test "SQL projected range planner coalesces bounded spans and restores order" {
    const ranges = @import("../storage/value_ranges.zig");
    const Source = struct {
        calls: usize = 0,
        bytes: [ranges.maximum_span * 2]u8 = @splat('x'),
        pub fn read(self: *@This(), offset: usize, len: usize) ![]const u8 {
            self.calls += 1;
            if (len > ranges.maximum_span) return error.UnboundedRead;
            return self.bytes[offset..][0..len];
        }
    };
    var source: Source = .{};
    const requested = [_]ranges.Range{ .{ .offset = 100, .length = 5 }, .{ .offset = 2, .length = 7 }, .{ .offset = 100, .length = 5 }, .{ .offset = ranges.maximum_span + 10000, .length = 6 } };
    var output: [requested.len][]const u8 = undefined;
    try ranges.read(source.bytes.len, &requested, &output, &source);
    try std.testing.expectEqual(@as(usize, 2), source.calls);
    for (requested, output) |range, value| try std.testing.expectEqualSlices(u8, source.bytes[@intCast(range.offset)..][0..range.length], value);
    try std.testing.expectEqual(output[0].ptr, output[2].ptr);
    try std.testing.expectError(error.EndOfStream, ranges.read(source.bytes.len, &.{.{ .offset = source.bytes.len, .length = 1 }}, output[0..1], &source));
}

test "SQL document encoded JSON projection preserves exact cells aliases depth and strict validation" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const table: catalog.Table = .{ .id = 1, .physical_name = "rows", .schema_version = 1, .columns = &.{ .{ .name = "j", .path = "payload", .type = .json }, .{ .name = "alias", .path = "payload", .type = .json }, .{ .name = "n", .path = "n", .type = .json } } };
    const projection = try Projection.initSearch(a, table, &.{ "j", "alias", "n" });
    const layout = try catalog.Row.TypedLayout.init(a, &.{ "j", "alias", "n" });
    var encoded: [3]?[]const u8 = undefined;
    const input = "{\"payload\": { \"x\": [9007199254740993,1e-3,\"\\u00e9\"], \"n\":null },\"n\":null}";
    const result = try projection.projectSearchEncoded(a, a, layout, "key", .{ .bytes = input }, .{}, &encoded);
    const legacy = try projection.projectSearch(a, a, layout, "key", .{ .bytes = input }, .{});
    try std.testing.expectEqual(encoded[0].?.ptr, encoded[1].?.ptr);
    try std.testing.expect(encoded[2] == null and !(try result.cell("n")).sql_null);
    const expected = try std.json.Stringify.valueAlloc(a, (try legacy.cell("j")).value, .{});
    try std.testing.expectEqualStrings(expected, encoded[0].?);
    try std.testing.expectError(error.DuplicateField, projection.projectSearchEncoded(a, a, layout, "key", .{ .bytes = "{\"payload\":{\"x\":1,\"x\":2}}" }, .{}, &encoded));
    const deep = try a.alloc(u8, 133);
    @memset(deep[0..66], '[');
    deep[66] = '0';
    @memset(deep[67..], ']');
    try std.testing.expectError(error.SqlProgramLimitExceeded, @import("json_bytes.zig").fromValidated(a, a, deep));
}

test "SQL document prepared timestamps enter the typed projection before scalar evaluation" {
    const Check = struct {
        fn run(backing: std.mem.Allocator) !void {
            var arena = std.heap.ArenaAllocator.init(backing);
            defer arena.deinit();
            const a = arena.allocator();
            const table: catalog.Table = .{ .id = 1, .physical_name = "rows", .schema_version = 1, .columns = &.{.{ .name = "created_at", .path = "created_at", .type = .datetime, .temporal_kind = .timestamp_tz }} };
            const projection = try Projection.init(a, table, &.{"created_at"});
            const layout = try projection.pageLayout(a);
            try std.testing.expect(layout != null);
            for ([_][]const u8{ "{\"created_at\":1706704496123456000}", "{\"created_at\":null}" }) |bytes| {
                const value = try std.json.parseFromSliceLeaky(Json, a, bytes, .{ .parse_numbers = false });
                const row = try projection.adaptBorrowed(a, layout, .{ .id = "prepared", .version = 0, .value = value });
                const cell = try row.cell("created_at");
                // An existing native directory can still contain legacy JSON
                // timestamp cells. Its presence alone is not typed admission.
                const native_cells = try a.alloc(catalog.Row.Cell, 1);
                native_cells[0] = .{ .value = value.object.get("created_at").?, .sql_null = value.object.get("created_at").? == .null };
                const native = try projection.adaptBorrowed(a, layout, .{ .id = "native", .version = 1, .value = .null, .typed_cells = .{ .layout = layout.?, .values = native_cells, .presence = &.{true} } });
                const native_cell = try native.cell("created_at");
                if (!cell.sql_null) try std.testing.expectEqual(cell.temporal().?.timestamp_tz.micros, native_cell.temporal().?.timestamp_tz.micros);
                const typed = try @import("describe.zig").coerceDatumTyped(a, cell, .{ .kind = .datetime, .temporal_kind = .timestamp_tz });
                if (cell.sql_null) {
                    try std.testing.expect(typed.sql_null);
                } else {
                    const expected = try @import("temporal/value.zig").Timestamp.fromUnixNanoseconds(1706704496123456000);
                    try std.testing.expectEqual(expected.micros, typed.temporal().?.timestamp_tz.micros);
                }
            }
        }
    };
    try Check.run(std.testing.allocator);
    try std.testing.checkAllAllocationFailures(std.testing.allocator, Check.run, .{});
}

test "SQL document declared aliases share literal path projections assignments and native root requests" {
    const Scenario = struct {
        fn run(a: std.mem.Allocator) !void {
            const source =
                \\{"storage_mode":"document","default_type":"doc","document_schemas":{"doc":{"schema":{"type":"object","properties":{"metadata":{"type":"object","properties":{"plan":{"type":"keyword","x-antfly-column-name":"metadata_plan"},"a.b/c":{"type":"integer","x-antfly-column-name":"literal_number"}}},"metadata.plan":{"type":"integer"}},"additionalProperties":true}}}}
            ;
            const admitted = try @import("../schema/table_schema_impl.zig").parseCreateSchemaRequest(a, source);
            defer a.free(admitted);
            var validator = try @import("../schema/mod.zig").CompiledTableValidator.init(a, admitted);
            defer validator.deinit(a);
            const columns = try deriveColumns(a, validator.schema);
            defer {
                for (columns) |column| {
                    if (column.path.ptr != column.name.ptr) a.free(column.path);
                    a.free(column.name);
                    @import("document_path.zig").deinit(a, column.document_path);
                }
                a.free(columns);
            }
            const table: catalog.Table = .{ .id = 7, .physical_name = "docs", .storage_mode = .document, .schema_version = 1, .columns = columns };
            const selected = [_][]const u8{ "metadata_plan", "literal_number" };
            const fields = try (catalog.Scan{ .fields = &selected, .limit = 10 }).physicalFields(a, table);
            defer a.free(fields);
            try std.testing.expectEqual(@as(usize, 1), fields.len);
            try std.testing.expectEqualStrings("metadata", fields[0]);
            var projection = try Projection.init(a, table, &selected);
            defer projection.deinit(a);
            var input = try std.json.parseFromSlice(Json, a, "{\"metadata\":{\"plan\":\"pro\",\"a.b/c\":12},\"metadata.plan\":99}", .{});
            defer input.deinit();
            var arena = std.heap.ArenaAllocator.init(a);
            defer arena.deinit();
            const row = try projection.projectValue(arena.allocator(), "doc:a", 1, input.value);
            try std.testing.expectEqualStrings("pro", (try row.cell("metadata_plan")).value.string);
            try std.testing.expectEqual(@as(i64, 12), (try row.cell("literal_number")).value.integer);
            const layout = try projection.pageLayout(arena.allocator());
            const native = try projection.adaptBorrowed(arena.allocator(), layout, .{ .id = "doc:a", .version = 1, .value = input.value });
            try std.testing.expectEqualStrings("pro", (try native.cell("metadata_plan")).value.string);
            const search = try Projection.initSearch(a, table, &selected);
            defer search.deinit(a);
            const hit = try search.projectSearch(arena.allocator(), arena.allocator(), (try search.pageLayout(arena.allocator())).?, "doc:a", .{ .value = input.value }, .{});
            try std.testing.expectEqual(@as(i64, 12), (try hit.cell("literal_number")).value.integer);
            var copy = input.value.object;
            try (try table.column("metadata_plan")).assignStorageValue(arena.allocator(), &copy, .{ .string = "free" }, false);
            try std.testing.expectEqualStrings("pro", @import("document_path.zig").get(input.value, &.{ "metadata", "plan" }).?.string);
            try std.testing.expectEqualStrings("free", @import("document_path.zig").get(.{ .object = copy }, &.{ "metadata", "plan" }).?.string);
        }
    };
    try Scenario.run(std.testing.allocator);
    try @import("antfly_platform").allocator.checkAllAllocationFailures(std.testing.allocator, Scenario.run, .{});
}

test "SQL document alias declarations reject collisions reserved names and overlapping writes before admission" {
    const a = std.testing.allocator;
    const impl = @import("../schema/table_schema_impl.zig");
    for ([_][]const u8{
        \\{"storage_mode":"document","default_type":"doc","document_schemas":{"doc":{"schema":{"type":"object","properties":{"a":{"type":"keyword","x-antfly-column-name":"_id"}}}}}}
        ,
        \\{"storage_mode":"document","default_type":"doc","document_schemas":{"doc":{"schema":{"type":"object","properties":{"a":{"type":"keyword","x-antfly-column-name":"b"},"b":{"type":"keyword"}}}}}}
        ,
        \\{"storage_mode":"document","default_type":"doc","document_schemas":{"doc":{"schema":{"type":"object","x-antfly-column-name":"root","properties":{}}}}}
        ,
        \\{"storage_mode":"document","default_type":"doc","document_schemas":{"doc":{"schema":{"type":"object","properties":{"a":{"type":"array","items":{"type":"object","properties":{"field":{"type":"keyword","x-antfly-column-name":"unbound_alias"}}}}}}}}}
        ,
    }) |schema| try std.testing.expectError(error.InvalidSchemaUpdateRequest, impl.parseCreateSchemaRequest(a, schema));
    const table: catalog.Table = .{ .id = 7, .physical_name = "docs", .schema_version = 1, .storage_mode = .document, .columns = &.{
        .{ .name = "metadata", .path = "metadata", .type = .json },
        .{ .name = "plan", .path = "plan", .document_path = &.{ "metadata", "plan" }, .type = .string },
        .{ .name = "region", .path = "region", .document_path = &.{ "metadata", "region" }, .type = .string },
    } };
    try std.testing.expectError(error.UnsupportedSqlShape, table.validateDocumentWriteColumns(&.{ "metadata", "plan" }));
    try table.validateDocumentWriteColumns(&.{ "plan", "region" });
}

test "SQL document epoch projection preparation stays bounded as declared schema width grows" {
    const Counts = struct {
        backing: std.mem.Allocator,
        calls: usize = 0,
        bytes: usize = 0,
        fn allocator(self: *@This()) std.mem.Allocator {
            return .{ .ptr = self, .vtable = &.{ .alloc = allocate, .resize = std.mem.Allocator.noResize, .remap = std.mem.Allocator.noRemap, .free = release } };
        }
        fn allocate(raw: *anyopaque, bytes: usize, alignment: std.mem.Alignment, address: usize) ?[*]u8 {
            const self: *@This() = @ptrCast(@alignCast(raw));
            const result = self.backing.rawAlloc(bytes, alignment, address);
            if (result != null) {
                self.calls += 1;
                self.bytes += bytes;
            }
            return result;
        }
        fn release(raw: *anyopaque, memory: []u8, alignment: std.mem.Alignment, address: usize) void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.backing.rawFree(memory, alignment, address);
        }
    };
    const Measurement = struct { rebuilt_calls: usize, rebuilt_bytes: usize, cached_calls: usize, cached_bytes: usize };
    var measurements: [2]Measurement = undefined;
    for ([_]usize{ 64, 512 }, &measurements) |width, *measurement| {
        var setup = std.heap.ArenaAllocator.init(std.testing.allocator);
        defer setup.deinit();
        const owner = setup.allocator();
        const Property = struct { name: []const u8, field_type: ?[]const u8 = "keyword", format: ?[]const u8 = null, integer_only: bool = false, allows_null: bool = false };
        const properties = try owner.alloc(Property, width);
        for (properties, 0..) |*property, index| property.* = .{ .name = try std.fmt.allocPrint(owner, "field_{d:0>4}", .{index}) };
        const Document = struct { properties: []const Property, required_fields: []const []const u8 = &.{} };
        const documents = [_]Document{.{ .properties = properties }};
        const schema = .{ .document_schemas = &documents };
        const fields = [_][]const u8{properties[width - 1].name};
        const epoch = try Layout.create(std.testing.allocator, schema);
        defer epoch.destroy(std.testing.allocator);
        var rebuilt: Counts = .{ .backing = std.testing.allocator };
        var cached: Counts = .{ .backing = std.testing.allocator };
        for (0..8) |_| {
            const a = rebuilt.allocator();
            const columns = try deriveColumns(a, schema);
            defer freeColumns(a, columns);
            var projection = try Projection.init(a, .{ .id = 7, .physical_name = "docs", .storage_mode = .document, .schema_version = 1, .columns = columns }, &fields);
            defer projection.deinit(a);
            try std.testing.expectEqual(@as(usize, 1), projection.columns.len);
        }
        for (0..8) |_| {
            const a = cached.allocator();
            var projection = try Projection.init(a, .{ .id = 7, .physical_name = "docs", .storage_mode = .document, .schema_version = 1, .columns = epoch.columns, .column_index = &epoch.by_name }, &fields);
            defer projection.deinit(a);
            try std.testing.expectEqual(@as(usize, 1), projection.columns.len);
            try std.testing.expectEqualStrings(fields[0], projection.columns[0].name);
        }
        measurement.* = .{ .rebuilt_calls = rebuilt.calls, .rebuilt_bytes = rebuilt.bytes, .cached_calls = cached.calls, .cached_bytes = cached.bytes };
        std.debug.print("DOCUMENT_EPOCH_BIND columns={d} queries=8 rebuilt_allocs={d} rebuilt_bytes={d} cached_allocs={d} cached_bytes={d}\n", .{ width, rebuilt.calls, rebuilt.bytes, cached.calls, cached.bytes });
        try std.testing.expect(cached.calls < rebuilt.calls and cached.bytes < rebuilt.bytes);
    }
    try std.testing.expect(measurements[1].rebuilt_bytes > measurements[0].rebuilt_bytes * 4);
    try std.testing.expect(measurements[1].cached_bytes <= measurements[0].cached_bytes * 2 + 4096);
}

test "SQL document version availability survives scalar typed projection and owned row cloning" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const table: catalog.Table = .{ .id = 1, .physical_name = "docs", .schema_version = 1, .storage_mode = .document, .columns = &.{.{ .name = "title", .path = "title", .type = .string }} };
    var object: std.json.ObjectMap = .empty;
    try object.put(a, "title", .{ .string = "staged" });
    const input: catalog.Row = .{ .id = "a", .version = 0, .document_envelope = true, .document_version = 99, .document_version_state = .unassigned, .value = .{ .object = object } };
    for ([_]bool{ false, true }) |typed| {
        const projection = if (typed) try Projection.initPrepared(a, table, &.{"title"}) else try Projection.init(a, table, &.{"title"});
        const projected = try projection.adaptBorrowed(a, try projection.pageLayout(a), input);
        const owned = try projected.cloneOwned(a);
        try std.testing.expectEqualStrings("staged", (try owned.cell("title")).value.string);
        try std.testing.expectEqual(@as(u64, 0), owned.version);
        try std.testing.expect(owned.document_version_state == .unassigned);
        try std.testing.expectError(error.UnsupportedSqlExecution, owned.cell("_version"));
    }
    const committed_zero: catalog.Row = .{ .id = "legacy", .version = 0, .document_envelope = true, .value = .{ .object = .empty } };
    try std.testing.expectEqual(@as(i64, 0), (try committed_zero.cell("_version")).value.integer);
}
