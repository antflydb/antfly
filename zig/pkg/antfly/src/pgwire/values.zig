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
const Type = @import("backend.zig").Type;
const Column = @import("backend.zig").Column;
const Parameter = @import("backend.zig").Parameter;
const temporal = @import("antfly_local_sources").sql_temporal_value;
const temporal_text = @import("antfly_local_sources").sql_temporal_text;

test "UUIDv7 interval pgwire parameters retain OID binary identity and result descriptors" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const alloc = arena.allocator();
    try std.testing.expectEqual(@as(u32, 1186), try parameterOid(try parameterFromOid(1186)));
    const column: Column = .{ .name = "shift", .type = .datetime, .temporal_kind = .interval };
    try std.testing.expectEqual(@as(u32, 1186), try columnOid(column));
    try std.testing.expectEqual(@as(i16, 16), columnTypeSize(column));
    const binary = [_]u8{ 0, 0, 0, 2, 0x83, 0xba, 0xec, 0, 0, 0, 0, 2, 0, 0, 0, 1 };
    const input = try decodeNative(alloc, 1186, 1, &binary);
    try std.testing.expectEqual(@as(i32, 1), input.temporal().?.interval.months);
    try std.testing.expectEqual(@as(i32, 2), input.temporal().?.interval.days);
    var output: std.Io.Writer.Allocating = .init(alloc);
    defer output.deinit();
    try encodeColumnInto(alloc, &output.writer, column, 1, .{ .string = "1 mon 2 days 03:00:00" }, 16);
    try std.testing.expectEqualSlices(u8, &binary, output.written());
    var frame = try @import("antfly_local_sources").sql_parameter_frame.Frame.prepare(a, &.{try parameterFromOid(1186)}, &.{.{ .datum = input }}, .{});
    defer frame.deinit();
    try std.testing.expectEqual(@as(i32, 1), frame.values[0].temporal().?.interval.months);
}

pub fn parameterOid(descriptor: Parameter) !u32 {
    try @import("antfly_local_sources").sql_scalar.validateParameterType(descriptor);
    if (descriptor.domainView()) |view| return view.identity.?.oid;
    if (descriptor.enum_view) |view| {
        try view.record.identity.validate();
        return view.record.identity.oid;
    }
    if (descriptor.temporal_kind) |kind| return kind.oid();
    if (descriptor.kind == .array) return (descriptor.element_type orelse return error.UnsupportedParameterType).arrayOid();
    if (descriptor.element_type) |element| return element.oid();
    return if (descriptor.kind) |kind| switch (kind) {
        inline else => |tag| oid(@field(Type, @tagName(tag))),
    } else 0;
}

pub fn parameterKind(descriptor: Parameter) !Type {
    try @import("antfly_local_sources").sql_scalar.validateParameterType(descriptor);
    return if (descriptor.kind) |kind| switch (kind) {
        inline else => |tag| @field(Type, @tagName(tag)),
    } else .unknown;
}
pub fn parameterFromColumn(column: Column) !Parameter {
    if (column.domain_view) |view| return @import("antfly_local_sources").sql_scalar.domainType(view);
    if (column.enum_view) |view| {
        _ = try columnOid(column);
        return .{ .kind = .enumeration, .enum_view = view };
    }
    return parameterFromOid(try columnOid(column));
}
/// Named values decode against an already authorized immutable descriptor.
/// PostgreSQL enum text and binary payloads both contain the label bytes.
/// COPY's column contract outlives its batch, so enum atoms can borrow that
/// prepared directory instead of allocating a payload for every imported row.
pub fn decodeColumnNative(a: std.mem.Allocator, column: Column, format: u16, bytes: []const u8) !@import("antfly_local_sources").sql_scalar.Datum {
    if (column.enum_view) |view| {
        _ = try columnOid(column);
        if (format > 1) return error.UnsupportedParameterFormat;
        return .typedEnum(try view.input(bytes));
    }
    var physical = column;
    physical.domain_view = null;
    return decodeNative(a, try columnOid(physical), format, bytes);
}
pub fn decodeNativeDescriptor(a: std.mem.Allocator, descriptor: Parameter, format: u16, bytes: []const u8, parent: *@import("antfly_local_sources").sql_numeric_value.Context) !@import("antfly_local_sources").sql_scalar.Datum {
    if (descriptor.enum_view) |view| {
        try @import("antfly_local_sources").sql_scalar.validateParameterType(descriptor);
        if (format > 1) return error.UnsupportedParameterFormat;
        try parent.charge(bytes.len + 1);
        const atom = try view.input(bytes);
        try parent.charge(atom.order_key.len + atom.text.len + 1);
        return .typedEnum(try atom.clone(a));
    }
    return decodeNativeWithContext(a, try parameterOid(descriptor.baseType()), format, bytes, parent);
}

pub fn parameterFromOid(value: u32) !Parameter {
    switch (value) {
        1082 => return .{ .kind = .datetime, .temporal_kind = .date },
        1083 => return .{ .kind = .datetime, .temporal_kind = .time },
        1266 => return .{ .kind = .datetime, .temporal_kind = .time_tz },
        1114 => return .{ .kind = .datetime, .temporal_kind = .timestamp },
        1186 => return .{ .kind = .datetime, .temporal_kind = .interval },
        else => {},
    }
    const kind = try fromOid(value);
    const Element = @import("antfly_local_sources").sql_array_value.ElementType;
    const element: ?Element = switch (value) {
        16, 1000 => .boolean,
        21, 1005 => .int16,
        23, 1007 => .int32,
        20, 1016 => .int64,
        700, 1021 => .float32,
        701, 1022 => .float64,
        25, 1043, 1009 => .text,
        2950, 2951 => .uuid,
        3802, 3807 => .jsonb,
        1700, 1231 => .numeric,
        else => null,
    };
    return .{ .kind = switch (kind) {
        .unknown => null,
        inline else => |tag| @field(@import("antfly_local_sources").sql_ast.ColumnType, @tagName(tag)),
    }, .element_type = element };
}

pub fn oid(kind: Type) !u32 {
    return switch (kind) {
        .void => 2278,
        .bytea => 17,
        .boolean => 16,
        .integer => 20,
        .number => 701,
        .datetime => 1184,
        .json => 3802,
        .uuid => 2950,
        .string, .unknown => 25,
        .array, .enumeration => error.UnsupportedParameterType,
        .numrange => 3906,
        .daterange => 3912,
        .tsrange => 3908,
        .tstzrange => 3910,
    };
}

pub fn columnOid(column: Column) !u32 {
    // PostgreSQL RowDescription flattens domains to the physical base OID.
    // ParameterDescription retains the logical domain OID instead.
    if (column.domain_view) |view| try view.identity.?.validate();
    if (column.enum_view) |view| {
        if (column.type != .enumeration or column.element_type != null or column.temporal_kind != null or column.numeric_modifier != null) return error.InvalidResult;
        try view.record.identity.validate();
        return view.record.identity.oid;
    }
    if (column.temporal_kind) |kind| {
        if (column.type != .datetime or column.element_type != null) return error.InvalidResult;
        return kind.oid();
    }
    if (column.type == .array) return (column.element_type orelse return error.InvalidResult).arrayOid();
    if (column.element_type) |element| {
        try @import("antfly_local_sources").sql_scalar.validateParameterType(.{ .kind = switch (column.type) {
            .unknown => null,
            inline else => |tag| @field(@import("antfly_local_sources").sql_ast.ColumnType, @tagName(tag)),
        }, .element_type = element });
        return element.oid();
    }
    return oid(column.type);
}

pub fn columnModifier(column: Column) !i32 {
    const modifier = column.numeric_modifier orelse return -1;
    if ((column.type != .number and column.type != .array) or column.element_type != .numeric) return error.InvalidResult;
    return modifier.postgres() catch return error.InvalidResult;
}

pub fn columnTypeSize(column: Column) i16 {
    if (column.temporal_kind) |kind| return @intCast(kind.binarySize());
    if (column.type == .array) return -1;
    if (column.element_type) |element| return switch (element) {
        .int16 => 2,
        .int32, .float32 => 4,
        .int64, .float64 => 8,
        .boolean => 1,
        .uuid => 16,
        .text, .jsonb, .numeric => -1,
    };
    return typeSize(column.type);
}

fn encodeTypedScalar(writer: *std.Io.Writer, element: @import("antfly_local_sources").sql_array_value.ElementType, format: u16, value: std.json.Value) !void {
    switch (element) {
        .int16 => {
            const number = std.math.cast(i16, try integer(value)) orelse return error.InvalidResult;
            if (format == 0) try writer.print("{d}", .{number}) else try writer.writeInt(i16, number, .big);
        },
        .int32 => {
            const number = std.math.cast(i32, try integer(value)) orelse return error.InvalidResult;
            if (format == 0) try writer.print("{d}", .{number}) else try writer.writeInt(i32, number, .big);
        },
        .float64 => {
            const number: f64 = switch (value) {
                .float => |n| n,
                .integer => |n| @floatFromInt(n),
                .number_string, .string => |n| std.fmt.parseFloat(f64, n) catch return error.InvalidResult,
                else => return error.InvalidResult,
            };
            if (format == 0) {
                if (std.math.isNan(number)) try writer.writeAll("NaN") else if (std.math.isInf(number)) try writer.writeAll(if (number < 0) "-Infinity" else "Infinity") else try writer.print("{d}", .{number});
            } else try writer.writeInt(u64, @bitCast(number), .big);
        },
        .float32 => {
            const number: f64 = switch (value) {
                .float => |n| n,
                .integer => |n| @floatFromInt(n),
                .number_string, .string => |n| std.fmt.parseFloat(f64, n) catch return error.InvalidResult,
                else => return error.InvalidResult,
            };
            const narrowed: f32 = @floatCast(number);
            if (std.math.isFinite(number) and (!std.math.isFinite(narrowed) or (number != 0 and narrowed == 0))) return error.InvalidResult;
            if (format == 0) {
                if (std.math.isNan(narrowed)) try writer.writeAll("NaN") else if (std.math.isInf(narrowed)) try writer.writeAll(if (narrowed < 0) "-Infinity" else "Infinity") else try writer.print("{d}", .{narrowed});
            } else try writer.writeInt(u32, @bitCast(narrowed), .big);
        },
        else => unreachable,
    }
}

/// Array payloads are validated against the bound descriptor, never inferred
/// from JSON shape. Only two flat buffers are retained transiently; text and
/// JSONB payloads borrow the live result owner and stream directly to pgwire.
// A zero-buffer forwarding writer bounds output before the destination grows.
// Encoding runs once, including JSON; no full-cell sizing traversal is needed.
const WorkContext = @import("antfly_local_sources").sql_numeric_value.Context;

const BoundedWriter = struct {
    writer: std.Io.Writer = .{ .vtable = &.{ .drain = drain }, .buffer = &.{}, .end = 0 },
    destination: *std.Io.Writer,
    remaining: usize,
    exceeded: bool = false,
    fn drain(w: *std.Io.Writer, data: []const []const u8, splat: usize) std.Io.Writer.Error!usize {
        const self: *@This() = @alignCast(@fieldParentPtr("writer", w));
        var count = std.math.mul(usize, data[data.len - 1].len, splat) catch return self.reject();
        for (data[0 .. data.len - 1]) |part| count = std.math.add(usize, count, part.len) catch return self.reject();
        if (count > self.remaining) return self.reject();
        const written = try self.destination.writeSplat(data, splat);
        self.remaining -= written;
        return written;
    }
    fn reject(self: *@This()) std.Io.Writer.Error {
        self.exceeded = true;
        return error.WriteFailed;
    }
};

pub fn encodeColumnInto(a: std.mem.Allocator, writer: *std.Io.Writer, column: Column, format: u16, value: std.json.Value, wire_bytes: usize) !void {
    return encodeColumnWithContext(a, writer, column, format, value, wire_bytes, null);
}

pub fn encodeColumnWithContext(a: std.mem.Allocator, writer: *std.Io.Writer, column: Column, format: u16, value: std.json.Value, wire_bytes: usize, parent: ?*WorkContext) !void {
    if (column.type == .enumeration) {
        if (format > 1 or value != .string) return error.InvalidResult;
        const view = column.enum_view orelse return error.InvalidResult;
        const atom = try view.input(value.string);
        if (atom.text.len > wire_bytes) return error.ProgramLimitExceeded;
        return writer.writeAll(atom.text);
    }
    if (@import("antfly_local_sources").sql_range_value.kindFromType(column.type)) |kind| {
        if (value != .string) return error.InvalidResult;
        var arena = std.heap.ArenaAllocator.init(a);
        defer arena.deinit();
        var context: @import("antfly_local_sources").sql_range_value.Context = .{ .alloc = arena.allocator(), .parent = parent, .max_output_bytes = wire_bytes };
        return encodeRangeInto(a, writer, try @import("antfly_local_sources").sql_range_value.parseLeaky(&context, kind, value.string), format, wire_bytes, parent);
    }
    var bounded: BoundedWriter = .{ .destination = writer, .remaining = wire_bytes };
    encodeColumnUnchecked(a, &bounded.writer, column, format, value, wire_bytes, parent) catch |err| return if (bounded.exceeded) error.ProgramLimitExceeded else err;
}

/// Native pages retain typed arrays and numerics through the wire boundary.
fn writeBytea(writer: *std.Io.Writer, format: u16, bytes: []const u8, limit: usize) !void {
    if (format > 1) return error.UnsupportedResultFormat;
    if (format == 1) {
        if (bytes.len > limit) return error.ProgramLimitExceeded;
        return writer.writeAll(bytes);
    }
    return @import("antfly_local_sources").sql_scalar.Bytea.writeHex(writer, bytes, limit) catch |err| switch (err) {
        error.SqlProgramLimitExceeded => error.ProgramLimitExceeded,
        else => err,
    };
}

pub fn encodeCellInto(a: std.mem.Allocator, writer: *std.Io.Writer, column: Column, format: u16, cell: @import("backend.zig").Cell, wire_bytes: usize) !void {
    return encodeCellWithContext(a, writer, column, format, cell, wire_bytes, null);
}

pub fn encodeCellWithContext(a: std.mem.Allocator, writer: *std.Io.Writer, column: Column, format: u16, cell: @import("backend.zig").Cell, wire_bytes: usize, parent: ?*WorkContext) !void {
    if (cell.bytea) |bytes| {
        if (format > 1 or column.type != .bytea or cell.sql_null or cell.value != .null or cell.array != null or cell.numeric != null or cell.range != null or cell.enumeration != null or cell.json_bytes != null or cell.frozen_json != null) return error.InvalidResult;
        return writeBytea(writer, format, bytes, wire_bytes);
    }
    if (cell.enumeration) |atom| {
        if (format > 1 or column.type != .enumeration or cell.sql_null or cell.value != .null or cell.array != null or cell.numeric != null or cell.range != null or cell.json_bytes != null or cell.frozen_json != null) return error.InvalidResult;
        const view = column.enum_view orelse return error.InvalidResult;
        const label = try view.output(atom);
        if (label.len > wire_bytes) return error.ProgramLimitExceeded;
        return writer.writeAll(label);
    }
    if (cell.range) |range| {
        if (cell.sql_null or cell.value != .null or cell.array != null or cell.numeric != null or cell.json_bytes != null or cell.frozen_json != null) return error.InvalidResult;
        if (@import("antfly_local_sources").sql_range_value.kindFromType(column.type) != range.kind) return error.InvalidResult;
        return encodeRangeInto(a, writer, range.*, format, wire_bytes, parent);
    }
    if (cell.sql_null or format > 1) return error.InvalidResult;
    if (cell.frozen_json) |frozen| {
        if (column.type != .json or cell.value != .null or cell.array != null or cell.numeric != null or cell.json_bytes != null) return error.InvalidResult;
        var bounded: BoundedWriter = .{ .destination = writer, .remaining = wire_bytes };
        if (format == 1) bounded.writer.writeByte(1) catch |err| return if (bounded.exceeded) error.ProgramLimitExceeded else err;
        var work: @import("antfly_local_sources").sql_array_value.Budget = .{ .shared = parent };
        @import("antfly_local_sources").sql_spill.writeFrozenJsonb(a, &bounded.writer, frozen, wire_bytes, &work) catch |err| return if (bounded.exceeded or err == error.SqlProgramLimitExceeded) error.ProgramLimitExceeded else err;
        return;
    }
    if (cell.json_bytes) |json| {
        if (column.type != .json or cell.value != .null or cell.array != null or cell.numeric != null) return error.InvalidResult;
        const prefix: usize = @intFromBool(format == 1);
        if (prefix > wire_bytes or json.len > 16 * 1024 * 1024) return error.ProgramLimitExceeded;
        // Encoded page JSON is an API representation, not proof of PostgreSQL
        // JSONB key/numeric canonicality. This fallback normalizes once; native
        // frozen tokens above retain the direct, bounded streaming path.
        var arena = std.heap.ArenaAllocator.init(a);
        defer arena.deinit();
        var work: @import("antfly_local_sources").sql_array_value.Budget = .{ .shared = parent };
        const value = try @import("antfly_local_sources").sql_array_text.decodeElementLeaky(arena.allocator(), .jsonb, json, &work);
        const canonical = @import("antfly_local_sources").sql_jsonb_text.format(arena.allocator(), value.value, wire_bytes - prefix, &work) catch |err| return if (err == error.SqlProgramLimitExceeded) error.ProgramLimitExceeded else err;
        if (format == 1) try writer.writeByte(1);
        try writer.writeAll(canonical);
        return;
    }
    if (cell.array == null and cell.numeric == null) return encodeColumnWithContext(a, writer, column, format, cell.value, wire_bytes, parent);
    _ = try columnOid(column);
    if (cell.value != .null or (cell.array != null and cell.numeric != null)) return error.InvalidResult;
    const sources = @import("antfly_local_sources");
    var bounded: BoundedWriter = .{ .destination = writer, .remaining = wire_bytes };
    if (cell.array) |array| {
        if (column.type != .array or column.element_type != array.element_type) return error.InvalidResult;
        if (format == 0) sources.sql_array_text.encode(a, array.*, &bounded.writer, .{ .wire_bytes = wire_bytes, .context = parent }) catch |err| return if (bounded.exceeded) error.ProgramLimitExceeded else err else sources.sql_array_binary.encode(a, array.*, &bounded.writer, .{ .wire_bytes = wire_bytes, .context = parent }) catch |err| return if (bounded.exceeded) error.ProgramLimitExceeded else err;
    } else if (cell.numeric) |number| {
        if (column.type != .number or column.element_type != .numeric) return error.InvalidResult;
        var context: sources.sql_numeric_value.Context = .{ .parent = parent, .alloc = a, .max_output_bytes = wire_bytes };
        if (format == 0) sources.sql_numeric_value.write(&context, number.*, &bounded.writer) catch |err| return if (bounded.exceeded) error.ProgramLimitExceeded else err else sources.sql_numeric_binary.encode(&context, number.*, &bounded.writer) catch |err| return if (bounded.exceeded) error.ProgramLimitExceeded else err;
    }
}

/// Render an already decoded historical SQL tuple for pgoutput. The caller
/// supplies the descriptors from the retained schema and owns the arena.
pub fn encodeReplicationTuple(
    a: std.mem.Allocator,
    columns: []const Column,
    cells: []const @import("backend.zig").Cell,
    format: u16,
    byte_limit: usize,
) ![]const @import("pgoutput.zig").Cell {
    const output = @import("pgoutput.zig");
    if (format > 1 or columns.len != cells.len or columns.len > std.math.maxInt(u16)) return error.InvalidResult;
    if (byte_limit > output.max_message_bytes or byte_limit < 2) return error.ProgramLimitExceeded;
    const tuple = try a.alloc(output.Cell, columns.len);
    var initialized: usize = 0;
    errdefer {
        for (tuple[0..initialized]) |cell| switch (cell) {
            .text, .binary => |bytes| a.free(bytes),
            else => {},
        };
        a.free(tuple);
    }
    var remaining = byte_limit - 2; // column count
    for (columns, cells, tuple) |column, cell, *value| {
        _ = try columnOid(column);
        if (remaining == 0) return error.ProgramLimitExceeded;
        remaining -= 1; // tuple cell tag
        if (cell.sql_null) {
            value.* = .null;
        } else {
            if (remaining < 4) return error.ProgramLimitExceeded;
            remaining -= 4; // length
            var bytes: std.Io.Writer.Allocating = .init(a);
            defer bytes.deinit();
            try encodeCellInto(a, &bytes.writer, column, format, cell, remaining);
            if (format == 0 and std.mem.indexOfScalar(u8, bytes.written(), 0) != null) return error.InvalidResult;
            remaining -= bytes.written().len;
            const owned = try bytes.toOwnedSlice();
            value.* = if (format == 0) .{ .text = owned } else .{ .binary = owned };
        }
        initialized += 1;
    }
    return tuple;
}

const history_sources = @import("antfly_local_sources");
const HistoryRow = history_sources.storage_db_algebraic_relational_row_codec;
const HistorySchema = history_sources.storage_schema;

/// Derive wire types from the retained schema rather than the current table
/// or the values in the row. Unsupported physical types fail closed.
pub fn historicalColumn(column: HistorySchema.RelationalColumn) !Column {
    const kind: Type = switch (column.column_type) {
        .string => if (column.sql_element_type == .uuid) .uuid else .string,
        .blob => .bytea,
        .boolean => .boolean,
        .datetime => .datetime,
        .integer => .integer,
        .number, .numeric => .number,
        .json => .json,
        .sql_array => .array,
        else => return error.ChangefeedCapabilityUnsupported,
    };
    const descriptor: Column = .{
        .name = column.name,
        .type = kind,
        .element_type = column.sql_element_type,
        .numeric_modifier = column.numeric_modifier,
    };
    _ = try columnOid(descriptor);
    _ = try columnModifier(descriptor);
    if (column.column_type == .numeric and descriptor.element_type != .numeric) return error.InvalidResult;
    return descriptor;
}

fn historicalCells(a: std.mem.Allocator, schema: HistorySchema.TableSchema, layout: *const HistoryRow.PhysicalLayout, image: []const u8, cells: []@import("backend.zig").Cell, copy_json: bool) !void {
    const row = try HistoryRow.ordinalRowView(image, schema, layout);
    for (schema.relational_columns, cells, 0..) |column, *cell, ordinal| {
        const stored = try row.findCell(ordinal) orelse {
            cell.* = .{ .sql_null = true };
            continue;
        };
        if (stored.is_null) {
            cell.* = .{ .sql_null = true };
        } else if (column.column_type == .blob) {
            cell.* = .{ .sql_null = false, .bytea = try history_sources.sql_scalar.Bytea.fromStorageAlloc(a, stored.value.bytes_val, @import("pgoutput.zig").max_message_bytes) };
        } else if (column.column_type == .json) {
            const bytes = stored.value.bytes_val;
            cell.* = .{ .sql_null = false, .json_bytes = if (copy_json) try a.dupe(u8, bytes) else bytes };
        } else {
            cell.* = .{ .sql_null = false, .value = try row.materializeCellAlloc(a, stored) };
        }
    }
}

/// Decode a retained row image against the schema bound to that image. The
/// returned cells own their bytes and may outlive the image and scratch arena.
pub fn encodeHistoricalRow(
    alloc: std.mem.Allocator,
    schema: HistorySchema.TableSchema,
    layout: *const HistoryRow.PhysicalLayout,
    image: []const u8,
    format: u16,
    byte_limit: usize,
) ![]const @import("pgoutput.zig").Cell {
    if (schema.relational_columns.len == 0 or schema.relational_columns.len > std.math.maxInt(u16)) return error.ChangefeedCapabilityUnsupported;
    var scratch = std.heap.ArenaAllocator.init(alloc);
    defer scratch.deinit();
    const a = scratch.allocator();
    const columns = try a.alloc(Column, schema.relational_columns.len);
    for (schema.relational_columns, columns) |column, *descriptor| descriptor.* = try historicalColumn(column);
    const cells = try a.alloc(@import("backend.zig").Cell, columns.len);
    try historicalCells(a, schema, layout, image, cells, false);
    return encodeReplicationTuple(alloc, columns, cells, format, byte_limit);
}

pub const HistoricalSnapshot = struct {
    arena: std.heap.ArenaAllocator,
    columns: []const Column,
    rows: []const []const @import("backend.zig").Cell,
    next_row: u32,
    done: bool,
    schema_version: u32,

    pub fn deinit(self: *HistoricalSnapshot) void {
        self.arena.deinit();
        self.* = undefined;
    }

    pub fn decode(alloc: std.mem.Allocator, page: history_sources.api_local_table_writes.table_write_source.history_page.BootstrapPage) !HistoricalSnapshot {
        var arena = std.heap.ArenaAllocator.init(alloc);
        errdefer arena.deinit();
        const a = arena.allocator();
        const schema = try HistorySchema.deserializeSchema(a, page.schema);
        const width = schema.relational_columns.len;
        if (schema.storage_mode != .relational or schema.external_base_source != null or width == 0 or width > 1024) return error.ChangefeedCapabilityUnsupported;
        // Bound sparse-row amplification independently of raw transport bytes.
        if (page.rows.len > 65536 / width) return error.HistoryTooLarge;
        const columns = try a.alloc(Column, width);
        for (schema.relational_columns, columns) |column, *descriptor| descriptor.* = try historicalColumn(column);
        var layout = try HistoryRow.PhysicalLayout.init(a, schema);
        defer layout.deinit();
        const rows = try a.alloc([]const @import("backend.zig").Cell, page.rows.len);
        for (page.rows, rows) |raw, *row| {
            if (!history_sources.storage_internal_keys.isRelationalRowKey(raw.key)) return error.ChangefeedCapabilityUnsupported;
            const cells = try a.alloc(@import("backend.zig").Cell, width);
            try historicalCells(a, schema, &layout, raw.value, cells, true);
            row.* = cells;
        }
        return .{ .arena = arena, .columns = columns, .rows = rows, .next_row = page.next_row, .done = page.done, .schema_version = schema.version };
    }
};

/// Adapt a pinned physical page to the SQL catalog scan contract. The
/// executor keeps evaluating predicates and projecting columns above the scan.
pub fn historicalCatalogPage(alloc: std.mem.Allocator, page: history_sources.api_local_table_writes.table_write_source.history_page.BootstrapPage, table: history_sources.sql_catalog.Table) !history_sources.sql_catalog.Page {
    if (table.storage_mode != .relational or table.graph != null or table.external_base_source != null)
        return error.ChangefeedCapabilityUnsupported;
    var decoded = try HistoricalSnapshot.decode(alloc, page);
    errdefer decoded.deinit();
    if (table.schema_version != decoded.schema_version) return error.ChangefeedResynchronizationRequired;
    const a = decoded.arena.allocator();
    const rows = try a.alloc(history_sources.sql_catalog.Row, page.rows.len);
    for (page.rows, decoded.rows, rows) |physical, cells, *out| {
        const id = (try history_sources.storage_internal_keys.decodeStoredDocumentRowKeyAlloc(a, physical.key)) orelse return error.HistoryCorrupt;
        var object: std.json.ObjectMap = .{};
        const sql_nulls = try a.alloc(bool, cells.len);
        for (decoded.columns, cells, sql_nulls) |column, cell, *sql_null| {
            const value: std.json.Value = if (cell.bytea) |bytes| blob: {
                const encoder = std.base64.standard.Encoder;
                break :blob .{ .string = encoder.encode(try a.alloc(u8, encoder.calcSize(bytes.len)), bytes) };
            } else if (cell.json_bytes) |raw|
                try std.json.parseFromSliceLeaky(std.json.Value, a, raw, .{ .allocate = .alloc_always, .parse_numbers = false })
            else
                cell.value;
            try object.put(a, column.name, value);
            sql_null.* = cell.sql_null;
        }
        out.* = .{ .id = id, .version = 0, .value = .{ .object = object }, .sql_nulls = sql_nulls };
    }
    const after = if (decoded.done) null else try std.fmt.allocPrint(a, "{d}", .{decoded.next_row});
    return .{ .rows = rows, .after = after, .owned_arena = decoded.arena };
}

/// A relation mapping frozen by the publication at the retained schema cut.
/// Key ordinals are in relation order and refer to historical columns.
pub const HistoricalRelation = struct {
    oid: u32,
    namespace: []const u8,
    name: []const u8,
    identity: @import("pgoutput.zig").Identity,
    key_ordinals: []const u16 = &.{},

    fn validate(self: HistoricalRelation, width: usize) !void {
        if (self.oid == 0 or width == 0 or width > std.math.maxInt(u16)) return error.InvalidResult;
        if (self.identity == .nothing or self.identity == .index) return error.ChangefeedCapabilityUnsupported;
        if (self.identity == .default and self.key_ordinals.len == 0) return error.ChangefeedCapabilityUnsupported;
        for (self.key_ordinals, 0..) |ordinal, index| {
            if (ordinal >= width or (index > 0 and ordinal <= self.key_ordinals[index - 1])) return error.InvalidResult;
        }
    }

    pub fn encodeRelation(self: HistoricalRelation, alloc: std.mem.Allocator, schema: HistorySchema.TableSchema, limit: usize) ![]u8 {
        const output = @import("pgoutput.zig");
        try self.validate(schema.relational_columns.len);
        const columns = try alloc.alloc(output.Column, schema.relational_columns.len);
        defer alloc.free(columns);
        var key_index: usize = 0;
        for (schema.relational_columns, columns, 0..) |historical, *column, ordinal| {
            const descriptor = try historicalColumn(historical);
            const key = self.identity == .full or (key_index < self.key_ordinals.len and self.key_ordinals[key_index] == ordinal);
            if (key and self.identity != .full) key_index += 1;
            column.* = .{
                .key = key,
                .name = descriptor.name,
                .type_oid = try columnOid(descriptor),
                .type_modifier = try columnModifier(descriptor),
            };
        }
        return output.encode(alloc, .{ .relation = .{ .oid = self.oid, .namespace = self.namespace, .name = self.name, .identity = self.identity, .columns = columns } }, limit);
    }

    /// Both images must be qualified against this same historical layout.
    /// A schema transition requires separate qualification by the publisher.
    pub fn encodeChange(
        self: HistoricalRelation,
        alloc: std.mem.Allocator,
        schema: HistorySchema.TableSchema,
        layout: *const HistoryRow.PhysicalLayout,
        before: ?[]const u8,
        after: ?[]const u8,
        format: u16,
        limit: usize,
    ) ![]u8 {
        const output = @import("pgoutput.zig");
        try self.validate(schema.relational_columns.len);
        if (before == null and after == null) return error.InvalidResult;
        var arena = std.heap.ArenaAllocator.init(alloc);
        defer arena.deinit();
        const scratch = arena.allocator();
        const new = if (after) |image| try encodeHistoricalRow(scratch, schema, layout, image, format, limit) else null;
        const prior = if (before) |image| try encodeHistoricalRow(scratch, schema, layout, image, format, limit) else null;
        if (self.identity == .default) for (self.key_ordinals) |ordinal| {
            if (new) |cells| if (cells[ordinal] == .null) return error.InvalidResult;
            if (prior) |cells| if (cells[ordinal] == .null) return error.InvalidResult;
        };
        const old: ?output.Old = if (prior) |cells| old: {
            if (self.identity == .full) break :old .{ .full = cells };
            const keys = try scratch.alloc(output.Cell, cells.len);
            @memset(keys, .null);
            var changed = new == null;
            for (self.key_ordinals) |ordinal| {
                keys[ordinal] = cells[ordinal];
                if (new) |current| {
                    const old_bytes = if (format == 0) cells[ordinal].text else cells[ordinal].binary;
                    const new_bytes = if (format == 0) current[ordinal].text else current[ordinal].binary;
                    changed = changed or !std.mem.eql(u8, old_bytes, new_bytes);
                }
            }
            break :old if (changed) .{ .key = keys } else null;
        } else null;
        if (new) |cells| {
            if (prior == null) return output.encode(alloc, .{ .insert = .{ .relation = self.oid, .values = cells } }, limit);
            return output.encode(alloc, .{ .update = .{ .relation = self.oid, .old = old, .values = cells } }, limit);
        }
        return output.encode(alloc, .{ .delete = .{ .relation = self.oid, .old = old.? } }, limit);
    }
};

test "pgwire retained ordinal row preserves historical column types and null identity" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const schema: HistorySchema.TableSchema = .{
        .version = 9,
        .storage_mode = .relational,
        .relational_columns = &.{
            .{ .name = "id", .path = "id", .column_type = .integer, .sql_element_type = .int32 },
            .{ .name = "j", .path = "j", .column_type = .json, .is_json = true, .json_kind = .any, .sql_element_type = .jsonb },
            .{ .name = "missing", .path = "missing", .column_type = .string, .allows_null = true },
        },
    };
    const image = try HistoryRow.serializeOrdinal(a, schema.version, schema.relational_columns, &.{
        .{ .ordinal = 0, .path = "id", .value_type = .i64_val, .value = .{ .i64_val = 17 } },
        .{ .ordinal = 1, .path = "j", .value_type = .bytes_val, .is_json = true, .value = .{ .bytes_val = "null" } },
    }, @splat(0));
    var layout = try HistoryRow.PhysicalLayout.init(a, schema);
    defer layout.deinit();
    const tuple = try encodeHistoricalRow(a, schema, &layout, image, 1, 128);
    try std.testing.expectEqualSlices(u8, &.{ 0, 0, 0, 17 }, tuple[0].binary);
    try std.testing.expectEqualSlices(u8, "\x01null", tuple[1].binary);
    try std.testing.expect(tuple[2] == .null);
    var page: history_sources.api_local_table_writes.table_write_source.history_page.BootstrapPage = .{
        .arena = .init(a),
        .schema = "",
        .rows = &.{},
        .next_row = 8,
        .done = true,
    };
    const pinned = page.arena.allocator();
    page.schema = try HistorySchema.serializeSchema(pinned, schema);
    page.rows = &.{.{ .key = try history_sources.storage_internal_keys.relationalRowKeyAlloc(pinned, "id=17"), .value = try pinned.dupe(u8, image) }};
    const table: history_sources.sql_catalog.Table = .{ .id = 7, .physical_name = "docs", .schema_version = schema.version, .columns = &.{} };
    page.done = false;
    const catalog_page = try historicalCatalogPage(std.testing.allocator, page, table);
    defer catalog_page.deinit();
    page.done = true;
    var snapshot = try HistoricalSnapshot.decode(std.testing.allocator, page);
    defer snapshot.deinit();
    @memset(@constCast(page.rows[0].value), 0);
    page.deinit();
    try std.testing.expectEqual(@as(u32, 8), snapshot.next_row);
    try std.testing.expect(snapshot.done);
    try std.testing.expectEqualStrings("j", snapshot.columns[1].name);
    try std.testing.expectEqual(@as(i64, 17), try integer(snapshot.rows[0][0].value));
    try std.testing.expect(!snapshot.rows[0][1].sql_null);
    try std.testing.expectEqualStrings("null", snapshot.rows[0][1].json_bytes.?);
    try std.testing.expect(snapshot.rows[0][2].sql_null);
    try std.testing.expectEqualStrings("8", catalog_page.after.?);
    try std.testing.expectEqualStrings("id=17", catalog_page.rows[0].id);
    try std.testing.expectEqual(@as(i64, 17), try integer(catalog_page.rows[0].value.object.get("id").?));
    try std.testing.expectEqualSlices(bool, &.{ false, false, true }, catalog_page.rows[0].sql_nulls.?);

    try std.testing.expectEqual(@as(u32, 23), try columnOid(try historicalColumn(schema.relational_columns[0])));
    const relation: HistoricalRelation = .{ .oid = 42, .namespace = "public", .name = "docs", .identity = .default, .key_ordinals = &.{0} };
    const metadata = try relation.encodeRelation(a, schema, 128);
    try std.testing.expectEqual(@as(u8, 'R'), metadata[0]);
    const inserted = try relation.encodeChange(a, schema, &layout, null, image, 0, 128);
    try std.testing.expectEqualStrings("IN", &.{ inserted[0], inserted[5] });
    const updated = try relation.encodeChange(a, schema, &layout, image, image, 0, 128);
    try std.testing.expectEqualStrings("UN", &.{ updated[0], updated[5] });
    const replacement = try HistoryRow.serializeOrdinal(a, schema.version, schema.relational_columns, &.{
        .{ .ordinal = 0, .path = "id", .value_type = .i64_val, .value = .{ .i64_val = 18 } },
    }, @splat(0));
    const moved = try relation.encodeChange(a, schema, &layout, image, replacement, 0, 128);
    try std.testing.expectEqualStrings("UK", &.{ moved[0], moved[5] });
    try std.testing.expectEqualStrings("17", moved[13..15]);
    var full = relation;
    full.identity = .full;
    const full_delete = try full.encodeChange(a, schema, &layout, image, null, 0, 128);
    try std.testing.expectEqualStrings("DO", &.{ full_delete[0], full_delete[5] });
    const deleted = try relation.encodeChange(a, schema, &layout, image, null, 0, 128);
    try std.testing.expectEqualStrings("DK", &.{ deleted[0], deleted[5] });
    try std.testing.expectEqualSlices(u8, &.{ 't', 0, 0, 0, 2, '1', '7', 'n', 'n' }, deleted[8..]);
}

test "pgwire retained ordinal numeric encodes an exact replication value" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const schema: HistorySchema.TableSchema = .{
        .version = 1,
        .storage_mode = .relational,
        .requires_public_schema = true,
        .requires_numeric_modifiers = true,
        .relational_columns = &.{.{
            .name = "amount",
            .path = "amount",
            .column_type = .numeric,
            .sql_element_type = .numeric,
            .numeric_modifier = .{ .precision = 38, .scale = 8 },
        }},
    };
    const exact = "12345678901234567890.12345678";
    const numeric = try history_sources.sql_numeric_storage.encodeJsonAlloc(a, .{ .number_string = exact });
    const image = try HistoryRow.serializeOrdinal(a, schema.version, schema.relational_columns, &.{.{
        .ordinal = 0,
        .path = "amount",
        .value_type = .bytes_val,
        .is_numeric = true,
        .value = .{ .bytes_val = numeric },
    }}, @splat(0));
    var layout = try HistoryRow.PhysicalLayout.init(a, schema);
    defer layout.deinit();
    const text = try encodeHistoricalRow(a, schema, &layout, image, 0, 128);
    try std.testing.expectEqualStrings(exact, text[0].text);
    const binary = try encodeHistoricalRow(a, schema, &layout, image, 1, 128);
    var context: history_sources.sql_numeric_value.Context = .{ .alloc = a };
    var decoded = try history_sources.sql_numeric_binary.decode(&context, binary[0].binary, .{});
    defer decoded.deinit();
    try std.testing.expectEqualStrings(exact, try history_sources.sql_numeric_value.format(&context, decoded.value));
}

test "pgwire replication tuples preserve exact numeric and distinguish JSON null from SQL NULL" {
    const backend = @import("backend.zig");
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const columns: []const Column = &.{
        .{ .name = "n", .type = .number, .element_type = .numeric },
        .{ .name = "j", .type = .json },
        .{ .name = "missing", .type = .json },
    };
    const number = "123456789012345678901234567890.12345678";
    const cells: []const backend.Cell = &.{
        .{ .sql_null = false, .value = .{ .string = number } },
        .{ .sql_null = false, .json_bytes = "null" },
        .{ .sql_null = true },
    };
    const tuple = try encodeReplicationTuple(a, columns, cells, 0, 128);
    try std.testing.expectEqualStrings(number, tuple[0].text);
    try std.testing.expectEqualStrings("null", tuple[1].text);
    try std.testing.expect(tuple[2] == .null);
    const binary = try encodeReplicationTuple(a, columns, cells, 1, 128);
    try std.testing.expectEqualSlices(u8, "\x01null", binary[1].binary);
    try std.testing.expect(binary[0] == .binary and binary[2] == .null);
    try std.testing.expectError(error.ProgramLimitExceeded, encodeReplicationTuple(std.testing.allocator, columns, cells, 0, 48));
}

fn encodeColumnUnchecked(a: std.mem.Allocator, writer: *std.Io.Writer, column: Column, format: u16, value: std.json.Value, wire_bytes: usize, parent: ?*WorkContext) !void {
    if (format > 1) return error.UnsupportedResultFormat;
    _ = try columnOid(column);
    if (column.temporal_kind) |kind| {
        if (value != .string) return error.InvalidResult;
        const parsed = try temporal_text.parseCanonical(kind, value.string);
        if (format == 0) {
            var text: [temporal_text.output_capacity]u8 = undefined;
            return writer.writeAll(try temporal_text.format(parsed, &text));
        }
        var binary: [16]u8 = undefined;
        return writer.writeAll(try temporal.encode(parsed, &binary));
    }
    if (column.type == .number and column.element_type == .numeric) {
        const text = switch (value) {
            .number_string, .string => |text| text,
            else => return error.InvalidResult,
        };
        const sources = @import("antfly_local_sources");
        var context: sources.sql_numeric_value.Context = .{ .alloc = a, .parent = parent, .max_output_bytes = wire_bytes };
        var number = try sources.sql_numeric_value.parse(&context, text);
        defer number.deinit();
        if (format == 0) return sources.sql_numeric_value.write(&context, number.value, writer);
        return sources.sql_numeric_binary.encode(&context, number.value, writer);
    }
    if (column.type != .array) {
        if (column.element_type) |element| switch (element) {
            .int16, .int32, .float32, .float64 => {
                return encodeTypedScalar(writer, element, format, value);
            },
            else => {},
        };
        return encodeValueWithContext(a, writer, column.type, format, value, parent);
    }
    const sources = @import("antfly_local_sources");
    // Envelope bytes and PostgreSQL output bytes are different formats. A
    // small binary result must not be rejected because its JSON metadata is
    // larger than the frame allowance. Admission below bounds actual output.
    var view = try sources.sql_array_wire.decodeBorrowed(a, column.element_type orelse return error.InvalidResult, value, .{ .context = parent });
    defer view.deinit();
    if (format == 0)
        try sources.sql_array_text.encode(a, view.value, writer, .{ .wire_bytes = wire_bytes, .context = parent })
    else
        try sources.sql_array_binary.encode(a, view.value, writer, .{ .wire_bytes = wire_bytes, .context = parent });
}

pub fn fromOid(value: u32) !Type {
    return switch (value) {
        0 => .unknown,
        2278 => .void,
        1082, 1083, 1266, 1114 => .datetime,
        3906 => .numrange,
        3912 => .daterange,
        3908 => .tsrange,
        3910 => .tstzrange,
        17 => .bytea,
        16 => .boolean,
        20, 21, 23 => .integer,
        700, 701, 1700 => .number,
        25, 1043 => .string,
        1184, 1186 => .datetime,
        114, 3802 => .json,
        2950 => .uuid,
        1000, 1005, 1007, 1016, 1021, 1022, 1009, 2951, 3807, 1231 => .array,
        else => error.UnsupportedParameterType,
    };
}

pub fn typeSize(kind: Type) i16 {
    return switch (kind) {
        .enumeration, .void => 4,
        .boolean => 1,
        .uuid => 16,
        .integer, .number, .datetime => 8,
        else => -1,
    };
}

/// Region-owned typed ingress. PostgreSQL arrays and NUMERIC stay native;
/// JSON/JSONB remains a JSON datum, including a non-SQL-null JSON null.
pub fn decodeNative(alloc: std.mem.Allocator, param_oid: u32, format: u16, bytes: []const u8) !@import("antfly_local_sources").sql_scalar.Datum {
    var context: @import("antfly_local_sources").sql_numeric_value.Context = .{ .alloc = alloc };
    return decodeNativeWithContext(alloc, param_oid, format, bytes, &context);
}

/// Share byte admission without making the JSON and typed adapters recursive.
fn decodeByteaAlloc(alloc: std.mem.Allocator, format: u16, bytes: []const u8, parent: *@import("antfly_local_sources").sql_numeric_value.Context) ![]u8 {
    if (format > 1) return error.UnsupportedParameterFormat;
    try parent.charge(bytes.len + 1);
    if (bytes.len > parent.max_input_bytes or (format == 1 and bytes.len > parent.max_output_bytes)) return parent.limit();
    if (format == 1) return alloc.dupe(u8, bytes);
    if (!std.unicode.utf8ValidateSlice(bytes) or std.mem.indexOfScalar(u8, bytes, 0) != null) return error.SqlInvalidCharacterEncoding;
    return @import("antfly_local_sources").sql_scalar.Bytea.parseAlloc(alloc, bytes, parent.max_output_bytes) catch |err| switch (err) {
        error.SqlProgramLimitExceeded => parent.limit(),
        else => err,
    };
}

pub fn decodeNativeWithContext(alloc: std.mem.Allocator, param_oid: u32, format: u16, bytes: []const u8, parent: *@import("antfly_local_sources").sql_numeric_value.Context) !@import("antfly_local_sources").sql_scalar.Datum {
    try parent.charge(0);
    const src = @import("antfly_local_sources");
    const descriptor = try parameterFromOid(param_oid);
    if (format > 1) return error.UnsupportedParameterFormat;
    if (descriptor.kind == .void) {
        _ = try decodeWithContext(alloc, param_oid, format, bytes, parent);
        return src.sql_scalar.Datum.voidValue();
    }
    if (descriptor.kind == .bytea) {
        const bytes_owned = try decodeByteaAlloc(alloc, format, bytes, parent);
        errdefer alloc.free(bytes_owned);
        try parent.charge(@sizeOf(src.sql_scalar.Bytea.Value));
        const value = try alloc.create(src.sql_scalar.Bytea.Value);
        value.* = .{ .bytes = bytes_owned };
        return src.sql_scalar.Datum.typedBytes(value);
    }
    if (descriptor.kind != null) if (src.sql_range_value.kindFromType(descriptor.kind.?)) |kind| {
        var context: src.sql_range_value.Context = .{ .alloc = alloc, .parent = parent, .max_input_bytes = parent.max_input_bytes, .max_output_bytes = parent.max_output_bytes };
        const value = try alloc.create(src.sql_range_value.Value);
        value.* = if (format == 1) try src.sql_range_value.decodeInputLeaky(&context, kind, bytes) else try src.sql_range_value.parseLeaky(&context, kind, bytes);
        return src.sql_scalar.Datum.typedRange(value);
    };
    if (descriptor.temporal_kind) |kind| {
        try parent.charge(bytes.len);
        const value = try alloc.create(temporal.Value);
        value.* = if (format == 1) try temporal.decode(kind, bytes) else try temporal_text.parseInput(kind, bytes);
        return src.sql_scalar.Datum.typedTemporal(value);
    }
    if (param_oid == 700 or param_oid == 701) {
        var work: src.sql_array_value.Budget = .{ .shared = parent };
        const kind: src.sql_array_value.ElementType = if (param_oid == 700) .float32 else .float64;
        return if (format == 0) src.sql_array_text.decodeElementLeaky(alloc, kind, bytes, &work) else src.sql_array_binary.decodeElementLeaky(alloc, kind, bytes, &work);
    }
    if (param_oid == 1700) {
        var context: src.sql_numeric_value.Context = .{ .alloc = alloc, .parent = parent };
        const number = if (format == 0) try src.sql_numeric_value.parse(&context, bytes) else try src.sql_numeric_binary.decode(&context, bytes, .{});
        const value = try alloc.create(src.sql_numeric_value.Value);
        value.* = number.value;
        return src.sql_scalar.Datum.typedNumeric(value);
    }
    if (descriptor.kind == .array) {
        const kind = descriptor.element_type orelse return error.UnsupportedParameterType;
        const array = if (format == 0) (try src.sql_array_text.decodeLeaky(alloc, kind, bytes, .{ .compact = true, .context = parent })).value else (try src.sql_array_binary.decodeLeaky(alloc, kind, bytes, .{ .compact = true, .context = parent })).value;
        const value = try alloc.create(src.sql_array_value.Value);
        value.* = array;
        return src.sql_scalar.Datum.typedArray(value);
    }
    // Timestamp decoding already normalizes PostgreSQL epoch/precision. The
    // SQL frame consumes canonical text, not the transport's integer sentinel.
    const raw = try decodeWithContext(alloc, param_oid, format, bytes, parent);
    if (descriptor.kind == .datetime) {
        const value = try alloc.create(temporal.Value);
        value.* = .{ .timestamp_tz = try timestampFromValue(raw) };
        return src.sql_scalar.Datum.typedTemporal(value);
    }
    return src.sql_scalar.Datum.json(raw);
}

pub fn decode(alloc: std.mem.Allocator, param_oid: u32, format: u16, bytes: []const u8) !std.json.Value {
    var context: @import("antfly_local_sources").sql_numeric_value.Context = .{ .alloc = alloc };
    return decodeWithContext(alloc, param_oid, format, bytes, &context);
}

/// One Bind owner is shared by all parameters and every nested typed codec.
/// Neither a new parameter nor conversion into the backend envelope renews it.
/// The allocator belongs to the retained portal region, never to this context.
pub fn decodeWithContext(alloc: std.mem.Allocator, param_oid: u32, format: u16, bytes: []const u8, context: *@import("antfly_local_sources").sql_numeric_value.Context) !std.json.Value {
    try context.charge(0);
    if (param_oid == 17) {
        const owned = try decodeByteaAlloc(alloc, format, bytes, context);
        defer alloc.free(owned);
        if (try @import("antfly_local_sources").sql_scalar.Bytea.formattedSize(owned) > context.max_output_bytes) return context.limit();
        return .{ .string = try @import("antfly_local_sources").sql_scalar.Bytea.formatAlloc(alloc, owned, context.max_output_bytes) };
    }
    var offset: usize = 0;
    while (offset < bytes.len) {
        const end = offset + @min(bytes.len - offset, 256);
        try context.charge(end - offset);
        offset = end;
    }
    const kind = try fromOid(param_oid);
    if (format > 1) return error.UnsupportedParameterFormat;
    if (kind == .void) {
        if (format == 1 and bytes.len != 0) return error.InvalidSqlBinaryRepresentation;
        if (format == 0 and (!std.unicode.utf8ValidateSlice(bytes) or std.mem.indexOfScalar(u8, bytes, 0) != null)) return error.SqlInvalidCharacterEncoding;
        return .{ .string = "" };
    }
    const range_sources = @import("antfly_local_sources");
    if (range_sources.sql_range_value.kindFromType(kind)) |range_kind| {
        var range_context: range_sources.sql_range_value.Context = .{ .alloc = alloc, .parent = context, .max_input_bytes = context.max_input_bytes, .max_output_bytes = context.max_output_bytes };
        const range = if (format == 1) try range_sources.sql_range_value.decodeInputLeaky(&range_context, range_kind, bytes) else try range_sources.sql_range_value.parseLeaky(&range_context, range_kind, bytes);
        return .{ .string = try range_sources.sql_range_value.formatLeaky(&range_context, range) };
    }
    if ((try parameterFromOid(param_oid)).temporal_kind) |temporal_kind| {
        const value = if (format == 1) try temporal.decode(temporal_kind, bytes) else try temporal_text.parseInput(temporal_kind, bytes);
        var text: [temporal_text.output_capacity]u8 = undefined;
        return .{ .string = try alloc.dupe(u8, try temporal_text.format(value, &text)) };
    }
    if (param_oid == 3802) {
        const sources = @import("antfly_local_sources");
        var work: sources.sql_array_value.Budget = .{ .shared = context };
        const datum = if (format == 0)
            try sources.sql_array_text.decodeElementLeaky(alloc, .jsonb, bytes, &work)
        else
            try sources.sql_array_binary.decodeElementLeaky(alloc, .jsonb, bytes, &work);
        return datum.value;
    }
    if (param_oid == 1700) {
        const sources = @import("antfly_local_sources");
        var numeric: sources.sql_numeric_value.Context = .{ .alloc = alloc, .parent = context };
        var number = if (format == 0) try sources.sql_numeric_value.parse(&numeric, bytes) else try sources.sql_numeric_binary.decode(&numeric, bytes, .{});
        defer number.deinit();
        return .{ .number_string = try sources.sql_numeric_value.format(&numeric, number.value) };
    }
    if (kind == .array) {
        const sources = @import("antfly_local_sources");
        const element = (try parameterFromOid(param_oid)).element_type orelse return error.UnsupportedParameterType;
        var decoded = if (format == 0) try sources.sql_array_text.decode(alloc, element, bytes, .{ .context = context }) else try sources.sql_array_binary.decode(alloc, element, bytes, .{ .context = context });
        defer decoded.deinit();
        return sources.sql_array_wire.toJsonLeaky(alloc, decoded.value, .{ .context = context });
    }
    if (format == 0) {
        if (!std.unicode.utf8ValidateSlice(bytes) or std.mem.indexOfScalar(u8, bytes, 0) != null) return error.InvalidParameter;
        return switch (kind) {
            .integer => .{ .integer = std.fmt.parseInt(i64, bytes, 10) catch return error.InvalidParameter },
            .boolean => .{ .bool = if (std.ascii.eqlIgnoreCase(bytes, "true") or std.mem.eql(u8, bytes, "t") or std.mem.eql(u8, bytes, "1")) true else if (std.ascii.eqlIgnoreCase(bytes, "false") or std.mem.eql(u8, bytes, "f") or std.mem.eql(u8, bytes, "0")) false else return error.InvalidParameter },
            .number => blk: {
                const value = try parseJson(alloc, bytes);
                if (value != .number_string) return error.InvalidParameter;
                break :blk value;
            },
            .json => try parseJson(alloc, bytes),
            .uuid => .{ .string = @import("antfly_local_sources").common_uuid.canonicalAlloc(alloc, bytes) catch |err| switch (err) {
                error.InvalidUuid => return error.InvalidParameter,
                else => return err,
            } },
            else => .{ .string = try alloc.dupe(u8, bytes) },
        };
    }
    return switch (param_oid) {
        16 => if (bytes.len == 1 and bytes[0] <= 1) .{ .bool = bytes[0] == 1 } else error.InvalidParameter,
        21 => if (bytes.len == 2) .{ .integer = std.mem.readInt(i16, bytes[0..2], .big) } else error.InvalidParameter,
        23 => if (bytes.len == 4) .{ .integer = std.mem.readInt(i32, bytes[0..4], .big) } else error.InvalidParameter,
        20 => if (bytes.len == 8) .{ .integer = std.mem.readInt(i64, bytes[0..8], .big) } else error.InvalidParameter,
        700 => if (bytes.len == 4) try finite(@as(f32, @bitCast(std.mem.readInt(u32, bytes[0..4], .big)))) else error.InvalidParameter,
        701 => if (bytes.len == 8) try finite(@as(f64, @bitCast(std.mem.readInt(u64, bytes[0..8], .big)))) else error.InvalidParameter,
        1184 => blk: {
            const value = temporal.decode(.timestamp_tz, bytes) catch return error.InvalidParameter;
            break :blk try timestampEnvelope(alloc, value.timestamp_tz);
        },
        114 => try parseJson(alloc, bytes),
        2950 => if (bytes.len == 16) .{ .string = blk: {
            const canonical = @import("antfly_local_sources").common_uuid.format(bytes[0..16].*);
            break :blk try alloc.dupe(u8, &canonical);
        } } else error.InvalidParameter,
        25, 1043 => if (std.unicode.utf8ValidateSlice(bytes) and std.mem.indexOfScalar(u8, bytes, 0) == null) .{ .string = try alloc.dupe(u8, bytes) } else error.InvalidParameter,
        // PostgreSQL NUMERIC binary is not IEEE float. Reject it explicitly;
        // its exact text representation remains supported without rounding.
        else => error.UnsupportedParameterFormat,
    };
}

fn finite(value: f64) !std.json.Value {
    if (!std.math.isFinite(value)) return error.InvalidParameter;
    return .{ .float = value };
}

fn parseJson(alloc: std.mem.Allocator, bytes: []const u8) !std.json.Value {
    // Bound nesting before constructing values: backend result serialization
    // must not recurse to attacker-chosen stack depth even below the byte cap.
    var depth: usize = 0;
    var quoted = false;
    var escaped = false;
    for (bytes) |byte| {
        if (quoted) {
            if (escaped) {
                escaped = false;
                continue;
            }
            if (byte == '\\') {
                escaped = true;
                continue;
            }
            if (byte == '"') quoted = false;
        } else switch (byte) {
            '"' => quoted = true,
            '[', '{' => {
                depth += 1;
                if (depth > 64) return error.InvalidParameter;
            },
            ']', '}' => {
                if (depth == 0) return error.InvalidParameter;
                depth -= 1;
            },
            else => {},
        }
    }
    return std.json.parseFromSliceLeaky(std.json.Value, alloc, bytes, .{
        .allocate = .alloc_always,
        .parse_numbers = false,
    }) catch |err| switch (err) {
        error.OutOfMemory => return err,
        else => return error.InvalidParameter,
    };
}

pub fn integer(value: std.json.Value) !i64 {
    return switch (value) {
        .integer => |v| v,
        .number_string, .string => |v| std.fmt.parseInt(i64, v, 10) catch error.InvalidResult,
        else => error.InvalidResult,
    };
}

pub fn encode(alloc: std.mem.Allocator, kind: Type, format: u16, value: std.json.Value) ![]const u8 {
    if (kind == .void) {
        if (format > 1) return error.UnsupportedResultFormat;
        if (value != .string or value.string.len != 0) return error.InvalidResult;
        return alloc.dupe(u8, "");
    }
    if (kind == .bytea) {
        var output: std.Io.Writer.Allocating = .init(alloc);
        errdefer output.deinit();
        try encodeInto(alloc, &output.writer, kind, format, value);
        return output.toOwnedSlice();
    }
    if (@import("antfly_local_sources").sql_range_value.kindFromType(kind) != null) {
        var output: std.Io.Writer.Allocating = .init(alloc);
        errdefer output.deinit();
        try encodeInto(alloc, &output.writer, kind, format, value);
        return output.toOwnedSlice();
    }
    if (kind == .array or kind == .enumeration) return error.InvalidResult;
    if (format > 1) return error.UnsupportedResultFormat;
    if (format == 0) return switch (kind) {
        .boolean => if (value == .bool) try alloc.dupe(u8, if (value.bool) "t" else "f") else error.InvalidResult,
        .integer => try std.fmt.allocPrint(alloc, "{d}", .{try integer(value)}),
        .datetime => try timestampText(alloc, value),
        .json => blk: {
            var work: @import("antfly_local_sources").sql_array_value.Budget = .{};
            break :blk try @import("antfly_local_sources").sql_jsonb_text.format(alloc, value, 16 * 1024 * 1024, &work);
        },
        .uuid => if (value == .string) @import("antfly_local_sources").common_uuid.canonicalAlloc(alloc, value.string) catch |err| switch (err) {
            error.InvalidUuid => return error.InvalidResult,
            else => return err,
        } else error.InvalidResult,
        else => if (value == .string) try alloc.dupe(u8, value.string) else try std.json.Stringify.valueAlloc(alloc, value, .{}),
    };
    return switch (kind) {
        .numrange, .daterange, .tsrange, .tstzrange, .enumeration, .bytea, .void => unreachable,
        .array => error.InvalidResult,
        .boolean => if (value == .bool) try alloc.dupe(u8, &.{@intFromBool(value.bool)}) else error.InvalidResult,
        .integer => try encodeInteger(alloc, try integer(value)),
        .number => blk: {
            const number = switch (value) {
                .float => |v| v,
                .integer => |v| @as(f64, @floatFromInt(v)),
                .number_string, .string => |v| std.fmt.parseFloat(f64, v) catch return error.InvalidResult,
                else => return error.InvalidResult,
            };
            if (!std.math.isFinite(number)) return error.InvalidResult;
            break :blk try encodeInteger(alloc, @bitCast(number));
        },
        .datetime => blk: {
            break :blk try encodeInteger(alloc, (try timestampFromValue(value)).micros);
        },
        .json => blk: {
            var work: @import("antfly_local_sources").sql_array_value.Budget = .{};
            const json = try @import("antfly_local_sources").sql_jsonb_text.format(alloc, value, 16 * 1024 * 1024, &work);
            defer alloc.free(json);
            break :blk try std.mem.concat(alloc, u8, &.{ &.{1}, json });
        },
        .uuid => if (value == .string) blk: {
            const parsed = @import("antfly_local_sources").common_uuid.parse(value.string) catch return error.InvalidResult;
            break :blk try alloc.dupe(u8, &parsed);
        } else error.InvalidResult,
        .string => if (value == .string) try alloc.dupe(u8, value.string) else error.InvalidResult,
        .unknown => if (value == .string) try alloc.dupe(u8, value.string) else try std.json.Stringify.valueAlloc(alloc, value, .{}),
    };
}

/// Append a cell directly to a reusable DataRow buffer. Primitive and JSON
/// values require no intermediate encoded allocation; JSONB owns only its
/// canonical key-ordering scratch, not a second complete encoded payload.
fn encodeRangeInto(a: std.mem.Allocator, writer: *std.Io.Writer, value: @import("antfly_local_sources").sql_range_value.Value, format: u16, limit: usize, parent: ?*WorkContext) !void {
    if (format > 1) return error.UnsupportedResultFormat;
    const ranges = @import("antfly_local_sources").sql_range_value;
    var scratch = std.heap.ArenaAllocator.init(a);
    defer scratch.deinit();
    var context: ranges.Context = .{ .alloc = scratch.allocator(), .parent = parent, .max_output_bytes = limit };
    if (format == 1) {
        _ = try ranges.encodedSize(&context, value);
        return ranges.encode(&context, value, writer);
    }
    return writer.writeAll(try ranges.formatLeaky(&context, value));
}

pub fn encodeInto(a: std.mem.Allocator, writer: *std.Io.Writer, kind: Type, format: u16, value: std.json.Value) !void {
    return encodeValueWithContext(a, writer, kind, format, value, null);
}

fn encodeValueWithContext(a: std.mem.Allocator, writer: *std.Io.Writer, kind: Type, format: u16, value: std.json.Value, parent: ?*WorkContext) !void {
    if (kind == .void) {
        if (format > 1) return error.UnsupportedResultFormat;
        if (value != .string or value.string.len != 0) return error.InvalidResult;
        return;
    }
    if (kind == .bytea) {
        if (value != .string or format > 1) return error.InvalidResult;
        const bytes = try @import("antfly_local_sources").sql_scalar.Bytea.parseAlloc(a, value.string, 16 * 1024 * 1024);
        defer a.free(bytes);
        return writeBytea(writer, format, bytes, 16 * 1024 * 1024);
    }
    if (@import("antfly_local_sources").sql_range_value.kindFromType(kind)) |range_kind| {
        if (value != .string) return error.InvalidResult;
        var arena = std.heap.ArenaAllocator.init(a);
        defer arena.deinit();
        var context: @import("antfly_local_sources").sql_range_value.Context = .{ .alloc = arena.allocator(), .parent = parent, .max_output_bytes = 16 * 1024 * 1024 };
        return encodeRangeInto(a, writer, try @import("antfly_local_sources").sql_range_value.parseLeaky(&context, range_kind, value.string), format, 16 * 1024 * 1024, parent);
    }
    if (kind == .array or kind == .enumeration) return error.InvalidResult;
    if (format > 1) return error.UnsupportedResultFormat;
    if (format == 0) {
        switch (kind) {
            .numrange, .daterange, .tsrange, .tstzrange, .enumeration, .bytea, .void => unreachable,
            .boolean => {
                if (value != .bool) return error.InvalidResult;
                try writer.writeAll(if (value.bool) "t" else "f");
            },
            .integer => try writer.print("{d}", .{try integer(value)}),
            .datetime => {
                var text: [temporal_text.output_capacity]u8 = undefined;
                try writer.writeAll(try temporal_text.format(.{ .timestamp_tz = try timestampFromValue(value) }, &text));
            },
            .uuid => {
                if (value != .string) return error.InvalidResult;
                const canonical = @import("antfly_local_sources").common_uuid.format(@import("antfly_local_sources").common_uuid.parse(value.string) catch return error.InvalidResult);
                try writer.writeAll(&canonical);
            },
            .json => {
                var work: @import("antfly_local_sources").sql_array_value.Budget = .{ .shared = parent };
                try @import("antfly_local_sources").sql_jsonb_text.write(a, value, writer, 16 * 1024 * 1024, &work, 0);
            },
            else => if (value == .string) try writer.writeAll(value.string) else try std.json.Stringify.value(value, .{}, writer),
        }
        return;
    }
    switch (kind) {
        .numrange, .daterange, .tsrange, .tstzrange, .enumeration, .bytea, .void => unreachable,
        .array => return error.InvalidResult,
        .boolean => {
            if (value != .bool) return error.InvalidResult;
            try writer.writeByte(@intFromBool(value.bool));
        },
        .integer => try writer.writeInt(i64, try integer(value), .big),
        .number => {
            const number: f64 = switch (value) {
                .float => |n| n,
                .integer => |n| @floatFromInt(n),
                .number_string, .string => |n| std.fmt.parseFloat(f64, n) catch return error.InvalidResult,
                else => return error.InvalidResult,
            };
            if (!std.math.isFinite(number)) return error.InvalidResult;
            try writer.writeInt(u64, @bitCast(number), .big);
        },
        .datetime => {
            try writer.writeInt(i64, (try timestampFromValue(value)).micros, .big);
        },
        .json => {
            try writer.writeByte(1);
            var work: @import("antfly_local_sources").sql_array_value.Budget = .{ .shared = parent };
            try @import("antfly_local_sources").sql_jsonb_text.write(a, value, writer, 16 * 1024 * 1024, &work, 0);
        },
        .uuid => {
            if (value != .string) return error.InvalidResult;
            const parsed = @import("antfly_local_sources").common_uuid.parse(value.string) catch return error.InvalidResult;
            try writer.writeAll(&parsed);
        },
        .string => {
            if (value != .string) return error.InvalidResult;
            try writer.writeAll(value.string);
        },
        .unknown => if (value == .string) try writer.writeAll(value.string) else try std.json.Stringify.value(value, .{}, writer),
    }
}

fn encodeInteger(alloc: std.mem.Allocator, value: i64) ![]const u8 {
    const bytes = try alloc.alloc(u8, 8);
    std.mem.writeInt(i64, bytes[0..8], value, .big);
    return bytes;
}

fn timestampText(alloc: std.mem.Allocator, value: std.json.Value) ![]const u8 {
    var text: [temporal_text.output_capacity]u8 = undefined;
    return alloc.dupe(u8, try temporal_text.format(.{ .timestamp_tz = try timestampFromValue(value) }, &text));
}

/// Exact signed transport nanoseconds, not the PostgreSQL binary epoch.
/// i128 covers every finite PostgreSQL timestamp; infinities stay distinct.
pub fn timestampNanos(value: std.json.Value) !i128 {
    return switch (value) {
        .integer => |ns| ns,
        .number_string => |text| std.fmt.parseInt(i128, text, 10) catch error.InvalidResult,
        else => error.InvalidResult,
    };
}

pub fn timestampValue(alloc: std.mem.Allocator, nanos: i128) !std.json.Value {
    if (std.math.cast(i64, nanos)) |signed| return .{ .integer = signed };
    return .{ .number_string = try std.fmt.allocPrint(alloc, "{d}", .{nanos}) };
}

pub fn timestampEnvelope(alloc: std.mem.Allocator, value: temporal.Timestamp) !std.json.Value {
    _ = try temporal.Timestamp.init(value.micros);
    if (value.unixNanoseconds()) |ns| return timestampValue(alloc, ns);
    return .{ .string = try alloc.dupe(u8, if (value.infinity() < 0) "-infinity" else "infinity") };
}

fn timestampFromNanos(ns: i128) !temporal.Timestamp {
    return temporal.Timestamp.fromUnixNanoseconds(ns) catch |err| switch (err) {
        error.TemporalPrecisionLoss => error.UnsupportedResultPrecision,
        else => error.InvalidResult,
    };
}

/// Canonical PostgreSQL UTC text and the existing native RFC3339 boundary
/// share one exact value. This is not a general SQL timestamp literal parser.
pub fn timestampFromValue(value: std.json.Value) !temporal.Timestamp {
    if (value == .string) {
        if (temporal_text.parseCanonical(.timestamp_tz, value.string)) |parsed| return parsed.timestamp_tz else |_| {}
        const ns = @import("antfly_local_sources").datetime.parseDateTimeToSignedNs(value.string) orelse return error.InvalidResult;
        return timestampFromNanos(ns);
    }
    return timestampFromNanos(try timestampNanos(value));
}

/// Normalize a result without narrowing finite time or converting infinity
/// into a SQL NULL. Legacy sub-microsecond cells remain exact until the wire
/// encoder explicitly refuses unsupported precision.
pub fn timestampResult(alloc: std.mem.Allocator, value: std.json.Value) !std.json.Value {
    if (value == .null) return value;
    if (value == .string) {
        if (temporal_text.parseCanonical(.timestamp_tz, value.string)) |parsed| return timestampEnvelope(alloc, parsed.timestamp_tz) else |_| {}
        const ns = @import("antfly_local_sources").datetime.parseDateTimeToSignedNs(value.string) orelse return error.InvalidResult;
        return timestampValue(alloc, ns);
    }
    return timestampValue(alloc, try timestampNanos(value));
}

test "pgwire real special results preserve PostgreSQL text and binary representations" {
    const a = std.testing.allocator;
    var output: std.Io.Writer.Allocating = .init(a);
    defer output.deinit();
    const column: Column = .{ .name = "v", .type = .number, .element_type = .float32 };
    for ([_]f64{ std.math.nan(f64), std.math.inf(f64), -std.math.inf(f64) }, [_][]const u8{ "NaN", "Infinity", "-Infinity" }) |value, text| {
        output.writer.end = 0;
        try encodeColumnInto(a, &output.writer, column, 0, .{ .float = value }, 128);
        try std.testing.expectEqualStrings(text, output.written());
        output.writer.end = 0;
        try encodeColumnInto(a, &output.writer, column, 1, .{ .float = value }, 128);
        try std.testing.expectEqual(@as(usize, 4), output.written().len);
        const restored: f32 = @bitCast(std.mem.readInt(u32, output.written()[0..4], .big));
        if (std.math.isNan(value)) try std.testing.expect(std.math.isNan(restored)) else try std.testing.expectEqual(value, @as(f64, restored));
        output.writer.end = 0;
        try std.testing.expectError(error.ProgramLimitExceeded, encodeColumnInto(a, &output.writer, column, 1, .{ .float = value }, 3));
        try std.testing.expectEqual(@as(usize, 0), output.written().len);
    }
}

test "SQL pgwire scalar builtin descriptors match binary widths and round trip values" {
    const a = std.testing.allocator;
    const Element = @import("antfly_local_sources").sql_array_value.ElementType;
    const cases = [_]struct { kind: Type, element: Element, oid: u32, size: i16, value: std.json.Value, expected: std.json.Value }{
        .{ .kind = .integer, .element = .int16, .oid = 21, .size = 2, .value = .{ .integer = -1234 }, .expected = .{ .integer = -1234 } },
        .{ .kind = .integer, .element = .int32, .oid = 23, .size = 4, .value = .{ .integer = -2000000000 }, .expected = .{ .integer = -2000000000 } },
        .{ .kind = .integer, .element = .int64, .oid = 20, .size = 8, .value = .{ .integer = 9007199254740993 }, .expected = .{ .integer = 9007199254740993 } },
        .{ .kind = .number, .element = .float32, .oid = 700, .size = 4, .value = .{ .float = 0.1 }, .expected = .{ .float = @as(f32, 0.1) } },
        .{ .kind = .number, .element = .float64, .oid = 701, .size = 8, .value = .{ .float = 1.25 }, .expected = .{ .float = 1.25 } },
    };
    var output: std.Io.Writer.Allocating = .init(a);
    defer output.deinit();
    for (cases) |case| {
        const column: Column = .{ .name = "v", .type = case.kind, .element_type = case.element };
        try std.testing.expectEqual(case.oid, try columnOid(column));
        try std.testing.expectEqual(case.size, columnTypeSize(column));
        output.writer.end = 0;
        try encodeColumnInto(a, &output.writer, column, 1, case.value, 8);
        try std.testing.expectEqual(@as(usize, @intCast(case.size)), output.written().len);
        const restored = try decode(a, case.oid, 1, output.written());
        switch (case.expected) {
            .integer => |expected| try std.testing.expectEqual(expected, restored.integer),
            .float => |expected| try std.testing.expectEqual(expected, restored.float),
            else => unreachable,
        }
        output.writer.end = 0;
        try std.testing.expectError(error.ProgramLimitExceeded, encodeColumnInto(a, &output.writer, column, 1, case.value, @intCast(case.size - 1)));
        try std.testing.expectEqual(@as(usize, 0), output.written().len);
        try encodeColumnInto(a, &output.writer, column, 0, case.value, 128);
        if (case.element == .float32) try std.testing.expectEqualStrings("0.1", output.written());
    }
    for ([_]struct { column: Column, value: std.json.Value }{
        .{ .column = .{ .name = "v", .type = .integer, .element_type = .int16 }, .value = .{ .integer = 32768 } },
        .{ .column = .{ .name = "v", .type = .integer, .element_type = .int32 }, .value = .{ .integer = 2147483648 } },
        .{ .column = .{ .name = "v", .type = .number, .element_type = .float32 }, .value = .{ .float = 1e100 } },
    }) |case| {
        output.writer.end = 0;
        try std.testing.expectError(error.InvalidResult, encodeColumnInto(a, &output.writer, case.column, 1, case.value, 128));
        try std.testing.expectEqual(@as(usize, 0), output.written().len);
    }
}

test "pgwire Bind admission shares cumulative work and sticky cancellation across typed codecs" {
    const a = std.testing.allocator;
    const Context = @import("antfly_local_sources").sql_numeric_value.Context;
    var wide: [1026]u8 = undefined;
    @memset(&wide, 'a');
    wide[0] = '"';
    wide[wide.len - 1] = '"';
    const sources = @import("antfly_local_sources");
    var source = try sources.sql_array_text.decode(a, .jsonb, "{1.20,null,NULL}", .{});
    defer source.deinit();
    var binary: std.Io.Writer.Allocating = .init(a);
    defer binary.deinit();
    try sources.sql_array_binary.encode(a, source.value, &binary.writer, .{});
    const Control = struct {
        polls: usize = 0,
        fail_at: usize = 0,
        fn check(raw: ?*anyopaque) anyerror!void {
            const self: *@This() = @ptrCast(@alignCast(raw.?));
            self.polls += 1;
            if (self.polls == self.fail_at) return error.QueryCanceled;
        }
    };
    for ([_]struct { oid: u32, format: u16 = 0, bytes: []const u8 }{
        .{ .oid = 20, .format = 1, .bytes = "\x00\x00\x00\x00\x00\x00\x00\x01" },
        .{ .oid = 25, .bytes = "leaf" },
        .{ .oid = 1700, .bytes = "1.20" },
        .{ .oid = 3802, .bytes = "{\"k\":1.20}" },
        .{ .oid = 3802, .format = 1, .bytes = "\x01{\"k\":1.20}" },
        .{ .oid = 3802, .bytes = &wide },
        .{ .oid = 3807, .bytes = "{1.20,null,NULL}" },
        .{ .oid = 3807, .format = 1, .bytes = binary.written() },
        .{ .oid = 1231, .bytes = "{1.20,NULL}" },
    }) |case| {
        var arena: std.heap.ArenaAllocator = .init(a);
        defer arena.deinit();
        var observed: Control = .{};
        var parent: Context = .{ .alloc = arena.allocator(), .remaining = 1024 * 1024, .checkpoint = Control.check, .ptr = &observed };
        var child: Context = .{ .alloc = arena.allocator(), .remaining = parent.remaining, .parent = &parent };
        _ = try decodeWithContext(arena.allocator(), case.oid, case.format, case.bytes, &child);
        const spent = 1024 * 1024 - parent.remaining;
        try std.testing.expect(spent >= case.bytes.len);
        try std.testing.expectEqual(parent.remaining, child.remaining);
        var limited: Context = .{ .alloc = arena.allocator(), .remaining = spent * 2 - 1 };
        _ = try decodeWithContext(arena.allocator(), case.oid, case.format, case.bytes, &limited);
        try std.testing.expectError(error.SqlProgramLimitExceeded, decodeWithContext(arena.allocator(), case.oid, case.format, case.bytes, &limited));
        const remaining = limited.remaining;
        try std.testing.expectError(error.SqlProgramLimitExceeded, decodeWithContext(.failing, case.oid, case.format, case.bytes, &limited));
        try std.testing.expectEqual(remaining, limited.remaining);
        for (1..observed.polls + 1) |cut| {
            var control: Control = .{ .fail_at = cut };
            var canceled: Context = .{ .alloc = arena.allocator(), .checkpoint = Control.check, .ptr = &control };
            try std.testing.expectError(error.QueryCanceled, decodeWithContext(arena.allocator(), case.oid, case.format, case.bytes, &canceled));
            const left = canceled.remaining;
            try std.testing.expectError(error.QueryCanceled, decodeWithContext(.failing, case.oid, case.format, case.bytes, &canceled));
            try std.testing.expectEqual(left, canceled.remaining);
        }
    }
    var healthy: Context = .{ .alloc = .failing };
    try std.testing.expectError(error.OutOfMemory, decodeWithContext(.failing, 3802, 0, "{\"k\":1}", &healthy));
    try std.testing.expect(healthy.failure == null);
}

test "pgwire NUMERIC preserves scalar array OIDs scale and exact binary payloads" {
    const a = std.testing.allocator;
    const sources = @import("antfly_local_sources");
    var context: sources.sql_numeric_value.Context = .{ .alloc = a };
    var number = try sources.sql_numeric_value.parse(&context, "9007199254740993.1200");
    defer number.deinit();
    const bytes = try sources.sql_numeric_binary.encodeAlloc(&context, number.value);
    defer a.free(bytes);
    const column: Column = .{ .name = "n", .type = .number, .element_type = .numeric };
    try std.testing.expectEqual(@as(u32, 1700), try columnOid(column));
    try std.testing.expectEqual(@as(i16, -1), columnTypeSize(column));
    try std.testing.expectEqual(@as(u32, 1231), try parameterOid(try parameterFromOid(1231)));
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const decoded = try decode(arena.allocator(), 1700, 1, bytes);
    try std.testing.expectEqualStrings("9007199254740993.1200", decoded.number_string);
    var output: std.Io.Writer.Allocating = .init(a);
    defer output.deinit();
    try encodeColumnInto(a, &output.writer, column, 1, .{ .string = decoded.number_string }, 4096);
    try std.testing.expectEqualSlices(u8, bytes, output.written());
    output.writer.end = 0;
    try std.testing.expectError(error.SqlProgramLimitExceeded, encodeColumnInto(a, &output.writer, column, 1, .{ .string = decoded.number_string }, 1));
    try std.testing.expectEqual(@as(usize, 0), output.written().len);
}

test "pgwire Bind fixed width admission scales without decoder allocations" {
    const Context = @import("antfly_local_sources").sql_numeric_value.Context;
    for ([_]usize{ 1, 16, 256 }) |count| {
        const start = std.Io.Clock.now(.awake, std.testing.io).nanoseconds;
        for (0..1000) |_| {
            var work: Context = .{ .alloc = .failing, .remaining = count * 8 };
            for (0..count) |_| {
                const value = try decodeWithContext(.failing, 20, 1, "\x00\x00\x00\x00\x00\x00\x00\x01", &work);
                try std.testing.expectEqual(@as(i64, 1), value.integer);
            }
            try std.testing.expectEqual(@as(u64, 0), work.remaining);
        }
        std.debug.print("pgwire fixed-width admission: parameters={d} iterations=1000 work_per_bind={d} decoder_allocations=0 elapsed_ns={d}\n", .{ count, count * 8, std.Io.Clock.now(.awake, std.testing.io).nanoseconds - start });
    }
}

test "pgwire typed parameters preserve exact integers and reject binary guesses" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const alloc = arena.allocator();
    try std.testing.expectEqual(@as(i64, 9007199254740993), (try decode(alloc, 20, 0, "9007199254740993")).integer);
    try std.testing.expectEqualStrings("9007199254740993.125", (try decode(alloc, 1700, 0, "9007199254740993.125")).number_string);
    try std.testing.expectError(error.SqlProtocolViolation, decode(alloc, 1700, 1, "123"));
    try std.testing.expectError(error.InvalidParameter, decode(alloc, 16, 1, &.{2}));
    try std.testing.expectError(error.InvalidParameter, decode(alloc, 20, 0, "1; DROP TABLE x"));
    const encoded = try encode(alloc, .integer, 1, .{ .string = "9007199254740993" });
    try std.testing.expectEqual(@as(i64, 9007199254740993), std.mem.readInt(i64, encoded[0..8], .big));
}

test "pgwire UUID text and binary preserve canonical typed value" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const alloc = arena.allocator();
    const canonical = "a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11";
    const input = "{A0EEBC999C0B4EF8BB6D6BB9BD380A11}";
    try std.testing.expectEqual(@as(u32, 2950), oid(.uuid));
    try std.testing.expectEqual(@as(i16, 16), typeSize(.uuid));
    try std.testing.expectEqualStrings(canonical, (try decode(alloc, 2950, 0, input)).string);
    const binary = try encode(alloc, .uuid, 1, .{ .string = input });
    try std.testing.expectEqual(@as(usize, 16), binary.len);
    try std.testing.expectEqualStrings(canonical, (try decode(alloc, 2950, 1, binary)).string);
    try std.testing.expectEqualStrings(canonical, try encode(alloc, .uuid, 0, .{ .string = input }));
    try std.testing.expectError(error.InvalidParameter, decode(alloc, 2950, 0, "not-a-uuid"));
    try std.testing.expectError(error.InvalidParameter, decode(alloc, 2950, 1, binary[0..15]));
}

test "pgwire JSON parameter nesting is bounded independently of frame bytes" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    var bytes: [130]u8 = undefined;
    @memset(bytes[0..65], '[');
    @memset(bytes[65..], ']');
    try std.testing.expectError(error.SqlProgramLimitExceeded, decode(arena.allocator(), 3802, 0, &bytes));
    try std.testing.expectEqualStrings("[{]}", (try decode(arena.allocator(), 3802, 0, "\"[{]}\"")).string);
}

test "pgwire timestamp conversion uses postgres epoch and refuses precision loss" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const alloc = arena.allocator();
    const value = std.json.Value{ .integer = 946684800000000000 };
    try std.testing.expectEqualStrings("2000-01-01 00:00:00+00", try encode(alloc, .datetime, 0, value));
    try std.testing.expectEqualStrings("2000-01-01 00:00:00.123456+00", try encode(alloc, .datetime, 0, .{ .string = "2000-01-01T00:00:00.123456Z" }));
    const binary = try encode(alloc, .datetime, 1, value);
    try std.testing.expectEqual(@as(i64, 0), std.mem.readInt(i64, binary[0..8], .big));
    try std.testing.expectEqual(value.integer, (try decode(alloc, 1184, 1, binary)).integer);
    try std.testing.expectError(error.UnsupportedResultPrecision, encode(alloc, .datetime, 0, .{ .integer = value.integer + 1 }));
    try std.testing.expectEqualStrings("infinity", (try decode(alloc, 1184, 1, &.{ 0x7f, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff })).string);
    var before_epoch: [8]u8 = undefined;
    std.mem.writeInt(i64, &before_epoch, -946684800000001, .big);
    try std.testing.expectEqual(@as(i128, -1000), try timestampNanos(try decode(alloc, 1184, 1, &before_epoch)));
    const high_nanos = std.math.maxInt(u64) / 1000 * 1000;
    const high = try timestampValue(alloc, high_nanos);
    try std.testing.expect(high == .number_string);
    const high_binary = try encode(alloc, .datetime, 1, high);
    try std.testing.expectEqual(@as(i128, high_nanos), try timestampNanos(try decode(alloc, 1184, 1, high_binary)));
    try std.testing.expectError(error.UnsupportedResultPrecision, encode(alloc, .datetime, 1, try timestampValue(alloc, std.math.maxInt(u64))));
}

test "pgwire timestamp codecs match full-domain PostgreSQL fixtures with allocation-free streaming" {
    const Entry = struct { kind: temporal.Kind, binary: []const u8, text: []const u8 };
    const fixture = try std.json.parseFromSlice(struct { entries: []const Entry }, std.testing.allocator, @import("antfly_local_sources").sql_temporal_reference, .{ .ignore_unknown_fields = true });
    defer fixture.deinit();
    const Run = struct {
        fn run(a: std.mem.Allocator, entries: []const Entry) !void {
            const alloc = a;
            var count: usize = 0;
            for (entries) |entry| {
                if (entry.kind != .timestamp_tz) continue;
                count += 1;
                var frame: [8]u8 = undefined;
                const expected = try std.fmt.hexToBytes(&frame, entry.binary);
                const value = try decode(alloc, 1184, 1, expected);
                defer switch (value) {
                    .string, .number_string => |bytes| alloc.free(bytes),
                    else => {},
                };
                const encoded_binary = try encode(alloc, .datetime, 1, value);
                defer alloc.free(encoded_binary);
                try std.testing.expectEqualSlices(u8, expected, encoded_binary);
                const encoded_text = try encode(alloc, .datetime, 0, value);
                defer alloc.free(encoded_text);
                try std.testing.expectEqualStrings(entry.text, encoded_text);
                const canonical = try timestampResult(alloc, .{ .string = entry.text });
                defer switch (canonical) {
                    .string, .number_string => |bytes| alloc.free(bytes),
                    else => {},
                };
                const canonical_binary = try encode(alloc, .datetime, 1, canonical);
                defer alloc.free(canonical_binary);
                try std.testing.expectEqualSlices(u8, expected, canonical_binary);
                try std.testing.expectEqual((try temporal.decode(.timestamp_tz, expected)).timestamp_tz.micros, (try timestampFromValue(value)).micros);
                var none = std.heap.FixedBufferAllocator.init(&.{});
                var storage: [128]u8 = undefined;
                var output = std.Io.Writer.fixed(&storage);
                try encodeColumnInto(none.allocator(), &output, .{ .name = "v", .type = .datetime }, 0, value, entry.text.len);
                try std.testing.expectEqualStrings(entry.text, output.buffered());
                output.end = 0;
                try encodeColumnInto(none.allocator(), &output, .{ .name = "v", .type = .datetime }, 1, value, 8);
                try std.testing.expectEqualSlices(u8, expected, output.buffered());
                output.end = 0;
                try std.testing.expectError(error.ProgramLimitExceeded, encodeColumnInto(none.allocator(), &output, .{ .name = "v", .type = .datetime }, 0, value, entry.text.len - 1));
                try std.testing.expectEqual(@as(usize, 0), output.buffered().len);
                for (0..8) |length| try std.testing.expectError(error.InvalidParameter, decode(alloc, 1184, 1, expected[0..length]));
            }
            try std.testing.expectEqual(@as(usize, 36), count);
        }
    };
    try Run.run(std.testing.allocator, fixture.value.entries);
    try std.testing.checkAllAllocationFailures(std.testing.allocator, Run.run, .{fixture.value.entries});
    var invalid: [8]u8 = undefined;
    std.mem.writeInt(i64, &invalid, temporal.end_timestamp, .big);
    try std.testing.expectError(error.InvalidParameter, decode(std.testing.allocator, 1184, 1, &invalid));
    for ([_]std.json.Value{ .{ .integer = -1 }, .{ .number_string = "946684800000000001" }, .{ .string = "2000-01-01T00:00:00.000000001Z" } }) |value| {
        var none = std.heap.FixedBufferAllocator.init(&.{});
        var storage: [128]u8 = @splat(0xa5);
        var output = std.Io.Writer.fixed(&storage);
        for ([_]u16{ 0, 1 }) |format| {
            try std.testing.expectError(error.UnsupportedResultPrecision, encodeInto(none.allocator(), &output, .datetime, format, value));
            try std.testing.expectEqual(@as(usize, 0), output.buffered().len);
            for (storage) |byte| try std.testing.expectEqual(@as(u8, 0xa5), byte);
        }
    }
}

test "pgwire timestamp streaming throughput uses fixed caller storage without heap" {
    const cases = [_]std.json.Value{
        .{ .integer = 946684800000000000 },
        .{ .integer = -1000 },
        .{ .number_string = "18000000000123456000" },
        .{ .string = "infinity" },
        .{ .string = "0001-01-01 00:00:00+00 BC" },
        .{ .string = "294276-12-31 23:59:59.999999+00" },
    };
    var none = std.heap.FixedBufferAllocator.init(&.{});
    var storage: [128]u8 = undefined;
    var output = std.Io.Writer.fixed(&storage);
    var checksum: u64 = 0;
    const start = std.Io.Clock.now(.awake, std.testing.io).nanoseconds;
    for (0..100_000) |index| {
        for ([_]u16{ 0, 1 }) |format| {
            output.end = 0;
            try encodeInto(none.allocator(), &output, .datetime, format, cases[index % cases.len]);
            checksum +%= output.buffered()[0];
        }
    }
    try std.testing.expect(checksum != 0);
    std.debug.print("pgwire timestamp streaming: values=100000 cell_encodes=200000 buffer_bytes=128 heap_bytes=0 elapsed_ns={}\n", .{std.Io.Clock.now(.awake, std.testing.io).nanoseconds - start});
}

test "pgwire direct cell encoding matches allocated text and binary formats" {
    const a = std.testing.allocator;
    const Case = struct { kind: Type, value: std.json.Value };
    for ([_]Case{
        .{ .kind = .integer, .value = .{ .integer = 9007199254740993 } },
        .{ .kind = .number, .value = .{ .number_string = "1.0000000000000001" } },
        .{ .kind = .boolean, .value = .{ .bool = false } },
        .{ .kind = .string, .value = .{ .string = "native row" } },
        .{ .kind = .json, .value = .null },
        .{ .kind = .uuid, .value = .{ .string = "A0EEBC99-9C0B-4EF8-BB6D-6BB9BD380A11" } },
        .{ .kind = .datetime, .value = .{ .integer = 946684800123456000 } },
    }) |case| for ([_]u16{ 0, 1 }) |format| {
        const expected = try encode(a, case.kind, format, case.value);
        defer a.free(expected);
        var out = std.Io.Writer.Allocating.init(a);
        defer out.deinit();
        try encodeInto(a, &out.writer, case.kind, format, case.value);
        try std.testing.expectEqualSlices(u8, expected, out.written());
    };
}

test "pgwire JSONB parameter admission shares scalar and array domain errors" {
    const a = std.testing.allocator;
    const sources = @import("antfly_local_sources");
    for ([_]struct { input: []const u8, code: []const u8 }{
        .{ .input = "1e131072", .code = "22003" },
        .{ .input = "0e-16384", .code = "22003" },
        .{ .input = "{\"k\":1e131072,\"k\":2}", .code = "22003" },
        .{ .input = "{\"k\":\"\\u0000\",\"k\":2}", .code = "22P05" },
        .{ .input = "01", .code = "22P02" },
    }) |entry| for ([_]u16{ 0, 1 }) |format| {
        var region: std.heap.ArenaAllocator = .init(a);
        defer region.deinit();
        const r = region.allocator();
        var binary: std.Io.Writer.Allocating = .init(r);
        try binary.writer.writeByte(1);
        try binary.writer.writeAll(entry.input);
        const input = if (format == 0) entry.input else binary.written();
        if (decode(r, 3802, format, input)) |_| return error.ExpectedPostgresRejection else |err| try std.testing.expectEqualStrings(entry.code, sources.sql_errors.describe(err).code);
    };
    var region: std.heap.ArenaAllocator = .init(a);
    defer region.deinit();
    const value = try decode(region.allocator(), 3802, 0, "{\"k\":1,\"\\u006b\":1.20}");
    try std.testing.expectEqual(@as(usize, 1), value.object.count());
    try std.testing.expectEqualStrings("1.20", value.object.get("k").?.number_string);
    try std.testing.expectError(error.SqlProtocolViolation, decode(region.allocator(), 3802, 1, ""));
    try std.testing.expectError(error.SqlJsonbUnsupportedVersion, decode(region.allocator(), 3802, 1, "\x02null"));
    try std.testing.expectError(error.SqlInvalidTextRepresentation, decode(region.allocator(), 3802, 1, "\x01"));
    try std.testing.expectError(error.SqlInvalidTextEncoding, decode(region.allocator(), 3802, 1, "\x01\"\xff\""));
}

test "pgwire JSONB array columns emit exact PostgreSQL display and binary payloads" {
    const a = std.testing.allocator;
    const sources = @import("antfly_local_sources");
    var region: std.heap.ArenaAllocator = .init(a);
    defer region.deinit();
    const owned = region.allocator();
    // Independently captured in sql_jsonb_array_storage_reference.json.
    const text = "[-2:0]={1.20,\"null\",NULL}";
    const hex = "000000010000000100000eda00000003fffffffe0000000501312e323000000005016e756c6cffffffff";
    var source = try sources.sql_array_text.decode(a, .jsonb, text, .{});
    defer source.deinit();
    const envelope = try sources.sql_array_wire.toJsonLeaky(owned, source.value, .{});
    const column: Column = .{ .name = "j", .type = .array, .element_type = .jsonb };
    try std.testing.expectEqual(@as(u32, 3807), try columnOid(column));
    const bytes = try a.alloc(u8, hex.len / 2);
    defer a.free(bytes);
    _ = try std.fmt.hexToBytes(bytes, hex);
    for ([_]u16{ 0, 1 }) |format| {
        const expected = if (format == 0) text else bytes;
        var actual: std.Io.Writer.Allocating = .init(a);
        defer actual.deinit();
        var canceled: WorkContext = .{ .alloc = a, .failure = error.QueryCanceled };
        try std.testing.expectError(error.QueryCanceled, encodeColumnWithContext(a, &actual.writer, column, format, envelope, expected.len, &canceled));
        try std.testing.expectError(error.QueryCanceled, encodeCellWithContext(a, &actual.writer, column, format, .{ .value = .null, .sql_null = false, .array = &source.value }, expected.len, &canceled));
        try std.testing.expectEqual(@as(usize, 0), actual.written().len);
        try encodeColumnInto(a, &actual.writer, column, format, envelope, expected.len);
        try std.testing.expectEqualSlices(u8, expected, actual.written());
        actual.writer.end = 0;
        try std.testing.expectError(error.SqlProgramLimitExceeded, encodeColumnInto(a, &actual.writer, column, format, envelope, expected.len - 1));
        try std.testing.expectEqual(@as(usize, 0), actual.written().len);
    }
}

test "pgwire array columns retain element OIDs and lossless text and binary payloads" {
    const sources = @import("antfly_local_sources");
    const a = std.testing.allocator;
    const Case = struct { kind: sources.sql_array_value.ElementType, oid: u32, input: []const u8 };
    for ([_]Case{
        .{ .kind = .text, .oid = 1009, .input = "[0:2]={\"NULL\",NULL,\"a\\\"b\\\\c\"}" },
        .{ .kind = .int16, .oid = 1005, .input = "{-32768,NULL,32767}" },
        .{ .kind = .int32, .oid = 1007, .input = "{-2147483648,NULL,2147483647}" },
        .{ .kind = .int64, .oid = 1016, .input = "{-9223372036854775808,NULL,9223372036854775807}" },
        .{ .kind = .float32, .oid = 1021, .input = "{NaN,Infinity,-Infinity,NULL,1.5}" },
        .{ .kind = .float64, .oid = 1022, .input = "{NaN,Infinity,-Infinity,NULL,1.5}" },
        .{ .kind = .boolean, .oid = 1000, .input = "{t,NULL,f}" },
        .{ .kind = .uuid, .oid = 2951, .input = "{a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11,NULL}" },
        .{ .kind = .jsonb, .oid = 3807, .input = "{\"null\",NULL,\"{\\\"x\\\":[1,2]}\"}" },
    }) |case| {
        var owner: std.heap.ArenaAllocator = .init(a);
        defer owner.deinit();
        var value = try sources.sql_array_text.decode(a, case.kind, case.input, .{});
        defer value.deinit();
        const envelope = try sources.sql_array_wire.toJsonLeaky(owner.allocator(), value.value, .{});
        const column: Column = .{ .name = "items", .type = .array, .element_type = case.kind };
        try std.testing.expectEqual(case.oid, try columnOid(column));
        try std.testing.expectEqual(case.oid, try parameterOid(try parameterFromOid(case.oid)));
        for ([_]u16{ 0, 1 }) |format| {
            var expected: std.Io.Writer.Allocating = .init(a);
            defer expected.deinit();
            if (format == 0) try sources.sql_array_text.encode(a, value.value, &expected.writer, .{}) else try sources.sql_array_binary.encode(a, value.value, &expected.writer, .{});
            const parameter = try decode(owner.allocator(), case.oid, format, expected.written());
            var parameter_view = try sources.sql_array_wire.decode(a, case.kind, parameter, .{});
            defer parameter_view.deinit();
            var parameter_wire: std.Io.Writer.Allocating = .init(a);
            defer parameter_wire.deinit();
            if (format == 0) try sources.sql_array_text.encode(a, parameter_view.value, &parameter_wire.writer, .{}) else try sources.sql_array_binary.encode(a, parameter_view.value, &parameter_wire.writer, .{});
            try std.testing.expectEqualSlices(u8, expected.written(), parameter_wire.written());
            var actual: std.Io.Writer.Allocating = .init(a);
            defer actual.deinit();
            try encodeColumnInto(a, &actual.writer, column, format, envelope, 8 * 1024 * 1024);
            try std.testing.expectEqualSlices(u8, expected.written(), actual.written());
            actual.writer.end = 0;
            try std.testing.expectError(error.InvalidResult, encodeColumnInto(a, &actual.writer, .{ .name = "items", .type = .array }, format, envelope, 1024));
            try std.testing.expectEqual(@as(usize, 0), actual.written().len);
            try std.testing.expectError(error.SqlProgramLimitExceeded, encodeColumnInto(a, &actual.writer, column, format, envelope, 1));
            try std.testing.expectEqual(@as(usize, 0), actual.written().len);
        }
    }
    try std.testing.expectError(error.UnsupportedParameterType, oid(.array));
    try std.testing.expectError(error.InvalidResult, columnOid(.{ .name = "missing", .type = .array }));
    try std.testing.expectEqual(Type.array, try fromOid(1016));
}

test "pgwire native array encoding avoids JSON conversion workspace" {
    const a = std.testing.allocator;
    const sources = @import("antfly_local_sources");
    const elements = try a.alloc(sources.sql_array_value.Element, 4096);
    defer a.free(elements);
    for (elements, 0..) |*element, i| element.* = .{ .value = if (i % 17 == 0) .null else .{ .integer = @intCast(i) }, .sql_null = i % 17 == 0 };
    const array: sources.sql_array_value.Value = .{ .element_type = .int64, .dimensions = &.{.{ .length = @intCast(elements.len), .lower = -7 }}, .elements = elements };
    const column: Column = .{ .name = "a", .type = .array, .element_type = .int64 };
    const Counter = sources.storage_lite_test_allocator.BudgetAllocator;
    var peaks: [2]usize = undefined;
    var calls: [2]usize = undefined;
    var hashes: [2]u64 = undefined;
    for (0..2) |mode| {
        var measured: Counter = .{ .backing = a };
        var output: std.Io.Writer.Allocating = .init(measured.allocator());
        {
            var arena = std.heap.ArenaAllocator.init(measured.allocator());
            defer arena.deinit();
            if (mode == 0) {
                const envelope = try sources.sql_array_wire.toJsonLeaky(arena.allocator(), array, .{});
                try encodeColumnInto(arena.allocator(), &output.writer, column, 1, envelope, 8 * 1024 * 1024);
            } else {
                try encodeCellInto(arena.allocator(), &output.writer, column, 1, .{ .array = &array, .sql_null = false }, 8 * 1024 * 1024);
                const cold = measured.alloc_calls;
                for (0..300) |_| {
                    output.writer.end = 0;
                    try encodeCellInto(arena.allocator(), &output.writer, column, 1, .{ .array = &array, .sql_null = false }, 8 * 1024 * 1024);
                }
                try std.testing.expectEqual(cold, measured.alloc_calls);
            }
            hashes[mode] = std.hash.Wyhash.hash(0, output.written());
            peaks[mode] = measured.peak;
            calls[mode] = measured.alloc_calls;
        }
        output.deinit();
        try std.testing.expectEqual(@as(usize, 0), measured.live);
    }
    try std.testing.expectEqual(hashes[0], hashes[1]);
    try std.testing.expect(peaks[1] < peaks[0]);
    try std.testing.expect(calls[1] < calls[0]);
    std.debug.print("PGWIRE_NATIVE_ARRAY elements=4096 before_peak={d} after_peak={d} before_allocations={d} after_allocations={d} warm_repetitions=300 warm_allocations=0\n", .{ peaks[0], peaks[1], calls[0], calls[1] });
}

test "pgwire native parameter decoding keeps arrays NUMERIC and JSON null typed" {
    const Probe = struct {
        fn run(a: std.mem.Allocator) !void {
            var arena = std.heap.ArenaAllocator.init(a);
            defer arena.deinit();
            const owned = arena.allocator();
            const array = try decodeNative(owned, 1016, 0, "[-1:1]={9007199254740993,NULL,-7}");
            try std.testing.expectEqual(@as(i64, 9007199254740993), array.array.?.flatCell(0).value.integer);
            try std.testing.expect(array.array.?.flatCell(1).sql_null);
            try std.testing.expectEqual(@as(i32, -1), array.array.?.dimensions[0].lower);
            const number = try decodeNative(owned, 1700, 0, "9007199254740993.1200");
            try std.testing.expect(number.numeric != null and number.value == .null and !number.sql_null);
            const json = try decodeNative(owned, 3802, 1, "\x01null");
            try std.testing.expect(json.value == .null and !json.sql_null);
            var bytes: std.Io.Writer.Allocating = .init(owned);
            @import("antfly_local_sources").sql_array_binary.encode(owned, array.array.?.*, &bytes.writer, .{}) catch |err| return if (err == error.WriteFailed) error.OutOfMemory else err;
            const binary = try decodeNative(owned, 1016, 1, bytes.written());
            var work: @import("antfly_local_sources").sql_array_value.Budget = .{};
            try std.testing.expectEqual(std.math.Order.eq, try array.array.?.compare(binary.array.?.*, &work));
            bytes.writer.end = 0;
            var context: @import("antfly_local_sources").sql_numeric_value.Context = .{ .alloc = owned };
            @import("antfly_local_sources").sql_numeric_binary.encode(&context, number.numeric.?.*, &bytes.writer) catch |err| return if (err == error.WriteFailed) error.OutOfMemory else err;
            const binary_number = try decodeNative(owned, 1700, 1, bytes.written());
            try std.testing.expectEqual(std.math.Order.eq, try @import("antfly_local_sources").sql_scalar.compareDatums(number, binary_number));
        }
    };
    var stable: @import("antfly_local_sources").storage_lite_test_allocator.NoResizeAllocator = .{ .backing = std.testing.allocator };
    try std.testing.checkAllAllocationFailures(stable.allocator(), Probe.run, .{});
}

test "pgwire native parameter decoding avoids public array envelope allocations" {
    const a = std.testing.allocator;
    const src = @import("antfly_local_sources");
    const test_alloc = src.storage_lite_test_allocator;
    const elements = try a.alloc(src.sql_array_value.Element, 32768);
    defer a.free(elements);
    @memset(elements, .json(.{ .integer = 42 }));
    const array: src.sql_array_value.Value = .{ .element_type = .int64, .dimensions = &.{.{ .length = 32768 }}, .elements = elements };
    var wire_bytes: std.Io.Writer.Allocating = .init(a);
    defer wire_bytes.deinit();
    try src.sql_array_binary.encode(a, array, &wire_bytes.writer, .{});
    var peaks: [2]usize = undefined;
    for ([_]bool{ false, true }, &peaks) |native, *peak| {
        var nr: test_alloc.NoResizeAllocator = .{ .backing = a };
        var budget: test_alloc.BudgetAllocator = .{ .backing = nr.allocator() };
        {
            var arena = std.heap.ArenaAllocator.init(budget.allocator());
            defer arena.deinit();
            if (native) {
                const result = try decodeNative(arena.allocator(), 1016, 1, wire_bytes.written());
                try std.testing.expectEqual(@as(usize, 32768), result.array.?.cardinality());
            } else {
                const result = try decode(arena.allocator(), 1016, 1, wire_bytes.written());
                try std.testing.expectEqual(@as(usize, 32768), result.object.get("values").?.array.items.len);
            }
            peak.* = budget.peak;
        }
        try std.testing.expectEqual(@as(usize, 0), budget.live);
    }
    try std.testing.expect(peaks[1] < peaks[0] / 2);
    std.debug.print("PGWIRE_NATIVE_PARAMETERS public_peak={d} native_peak={d}\n", .{ peaks[0], peaks[1] });
}

test "pgwire native scalar float parameters roundtrip through typed frames in text and binary" {
    const src = @import("antfly_local_sources");
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    for ([_]u32{ 700, 701 }) |type_oid| for ([_][]const u8{ "1.25", "NaN", "Infinity", "-Infinity" }) |input| {
        const parameter = try parameterFromOid(type_oid);
        const cell = try decodeNative(arena.allocator(), type_oid, 0, input);
        var frame = try src.sql_parameter_frame.Frame.prepare(a, &.{.{ .kind = .number, .element_type = parameter.element_type }}, &.{.{ .datum = cell }}, .{});
        defer frame.deinit();
        var output: std.Io.Writer.Allocating = .init(arena.allocator());
        try encodeCellInto(arena.allocator(), &output.writer, .{ .name = "n", .type = .number, .element_type = parameter.element_type }, 1, .{ .value = frame.values[0].value, .sql_null = frame.values[0].sql_null }, 1024);
        const binary_cell = try decodeNative(arena.allocator(), type_oid, 1, output.written());
        try std.testing.expectEqual(std.math.Order.eq, try src.sql_scalar.compareDatums(frame.values[0], binary_cell));
    };
}

test "pgwire encoded JSONB cells canonicalize text binary and preserve quotas and writer failures" {
    const input = "{\"x\":[9007199254740993,true,null],\"s\":\"é\\n\"}";
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const parsed = try std.json.parseFromSliceLeaky(std.json.Value, arena.allocator(), input, .{ .parse_numbers = false });
    const column: Column = .{ .name = "j", .type = .json };
    for ([_]u16{ 0, 1 }) |format| {
        var expected_bytes: [256]u8 = undefined;
        var expected: std.Io.Writer = .fixed(&expected_bytes);
        try encodeColumnInto(arena.allocator(), &expected, column, format, parsed, 256);
        var actual_bytes: [256]u8 = undefined;
        var actual: std.Io.Writer = .fixed(&actual_bytes);
        try encodeCellInto(std.testing.allocator, &actual, column, format, .{ .json_bytes = input, .sql_null = false }, 256);
        try std.testing.expectEqualSlices(u8, expected.buffered(), actual.buffered());
        const Check = struct {
            fn run(allocator: std.mem.Allocator, mode: u16, raw: []const u8, wanted: []const u8) !void {
                var storage: [256]u8 = undefined;
                var output: std.Io.Writer = .fixed(&storage);
                try encodeCellInto(allocator, &output, .{ .name = "j", .type = .json }, mode, .{ .json_bytes = raw, .sql_null = false }, storage.len);
                try std.testing.expectEqualSlices(u8, wanted, output.buffered());
            }
        };
        try std.testing.checkAllAllocationFailures(std.testing.allocator, Check.run, .{ format, input, expected.buffered() });
        var denied: std.Io.Writer = .fixed(&.{});
        try std.testing.expectError(error.ProgramLimitExceeded, encodeCellInto(std.testing.allocator, &denied, column, format, .{ .json_bytes = input, .sql_null = false }, actual.end - 1));
        try std.testing.expectEqual(@as(usize, 0), denied.end);
        try std.testing.expectError(error.WriteFailed, encodeCellInto(std.testing.allocator, &denied, column, format, .{ .json_bytes = input, .sql_null = false }, 256));
    }
}

test "pgwire frozen JSONB cells stream exact values directly with bounded output and no scratch allocation" {
    const sources = @import("antfly_local_sources");
    var source = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer source.deinit();
    const a = source.allocator();
    const input = "{\"x\":[9007199254740993,1.25,true,null],\"s\":\"é\\n\"}";
    const root = try std.json.parseFromSliceLeaky(std.json.Value, a, input, .{ .parse_numbers = false });
    const wire = try sources.sql_spill.encodeColumnarBlockVersionAlloc(a, &.{.{ .values = &.{sources.sql_scalar.Datum.json(root)}, .keys = &.{}, .ordinal = 0 }}, 1 << 20, .v2);
    const block = try sources.sql_spill.decodeColumnarBlockForForwarding(a, std.testing.allocator, wire, 1 << 20);
    defer block.deinit();
    const frozen = (try block.frozenJson(0, 0, false)).?;
    var scratch = std.heap.FixedBufferAllocator.init(&.{});
    const column: Column = .{ .name = "j", .type = .json };
    for ([_]u16{ 0, 1 }) |format| {
        var expected_bytes: [256]u8 = undefined;
        var expected: std.Io.Writer = .fixed(&expected_bytes);
        try encodeColumnInto(a, &expected, column, format, root, 256);
        var output_bytes: [256]u8 = undefined;
        var output: std.Io.Writer = .fixed(&output_bytes);
        try encodeCellInto(scratch.allocator(), &output, column, format, .{ .frozen_json = frozen, .sql_null = false }, 256);
        try std.testing.expectEqualSlices(u8, expected.buffered(), output.buffered());
        const length = output.end;
        output.end = 0;
        try std.testing.expectError(error.ProgramLimitExceeded, encodeCellInto(scratch.allocator(), &output, column, format, .{ .frozen_json = frozen, .sql_null = false }, length - 1));
        var denied: std.Io.Writer = .fixed(&.{});
        try std.testing.expectError(error.WriteFailed, encodeCellInto(scratch.allocator(), &denied, column, format, .{ .frozen_json = frozen, .sql_null = false }, 256));
        try std.testing.expectError(error.InvalidResult, encodeCellInto(scratch.allocator(), &denied, column, format, .{ .frozen_json = frozen, .json_bytes = "{}", .sql_null = false }, 256));
    }
    std.debug.print("PGWIRE_FROZEN_STREAM formats=2 scratch_allocations=0 identical_frames=true\n", .{});
}

test "pgwire ranges retain PostgreSQL OIDs canonical text binary bytes and owned frames" {
    const src = @import("antfly_local_sources");
    const ranges = src.sql_range_value;
    const Entry = struct { kind: ranges.Kind, input: []const u8, sqlstate: ?[]const u8, text: ?[]const u8 = null, binary: ?[]const u8 = null };
    const a = std.testing.allocator;
    var reference = try std.json.parseFromSlice(struct { entries: []const Entry }, a, src.sql_parity_fixtures.range_reference, .{ .ignore_unknown_fields = true });
    defer reference.deinit();
    for (reference.value.entries) |entry| {
        if (entry.sqlstate != null) continue;
        var arena = std.heap.ArenaAllocator.init(a);
        defer arena.deinit();
        const alloc = arena.allocator();
        const descriptor = try parameterFromOid(entry.kind.oid());
        try std.testing.expectEqual(entry.kind.oid(), try parameterOid(descriptor));
        const column: Column = .{ .name = "range", .type = ranges.typeFromKind(Type, entry.kind) };
        try std.testing.expectEqual(entry.kind.oid(), try columnOid(column));
        try std.testing.expectEqual(@as(i16, -1), columnTypeSize(column));
        const bytes = try alloc.alloc(u8, entry.binary.?.len / 2);
        _ = try std.fmt.hexToBytes(bytes, entry.binary.?);
        for ([_]u16{ 0, 1 }) |format| {
            const value = try decodeNative(alloc, entry.kind.oid(), format, if (format == 0) entry.input else bytes);
            try std.testing.expectEqual(entry.kind, value.range().?.kind);
            var frame = try src.sql_parameter_frame.Frame.prepare(a, &.{descriptor}, &.{.{ .datum = value }}, .{});
            defer frame.deinit();
            for ([_]u16{ 0, 1 }) |output_format| {
                var output: std.Io.Writer.Allocating = .init(a);
                defer output.deinit();
                const expected = if (output_format == 0) entry.text.? else bytes;
                try encodeCellInto(a, &output.writer, column, output_format, .{ .range = frame.values[0].range(), .sql_null = false }, expected.len);
                try std.testing.expectEqualSlices(u8, expected, output.written());
            }
        }
    }
}

test "SQL named enum pgwire identities text binary and COPY share immutable typed labels" {
    const a = std.testing.allocator;
    const scalar = @import("antfly_local_sources").sql_scalar;
    var definition = try scalar.EnumTypes.Owned.create(a, &.{ "z", "a", "" });
    defer definition.deinit();
    const record: scalar.EnumTypes.Record = .{ .identity = try scalar.EnumTypes.Identity.init(7, 2, 1, @splat(3)), .definition = definition.definition, .owner = .auth_disabled };
    var view = try scalar.EnumValues.View.init(a, record);
    defer view.deinit(a);
    const descriptor: Parameter = .{ .kind = .enumeration, .enum_view = &view };
    const column: Column = .{ .name = "state", .type = .enumeration, .enum_view = &view };
    try std.testing.expectEqual(record.identity.oid, try parameterOid(descriptor));
    try std.testing.expectEqual(record.identity.oid, try columnOid(column));
    try std.testing.expectEqual(@as(i16, 4), columnTypeSize(column));
    try std.testing.expectError(error.UnsupportedParameterType, oid(.enumeration));
    for ([_][]const u8{ "z", "a", "" }) |label| for ([_]u16{ 0, 1 }) |format| {
        var arena = std.heap.ArenaAllocator.init(a);
        defer arena.deinit();
        var parent: @import("antfly_local_sources").sql_numeric_value.Context = .{ .alloc = arena.allocator() };
        const input = try decodeNativeDescriptor(arena.allocator(), descriptor, format, label, &parent);
        try std.testing.expect(input.enumeration().? != try view.input(label));
        try std.testing.expectEqualStrings(label, input.enumeration().?.text);
        var output: std.Io.Writer.Allocating = .init(a);
        defer output.deinit();
        try encodeCellInto(arena.allocator(), &output.writer, column, format, .{ .enumeration = input.enumeration(), .sql_null = false }, 63);
        try std.testing.expectEqualStrings(label, output.written());
        var none = std.heap.FixedBufferAllocator.init(&.{});
        const copied = try decodeColumnNative(none.allocator(), column, format, label);
        try std.testing.expect(copied.enumeration().? == try view.input(label));
    };
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    var parent: @import("antfly_local_sources").sql_numeric_value.Context = .{ .alloc = arena.allocator() };
    try std.testing.expectError(error.SqlInvalidTextRepresentation, decodeNativeDescriptor(arena.allocator(), descriptor, 1, "Z", &parent));
    var out: std.Io.Writer.Allocating = .init(a);
    defer out.deinit();
    try std.testing.expectError(error.ProgramLimitExceeded, encodeCellInto(a, &out.writer, column, 1, .{ .enumeration = try view.input("z"), .sql_null = false }, 0));
    try std.testing.expectError(error.InvalidResult, encodeCellInto(a, &out.writer, .{ .name = "text", .type = .string }, 0, .{ .enumeration = try view.input("z"), .sql_null = false }, 63));
}

test "pgwire SQL domain retained metadata owns contracts and separates logical OIDs from physical codecs" {
    const a = std.testing.allocator;
    const local = @import("antfly_local_sources");
    var owner = std.heap.ArenaAllocator.init(a);
    defer owner.deinit();
    const retained = owner.allocator();
    const identity = try local.sql_catalog.named_types.Identity.init(7, 2, 1, @splat(8));
    const columns = build: {
        var registry = try local.sql_catalog.domain_values.Registry.init(a, &.{.{ .identity = identity, .owner = .auth_disabled, .definition = .{ .domain = .{ .base = .{ .builtin = .int32 }, .not_null = true } } }});
        defer registry.deinit();
        break :build try @import("backend.zig").cloneColumnsLeaky(retained, &.{.{ .name = "n", .type = .integer, .element_type = .int32, .domain_view = &registry.byId(7).?.executable.?.domain }});
    };
    const column = columns[0];
    try std.testing.expectEqual(@as(u32, 23), try columnOid(column));
    const descriptor = try parameterFromColumn(column);
    try std.testing.expectEqual(identity.oid, try parameterOid(descriptor));
    try std.testing.expect(!@import("backend.zig").sameColumnType(column, .{ .name = "n", .type = .integer, .element_type = .int32 }));
    var bytes: [4]u8 = undefined;
    std.mem.writeInt(i32, &bytes, 42, .big);
    var work: local.sql_numeric_value.Context = .{ .alloc = retained };
    const value = try decodeNativeDescriptor(retained, descriptor, 1, &bytes, &work);
    try std.testing.expectEqual(@as(i64, 42), value.value.integer);
    var output: std.Io.Writer.Allocating = .init(a);
    defer output.deinit();
    try encodeColumnInto(retained, &output.writer, column, 1, .{ .integer = 42 }, 4);
    try std.testing.expectEqualSlices(u8, &bytes, output.written());
    var frame = try local.sql_parameter_frame.Frame.prepare(a, &.{descriptor}, &.{.{ .datum = value }}, .{});
    defer frame.deinit();
    try std.testing.expectEqual(@as(i64, 42), frame.values[0].value.integer);
    try std.testing.expectError(error.SqlNotNullViolation, local.sql_parameter_frame.Frame.prepare(a, &.{descriptor}, &.{.{ .datum = .{} }}, .{}));
}

test "pgwire bytea parameters and result cells preserve opaque binary and canonical hex" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const alloc = arena.allocator();
    try std.testing.expectEqual(@as(u32, 17), try parameterOid(try parameterFromOid(17)));
    try std.testing.expectEqual(@as(u32, 17), try columnOid(.{ .name = "bytes", .type = .bytea }));
    const raw = "\x00\xff\x80hi";
    for ([_][]const u8{ "\x00", "\xff" }) |invalid| try std.testing.expectError(error.SqlInvalidCharacterEncoding, decodeNative(alloc, 17, 0, invalid));
    var quota: @import("antfly_local_sources").sql_numeric_value.Context = .{ .alloc = std.testing.failing_allocator, .max_input_bytes = 1 };
    try std.testing.expectError(error.SqlProgramLimitExceeded, decodeNativeWithContext(std.testing.failing_allocator, 17, 1, raw, &quota));
    try std.testing.expectError(error.SqlProgramLimitExceeded, quota.charge(0));
    for ([_]u16{ 0, 1 }) |format| {
        const input = try decodeNative(alloc, 17, format, if (format == 0) "\\x00ff806869" else raw);
        try std.testing.expectEqualSlices(u8, raw, input.bytes().?);
        const json = try decode(a, 17, format, if (format == 0) "\\x00ff806869" else raw);
        defer a.free(json.string);
        try std.testing.expectEqualStrings("\\x00ff806869", json.string);
        const encoded = try encode(a, .bytea, format, json);
        defer a.free(encoded);
        try std.testing.expectEqualSlices(u8, if (format == 0) "\\x00ff806869" else raw, encoded);
        var out: std.Io.Writer.Allocating = .init(a);
        defer out.deinit();
        try encodeCellInto(alloc, &out.writer, .{ .name = "bytes", .type = .bytea }, format, .{ .bytea = input.bytes().?, .sql_null = false }, 64);
        try std.testing.expectEqualSlices(u8, if (format == 0) "\\x00ff806869" else raw, out.written());
        try std.testing.expectError(error.ProgramLimitExceeded, encodeCellInto(alloc, &out.writer, .{ .name = "bytes", .type = .bytea }, format, .{ .bytea = input.bytes().?, .sql_null = false }, 1));
    }
}

test "pgwire void OID and zero byte text binary results preserve nonnull identity" {
    const a = std.testing.allocator;
    const scalar = @import("antfly_local_sources").sql_scalar;
    try std.testing.expectEqual(Type.void, try fromOid(2278));
    try std.testing.expectEqual(@as(u32, 2278), try parameterOid(try parameterFromOid(2278)));
    try std.testing.expectEqual(@as(i16, 4), typeSize(.void));
    var none = std.heap.FixedBufferAllocator.init(&.{});
    for ([_]u16{ 0, 1 }) |format| {
        const datum = try decodeNative(none.allocator(), 2278, format, if (format == 0) "ignored" else "");
        try std.testing.expect(datum.isVoid() and !datum.sql_null);
        var output: std.Io.Writer = .fixed(&.{});
        try encodeInto(none.allocator(), &output, .void, format, datum.value);
        try encodeCellInto(none.allocator(), &output, .{ .name = "v", .type = .void }, format, .{ .value = datum.value, .sql_null = false }, 0);
        try std.testing.expectEqual(@as(usize, 0), output.buffered().len);
        const encoded = try encode(a, .void, format, scalar.Datum.voidValue().value);
        defer a.free(encoded);
        try std.testing.expectEqual(@as(usize, 0), encoded.len);
        try std.testing.expectError(error.InvalidResult, encodeInto(none.allocator(), &output, .void, format, .{ .string = "x" }));
    }
    try std.testing.expectError(error.InvalidSqlBinaryRepresentation, decodeNative(none.allocator(), 2278, 1, "x"));
    try std.testing.expectError(error.SqlInvalidCharacterEncoding, decodeNative(none.allocator(), 2278, 0, "\xff"));
}
