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

//! Lossless ordinal SQL-array envelope. Element type belongs to the bound
//! column descriptor, never to JSON shape inference. Values are flat row-major
//! cells; dimensions and SQL NULL flags are authoritative. SQL NULL arrays
//! remain outer null cells, not this non-NULL envelope.
const std = @import("std");
const record_reader = @import("antfly-json").records;
const arrays = @import("value.zig");
const casts = @import("../builtin_cast.zig");
const operators = @import("../operators.zig");
const MemoryBudget = @import("../memory_budget.zig");
const wire_output = @import("output.zig");
const A = std.mem.Allocator;
const Json = std.json.Value;
pub const Options = struct {
    values: arrays.Limits = .{},
    wire_bytes: usize = 8 * 1024 * 1024,
    /// Optional enclosing row/program identity. Reported admission work is
    /// already charged to this context and must not be charged again.
    context: ?*@import("../numeric/value.zig").Context = null,
    fn limit(self: Options) anyerror {
        return if (self.context) |context| context.limit() else error.SqlProgramLimitExceeded;
    }
};
pub const Decoded = struct { value: arrays.Value, work: usize, wire_bytes: usize };
pub const Admission = struct { work: usize, wire_bytes: usize };

pub const Inspection = struct {
    dimensions: [6]arrays.Dimension,
    rank: usize,
    values: []const Json,
    nulls: []const Json,
    admission: Admission,
    /// Exact prepared footprint from the existing admission walk. NUMERIC
    /// limbs are measured later, after their bounded parser owns them.
    prepared_footprint: ?usize = null,
};

const View = struct {
    value: arrays.Value,
    pub fn jsonStringify(self: View, writer: anytype) !void {
        try writer.beginObject();
        try writer.objectField("dimensions");
        try writer.beginArray();
        for (self.value.dimensions) |dimension| try writer.write(.{ .length = dimension.length, .lower_bound = dimension.lower });
        try writer.endArray();
        try writer.objectField("values");
        try writer.beginArray();
        for (0..self.value.cardinality()) |array_cell_0| {
            const element = self.value.flatCell(array_cell_0);
            if (element.sql_null) {
                try writer.write(null);
            } else switch (self.value.element_type) {
                .numeric => try writer.write(@import("../scalar.zig").NumericJsonText{ .value = element.numeric.? }),
                .int16, .int32, .int64 => {
                    var buffer: [20]u8 = undefined;
                    try writer.write(std.fmt.bufPrint(&buffer, "{d}", .{element.value.integer}) catch unreachable);
                },
                .float32, .float64 => {
                    const number = element.value.float;
                    if (std.math.isFinite(number)) try writer.write(number) else try writer.write(if (std.math.isNan(number)) "NaN" else if (number < 0) "-Infinity" else "Infinity");
                },
                else => try writer.write(element.value),
            }
        }
        try writer.endArray();
        try writer.objectField("sql_nulls");
        try writer.beginArray();
        for (0..self.value.cardinality()) |index| try writer.write(self.value.flatCell(index).sql_null);
        try writer.endArray();
        try writer.endObject();
    }
};

/// All validation/admission precedes destination writes. Counting and emission
/// share one view, avoiding per-element JSON serialization/parse allocations.
const PreparedOutput = struct {
    size: usize,
    work: arrays.Budget,
};

fn prepareOutput(value: arrays.Value, options: Options) !PreparedOutput {
    if (options.context) |context| try context.charge(0);
    var work: arrays.Budget = .{ .remaining = options.values.work, .shared = options.context };
    const canonical = try value.validateWithBudget(options.values, &work);
    if (canonical.dimensions.len != value.dimensions.len) return error.InvalidSqlArrayShape;
    const size = try countJson(View{ .value = value }, &work, options.wire_bytes);
    return .{ .size = size, .work = work };
}

fn countJson(value: anytype, work: *arrays.Budget, wire_bytes: usize) !usize {
    var size: std.Io.Writer.Discarding = .init(&.{});
    var counting: arrays.Budget = .{ .remaining = @min(work.remaining, wire_bytes), .shared = work.shared };
    const before = counting.remaining;
    var writer: wire_output.Writer = undefined;
    writer.init(&size.writer, &counting);
    std.json.Stringify.value(value, .{}, &writer.writer) catch |err| return writer.failure orelse err;
    writer.writer.flush() catch |err| return writer.failure orelse err;
    work.remaining -= before - counting.remaining;
    return @intCast(size.count);
}

fn emitOutput(value: arrays.Value, target: *std.Io.Writer, emission: *wire_output.Emission) !void {
    var writer: wire_output.Writer = undefined;
    writer.init(target, &emission.work);
    std.json.Stringify.value(View{ .value = value }, .{}, &writer.writer) catch |err| return writer.failure orelse err;
    writer.writer.flush() catch |err| return writer.failure orelse err;
}

pub fn encode(value: arrays.Value, writer: *std.Io.Writer, options: Options) !void {
    var prepared = try prepareOutput(value, options);
    var emission: wire_output.Emission = undefined;
    try emission.init(&prepared.work, prepared.size);
    try emitOutput(value, writer, &emission);
}

/// Exact one-allocation output for owners which need retained bytes. Unlike a
/// growing writer, allocation failures retain their allocator error identity.
pub fn encodeAlloc(a: A, value: arrays.Value, options: Options) ![]u8 {
    var prepared = try prepareOutput(value, options);
    var emission: wire_output.Emission = undefined;
    try emission.init(&prepared.work, prepared.size);
    const bytes = try a.alloc(u8, prepared.size);
    errdefer a.free(bytes);
    var writer: std.Io.Writer = .fixed(bytes);
    try emitOutput(value, &writer, &emission);
    std.debug.assert(writer.end == bytes.len);
    return bytes;
}

/// Direct ordinal JSON materialization for result owners. There is no
/// stringify/parse round trip. The caller owns a bounded region and discards
/// it on failure; all retained payloads and managed-array allocators are owned.
pub fn toJsonLeaky(a: A, value: arrays.Value, options: Options) !Json {
    var prepared = try prepareOutput(value, options);
    const work = &prepared.work;
    var copying: wire_output.Emission = undefined;
    try copying.init(work, prepared.size);
    const axes = try a.alloc(Json, value.dimensions.len);
    for (value.dimensions, axes) |dimension, *axis| {
        try copying.work.consume(1);
        var object: std.json.ObjectMap = .empty;
        try object.put(a, "length", .{ .integer = dimension.length });
        try object.put(a, "lower_bound", .{ .integer = dimension.lower });
        axis.* = .{ .object = object };
    }
    const values = try a.alloc(Json, value.cardinality());
    const nulls = try a.alloc(Json, value.cardinality());
    for (0..value.cardinality(), values, nulls) |array_cell_0, *out, *flag| {
        const cell = value.flatCell(array_cell_0);
        try copying.work.consume(1);
        flag.* = .{ .bool = cell.sql_null };
        out.* = if (cell.sql_null) .null else switch (value.element_type) {
            .numeric => numeric: {
                var ctx = work.numericContext(a);
                defer work.remaining = @intCast(ctx.remaining);
                ctx.max_output_bytes = @min(ctx.max_output_bytes, options.wire_bytes);
                break :numeric .{ .string = try @import("../numeric/value.zig").format(&ctx, cell.numeric.?.*) };
            },
            .int16, .int32, .int64 => integer: {
                var buffer: [20]u8 = undefined;
                const bytes = std.fmt.bufPrint(&buffer, "{d}", .{cell.value.integer}) catch unreachable;
                try copying.work.consume(bytes.len);
                break :integer .{ .string = try a.dupe(u8, bytes) };
            },
            .float32, .float64 => if (std.math.isFinite(cell.value.float)) cell.value else .{ .string = if (std.math.isNan(cell.value.float)) "NaN" else if (cell.value.float < 0) "-Infinity" else "Infinity" },
            else => (try (@import("../row_value.zig").Json{ .value = cell.value }).cloneLeaky(a, &copying.work)).value,
        };
    }
    try copying.work.consume(1);
    var envelope: std.json.ObjectMap = .empty;
    try envelope.put(a, "dimensions", .{ .array = std.json.Array.fromOwnedSlice(a, axes) });
    try envelope.put(a, "values", .{ .array = std.json.Array.fromOwnedSlice(a, values) });
    try envelope.put(a, "sql_nulls", .{ .array = std.json.Array.fromOwnedSlice(a, nulls) });
    return .{ .object = envelope };
}

fn arrayField(object: std.json.ObjectMap, name: []const u8) ![]const Json {
    const field = object.get(name) orelse return error.InvalidSqlArrayShape;
    if (field != .array) return error.InvalidSqlArrayShape;
    return field.array.items;
}

fn readElement(kind: arrays.ElementType, raw: Json, sql_null: bool) !arrays.Element {
    if (sql_null) {
        if (raw != .null) return error.InvalidSqlArrayShape;
        return .{};
    }
    return arrays.Element.json(switch (kind) {
        .numeric => unreachable, // Prepared directly into the numeric owner.
        .int16, .int32, .int64 => blk: {
            // Decimal strings are mandatory, even for small values. A JSON
            // number may already have lost precision in an upstream client.
            if (raw != .string) return error.SqlTypeMismatch;
            if (raw.string.len == 0) return error.SqlInvalidTextRepresentation;
            const digits = raw.string[@intFromBool(raw.string[0] == '-')..];
            if (digits.len == 0 or (digits.len > 1 and digits[0] == '0')) return error.SqlInvalidTextRepresentation;
            for (digits) |digit| if (!std.ascii.isDigit(digit)) return error.SqlInvalidTextRepresentation;
            const parsed = std.fmt.parseInt(i64, raw.string, 10) catch |err| return switch (err) {
                error.Overflow => error.SqlNumericOutOfRange,
                else => error.SqlInvalidTextRepresentation,
            };
            var buffer: [20]u8 = undefined;
            const canonical = std.fmt.bufPrint(&buffer, "{d}", .{parsed}) catch unreachable;
            if (!std.mem.eql(u8, canonical, raw.string)) return error.SqlInvalidTextRepresentation;
            break :blk .{ .integer = try casts.checkedInteger(parsed, kind) };
        },
        .float32, .float64 => blk: {
            if (raw == .string and !std.mem.eql(u8, raw.string, "NaN") and !std.mem.eql(u8, raw.string, "Infinity") and !std.mem.eql(u8, raw.string, "-Infinity")) return error.SqlInvalidTextRepresentation;
            if (raw != .string and raw != .float and raw != .integer and raw != .number_string) return error.SqlTypeMismatch;
            break :blk .{ .float = if (kind == .float32) try casts.floatValue(f32, raw) else try casts.floatValue(f64, raw) };
        },
        else => raw,
    });
}

fn dimensionInteger(raw: Json) !i64 {
    return switch (raw) {
        .integer => |number| number,
        .number_string => |text| if (text.len <= 20) std.fmt.parseInt(i64, text, 10) catch error.InvalidSqlArrayShape else error.InvalidSqlArrayShape,
        else => error.InvalidSqlArrayShape,
    };
}

/// The caller owns a bounded allocation region and discards it on failure.
/// An allocation-free validation pass rejects malformed envelopes before any
/// cell/payload storage is retained. Every retained payload is then cloned.
pub fn decodeLeaky(a: A, kind: arrays.ElementType, input: Json, options: Options) !arrays.Value {
    return (try decodeLeakyMeasured(a, kind, input, options)).value;
}

/// Reports validation and materialization work for a shared invocation budget.
pub fn decodeLeakyMeasured(a: A, kind: arrays.ElementType, input: Json, options: Options) !Decoded {
    return decodeCells(true, a, kind, input, null, options) catch |err|
        if (err == error.SqlProgramLimitExceeded) options.limit() else err;
}

/// The cell/axis buffers are owned; text and JSONB payloads borrow the pinned
/// input envelope. Suitable for immediate transport encoding, not retention.
pub const Borrowed = struct {
    value: arrays.Value,
    allocator: A,
    numeric_owner: ?arrays.Owned = null,
    pub fn deinit(self: *Borrowed) void {
        if (self.numeric_owner) |*owner| {
            owner.deinit();
            self.* = undefined;
            return;
        }
        self.allocator.free(self.value.dimensions);
        self.allocator.free(self.value.elements);
        self.* = undefined;
    }
};

pub fn decodeBorrowed(a: A, kind: arrays.ElementType, input: Json, options: Options) !Borrowed {
    return decodeBorrowedWithModifier(a, kind, input, null, options);
}

/// Prepare assignment values without modifying the caller's parsed envelope.
/// NUMERIC limbs and modifiers share one bounded, unpublished owner.
pub fn decodeBorrowedWithModifier(a: A, kind: arrays.ElementType, input: Json, modifier: ?@import("../numeric/value.zig").TypeModifier, options: Options) !Borrowed {
    if (options.context) |context| try context.charge(0);
    if (modifier) |constraint| {
        if (kind != .numeric) return error.SqlTypeMismatch;
        try constraint.validate();
    }
    if (kind == .numeric) {
        const owner = try decodeOwned(a, kind, input, modifier, options);
        return .{ .value = owner.value, .allocator = a, .numeric_owner = owner };
    }
    return .{ .value = (try decodeCells(false, a, kind, input, null, options)).value, .allocator = a };
}

/// Validate an existing parsed envelope without allocating cell vectors or
/// retaining payloads. The reported work belongs to the caller's invocation
/// budget; successful admission is not a transferable trust token.
pub fn validate(kind: arrays.ElementType, input: Json, options: Options) !Admission {
    if (kind == .numeric) {
        // Numeric cells must own decoded limbs. Validate in one bounded,
        // unpublished region rather than reparsing once per numeric field.
        var budget: MemoryBudget = .{ .backing = std.heap.page_allocator, .limit = options.values.bytes };
        var arena = std.heap.ArenaAllocator.init(budget.allocator());
        defer arena.deinit();
        const decoded = decodeLeakyMeasured(arena.allocator(), kind, input, options) catch |err| return quotaError(&budget, err, options);
        return .{ .work = decoded.work, .wire_bytes = decoded.wire_bytes };
    }
    return (try inspect(kind, input, options)).admission;
}

/// Normalize the parsed API representation before extraction, hashing, or row
/// encoding. The envelope remains lossless: integer strings, SQL NULL flags,
/// bounds, JSONB nulls and nonfinite float spellings are never rewritten.
/// Numeric float cells acquire their bound binary width. A preservation check
/// rejects float4 values which would round again, as required when verifying
/// restored logical values.
/// All admission and preservation checks precede the first mutation.
pub fn normalize(kind: arrays.ElementType, input: *Json, preserve: bool, options: Options) !Admission {
    if (kind == .numeric) return validate(kind, input.*, options);
    const inspected = try inspect(kind, input.*, options);
    if (!casts.floating(kind)) return inspected.admission;
    if (preserve and kind == .float32) for (inspected.values, inspected.nulls) |raw, flag| {
        if (flag.bool or raw == .string) continue;
        const original = try casts.floatValue(f64, raw);
        const canonical = (try readElement(kind, raw, false)).value.float;
        if (original != canonical and !(std.math.isNan(original) and std.math.isNan(canonical))) return error.InvalidSqlArrayShape;
    };
    if (!preserve) {
        const values = input.object.getPtr("values").?.array.items;
        for (values, inspected.nulls) |*raw, flag| {
            if (flag.bool or raw.* == .string) continue;
            raw.* = (try readElement(kind, raw.*, false)).value;
        }
    }
    return inspected.admission;
}

/// Validate envelope metadata and wire admission without allocating or parsing
/// NUMERIC limbs. The caller must validate every non-NULL value under its own
/// shared execution context; this is not a complete typed-array validation.
pub fn inspectNumericEnvelope(input: Json, options: Options) !Inspection {
    return inspect(.numeric, input, options);
}

fn inspect(kind: arrays.ElementType, input: Json, options: Options) !Inspection {
    if (options.context) |context| try context.charge(0);
    if (input != .object or input.object.count() != 3) return error.InvalidSqlArrayShape;
    const axes = try arrayField(input.object, "dimensions");
    const values = try arrayField(input.object, "values");
    const nulls = try arrayField(input.object, "sql_nulls");
    if (axes.len > 6 or values.len > options.values.elements) return options.limit();
    if (values.len != nulls.len) return error.InvalidSqlArrayShape;
    var dimensions: [6]arrays.Dimension = undefined;
    var count: usize = @intFromBool(axes.len != 0);
    for (axes, dimensions[0..axes.len]) |axis, *dimension| {
        if (axis != .object or axis.object.count() != 2) return error.InvalidSqlArrayShape;
        const length = axis.object.get("length") orelse return error.InvalidSqlArrayShape;
        const lower = axis.object.get("lower_bound") orelse return error.InvalidSqlArrayShape;
        dimension.* = .{ .length = std.math.cast(u32, try dimensionInteger(length)) orelse return error.InvalidSqlArrayShape, .lower = std.math.cast(i32, try dimensionInteger(lower)) orelse return error.InvalidSqlArrayShape };
        // Empty arrays have rank zero. Refuse noncanonical zero-length axes.
        if (dimension.length == 0) return error.InvalidSqlArrayShape;
        if (dimension.length > std.math.maxInt(i32) or @as(i64, dimension.lower) + dimension.length > std.math.maxInt(i32)) return options.limit();
        count = std.math.mul(usize, count, dimension.length) catch return options.limit();
        if (count > options.values.elements) return options.limit();
    }
    if (count != values.len) return error.InvalidSqlArrayShape;
    var work: arrays.Budget = .{ .remaining = options.values.work, .shared = options.context };
    var bytes: usize = @sizeOf(arrays.Value) + axes.len * @sizeOf(arrays.Dimension);
    if (bytes > options.values.bytes) return options.limit();
    for (values, nulls) |raw, flag| {
        if (flag != .bool) return error.InvalidSqlArrayShape;
        if (kind == .numeric and !flag.bool) {
            if (raw != .string) return error.SqlTypeMismatch;
            try work.consume(raw.string.len);
            bytes = std.math.add(usize, bytes, @sizeOf(arrays.Element) + @sizeOf(@import("../numeric/value.zig").Value)) catch return options.limit();
            if (bytes > options.values.bytes) return options.limit();
            continue;
        }
        if (casts.integral(kind) or casts.floating(kind)) switch (raw) {
            .string, .number_string => |text| try work.consume(text.len),
            else => {},
        };
        const cell = try readElement(kind, raw, flag.bool);
        // Reuse the complete typed-array domain validator (JSONB recursion,
        // UTF-8, widths, NULL ownership and finite float4 representation).
        _ = try arrays.Value.initWithBudget(kind, &.{.{ .length = 1 }}, &.{cell}, options.values, &work);
        bytes = std.math.add(usize, bytes, try operators.datumBytes(cell)) catch return options.limit();
        if (bytes > options.values.bytes) return options.limit();
    }
    const wire_size = try countJson(input, &work, options.wire_bytes);
    try work.consume(wire_size); // Prepaid materialization, never a new owner.
    return .{
        .dimensions = dimensions,
        .rank = axes.len,
        .values = values,
        .nulls = nulls,
        .admission = .{ .work = options.values.work - work.remaining, .wire_bytes = wire_size },
        .prepared_footprint = if (kind == .numeric) null else bytes,
    };
}

fn decodeCells(comptime own_payloads: bool, a: A, kind: arrays.ElementType, input: Json, modifier: ?@import("../numeric/value.zig").TypeModifier, options: Options) !Decoded {
    const inspected = try inspect(kind, input, options);
    var copying: wire_output.Emission = undefined;
    copying.initPrepaid(options.context, inspected.admission.wire_bytes);
    const cells = try a.alloc(arrays.Element, inspected.values.len);
    errdefer if (!own_payloads) a.free(cells);
    var work: arrays.Budget = .{ .remaining = options.values.work - inspected.admission.work, .shared = options.context };
    for (inspected.values, inspected.nulls, cells) |raw, flag, *cell| {
        try copying.work.consume(1);
        if (kind == .numeric) {
            if (!own_payloads) return error.UnsupportedSqlShape;
            cell.* = if (flag.bool) .{} else try @import("../scalar.zig").numericTextWithModifierLeaky(a, raw.string, modifier, &work);
            continue;
        }
        const decoded = try readElement(kind, raw, flag.bool);
        cell.* = if (own_payloads and !decoded.sql_null) arrays.Element.fromParts(
            (try (@import("../row_value.zig").Json{ .value = decoded.value }).cloneLeaky(a, &copying.work)).value,
            false,
            null,
        ) else decoded;
    }
    try copying.work.consume(inspected.rank);
    const owned_dimensions = try a.dupe(arrays.Dimension, inspected.dimensions[0..inspected.rank]);
    var value: arrays.Value = .{ .element_type = kind, .dimensions = owned_dimensions, .elements = cells, .prepared_footprint = inspected.prepared_footprint };
    if (kind == .numeric) value = try arrays.Value.initWithBudget(kind, value.dimensions, value.elements, options.values, &work);
    return .{ .value = value, .work = options.values.work - work.remaining, .wire_bytes = inspected.admission.wire_bytes };
}

/// Stable quota owner, including arena capacity and failure cleanup.
pub fn decode(backing: A, kind: arrays.ElementType, input: Json, options: Options) !arrays.Owned {
    return decodeOwned(backing, kind, input, null, options);
}

fn decodeOwned(backing: A, kind: arrays.ElementType, input: Json, modifier: ?@import("../numeric/value.zig").TypeModifier, options: Options) !arrays.Owned {
    if (options.context) |context| try context.charge(0);
    const budget = try backing.create(MemoryBudget);
    errdefer backing.destroy(budget);
    budget.* = .{ .backing = backing, .limit = options.values.bytes };
    const arena = budget.allocator().create(std.heap.ArenaAllocator) catch |err| return quotaError(budget, err, options);
    errdefer budget.allocator().destroy(arena);
    arena.* = std.heap.ArenaAllocator.init(budget.allocator());
    errdefer arena.deinit();
    const decoded = decodeCells(true, arena.allocator(), kind, input, modifier, options) catch |err| return quotaError(budget, err, options);
    return .{ .arena = arena, .budget = budget, .value = decoded.value };
}

/// Decode an ordinal envelope without a whole-envelope DOM or a primitive
/// Datum vector. Only one element has temporary JSON ownership at a time.
/// Preserve the parsed-envelope codec's shape, wire and logical work admission.
pub noinline fn decodeBytesLeakyMeasured(a: A, kind: arrays.ElementType, input: []const u8, options: Options) !Decoded {
    return decodeBytesImpl(a, kind, input, options) catch |err| return if (err == error.SqlProgramLimitExceeded) options.limit() else err;
}
fn decodeBytesImpl(a: A, kind: arrays.ElementType, input: []const u8, options: Options) !Decoded {
    var work: arrays.Budget = .{ .remaining = options.values.work, .shared = options.context };
    try work.consume(0);
    const scratch = MemoryBudget.reclaimingAllocator(a);
    var metadata = std.heap.ArenaAllocator.init(scratch);
    defer metadata.deinit();
    const Envelope = struct {
        dimensions: ?[]const u8 = null,
        values: ?[]const u8 = null,
        nulls: ?[]const u8 = null,
        fn member(raw: *anyopaque, name: []const u8, bytes: []const u8) !void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            const slot = if (std.mem.eql(u8, name, "dimensions")) &self.dimensions else if (std.mem.eql(u8, name, "values")) &self.values else if (std.mem.eql(u8, name, "sql_nulls")) &self.nulls else return error.InvalidSqlArrayShape;
            if (slot.* != null) return error.DuplicateField;
            slot.* = bytes;
        }
    };
    var envelope: Envelope = .{};
    var root = std.json.Scanner.initCompleteInput(scratch, input);
    defer root.deinit();
    if (try root.next() != .object_begin) return error.InvalidSqlArrayShape;
    // Capture only the three envelope ranges. Nested JSONB and axis objects
    // receive strict duplicate-key validation in their own bounded decoders.
    while (try root.peekNextTokenType() != .object_end) {
        const token = try root.nextAllocMax(scratch, .alloc_if_needed, input.len);
        defer switch (token) {
            .allocated_string => |text| scratch.free(text),
            else => {},
        };
        const name = switch (token) {
            .string, .allocated_string => |text| text,
            else => return error.UnexpectedToken,
        };
        var begin = root.cursor;
        while (begin < input.len and (std.ascii.isWhitespace(input[begin]) or input[begin] == ':')) : (begin += 1) {}
        try root.skipValue();
        try Envelope.member(&envelope, name, input[begin..root.cursor]);
    }
    _ = try root.next();
    if (try root.next() != .end_of_document) return error.UnexpectedToken;
    var axes = try RawArray.init(scratch, envelope.dimensions orelse return error.InvalidSqlArrayShape);
    defer axes.deinit();
    var dimensions: [6]arrays.Dimension = undefined;
    var rank: usize = 0;
    var count: usize = 1;
    var dimensions_wire: usize = 2;
    while (try axes.next()) |raw| {
        if (rank == dimensions.len) return options.limit();
        const axis = record_reader.parseFromSliceLeaky(struct { length: Json, lower_bound: Json }, metadata.allocator(), raw, .{ .parse_numbers = false }) catch |err| return if (err == error.OutOfMemory or err == error.DuplicateField) err else error.InvalidSqlArrayShape;
        const length = std.math.cast(u32, try dimensionInteger(axis.length)) orelse return error.InvalidSqlArrayShape;
        const lower = std.math.cast(i32, try dimensionInteger(axis.lower_bound)) orelse return error.InvalidSqlArrayShape;
        if (length == 0) return error.InvalidSqlArrayShape;
        if (length > std.math.maxInt(i32) or @as(i64, lower) + length > std.math.maxInt(i32)) return options.limit();
        count = std.math.mul(usize, count, length) catch return options.limit();
        if (count > options.values.elements) return options.limit();
        dimensions[rank] = .{ .length = length, .lower = lower };
        dimensions_wire += @intFromBool(rank != 0) + "{\"length\":,\"lower_bound\":}".len + try jsonSize(axis.length) + try jsonSize(axis.lower_bound);
        rank += 1;
    }
    if (rank == 0) count = 0;
    var bytes: usize = @sizeOf(arrays.Value) + rank * @sizeOf(arrays.Dimension);
    if (bytes > options.values.bytes) return options.limit();
    const fixed = @import("compact.zig").supported(kind) and kind != .text;
    var fixed_builder: @import("compact.zig").CheckedBuilder = undefined;
    if (fixed) {
        var flags = try RawArray.init(scratch, envelope.nulls orelse return error.InvalidSqlArrayShape);
        defer flags.deinit();
        var seen: usize = 0;
        var present: usize = 0;
        while (try flags.next()) |raw| {
            seen += 1;
            if (seen > count) return error.InvalidSqlArrayShape;
            if (!try nullFlag(raw)) present += 1;
        }
        if (seen != count) return error.InvalidSqlArrayShape;
        fixed_builder = try @import("compact.zig").CheckedBuilder.init(a, kind, dimensions[0..rank], count, present, 0, options.values);
    }
    var counter_buffer: [4096]u8 = undefined;
    var counter: std.Io.Writer.Discarding = .init(&counter_buffer);
    var non_null: usize = 0;
    var text_bytes: usize = 0;
    var values_wire: usize = 2;
    var nulls_wire: usize = 2;
    var temporary = std.heap.ArenaAllocator.init(scratch);
    defer temporary.deinit();
    {
        var values = try RawArray.init(scratch, envelope.values orelse return error.InvalidSqlArrayShape);
        defer values.deinit();
        var nulls = try RawArray.init(scratch, envelope.nulls orelse return error.InvalidSqlArrayShape);
        defer nulls.deinit();
        var index: usize = 0;
        while (try values.next()) |raw| : (index += 1) {
            if (index >= count) return error.InvalidSqlArrayShape;
            _ = temporary.reset(.{ .retain_with_limit = 64 * 1024 });
            const flag = try nullFlag((try nulls.next()) orelse return error.InvalidSqlArrayShape);
            if (flag and !std.mem.eql(u8, std.mem.trim(u8, raw, " \t\r\n"), "null")) return error.InvalidSqlArrayShape;
            const value = try elementJson(temporary.allocator(), kind, raw);
            const token_bytes = std.mem.trim(u8, raw, " \t\r\n");
            if (kind != .jsonb and std.mem.indexOfScalar(u8, token_bytes, '\\') == null) {
                // Strict scalar spans without escapes are already exactly
                // the bytes the legacy JSON counter would emit.
                values_wire += token_bytes.len;
            } else try std.json.Stringify.value(value, .{}, &counter.writer);
            values_wire += @intFromBool(index != 0);
            nulls_wire += @intFromBool(index != 0) + @as(usize, if (flag) 4 else 5);
            if (kind == .numeric and !flag) {
                if (value != .string) return error.SqlTypeMismatch;
                try work.consume(value.string.len);
                bytes = std.math.add(usize, bytes, @sizeOf(arrays.Element) + @sizeOf(@import("../numeric/value.zig").Value)) catch return options.limit();
            } else {
                if (casts.integral(kind) or casts.floating(kind)) switch (value) {
                    .string, .number_string => |text| try work.consume(text.len),
                    else => {},
                };
                const cell = try readElement(kind, value, flag);
                if (fixed) try fixed_builder.appendChecked(cell, kind, options.values, &work) else _ = try arrays.Value.initWithBudget(kind, &.{.{ .length = 1 }}, &.{cell}, options.values, &work);
                bytes = std.math.add(usize, bytes, try operators.datumBytes(cell)) catch return options.limit();
                if (!flag and kind == .text) text_bytes += cell.value.string.len;
            }
            if (!flag) non_null += 1;
            if (bytes > options.values.bytes) return options.limit();
        }
        if (index != count or try nulls.next() != null) return error.InvalidSqlArrayShape;
    }
    try counter.writer.flush();
    values_wire += @intCast(counter.count);
    const wire_size = "{\"dimensions\":,\"values\":,\"sql_nulls\":}".len + dimensions_wire + values_wire + nulls_wire;
    if (wire_size > options.wire_bytes or wire_size > work.remaining / 2) return options.limit();
    try work.consume(wire_size * 2);
    if (fixed) return .{ .value = try fixed_builder.finish(a, options.values), .work = options.values.work - work.remaining, .wire_bytes = wire_size };
    const compact = @import("compact.zig").supported(kind);
    var builder = if (compact) try @import("compact.zig").Builder.init(a, kind, dimensions[0..rank], count, non_null, text_bytes, options.values) else undefined;
    const cells: []arrays.Element = if (!compact) try a.alloc(arrays.Element, count) else &.{};
    var values = try RawArray.init(scratch, envelope.values.?);
    defer values.deinit();
    var nulls = try RawArray.init(scratch, envelope.nulls.?);
    defer nulls.deinit();
    var index: usize = 0;
    while (try values.next()) |raw| : (index += 1) {
        _ = temporary.reset(.{ .retain_with_limit = 64 * 1024 });
        try work.consume(0);
        const flag = try nullFlag((try nulls.next()).?);
        const value = try elementJson(temporary.allocator(), kind, raw);
        if (compact) try builder.append(try readElement(kind, value, flag)) else {
            cells[index] = if (kind == .numeric and !flag) try @import("../scalar.zig").numericTextLeaky(a, value.string, &work) else try operators.cloneDatum(a, try readElement(kind, value, flag));
        }
    }
    var result = if (compact) try builder.finish(a, options.values) else arrays.Value{ .element_type = kind, .dimensions = try a.dupe(arrays.Dimension, dimensions[0..rank]), .elements = cells, .prepared_footprint = if (kind == .numeric) null else bytes };
    if (kind == .numeric) result = try arrays.Value.initWithBudget(kind, result.dimensions, result.elements, options.values, &work);
    return .{ .value = result, .work = options.values.work - work.remaining, .wire_bytes = wire_size };
}
fn jsonSize(value: Json) !usize {
    var count: std.Io.Writer.Discarding = .init(&.{});
    try std.json.Stringify.value(value, .{}, &count.writer);
    return @intCast(count.count);
}
fn nullFlag(raw: []const u8) !bool {
    const value = std.mem.trim(u8, raw, " \t\r\n");
    if (std.mem.eql(u8, value, "true")) return true;
    if (std.mem.eql(u8, value, "false")) return false;
    return error.InvalidSqlArrayShape;
}
fn elementJson(a: A, kind: arrays.ElementType, raw: []const u8) !Json {
    const bytes = std.mem.trim(u8, raw, " \t\r\n");
    // The envelope scanner already validated this exact token span. Borrow
    // ordinary scalars directly; only escaped strings and JSONB need parsing.
    if (kind != .jsonb) {
        if (bytes[0] == '[' or bytes[0] == '{') return error.SqlTypeMismatch;
        if (bytes[0] == '"') {
            const text = bytes[1 .. bytes.len - 1];
            if (std.mem.indexOfScalar(u8, text, '\\') == null) return .{ .string = text };
        } else {
            if (std.mem.eql(u8, bytes, "null")) return .null;
            if (std.mem.eql(u8, bytes, "true")) return .{ .bool = true };
            if (std.mem.eql(u8, bytes, "false")) return .{ .bool = false };
            return .{ .number_string = bytes };
        }
    }
    return std.json.parseFromSliceLeaky(Json, a, bytes, .{ .parse_numbers = false });
}
const RawArray = struct {
    scanner: std.json.Scanner,
    fn init(a: A, bytes: []const u8) !@This() {
        var scanner = std.json.Scanner.initCompleteInput(a, bytes);
        errdefer scanner.deinit();
        if (try scanner.next() != .array_begin) return error.InvalidSqlArrayShape;
        return .{ .scanner = scanner };
    }
    fn deinit(self: *@This()) void {
        self.scanner.deinit();
    }
    fn next(self: *@This()) !?[]const u8 {
        if (try self.scanner.peekNextTokenType() == .array_end) {
            _ = try self.scanner.next();
            if (try self.scanner.next() != .end_of_document) return error.UnexpectedToken;
            return null;
        }
        const begin = self.scanner.cursor;
        try self.scanner.skipValue();
        return self.scanner.input[begin..self.scanner.cursor];
    }
};

fn quotaError(budget: *MemoryBudget, err: anyerror, options: Options) anyerror {
    return if (err == error.SqlProgramLimitExceeded or (err == error.OutOfMemory and budget.exhausted)) options.limit() else err;
}

test "SQL NUMERIC array assignment matches PostgreSQL modifiers preserving bounds and NULLs" {
    const a = std.testing.allocator;
    const Entry = struct {
        op: []const u8,
        left: []const u8,
        precision: u16 = 0,
        scale: i16 = 0,
        expected: ?Json = null,
        @"error": ?[]const u8 = null,
    };
    const fixture = try std.json.parseFromSlice(struct { entries: []const Entry }, a, @embedFile("../fixtures/sql_exact_numeric_reference.json"), .{ .ignore_unknown_fields = true });
    defer fixture.deinit();
    var tested: usize = 0;
    for (fixture.value.entries) |entry| {
        if (!std.mem.eql(u8, entry.op, "typmod")) continue;
        tested += 1;
        const modifier: @import("../numeric/value.zig").TypeModifier = .{ .precision = entry.precision, .scale = entry.scale };
        const json = try std.json.Stringify.valueAlloc(a, .{
            .dimensions = .{ .{ .length = 2, .lower_bound = -3 }, .{ .length = 2, .lower_bound = 7 } },
            .values = .{ entry.left, null, entry.left, null },
            .sql_nulls = .{ false, true, false, true },
        }, .{});
        defer a.free(json);
        const input = try std.json.parseFromSlice(Json, a, json, .{});
        defer input.deinit();
        if (entry.@"error") |code| {
            try std.testing.expectError(if (std.mem.eql(u8, code, "22023")) error.SqlInvalidParameterValue else error.InvalidSqlNumber, decodeBorrowedWithModifier(a, .numeric, input.value, modifier, .{}));
            continue;
        }
        var prepared = try decodeBorrowedWithModifier(a, .numeric, input.value, modifier, .{});
        defer prepared.deinit();
        try std.testing.expectEqual(@as(i32, -3), prepared.value.dimensions[0].lower);
        try std.testing.expectEqual(@as(i32, 7), prepared.value.dimensions[1].lower);
        const bytes = try @import("storage.zig").encodeAlloc(a, prepared.value, .{});
        defer a.free(bytes);
        const view = try @import("storage.zig").validateCanonical(a, .numeric, bytes, .{});
        for (0..4) |i| {
            const cell = try view.cell(i);
            try std.testing.expectEqual(i % 2 != 0, cell.sql_null);
            if (cell.sql_null) continue;
            var ctx: @import("../numeric/value.zig").Context = .{ .alloc = a };
            _ = try @import("../numeric/storage.zig").verifyModifier(&ctx, cell.bytes, modifier);
            const output = try @import("../numeric/storage.zig").jsonValueAlloc(a, cell.bytes);
            defer a.free(if (output == .number_string) output.number_string else output.string);
            try std.testing.expectEqualStrings(entry.expected.?.string, if (output == .number_string) output.number_string else output.string);
        }
        try std.testing.expectEqualStrings(entry.left, input.value.object.get("values").?.array.items[0].string);
    }
    try std.testing.expectEqual(@as(usize, 20), tested);
}

test "SQL NUMERIC array assignment shares its full work budget and unwinds allocation failures" {
    const a = std.testing.allocator;
    const text =
        \\{"dimensions":[{"length":3,"lower_bound":-7}],"values":["12.345",null,"0.001"],"sql_nulls":[false,true,false]}
    ;
    const parsed = try std.json.parseFromSlice(Json, a, text, .{});
    defer parsed.deinit();
    const modifier: @import("../numeric/value.zig").TypeModifier = .{ .precision = 4, .scale = 2 };
    const Run = struct {
        fn run(alloc: A, input: Json) !void {
            var parent: @import("../numeric/value.zig").Context = .{ .alloc = alloc };
            var value = try decodeBorrowedWithModifier(alloc, .numeric, input, .{ .precision = 4, .scale = 2 }, .{ .context = &parent });
            defer value.deinit();
            try std.testing.expectEqual(@as(usize, 3), value.value.cardinality());
            try std.testing.expect(value.value.flatCell(1).sql_null);
        }
    };
    try std.testing.checkAllAllocationFailures(a, Run.run, .{parsed.value});
    var region = std.heap.ArenaAllocator.init(a);
    defer region.deinit();
    const measured = try decodeCells(true, region.allocator(), .numeric, parsed.value, modifier, .{});
    const unconstrained = try validate(.numeric, parsed.value, .{});
    try std.testing.expect(measured.work > unconstrained.work);
    var exact = try decodeBorrowedWithModifier(a, .numeric, parsed.value, modifier, .{ .values = .{ .work = measured.work } });
    defer exact.deinit();
    try std.testing.expectError(error.SqlProgramLimitExceeded, decodeBorrowedWithModifier(a, .numeric, parsed.value, modifier, .{ .values = .{ .work = measured.work - 1 } }));
    try std.testing.expectError(error.SqlProgramLimitExceeded, decodeBorrowedWithModifier(a, .numeric, parsed.value, modifier, .{ .values = .{ .bytes = 1 } }));
    try std.testing.expectError(error.SqlTypeMismatch, decodeBorrowedWithModifier(a, .int64, parsed.value, modifier, .{}));
    try std.testing.expectEqualStrings("12.345", parsed.value.object.get("values").?.array.items[0].string);
}

test "SQL borrowed array envelopes preserve pinned payloads and unwind both flat allocations" {
    const Faults = struct {
        fn run(a: A, input: Json) !void {
            var view = try decodeBorrowed(a, .jsonb, input, .{});
            defer view.deinit();
            const values = input.object.get("values").?.array.items;
            try std.testing.expect(view.value.flatCell(2).value.object.keys().ptr == values[2].object.keys().ptr);
            try std.testing.expect(!view.value.flatCell(0).sql_null and view.value.flatCell(1).sql_null);
        }
    };
    const a = std.testing.allocator;
    var owner: std.heap.ArenaAllocator = .init(a);
    defer owner.deinit();
    var original = try @import("text.zig").decode(a, .jsonb, "{\"null\",NULL,\"{\\\"a\\\":[1,2]}\"}", .{});
    defer original.deinit();
    const input = try toJsonLeaky(owner.allocator(), original.value, .{});
    try @import("antfly_platform").allocator.checkAllAllocationFailures(a, Faults.run, .{input});
}

test "SQL array envelope matches PostgreSQL binary values without losing bounds or NULL provenance" {
    const Fixture = struct {
        entries: []const struct { input: []const u8, element_type: arrays.ElementType, binary: []const u8 },
    };
    const a = std.testing.allocator;
    const fixture = try std.json.parseFromSlice(Fixture, a, @embedFile("../fixtures/sql_array_text_reference.json"), .{ .ignore_unknown_fields = true });
    defer fixture.deinit();
    for (fixture.value.entries) |entry| {
        var original = try @import("text.zig").decode(a, entry.element_type, entry.input, .{});
        defer original.deinit();
        var encoded = std.Io.Writer.Allocating.init(a);
        defer encoded.deinit();
        try encode(original.value, &encoded.writer, .{});
        const parsed = try std.json.parseFromSlice(Json, a, encoded.written(), .{ .allocate = .alloc_always });
        defer parsed.deinit();
        var decoded = try decode(a, entry.element_type, parsed.value, .{});
        defer decoded.deinit();
        const admission = try validate(entry.element_type, parsed.value, .{});
        const exact_budget = try validate(entry.element_type, parsed.value, .{ .values = .{ .work = admission.work }, .wire_bytes = admission.wire_bytes });
        try std.testing.expectEqual(admission, exact_budget);
        try std.testing.expectError(error.SqlProgramLimitExceeded, validate(entry.element_type, parsed.value, .{ .values = .{ .work = admission.work - 1 } }));
        try std.testing.expectError(error.SqlProgramLimitExceeded, validate(entry.element_type, parsed.value, .{ .wire_bytes = admission.wire_bytes - 1 }));
        var arena_view = std.heap.ArenaAllocator.init(a);
        defer arena_view.deinit();
        const measured = try decodeLeakyMeasured(arena_view.allocator(), entry.element_type, parsed.value, .{});
        try std.testing.expectEqual(admission.work, measured.work);
        try std.testing.expectEqual(admission.wire_bytes, measured.wire_bytes);
        var parent: @import("../numeric/value.zig").Context = .{ .alloc = arena_view.allocator() };
        const before = parent.remaining;
        const shared = try decodeLeakyMeasured(arena_view.allocator(), entry.element_type, parsed.value, .{ .context = &parent });
        try std.testing.expectEqual(before - parent.remaining, shared.work);
        try std.testing.expectEqual(measured.work, shared.work);
        try std.testing.expectEqual(measured.wire_bytes, shared.wire_bytes);
        var binary = std.Io.Writer.Allocating.init(a);
        defer binary.deinit();
        try @import("binary.zig").encode(a, decoded.value, &binary.writer, .{});
        const expected = try a.alloc(u8, entry.binary.len / 2);
        defer a.free(expected);
        _ = try std.fmt.hexToBytes(expected, entry.binary);
        try std.testing.expectEqualSlices(u8, expected, binary.written());
        var arena = std.heap.ArenaAllocator.init(a);
        defer arena.deinit();
        const materialized = try toJsonLeaky(arena.allocator(), original.value, .{});
        const json = try std.json.Stringify.valueAlloc(a, materialized, .{});
        defer a.free(json);
        try std.testing.expectEqualStrings(encoded.written(), json);
        var normalized = parsed.value;
        _ = try normalize(entry.element_type, &normalized, true, .{});
        _ = try normalize(entry.element_type, &normalized, false, .{});
        var canonical = try decodeBorrowed(a, entry.element_type, normalized, .{});
        defer canonical.deinit();
        var comparison_work: arrays.Budget = .{};
        try std.testing.expectEqual(std.math.Order.eq, try original.value.compare(canonical.value, &comparison_work));
    }
}

test "SQL array envelope rejects malformed or over-budget inputs before allocating cells" {
    const a = std.testing.allocator;
    for ([_][]const u8{
        "{\"dimensions\":[],\"values\":[\"1\"],\"sql_nulls\":[false]}",
        "{\"dimensions\":[{\"length\":1,\"lower_bound\":1}],\"values\":[\"1\"],\"sql_nulls\":[]}",
        "{\"dimensions\":[{\"length\":1,\"lower_bound\":1}],\"values\":[\"1\"],\"sql_nulls\":[true]}",
        "{\"dimensions\":[{\"length\":0,\"lower_bound\":1}],\"values\":[],\"sql_nulls\":[]}",
    }) |input| {
        const parsed = try std.json.parseFromSlice(Json, a, input, .{});
        defer parsed.deinit();
        var failing = std.testing.FailingAllocator.init(a, .{ .fail_index = 0 });
        try std.testing.expectError(error.InvalidSqlArrayShape, validate(.int64, parsed.value, .{}));
        try std.testing.expectError(error.InvalidSqlArrayShape, decodeLeaky(failing.allocator(), .int64, parsed.value, .{}));
        try std.testing.expectEqual(@as(usize, 0), failing.allocations);
    }
    const value = try arrays.Value.init(.int64, &.{.{ .length = 1 }}, &.{arrays.Element.json(.{ .integer = 9007199254740993 })}, .{});
    var counter: std.Io.Writer.Discarding = .init(&.{});
    try encode(value, &counter.writer, .{});
    var output: [256]u8 = undefined;
    var writer: std.Io.Writer = .fixed(&output);
    try std.testing.expectError(error.SqlProgramLimitExceeded, encode(value, &writer, .{ .wire_bytes = @intCast(counter.count - 1) }));
    try std.testing.expectEqual(@as(usize, 0), writer.end);
}

test "SQL array envelope owns JSONB payloads and unwinds all allocation failures" {
    const Fixture = struct {
        fn run(a: A) !void {
            var source = try @import("text.zig").decode(a, .jsonb, "[0:2]={\"{\\\"nested\\\":[1,2]}\",\"null\",NULL}", .{});
            defer source.deinit();
            const encoded = try encodeAlloc(a, source.value, .{});
            defer a.free(encoded);
            const parsed = try std.json.parseFromSlice(Json, a, encoded, .{ .parse_numbers = false });
            var decoded = decode(a, .jsonb, parsed.value, .{}) catch |err| {
                parsed.deinit();
                return err;
            };
            defer decoded.deinit();
            parsed.deinit();
            try std.testing.expectEqual(@as(i32, 0), decoded.value.dimensions[0].lower);
            try std.testing.expectEqualStrings("2", decoded.value.flatCell(0).value.object.get("nested").?.array.items[1].number_string);
            try std.testing.expect(!decoded.value.flatCell(1).sql_null);
            try std.testing.expect(decoded.value.flatCell(1).value == .null);
            try std.testing.expect(decoded.value.flatCell(2).sql_null);
            var arena = std.heap.ArenaAllocator.init(a);
            defer arena.deinit();
            const materialized = blk: {
                var transient = try arrays.Owned.init(a, decoded.value, .{});
                defer transient.deinit();
                break :blk try toJsonLeaky(arena.allocator(), transient.value, .{});
            };
            var again = try decode(a, .jsonb, materialized, .{});
            defer again.deinit();
            var work: arrays.Budget = .{};
            try std.testing.expectEqual(std.math.Order.eq, try again.value.compare(decoded.value, &work));
        }
    };
    try @import("antfly_platform").allocator.checkAllAllocationFailures(std.testing.allocator, Fixture.run, .{});
}

test "SQL array envelope enforces element domains and admission before payload ownership" {
    const a = std.testing.allocator;
    for ([_]struct { kind: arrays.ElementType, cell: []const u8, err: anyerror }{
        .{ .kind = .int64, .cell = "9007199254740993", .err = error.SqlTypeMismatch },
        .{ .kind = .int64, .cell = "\"+1\"", .err = error.SqlInvalidTextRepresentation },
        .{ .kind = .int64, .cell = "\"01\"", .err = error.SqlInvalidTextRepresentation },
        .{ .kind = .int64, .cell = "\"9223372036854775808\"", .err = error.SqlNumericOutOfRange },
        .{ .kind = .int64, .cell = "\"-9223372036854775809\"", .err = error.SqlNumericOutOfRange },
        .{ .kind = .int64, .cell = "\"111111111111111111111111\"", .err = error.SqlNumericOutOfRange },
        .{ .kind = .int64, .cell = "\"11111111111111111111111x\"", .err = error.SqlInvalidTextRepresentation },
        .{ .kind = .int16, .cell = "\"32768\"", .err = error.SqlNumericOutOfRange },
        .{ .kind = .float64, .cell = "\"0.1\"", .err = error.SqlInvalidTextRepresentation },
        .{ .kind = .text, .cell = "null", .err = error.SqlTypeMismatch },
        .{ .kind = .boolean, .cell = "\"true\"", .err = error.SqlTypeMismatch },
    }) |case| {
        const input = try std.fmt.allocPrint(a, "{{\"dimensions\":[{{\"length\":1,\"lower_bound\":1}}],\"values\":[{s}],\"sql_nulls\":[false]}}", .{case.cell});
        defer a.free(input);
        const parsed = try std.json.parseFromSlice(Json, a, input, .{});
        defer parsed.deinit();
        var failing = std.testing.FailingAllocator.init(a, .{ .fail_index = 0 });
        try std.testing.expectError(case.err, validate(case.kind, parsed.value, .{}));
        try std.testing.expectError(case.err, decodeLeaky(failing.allocator(), case.kind, parsed.value, .{}));
        try std.testing.expectEqual(@as(usize, 0), failing.allocations);
    }
    const input = try std.json.parseFromSlice(Json, a, "{\"dimensions\":[],\"values\":[],\"sql_nulls\":[]}", .{});
    defer input.deinit();
    var failing = std.testing.FailingAllocator.init(a, .{ .fail_index = 0 });
    try std.testing.expectError(error.SqlProgramLimitExceeded, decodeLeaky(failing.allocator(), .int64, input.value, .{ .values = .{ .bytes = 0 } }));
    try std.testing.expectError(error.SqlProgramLimitExceeded, decodeLeaky(failing.allocator(), .int64, input.value, .{ .wire_bytes = 1 }));
    try std.testing.expectEqual(@as(usize, 0), failing.allocations);
}

test "SQL array envelope shared cancellation remains atomic and sticky" {
    const a = std.testing.allocator;
    var values: [1000]?f64 = @splat(0.1);
    values[1] = null;
    var nulls: [1000]bool = @splat(false);
    nulls[1] = true;
    const encoded = try std.json.Stringify.valueAlloc(a, .{
        .dimensions = [_]struct { length: usize, lower_bound: i32 }{.{ .length = 1000, .lower_bound = -99 }},
        .values = &values,
        .sql_nulls = &nulls,
    }, .{});
    defer a.free(encoded);
    var parsed = try std.json.parseFromSlice(Json, a, encoded, .{});
    defer parsed.deinit();
    const Cancel = struct {
        calls: usize = 0,
        fn poll(ptr: ?*anyopaque) !void {
            const self: *@This() = @ptrCast(@alignCast(ptr.?));
            self.calls += 1;
            if (self.calls == 2) return error.Canceled;
        }
    };
    var cancel: Cancel = .{};
    var parent: @import("../numeric/value.zig").Context = .{ .alloc = a, .checkpoint = Cancel.poll, .ptr = &cancel };
    try std.testing.expectError(error.Canceled, normalize(.float32, &parsed.value, false, .{ .context = &parent }));
    try std.testing.expectEqual(@as(usize, 2), cancel.calls);
    for (parsed.value.object.get("values").?.array.items, 0..) |cell, i| {
        if (i == 1) try std.testing.expect(cell == .null) else try std.testing.expectEqual(@as(f64, 0.1), cell.float);
    }
    parent.checkpoint = null;
    parent.remaining = 8 * 1024 * 1024;
    try std.testing.expectError(error.Canceled, normalize(.float32, &parsed.value, false, .{ .context = &parent }));
    parent = .{ .alloc = a };
    const before = parent.remaining;
    const admitted = try normalize(.float32, &parsed.value, false, .{ .context = &parent });
    try std.testing.expectEqual(before - parent.remaining, admitted.work);
    try std.testing.expectEqual(@as(f64, @as(f32, 0.1)), parsed.value.object.get("values").?.array.items[0].float);
    parent = .{ .alloc = a };
    try std.testing.expectError(error.SqlProgramLimitExceeded, normalize(.float32, &parsed.value, true, .{ .context = &parent, .wire_bytes = 1 }));
    try std.testing.expectError(error.SqlProgramLimitExceeded, normalize(.float32, &parsed.value, true, .{ .context = &parent }));
}

test "SQL array parsed normalization is atomic and preserves shape and NULL provenance" {
    const a = std.testing.allocator;
    const parsed = try std.json.parseFromSlice(Json, a,
        \\{"dimensions":[{"length":7,"lower_bound":-3}],"values":[16777217,0.1,-0.0,"NaN","Infinity","-Infinity",null],"sql_nulls":[false,false,false,false,false,false,true]}
    , .{ .parse_numbers = false });
    defer parsed.deinit();
    var input = parsed.value;
    const before = try std.json.Stringify.valueAlloc(a, input, .{});
    defer a.free(before);
    try std.testing.expectError(error.InvalidSqlArrayShape, normalize(.float32, &input, true, .{}));
    try std.testing.expectError(error.SqlProgramLimitExceeded, normalize(.float32, &input, false, .{ .wire_bytes = 1 }));
    const unchanged = try std.json.Stringify.valueAlloc(a, input, .{});
    defer a.free(unchanged);
    try std.testing.expectEqualStrings(before, unchanged);
    const admission = try normalize(.float32, &input, false, .{});
    try std.testing.expect(admission.work > 0);
    const values = input.object.get("values").?.array.items;
    try std.testing.expectEqual(@as(f64, 16777216), values[0].float);
    try std.testing.expectEqual(@as(f64, @as(f32, 0.1)), values[1].float);
    try std.testing.expect(std.math.signbit(values[2].float));
    try std.testing.expectEqualStrings("NaN", values[3].string);
    try std.testing.expectEqualStrings("Infinity", values[4].string);
    try std.testing.expectEqualStrings("-Infinity", values[5].string);
    try std.testing.expect(values[6] == .null);
    try std.testing.expect(input.object.get("sql_nulls").?.array.items[6].bool);
    try std.testing.expectEqualStrings("-3", input.object.get("dimensions").?.array.items[0].object.get("lower_bound").?.number_string);
    _ = try normalize(.float32, &input, true, .{});
    const canonical = try std.json.Stringify.valueAlloc(a, input, .{});
    defer a.free(canonical);
    _ = try normalize(.float32, &input, false, .{});
    const again = try std.json.Stringify.valueAlloc(a, input, .{});
    defer a.free(again);
    try std.testing.expectEqualStrings(canonical, again);
}

test "SQL array parsed normalization does not mutate earlier cells on a late domain failure" {
    const a = std.testing.allocator;
    for ([_][]const u8{
        \\{"dimensions":[{"length":2,"lower_bound":1}],"values":[16777217,"invalid"],"sql_nulls":[false,false]}
        ,
        \\{"dimensions":[{"length":2,"lower_bound":1}],"values":[16777217,1],"sql_nulls":[false,true]}
        ,
        \\{"dimensions":[{"length":2,"lower_bound":1}],"values":[16777217,1e100],"sql_nulls":[false,false]}
    }) |text| {
        const parsed = try std.json.parseFromSlice(Json, a, text, .{ .parse_numbers = false });
        defer parsed.deinit();
        var input = parsed.value;
        const before = try std.json.Stringify.valueAlloc(a, input, .{});
        defer a.free(before);
        if (normalize(.float32, &input, false, .{})) |_| return error.ExpectedDomainFailure else |_| {}
        const after = try std.json.Stringify.valueAlloc(a, input, .{});
        defer a.free(after);
        try std.testing.expectEqualStrings(before, after);
    }
}

test "SQL array envelope streaming benchmark retains no per-cell serialization buffers" {
    const count = 16384;
    const a = std.testing.allocator;
    const cells = try a.alloc(arrays.Element, count);
    defer a.free(cells);
    for (cells, 0..) |*cell, index| cell.* = if (index % 16 == 0) .{} else arrays.Element.json(.{ .integer = @intCast(index) });
    const value = try arrays.Value.init(.int64, &.{.{ .length = count, .lower = -7 }}, cells, .{});
    var writer: std.Io.Writer.Discarding = .init(&.{});
    const start = std.Io.Clock.now(.awake, std.testing.io).nanoseconds;
    for (0..16) |_| try encode(value, &writer.writer, .{});
    std.debug.print("SQL array envelope stream: cells={} bytes={} elapsed_ns={} encode_allocations=0\n", .{ count * 16, writer.count, std.Io.Clock.now(.awake, std.testing.io).nanoseconds - start });
}

test "SQL array envelope output preserves exact shared admission cancellation and allocation faults" {
    const a = std.testing.allocator;
    const Context = @import("../numeric/value.zig").Context;
    const Control = struct {
        polls: usize = 0,
        fail_at: usize = 0,
        fn check(raw: ?*anyopaque) anyerror!void {
            const self: *@This() = @ptrCast(@alignCast(raw.?));
            self.polls += 1;
            if (self.polls == self.fail_at) return error.QueryCanceled;
        }
    };
    const Operation = struct {
        fn run(alloc: A, value: arrays.Value, input: Json, mode: u8, options: Options) !void {
            switch (mode) {
                0 => {
                    var target: std.Io.Writer.Discarding = .init(&.{});
                    try encode(value, &target.writer, options);
                },
                1 => {
                    const bytes = try encodeAlloc(alloc, value, options);
                    alloc.free(bytes);
                },
                2 => _ = try toJsonLeaky(alloc, value, options),
                3 => _ = try decodeLeakyMeasured(alloc, value.element_type, input, options),
                4 => {
                    var borrowed = try decodeBorrowed(alloc, value.element_type, input, options);
                    borrowed.deinit();
                },
                else => unreachable,
            }
        }
        fn faults(backing: A, value: arrays.Value, input: Json, mode: u8) !void {
            var region: std.heap.ArenaAllocator = .init(backing);
            defer region.deinit();
            var context: Context = .{ .alloc = region.allocator() };
            run(region.allocator(), value, input, mode, .{ .context = &context }) catch |err| {
                if (err == error.OutOfMemory) try std.testing.expect(context.failure == null);
                return err;
            };
        }
    };
    const wide: [2048]u8 = @splat('x');
    var object: std.json.ObjectMap = .empty;
    defer object.deinit(a);
    try object.put(a, "scale", .{ .number_string = "1.20" });
    try object.put(a, &wide, .{ .string = &wide });
    var nested = std.json.Array.init(a);
    defer nested.deinit();
    try nested.append(.{ .object = object });
    try nested.append(.null);
    const jsonb = try arrays.Value.init(.jsonb, &.{.{ .length = 3, .lower = -4 }}, &.{ arrays.Element.json(.{ .array = nested }), .{}, arrays.Element.json(.null) }, .{});
    var numeric = try @import("text.zig").decode(a, .numeric, "{1.20,NULL,-9007199254740993.2500}", .{});
    defer numeric.deinit();
    const integers = try arrays.Value.init(.int64, &.{.{ .length = 3 }}, &.{ arrays.Element.json(.{ .integer = 1 }), .{}, arrays.Element.json(.{ .integer = -9007199254740993 }) }, .{});
    for ([_]arrays.Value{ jsonb, numeric.value, integers }) |value| {
        var input_region: std.heap.ArenaAllocator = .init(a);
        defer input_region.deinit();
        const input = try toJsonLeaky(input_region.allocator(), value, .{});
        for ([_]u8{ 0, 1, 2, 3, 4 }) |mode| {
            var region: std.heap.ArenaAllocator = .init(a);
            defer region.deinit();
            var observed: Control = .{};
            var parent: Context = .{ .alloc = region.allocator(), .checkpoint = Control.check, .ptr = &observed };
            var child: Context = .{ .alloc = region.allocator(), .parent = &parent };
            try Operation.run(region.allocator(), value, input, mode, .{ .context = &child });
            const cost = 8 * 1024 * 1024 - parent.remaining;
            try std.testing.expectEqual(parent.remaining, child.remaining);
            var exact: Context = .{ .alloc = region.allocator(), .remaining = cost };
            try Operation.run(region.allocator(), value, input, mode, .{ .context = &exact, .values = .{ .work = @intCast(cost) } });
            try std.testing.expectEqual(@as(u64, 0), exact.remaining);
            var short: Context = .{ .alloc = region.allocator(), .remaining = cost - 1 };
            try std.testing.expectError(error.SqlProgramLimitExceeded, Operation.run(region.allocator(), value, input, mode, .{ .context = &short }));
            const left = short.remaining;
            try std.testing.expectError(error.SqlProgramLimitExceeded, Operation.run(.failing, value, input, mode, .{ .context = &short }));
            const malformed: arrays.Value = .{ .element_type = value.element_type, .dimensions = &.{.{ .length = 2 }}, .elements = &.{} };
            try std.testing.expectError(error.SqlProgramLimitExceeded, Operation.run(.failing, malformed, .null, mode, .{ .context = &short }));
            try std.testing.expectEqual(left, short.remaining);
            for (1..observed.polls + 1) |cut| {
                var canceled_region: std.heap.ArenaAllocator = .init(a);
                defer canceled_region.deinit();
                var control: Control = .{ .fail_at = cut };
                var canceled: Context = .{ .alloc = canceled_region.allocator(), .checkpoint = Control.check, .ptr = &control };
                try std.testing.expectError(error.QueryCanceled, Operation.run(canceled_region.allocator(), value, input, mode, .{ .context = &canceled }));
                const remaining = canceled.remaining;
                try std.testing.expectError(error.QueryCanceled, Operation.run(.failing, value, input, mode, .{ .context = &canceled }));
                try std.testing.expectError(error.QueryCanceled, Operation.run(.failing, malformed, .null, mode, .{ .context = &canceled }));
                try std.testing.expectEqual(remaining, canceled.remaining);
            }
            try @import("antfly_platform").allocator.checkAllAllocationFailures(a, Operation.faults, .{ value, input, mode });
            if (mode == 0) {
                var bytes: [8192]u8 = undefined;
                var target: std.Io.Writer = .fixed(&bytes);
                var quota: Context = .{ .alloc = .failing, .remaining = cost - 1 };
                try std.testing.expectError(error.SqlProgramLimitExceeded, encode(value, &target, .{ .context = &quota }));
                try std.testing.expectEqual(@as(usize, 0), target.end);
            }
        }
    }
}

test "SQL array parsed admission benchmark retains no cell vectors at maximum cardinality" {
    const a = std.testing.allocator;
    // Cardinality, bytes and work are independent admission limits. Explicit
    // benchmark headroom measures the largest shape without loosening defaults.
    const options: Options = .{ .values = .{ .work = 8 * 1024 * 1024 } };
    for ([_]usize{ 4096, 65536 }) |count| {
        var owner: std.heap.ArenaAllocator = .init(a);
        defer owner.deinit();
        const alloc = owner.allocator();
        const cells = try alloc.alloc(arrays.Element, count);
        for (cells, 0..) |*cell, index| cell.* = if (index % 16 == 0) .{} else arrays.Element.json(.{ .integer = @intCast(index) });
        const value = try arrays.Value.init(.int64, &.{.{ .length = @intCast(count), .lower = -7 }}, cells, .{});
        const input = try toJsonLeaky(alloc, value, options);
        if (count == 65536) try std.testing.expectError(error.SqlProgramLimitExceeded, validate(.int64, input, .{}));
        const start = std.Io.Clock.now(.awake, std.testing.io).nanoseconds;
        var total_work: usize = 0;
        for (0..4) |_| total_work += (try validate(.int64, input, options)).work;
        std.debug.print("SQL array parsed admission: cells={} passes=4 elapsed_ns={} work={} materialized_cells=0 allocations=0\n", .{ count, std.Io.Clock.now(.awake, std.testing.io).nanoseconds - start, total_work });
    }
}

test "SQL streaming document arrays preserve legacy admission cells and failure cleanup" {
    const Fixture = struct {
        fn run(a: A, quotas: bool) !void {
            const cases = [_]struct { kind: arrays.ElementType, text: []const u8 }{
                .{ .kind = .int64, .text = "[-1:1]={9007199254740993,NULL,-7}" },
                .{ .kind = .int16, .text = "{-32768,NULL,32767}" },
                .{ .kind = .int32, .text = "[0:1][2:3]={{1,NULL},{3,-2147483648}}" },
                .{ .kind = .float32, .text = "{1.25,NaN,Infinity,-Infinity,NULL}" },
                .{ .kind = .float64, .text = "{1.25,NaN,Infinity,-Infinity,NULL}" },
                .{ .kind = .text, .text = "[-2:0]={\"é\\\"x\",NULL,\"\"}" },
                .{ .kind = .boolean, .text = "{t,NULL,f}" },
                .{ .kind = .numeric, .text = "{1.200,NULL,NaN,9007199254740993.12}" },
                .{ .kind = .uuid, .text = "{a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11,NULL}" },
                .{ .kind = .jsonb, .text = "{\"{\\\"x\\\":9007199254740993}\",\"null\",NULL}" },
                .{ .kind = .int64, .text = "{}" },
            };
            for (cases) |case| {
                var owner = std.heap.ArenaAllocator.init(a);
                defer owner.deinit();
                const alloc = owner.allocator();
                const source = try @import("text.zig").decodeLeaky(alloc, case.kind, case.text, .{});
                const encoded = try encodeAlloc(alloc, source.value, .{});
                const root = try std.json.parseFromSliceLeaky(Json, alloc, encoded, .{ .parse_numbers = false });
                const expected = try decodeLeakyMeasured(alloc, case.kind, root, .{});
                const actual = try decodeBytesLeakyMeasured(alloc, case.kind, encoded, .{});
                try std.testing.expectEqual(expected.work, actual.work);
                try std.testing.expectEqual(expected.wire_bytes, actual.wire_bytes);
                const old_wire = try @import("storage.zig").encodeAlloc(alloc, expected.value, .{});
                const new_wire = try @import("storage.zig").encodeAlloc(alloc, actual.value, .{});
                try std.testing.expectEqualSlices(u8, old_wire, new_wire);
                if (quotas) {
                    try std.testing.expectError(error.SqlProgramLimitExceeded, decodeBytesLeakyMeasured(alloc, case.kind, encoded, .{ .wire_bytes = actual.wire_bytes - 1 }));
                    try std.testing.expectError(error.SqlProgramLimitExceeded, decodeBytesLeakyMeasured(alloc, case.kind, encoded, .{ .values = .{ .work = actual.work - 1 } }));
                }
            }
        }
    };
    try Fixture.run(std.testing.allocator, true);
    try @import("antfly_platform").allocator.checkAllAllocationFailures(std.testing.allocator, Fixture.run, .{false});
}

test "SQL streaming document array malformed envelopes preserve legacy diagnostics and cancellation" {
    const a = std.testing.allocator;
    const base = "{{\"dimensions\":[{{\"length\":1,\"lower_bound\":-3}}],\"values\":[{s}],\"sql_nulls\":[{s}]}}";
    for ([_]struct { kind: arrays.ElementType, value: []const u8, flag: []const u8 }{
        .{ .kind = .int64, .value = "7", .flag = "false" },
        .{ .kind = .int16, .value = "\"32768\"", .flag = "false" },
        .{ .kind = .text, .value = "\"\\u0000\"", .flag = "false" },
        .{ .kind = .boolean, .value = "false", .flag = "true" },
        .{ .kind = .numeric, .value = "\"bad\"", .flag = "false" },
        .{ .kind = .jsonb, .value = "{\"x\":1,\"x\":2}", .flag = "false" },
        .{ .kind = .text, .value = "null", .flag = "null" },
    }) |case| {
        var arena = std.heap.ArenaAllocator.init(a);
        defer arena.deinit();
        const aa = arena.allocator();
        const input = try std.fmt.allocPrint(aa, base, .{ case.value, case.flag });
        const Legacy = struct {
            fn decode(alloc: A, kind: arrays.ElementType, bytes: []const u8) !void {
                const json = try std.json.parseFromSliceLeaky(Json, alloc, bytes, .{ .parse_numbers = false });
                _ = try decodeLeakyMeasured(alloc, kind, json, .{});
            }
        };
        var expected: anyerror = error.UnexpectedSuccess;
        Legacy.decode(aa, case.kind, input) catch |err| {
            expected = err;
        };
        try std.testing.expect(expected != error.UnexpectedSuccess);
        try std.testing.expectError(expected, decodeBytesLeakyMeasured(aa, case.kind, input, .{}));
    }
    const Cancel = struct {
        fn poll(_: ?*anyopaque) !void {
            return error.Canceled;
        }
    };
    var none = std.heap.FixedBufferAllocator.init(&.{});
    var context: @import("../numeric/value.zig").Context = .{ .alloc = none.allocator(), .checkpoint = Cancel.poll };
    try std.testing.expectError(error.Canceled, decodeBytesLeakyMeasured(none.allocator(), .int64, "", .{ .context = &context }));
}

test "SQL prepared array envelope decoders retain exact footprint without another validation walk" {
    const a = std.testing.allocator;
    const Case = struct { kind: arrays.ElementType, text: []const u8 };
    const cases = [_]Case{
        .{ .kind = .int64, .text = "{\"dimensions\":[{\"length\":2,\"lower_bound\":-3}],\"values\":[\"7\",null],\"sql_nulls\":[false,true]}" },
        .{ .kind = .jsonb, .text = "{\"dimensions\":[{\"length\":2,\"lower_bound\":-3}],\"values\":[{\"x\":\"é\"},null],\"sql_nulls\":[false,true]}" },
        .{ .kind = .numeric, .text = "{\"dimensions\":[{\"length\":2,\"lower_bound\":-3}],\"values\":[\"1.2300\",null],\"sql_nulls\":[false,true]}" },
    };
    for (cases) |case| {
        const parsed = try std.json.parseFromSlice(Json, a, case.text, .{ .allocate = .alloc_always });
        defer parsed.deinit();
        var borrowed = try decodeBorrowed(a, case.kind, parsed.value, .{});
        defer borrowed.deinit();
        var arena = std.heap.ArenaAllocator.init(a);
        defer arena.deinit();
        const direct = try decodeLeaky(arena.allocator(), case.kind, parsed.value, .{});
        const text = (try decodeBytesLeakyMeasured(arena.allocator(), case.kind, case.text, .{})).value;
        for ([_]arrays.Value{ borrowed.value, direct, text }) |value| {
            try std.testing.expect(value.stored != null or value.prepared_footprint != null);
            var uncached = value;
            uncached.prepared_footprint = null;
            try std.testing.expectEqual(try uncached.retainedBytes(), try value.retainedBytes());
            try std.testing.expectError(error.SqlProgramLimitExceeded, value.validate(.{ .elements = 1 }));
        }
    }
}
