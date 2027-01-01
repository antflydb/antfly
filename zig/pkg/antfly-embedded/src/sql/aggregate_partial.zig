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

//! Versioned exact reducer interchange shared by spill and worker handoffs.
//! The fixed prefix stores native i128/f64 states; variable typed values retain
//! SQL NULL separately from JSON null. Decode proves the aggregate signature
//! before importing any state. Callers own decoded states and encoded bytes.
const std = @import("std");
const stable_sort = @import("../common/stable_sort.zig");
const operators = @import("operators.zig");
const Datum = @import("scalar.zig").Datum;
const A = std.mem.Allocator;
const magic = "AGS\x02";
const wide_magic = "AGW\x01";

/// One representation contract for every partial consumer. Typed states borrow
/// page-owned payloads; decoded and reader-produced payloads use caller scratch.
pub fn partialCount(group: operators.GroupResult) !usize {
    if (group.typed_states != null and group.state_reader != null) return error.InvalidSqlBackendResponse;
    if ((group.typed_states != null or group.state_reader != null) and group.aggregates.len != 0) return error.InvalidSqlBackendResponse;
    const n = if (group.state_reader) |reader| reader.count else if (group.typed_states) |states| states.len else group.aggregates.len;
    if (group.aggregate_slots) |slots| if (slots.len != n) return error.InvalidSqlBackendResponse;
    return n;
}

pub fn read(a: A, group: operators.GroupResult, index: usize, spec: operators.AggregateSpec) !operators.Aggregate {
    if (index >= try partialCount(group)) return error.InvalidSqlBackendResponse;
    const state = if (group.state_reader) |reader| try reader.read(reader.ptr, a, index) else if (group.typed_states) |states| states[index] else return decode(a, group.aggregates[index], spec);
    if (state.kind != spec.kind or state.input_type != spec.input_type or state.input_element != spec.input_element or state.distinct != spec.distinct) return error.InvalidSqlBackendResponse;
    return state;
}

/// Finalization of a borrowed immutable state must not mutate its NUMERIC
/// result memo or allocate through a shared cache owner's allocator.
pub fn finishBorrowed(a: A, state: operators.Aggregate) !Datum {
    if (state.numeric) |numeric| {
        // The caller often uses a result arena. Clone and finalize in private
        // reclaimable scratch so only the immutable result survives this call.
        var scratch = std.heap.ArenaAllocator.init(@import("memory_budget.zig").reclaimingAllocator(a));
        defer scratch.deinit();
        var owned = try numeric.clone(scratch.allocator());
        defer owned.deinit();
        const value = (try owned.finish(state.kind == .avg)) orelse return .{};
        return operators.cloneDatum(a, Datum.typedNumeric(value));
    }
    // These outputs require result-owned storage rather than a borrowed scalar.
    // In particular BIGINT SUM and integer AVG retain PostgreSQL NUMERIC output.
    if (state.kind == .array_agg or operators.Aggregate.integerNumericOutput(state.kind, state.input_type, state.input_element))
        return state.finishOutput(a);
    return operators.cloneDatum(a, try state.finish());
}

/// Integer AVG carries an exact sum/count, never a floating transition. A
/// nonzero sum for an empty bag is invalid even on the direct NULL fast path.
fn validateIntegerAverage(spec: operators.AggregateSpec, count: u64, sum: i128, numbers: [3]f64, boolean: bool) !void {
    if (!operators.Aggregate.integerAverage(spec.kind, spec.input_type, spec.input_element)) return;
    if (boolean) return error.InvalidSqlSpill;
    for (numbers) |number| if (number != 0) return error.InvalidSqlSpill;
    const upper: i128 = switch (spec.input_element.?) {
        .int16 => std.math.maxInt(i16),
        .int32 => std.math.maxInt(i32),
        .int64 => std.math.maxInt(i64),
        else => unreachable,
    };
    if (sum < (-upper - 1) * count or sum > upper * count) return error.InvalidSqlSpill;
}

fn finishIntegerTransition(a: A, spec: operators.AggregateSpec, count: i64, sum: i128) !Datum {
    if (count == 0) return .{};
    if (operators.Aggregate.integerAverage(spec.kind, spec.input_type, spec.input_element))
        return operators.Aggregate.integerAverageOutput(a, sum, @intCast(count));
    if (operators.Aggregate.bigintSum(spec.kind, spec.input_type, spec.input_element))
        return operators.Aggregate.integerSumOutput(a, sum);
    return Datum.json(.{ .integer = std.math.cast(i64, sum) orelse return error.SqlNumericOutOfRange });
}

/// Providers finish primitive native transitions without constructing reducers.
pub fn finish(a: A, scratch: A, group: operators.GroupResult, index: usize, spec: operators.AggregateSpec) !Datum {
    if (index >= try partialCount(group)) return error.InvalidSqlBackendResponse;
    if (group.state_reader) |reader| if (reader.finish) |kernel| return kernel(reader.ptr, a, index, spec);
    return finishBorrowed(a, try read(scratch, group, index, spec));
}
fn integerLane(block: @import("spill.zig").ColumnarBlock, row: usize, column: usize) !i64 {
    const value = try block.cell(row, column);
    if (value.sql_null or value.value != .integer or value.numeric != null) return error.InvalidSqlSpill;
    return value.value.integer;
}
pub fn finishPhysical(a: A, block: @import("spill.zig").ColumnarBlock, row: usize, column: usize, spec: operators.AggregateSpec) !Datum {
    if (!physicalEligible(spec) or column > block.values.len or physicalColumns(spec).len > block.values.len - column) return error.InvalidSqlSpill;
    const count = try integerLane(block, row, column);
    if (count < 0) return error.InvalidSqlSpill;
    if (spec.kind == .count) return Datum.json(.{ .integer = count });
    if (spec.sumsIntegers()) {
        const low: u64 = @bitCast(try integerLane(block, row, column + 1));
        const high: u64 = @bitCast(try integerLane(block, row, column + 2));
        const sum: i128 = @bitCast(@as(u128, high) << 64 | low);
        try validateIntegerAverage(spec, @intCast(count), sum, @splat(0), false);
        return finishIntegerTransition(a, spec, count, sum);
    }
    if (spec.kind == .bool_and or spec.kind == .bool_or) {
        const value = try block.cell(row, column + 1);
        if (value.sql_null or value.value != .bool) return error.InvalidSqlSpill;
        return if (count == 0) .{} else value;
    }
    // Variable coefficients, extrema and floating validation preserve the
    // established exact semantics and immutable cache ownership.
    var scratch = std.heap.ArenaAllocator.init(@import("memory_budget.zig").reclaimingAllocator(a));
    defer scratch.deinit();
    const state = try readPhysical(scratch.allocator(), block, row, column, spec);
    return operators.cloneDatum(a, try state.finishOutput(scratch.allocator()));
}

/// Native aggregate block layout. Fixed counters and transition bits are
/// independent physical columns; extrema use the existing typed scalar codec,
/// and exact NUMERIC keeps its portable coefficient buffer. No AGS row envelope
/// or signature is repeated for every group; the enclosing recipe binds it.
pub const physical_width = 9;
pub fn physicalEligible(spec: operators.AggregateSpec) bool {
    return !spec.distinct and switch (spec.kind) {
        .count, .sum, .avg, .min, .max, .bool_and, .bool_or => true,
        .pattern_set, .array_agg => false,
    };
}
pub fn physicalColumns(spec: operators.AggregateSpec) []const u8 {
    return switch (spec.kind) {
        .count => &.{0},
        .sum => if (spec.input_element == .numeric) &.{ 0, 8 } else if (spec.input_type == .integer) &.{ 0, 1, 2 } else if (spec.input_element == .float32) &.{ 0, 3 } else &.{ 0, 3, 4 },
        .avg => if (spec.input_element == .numeric) &.{ 0, 8 } else if (operators.Aggregate.integerAverage(spec.kind, spec.input_type, spec.input_element)) &.{ 0, 1, 2 } else &.{ 0, 5 },
        .min, .max => &.{ 0, 7 },
        .bool_and, .bool_or => &.{ 0, 6 },
        .pattern_set, .array_agg => &.{},
    };
}
pub fn physicalWidth(inputs: anytype) usize {
    var width: usize = 0;
    for (inputs) |input| width += physicalColumns(input.spec).len;
    return width;
}
pub fn physicalOffset(inputs: anytype, column: usize) usize {
    return physicalWidth(inputs[0..column]);
}
pub fn physicalCells(a: A, state: operators.Aggregate) ![physical_width]Datum {
    const spec: operators.AggregateSpec = .{ .kind = state.kind, .input_type = state.input_type, .input_element = state.input_element, .distinct = state.distinct };
    if (!physicalEligible(spec) or state.wide != null or state.patterns != null or state.collection != null or state.count > std.math.maxInt(i64)) return error.InvalidSqlSpill;
    try validateIntegerAverage(spec, state.count, state.integer_sum, .{ state.number_sum, state.compensation, state.mean }, state.boolean);
    const bits: u128 = @bitCast(state.integer_sum);
    var numeric: Datum = .{};
    if (state.numeric) |reducer| {
        if (reducer.state.count != state.count) return error.InvalidSqlSpill;
        var ctx: @import("numeric/value.zig").Context = .{ .alloc = a };
        const bytes = try a.alloc(u8, try reducer.state.encodedSize(&ctx));
        var writer: std.Io.Writer = .fixed(bytes);
        try reducer.state.encode(&ctx, &writer);
        numeric = Datum.json(.{ .string = bytes });
    }
    return .{
        Datum.json(.{ .integer = @intCast(state.count) }),
        Datum.json(.{ .integer = @bitCast(@as(u64, @truncate(bits))) }),
        Datum.json(.{ .integer = @bitCast(@as(u64, @truncate(bits >> 64))) }),
        Datum.json(.{ .integer = @bitCast(state.number_sum) }),
        Datum.json(.{ .integer = @bitCast(state.compensation) }),
        Datum.json(.{ .integer = @bitCast(state.mean) }),
        Datum.json(.{ .bool = state.boolean }),
        if (state.selected) |selected| selected.row.values[0] else .{},
        numeric,
    };
}
pub fn readPhysical(a: A, block: @import("spill.zig").ColumnarBlock, row: usize, column: usize, spec: operators.AggregateSpec) !operators.Aggregate {
    const lanes = physicalColumns(spec);
    if (!physicalEligible(spec) or column > block.values.len or lanes.len > block.values.len - column) return error.InvalidSqlSpill;
    var cells: [physical_width]Datum = @splat(.{});
    @memset(cells[0..6], Datum.json(.{ .integer = 0 }));
    cells[6] = Datum.json(.{ .bool = false });
    for (lanes, 0..) |lane, offset| cells[lane] = try block.cell(row, column + offset);
    return readPhysicalCells(a, cells, spec);
}
pub fn readPhysicalCells(a: A, cells: [physical_width]Datum, spec: operators.AggregateSpec) !operators.Aggregate {
    if (!physicalEligible(spec)) return error.InvalidSqlSpill;
    for (cells[0..6]) |lane| if (lane.sql_null or lane.value != .integer or lane.numeric != null) return error.InvalidSqlSpill;
    if (cells[0].value.integer < 0 or cells[6].sql_null or cells[6].value != .bool) return error.InvalidSqlSpill;
    var state = try operators.Aggregate.initTyped(a, spec.kind, spec.input_type, spec.input_element);
    errdefer state.deinit();
    state.count = @intCast(cells[0].value.integer);
    const low: u64 = @bitCast(cells[1].value.integer);
    const high: u64 = @bitCast(cells[2].value.integer);
    state.integer_sum = @bitCast(@as(u128, high) << 64 | low);
    state.number_sum = @bitCast(cells[3].value.integer);
    state.compensation = @bitCast(cells[4].value.integer);
    state.mean = @bitCast(cells[5].value.integer);
    state.boolean = cells[6].value.bool;
    try validateIntegerAverage(spec, state.count, state.integer_sum, .{ state.number_sum, state.compensation, state.mean }, state.boolean);
    const sql_floating = spec.input_element == .float32 or spec.input_element == .float64;
    for ([_]f64{ state.number_sum, state.compensation, state.mean }, 0..) |number, lane| {
        if (!std.math.isFinite(number) and !(sql_floating and ((lane == 0 and spec.kind == .sum) or (lane == 2 and spec.kind == .avg)))) return error.InvalidSqlSpill;
    }
    if (spec.kind == .sum and spec.input_element == .float32) {
        const rounded: f32 = @floatCast(state.number_sum);
        if ((state.number_sum != @as(f64, rounded) and !(std.math.isNan(state.number_sum) and std.math.isNan(rounded))) or state.compensation != 0 or state.mean != 0) return error.InvalidSqlSpill;
    }
    if (state.numeric) |reducer| {
        if (cells[8].sql_null or cells[8].value != .string or state.integer_sum != 0 or state.number_sum != 0 or state.compensation != 0 or state.mean != 0 or state.boolean) return error.InvalidSqlSpill;
        var ctx: @import("numeric/value.zig").Context = .{ .alloc = a };
        reducer.state = try @import("numeric/aggregate.zig").decode(&ctx, cells[8].value.string);
        if (reducer.state.count != state.count) return error.InvalidSqlSpill;
    } else if (!cells[8].sql_null) return error.InvalidSqlSpill;
    const selected = cells[7];
    if (!selected.sql_null) {
        if ((spec.kind != .min and spec.kind != .max) or state.count == 0) return error.InvalidSqlSpill;
        const valid = switch (spec.input_type orelse .json) {
            .integer => selected.value == .integer,
            .number => selected.numeric != null or selected.value == .integer or selected.value == .float,
            .boolean => selected.value == .bool,
            .string, .datetime, .uuid => selected.value == .string,
            .json => true,
            .array => selected.array != null,
            .enumeration => selected.enumeration() != null,
            .bytea => selected.bytes() != null,
            .void => false,
            .numrange, .daterange, .tsrange, .tstzrange => selected.range() != null and @import("range/value.zig").kindFromType(spec.input_type.?) == selected.range().?.kind,
        };
        if (!valid) return error.InvalidSqlSpill;
        state.selected = try @TypeOf(state.selected.?).init(a, .{ .values = &.{selected}, .keys = &.{}, .ordinal = 0 });
    } else if ((spec.kind == .min or spec.kind == .max) and state.count != 0) return error.InvalidSqlSpill;
    return state;
}
/// Finalize selected schema-bound transitions without constructing a block.
pub fn finishPhysicalCells(a: A, cells: [physical_width]Datum, spec: operators.AggregateSpec) !Datum {
    const counter = cells[0];
    if (!physicalEligible(spec) or counter.sql_null or counter.numeric != null or counter.value != .integer or counter.value.integer < 0) return error.InvalidSqlSpill;
    const count = counter.value.integer;
    if (spec.kind == .count) return counter;
    if (spec.sumsIntegers()) {
        for (cells[1..3]) |lane| if (lane.sql_null or lane.value != .integer or lane.numeric != null) return error.InvalidSqlSpill;
        const low: u64 = @bitCast(cells[1].value.integer);
        const high: u64 = @bitCast(cells[2].value.integer);
        const sum: i128 = @bitCast(@as(u128, high) << 64 | low);
        if (spec.kind == .avg) {
            var numbers: [3]f64 = undefined;
            for (cells[3..6], &numbers) |lane, *number| {
                if (lane.sql_null or lane.value != .integer or lane.numeric != null) return error.InvalidSqlSpill;
                number.* = @bitCast(lane.value.integer);
            }
            if (cells[6].sql_null or cells[6].value != .bool or !cells[7].sql_null or !cells[8].sql_null) return error.InvalidSqlSpill;
            try validateIntegerAverage(spec, @intCast(count), sum, numbers, cells[6].value.bool);
        }
        return finishIntegerTransition(a, spec, count, sum);
    }
    if (spec.kind == .bool_and or spec.kind == .bool_or) {
        if (cells[6].sql_null or cells[6].value != .bool) return error.InvalidSqlSpill;
        return if (count == 0) .{} else cells[6];
    }
    var scratch = std.heap.ArenaAllocator.init(@import("memory_budget.zig").reclaimingAllocator(a));
    defer scratch.deinit();
    // This reducer is privately decoded in scratch, so finalization can memoize
    // in place. Borrowed cached reducers still use finishBorrowed above.
    const state = try readPhysicalCells(scratch.allocator(), cells, spec);
    return operators.cloneDatum(a, try state.finishOutput(scratch.allocator()));
}

/// Clone only the selected row's state across a page-owner boundary.
pub fn cloneBorrowed(a: A, source: operators.Aggregate) !operators.Aggregate {
    if (source.distinct or source.patterns != null or source.collection != null) {
        const encoded = try cell(a, source);
        defer a.free(encoded.value.string);
        return decode(a, encoded, .{ .kind = source.kind, .input_type = source.input_type, .input_element = source.input_element, .distinct = source.distinct });
    }
    var state = source;
    state.alloc = a;
    state.numeric = null;
    state.selected = null;
    errdefer state.deinit();
    if (source.numeric) |numeric| {
        const copy = try a.create(@import("numeric/aggregate.zig").Reducer);
        errdefer a.destroy(copy);
        copy.* = try numeric.clone(a);
        state.numeric = copy;
    }
    if (source.selected) |selected| state.selected = try @TypeOf(state.selected.?).init(a, selected.row);
    return state;
}

fn elementId(identity: ?@import("array/value.zig").ElementType) u8 {
    return if (identity) |kind| switch (kind) {
        .text => 0,
        .int16 => 1,
        .int32 => 2,
        .int64 => 3,
        .float32 => 4,
        .float64 => 5,
        .boolean => 6,
        .uuid => 7,
        .jsonb => 8,
        .numeric => 9,
    } else 255;
}

// Wire IDs are explicit: AST enum insertion/reordering cannot reinterpret a
// persisted state. Changing these IDs or the layout requires a new version.
fn kindId(kind: operators.Aggregate.Kind) u8 {
    return switch (kind) {
        .count => 1,
        .sum => 2,
        .avg => 3,
        .min => 4,
        .max => 5,
        .bool_and => 6,
        .bool_or => 7,
        .pattern_set => 8,
        .array_agg => 9,
    };
}
fn typeId(type_: ?@import("ast.zig").ColumnType) u8 {
    return if (type_) |kind| switch (kind) {
        .string => 1,
        .integer => 2,
        .number => 3,
        .boolean => 4,
        .datetime => 5,
        .json => 6,
        .uuid => 7,
        .array => 8,
        .numrange => 9,
        .daterange => 10,
        .tsrange => 11,
        .tstzrange => 12,
        .enumeration => 13,
        .bytea => 14,
        .void => 15,
    } else 255;
}

pub fn encode(a: A, states: []const operators.Aggregate) ![]const Datum {
    const values = try a.alloc(Datum, states.len);
    var done: usize = 0;
    errdefer {
        for (values[0..done]) |value| a.free(value.value.string);
        a.free(values);
    }
    for (states, values) |state, *value| {
        value.* = try cell(a, state);
        done += 1;
    }
    return values;
}

const Encoder = struct {
    a: A,
    bytes: std.ArrayList(u8) = .empty,
    fn raw(self: *Encoder, value: []const u8) !void {
        try self.bytes.appendSlice(self.a, value);
    }
    fn integer(self: *Encoder, comptime T: type, value: T) !void {
        var bytes: [@sizeOf(T)]u8 = undefined;
        std.mem.writeInt(T, &bytes, value, .little);
        try self.raw(&bytes);
    }
    fn text(self: *Encoder, value: []const u8) !void {
        try self.integer(u64, @intCast(value.len));
        try self.raw(value);
    }
    fn datum(self: *Encoder, value: Datum) !void {
        try value.validateTemporal();
        if (value.patterns() != null) return error.InvalidSqlSpill;
        if (value.sql_null) return self.raw(&.{0});
        if (value.isVoid() or value.array != null or value.numeric != null or value.temporal() != null or value.range() != null or value.enumeration() != null or value.bytes() != null) {
            // Reuse the portable typed-block codec; a typed value's scalar
            // JSON placeholder is not its value or its element identity.
            const encoded = try @import("spill.zig").encodeColumnarBlockAlloc(self.a, &.{.{ .values = &.{value}, .keys = &.{}, .ordinal = 0 }}, 16 << 20);
            defer self.a.free(encoded);
            try self.raw(&.{8});
            return self.text(encoded);
        }
        switch (value.value) {
            .null => try self.raw(&.{1}),
            .bool => |v| try self.raw(&.{ 2, @intFromBool(v) }),
            .integer => |v| {
                try self.raw(&.{3});
                try self.integer(i64, v);
            },
            .float => |v| {
                try self.raw(&.{4});
                try self.integer(u64, @bitCast(v));
            },
            .string => |v| {
                try self.raw(&.{5});
                try self.text(v);
            },
            .number_string => |v| {
                try self.raw(&.{6});
                try self.text(v);
            },
            else => {
                const json = try std.json.Stringify.valueAlloc(self.a, value.value, .{});
                defer self.a.free(json);
                try self.raw(&.{7});
                try self.text(json);
            },
        }
    }
};
const Decoder = struct {
    sql_floating: bool = false,
    a: A,
    bytes: []const u8,
    position: usize = 0,
    fn raw(self: *Decoder, size: usize) ![]const u8 {
        if (size > self.bytes.len - self.position) return error.InvalidSqlSpill;
        const value = self.bytes[self.position..][0..size];
        self.position += size;
        return value;
    }
    fn integer(self: *Decoder, comptime T: type) !T {
        return std.mem.readInt(T, (try self.raw(@sizeOf(T)))[0..@sizeOf(T)], .little);
    }
    fn text(self: *Decoder) ![]const u8 {
        const size = std.math.cast(usize, try self.integer(u64)) orelse return error.InvalidSqlSpill;
        return self.raw(size);
    }
    fn wideFields(self: *Decoder, spec: operators.AggregateSpec) !struct { count: []const u8, total: []const u8 } {
        const signature = try self.raw(3);
        if (signature[0] != kindId(spec.kind) or signature[1] != typeId(spec.input_type) or signature[2] != elementId(spec.input_element) or spec.distinct or (spec.kind != .sum and spec.kind != .avg)) return error.InvalidSqlSpill;
        const count = try self.text();
        const total = try self.text();
        if (count.len == 0 or total.len == 0 or self.position != self.bytes.len) return error.InvalidSqlSpill;
        return .{ .count = count, .total = total };
    }
    fn datum(self: *Decoder) !Datum {
        return switch (try self.integer(u8)) {
            0 => .{},
            1 => Datum.json(.null),
            2 => blk: {
                const value = try self.integer(u8);
                if (value > 1) return error.InvalidSqlSpill;
                break :blk Datum.json(.{ .bool = value == 1 });
            },
            3 => Datum.json(.{ .integer = try self.integer(i64) }),
            4 => blk: {
                const value: f64 = @bitCast(try self.integer(u64));
                if (!std.math.isFinite(value) and !self.sql_floating) return error.InvalidSqlSpill;
                break :blk Datum.json(.{ .float = value });
            },
            5 => Datum.json(.{ .string = try self.text() }),
            6 => Datum.json(.{ .number_string = try self.text() }),
            7 => Datum.json(try std.json.parseFromSliceLeaky(std.json.Value, self.a, try self.text(), .{ .allocate = .alloc_always, .parse_numbers = false })),
            8 => blk: {
                const block = try @import("spill.zig").decodeColumnarBlockInArena(self.a, try self.text(), 16 << 20);
                if (block.count() != 1 or block.values.len != 1 or block.keys.len != 0) return error.InvalidSqlSpill;
                const value = try block.cell(0, 0);
                if (value.sql_null or (!value.isVoid() and value.array == null and value.numeric == null and value.temporal() == null and value.range() == null and value.enumeration() == null and value.bytes() == null)) return error.InvalidSqlSpill;
                break :blk value;
            },
            else => error.InvalidSqlSpill,
        };
    }
};

pub fn cell(a: A, state: operators.Aggregate) !Datum {
    var encoder: Encoder = .{ .a = a };
    errdefer encoder.bytes.deinit(a);
    if (state.distinct_support) |support| {
        if (state.kind != .count or !state.distinct or state.input_type != .integer or state.distinct_values.items.len != 0) return error.InvalidSqlSpill;
        try encoder.raw("AGB\x01");
        try encoder.raw(&.{ kindId(state.kind), typeId(state.input_type), elementId(state.input_element) });
        try encoder.integer(u64, state.count);
        const keys = try a.alloc(i64, support.words.count());
        defer a.free(keys);
        var iterator = support.words.keyIterator();
        var i: usize = 0;
        while (iterator.next()) |key| : (i += 1) keys[i] = key.*;
        stable_sort.sort(i64, keys, {}, std.sort.asc(i64));
        try encoder.integer(u64, keys.len);
        for (keys) |key| {
            try encoder.integer(i64, key);
            try encoder.integer(u64, support.words.get(key).?);
        }
        return Datum.json(.{ .string = try encoder.bytes.toOwnedSlice(a) });
    }
    if (state.wide) |wide| {
        try encoder.raw(wide_magic);
        try encoder.raw(&.{ kindId(state.kind), typeId(state.input_type), elementId(state.input_element) });
        if (state.distinct or (state.kind != .sum and state.kind != .avg)) return error.InvalidSqlSpill;
        var ctx: @import("numeric/value.zig").Context = .{ .alloc = a, .allow_wide_weight = true };
        const count = try @import("numeric/value.zig").format(&ctx, wide.count.value);
        defer a.free(count);
        const total = try @import("numeric/value.zig").format(&ctx, wide.total.value);
        defer a.free(total);
        try encoder.text(count);
        try encoder.text(total);
        return Datum.json(.{ .string = try encoder.bytes.toOwnedSlice(a) });
    }
    try encoder.raw(magic);
    try encoder.raw(&.{ kindId(state.kind), typeId(state.input_type), @intFromBool(state.distinct), @intFromBool(state.boolean), elementId(state.input_element) });
    try encoder.integer(u64, state.count);
    try encoder.integer(i128, state.integer_sum);
    inline for (.{ state.number_sum, state.compensation, state.mean }) |value| try encoder.integer(u64, @bitCast(value));
    const exact = state.input_element == .numeric and (state.kind == .sum or state.kind == .avg);
    if (exact != (state.numeric != null)) return error.InvalidSqlSpill;
    try encoder.raw(&.{@intFromBool(exact)});
    if (state.numeric) |reducer| {
        if (reducer.state.count != state.count) return error.InvalidSqlSpill;
        var context: @import("numeric/value.zig").Context = .{ .alloc = a };
        const size = try reducer.state.encodedSize(&context);
        try encoder.integer(u64, @intCast(size));
        const buffer = try encoder.bytes.addManyAsSlice(a, size);
        var writer: std.Io.Writer = .fixed(buffer);
        try reducer.state.encode(&context, &writer);
    }
    try encoder.datum(if (state.selected) |v| v.row.values[0] else .{});
    if (state.collection) |collection| {
        try encoder.integer(u64, @intCast(collection.values.items.len));
        for (collection.values.items) |value| try encoder.datum(value);
    } else {
        try encoder.integer(u64, @intCast(state.distinct_values.items.len));
        for (state.distinct_values.items) |entry| try encoder.datum(entry.row.row.values[0]);
    }
    const null_position: u64 = if (state.patterns) |patterns| blk: {
        for (patterns.values.items, 0..) |value, index| if (value == .null) break :blk @intCast(index);
        break :blk std.math.maxInt(u64);
    } else std.math.maxInt(u64);
    try encoder.integer(u64, null_position);
    return Datum.json(.{ .string = try encoder.bytes.toOwnedSlice(a) });
}

/// Borrowed primitive checkpoint lanes. The AGS wire version and signature are
/// identical to scalar restore; extrema borrow their winning payload until merge.
pub const Fixed = struct { count: u64, sum: i128, boolean: bool, selected: Datum, numeric: ?@import("numeric/aggregate.zig").State = null };
pub fn fixedEligible(spec: operators.AggregateSpec) bool {
    return !spec.distinct and operators.exactMergeable(spec) and spec.kind != .pattern_set and spec.kind != .array_agg;
}
pub fn decodeFixed(a: A, value: Datum, spec: operators.AggregateSpec) !?Fixed {
    if (!fixedEligible(spec)) return null;
    if (value.sql_null or value.value != .string or value.extension != null or value.array != null or value.numeric != null) return error.InvalidSqlSpill;
    var decoder: Decoder = .{ .a = a, .bytes = value.value.string };
    const version = try decoder.raw(4);
    if (std.mem.eql(u8, version, wide_magic)) {
        // A promoted state cannot fit in Fixed. Check framing and signature
        // before declining the batch. Scalar replay validates both numbers.
        _ = try decoder.wideFields(spec);
        return null;
    }
    if (!std.mem.eql(u8, version, magic)) return error.InvalidSqlSpill;
    const signature = try decoder.raw(5);
    if (signature[0] != kindId(spec.kind) or signature[1] != typeId(spec.input_type) or signature[2] != 0 or signature[3] > 1 or signature[4] != elementId(spec.input_element)) return error.InvalidSqlSpill;
    const count = try decoder.integer(u64);
    if (count > std.math.maxInt(i64)) return error.InvalidSqlSpill;
    const sum = try decoder.integer(i128);
    var numbers: [3]f64 = undefined;
    for (&numbers) |*number| {
        number.* = @bitCast(try decoder.integer(u64));
        if (!std.math.isFinite(number.*)) return error.InvalidSqlSpill;
    }
    try validateIntegerAverage(spec, count, sum, numbers, signature[3] == 1);
    const exact = spec.input_element == .numeric and (spec.kind == .sum or spec.kind == .avg);
    if (try decoder.integer(u8) != @intFromBool(exact)) return error.InvalidSqlSpill;
    var context: @import("numeric/value.zig").Context = .{ .alloc = a };
    var numeric: ?@import("numeric/aggregate.zig").State = if (exact) @import("numeric/aggregate.zig").decode(&context, try decoder.text()) catch |err| return switch (err) {
        error.InvalidNumericAggregateState => error.InvalidSqlSpill,
        else => err,
    } else null;
    var retained = false;
    defer if (!retained) if (numeric) |*state| state.deinit(a);
    if (numeric) |state| if (state.count != count or sum != 0 or numbers[0] != 0 or numbers[1] != 0 or numbers[2] != 0 or signature[3] != 0) return error.InvalidSqlSpill;
    const selected: Datum = switch (try decoder.integer(u8)) {
        0 => .{},
        2 => blk: {
            const boolean = try decoder.integer(u8);
            if (boolean > 1) return error.InvalidSqlSpill;
            break :blk Datum.json(.{ .bool = boolean == 1 });
        },
        3 => Datum.json(.{ .integer = try decoder.integer(i64) }),
        5 => Datum.json(.{ .string = try decoder.text() }),
        else => return null,
    };
    if (selected.sql_null) {
        if ((spec.kind == .min or spec.kind == .max) and count != 0) return error.InvalidSqlSpill;
    } else {
        if ((spec.kind != .min and spec.kind != .max) or count == 0) return error.InvalidSqlSpill;
        const valid = switch (spec.input_type orelse .json) {
            .integer => selected.value == .integer,
            .boolean => selected.value == .bool,
            .string => selected.value == .string,
            else => false,
        };
        if (!valid) return error.InvalidSqlSpill;
    }
    if (try decoder.integer(u64) != 0 or try decoder.integer(u64) != std.math.maxInt(u64) or decoder.position != decoder.bytes.len) return error.InvalidSqlSpill;
    retained = true;
    return .{ .count = count, .sum = sum, .boolean = signature[3] == 1, .selected = selected, .numeric = numeric };
}

pub fn decode(a: A, value: Datum, spec: operators.AggregateSpec) !operators.Aggregate {
    if (value.sql_null or value.patterns() != null or value.value != .string) return error.InvalidSqlSpill;
    var scratch = std.heap.ArenaAllocator.init(@import("memory_budget.zig").reclaimingAllocator(a));
    defer scratch.deinit();
    const sql_floating = spec.input_element == .float32 or spec.input_element == .float64;
    var decoder: Decoder = .{ .a = scratch.allocator(), .bytes = value.value.string, .sql_floating = sql_floating };
    const version = try decoder.raw(4);
    if (std.mem.eql(u8, version, "AGB\x01")) {
        const signature = try decoder.raw(3);
        if (spec.kind != .count or !spec.distinct or spec.input_type != .integer or signature[0] != kindId(spec.kind) or signature[1] != typeId(spec.input_type) or signature[2] != elementId(spec.input_element)) return error.InvalidSqlSpill;
        const count = try decoder.integer(u64);
        const words = try decoder.integer(u64);
        if (count > std.math.maxInt(i64) or words > (decoder.bytes.len - decoder.position) / 16) return error.InvalidSqlSpill;
        var state = try operators.Aggregate.initTyped(a, spec.kind, spec.input_type, spec.input_element);
        errdefer state.deinit();
        state.distinct = true;
        var previous: ?i64 = null;
        for (0..@intCast(words)) |_| {
            const key = try decoder.integer(i64);
            const bits = try decoder.integer(u64);
            if (bits == 0 or key < @divFloor(std.math.minInt(i64), 64) or key > @divFloor(std.math.maxInt(i64), 64) or (previous != null and previous.? >= key)) return error.InvalidSqlSpill;
            previous = key;
            try state.addSupport(.{ .value = .{ .low = key * 64, .words = &.{bits} } });
        }
        if (state.count != count or decoder.position != decoder.bytes.len) return error.InvalidSqlSpill;
        return state;
    }
    if (std.mem.eql(u8, version, wide_magic)) {
        const fields = try decoder.wideFields(spec);
        var state: operators.Aggregate = .{ .alloc = a, .kind = spec.kind, .input_type = spec.input_type, .input_element = spec.input_element, .count = 1 };
        state.wide = try @import("wide_aggregate.zig").State.create(a);
        errdefer state.deinit();
        var ctx: @import("numeric/value.zig").Context = .{ .alloc = a, .allow_wide_weight = true };
        const wide = state.wide.?;
        wide.count = try @import("numeric/value.zig").parse(&ctx, fields.count);
        wide.total = try @import("numeric/value.zig").parse(&ctx, fields.total);
        if (wide.count.value.kind != .finite or wide.count.value.negative or wide.count.value.isZero() or wide.count.value.scale != 0 or (wide.count.value.weight + 1 < wide.count.value.digits.len)) return error.InvalidSqlSpill;
        return state;
    }
    if (!std.mem.eql(u8, version, magic)) return error.InvalidSqlSpill;
    const signature = try decoder.raw(5);
    if (signature[0] != kindId(spec.kind) or signature[1] != typeId(spec.input_type) or signature[2] != @intFromBool(spec.distinct) or signature[3] > 1 or signature[4] != elementId(spec.input_element)) return error.InvalidSqlSpill;
    const count = try decoder.integer(u64);
    if (count > std.math.maxInt(i64)) return error.InvalidSqlSpill;
    const sum = try decoder.integer(i128);
    var numbers: [3]f64 = undefined;
    for (&numbers, 0..) |*v, i| {
        v.* = @bitCast(try decoder.integer(u64));
        if (!std.math.isFinite(v.*) and !(sql_floating and ((i == 0 and spec.kind == .sum) or (i == 2 and spec.kind == .avg)))) return error.InvalidSqlSpill;
    }
    try validateIntegerAverage(spec, count, sum, numbers, signature[3] == 1);
    if (spec.kind == .sum and spec.input_element == .float32) {
        const rounded: f32 = @floatCast(numbers[0]);
        if ((numbers[0] != @as(f64, rounded) and !(std.math.isNan(numbers[0]) and std.math.isNan(rounded))) or numbers[1] != 0 or numbers[2] != 0) return error.InvalidSqlSpill;
    }
    const numeric_flag = try decoder.integer(u8);
    const exact = spec.input_element == .numeric and (spec.kind == .sum or spec.kind == .avg);
    if (numeric_flag != @intFromBool(exact)) return error.InvalidSqlSpill;
    var numeric_context: @import("numeric/value.zig").Context = .{ .alloc = scratch.allocator() };
    var checkpoint: ?@import("numeric/aggregate.zig").State = if (exact) @import("numeric/aggregate.zig").decode(&numeric_context, try decoder.text()) catch |err| return switch (err) {
        error.InvalidNumericAggregateState => error.InvalidSqlSpill,
        else => err,
    } else null;
    defer if (checkpoint) |*state| state.deinit(scratch.allocator());
    if (checkpoint) |state| {
        if (state.count != count or sum != 0 or numbers[0] != 0 or numbers[1] != 0 or numbers[2] != 0 or signature[3] != 0) return error.InvalidSqlSpill;
    }
    const selected = try decoder.datum();
    if (!selected.sql_null) if (spec.input_type) |type_| {
        const valid = switch (type_) {
            .integer => selected.value == .integer,
            .number => selected.numeric != null or selected.value == .integer or selected.value == .float,
            .boolean => selected.value == .bool,
            .string, .uuid => selected.value == .string,
            .datetime => selected.value == .string or (selected.temporal() != null and selected.temporal().?.kind() == .timestamp_tz),
            .numrange, .daterange, .tsrange, .tstzrange => selected.range() != null and @import("range/value.zig").kindFromType(type_) == selected.range().?.kind,
            .json => selected.temporal() == null and selected.range() == null and selected.enumeration() == null and selected.bytes() == null,
            .array => selected.array != null,
            .enumeration => selected.enumeration() != null,
            .bytea => selected.bytes() != null,
            .void => false,
        };
        if (!valid) return error.InvalidSqlSpill;
    };
    const members = try decoder.integer(u64);
    if (members > decoder.bytes.len - decoder.position) return error.InvalidSqlSpill;
    var state = try operators.Aggregate.initTyped(a, spec.kind, spec.input_type, spec.input_element);
    errdefer state.deinit();
    state.distinct = spec.distinct;
    for (0..@as(usize, @intCast(members))) |_| try state.update(try decoder.datum());
    const null_position = try decoder.integer(u64);
    const has_null = null_position != std.math.maxInt(u64);
    if (decoder.position != decoder.bytes.len or (has_null and (spec.kind != .pattern_set or null_position > members))) return error.InvalidSqlSpill;
    if (has_null) {
        try state.update(.{});
        const items = state.patterns.?.values.items;
        const index: usize = @intCast(null_position);
        std.mem.copyBackwards(std.json.Value, items[index + 1 ..], items[index .. items.len - 1]);
        items[index] = .null;
    }
    if (spec.distinct or spec.kind == .array_agg) {
        if (state.count != count or state.integer_sum != sum or state.number_sum != numbers[0] or state.compensation != numbers[1] or state.mean != numbers[2] or state.boolean != (signature[3] == 1)) return error.InvalidSqlSpill;
    } else if (members != 0) return error.InvalidSqlSpill;
    if (checkpoint) |incoming| {
        if (spec.distinct) {
            if (!try incoming.equivalent(&numeric_context, state.numeric.?.state)) return error.InvalidSqlSpill;
        } else {
            var owned_context: @import("numeric/value.zig").Context = .{ .alloc = a };
            const replacement = try incoming.clone(&owned_context);
            state.numeric.?.state.deinit(a);
            state.numeric.?.state = replacement;
        }
    }
    state.count = count;
    state.integer_sum = sum;
    state.number_sum = numbers[0];
    state.compensation = numbers[1];
    state.mean = numbers[2];
    state.boolean = signature[3] == 1;
    if (!selected.sql_null) {
        if ((spec.kind != .min and spec.kind != .max) or count == 0) return error.InvalidSqlSpill;
        const Owner = @TypeOf(state.selected.?);
        const owned = try Owner.init(a, .{ .values = &.{selected}, .keys = &.{}, .ordinal = 0 });
        if (state.selected) |*old| old.deinit();
        state.selected = owned;
    } else if ((spec.kind == .min or spec.kind == .max) and count != 0) return error.InvalidSqlSpill;
    return state;
}

test "SQL real SUM partials preserve rounded transitions across restore and merge" {
    const a = std.testing.allocator;
    const spec: operators.AggregateSpec = .{ .kind = .sum, .input_type = .number, .input_element = .float32 };
    var left = try operators.Aggregate.initTyped(a, .sum, .number, .float32);
    defer left.deinit();
    var right = try operators.Aggregate.initTyped(a, .sum, .number, .float32);
    defer right.deinit();
    try left.update(Datum.json(.{ .float = 16777216 }));
    try right.update(Datum.json(.{ .float = 1 }));
    const encoded = try cell(a, right);
    defer a.free(encoded.value.string);
    var restored = try decode(a, encoded, spec);
    defer restored.deinit();
    try merge(&left, restored);
    try left.update(Datum.json(.{ .float = -16777216 }));
    try std.testing.expectEqual(@as(f64, 0), (try left.finish()).value.float);
    try std.testing.expectEqual(@as(f64, 0), left.compensation);
    try std.testing.expectError(error.SqlNumericOutOfRange, operators.Aggregate.addRealSum(std.math.floatMax(f32), std.math.floatMax(f32)));
}

fn numericCheckpointScenario(backing: A, corruptions: bool) !void {
    var vtable = backing.vtable.*;
    vtable.resize = A.noResize;
    vtable.remap = A.noRemap;
    const a: A = .{ .ptr = backing.ptr, .vtable = &vtable };
    const numeric = @import("numeric/value.zig");
    var context: numeric.Context = .{ .alloc = a };
    for ([_]operators.Aggregate.Kind{ .sum, .avg }) |kind| {
        for ([_]bool{ false, true }) |distinct| {
            const spec: operators.AggregateSpec = .{ .kind = kind, .input_type = .number, .input_element = .numeric, .distinct = distinct };
            var whole = try operators.Aggregate.initTyped(a, kind, .number, .numeric);
            defer whole.deinit();
            var left = try operators.Aggregate.initTyped(a, kind, .number, .numeric);
            defer left.deinit();
            var right = try operators.Aggregate.initTyped(a, kind, .number, .numeric);
            defer right.deinit();
            whole.distinct = distinct;
            left.distinct = distinct;
            right.distinct = distinct;
            for ([_][]const u8{ "1.20", "2.300", "2.300", "1.200" }, 0..) |text, index| {
                var value = try numeric.parse(&context, text);
                defer value.deinit();
                const datum = Datum.typedNumeric(&value.value);
                try whole.update(datum);
                try (if (index < 2) &left else &right).update(datum);
            }
            try left.update(.{});
            // Finalization is cached; later merge must invalidate that result.
            _ = try left.finish();
            const encoded = try cell(a, right);
            defer a.free(encoded.value.string);
            var restored = try decode(a, encoded, spec);
            defer restored.deinit();
            try merge(&left, restored);
            const expected = (try whole.finish()).numeric.?;
            const actual = (try left.finish()).numeric.?;
            try std.testing.expectEqual(std.math.Order.eq, try numeric.order(&context, expected.*, actual.*));
            try std.testing.expectEqual(expected.scale, actual.scale);
            try std.testing.expectEqual(whole.count, left.count);
            // Decoded state owns its buckets and DISTINCT members.
            const one: numeric.Value = .{ .digits = &.{1} };
            try right.update(Datum.typedNumeric(&one));
            try std.testing.expectEqual(@as(u64, 2), restored.count);
            const replay = (try restored.finish()).numeric.?;
            try std.testing.expectEqual(@as(u16, if (kind == .sum) 3 else 16), replay.scale);
            if (corruptions) {
                for (0..encoded.value.string.len) |length| {
                    try std.testing.expectError(error.InvalidSqlSpill, decode(a, Datum.json(.{ .string = encoded.value.string[0..length] }), spec));
                }
                var incompatible = spec;
                incompatible.input_element = .float64;
                try std.testing.expectError(error.InvalidSqlSpill, decode(a, encoded, incompatible));
                incompatible = spec;
                incompatible.kind = if (kind == .sum) .avg else .sum;
                try std.testing.expectError(error.InvalidSqlSpill, decode(a, encoded, incompatible));
            }
        }
    }
}

test "SQL NUMERIC aggregate checkpoints merge exact SUM AVG and DISTINCT ownership under allocation faults" {
    try numericCheckpointScenario(std.testing.allocator, true);
    try std.testing.checkAllAllocationFailures(std.testing.allocator, numericCheckpointScenario, .{false});
}

test "SQL NUMERIC aggregate extrema partials retain exact values and display scale" {
    const a = std.testing.allocator;
    const exact = @import("numeric/value.zig");
    var context: exact.Context = .{ .alloc = a };
    var number = try exact.parse(&context, "9007199254740993.1200");
    defer number.deinit();
    var state = try operators.Aggregate.init(a, .min, .number);
    defer state.deinit();
    try state.update(Datum.typedNumeric(&number.value));
    const encoded = try cell(a, state);
    defer a.free(encoded.value.string);
    var restored = try decode(a, encoded, .{ .kind = .min, .input_type = .number });
    defer restored.deinit();
    const result = try restored.finish();
    try std.testing.expect(result.numeric != null and !result.sql_null);
    try std.testing.expectEqual(@as(u16, 4), result.numeric.?.scale);
    try std.testing.expectEqual(std.math.Order.eq, try @import("scalar.zig").compareDatums(result, Datum.typedNumeric(&number.value)));
}

/// Merge complete decoded states. DISTINCT uses membership, while ordinary
/// numeric states merge without narrowing intermediate sums.
pub fn merge(target: *operators.Aggregate, source: operators.Aggregate) !void {
    if (target.kind != source.kind or target.input_type != source.input_type or target.input_element != source.input_element or target.distinct != source.distinct) return error.InvalidSqlSpill;
    if (source.collection) |collection| {
        for (collection.values.items) |value| try target.update(value);
        return;
    }
    if (source.distinct) {
        if (source.distinct_support) |support| try target.mergeSupport(support.*);
        if (source.patterns) |patterns| {
            for (patterns.values.items) |value| try target.update(if (value == .null) Datum{} else Datum.json(value));
        } else for (source.distinct_values.items) |entry| try target.update(entry.row.row.values[0]);
        return;
    }
    // Extrema and Boolean reducers observe presence, not bag cardinality.
    // Normalize imported legacy counts before any count-width check; an exact
    // AVG/SUM pass can legitimately share their arbitrarily large bag weight.
    if (operators.Aggregate.presenceOnly(target.kind)) {
        if (source.count == 0) return;
        if (target.kind == .min or target.kind == .max) {
            try target.update(source.selected.?.row.values[0]);
        } else try target.update(Datum.json(.{ .bool = source.boolean }));
        return;
    }
    if (target.wide != null or source.wide != null or ((target.kind == .sum or target.kind == .avg) and source.count > std.math.maxInt(i64) - target.count)) {
        if (target.wide == null) {
            target.wide = try @import("wide_aggregate.zig").State.fromPartial(target.alloc, target.*);
            if (target.numeric) |reducer| {
                reducer.deinit();
                target.alloc.destroy(reducer);
                target.numeric = null;
            }
        }
        const incoming = try @import("wide_aggregate.zig").State.fromPartial(target.alloc, source);
        defer incoming.deinit();
        try target.wide.?.merge(incoming);
        target.count = 1;
        return;
    }
    const total = std.math.add(u64, target.count, source.count) catch return error.SqlNumericOutOfRange;
    if (total > std.math.maxInt(i64)) return error.SqlNumericOutOfRange;
    if (target.numeric) |reducer| {
        const incoming = source.numeric orelse return error.InvalidSqlSpill;
        if (reducer.state.count != target.count or incoming.state.count != source.count) return error.InvalidSqlSpill;
        try reducer.merge(incoming.state);
        target.count = total;
        return;
    }
    if (source.numeric != null) return error.InvalidSqlSpill;
    if (source.count == 0) return;
    switch (target.kind) {
        .count => {},
        .sum => if (target.input_type == .integer) {
            target.integer_sum = std.math.add(i128, target.integer_sum, source.integer_sum) catch return error.SqlNumericOutOfRange;
        } else if (target.count == 0) {
            // Restoring the first partial is an ownership transfer of exact
            // numeric state. Reapplying its compensation can round a persisted
            // answer differently before any other contribution is merged.
            target.number_sum = source.number_sum;
            target.compensation = source.compensation;
        } else if (target.input_element == .float32) {
            target.number_sum = try operators.Aggregate.addRealSum(target.number_sum, source.number_sum);
        } else {
            // Include the incoming compensation when composing local sums.
            for ([_]f64{ source.number_sum, -source.compensation }) |value| {
                try operators.Aggregate.addFloatSum(&target.number_sum, &target.compensation, value);
            }
        },
        .avg => if (operators.Aggregate.integerAverage(target.kind, target.input_type, target.input_element)) {
            target.integer_sum = std.math.add(i128, target.integer_sum, source.integer_sum) catch return error.SqlNumericOutOfRange;
        } else {
            const fraction = @as(f64, @floatFromInt(source.count)) / @as(f64, @floatFromInt(total));
            const delta = source.mean - target.mean;
            if (target.count == 0) {
                target.mean = source.mean;
            } else if (!std.math.isFinite(target.mean) or !std.math.isFinite(source.mean)) {
                target.mean += source.mean;
            } else {
                target.mean = if (std.math.isFinite(delta)) target.mean + delta * fraction else target.mean * (1 - fraction) + source.mean * fraction;
                if (!std.math.isFinite(target.mean)) return error.SqlNumericOutOfRange;
            }
        },
        .bool_and => target.boolean = target.boolean and source.boolean,
        .bool_or => target.boolean = target.boolean or source.boolean,
        .min, .max => try target.update(source.selected.?.row.values[0]),
        .pattern_set, .array_agg => return error.InvalidSqlSpill,
    }
    target.count = total;
}

fn codecScenario(backing: A, corruptions: bool) !void {
    // Arena growth must have a stable allocation count across injected runs.
    var vtable = backing.vtable.*;
    vtable.resize = A.noResize;
    vtable.remap = A.noRemap;
    var arena = std.heap.ArenaAllocator.init(.{ .ptr = backing.ptr, .vtable = &vtable });
    defer arena.deinit();
    const a = arena.allocator();
    const object = try std.json.parseFromSliceLeaky(std.json.Value, a, "{\"k\":null,\"n\":9007199254740993}", .{ .parse_numbers = false });
    const cases = [_]struct { spec: operators.AggregateSpec, inputs: []const Datum }{
        .{ .spec = .{ .kind = .sum, .input_type = .integer }, .inputs = &.{ Datum.json(.{ .integer = std.math.maxInt(i64) }), Datum.json(.{ .integer = std.math.maxInt(i64) }), .{} } },
        .{ .spec = .{ .kind = .sum, .input_type = .number }, .inputs = &.{ Datum.json(.{ .float = 1.0 }), Datum.json(.{ .float = 0.1 }) } },
        .{ .spec = .{ .kind = .avg, .input_type = .number }, .inputs = &.{ Datum.json(.{ .float = 3.5 }), Datum.json(.{ .float = 8.0 }) } },
        .{ .spec = .{ .kind = .min, .input_type = .string }, .inputs = &.{ Datum.json(.{ .string = "z" }), Datum.json(.{ .string = "a\x00b" }) } },
        .{ .spec = .{ .kind = .max, .input_type = .json }, .inputs = &.{Datum.json(.null)} },
        .{ .spec = .{ .kind = .min, .input_type = .json }, .inputs = &.{Datum.json(object)} },
        .{ .spec = .{ .kind = .bool_and, .input_type = .boolean }, .inputs = &.{ Datum.json(.{ .bool = true }), Datum.json(.{ .bool = false }), .{} } },
        .{ .spec = .{ .kind = .sum, .input_type = .integer, .distinct = true }, .inputs = &.{ Datum.json(.{ .integer = 7 }), Datum.json(.{ .integer = 7 }), Datum.json(.{ .integer = 9 }), .{} } },
        .{ .spec = .{ .kind = .pattern_set, .input_type = .string, .distinct = true }, .inputs = &.{ Datum.json(.{ .string = "%cat%" }), Datum.json(.{ .string = "%cat%" }), .{} } },
    };
    for (cases) |case| {
        var state = try operators.Aggregate.init(a, case.spec.kind, case.spec.input_type);
        defer state.deinit();
        state.distinct = case.spec.distinct;
        for (case.inputs) |value| try state.update(value);
        const encoded = try cell(a, state);
        var decoded = try decode(a, encoded, case.spec);
        defer decoded.deinit();
        try std.testing.expectEqual(state.count, decoded.count);
        try std.testing.expectEqual(state.integer_sum, decoded.integer_sum);
        try std.testing.expectEqual(state.number_sum, decoded.number_sum);
        try std.testing.expectEqual(state.compensation, decoded.compensation);
        try std.testing.expectEqual(state.mean, decoded.mean);
        if (state.selected) |v| {
            const result = decoded.selected.?.row.values[0];
            try std.testing.expectEqual(v.row.values[0].sql_null, result.sql_null);
            const expected_json = try std.json.Stringify.valueAlloc(a, v.row.values[0].value, .{});
            const actual_json = try std.json.Stringify.valueAlloc(a, result.value, .{});
            try std.testing.expectEqualStrings(expected_json, actual_json);
        }
        if (state.patterns) |v| try std.testing.expectEqual(v.has_null, decoded.patterns.?.has_null);
        try std.testing.expectEqual(state.distinct_values.items.len, decoded.distinct_values.items.len);
        // Every incomplete record and mismatched semantic signature fails closed.
        if (corruptions) for (0..encoded.value.string.len) |length| try std.testing.expectError(error.InvalidSqlSpill, decode(a, Datum.json(.{ .string = encoded.value.string[0..length] }), case.spec));
        var incompatible = case.spec;
        incompatible.distinct = !incompatible.distinct;
        try std.testing.expectError(error.InvalidSqlSpill, decode(a, encoded, incompatible));
    }
}
test "SQL binary aggregate codec preserves exact states and rejects incomplete or mismatched records" {
    try codecScenario(std.testing.allocator, true);
    try std.testing.checkAllAllocationFailures(std.testing.allocator, codecScenario, .{false});
}

// Frozen empty COUNT record: explicit kind=1/type=255, zero native state,
// SQL-null extremum, no distinct members, and no pattern NULL position.
test "SQL aggregate typed-array partials use the shared portable block codec" {
    const Scenario = struct {
        fn run(a: A) !void {
            var array = try @import("array/value.zig").Value.init(.int64, &.{.{ .length = 2, .lower = -3 }}, &.{ Datum.json(.{ .integer = 9007199254740993 }), .{} }, .{});
            var state = try operators.Aggregate.init(a, .min, .array);
            defer state.deinit();
            try state.update(Datum.typedArray(&array));
            const encoded = try cell(a, state);
            defer a.free(encoded.value.string);
            var decoded = try decode(a, encoded, .{ .kind = .min, .input_type = .array });
            defer decoded.deinit();
            const value = decoded.selected.?.row.values[0];
            try std.testing.expectEqual(@as(i32, -3), value.array.?.dimensions[0].lower);
            try std.testing.expectEqual(@as(i64, 9007199254740993), value.array.?.flatCell(0).value.integer);
            try std.testing.expect(value.array.?.flatCell(1).sql_null);
        }
    };
    try @import("antfly_platform").allocator.checkAllAllocationFailures(std.testing.allocator, Scenario.run, .{});
}

test "SQL aggregate ordered collections retain portable state rather than primitive transition lanes" {
    const Scenario = struct {
        fn run(a: A) !void {
            const spec: operators.AggregateSpec = .{ .kind = .array_agg, .input_type = .integer, .input_element = .int64 };
            var output = std.heap.ArenaAllocator.init(a);
            defer output.deinit();
            var state = try operators.Aggregate.initTyped(a, spec.kind, spec.input_type, spec.input_element);
            defer state.deinit();
            try std.testing.expect(!physicalEligible(spec));
            try std.testing.expectEqual(@as(usize, 0), physicalColumns(spec).len);
            try std.testing.expectError(error.InvalidSqlSpill, physicalCells(std.testing.failing_allocator, state));
            try std.testing.expectError(error.InvalidSqlSpill, readPhysicalCells(std.testing.failing_allocator, @splat(.{}), spec));
            for ([_]Datum{ Datum.json(.{ .integer = 4 }), .{}, Datum.json(.{ .integer = 2 }), Datum.json(.{ .integer = 4 }) }) |value| try state.update(value);
            try std.testing.expectError(error.InvalidSqlSpill, physicalCells(std.testing.failing_allocator, state));
            const encoded = try cell(a, state);
            defer a.free(encoded.value.string);
            var decoded = try decode(a, encoded, spec);
            var decoded_live = true;
            defer if (decoded_live) decoded.deinit();
            var copy = try cloneBorrowed(a, decoded);
            defer copy.deinit();
            try copy.update(Datum.json(.{ .integer = 7 }));
            try std.testing.expectEqual(@as(u64, 4), decoded.count);
            decoded.deinit();
            decoded_live = false;
            const result = try finishBorrowed(output.allocator(), copy);
            try std.testing.expectEqual(@as(usize, 5), result.array.?.cardinality());
            try std.testing.expectEqual(@as(i64, 4), result.array.?.flatCell(0).value.integer);
            try std.testing.expect(result.array.?.flatCell(1).sql_null);
            try std.testing.expectEqual(@as(i64, 2), result.array.?.flatCell(2).value.integer);
            try std.testing.expectEqual(@as(i64, 4), result.array.?.flatCell(3).value.integer);
            try std.testing.expectEqual(@as(i64, 7), result.array.?.flatCell(4).value.integer);
        }
    };
    try @import("antfly_platform").allocator.checkAllAllocationFailures(std.testing.allocator, Scenario.run, .{});
}

test "SQL aggregate wire signature uses stable explicit IDs" {
    const a = std.testing.allocator;
    var state = try operators.Aggregate.init(a, .count, null);
    defer state.deinit();
    const encoded = try cell(a, state);
    defer a.free(encoded.value.string);
    var expected: [75]u8 = @splat(0);
    @memcpy(expected[0..9], "AGS\x02\x01\xff\x00\x00\xff");
    @memset(expected[67..], 255);
    try std.testing.expectEqualSlices(u8, &expected, encoded.value.string);
    var decoded = try decode(a, Datum.json(.{ .string = &expected }), .{ .kind = .count });
    defer decoded.deinit();
    try std.testing.expectEqual(@as(u64, 0), decoded.count);
    try std.testing.expectEqual(@as(u8, 3), typeId(.number));
    try std.testing.expectEqual(@as(u8, 7), typeId(.uuid));
}

test "SQL floating special values survive partial codec and combination" {
    const a = std.testing.allocator;
    for ([_]@import("array/value.zig").ElementType{ .float32, .float64 }) |kind| {
        for ([_]operators.Aggregate.Kind{ .sum, .avg }) |operation| {
            var source = try operators.Aggregate.initTyped(a, operation, .number, kind);
            defer source.deinit();
            try source.update(Datum.json(.{ .float = std.math.inf(f64) }));
            const saved = try cell(a, source);
            defer a.free(saved.value.string);
            var restored = try decode(a, saved, .{ .kind = operation, .input_type = .number, .input_element = kind });
            defer restored.deinit();
            try merge(&restored, source);
            try std.testing.expect(std.math.isPositiveInf((try restored.finish()).value.float));
            var opposite = try operators.Aggregate.initTyped(a, operation, .number, kind);
            defer opposite.deinit();
            try opposite.update(Datum.json(.{ .float = -std.math.inf(f64) }));
            try merge(&restored, opposite);
            try std.testing.expect(std.math.isNan((try restored.finish()).value.float));
            const nan_saved = try cell(a, restored);
            defer a.free(nan_saved.value.string);
            var nan_restored = try decode(a, nan_saved, .{ .kind = operation, .input_type = .number, .input_element = kind });
            defer nan_restored.deinit();
            try std.testing.expect(std.math.isNan((try nan_restored.finish()).value.float));
        }
    }
}

test "external lake partial readers share signature validation across typed lazy and durable states" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var state = try operators.Aggregate.init(a, .count, null);
    state.count = 4;
    const spec: operators.AggregateSpec = .{ .kind = .count };
    var group: operators.GroupResult = .{ .keys = &.{}, .aggregates = &.{}, .typed_states = &.{state}, .ordinal = 0 };
    try std.testing.expectEqual(@as(u64, 4), (try read(a, group, 0, spec)).count);
    const Reader = struct {
        fn load(raw: *const anyopaque, _: A, _: usize) !operators.Aggregate {
            return @as(*const operators.Aggregate, @ptrCast(@alignCast(raw))).*;
        }
    };
    group.state_reader = .{ .ptr = &state, .count = 1, .read = Reader.load };
    try std.testing.expectError(error.InvalidSqlBackendResponse, partialCount(group));
    group.typed_states = null;
    try std.testing.expectEqual(@as(u64, 4), (try read(a, group, 0, spec)).count);
    try std.testing.expectError(error.InvalidSqlBackendResponse, read(a, group, 0, .{ .kind = .sum }));
    group.aggregates = &.{try cell(a, state)};
    try std.testing.expectError(error.InvalidSqlBackendResponse, partialCount(group));
    group.state_reader = null;
    try std.testing.expectEqual(@as(u64, 4), (try read(a, group, 0, spec)).count);
    try std.testing.expectError(error.InvalidSqlBackendResponse, read(a, group, 1, spec));
}

test "SQL partial primitive checkpoint lanes validate signatures truncation and exact state" {
    const a = std.testing.allocator;
    const specs = [_]operators.AggregateSpec{ .{ .kind = .count }, .{ .kind = .sum, .input_type = .integer }, .{ .kind = .min, .input_type = .integer }, .{ .kind = .max, .input_type = .boolean }, .{ .kind = .min, .input_type = .string }, .{ .kind = .bool_and, .input_type = .boolean } };
    const values = [_]Datum{ Datum.json(.{ .integer = 1 }), Datum.json(.{ .integer = std.math.maxInt(i64) }), Datum.json(.{ .integer = -99 }), Datum.json(.{ .bool = true }), Datum.json(.{ .string = "borrowed" }), Datum.json(.{ .bool = false }) };
    for (specs, values) |spec, value| {
        var state = try operators.Aggregate.initTyped(a, spec.kind, spec.input_type, spec.input_element);
        defer state.deinit();
        try state.update(value);
        try state.update(value);
        const encoded = try cell(a, state);
        defer a.free(encoded.value.string);
        const lane = (try decodeFixed(a, encoded, spec)).?;
        try std.testing.expectEqual(state.count, lane.count);
        try std.testing.expectEqual(state.integer_sum, lane.sum);
        try std.testing.expectEqual(state.boolean, lane.boolean);
        if (state.selected) |selected| try std.testing.expectEqualDeep(selected.row.values[0], lane.selected);
        for (0..encoded.value.string.len) |end| try std.testing.expectError(error.InvalidSqlSpill, decodeFixed(a, Datum.json(.{ .string = encoded.value.string[0..end] }), spec));
        var wrong = spec;
        wrong.input_type = .json;
        if (fixedEligible(wrong) and spec.input_type != .json) try std.testing.expectError(error.InvalidSqlSpill, decodeFixed(a, encoded, wrong));
    }
}

test "SQL integer AVG fixed checkpoints defer promoted states to validated scalar replay" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const out = arena.allocator();
    const spec: operators.AggregateSpec = .{ .kind = .avg, .input_type = .integer, .input_element = .int64 };
    const narrow: operators.Aggregate = .{ .alloc = a, .kind = .avg, .input_type = .integer, .input_element = .int64, .count = 1, .integer_sum = 1 };
    var promoted = narrow;
    promoted.integer_sum = 0;
    promoted.wide = try @import("wide_aggregate.zig").State.create(a);
    defer promoted.deinit();
    try promoted.wide.?.add(Datum.json(.{ .integer = 3 }), @import("catalog.zig").Count.init(1 << 63));
    const encoded = [_]Datum{ try cell(out, narrow), try cell(out, promoted) };
    try std.testing.expect((try decodeFixed(a, encoded[1], spec)) == null);
    try std.testing.expectError(error.InvalidSqlSpill, physicalCells(a, promoted));
    const bytes = encoded[1].value.string;
    for (0..bytes.len) |end| try std.testing.expectError(error.InvalidSqlSpill, decodeFixed(a, Datum.json(.{ .string = bytes[0..end] }), spec));
    var wrong = spec;
    wrong.kind = .sum;
    try std.testing.expectError(error.InvalidSqlSpill, decodeFixed(a, encoded[1], wrong));

    // A mixed window must fall back before committing even the first row.
    const grouped = try operators.Grouped.create(a, &.{spec}, .{});
    defer grouped.deinit();
    const batch: @import("execution_batch.zig").Batch = .{ .vectors = .{ .values = &.{&encoded}, .count = encoded.len } };
    try std.testing.expect(!try grouped.tryImportPartialBatch(&.{}, &.{batch}, encoded.len, &.{ 0, 1 }));
    try std.testing.expectEqual(@as(usize, 0), grouped.groupCount());
    for (encoded, 0..) |value, ordinal| try std.testing.expect(try grouped.tryImportPartial(&.{}, &.{value}, ordinal));
    const row = (try grouped.nextTypedPartialResult(out)).?;
    const wide = row.typed_states.?[0].wide.?;
    const numeric = @import("numeric/value.zig");
    var ctx: numeric.Context = .{ .alloc = out };
    try std.testing.expectEqualStrings("9223372036854775809", try numeric.format(&ctx, wide.count.value));
    try std.testing.expectEqualStrings("27670116110564327425", try numeric.format(&ctx, wide.total.value));
}

test "SQL integer AVG rejects inconsistent checkpoints in scalar fixed and physical readers" {
    const spilling = @import("spill.zig");
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const spec: operators.AggregateSpec = .{ .kind = .avg, .input_type = .integer, .input_element = .int16 };
    var state: operators.Aggregate = .{ .alloc = a, .kind = .avg, .input_type = .integer, .input_element = .int16, .count = 1 };
    const empty = try physicalCells(a, state);
    for ([_]i64{ -32769, 32768, 1 }, [_]u64{ 1, 1, 0 }) |sum, count| {
        state.count = count;
        state.integer_sum = sum;
        const encoded = try cell(a, state);
        try std.testing.expectError(error.InvalidSqlSpill, decode(a, encoded, spec));
        try std.testing.expectError(error.InvalidSqlSpill, decodeFixed(a, encoded, spec));
        var cells = empty;
        cells[0] = Datum.json(.{ .integer = @intCast(count) });
        cells[1] = Datum.json(.{ .integer = sum });
        cells[2] = Datum.json(.{ .integer = if (sum < 0) -1 else 0 });
        try std.testing.expectError(error.InvalidSqlSpill, readPhysicalCells(a, cells, spec));
        try std.testing.expectError(error.InvalidSqlSpill, finishPhysicalCells(a, cells, spec));
        const rows = [_]operators.Row{.{ .values = cells[0..3], .keys = &.{}, .ordinal = 0 }};
        const bytes = try spilling.encodeColumnarBlockAlloc(a, &rows, 64 * 1024);
        const block = try spilling.decodeColumnarBlockInArena(a, bytes, 64 * 1024);
        defer block.deinit();
        try std.testing.expectError(error.InvalidSqlSpill, readPhysical(a, block, 0, 0, spec));
        try std.testing.expectError(error.InvalidSqlSpill, finishPhysical(a, block, 0, 0, spec));
    }
    state.count = 1;
    state.integer_sum = 0;
    state.mean = 42;
    const stale = try cell(a, state);
    try std.testing.expectError(error.InvalidSqlSpill, decode(a, stale, spec));
    try std.testing.expectError(error.InvalidSqlSpill, decodeFixed(a, stale, spec));
    var cells = empty;
    cells[5] = Datum.json(.{ .integer = @bitCast(state.mean) });
    try std.testing.expectError(error.InvalidSqlSpill, readPhysicalCells(a, cells, spec));
    try std.testing.expectError(error.InvalidSqlSpill, finishPhysicalCells(a, cells, spec));
}

test "SQL exact NUMERIC checkpoint lanes validate full signatures and truncated coefficients" {
    const a = std.testing.allocator;
    for ([_]operators.Aggregate.Kind{ .sum, .avg }) |kind| {
        var state = try operators.Aggregate.initTyped(a, kind, .number, .numeric);
        defer state.deinit();
        var arena = std.heap.ArenaAllocator.init(a);
        defer arena.deinit();
        var work: @import("array/value.zig").Budget = .{};
        for ([_][]const u8{ "10000.0000", "0.0001", "-1.25", "Infinity", "-Infinity", "NaN" }) |text| try state.update(try @import("scalar.zig").numericTextLeaky(arena.allocator(), text, &work));
        const encoded = try cell(a, state);
        defer a.free(encoded.value.string);
        const spec: operators.AggregateSpec = .{ .kind = kind, .input_type = .number, .input_element = .numeric };
        var lane = (try decodeFixed(a, encoded, spec)).?;
        defer lane.numeric.?.deinit(a);
        try std.testing.expectEqual(state.count, lane.count);
        var context: @import("numeric/value.zig").Context = .{ .alloc = a };
        try std.testing.expect(try lane.numeric.?.equivalent(&context, state.numeric.?.state));
        for (0..encoded.value.string.len) |end| try std.testing.expectError(error.InvalidSqlSpill, decodeFixed(a, Datum.json(.{ .string = encoded.value.string[0..end] }), spec));
    }
}

fn bitmapScenario(backing: A, corruptions: bool) !void {
    var vtable = backing.vtable.*;
    vtable.resize = A.noResize;
    vtable.remap = A.noRemap;
    const a: A = .{ .ptr = backing.ptr, .vtable = &vtable };
    const spec: operators.AggregateSpec = .{ .kind = .count, .input_type = .integer, .distinct = true };
    var left = try operators.Aggregate.init(a, .count, .integer);
    defer left.deinit();
    left.distinct = true;
    try left.update(Datum.json(.{ .integer = -1 }));
    try left.addSupport(.{ .value = .{ .low = -1, .words = &.{0b10101} } });
    try left.addSupport(.{ .value = .{ .low = -1, .words = &.{0b10101} }, .offset = 10000000000 });
    try std.testing.expectEqual(@as(u64, 6), left.count);
    const encoded = try cell(a, left);
    defer a.free(encoded.value.string);
    try std.testing.expectEqualStrings("AGB\x01", encoded.value.string[0..4]);
    var restored = try decode(a, encoded, spec);
    defer restored.deinit();
    try merge(&left, restored);
    try std.testing.expectEqual(@as(u64, 6), left.count);
    try left.update(Datum.json(.{ .integer = 0 }));
    try std.testing.expectEqual(@as(u64, 6), restored.count);
    // An old scalar-member checkpoint is accepted and normalized to words.
    var legacy = try operators.Aggregate.init(a, .count, .json);
    defer legacy.deinit();
    legacy.distinct = true;
    for ([_]i64{ -1, 0, 64 }) |n| try legacy.update(Datum.json(.{ .integer = n }));
    legacy.input_type = .integer;
    const old = try cell(a, legacy);
    defer a.free(old.value.string);
    try std.testing.expectEqualStrings(magic, old.value.string[0..4]);
    var decoded = try decode(a, old, spec);
    defer decoded.deinit();
    try merge(&left, decoded);
    try std.testing.expectEqual(@as(u64, 8), left.count);
    try std.testing.expect(decoded.distinct_support != null);
    if (corruptions) {
        for (0..encoded.value.string.len) |n| try std.testing.expectError(error.InvalidSqlSpill, decode(a, Datum.json(.{ .string = encoded.value.string[0..n] }), spec));
        const bytes = try a.dupe(u8, encoded.value.string);
        defer a.free(bytes);
        @memset(bytes[31..39], 0); // An empty word is not a canonical record.
        try std.testing.expectError(error.InvalidSqlSpill, decode(a, Datum.json(.{ .string = bytes }), spec));
        var wrong = spec;
        wrong.distinct = false;
        try std.testing.expectError(error.InvalidSqlSpill, decode(a, encoded, wrong));
        wrong = spec;
        wrong.input_type = .number;
        try std.testing.expectError(error.InvalidSqlSpill, decode(a, encoded, wrong));
    }
}

test "integer DISTINCT bitmap checkpoints merge legacy members, retain holes and release failed allocations" {
    try bitmapScenario(std.testing.allocator, true);
    try std.testing.checkAllAllocationFailures(std.testing.allocator, bitmapScenario, .{false});
}

test "SQL borrowed NUMERIC cached finalization reclaims scratch and leaves shared memo immutable" {
    const a = std.testing.allocator;
    const numeric = @import("numeric/value.zig");
    var context: numeric.Context = .{ .alloc = a };
    var value = try numeric.parse(&context, "9007199254740993.1200");
    defer value.deinit();
    for ([_]operators.Aggregate.Kind{ .sum, .avg }) |kind| {
        var source = try operators.Aggregate.initTyped(a, kind, .number, .numeric);
        defer source.deinit();
        try source.update(Datum.typedNumeric(&value.value));
        const group: operators.GroupResult = .{ .keys = &.{}, .aggregates = &.{}, .typed_states = &.{source}, .ordinal = 0 };
        const spec: operators.AggregateSpec = .{ .kind = kind, .input_type = .number, .input_element = .numeric };
        var budget: @import("memory_budget.zig") = .{ .backing = a, .limit = 4 * 1024 * 1024 };
        var page = std.heap.ArenaAllocator.init(budget.allocator());
        defer page.deinit();
        var read_scratch = std.heap.ArenaAllocator.init(a);
        defer read_scratch.deinit();
        // A wide cached result previously failed after 10,057 SUM outputs:
        // temporary reducer coefficients accumulated in the output page.
        for (0..16384) |_| {
            const result = try finish(page.allocator(), read_scratch.allocator(), group, 0, spec);
            try std.testing.expectEqual(std.math.Order.eq, try numeric.order(&context, result.numeric.?.*, value.value));
            try std.testing.expect(source.numeric.?.result == null);
        }
        try std.testing.expect(budget.peak < 2 * 1024 * 1024);
        std.debug.print("borrowed NUMERIC {t}: finalized=16384 peak={}\n", .{ kind, budget.peak });
    }
}

test "SQL native transition finalizers match reducer results for empty signed boolean and overflow states" {
    const spilling = @import("spill.zig");
    const a = std.testing.allocator;
    for ([_]operators.AggregateSpec{
        .{ .kind = .count },
        .{ .kind = .sum, .input_type = .integer },
        .{ .kind = .sum, .input_type = .integer, .input_element = .int16 },
        .{ .kind = .sum, .input_type = .integer, .input_element = .int32 },
        .{ .kind = .sum, .input_type = .integer, .input_element = .int64 },
        .{ .kind = .avg, .input_type = .integer, .input_element = .int16 },
        .{ .kind = .avg, .input_type = .integer, .input_element = .int32 },
        .{ .kind = .avg, .input_type = .integer, .input_element = .int64 },
        .{ .kind = .bool_and, .input_type = .boolean },
        .{ .kind = .bool_or, .input_type = .boolean },
        .{ .kind = .min, .input_type = .integer },
    }) |spec| for (0..3) |count| {
        var arena = std.heap.ArenaAllocator.init(a);
        defer arena.deinit();
        const out = arena.allocator();
        var state = try operators.Aggregate.initTyped(a, spec.kind, spec.input_type, spec.input_element);
        defer state.deinit();
        for (0..count) |i| try state.update(if (spec.input_type == .boolean) Datum.json(.{ .bool = i == 0 }) else Datum.json(.{ .integer = if (spec.input_element == .int64 and i == 0) 9007199254740993 else -123 }));
        const physical = try physicalCells(out, state);
        const columns = physicalColumns(spec);
        const values = try out.alloc(Datum, columns.len);
        for (values, columns) |*value, column| value.* = physical[column];
        const rows = [_]operators.Row{.{ .values = values, .keys = &.{}, .ordinal = 0 }};
        const bytes = try spilling.encodeColumnarBlockAlloc(out, &rows, 64 * 1024);
        const block = try spilling.decodeColumnarBlockInArena(out, bytes, 64 * 1024);
        defer block.deinit();
        const expected = try state.finishOutput(out);
        try std.testing.expectEqualDeep(expected, try finishBorrowed(out, state));
        try std.testing.expectEqualDeep(expected, try finishPhysical(out, block, 0, 0, spec));
        try std.testing.expectEqualDeep(expected, try finishPhysicalCells(out, physical, spec));
    };
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const out = arena.allocator();
    const spec: operators.AggregateSpec = .{ .kind = .sum, .input_type = .integer };
    var state = try operators.Aggregate.init(a, .sum, .integer);
    defer state.deinit();
    try state.update(Datum.json(.{ .integer = std.math.maxInt(i64) }));
    try state.update(Datum.json(.{ .integer = std.math.maxInt(i64) }));
    const physical = try physicalCells(out, state);
    const rows = [_]operators.Row{.{ .values = physical[0..3], .keys = &.{}, .ordinal = 0 }};
    const bytes = try spilling.encodeColumnarBlockAlloc(out, &rows, 64 * 1024);
    const block = try spilling.decodeColumnarBlockInArena(out, bytes, 64 * 1024);
    defer block.deinit();
    try std.testing.expectError(error.SqlNumericOutOfRange, finishPhysical(out, block, 0, 0, spec));
}
