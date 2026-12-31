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

//! Bound scalar programs. Binding owns constants and resolves names, function
//! identities, column ordinals and parameter types once. Evaluation follows
//! typed instruction indices with bounded work; lazy branches preserve SQL
//! three-valued logic and do not evaluate unreachable errors.
const std = @import("std");
const record_reader = @import("antfly-json").records;
const ast = @import("ast.zig");
const datetime = @import("../datetime.zig");
const json_order = @import("json_order.zig");
const setting_catalog = @import("setting_catalog.zig");
const Allocator = std.mem.Allocator;
const Json = std.json.Value;
pub const Bytea = @import("bytea_value.zig");
pub const EnumValues = @import("../common/sql_enum_value.zig");
pub const EnumTypes = @import("../system_catalog/named_types.zig");
const domain_values = @import("../schema/domain_value.zig");
const domain_coercion = @import("domain_coercion.zig");
pub const postgres_compat_version = "16.0";
const postgres_version_banner = "PostgreSQL " ++ postgres_compat_version ++ " compatibility (Antfly)";
fn isDatabaseNameFunction(name: []const u8) bool {
    return std.mem.eql(u8, name, "current_database") or std.mem.eql(u8, name, "$current_catalog");
}

/// Stable OID for the session's projected PostgreSQL role.
pub fn postgresRoleOid(principal: []const u8) u32 {
    var digest: [32]u8 = undefined;
    std.crypto.hash.sha2.Sha256.hash(principal, &digest, .{});
    return 16384 + std.mem.readInt(u32, digest[0..4], .little) % (std.math.maxInt(u32) - 16384);
}

fn pgHasRole(name: []const u8) bool {
    return std.mem.eql(u8, name, "pg_has_role");
}

fn validatePgHasRole(args: []const *const ast.Scalar) !void {
    if (args.len != 3 or args[2].* != .literal or args[2].literal != .string) return error.SqlUndefinedFunction;
    const mode = args[2].literal.string;
    if (!std.ascii.eqlIgnoreCase(mode, "MEMBER") and !std.ascii.eqlIgnoreCase(mode, "USAGE") and !std.ascii.eqlIgnoreCase(mode, "SET"))
        return error.SqlUndefinedFunction;
}

pub const PatternSet = struct {
    ptr: *anyopaque,
    count: usize,
    next: *const fn (*anyopaque, Allocator, *u64) anyerror!?Datum,
    close: *const fn (*anyopaque) void,
};
/// Never defer cancellation, allocation, privacy, authorization or IO errors.
pub const ReadFailure = enum(u8) {
    type_mismatch = 1,
    numeric_out_of_range = 2,
    pub fn fromError(cause: anyerror) ?@This() {
        return switch (cause) {
            error.SqlTypeMismatch, error.SqlAssignmentTypeMismatch => .type_mismatch,
            error.SqlNumericOutOfRange => .numeric_out_of_range,
            else => null,
        };
    }
    pub fn raise(self: @This()) error{ SqlAssignmentTypeMismatch, SqlNumericOutOfRange } {
        return switch (self) {
            .type_mismatch => error.SqlAssignmentTypeMismatch,
            .numeric_out_of_range => error.SqlNumericOutOfRange,
        };
    }
};
pub const ByteaValue = @import("bytea_value.zig").Value;

pub const Datum = struct {
    pub const ExtensionKind = enum(u8) { none, patterns, temporal, range, enumeration, bytea, void };

    /// Immutable temporal payload owned by the pinned invocation/row region.
    /// The JSON null placeholder is never a temporal value or SQL NULL.
    extension_kind: ExtensionKind = .none,
    // One tagged, pointer-sized extension; the discriminator fits existing
    // tail padding. Constructors/accessors are the only interpretation boundary.
    extension: ?*const anyopaque = null,
    /// Exact immutable NUMERIC payload, owned by the pinned value region.
    /// JSON null is only a placeholder and is never SQL NULL or numeric data.
    numeric: ?*const @import("numeric/value.zig").Value = null,
    /// A pinned, immutable SQL array. JSON arrays remain in value and never
    /// acquire SQL-array semantics from their payload shape.
    array: ?*const @import("array/value.zig").Value = null,
    value: Json = .null,
    sql_null: bool = true,
    /// A missing JSON source member is distinct from a present JSON/SQL NULL.
    missing: bool = false,
    read_failure: ?ReadFailure = null,

    pub fn deferredReadFailure(cause: ReadFailure) Datum {
        return .{ .read_failure = cause, .sql_null = false };
    }

    pub fn demand(self: Datum) !Datum {
        if (self.read_failure) |cause| return cause.raise();
        return self;
    }

    pub fn voidValue() Datum {
        return .{ .extension_kind = .void, .value = .{ .string = "" }, .sql_null = false };
    }
    pub fn isVoid(self: Datum) bool {
        return self.extension_kind == .void;
    }
    pub fn fromJson(value: Json) Datum {
        return .{ .value = value, .sql_null = value == .null };
    }
    pub fn json(value: Json) Datum {
        return .{ .value = value, .sql_null = false };
    }
    pub fn typedArray(value: *const @import("array/value.zig").Value) Datum {
        return .{ .array = value, .sql_null = false };
    }
    pub fn typedNumeric(value: *const @import("numeric/value.zig").Value) Datum {
        return .{ .numeric = value, .sql_null = false };
    }
    pub fn typedTemporal(value: *const @import("temporal/value.zig").Value) Datum {
        return .{ .extension_kind = .temporal, .extension = value, .sql_null = false };
    }
    pub fn temporal(self: Datum) ?*const @import("temporal/value.zig").Value {
        return if (self.extension_kind == .temporal and self.extension != null) @ptrCast(@alignCast(self.extension.?)) else null;
    }
    pub fn typedEnum(value: *const @import("../common/sql_enum_value.zig").Value) Datum {
        return .{ .extension_kind = .enumeration, .extension = value, .sql_null = false };
    }
    pub fn enumeration(self: Datum) ?*const @import("../common/sql_enum_value.zig").Value {
        return if (self.extension_kind == .enumeration and self.extension != null) @ptrCast(@alignCast(self.extension.?)) else null;
    }
    pub fn typedRange(value: *const @import("range/value.zig").Value) Datum {
        return .{ .extension_kind = .range, .extension = value, .sql_null = false };
    }
    pub fn range(self: Datum) ?*const @import("range/value.zig").Value {
        return if (self.extension_kind == .range and self.extension != null) @ptrCast(@alignCast(self.extension.?)) else null;
    }
    pub fn typedBytes(value: *const ByteaValue) Datum {
        return .{ .extension_kind = .bytea, .extension = value, .sql_null = false };
    }
    pub fn bytes(self: Datum) ?[]const u8 {
        const value: *const @import("bytea_value.zig").Value = if (self.extension_kind == .bytea and self.extension != null) @ptrCast(@alignCast(self.extension.?)) else return null;
        return value.bytes;
    }
    pub fn patterns(self: Datum) ?*PatternSet {
        return if (self.extension_kind == .patterns and self.extension != null) @constCast(@as(*const PatternSet, @ptrCast(@alignCast(self.extension.?)))) else null;
    }
    pub fn fromParts(value: Json, sql_null: bool, pattern: ?*PatternSet) Datum {
        var result: Datum = .{ .value = value, .sql_null = sql_null };
        if (pattern) |p| {
            result.extension_kind = .patterns;
            result.extension = p;
        }
        return result;
    }
    pub fn validateTemporal(self: Datum) !void {
        try self.validateCarrier();
        _ = try self.demand();
    }
    pub fn validateCarrier(self: Datum) !void {
        if (self.read_failure != null and (self.sql_null or self.missing or self.value != .null or self.extension_kind != .none or self.extension != null or self.numeric != null or self.array != null)) return error.SqlTypeMismatch;
        if ((self.extension_kind == .none or self.isVoid()) != (self.extension == null)) return error.SqlTypeMismatch;
        if (self.isVoid() and (self.sql_null or self.numeric != null or self.array != null or self.value != .string or self.value.string.len != 0)) return error.SqlTypeMismatch;
        if (self.bytes() != null) {
            if (self.sql_null or self.numeric != null or self.array != null or self.value != .null) return error.SqlTypeMismatch;
        }
        if (self.enumeration()) |value| {
            if (self.sql_null or self.numeric != null or self.array != null or self.value != .null) return error.SqlTypeMismatch;
            try value.validate();
        }
        if (self.range()) |value| {
            if (self.sql_null or self.numeric != null or self.array != null or self.value != .null) return error.SqlTypeMismatch;
            if (value.empty and (value.lower != null or value.upper != null or value.lower_inc or value.upper_inc)) return error.SqlTypeMismatch;
        }
        if (self.temporal()) |value| {
            if (self.sql_null or self.numeric != null or self.array != null or self.patterns() != null or self.value != .null) return error.SqlTypeMismatch;
            var frame: [16]u8 = undefined;
            _ = try @import("temporal/value.zig").encode(value.*, &frame);
        }
    }
};

pub fn temporalBinaryLeaky(a: Allocator, kind: @import("temporal/value.zig").Kind, bytes: []const u8, work: *arrays.Budget) !Datum {
    try work.consume(1);
    const value = try @import("temporal/value.zig").decode(kind, bytes);
    const owned = try a.create(@import("temporal/value.zig").Value);
    owned.* = value;
    return Datum.typedTemporal(owned);
}

test "SQL temporal cast binding rejects nonexistent PostgreSQL epoch casts before evaluation" {
    const a = std.testing.allocator;
    for ([_]ast.ColumnType{ .integer, .number, .boolean, .uuid, .json, .array }) |kind| {
        var parsed = try @import("compiler.zig").compileScalar(a, "v::timestamptz", .{});
        defer parsed.deinit();
        try std.testing.expectError(error.SqlCannotCoerce, bind(a, parsed.expression, &.{.{ .name = "v", .type = kind, .element_type = if (kind == .array) .int64 else null }}, &.{}, .{}));
    }
    for ([_][]const u8{ "v::bigint", "v::numeric", "v::boolean", "v::jsonb", "v::uuid" }) |query| {
        var parsed = try @import("compiler.zig").compileScalar(a, query, .{});
        defer parsed.deinit();
        try std.testing.expectError(error.SqlCannotCoerce, bind(a, parsed.expression, &.{.{ .name = "v", .type = .datetime }}, &.{}, .{}));
    }
    for ([_][]const u8{ "NULL::bigint::timestamptz", "CASE WHEN false THEN 1::bigint::timestamptz ELSE NULL END" }) |query| {
        var parsed = try @import("compiler.zig").compileScalar(a, query, .{});
        defer parsed.deinit();
        try std.testing.expectError(error.SqlCannotCoerce, bind(a, parsed.expression, &.{}, &.{}, .{}));
    }
    const operand: ast.Scalar = .{ .column = "v" };
    const function: ast.Scalar = .{ .cast = .{ .operand = &operand, .type = .number, .element_type = .float64, .coercion = .function, .context = .implicit } };
    try std.testing.expectError(error.SqlUndefinedFunction, bind(a, &function, &.{.{ .name = "v", .type = .datetime }}, &.{}, .{}));
}

test "SQL temporal scalar dispatch preserves typed identity and exact text casts" {
    // Extension identity occupies existing tail padding, not another pointer
    // in every primitive cell. Keep this invariant on every selected target.
    const Legacy = struct {
        numeric: ?*const @import("numeric/value.zig").Value,
        array: ?*const @import("array/value.zig").Value,
        patterns: ?*PatternSet,
        value: Json,
        sql_null: bool,
    };
    try std.testing.expect(@sizeOf(Datum) <= @sizeOf(Legacy));
    const a = std.testing.allocator;
    const value: @import("temporal/value.zig").Value = .{ .timestamp_tz = .{ .micros = -946_684_800_000_001 } };
    for ([_][]const u8{ "v", "coalesce(v, NULL)", "greatest(v, v)" }) |query| {
        var compiled = try @import("compiler.zig").compileScalar(a, query, .{});
        defer compiled.deinit();
        var program = try bind(a, compiled.expression, &.{.{ .name = "v", .type = .datetime }}, &.{}, .{});
        defer program.deinit();
        var none = std.heap.FixedBufferAllocator.init(&.{});
        const result = try program.evaluate(none.allocator(), &.{Datum.typedTemporal(&value)}, &.{}, .{});
        try std.testing.expect(!result.sql_null and result.temporal() == &value);
    }
    for ([_][]const u8{ "v = v", "v IS NOT NULL", "v IS DISTINCT FROM NULL" }) |query| {
        var compiled = try @import("compiler.zig").compileScalar(a, query, .{});
        defer compiled.deinit();
        var program = try bind(a, compiled.expression, &.{.{ .name = "v", .type = .datetime }}, &.{}, .{});
        defer program.deinit();
        var none = std.heap.FixedBufferAllocator.init(&.{});
        const result = try program.evaluate(none.allocator(), &.{Datum.typedTemporal(&value)}, &.{}, .{});
        try std.testing.expect(!result.sql_null and result.value.bool);
    }
    var compiled = try @import("compiler.zig").compileScalar(a, "v::text", .{});
    defer compiled.deinit();
    var program = try bind(a, compiled.expression, &.{.{ .name = "v", .type = .datetime }}, &.{}, .{});
    defer program.deinit();
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const result = try program.evaluate(arena.allocator(), &.{Datum.typedTemporal(&value)}, &.{}, .{});
    try std.testing.expectEqualStrings("1969-12-31 23:59:59.999999+00", result.value.string);
    try std.testing.expectError(error.SqlProgramLimitExceeded, program.evaluate(arena.allocator(), &.{Datum.typedTemporal(&value)}, &.{}, .{ .output_bytes = 1 }));
}

/// Leaky constructors retain limbs and their stable view in the caller's
/// region. Frames/operators own that region; no input bytes remain borrowed.
pub fn numericTextLeaky(a: Allocator, text: []const u8, work: *arrays.Budget) !Datum {
    return numericTextWithModifierLeaky(a, text, null, work);
}

/// Assignment and parsing consume the same caller-owned invocation budget.
/// The caller discards its bounded region on failure, including owned limbs.
pub fn numericTextWithModifierLeaky(a: Allocator, text: []const u8, modifier: ?@import("numeric/value.zig").TypeModifier, work: *arrays.Budget) !Datum {
    const exact = @import("numeric/value.zig");
    var ctx = work.numericContext(a);
    defer work.remaining = @intCast(ctx.remaining);
    var parsed = try exact.parse(&ctx, text);
    errdefer parsed.deinit();
    if (modifier) |constraint| {
        var constrained = try exact.applyTypeModifier(&ctx, parsed.value, constraint);
        errdefer constrained.deinit();
        const value = try a.create(exact.Value);
        value.* = constrained.value;
        parsed.deinit();
        return Datum.typedNumeric(value);
    }
    const value = try a.create(exact.Value);
    value.* = parsed.value;
    return Datum.typedNumeric(value);
}
pub fn numericBinaryLeaky(a: Allocator, bytes: []const u8, work: *arrays.Budget) !Datum {
    const exact = @import("numeric/value.zig");
    var ctx = work.numericContext(a);
    defer work.remaining = @intCast(ctx.remaining);
    var parsed = try @import("numeric/binary.zig").decode(&ctx, bytes, .{});
    errdefer parsed.deinit();
    const value = try a.create(exact.Value);
    value.* = parsed.value;
    return Datum.typedNumeric(value);
}

test "SQL NUMERIC ingress constructors retain shared cancellation quotas and limits" {
    const exact = @import("numeric/value.zig");
    const a = std.testing.allocator;
    const text: [2048]u8 = @splat('1');
    var reference: exact.Context = .{ .alloc = a };
    var parsed = try exact.parse(&reference, &text);
    defer parsed.deinit();
    const bytes = try @import("numeric/binary.zig").encodeAlloc(&reference, parsed.value);
    defer a.free(bytes);
    const Cancel = struct {
        calls: usize = 0,
        fn poll(ptr: ?*anyopaque) !void {
            const self: *@This() = @ptrCast(@alignCast(ptr.?));
            self.calls += 1;
            if (self.calls == 2) return error.Canceled;
        }
    };
    for ([_]bool{ false, true }) |binary_input| {
        var arena = std.heap.ArenaAllocator.init(a);
        defer arena.deinit();
        const alloc = arena.allocator();
        var parent: exact.Context = .{ .alloc = alloc };
        var work: arrays.Budget = .{ .shared = &parent };
        const parent_before = parent.remaining;
        const local_before = work.remaining;
        const value = if (binary_input) try numericBinaryLeaky(alloc, bytes, &work) else try numericTextLeaky(alloc, &text, &work);
        try std.testing.expectEqual(local_before - work.remaining, parent_before - parent.remaining);
        try std.testing.expectEqual(std.math.Order.eq, try exact.order(&reference, parsed.value, value.numeric.?.*));

        var cancel: Cancel = .{};
        parent = .{ .alloc = alloc, .checkpoint = Cancel.poll, .ptr = &cancel };
        work = .{ .shared = &parent };
        if (binary_input) {
            try std.testing.expectError(error.Canceled, numericBinaryLeaky(alloc, bytes, &work));
        } else try std.testing.expectError(error.Canceled, numericTextLeaky(alloc, &text, &work));
        try std.testing.expectEqual(@as(usize, 2), cancel.calls);
        parent.checkpoint = null;
        work.remaining = 1_048_576;
        try std.testing.expectError(error.Canceled, numericTextLeaky(alloc, "1", &work));

        parent = .{ .alloc = alloc };
        work = .{ .shared = &parent, .remaining = 128 };
        if (binary_input) {
            try std.testing.expectError(error.SqlProgramLimitExceeded, numericBinaryLeaky(alloc, bytes, &work));
        } else try std.testing.expectError(error.SqlProgramLimitExceeded, numericTextLeaky(alloc, &text, &work));
        work.remaining = 1_048_576;
        try std.testing.expectError(error.SqlProgramLimitExceeded, numericTextLeaky(alloc, "1", &work));

        parent = .{ .alloc = alloc, .max_input_bytes = 8 };
        work = .{ .shared = &parent };
        if (binary_input) {
            try std.testing.expectError(error.SqlProgramLimitExceeded, numericBinaryLeaky(alloc, bytes, &work));
        } else try std.testing.expectError(error.SqlProgramLimitExceeded, numericTextLeaky(alloc, &text, &work));
        parent = .{ .alloc = alloc, .max_groups = 1 };
        work = .{ .shared = &parent };
        if (binary_input) {
            try std.testing.expectError(error.SqlProgramLimitExceeded, numericBinaryLeaky(alloc, bytes, &work));
        } else try std.testing.expectError(error.SqlProgramLimitExceeded, numericTextLeaky(alloc, &text, &work));
    }
}

pub const NumericJsonText = struct {
    value: *const @import("numeric/value.zig").Value,
    pub fn jsonStringify(self: @This(), writer: anytype) std.Io.Writer.Error!void {
        var none = std.heap.FixedBufferAllocator.init(&.{});
        var ctx: @import("numeric/value.zig").Context = .{ .alloc = none.allocator() };
        try writer.beginWriteRaw();
        try writer.writer.writeByte('"');
        @import("numeric/value.zig").write(&ctx, self.value.*, writer.writer) catch return error.WriteFailed;
        try writer.writer.writeByte('"');
        writer.endWriteRaw();
    }
};
const arrays = @import("array/value.zig");
const builtin_cast = @import("builtin_cast.zig");
const regex_functions = @import("regex_functions.zig");
pub const NumericModifier = @import("../common/sql_builtin_type.zig").NumericModifier;
/// Logical JSON ingress and existing timestamp casts can carry canonical RFC
/// text. Normalize only a bound timestamp domain, never an untyped string or
/// numeric epoch. Native row readers already supply the typed fast path.
fn temporalArithmeticValue(datum: Datum, domain: Type) !@import("temporal/value.zig").Value {
    if (datum.temporal()) |value| return value.*;
    if (domain.kind != .datetime or (domain.temporal_kind orelse .timestamp_tz) != .timestamp_tz or datum.value != .string) return error.SqlTypeMismatch;
    const ns = datetime.parseDateTimeToSignedNs(datum.value.string) orelse return error.InvalidSqlDateTime;
    return .{ .timestamp_tz = try @import("temporal/value.zig").Timestamp.fromUnixNanoseconds(ns) };
}

/// Resolve temporal arithmetic before common-type selection: timestamp and
/// interval have different identities despite sharing the datetime family.
fn temporalArithmetic(op: ast.Scalar.Binary, left: Type, right: Type) !?Type {
    if (op != .add and op != .subtract and op != .multiply and op != .divide and op != .modulo) return null;
    if (left.kind != .datetime and right.kind != .datetime) return null;
    const lk = if (left.kind == .datetime) left.temporal_kind orelse .timestamp_tz else null;
    const rk = if (right.kind == .datetime) right.temporal_kind orelse .timestamp_tz else null;
    const stamp = if ((lk == .timestamp or lk == .timestamp_tz) and rk == .interval and (op == .add or op == .subtract)) lk else if (lk == .interval and (rk == .timestamp or rk == .timestamp_tz) and op == .add) rk else return error.SqlUndefinedOperator;
    return .{ .kind = .datetime, .temporal_kind = stamp, .nullable = left.nullable or right.nullable };
}

pub const EnumReference = struct { id: u64, origin_id: [16]u8, generation: u32 };
pub const Type = struct {
    kind: ?ast.ColumnType = null,
    temporal_kind: ?@import("temporal/value.zig").Kind = null,
    nullable: bool = true,
    element_type: ?arrays.ElementType = null,
    numeric_modifier: ?NumericModifier = null,
    /// Inference borrows the pinned schema. Bound programs and invocation
    /// frames capture their own deduplicated immutable directories.
    enum_view: ?*const @import("../common/sql_enum_value.zig").View = null,
    /// Durable descriptor only. A catalog-authorized binder must replace this
    /// witness with an owned executable view before parameter preparation.
    enum_reference: ?*const EnumReference = null,
    domain_binding: ?*const domain_values.Binding = null,
    const Wire = struct {
        kind: ?ast.ColumnType = null,
        temporal_kind: ?@import("temporal/value.zig").Kind = null,
        nullable: bool = true,
        element_type: ?arrays.ElementType = null,
        numeric_modifier: ?NumericModifier = null,
        named_type: ?EnumReference = null,
        domain_type: ?@import("../system_catalog/domain_types.zig").Reference = null,
        pub fn nativeJsonSkipField(self: @This(), comptime field: []const u8) bool {
            if (std.mem.eql(u8, field, "domain_type")) return self.domain_type == null;
            return std.mem.eql(u8, field, "named_type") and self.named_type == null;
        }
        pub fn jsonStringify(self: @This(), writer: anytype) !void {
            if (self.domain_type != null) return writer.write(.{ .kind = self.kind, .temporal_kind = self.temporal_kind, .nullable = self.nullable, .element_type = self.element_type, .numeric_modifier = self.numeric_modifier, .named_type = self.named_type, .domain_type = self.domain_type });
            if (self.named_type != null) return writer.write(.{ .kind = self.kind, .temporal_kind = self.temporal_kind, .nullable = self.nullable, .element_type = self.element_type, .numeric_modifier = self.numeric_modifier, .named_type = self.named_type });
            return writer.write(.{ .kind = self.kind, .temporal_kind = self.temporal_kind, .nullable = self.nullable, .element_type = self.element_type, .numeric_modifier = self.numeric_modifier });
        }
    };
    pub fn domainView(self: Type) ?*const domain_values.View {
        const binding = self.domain_binding orelse return null;
        return if (binding.* == .view) binding.view else null;
    }

    pub fn domainReference(self: Type) ?@import("../system_catalog/domain_types.zig").Reference {
        const binding = self.domain_binding orelse return null;
        return if (binding.* == .reference) binding.reference else null;
    }

    pub fn baseType(self: Type) Type {
        var result = self;
        result.domain_binding = null;
        return result;
    }

    pub fn nativeJsonProjection(self: Type) Wire {
        const domain_type: ?@import("../system_catalog/domain_types.zig").Reference = if (self.domainView()) |view| .{ .id = view.identity.?.id, .origin_id = view.identity.?.origin_id, .generation = view.identity.?.generation } else self.domainReference();
        return .{ .domain_type = domain_type, .kind = self.kind, .temporal_kind = self.temporal_kind, .nullable = self.nullable, .element_type = self.element_type, .numeric_modifier = self.numeric_modifier, .named_type = if (self.enum_view) |view| .{ .id = view.record.identity.id, .origin_id = view.record.identity.origin_id, .generation = view.record.identity.generation } else if (self.enum_reference) |reference| reference.* else null };
    }
    pub fn jsonStringify(self: Type, writer: anytype) !void {
        return writer.write(self.nativeJsonProjection());
    }
    pub fn jsonParse(a: Allocator, source: anytype, options: std.json.ParseOptions) std.json.ParseError(@TypeOf(source.*))!Type {
        const wire = try record_reader.innerParse(Wire, a, source, options);
        if ((wire.named_type != null) != (wire.kind == .enumeration)) return error.UnexpectedToken;
        var result: Type = .{ .kind = wire.kind, .temporal_kind = wire.temporal_kind, .nullable = wire.nullable, .element_type = wire.element_type, .numeric_modifier = wire.numeric_modifier };
        if (wire.named_type) |reference| {
            _ = @import("../system_catalog/named_types.zig").Identity.init(reference.id, 1, reference.generation, reference.origin_id) catch return error.UnexpectedToken;
            if (wire.element_type != null or wire.temporal_kind != null or wire.numeric_modifier != null) return error.UnexpectedToken;
            const owned = try a.create(EnumReference);
            owned.* = reference;
            result.enum_reference = owned;
        }
        if (wire.domain_type) |reference| {
            if (wire.kind == null) return error.UnexpectedToken;
            _ = EnumTypes.Identity.init(reference.id, 1, reference.generation, reference.origin_id) catch return error.UnexpectedToken;
            const owned = try a.create(domain_values.Binding);
            owned.* = .{ .reference = reference };
            result.domain_binding = owned;
        }
        return result;
    }
    pub fn jsonParseFromValue(a: Allocator, value: Json, options: std.json.ParseOptions) std.json.ParseFromValueError!Type {
        const wire = try record_reader.innerParseFromValue(Wire, a, value, options);
        if ((wire.named_type != null) != (wire.kind == .enumeration)) return error.UnexpectedToken;
        var result: Type = .{ .kind = wire.kind, .temporal_kind = wire.temporal_kind, .nullable = wire.nullable, .element_type = wire.element_type, .numeric_modifier = wire.numeric_modifier };
        if (wire.named_type) |reference| {
            _ = @import("../system_catalog/named_types.zig").Identity.init(reference.id, 1, reference.generation, reference.origin_id) catch return error.UnexpectedToken;
            if (wire.element_type != null or wire.temporal_kind != null or wire.numeric_modifier != null) return error.UnexpectedToken;
            const owned = try a.create(EnumReference);
            owned.* = reference;
            result.enum_reference = owned;
        }
        if (wire.domain_type) |reference| {
            if (wire.kind == null) return error.UnexpectedToken;
            _ = EnumTypes.Identity.init(reference.id, 1, reference.generation, reference.origin_id) catch return error.UnexpectedToken;
            const owned = try a.create(domain_values.Binding);
            owned.* = .{ .reference = reference };
            result.domain_binding = owned;
        }
        return result;
    }
};

pub fn referenceOf(view: *const domain_values.View) EnumReference {
    const identity = view.identity.?;
    return .{ .id = identity.id, .origin_id = identity.origin_id, .generation = identity.generation };
}

pub fn sameDomain(left: ?*const domain_values.View, right: ?*const domain_values.View) bool {
    if ((left == null) != (right == null)) return false;
    if (left) |view| {
        const lhs = view.identity orelse return false;
        const rhs = right.?.identity orelse return false;
        return std.meta.eql(lhs, rhs);
    }
    return true;
}

/// Domain NOT NULL is an assignment rule, not a nonnullable read type: a
/// same-domain NULL produced by an outer join/subquery retains its provenance.
pub fn domainType(view: *const domain_values.View) !Type {
    if (view.identity == null) return error.InvalidSqlNamedType;
    return .{
        .domain_binding = &view.type_binding,
        .enum_view = view.enumeration,
        .kind = switch (view.column.column_type) {
            .string => if (view.column.sql_element_type == .uuid) .uuid else .string,
            .integer => .integer,
            .number, .numeric => .number,
            .boolean => .boolean,
            .json => .json,
            .enumeration => .enumeration,
            else => return error.UnsupportedSqlExecution,
        },
        .element_type = view.column.sql_element_type,
        .numeric_modifier = view.column.numeric_modifier,
        .nullable = true,
    };
}

pub const Column = struct {
    name: []const u8,
    type: ast.ColumnType,
    enum_view: ?*const @import("../common/sql_enum_value.zig").View = null,
    domain_view: ?*const domain_values.View = null,
    temporal_kind: ?@import("temporal/value.zig").Kind = null,
    /// This spelling belongs to multiple visible relations. Keep it in the
    /// binding environment so unused ambiguity is harmless; reject only an
    /// actual reference, before any physical execution is admitted.
    ambiguous: bool = false,
    nullable: bool = true,
    element_type: ?arrays.ElementType = null,
    numeric_modifier: ?@import("../common/sql_builtin_type.zig").NumericModifier = null,
    /// Authorized alternate spellings share one cell/dependency ordinal.
    /// They are binding metadata, never additional physical row values.
    aliases: []const []const u8 = &.{},
};
/// Canonical SQL identity for both bound expressions and native materialized
/// inputs. Legacy integer/number declarations use the same default widths.
pub fn sameEnumDomain(left: ?*const @import("../common/sql_enum_value.zig").View, right: ?*const @import("../common/sql_enum_value.zig").View) bool {
    if ((left == null) != (right == null)) return false;
    return if (left) |value| value.record.sameValueDomain(right.?.record) else true;
}
/// Compare executable descriptor contracts independently of arena addresses.
/// A durable symbolic witness must first pass through catalog rebinding.
pub fn sameParameterType(left: Type, right: Type) bool {
    if (left.enum_reference != null or right.enum_reference != null or left.domainReference() != null or right.domainReference() != null) return false;
    if (!sameDomain(left.domainView(), right.domainView())) return false;
    if (!sameEnumDomain(left.enum_view, right.enum_view)) return false;
    var lhs = left;
    var rhs = right;
    lhs.enum_view = null;
    rhs.enum_view = null;
    lhs.domain_binding = null;
    rhs.domain_binding = null;
    return std.meta.eql(lhs, rhs);
}
pub fn domainViewOf(value: anytype) ?*const domain_values.View {
    const T = @TypeOf(value);
    if (@typeInfo(T) == .pointer) return domainViewOf(value.*);
    if (@hasDecl(T, "domainView")) return value.domainView();
    return if (@hasField(T, "domain_view")) value.domain_view else null;
}

pub fn domainBindingOf(value: anytype) ?*const domain_values.Binding {
    return if (domainViewOf(value)) |view| &view.type_binding else null;
}

pub fn columnType(column: anytype) Type {
    return .{ .kind = column.type, .domain_binding = if (@hasField(@TypeOf(column), "domain_view")) (if (column.domain_view) |view| &view.type_binding else null) else null, .enum_view = if (@hasField(@TypeOf(column), "enum_view")) column.enum_view else null, .temporal_kind = if (@hasField(@TypeOf(column), "temporal_kind")) column.temporal_kind else null, .nullable = if (@hasField(@TypeOf(column), "nullable")) column.nullable else true, .element_type = columnElementType(column.type, column.element_type), .numeric_modifier = column.numeric_modifier };
}
/// Resolve explicit and default scalar widths for expression and recipe identities.
pub fn columnElementType(kind: ast.ColumnType, element: ?arrays.ElementType) ?arrays.ElementType {
    return element orelse (if (kind == .integer) arrays.ElementType.int64 else if (kind == .number) arrays.ElementType.float64 else null);
}

pub fn assignmentSourceIdentity(kind: ast.ColumnType, element: ?arrays.ElementType) ?arrays.ElementType {
    return element orelse switch (kind) {
        .integer => .int64,
        .number => .float64,
        .boolean => .boolean,
        .string => .text,
        .uuid => .uuid,
        .json => .jsonb,
        .datetime, .array, .numrange, .daterange, .tsrange, .tstzrange, .enumeration, .bytea, .void => null,
    };
}
/// Preparation-only named identity lookup. Implementations return immutable
/// owned views; executable programs never consult this resolver per row.
pub const NamedTypeResolver = struct {
    ptr: *anyopaque,
    resolve: *const fn (*anyopaque, Allocator, ast.Name) anyerror!Type,
};
pub const BindLimits = struct {
    /// Borrowed during binding, including evaluation of constant inputs.
    checkpoint: ?*const fn (?*anyopaque) anyerror!void = null,
    checkpoint_context: ?*anyopaque = null,
    named_types: ?NamedTypeResolver = null,
    routines: ?@import("routine_bindings.zig").Resolver = null,
    nodes: usize = 8192,
    depth: usize = 64,
    parameters: usize = 1024,
    invocation: ?*@import("parameter_binding.zig").Invocation = null,
    assignment: bool = false,
    /// Speculative caches share one bound-program allocation/work allowance.
    /// Exhaustion disables further preparation; row execution remains bounded
    /// by its own invocation limits and never inherits speculative failures.
    constant_bytes: usize = 4 * 1024 * 1024,
    constant_steps: usize = 1024 * 1024,
    /// Unknown literal input functions are binding work, not speculative
    /// execution. Keep them mandatory even when optional caches are disabled.
    input_bytes: usize = @import("resource_limits.zig").preparation_bytes,
    input_steps: usize = @import("resource_limits.zig").preparation_bytes,
};
const decisions = @import("../functions/decisions.zig");
pub const DecisionDemand = struct { instruction: u32, destination: ?*?Datum = null, function: decisions.Function, args: []const Json };
/// Load raw data, a canonical value-identity token, or a missing-presence bool.
/// Derived modes return the function result rather than the underlying datum.
pub const ColumnRead = enum { value, identity, missing };
pub const ColumnLoader = struct {
    context: *anyopaque,
    read: *const fn (*anyopaque, Allocator, u32, ColumnRead) anyerror!Datum,
};
/// Validated borrowed JSON may cross a pure JSON column/CASE output without
/// building a DOM. Ordinary operators continue to consume typed Datum values.
pub const NormalizedOutput = @import("raw_json_budget.zig").Normalized;
pub const Output = union(enum) { datum: Datum, raw: struct { value: NormalizedOutput, column: u32 } };
pub const OutputColumnLoader = struct {
    context: *anyopaque,
    read: *const fn (*anyopaque, Allocator, u32) anyerror!?[]const u8,
    normalized: ?*const fn (*anyopaque, u32) anyerror!?NormalizedOutput = null,
};
/// One invocation's suspended-call cache. Child frames have stable addresses
/// and are created only for executed routine calls with external effects.
pub const CallFrames = struct {
    const Key = struct { parent: usize, instruction: u32 };
    pub const Frame = struct { id: usize, program: *const Program, values: []?Datum };
    frames: std.AutoHashMapUnmanaged(Key, *Frame) = .empty,
    pub fn child(self: *CallFrames, a: Allocator, parent: usize, instruction: u32, program: *const Program) !*Frame {
        const key: Key = .{ .parent = parent, .instruction = instruction };
        const entry = try self.frames.getOrPut(a, key);
        if (entry.found_existing) {
            if (entry.value_ptr.*.program != program) return error.InvalidSqlProgram;
            return entry.value_ptr.*;
        }
        errdefer _ = self.frames.remove(key);
        const frame = try a.create(Frame);
        errdefer a.destroy(frame);
        const values = try a.alloc(?Datum, program.instructions.len);
        @memset(values, null);
        frame.* = .{ .id = self.frames.count(), .program = program, .values = values };
        entry.value_ptr.* = frame;
        return frame;
    }
};
/// One invocation and its nested lazy readers; parallel workers own separate budgets.
pub const EvaluationBudget = struct {
    work: @import("numeric/value.zig").Context,
    input_bytes: usize = 0,
    output_bytes: usize = 0,
};
pub const EvalLimits = struct {
    /// Invocation-owned I/O for volatile functions. Never cache this in a
    /// compiled program or synthesize entropy from clocks/process state.
    execution_io: ?std.Io = null,
    /// Optional execution-owner clock for deterministic/native invocations.
    /// The default producer is process-owned, never an OS-thread local.
    uuid_clock: ?*@import("../common/uuid.zig").Version7Clock = null,
    /// Immutable stable-address typed values owned by the enclosing execution.
    clock_values: ?*const @import("statement_clock.zig").Frame = null,
    output_column_loader: ?OutputColumnLoader = null,
    /// Optional pinned source access. The VM requests only executed branches;
    /// identity/existence reads can use authenticated metadata without payloads.
    column_loader: ?ColumnLoader = null,
    /// Lazy readers and the VM share one invocation budget when derived reads
    /// require exact arithmetic or normalization outside the evaluator frame.
    shared_budget: ?*EvaluationBudget = null,
    steps: usize = 65_536,
    pattern_steps: usize = 8 * 1024 * 1024,
    input_bytes: usize = @import("resource_limits.zig").default_memory_bytes,
    depth: usize = 64,
    output_bytes: usize = @import("resource_limits.zig").default_memory_bytes,
    /// Request cancellation/deadline control shared by ordinary expressions
    /// and bounded exact arithmetic, independently of regex-session control.
    checkpoint: ?*const fn (?*anyopaque) anyerror!void = null,
    checkpoint_context: ?*anyopaque = null,
    effect_work: ?*@import("numeric/value.zig").Context = null,
    effect_bytes: ?*usize = null,
    sequence_provider: ?@import("sequence_effects.zig").Provider = null,
    advisory_provider: ?@import("advisory_effects.zig").Provider = null,
    advisory_values: ?[]?Datum = null,
    call_frames: ?*CallFrames = null,
    call_frame_id: usize = 0,
    advisory_demand: ?*?@import("advisory_effects.zig").Demand = null,
    sequence_values: ?[]?Datum = null,
    sequence_demand: ?*?@import("sequence_effects.zig").Demand = null,
    /// Successful volatile calls survive a suspended demand, without sharing
    /// values across rows, programs, statements or prepared-plan executions.
    volatile_values: ?[]?Datum = null,
    decision_values: ?[]const ?Datum = null,
    decision_demand: ?*?DecisionDemand = null,
    regex_session: ?*regex_functions.Session = null,
    regex_execution: ?*@import("regex_execution.zig") = null,
    regex_checkpoint: ?*const fn (?*anyopaque) anyerror!void = null,
    regex_context: ?*anyopaque = null,
};
pub const Volatility = enum { immutable, stable, @"volatile" };
pub const Function = enum {
    value_identity,
    is_missing,
    ai_decide,
    ai_choice,
    ai_score,
    ai_probability,
    abs,
    lower,
    upper,
    length,
    octet_length,
    concat,
    coalesce,
    nullif,
    greatest,
    least,
    ceil,
    floor,
    round,
    sqrt,
    power,
    mod,
    substring,
    trim,
    ltrim,
    rtrim,
    replace,
    starts_with,
    date_part,
    extract,
    date_trunc,
    to_timestamp,
    current_setting,
    @"$single",
    @"$pattern_quantified",
    trunc,
    sign,
    to_jsonb,
    jsonb_build_object,
    jsonb_extract_path_text,
    concat_ws,
    bit_length,
    strpos,
    jsonb_typeof,
    lpad,
    rpad,
    repeat,
    reverse,
    left,
    right,
    split_part,
    translate,
    overlay,
    ascii,
    chr,
    @"$array",
    @"$array_quantified",
    cardinality,
    array_ndims,
    array_length,
    array_lower,
    array_upper,
    @"$array_pattern_quantified",
    @"$contains",
    @"$overlaps",
    array_to_string,
    jsonb_exists,
    string_to_array,
    @"$like_escape",
    jsonb_set,
    @"$document_patch",
    array_position,
    array_positions,
    array_remove,
    array_replace,
    array_append,
    array_prepend,
    array_cat,
    jsonb_exists_any,
    jsonb_exists_all,
    regexp_like,
    regexp_count,
    regexp_instr,
    regexp_substr,
    regexp_replace,
    jsonb_array_length,
    initcap,
    jsonb_extract_path,
    md5,
    now,
    gen_random_uuid,
    convert_from,
    convert_to,
    transaction_timestamp,
    @"$current_timestamp",
    @"$current_user",
    @"$record_validate",
    @"$record_field",
    @"$json_path",
    @"$json_path_text",
    uuid_extract_version,
    uuid_extract_timestamp,
    uuidv7,
    numrange,
    daterange,
    tsrange,
    tstzrange,
    isempty,
    lower_inc,
    upper_inc,
    lower_inf,
    upper_inf,
    pg_advisory_lock,
    pg_advisory_lock_shared,
    pg_try_advisory_lock,
    pg_try_advisory_lock_shared,
    pg_advisory_unlock,
    pg_advisory_unlock_shared,
    pg_advisory_unlock_all,
    pg_advisory_xact_lock,
    pg_advisory_xact_lock_shared,
    pg_try_advisory_xact_lock,
    pg_try_advisory_xact_lock_shared,
    nextval,
    currval,
    lastval,
    setval,
    date_bin,
    @"$current_date",
    @"$routine",
    soundex,
    difference,
    @"$array_subscript",
    @"$series_step",
    current_schemas,
    pg_current_wal_lsn,
    pg_current_xact_id,
    quote_ident,
    col_description,
    has_schema_privilege,
    pg_get_serial_sequence,
    pg_get_expr,
    armor,
    dearmor,
    pgp_sym_encrypt,
    pgp_sym_encrypt_bytea,
    pgp_sym_decrypt,
    pgp_sym_decrypt_bytea,
    digest,
    hmac,
    gen_random_bytes,
    pgp_key_id,
    encrypt,
    decrypt,
    encrypt_iv,
    decrypt_iv,
    crypt,
    gen_salt,
    pgp_pub_encrypt,
    pgp_pub_encrypt_bytea,
    auth_attribute,
    cosine_similarity,
    term_coverage,
    encode,
    decode,
    fips_mode,
    sha224,
    sha256,
    sha384,
    sha512,
    get_byte,
    set_byte,
    get_bit,
    set_bit,
    bit_count,
    convert,

    // The binder has already resolved the name. Classify the ordinal
    // without formatting and looking it up again on every evaluated row.
    fn effect(self: Function, comptime T: type) ?T {
        const table = comptime blk: {
            var entries: [std.meta.tags(Function).len]?T = @splat(null);
            for (std.meta.tags(T)) |tag| {
                const id = @field(Function, @tagName(tag));
                entries[@backingInt(id)] = tag;
            }
            break :blk entries;
        };
        return table[@backingInt(self)];
    }

    pub fn decisionDescriptor(self: Function) ?decisions.Descriptor {
        const decision = self.effect(decisions.Function) orelse return null;
        return decisions.describeFunction(decision);
    }

    pub fn advisoryEffect(self: Function) ?@import("advisory_effects.zig").Function {
        return self.effect(@import("advisory_effects.zig").Function);
    }

    pub fn sequenceEffect(self: Function) ?@import("sequence_effects.zig").Function {
        return self.effect(@import("sequence_effects.zig").Function);
    }

    pub fn volatility(self: Function) Volatility {
        return @fromBackingInt(@intCast(functionMetadata().volatility[@backingInt(self)]));
    }

    fn classifyVolatility(self: Function) Volatility {
        return switch (self) {
            .@"$routine", .ai_decide, .ai_choice, .ai_score, .ai_probability, .pgp_sym_encrypt, .pgp_sym_encrypt_bytea, .pgp_pub_encrypt, .pgp_pub_encrypt_bytea, .gen_random_bytes, .gen_salt, .fips_mode, .gen_random_uuid, .uuidv7, .nextval, .currval, .lastval, .setval, .pg_current_xact_id => .@"volatile",
            .now, .transaction_timestamp, .@"$current_timestamp", .@"$current_date", .@"$current_user", .auth_attribute, .current_setting, .date_part, .extract, .date_trunc, .to_jsonb, .jsonb_build_object, .concat, .concat_ws, .current_schemas, .col_description, .pg_get_serial_sequence, .has_schema_privilege, .pg_current_wal_lsn => .stable,
            else => .immutable,
        };
    }
};

const PgpSignature = struct {
    public_key: bool = false,
    encrypting: bool,
    input: ast.ColumnType,
    result: ast.ColumnType,
};

// The core PostgreSQL SHA-2 functions have a single bytea overload.
// Use the same bounded implementation as pgcrypto.digest without
// exposing digest's text overload to these names.
fn byteaDigest(function: Function) ?@import("pgcrypto_hash.zig").Algorithm {
    return switch (function) {
        .sha224 => .sha224,
        .sha256 => .sha256,
        .sha384 => .sha384,
        .sha512 => .sha512,
        else => null,
    };
}

fn bitOffset(function: Function) bool {
    return function == .get_bit or function == .set_bit;
}

fn indexedBytea(function: Function) bool {
    return function == .get_byte or function == .set_byte or bitOffset(function);
}

fn byteaOrdinalType(function: Function, argument: usize) arrays.ElementType {
    return if (argument == 1 and bitOffset(function)) .int64 else .int32;
}

fn byteaBitCount(bytes: []const u8, work: *@import("numeric/value.zig").Context) !i64 {
    if (bytes.len > (std.math.maxInt(i64) >> 3)) return error.SqlNumericOutOfRange;
    var total: i64 = 0;
    var remaining = bytes;
    while (remaining.len != 0) {
        const n = @min(remaining.len, 4096);
        try work.charge(n);
        var chunk = remaining[0..n];
        while (chunk.len >= 8) : (chunk = chunk[8..]) {
            total += @popCount(std.mem.readInt(u64, chunk[0..8], .little));
        }
        for (chunk) |byte| total += @popCount(byte);
        remaining = remaining[n..];
    }
    return total;
}

/// Key, password and cipher-parameter operands have row-local lifetimes.
/// A managed expression must never source them from an aggregate state.
pub fn takesKeyMaterial(function: Function) bool {
    return rawCipher(function) or pgpSignature(function) != null or function == .hmac or function == .crypt;
}

fn rawCipher(function: Function) bool {
    return switch (function) {
        .encrypt, .decrypt, .encrypt_iv, .decrypt_iv => true,
        else => false,
    };
}

fn pgpSignature(function: Function) ?PgpSignature {
    return switch (function) {
        .pgp_pub_encrypt => .{ .public_key = true, .encrypting = true, .input = .string, .result = .bytea },
        .pgp_pub_encrypt_bytea => .{ .public_key = true, .encrypting = true, .input = .bytea, .result = .bytea },
        .pgp_sym_encrypt => .{ .encrypting = true, .input = .string, .result = .bytea },
        .pgp_sym_encrypt_bytea => .{ .encrypting = true, .input = .bytea, .result = .bytea },
        .pgp_sym_decrypt => .{ .encrypting = false, .input = .bytea, .result = .string },
        .pgp_sym_decrypt_bytea => .{ .encrypting = false, .input = .bytea, .result = .bytea },
        else => null,
    };
}

fn rangeConstructor(function: Function) ?@import("range/value.zig").Kind {
    return switch (function) {
        .numrange => .numrange,
        .daterange => .daterange,
        .tsrange => .tsrange,
        .tstzrange => .tstzrange,
        else => null,
    };
}
fn rangeInformation(function: Function) bool {
    return switch (function) {
        .isempty, .lower_inc, .upper_inc, .lower_inf, .upper_inf => true,
        else => false,
    };
}
fn rangeEndpointDatum(datum: Datum, kind: @import("range/value.zig").Kind) !@import("range/value.zig").Endpoint {
    if (kind == .numrange) return .{ .number = (datum.numeric orelse return error.SqlTypeMismatch).* };
    const value = datum.temporal() orelse return error.SqlTypeMismatch;
    return switch (value.*) {
        .date => |v| if (kind == .daterange) .{ .date = v } else error.SqlTypeMismatch,
        .timestamp => |v| if (kind == .tsrange) .{ .timestamp = v } else error.SqlTypeMismatch,
        .timestamp_tz => |v| if (kind == .tstzrange) .{ .timestamp = v } else error.SqlTypeMismatch,
        else => error.SqlTypeMismatch,
    };
}
fn rangeEndpointType(kind: @import("range/value.zig").Kind) Type {
    return switch (kind) {
        .numrange => .{ .kind = .number, .element_type = .numeric },
        .daterange => .{ .kind = .datetime, .temporal_kind = .date },
        .tsrange => .{ .kind = .datetime, .temporal_kind = .timestamp },
        .tstzrange => .{ .kind = .datetime, .temporal_kind = .timestamp_tz },
    };
}

fn clockFunction(function: Function) ?@import("statement_clock.zig").StableFunction {
    return switch (function) {
        .now, .transaction_timestamp, .@"$current_timestamp", .@"$current_date" => .transaction,
        else => null,
    };
}

/// The existing public datetime descriptor identifies OID 1184 only. Other
/// native temporal kinds must not be relabeled or lose their typed payload.
pub fn timestampResult(datum: Datum, kind: ?ast.ColumnType) !@import("temporal/value.zig").Timestamp {
    try datum.validateTemporal();
    const value = datum.temporal() orelse return error.SqlTypeMismatch;
    if (kind != .datetime or value.kind() != .timestamp_tz) return error.UnsupportedSqlShape;
    return value.timestamp_tz;
}

pub fn formatTimestampResult(datum: Datum, kind: ?ast.ColumnType, output: *[@import("temporal/text.zig").output_capacity]u8) ![]const u8 {
    return @import("temporal/text.zig").format(.{ .timestamp_tz = try timestampResult(datum, kind) }, output);
}

test "SQL UUIDv7 generation uses owned clocks secure invocation entropy and lazy volatile evaluation" {
    const Source = struct {
        calls: usize = 0,
        now_ns: i96 = 1_740_365_184_503_456_789,
        failure: ?std.Io.RandomSecureError = null,
        fn fill(raw: ?*anyopaque, bytes: []u8) std.Io.RandomSecureError!void {
            const self: *@This() = @ptrCast(@alignCast(raw.?));
            self.calls += 1;
            if (self.failure) |failure| return failure;
            @memset(bytes, 0);
        }
        fn now(raw: ?*anyopaque, _: std.Io.Clock) std.Io.Timestamp {
            const self: *@This() = @ptrCast(@alignCast(raw.?));
            self.now_ns -= 1;
            return .{ .nanoseconds = self.now_ns };
        }
    };
    const a = std.testing.allocator;
    const uuid = @import("../common/uuid.zig");
    var source: Source = .{};
    var vtable = std.testing.io.vtable.*;
    vtable.randomSecure = Source.fill;
    vtable.now = Source.now;
    const io: std.Io = .{ .userdata = &source, .vtable = &vtable };
    var clock: uuid.Version7Clock = .{};
    var compiled = try @import("compiler.zig").compileScalar(a, "pg_catalog.uuidv7()", .{});
    defer compiled.deinit();
    var program = try bind(a, compiled.expression, &.{}, &.{}, .{});
    defer program.deinit();
    try std.testing.expectEqual(ast.ColumnType.uuid, program.output_type.kind.?);
    try std.testing.expect(program.constant_pool == null);
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    var prior: [16]u8 = @splat(0);
    for (0..128) |_| {
        const datum = try program.evaluate(arena.allocator(), &.{}, &.{}, .{ .execution_io = io, .uuid_clock = &clock });
        const bytes = try uuid.parse(datum.value.string);
        try std.testing.expectEqual(@as(?u4, 7), uuid.version(bytes));
        try std.testing.expect(std.mem.order(u8, &prior, &bytes) == .lt);
        prior = bytes;
    }
    try std.testing.expectEqual(@as(usize, 128), source.calls);
    for ([_][]const u8{ "uuidv7(INTERVAL '1 month 2 days 3 hours')", "uuidv7('1 day')", "uuidv7(CAST('1 day' AS interval))", "uuidv7('1 day'::interval)" }) |sql| {
        var shifted = try @import("compiler.zig").compileScalar(a, sql, .{});
        defer shifted.deinit();
        var shifted_program = try bind(a, shifted.expression, &.{}, &.{}, .{});
        defer shifted_program.deinit();
        const result = try shifted_program.evaluate(arena.allocator(), &.{}, &.{}, .{ .execution_io = io, .uuid_clock = &clock });
        try std.testing.expectEqual(@as(?u4, 7), uuid.version(try uuid.parse(result.value.string)));
    }
    for ([_][]const u8{ "uuidv7(NULL)", "uuidv7(NULL::interval)" }) |sql| {
        var null_shift = try @import("compiler.zig").compileScalar(a, sql, .{});
        defer null_shift.deinit();
        var null_program = try bind(a, null_shift.expression, &.{}, &.{}, .{});
        defer null_program.deinit();
        try std.testing.expect((try null_program.evaluate(arena.allocator(), &.{}, &.{}, .{})).sql_null);
    }
    for ([_][]const u8{ "uuidv7(NULL::text)", "uuidv7(now())", "uuidv7(1)", "uuidv7(NULL, NULL)" }) |sql| {
        var invalid = try @import("compiler.zig").compileScalar(a, sql, .{});
        defer invalid.deinit();
        try std.testing.expectError(error.SqlUndefinedFunction, bind(a, invalid.expression, &.{}, &.{}, .{}));
    }
    for ([_][]const u8{ "uuidv7(COALESCE($1, INTERVAL '0 days'))", "uuidv7(CASE WHEN true THEN $1 ELSE INTERVAL '0 days' END)" }) |sql| {
        var composed = try @import("compiler.zig").compileScalar(a, sql, .{});
        defer composed.deinit();
        var composed_program = try bindTyped(a, composed.expression, &.{}, &.{.{}}, .{});
        defer composed_program.deinit();
        try std.testing.expectEqual(@as(?@import("temporal/value.zig").Kind, .interval), composed_program.parameter_descriptors[0].temporal_kind);
    }
    var parameter = try @import("compiler.zig").compileScalar(a, "uuidv7($1)", .{});
    defer parameter.deinit();
    var parameter_program = try bindTyped(a, parameter.expression, &.{}, &.{.{}}, .{});
    defer parameter_program.deinit();
    try std.testing.expectEqual(@as(?@import("temporal/value.zig").Kind, .interval), parameter_program.parameter_descriptors[0].temporal_kind);
    var frame = try @import("parameter_frame.zig").Frame.prepare(a, parameter_program.parameter_descriptors, &.{.{ .text = "1 day" }}, .{});
    defer frame.deinit();
    const result = try (try parameter_program.bindParameters(&frame)).evaluate(arena.allocator(), &.{}, .{ .execution_io = io, .uuid_clock = &clock });
    try std.testing.expectEqual(@as(?u4, 7), uuid.version(try uuid.parse(result.value.string)));

    try std.testing.expectError(error.SqlEntropyUnavailable, program.evaluate(arena.allocator(), &.{}, &.{}, .{}));
    source.failure = error.EntropyUnavailable;
    try std.testing.expectError(error.SqlEntropyUnavailable, program.evaluate(arena.allocator(), &.{}, &.{}, .{ .execution_io = io, .uuid_clock = &clock }));
    source.failure = error.Canceled;
    try std.testing.expectError(error.Canceled, program.evaluate(arena.allocator(), &.{}, &.{}, .{ .execution_io = io, .uuid_clock = &clock }));
    var lazy = try @import("compiler.zig").compileScalar(a, "CASE WHEN false THEN uuidv7() ELSE NULL::uuid END", .{});
    defer lazy.deinit();
    var lazy_program = try bind(a, lazy.expression, &.{}, &.{}, .{});
    defer lazy_program.deinit();
    try std.testing.expect((try lazy_program.evaluate(arena.allocator(), &.{}, &.{}, .{})).sql_null);
}

test "SQL PostgreSQL UUID extraction retains native result types variant nulls and strict overloads" {
    const a = std.testing.allocator;
    for ([_]struct { sql: []const u8, version: ?i64 }{
        .{ .sql = "uuid_extract_version('019535d9-3df7-79fb-b466-fa907fa17f9e')", .version = 7 },
        .{ .sql = "pg_catalog.uuid_extract_version('41db1265-8bc1-4ab3-992f-885799a4af1d'::uuid)", .version = 4 },
        .{ .sql = "uuid_extract_version('00000000-0000-0000-8000-000000000000')", .version = 0 },
        .{ .sql = "uuid_extract_version('00000000-0000-7000-0000-000000000000')", .version = null },
        .{ .sql = "uuid_extract_version(NULL)", .version = null },
    }) |entry| {
        var compiled = try @import("compiler.zig").compileScalar(a, entry.sql, .{});
        defer compiled.deinit();
        var program = try bind(a, compiled.expression, &.{}, &.{}, .{});
        defer program.deinit();
        try std.testing.expectEqual(arrays.ElementType.int16, program.output_type.element_type.?);
        var arena = std.heap.ArenaAllocator.init(a);
        defer arena.deinit();
        const value = try program.evaluate(arena.allocator(), &.{}, &.{}, .{});
        if (entry.version) |expected| try std.testing.expectEqual(expected, value.value.integer) else try std.testing.expect(value.sql_null);
    }
    var timestamp = try @import("compiler.zig").compileScalar(a, "uuid_extract_timestamp('019535d9-3df7-79fb-b466-fa907fa17f9e')", .{});
    defer timestamp.deinit();
    var program = try bind(a, timestamp.expression, &.{}, &.{}, .{});
    defer program.deinit();
    try std.testing.expectEqual(ast.ColumnType.datetime, program.output_type.kind.?);
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const value = try program.evaluate(arena.allocator(), &.{}, &.{}, .{});
    try std.testing.expectEqual(@as(?i128, 1_740_365_184_503_000_000), (try timestampResult(value, .datetime)).unixNanoseconds());
    for ([_][]const u8{ "uuid_extract_version(1)", "uuid_extract_timestamp(NULL::bigint)", "uuid_extract_version(NULL::text)", "uuid_extract_timestamp('019535d9-3df7-79fb-b466-fa907fa17f9e'::text)", "uuid_extract_version()", "uuid_extract_timestamp(NULL, NULL)" }) |sql| {
        var invalid = try @import("compiler.zig").compileScalar(a, sql, .{});
        defer invalid.deinit();
        try std.testing.expectError(error.SqlUndefinedFunction, bind(a, invalid.expression, &.{}, &.{}, .{}));
    }
}

test "SQL native UUID generation is volatile demand driven and requires secure invocation entropy" {
    const a = std.testing.allocator;
    var compiled = try @import("compiler.zig").compileScalar(a, "pg_catalog.gen_random_uuid()", .{});
    defer compiled.deinit();
    var program = try bind(a, compiled.expression, &.{}, &.{}, .{});
    defer program.deinit();
    try std.testing.expectEqual(ast.ColumnType.uuid, program.output_type.kind.?);
    try std.testing.expectEqual(arrays.ElementType.uuid, program.output_type.element_type.?);
    try std.testing.expectEqual(Volatility.@"volatile", Function.gen_random_uuid.volatility());
    try std.testing.expect(program.constant_pool == null);
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    try std.testing.expectError(error.SqlEntropyUnavailable, program.evaluate(arena.allocator(), &.{}, &.{}, .{}));
    var prior: [16]u8 = @splat(0);
    for (0..128) |_| {
        const datum = try program.evaluate(arena.allocator(), &.{}, &.{}, .{ .execution_io = std.testing.io });
        try std.testing.expect(!datum.sql_null);
        const uuid = try @import("../common/uuid.zig").parse(datum.value.string);
        try std.testing.expectEqual(@as(u8, 4), uuid[6] >> 4);
        try std.testing.expectEqual(@as(u8, 2), uuid[8] >> 6);
        try std.testing.expect(!std.mem.eql(u8, &prior, &uuid));
        prior = uuid;
    }
    var lazy = try @import("compiler.zig").compileScalar(a, "CASE WHEN false THEN gen_random_uuid() ELSE NULL::uuid END", .{});
    defer lazy.deinit();
    var lazy_program = try bind(a, lazy.expression, &.{}, &.{}, .{});
    defer lazy_program.deinit();
    try std.testing.expect((try lazy_program.evaluate(arena.allocator(), &.{}, &.{}, .{})).sql_null);
    const Source = struct {
        calls: usize = 0,
        failure: ?std.Io.RandomSecureError = null,
        fn fill(raw: ?*anyopaque, bytes: []u8) std.Io.RandomSecureError!void {
            const self: *@This() = @ptrCast(@alignCast(raw.?));
            self.calls += 1;
            if (self.failure) |failure| return failure;
            @memset(bytes, 0);
            bytes[15] = @intCast(self.calls);
        }
    };
    var source: Source = .{ .failure = error.EntropyUnavailable };
    var vtable = std.testing.io.vtable.*;
    vtable.randomSecure = Source.fill;
    const io: std.Io = .{ .userdata = &source, .vtable = &vtable };
    try std.testing.expectError(error.SqlEntropyUnavailable, program.evaluate(arena.allocator(), &.{}, &.{}, .{ .execution_io = io }));
    try std.testing.expectEqual(@as(usize, 1), source.calls);
    source.failure = error.Canceled;
    try std.testing.expectError(error.Canceled, program.evaluate(arena.allocator(), &.{}, &.{}, .{ .execution_io = io }));
    source.failure = null;
    var two = try @import("compiler.zig").compileScalar(a, "gen_random_uuid() = gen_random_uuid()", .{});
    defer two.deinit();
    var two_program = try bind(a, two.expression, &.{}, &.{}, .{});
    defer two_program.deinit();
    try std.testing.expect(!(try two_program.evaluate(arena.allocator(), &.{}, &.{}, .{ .execution_io = io })).value.bool);
    try std.testing.expectEqual(@as(usize, 4), source.calls);
    try std.testing.expect((try lazy_program.evaluate(arena.allocator(), &.{}, &.{}, .{ .execution_io = io })).sql_null);
    try std.testing.expectEqual(@as(usize, 4), source.calls);
    var alias = try @import("compiler.zig").compileScalar(a, "pg_catalog.uuidv4()", .{});
    defer alias.deinit();
    var alias_program = try bind(a, alias.expression, &.{}, &.{}, .{});
    defer alias_program.deinit();
    try std.testing.expect(alias_program.constant_pool == null);
    const alias_value = try alias_program.evaluate(arena.allocator(), &.{}, &.{}, .{ .execution_io = io });
    try std.testing.expectEqual(@as(?u4, 4), @import("../common/uuid.zig").version(try @import("../common/uuid.zig").parse(alias_value.value.string)));
}

test "SQL transaction timestamp expressions borrow execution values without allocation or sampling" {
    const Clock = @import("statement_clock.zig");
    const Fake = struct {
        calls: usize = 0,
        fn sample(raw: ?*anyopaque) !i128 {
            const self: *@This() = @ptrCast(@alignCast(raw.?));
            self.calls += 1;
            return error.UnexpectedClockSample;
        }
    };
    var fake: Fake = .{};
    const view: Clock.View = .{ .source = .{ .callback = .{ .ptr = &fake, .now = Fake.sample } }, .transaction = try Clock.Instant.init(-946_684_800_000_001), .statement = try Clock.Instant.init(0) };
    const first = try Clock.Frame.init(view);
    var next_view = view;
    next_view.statement = try Clock.Instant.init(1_000_000);
    const second = try Clock.Frame.init(next_view);
    for ([_][]const u8{ "now()", "transaction_timestamp()", "CURRENT_TIMESTAMP", "CURRENT_TIMESTAMP(6)", "CURRENT_TIMESTAMP(0x6)", "now()::timestamptz", "coalesce(NULL::timestamptz, now())", "CASE WHEN true THEN now() ELSE CURRENT_TIMESTAMP(0) END" }) |query| {
        var parsed = try @import("compiler.zig").compileScalar(std.testing.allocator, query, .{});
        defer parsed.deinit();
        var program = try bind(std.testing.allocator, parsed.expression, &.{}, &.{}, .{});
        defer program.deinit();
        try std.testing.expectEqual(ast.ColumnType.datetime, program.output_type.kind.?);
        try std.testing.expect(program.constant_pool == null);
        try std.testing.expect(!@import("typed_kernel.zig").supported(&program));
        var none = std.heap.FixedBufferAllocator.init(&.{});
        for ([_]*const Clock.Frame{ &first, &second }) |frame| {
            for (0..10_000) |_| {
                const value = try program.evaluate(none.allocator(), &.{}, &.{}, .{ .clock_values = frame });
                try std.testing.expect(value.temporal().? == try frame.value(.transaction, 6));
                try std.testing.expect(!value.sql_null);
            }
        }
        try std.testing.expectError(error.SqlClockUnavailable, program.evaluate(none.allocator(), &.{}, &.{}, .{}));
    }
    try std.testing.expectEqual(@as(usize, 0), fake.calls);
    try std.testing.expectEqual(Volatility.stable, Function.now.volatility());
    try std.testing.expectEqual(Volatility.stable, Function.@"$current_timestamp".volatility());
}

test "SQL transaction timestamp precisions use the pinned frame and lazy branches need no clock" {
    const Clock = @import("statement_clock.zig");
    const frame = try Clock.Frame.init(.{ .source = .{ .io = std.testing.io }, .transaction = try Clock.Instant.init(-123_456_789), .statement = try Clock.Instant.init(42) });
    for (0..7) |precision| {
        var query: [64]u8 = undefined;
        const sql = try std.fmt.bufPrint(&query, "CURRENT_TIMESTAMP({d})", .{precision});
        var parsed = try @import("compiler.zig").compileScalar(std.testing.allocator, sql, .{});
        defer parsed.deinit();
        var program = try bind(std.testing.allocator, parsed.expression, &.{}, &.{}, .{});
        defer program.deinit();
        var none = std.heap.FixedBufferAllocator.init(&.{});
        const datum = try program.evaluate(none.allocator(), &.{}, &.{}, .{ .clock_values = &frame });
        try std.testing.expect(datum.temporal().? == try frame.value(.transaction, @intCast(precision)));
    }
    var parsed = try @import("compiler.zig").compileScalar(std.testing.allocator, "CASE WHEN false THEN now() ELSE NULL::timestamptz END", .{});
    defer parsed.deinit();
    var program = try bind(std.testing.allocator, parsed.expression, &.{}, &.{}, .{});
    defer program.deinit();
    var none = std.heap.FixedBufferAllocator.init(&.{});
    try std.testing.expect((try program.evaluate(none.allocator(), &.{}, &.{}, .{})).sql_null);
    for ([_][]const u8{ "now(1)", "transaction_timestamp(1)" }) |sql| {
        var invalid = try @import("compiler.zig").compileScalar(std.testing.allocator, sql, .{});
        defer invalid.deinit();
        try std.testing.expectError(error.SqlUndefinedFunction, bind(std.testing.allocator, invalid.expression, &.{}, &.{}, .{}));
    }
}

test "SQL transaction timestamp precision is demanded lazily and keeps exact public type identity" {
    const Clock = @import("statement_clock.zig");
    const frame = try Clock.Frame.init(.{ .source = .{ .io = std.testing.io }, .transaction = try Clock.Instant.init(@import("temporal/value.zig").end_timestamp - 1), .statement = try Clock.Instant.init(0) });
    for ([_][]const u8{ "CASE WHEN false THEN CURRENT_TIMESTAMP(0) ELSE now() END", "coalesce(now(), CURRENT_TIMESTAMP(0))", "greatest(now(), transaction_timestamp())" }) |query| {
        var parsed = try @import("compiler.zig").compileScalar(std.testing.allocator, query, .{});
        defer parsed.deinit();
        var program = try bind(std.testing.allocator, parsed.expression, &.{}, &.{}, .{});
        defer program.deinit();
        var none = std.heap.FixedBufferAllocator.init(&.{});
        const value = try program.evaluate(none.allocator(), &.{}, &.{}, .{ .clock_values = &frame });
        var output: [@import("temporal/text.zig").output_capacity]u8 = undefined;
        try std.testing.expectEqualStrings("294276-12-31 23:59:59.999999+00", try formatTimestampResult(value, .datetime, &output));
        try std.testing.expectError(error.UnsupportedSqlShape, formatTimestampResult(value, .string, &output));
        try std.testing.expectError(error.UnsupportedRelationalValueType, @import("runtime.zig").encodeStorageDatum(none.allocator(), value, .{ .name = "v", .path = "v", .type = .datetime, .nullable = false }, 1024));
    }
    var parsed = try @import("compiler.zig").compileScalar(std.testing.allocator, "CURRENT_TIMESTAMP(0)", .{});
    defer parsed.deinit();
    var program = try bind(std.testing.allocator, parsed.expression, &.{}, &.{}, .{});
    defer program.deinit();
    var none = std.heap.FixedBufferAllocator.init(&.{});
    try std.testing.expectError(error.TemporalOutOfRange, program.evaluate(none.allocator(), &.{}, &.{}, .{ .clock_values = &frame }));
    const other: @import("temporal/value.zig").Value = .{ .timestamp = try Clock.Instant.init(0) };
    try std.testing.expectError(error.UnsupportedSqlShape, timestampResult(Datum.typedTemporal(&other), .datetime));
    var invalid = Datum.typedTemporal(try frame.value(.transaction, 6));
    invalid.sql_null = true;
    try std.testing.expectError(error.SqlTypeMismatch, timestampResult(invalid, .datetime));
}

fn numericKernelFunction(function: Function) ?@import("numeric/functions.zig").Function {
    return switch (function) {
        inline .abs, .ceil, .floor, .round, .trunc, .sign, .sqrt => |tag| @field(@import("numeric/functions.zig").Function, @tagName(tag)),
        else => null,
    };
}

fn regexFunction(function: Function) ?regex_functions.Function {
    return switch (function) {
        .regexp_like => .regexp_like,
        .regexp_count => .regexp_count,
        .regexp_instr => .regexp_instr,
        .regexp_substr => .regexp_substr,
        .regexp_replace => .regexp_replace,
        else => null,
    };
}

pub const FunctionCall = struct {
    function: Function,
    args: []const u32,
    setting_identity: ?setting_catalog.Identity = null,
    routine: ?*const @import("routine_bindings.zig").Resolved = null,
    const Symbol = struct { id: u64, generation: u32 };
    const Wire = struct {
        function: Function,
        args: []const u32,
        setting_identity: ?setting_catalog.Identity = null,
        routine: ?Symbol = null,
        pub fn nativeJsonSkipField(self: @This(), comptime field: []const u8) bool {
            return std.mem.eql(u8, field, "routine") and self.routine == null;
        }
        pub fn jsonStringify(self: @This(), writer: anytype) !void {
            if (self.routine == null) return writer.write(.{ .function = self.function, .args = self.args, .setting_identity = self.setting_identity });
            return writer.write(.{ .function = self.function, .args = self.args, .setting_identity = self.setting_identity, .routine = self.routine });
        }
    };
    pub fn nativeJsonProjection(self: @This()) Wire {
        return .{ .function = self.function, .args = self.args, .setting_identity = self.setting_identity, .routine = if (self.routine) |value| .{ .id = value.id, .generation = value.generation } else null };
    }
    pub fn jsonStringify(self: @This(), writer: anytype) !void {
        return writer.write(self.nativeJsonProjection());
    }
    pub fn jsonParse(a: Allocator, source: anytype, options: std.json.ParseOptions) std.json.ParseError(@TypeOf(source.*))!@This() {
        const wire = try record_reader.innerParse(Wire, a, source, options);
        // Symbolic call graphs require a catalog-owned binding directory.
        // Ordinary native schema programs cannot deserialize process pointers.
        if (wire.routine != null or wire.function == .@"$routine") return error.UnexpectedToken;
        return .{ .function = wire.function, .args = wire.args, .setting_identity = wire.setting_identity };
    }
    pub fn jsonParseFromValue(a: Allocator, value: Json, options: std.json.ParseOptions) std.json.ParseFromValueError!@This() {
        const wire = try record_reader.innerParseFromValue(Wire, a, value, options);
        if (wire.routine != null or wire.function == .@"$routine") return error.UnexpectedToken;
        return .{ .function = wire.function, .args = wire.args, .setting_identity = wire.setting_identity };
    }
};

pub const Cast = struct {
    operand: u32,
    type: ast.ColumnType,
    temporal_kind: ?@import("temporal/value.zig").Kind = null,
    element_type: ?arrays.ElementType = null,
    numeric_modifier: ?NumericModifier = null,
    enum_view: ?*const @import("../common/sql_enum_value.zig").View = null,
    domain_check: bool = false,
    domain_source: bool = false,
    const Wire = struct {
        operand: u32,
        type: ast.ColumnType,
        temporal_kind: ?@import("temporal/value.zig").Kind = null,
        element_type: ?arrays.ElementType = null,
        numeric_modifier: ?NumericModifier = null,
        named_type: ?EnumReference = null,
        domain_check: bool = false,
        domain_source: bool = false,
        pub fn nativeJsonSkipField(self: @This(), comptime field: []const u8) bool {
            if (std.mem.eql(u8, field, "domain_check")) return !self.domain_check;
            if (std.mem.eql(u8, field, "domain_source")) return !self.domain_source;
            return std.mem.eql(u8, field, "named_type") and self.named_type == null;
        }
        pub fn jsonStringify(self: @This(), writer: anytype) !void {
            if (self.domain_check) return writer.write(.{ .operand = self.operand, .type = self.type, .temporal_kind = self.temporal_kind, .element_type = self.element_type, .numeric_modifier = self.numeric_modifier, .named_type = self.named_type, .domain_check = self.domain_check, .domain_source = self.domain_source });
            if (self.named_type != null) return writer.write(.{ .operand = self.operand, .type = self.type, .temporal_kind = self.temporal_kind, .element_type = self.element_type, .numeric_modifier = self.numeric_modifier, .named_type = self.named_type });
            return writer.write(.{ .operand = self.operand, .type = self.type, .temporal_kind = self.temporal_kind, .element_type = self.element_type, .numeric_modifier = self.numeric_modifier });
        }
    };
    pub fn nativeJsonProjection(self: Cast) Wire {
        return .{ .domain_check = self.domain_check, .domain_source = self.domain_source, .operand = self.operand, .type = self.type, .temporal_kind = self.temporal_kind, .element_type = self.element_type, .numeric_modifier = self.numeric_modifier, .named_type = (Type{ .kind = self.type, .enum_view = self.enum_view }).nativeJsonProjection().named_type };
    }
    pub fn jsonStringify(self: Cast, writer: anytype) !void {
        return writer.write(self.nativeJsonProjection());
    }
    pub fn jsonParse(a: Allocator, source: anytype, options: std.json.ParseOptions) std.json.ParseError(@TypeOf(source.*))!Cast {
        const wire = try record_reader.innerParse(Wire, a, source, options);
        if (wire.domain_check or wire.domain_source or wire.named_type != null or wire.type == .enumeration) return error.UnexpectedToken;
        return .{ .operand = wire.operand, .type = wire.type, .temporal_kind = wire.temporal_kind, .element_type = wire.element_type, .numeric_modifier = wire.numeric_modifier };
    }
    pub fn jsonParseFromValue(a: Allocator, value: Json, options: std.json.ParseOptions) std.json.ParseFromValueError!Cast {
        const wire = try record_reader.innerParseFromValue(Wire, a, value, options);
        if (wire.domain_check or wire.domain_source or wire.named_type != null or wire.type == .enumeration) return error.UnexpectedToken;
        return .{ .operand = wire.operand, .type = wire.type, .temporal_kind = wire.temporal_kind, .element_type = wire.element_type, .numeric_modifier = wire.numeric_modifier };
    }
};

pub const Instruction = struct {
    type: Type,
    input_function: bool = false,
    operation: union(enum) {
        literal: Json,
        column: u32,
        parameter: u32,
        unary: struct { op: ast.Scalar.Unary, operand: u32 },
        binary: struct { op: ast.Scalar.Binary, left: u32, right: u32 },
        call: FunctionCall,
        cast: Cast,
        case_when: struct { branches: []const Branch, otherwise: ?u32 },
        in_list: struct { operand: u32, values: []const u32, negated: bool },
    },
    const Branch = struct { condition: u32, value: u32 };
};

/// Allocation-free admission for serialized typed DAGs, before speculative
/// caches inspect operands. Binder and remote consumers share function arities.
/// Runtime value checks still own errors in demanded expressions (bad casts,
/// division by zero, array shapes), preserving SQL short-circuit semantics.
pub fn validateTypedInstructions(instructions: []const Instruction, root: u32, output: Type) !void {
    if (instructions.len == 0 or root >= instructions.len or !std.meta.eql(instructions[root].type, output)) return error.InvalidSqlProgram;
    for (instructions, 0..) |instruction, index| {
        validateParameterType(instruction.type) catch return error.InvalidSqlProgram;
        switch (instruction.operation) {
            .literal => |value| {
                if (value == .null) continue;
                const kind = instruction.type.kind orelse return error.InvalidSqlProgram;
                const valid = switch (value) {
                    .null => unreachable,
                    .bool => kind == .boolean or kind == .json,
                    .integer, .float, .number_string => kind == .integer or kind == .number or kind == .json,
                    .string => kind == .string or kind == .uuid or kind == .datetime or kind == .json or (kind == .number and instruction.type.element_type == .numeric),
                    .array, .object => kind == .json,
                };
                if (!valid) return error.InvalidSqlProgram;
            },
            .column, .parameter => if (instruction.type.kind == null) return error.InvalidSqlProgram,
            .unary => |op| {
                if (op.operand >= index) return error.InvalidSqlProgram;
                switch (op.op) {
                    .not, .is_true, .is_not_true, .is_false, .is_not_false, .is_unknown, .is_not_unknown => try requireInstructionKind(instructions[op.operand].type, .boolean),
                    .positive, .negative => {
                        const kind = instructions[op.operand].type.kind;
                        if (kind != null and kind != .integer and kind != .number) return error.InvalidSqlProgram;
                    },
                    else => {},
                }
            },
            .binary => |op| {
                if (op.left >= index or op.right >= index) return error.InvalidSqlProgram;
                if (op.op == .@"and" or op.op == .@"or") {
                    try requireInstructionKind(instructions[op.left].type, .boolean);
                    try requireInstructionKind(instructions[op.right].type, .boolean);
                    try requireInstructionKind(instruction.type, .boolean);
                }
            },
            .cast => |op| {
                if (op.operand >= index or instruction.type.kind != op.type) return error.InvalidSqlProgram;
                validateParameterType(.{ .kind = op.type, .element_type = op.element_type, .numeric_modifier = op.numeric_modifier }) catch return error.InvalidSqlProgram;
            },
            .case_when => |op| {
                if (op.otherwise) |ordinal| if (ordinal >= index) return error.InvalidSqlProgram;
                for (op.branches) |branch| {
                    if (branch.condition >= index or branch.value >= index) return error.InvalidSqlProgram;
                    try requireInstructionKind(instructions[branch.condition].type, .boolean);
                }
            },
            .in_list => |op| {
                if (op.operand >= index) return error.InvalidSqlProgram;
                for (op.values) |ordinal| if (ordinal >= index) return error.InvalidSqlProgram;
                try requireInstructionKind(instruction.type, .boolean);
            },
            .call => |op| {
                validateFunctionArity(op.function, op.args.len) catch return error.InvalidSqlProgram;
                for (op.args) |ordinal| if (ordinal >= index) return error.InvalidSqlProgram;
                // These kernels borrow typed array pointers/element descriptors;
                // prove the static shape before any optional cache can inspect it.
                switch (op.function) {
                    .array_cat => {
                        try requireInstructionKind(instructions[op.args[0]].type, .array);
                        try requireInstructionKind(instructions[op.args[1]].type, .array);
                        if (instruction.type.kind != .array) return error.InvalidSqlProgram;
                    },
                    .array_append, .array_prepend => {
                        try requireInstructionKind(instructions[op.args[@intFromBool(op.function == .array_prepend)]].type, .array);
                        if (instruction.type.kind != .array) return error.InvalidSqlProgram;
                    },
                    .@"$array", .string_to_array => if (instruction.type.kind != .array) return error.InvalidSqlProgram,
                    .@"$array_subscript" => {
                        const array_type = instructions[op.args[0]].type;
                        const element = array_type.element_type orelse return error.InvalidSqlProgram;
                        if (array_type.kind != .array or instruction.type.kind != ast.scalarTypeOf(element) or instruction.type.element_type != element) return error.InvalidSqlProgram;
                        for (op.args[1..]) |ordinal| try requireInstructionKind(instructions[ordinal].type, .integer);
                    },
                    .convert => {
                        try requireInstructionKind(instructions[op.args[0]].type, .bytea);
                        for (op.args[1..]) |ordinal| try requireInstructionKind(instructions[ordinal].type, .string);
                        if (instruction.type.kind != .bytea) return error.InvalidSqlProgram;
                    },
                    .get_byte, .set_byte, .get_bit, .set_bit, .bit_count => {
                        try requireInstructionKind(instructions[op.args[0]].type, .bytea);
                        for (op.args[1..]) |ordinal| try requireInstructionKind(instructions[ordinal].type, .integer);
                        if (op.function == .get_byte or op.function == .get_bit or op.function == .bit_count) {
                            const width: arrays.ElementType = if (op.function == .bit_count) .int64 else .int32;
                            if (instruction.type.kind != .integer or instruction.type.element_type != width) return error.InvalidSqlProgram;
                        } else if (instruction.type.kind != .bytea) return error.InvalidSqlProgram;
                    },
                    .array_position => if (op.args.len == 3) try requireInstructionKind(instructions[op.args[2]].type, .integer),
                    .@"$series_step" => {
                        try requireInstructionKind(instruction.type, .integer);
                        for (op.args) |ordinal| try requireInstructionKind(instructions[ordinal].type, .integer);
                    },
                    .is_missing => if (instruction.type.kind != .boolean) return error.InvalidSqlProgram,
                    .value_identity => if (instruction.type.kind != .string) return error.InvalidSqlProgram,
                    else => {},
                }
            },
        }
    }
}
fn requireInstructionKind(descriptor: Type, expected: ast.ColumnType) !void {
    // An untyped NULL is safe in strict and non-strict SQL kernels alike.
    if (descriptor.kind != null and descriptor.kind != expected) return error.InvalidSqlProgram;
}

const TextTranslation = std.AutoHashMapUnmanaged(u21, []const u8);

const ConstantPool = struct {
    memory: @import("memory_budget.zig"),
    regions: std.ArrayList(*std.heap.ArenaAllocator) = .empty,
    remaining: usize,
};

pub const Program = struct {
    /// Keep a discarded output's type and parameter frame in an ordinal
    /// plan without retaining its execution state or demanding input cells.
    /// This replacement borrows the original statement's arena.
    pub fn nullOutput(self: *const Program, alloc: Allocator) !Program {
        const instructions = try alloc.alloc(Instruction, 1);
        instructions[0] = .{ .type = self.output_type, .operation = .{ .literal = .null } };
        return .{
            .arena = self.arena,
            .instructions = instructions,
            .root = 0,
            .output_type = self.output_type,
            .parameter_types = self.parameter_types,
            .parameter_descriptors = self.parameter_descriptors,
            .required_columns = &.{},
            .settings = self.settings,
            .invocation = self.invocation,
        };
    }

    pub fn orderedEffects(self: Program) bool {
        return self.uses_sequences or self.uses_advisory or self.uses_nested_ordered_effects;
    }
    pub fn externalEffects(self: Program) bool {
        if (self.bound_external_effects) |effects| return effects;
        if (self.orderedEffects() or self.uses_nested_effects) return true;
        for (self.instructions) |instruction| if (instruction.operation == .call and instruction.operation.call.function.decisionDescriptor() != null) return true;
        return false;
    }
    /// Bound once with the immutable instruction vector. Hand-built programs
    /// retain the scanning fallback, while row execution has an O(1) check.
    bound_external_effects: ?bool = null,
    domain_registry: ?domain_values.Registry = null,
    decimal_plan: ?@import("decimal_program.zig").Plan = null,
    arena: *std.heap.ArenaAllocator,
    uses_sequences: bool = false,
    uses_advisory: bool = false,
    uses_nested_effects: bool = false,
    uses_nested_ordered_effects: bool = false,
    sequence_references: std.AutoHashMapUnmanaged(u32, @import("sequence_effects.zig").Reference) = .empty,
    instructions: []const Instruction,
    root: u32,
    output_type: Type,
    parameter_types: []const ?ast.ColumnType,
    /// Authoritative binding identity. The coarse slice above is a derived
    /// compatibility view for statement/protocol paths not yet migrated.
    parameter_descriptors: []const Type,
    required_columns: []const u32,
    settings: ?*const setting_catalog.View = null,
    /// Statement-owned, stable-address contract. Preparation validates all
    /// registered slices before publishing its immutable execution frame.
    invocation: ?*@import("parameter_binding.zig").Invocation = null,
    /// Derived execution caches are never part of serialized instructions.
    translations: std.AutoHashMapUnmanaged(u32, *const TextTranslation) = .empty,
    constant_arrays: std.AutoHashMapUnmanaged(u32, *const arrays.Value) = .empty,
    constant_numerics: std.AutoHashMapUnmanaged(u32, *const @import("numeric/value.zig").Value) = .empty,
    constant_memberships: std.AutoHashMapUnmanaged(u32, *arrays.Membership) = .empty,
    constant_pool: ?*ConstantPool = null,
    constant_inputs: std.AutoHashMapUnmanaged(u32, Datum) = .empty,
    /// Statement-owned traversal edges and eligibility, built after constants.
    /// Runtime values, shapes, work and depth remain request-owned checks.
    concat_nodes: []const Evaluator.ConcatMetadata = &.{},

    fn prepareConcatNodes(self: *Program, a: Allocator) !void {
        const vm: Evaluator = .{ .program = self, .alloc = a, .cells = &.{}, .parameters = &.{}, .limits = .{} };
        for (self.instructions, 0..) |instruction, index| {
            const kind = instruction.type.element_type orelse continue;
            if (vm.concatNode(@intCast(index), kind) != null) break;
        } else return;
        const nodes = try a.alloc(Evaluator.ConcatMetadata, self.instructions.len);
        // Instructions are topological; each structural child is ready once.
        for (self.instructions, nodes, 0..) |instruction, *entry, index| {
            entry.* = .{};
            const kind = instruction.type.element_type orelse continue;
            const node = vm.concatNode(@intCast(index), kind) orelse continue;
            entry.node = node;
            if (node != index) {
                entry.leaves = nodes[node].leaves;
                entry.widenings = @min(2, nodes[node].widenings + @intFromBool(instruction.type.element_type != self.instructions[node].type.element_type));
                entry.height = nodes[node].height + 1;
            } else {
                const call = instruction.operation.call;
                const left = nodes[call.args[@intFromBool(call.function == .array_prepend)]];
                const right: Evaluator.ConcatMetadata = if (call.function == .array_cat) nodes[call.args[1]] else .{};
                entry.leaves = @min(65, left.leaves + right.leaves);
                entry.widenings = @min(2, left.widenings + right.widenings);
                entry.height = @max(left.height, right.height) + 1;
            }
        }
        self.concat_nodes = nodes;
    }

    /// Only integer affine instruction trees may consume synthetic marginal
    /// bins. Every intermediate remains affine, so the original evaluator at
    /// the emitted extrema preserves checked arithmetic failures as well.
    pub fn affineColumn(self: Program) ?u32 {
        if (self.output_type.kind != .integer) return null;
        const form = self.affineInstruction(self.root, 0, .distinct) orelse return null;
        return if (form.field) |field| @intCast(field) else null;
    }
    /// Prove affinity in one candidate input. All other inputs are symbolic
    /// invariants whose per-bag constancy must be certified by the producer.
    pub fn affineRelativeTo(self: Program, column: u32) bool {
        if (self.output_type.kind != .integer) return false;
        const form = self.affineInstruction(self.root, 0, .{ .single = column }) orelse return false;
        return form.field == column;
    }
    /// Treat all integer inputs as affine functions of one producer marginal.
    /// The producer must prove that shared lineage before using representatives.
    pub fn affineTogether(self: Program) bool {
        if (self.output_type.kind != .integer) return false;
        return self.affineInstruction(self.root, 0, .shared) != null;
    }
    /// Syntactic candidate only. The producer supplies bounded, typed lineage
    /// before this can authorize representative rows.
    pub fn numericLinearCandidate(self: Program) bool {
        if (self.output_type.kind != .integer and self.output_type.kind != .number) return false;
        for (self.instructions) |instruction| {
            if (instruction.input_function or (instruction.type.kind != .integer and instruction.type.kind != .number)) return false;
            switch (instruction.operation) {
                .column, .literal, .parameter => {},
                .cast => |c| if (c.type != .number or c.domain_check or c.domain_source or c.numeric_modifier != null or
                    (c.element_type != null and c.element_type != .float64 and c.element_type != .numeric)) return false,
                .unary => |u| if (u.op != .positive and u.op != .negative) return false,
                .binary => |b| if (b.op != .add and b.op != .subtract and b.op != .multiply and b.op != .divide) return false,
                else => return false,
            }
        }
        return true;
    }
    pub fn statisticCandidate(self: Program) bool {
        for (self.instructions) |instruction| {
            if (instruction.input_function or instruction.type.kind != .integer) return false;
            switch (instruction.operation) {
                .column, .literal, .parameter => {},
                .cast => |c| if (c.type != .integer) return false,
                .unary => |u| if (u.op != .positive and u.op != .negative) return false,
                .binary => |b| if (b.op != .add and b.op != .subtract and b.op != .multiply) return false,
                else => return false,
            }
        }
        return true;
    }
    pub fn statisticProof(self: Program, a: Allocator, columns: []const Column, fields: []const @import("cypher").linear_bounds.Field, integers: []const ?i64) !?@import("cypher").statistic.Form {
        const n = for (fields) |field| {
            if (field.polynomial) |f| break f.dimensions;
        } else return null;
        return self.statisticInstruction(a, self.root, 0, columns, fields, integers, n);
    }
    fn statisticInstruction(self: Program, a: Allocator, index: u32, depth: usize, columns: []const Column, fields: []const @import("cypher").linear_bounds.Field, integers: []const ?i64, n: usize) anyerror!?@import("cypher").statistic.Form {
        const F = @import("cypher").statistic.Form;
        if (depth > 128 or index >= self.instructions.len) return null;
        const instruction = self.instructions[index];
        if (instruction.input_function or instruction.type.kind != .integer) return null;
        const result: ?F = switch (instruction.operation) {
            .column => |column| blk: {
                if (column >= columns.len) break :blk null;
                for (fields) |field| if (std.mem.eql(u8, field.name, columns[column].name)) break :blk field.polynomial;
                break :blk null;
            },
            .literal => |value| if (value == .integer) try F.literal(a, value.integer, n) else null,
            .parameter => |slot| if (slot < integers.len) (if (integers[slot]) |value| try F.literal(a, value, n) else null) else null,
            .unary => |u| blk: {
                const operand = (try self.statisticInstruction(a, u.operand, depth + 1, columns, fields, integers, n)) orelse break :blk null;
                break :blk switch (u.op) {
                    .positive => operand,
                    .negative => try operand.negative(a),
                    else => null,
                };
            },
            .binary => |b| blk: {
                const op: @import("cypher").statistic.Op = switch (b.op) {
                    .add => .add,
                    .subtract => .subtract,
                    .multiply => .multiply,
                    else => break :blk null,
                };
                const l = (try self.statisticInstruction(a, b.left, depth + 1, columns, fields, integers, n)) orelse break :blk null;
                const r = (try self.statisticInstruction(a, b.right, depth + 1, columns, fields, integers, n)) orelse break :blk null;
                break :blk try F.combine(l, r, a, op);
            },
            .cast => |c| if (c.type == .integer) try self.statisticInstruction(a, c.operand, depth + 1, columns, fields, integers, n) else null,
            else => null,
        };
        const proof = result orelse return null;
        if (instruction.type.element_type) |kind| if (@import("builtin_cast.zig").integral(kind)) {
            _ = @import("builtin_cast.zig").checkedInteger(proof.range.low, kind) catch return null;
            _ = @import("builtin_cast.zig").checkedInteger(proof.range.high, kind) catch return null;
        };
        return proof;
    }
    pub fn numericProof(self: Program, a: Allocator, columns: []const Column, fields: []const @import("cypher").linear_bounds.Field, scalars: []const ?@import("cypher").linear_numeric.Lattice) !?@import("cypher").linear_numeric.Form {
        return self.numericInstruction(a, self.root, 0, columns, fields, scalars);
    }
    fn numericInstruction(self: Program, a: Allocator, index: u32, depth: usize, columns: []const Column, fields: []const @import("cypher").linear_bounds.Field, scalars: []const ?@import("cypher").linear_numeric.Lattice) anyerror!?@import("cypher").linear_numeric.Form {
        const N = @import("cypher").linear_numeric;
        if (depth > 128 or index >= self.instructions.len) return null;
        const instruction = self.instructions[index];
        if (instruction.input_function or (instruction.type.kind != .integer and instruction.type.kind != .number) or instruction.type.element_type == .float32) return null;
        const result: ?N.Form = switch (instruction.operation) {
            .column => |column| blk: {
                if (column >= columns.len) break :blk null;
                for (fields) |field| if (std.mem.eql(u8, field.name, columns[column].name)) break :blk field.numeric;
                break :blk null;
            },
            .literal => |value| switch (value) {
                .integer => |n| N.Form.literal(.integer(n)),
                .float => |n| N.Form.literal(N.Lattice.number(n) orelse return null),
                .number_string => |text| N.Form.literal(N.Lattice.decimal(text) orelse return null),
                else => null,
            },
            .parameter => |slot| if (slot < scalars.len) (if (scalars[slot]) |value| N.Form.literal(value) else null) else null,
            .unary => |u| blk: {
                const operand = (try self.numericInstruction(a, u.operand, depth + 1, columns, fields, scalars)) orelse return null;
                break :blk switch (u.op) {
                    .positive => operand,
                    .negative => try operand.negative(a),
                    else => null,
                };
            },
            .binary => |b| blk: {
                const left = (try self.numericInstruction(a, b.left, depth + 1, columns, fields, scalars)) orelse return null;
                const right = (try self.numericInstruction(a, b.right, depth + 1, columns, fields, scalars)) orelse return null;
                const op: N.Op = switch (b.op) {
                    .add => .add,
                    .subtract => .subtract,
                    .multiply => .multiply,
                    .divide => .divide,
                    else => return null,
                };
                const result = (try N.Form.combine(left, right, a, op)) orelse return null;
                // NUMERIC division selects a display scale from each row's
                // magnitude. Even an exact quotient can change the aggregate's
                // retained scale when representatives omit an interior value.
                // Binary64 division has no such observable decimal metadata.
                if (op == .divide and instruction.type.element_type == .numeric and (!left.constant() or result.range.shift < -16)) return null;
                break :blk result;
            },
            .cast => |c| blk: {
                if (c.type != .number or c.domain_check or c.domain_source or c.numeric_modifier != null) return null;
                var result = (try self.numericInstruction(a, c.operand, depth + 1, columns, fields, scalars)) orelse return null;
                if (c.element_type == .numeric) {
                    // SQL overload binding inserts this exact conversion for
                    // integer arithmetic used by an unconstrained NUMERIC
                    // expression. Keep the operand's overflow proof; do not
                    // confuse it with a rounded binary64/domain conversion.
                    const source = self.instructions[c.operand].type;
                    if (source.kind != .integer and source.element_type != .numeric) return null;
                    break :blk result;
                }
                if (c.element_type != null and c.element_type != .float64) return null;
                if (!result.range.exactFloat()) return null;
                result.range.floating = true;
                break :blk result;
            },
            else => null,
        };
        const proof = result orelse return null;
        if (instruction.type.kind == .integer) {
            // A later exact NUMERIC conversion cannot erase overflow from an
            // earlier SMALLINT/INTEGER/BIGINT instruction.
            if (proof.range.shift < 0 or proof.range.shift > 62) return null;
            const factor = @as(i128, 1) << @as(u7, @intCast(proof.range.shift));
            const low = std.math.cast(i64, @as(i128, proof.range.low) * factor) orelse return null;
            const high = std.math.cast(i64, @as(i128, proof.range.high) * factor) orelse return null;
            const kind = instruction.type.element_type orelse .int64;
            if (!builtin_cast.integral(kind)) return null;
            _ = builtin_cast.checkedInteger(low, kind) catch return null;
            _ = builtin_cast.checkedInteger(high, kind) catch return null;
        }
        return proof;
    }
    /// A request-local totality proof for linear consumers. Unknown parameter
    /// or column bounds decline compression rather than speculating about an
    /// error. Every intermediate instruction must fit the integer domain.
    pub fn linearBounds(self: Program, columns: []const Column, fields: []const @import("cypher").linear_bounds.Field, integers: []const ?i64) ?@import("cypher").linear_bounds.Interval {
        const proof = self.linearInstruction(self.root, 0, columns, fields, integers) orelse return null;
        return proof.interval;
    }
    fn linearInstruction(self: Program, index: u32, depth: usize, columns: []const Column, fields: []const @import("cypher").linear_bounds.Field, integers: []const ?i64) ?@import("cypher").integer_affine.Form {
        if (depth > 128 or index >= self.instructions.len) return null;
        const Form = @import("cypher").integer_affine.Form;
        const instruction = self.instructions[index];
        if (instruction.input_function or instruction.type.kind != .integer) return null;
        return switch (instruction.operation) {
            .column => |column| blk: {
                if (column >= columns.len) break :blk null;
                for (fields) |field| if (std.mem.eql(u8, field.name, columns[column].name)) break :blk Form.column(column).bounded(field.bounds orelse return null);
                break :blk null;
            },
            .literal => |value| if (value == .integer) Form.literal(value.integer) else null,
            .parameter => |slot| if (slot < integers.len) (if (integers[slot]) |value| Form.literal(value) else null) else null,
            .unary => |unary| blk: {
                const operand = self.linearInstruction(unary.operand, depth + 1, columns, fields, integers) orelse return null;
                break :blk switch (unary.op) {
                    .positive => operand,
                    .negative => operand.negative(),
                    else => null,
                };
            },
            .binary => |binary| blk: {
                const left = self.linearInstruction(binary.left, depth + 1, columns, fields, integers) orelse return null;
                const right = self.linearInstruction(binary.right, depth + 1, columns, fields, integers) orelse return null;
                const result = switch (binary.op) {
                    .add => Form.combineMarginals(left, right, .add),
                    .subtract => Form.combineMarginals(left, right, .subtract),
                    .multiply => Form.combineMarginals(left, right, .multiply),
                    else => null,
                } orelse return null;
                if (result.interval == null) break :blk null;
                break :blk result;
            },
            else => null,
        };
    }
    const AffineInputs = union(enum) { distinct, single: u32, shared };
    fn affineInstruction(self: Program, index: u32, depth: usize, inputs: AffineInputs) ?@import("cypher").integer_affine.Form {
        if (depth > 128 or index >= self.instructions.len) return null;
        const form = @import("cypher").integer_affine.Form;
        const instruction = self.instructions[index];
        if (instruction.input_function or instruction.type.kind != .integer) return null;
        return switch (instruction.operation) {
            .column => |column| switch (inputs) {
                .distinct => form.column(column),
                .single => |varying| if (column == varying) form.column(column) else form.invariant(),
                .shared => form.column(0),
            },
            // Typed parameters are invocation invariants. This certificate is
            // structural; ordinary evaluation of integer bins retains their
            // actual coefficients, nulls and checked intermediate failures.
            .parameter => form.invariant(),
            .literal => |value| if (value == .integer) form.literal(value.integer) else null,
            .unary => |u| blk: {
                const operand = self.affineInstruction(u.operand, depth + 1, inputs) orelse return null;
                break :blk switch (u.op) {
                    .positive => operand,
                    .negative => operand.negative(),
                    else => null,
                };
            },
            .binary => |b| blk: {
                const left = self.affineInstruction(b.left, depth + 1, inputs) orelse return null;
                const right = self.affineInstruction(b.right, depth + 1, inputs) orelse return null;
                break :blk switch (b.op) {
                    .add => form.combine(left, right, .add),
                    .subtract => form.combine(left, right, .subtract),
                    .multiply => form.combine(left, right, .multiply),
                    else => null,
                };
            },
            else => null,
        };
    }
    /// Re-evaluating this program for the same input row has the same value
    /// and no observable effects within one statement. CASE/Boolean laziness
    /// stays in the ordinary evaluator; compression only changes multiplicity.
    /// Decision calls and consumable pattern cursors require ordinary rows.
    /// current_setting reads the invocation's pinned immutable settings view.
    pub fn repeatable(self: Program) bool {
        for (self.instructions) |instruction| switch (instruction.operation) {
            .literal, .column, .parameter, .unary, .binary, .cast, .case_when, .in_list => {},
            .call => |call| switch (call.function) {
                .ai_decide, .ai_choice, .ai_score, .ai_probability, .@"$pattern_quantified" => return false,
                .abs,
                .lower,
                .upper,
                .length,
                .octet_length,
                .concat,
                .coalesce,
                .nullif,
                .greatest,
                .least,
                .ceil,
                .floor,
                .round,
                .sqrt,
                .power,
                .mod,
                .substring,
                .trim,
                .ltrim,
                .rtrim,
                .replace,
                .starts_with,
                .date_part,
                .date_bin,
                .date_trunc,
                .to_timestamp,
                .current_setting,
                .current_schemas,
                .pg_current_wal_lsn,
                .pg_current_xact_id,
                .@"$current_timestamp",
                .pg_get_expr,
                .quote_ident,
                .col_description,
                .has_schema_privilege,
                .pg_get_serial_sequence,
                .@"$single",
                .trunc,
                .sign,
                .to_jsonb,
                .jsonb_build_object,
                .jsonb_extract_path_text,
                .concat_ws,
                .bit_length,
                .strpos,
                .jsonb_typeof,
                .lpad,
                .rpad,
                .repeat,
                .reverse,
                .left,
                .right,
                .split_part,
                .translate,
                .overlay,
                .ascii,
                .chr,
                .@"$array",
                .@"$array_quantified",
                .cardinality,
                .array_ndims,
                .array_length,
                .array_lower,
                .array_upper,
                .@"$array_subscript",
                .@"$series_step",
                .@"$array_pattern_quantified",
                .@"$contains",
                .@"$overlaps",
                .array_to_string,
                .jsonb_exists,
                .string_to_array,
                .@"$like_escape",
                .jsonb_set,
                .array_position,
                .array_positions,
                .array_remove,
                .array_replace,
                .array_append,
                .array_prepend,
                .array_cat,
                .jsonb_exists_any,
                .jsonb_exists_all,
                .regexp_like,
                .regexp_count,
                .regexp_instr,
                .regexp_substr,
                .regexp_replace,
                .jsonb_array_length,
                .initcap,
                .jsonb_extract_path,
                .value_identity,
                .is_missing,
                => {},
                else => if (call.function.volatility() == .@"volatile") return false,
            },
        };
        return true;
    }

    fn literalInstruction(self: *const Program, index: u32, earlier: []const bool) bool {
        return switch (self.instructions[index].operation) {
            .literal => true,
            .cast => |cast| !cast.domain_check and earlier[cast.operand],
            .unary => |unary| earlier[unary.operand],
            .call => |call| blk: {
                if (call.function.volatility() != .immutable) break :blk false;
                switch (call.function) {
                    .@"$array", .string_to_array, .abs, .ceil, .floor, .round, .trunc, .sign, .mod, .sqrt => {},
                    else => break :blk false,
                }
                for (call.args) |arg| if (!earlier[arg]) break :blk false;
                break :blk true;
            },
            else => false,
        };
    }

    fn preparedConstantArray(self: *const Program, input: u32) ?*const arrays.Value {
        if (self.constant_arrays.get(input)) |array| return array;
        // Mandatory input storage is already admitted and immutable. A small
        // speculative allowance need not re-admit that borrowed result just
        // to prepare its index.
        return if (self.constant_inputs.get(input)) |value| value.array else null;
    }

    fn prepareConstantArrays(self: *Program, a: Allocator, limits: BindLimits) !void {
        for (self.instructions) |instruction| {
            if (instruction.input_function or instruction.type.kind == .array or (instruction.type.kind == .number and instruction.type.element_type == .numeric)) break;
        } else return;
        // Bound instructions are topological: classify purity once instead of
        // repeatedly walking overlapping constant subtrees during preparation.
        const pure = try a.alloc(bool, self.instructions.len);
        for (pure, 0..) |*value, index| value.* = self.literalInstruction(@intCast(index), pure[0..index]);
        const pool = try a.create(ConstantPool);
        pool.* = .{
            .memory = .{ .backing = self.arena.child_allocator, .limit = limits.input_bytes, .monotonic = true },
            .remaining = limits.input_steps,
        };
        self.constant_pool = pool;
        for (0..2) |phase| {
            const input_validation = phase == 0;
            if (!input_validation) {
                pool.memory.limit = std.math.add(usize, pool.memory.footprint(), limits.constant_bytes) catch return error.SqlProgramLimitExceeded;
                pool.remaining = limits.constant_steps;
            }
            for (self.instructions, 0..) |instruction, index| {
                const is_numeric = instruction.type.kind == .number and instruction.type.element_type == .numeric;
                if (input_validation) {
                    if (!instruction.input_function and !(is_numeric and instruction.operation == .literal)) continue;
                } else {
                    if ((!is_numeric and instruction.type.kind != .array) or !pure[index]) continue;
                    if (self.constant_numerics.contains(@intCast(index))) continue;
                }
                if (pool.memory.isExhausted() or pool.remaining == 0 or pool.memory.footprint() >= pool.memory.limit) {
                    if (input_validation) return error.SqlProgramLimitExceeded;
                    break;
                }
                // Roll back unpublished scratch, and adopt successful regions
                // without cloning cells/limbs or retaining a stack allocator.
                const region = try a.create(std.heap.ArenaAllocator);
                region.* = std.heap.ArenaAllocator.init(pool.memory.allocator());
                var adopted = false;
                defer if (!adopted) region.deinit();
                var context: Evaluator = .{
                    .program = self,
                    .alloc = region.allocator(),
                    .cells = &.{},
                    .parameters = &.{},
                    .typed_parameters = self.preparedValues(),
                    .constant_preparation = true,
                    .input_validation = input_validation,
                    .limits = .{
                        .steps = pool.remaining,
                        .output_bytes = @min(@import("resource_limits.zig").default_memory_bytes, pool.memory.limit -| pool.memory.footprint()),
                        .checkpoint = limits.checkpoint,
                        .checkpoint_context = limits.checkpoint_context,
                    },
                };
                const value = context.runDatum(@intCast(index), 0) catch |err| {
                    pool.remaining -|= context.usedSteps();
                    if (input_validation) return if (err == error.OutOfMemory and pool.memory.isExhausted()) error.SqlProgramLimitExceeded else err;
                    // A cache miss is not an execution demand. Only data errors
                    // and speculative admission may defer; real OOM and internal
                    // program/binding failures still abort publication.
                    if (err == error.SqlProgramLimitExceeded or err == error.NumericModifierNotPreparable or
                        (err == error.OutOfMemory and pool.memory.isExhausted()) or
                        std.mem.startsWith(u8, @import("errors.zig").describe(err).code, "22")) continue;
                    return err;
                };
                pool.remaining -|= context.usedSteps();
                if (!input_validation and value.numeric == null and value.array == null) continue;
                if (region.state.used_list != null) {
                    try pool.regions.append(a, region);
                    adopted = true;
                }
                if (input_validation and instruction.input_function) {
                    try self.constant_inputs.put(a, @intCast(index), value);
                } else {
                    if (value.numeric) |number| try self.constant_numerics.put(a, @intCast(index), number);
                    if (value.array) |array| try self.constant_arrays.put(a, @intCast(index), array);
                }
            }
        }
        for (self.instructions) |instruction| {
            if (instruction.operation != .call) continue;
            const call = instruction.operation.call;
            const quantified = call.function == .@"$array_quantified" and self.instructions[call.args[2]].operation == .literal and self.instructions[call.args[3]].operation == .literal and
                self.instructions[call.args[2]].operation.literal == .integer and self.instructions[call.args[3]].operation.literal == .bool and
                ((self.instructions[call.args[2]].operation.literal.integer == @backingInt(arrays.Comparison.eq) and !self.instructions[call.args[3]].operation.literal.bool) or
                    (self.instructions[call.args[2]].operation.literal.integer == @backingInt(arrays.Comparison.ne) and self.instructions[call.args[3]].operation.literal.bool));
            if (!quantified and call.function != .@"$contains" and call.function != .@"$overlaps" and !(call.function == .array_position and call.args.len == 2)) continue;
            const source = if (quantified or (call.function == .@"$overlaps" and self.preparedConstantArray(call.args[1]) != null)) call.args[1] else call.args[0];
            if (self.constant_memberships.contains(source)) continue;
            const array = self.preparedConstantArray(source) orelse continue;
            if (quantified and (array.cardinality() < 32 or array.element_type == .numeric)) continue;
            if (pool.memory.isExhausted() or pool.remaining == 0 or pool.memory.footprint() >= pool.memory.limit) break;
            const index = try a.create(arrays.Membership);
            var owner: @import("numeric/value.zig").Context = .{
                .alloc = pool.memory.allocator(),
                .remaining = pool.remaining,
                .checkpoint = limits.checkpoint,
                .ptr = limits.checkpoint_context,
            };
            var work: arrays.Budget = .{ .remaining = pool.remaining, .shared = if (limits.checkpoint != null) &owner else null };
            index.* = arrays.Membership.initBorrowedWithBudget(pool.memory.allocator(), array.*, .{
                .bytes = pool.memory.limit,
            }, pool.memory.limit -| pool.memory.footprint(), &work) catch |err| {
                pool.remaining = work.remaining;
                if (err == error.SqlProgramLimitExceeded or (err == error.OutOfMemory and pool.memory.isExhausted())) continue;
                return err;
            };
            pool.remaining = work.remaining;
            errdefer index.deinit();
            try self.constant_memberships.put(a, source, index);
        }
    }

    fn releaseConstants(self: *Program) void {
        var memberships = self.constant_memberships.valueIterator();
        while (memberships.next()) |index| index.*.deinit();
        if (self.constant_pool) |pool| {
            for (pool.regions.items) |region| region.deinit();
            std.debug.assert(pool.memory.live == 0);
        }
    }

    /// Prepare execution caches for validated typed IR. Instructions and their
    /// literal payloads are borrowed and must outlive this execution program.
    /// No binder, settings, or statement-owned invocation pointers are copied.
    pub fn fromTypedInstructions(alloc: Allocator, instructions: []const Instruction, root: u32, output: Type, limits: BindLimits) !Program {
        if (root >= instructions.len or !std.meta.eql(instructions[root].type, output)) return error.InvalidSqlBackendResponse;
        try validateTypedInstructions(instructions, root, output);
        const arena = try alloc.create(std.heap.ArenaAllocator);
        errdefer alloc.destroy(arena);
        arena.* = .init(alloc);
        errdefer arena.deinit();
        var program: Program = .{ .arena = arena, .instructions = instructions, .root = root, .output_type = output, .parameter_types = &.{}, .parameter_descriptors = &.{}, .required_columns = &.{} };
        errdefer program.releaseConstants();
        // Serialized fragments carry instructions, not binder-owned metadata.
        // Rebuild dependencies before publishing to sparse/vector consumers.
        var seen: std.AutoHashMapUnmanaged(u32, void) = .empty;
        defer seen.deinit(arena.allocator());
        var required: std.ArrayList(u32) = .empty;
        for (instructions) |instruction| if (instruction.operation == .column) {
            const column = instruction.operation.column;
            const entry = try seen.getOrPut(arena.allocator(), column);
            if (!entry.found_existing) try required.append(arena.allocator(), column);
        };
        program.required_columns = try required.toOwnedSlice(arena.allocator());
        try program.prepareConstantArrays(arena.allocator(), limits);
        try program.prepareConcatNodes(arena.allocator());
        program.decimal_plan = try @import("decimal_program.zig").compile(arena.allocator(), instructions, root);
        return program;
    }

    pub fn deinit(self: *Program) void {
        self.releaseConstants();
        if (self.domain_registry) |*registry| registry.deinit();
        const backing = self.arena.child_allocator;
        self.arena.deinit();
        backing.destroy(self.arena);
        self.* = undefined;
    }

    /// Cells use the ordinal order supplied to bind(), including unselected
    /// NULL placeholders. Borrowed scalar results remain valid while the
    /// program, cells and parameters live; computed strings use alloc.
    pub fn evaluateInstruction(self: *const Program, alloc: Allocator, index: u32, parameters: []const Json) !Datum {
        return self.evaluateInstructionWithLimits(alloc, index, parameters, .{});
    }

    pub fn evaluateInstructionWithLimits(self: *const Program, alloc: Allocator, index: u32, parameters: []const Json, limits: EvalLimits) !Datum {
        if (index >= self.instructions.len) return error.InvalidSqlProgram;
        var context: Evaluator = .{ .program = self, .alloc = alloc, .cells = &.{}, .parameters = parameters, .typed_parameters = self.preparedValues(), .limits = limits };
        return context.runDatum(index, 0);
    }

    /// One preparation owner supplies only proven immutable constants. Its
    /// shared evaluator retains work and byte admission across all folds.
    pub const ConstantEvaluation = struct {
        context: Evaluator,
        pub fn init(program: *const Program, alloc: Allocator, constants: []const ?Datum, limits: EvalLimits) ConstantEvaluation {
            return .{ .context = .{ .program = program, .alloc = alloc, .cells = &.{}, .parameters = &.{}, .limits = limits, .folded_values = constants } };
        }
        pub fn evaluate(self: *ConstantEvaluation, index: u32) !Datum {
            return self.context.runDatum(index, 0);
        }
        pub fn usedSteps(self: *ConstantEvaluation) usize {
            return self.context.usedSteps();
        }
    };

    /// Typed frame entry shared by aggregates and ordinary routine calls.
    /// A caller retains the result before releasing its invocation scratch.
    pub fn invokeRoutine(routine: *const @import("routine_bindings.zig").Resolved, alloc: Allocator, arguments: []const Datum, limits: EvalLimits) !Datum {
        if (arguments.len != routine.arguments.len) return error.InvalidSqlProgram;
        if (routine.strict) for (arguments) |argument| if (argument.sql_null) return .{};
        if (routine.native_call) |call| {
            if (limits.checkpoint) |check| try check(limits.checkpoint_context);
            return call.invoke(call.ptr, alloc, arguments, limits);
        }
        var context: Evaluator = .{ .program = routine.program, .alloc = alloc, .cells = arguments, .parameters = &.{}, .typed_parameters = arguments, .limits = limits };
        context.bytes = if (limits.effect_bytes) |bytes| bytes.* else 0;
        defer if (limits.effect_bytes) |bytes| {
            bytes.* = context.bytes;
        };
        const result = try context.runDatum(routine.program.root, 0);
        _ = try context.validateJson(result.value, 0);
        return result;
    }

    pub fn evaluate(self: *const Program, alloc: Allocator, cells: []const Datum, parameters: []const Json, limits: EvalLimits) !Datum {
        var context: Evaluator = .{ .program = self, .alloc = alloc, .cells = cells, .parameters = parameters, .typed_parameters = self.preparedValues(), .limits = limits };
        context.bytes = if (limits.effect_bytes) |bytes| bytes.* else 0;
        defer if (limits.effect_bytes) |bytes| {
            bytes.* = context.bytes;
        };
        const result = try context.runDatum(self.root, 0);
        _ = try context.validateJson(result.value, 0);
        return result;
    }

    /// Same read-mode semantics used by ordinary scalar function evaluation.
    /// The allocator owns derived results; limits may share the caller's work.
    pub fn readColumnValue(self: *const Program, alloc: Allocator, value: Datum, descriptor: Type, demand: ColumnRead, limits: EvalLimits) !Datum {
        var evaluator: Evaluator = .{ .program = self, .alloc = alloc, .cells = &.{}, .parameters = &.{}, .limits = limits };
        return evaluator.readColumnValue(value, descriptor, demand);
    }

    pub fn directOutputColumn(self: *const Program) ?u32 {
        return switch (self.instructions[self.root].operation) {
            .column => |ordinal| ordinal,
            else => null,
        };
    }

    pub fn evaluateOutput(self: *const Program, alloc: Allocator, cells: []const Datum, parameters: []const Json, limits: EvalLimits) !Output {
        var context: Evaluator = .{ .program = self, .alloc = alloc, .cells = cells, .parameters = parameters, .typed_parameters = self.preparedValues(), .limits = limits };
        const result = try context.runOutput(self.root, 0);
        if (result == .datum) _ = try context.validateJson(result.datum.value, 0);
        return result;
    }

    /// Convert a result with the same typed JSON rules used by SQL's to_jsonb.
    pub fn resultJson(self: *const Program, alloc: Allocator, value: Datum, limits: EvalLimits) !Json {
        var context: Evaluator = .{ .program = self, .alloc = alloc, .cells = &.{}, .parameters = &.{}, .limits = limits };
        if (value.array) |array| return @import("array/wire.zig").toJsonLeaky(alloc, array.*, .{ .values = .{ .bytes = limits.output_bytes }, .wire_bytes = limits.output_bytes });
        return context.sqlJson(value, self.output_type);
    }

    fn preparedValues(self: *const Program) ?[]const Datum {
        const invocation = self.invocation orelse return null;
        return if (invocation.frame) |frame| frame.values else null;
    }

    /// Bind once per program/execution, not per row. Multiple programs from a
    /// statement share one frame after exact descriptor compatibility checks.
    pub fn bindParameters(self: *const Program, frame: *const @import("parameter_frame.zig").Frame) !PreparedEvaluation {
        if (frame.descriptors.len != frame.values.len or frame.descriptors.len < self.parameter_descriptors.len) return error.InvalidSqlParameters;
        // A statement frame is shared by independently bound programs. Only
        // parameter instructions constrain this program: unused/defaulted
        // descriptor slots must not reject a different program's array type.
        // This validation is execution setup, never row-loop work.
        for (self.instructions) |instruction| {
            if (instruction.operation != .parameter) continue;
            const ordinal = instruction.operation.parameter;
            if (ordinal >= self.parameter_descriptors.len) return error.InvalidSqlParameters;
            const actual = frame.descriptors[ordinal];
            const expected = self.parameter_descriptors[ordinal];
            if ((actual.enum_view == null) != (expected.enum_view == null)) return error.ConflictingSqlParameterTypes;
            if (actual.enum_view) |view| {
                const wanted = expected.enum_view.?;
                if (!view.record.sameValueDomain(wanted.record) or view.record.definition.labels.len != wanted.record.definition.labels.len) return error.ConflictingSqlParameterTypes;
            }
            if (actual.kind != expected.kind or actual.element_type != expected.element_type or actual.nullable != expected.nullable or
                (actual.kind == .datetime and (actual.temporal_kind orelse .timestamp_tz) != (expected.temporal_kind orelse .timestamp_tz))) return error.ConflictingSqlParameterTypes;
        }
        return .{ .program = self, .parameters = frame.values, .lookup = frame.lookup() };
    }
};

/// Borrows an immutable program and frame. Both owners outlive execution and
/// returned borrowed values; computed results use the supplied row allocator.
pub const PreparedEvaluation = struct {
    program: *const Program,
    parameters: []const Datum,
    lookup: @import("parameter_frame.zig").Frame.Lookup = .{},

    pub fn evaluateInstruction(self: PreparedEvaluation, alloc: Allocator, index: u32) !Datum {
        var context: Evaluator = .{ .program = self.program, .alloc = alloc, .cells = &.{}, .parameters = &.{}, .typed_parameters = self.parameters, .parameter_lookup = self.lookup, .limits = .{} };
        return context.runDatum(index, 0);
    }

    pub fn evaluate(self: PreparedEvaluation, alloc: Allocator, cells: []const Datum, limits: EvalLimits) !Datum {
        var context: Evaluator = .{ .program = self.program, .alloc = alloc, .cells = cells, .parameters = &.{}, .typed_parameters = self.parameters, .parameter_lookup = self.lookup, .limits = limits };
        context.bytes = if (limits.effect_bytes) |bytes| bytes.* else 0;
        defer if (limits.effect_bytes) |bytes| {
            bytes.* = context.bytes;
        };
        const result = try context.runDatum(self.program.root, 0);
        _ = try context.validateJson(result.value, 0);
        return result;
    }
};

/// Shared result-boundary validation. Intermediates are deliberately not
/// validated: a large or invalid input can be discarded by a lazy expression.
pub fn validateResult(result: Datum, limits: EvalLimits) !void {
    var context: Evaluator = .{ .program = undefined, .alloc = undefined, .cells = &.{}, .parameters = &.{}, .limits = limits };
    _ = try context.validateJson(result.value, 0);
}

pub fn bind(alloc: Allocator, expression: *const ast.Scalar, columns: []const Column, parameter_hints: []const ?ast.ColumnType, limits: BindLimits) !Program {
    return bindExpected(alloc, expression, columns, parameter_hints, null, limits);
}

pub fn bindWithSettings(alloc: Allocator, expression: *const ast.Scalar, columns: []const Column, parameter_hints: []const ?ast.ColumnType, limits: BindLimits, settings: ?*const setting_catalog.View) !Program {
    return bindExpectedWithSettings(alloc, expression, columns, parameter_hints, null, limits, settings);
}

/// Constraint pass for statement-wide inference. Unconstrained parameters
/// remain unknown; callers may repeat over all programs until no type changes,
/// then choose protocol defaults only for positions still unconstrained.
pub fn inferParameters(alloc: Allocator, expression: *const ast.Scalar, columns: []const Column, parameters: []?ast.ColumnType, expected: ?ast.ColumnType, limits: BindLimits) !bool {
    if (limits.invocation) |invocation| return invocation.infer(alloc, expression, columns, parameters, if (expected) |kind| Type{ .kind = kind } else null, limits);
    if (limits.parameters > 1024 or parameters.len > limits.parameters) return error.SqlProgramLimitExceeded;
    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();
    var binder: Binder = .{ .alloc = arena.allocator(), .columns = columns, .limits = limits, .allow_unresolved = true };
    try binder.registerColumns();
    for (parameters, binder.parameters[0..parameters.len]) |kind, *descriptor| descriptor.* = .{ .kind = kind };
    _ = try binder.compile(expression, expected, 0);
    if (binder.parameter_count > parameters.len) return error.InvalidSqlParameters;
    var changed = false;
    for (parameters, binder.parameters[0..parameters.len]) |*output, inferred| if (inferred.kind) |kind| {
        if (output.* == null) changed = true;
        output.* = kind;
    };
    return changed;
}

/// Read a provisional result type without defaulting unresolved parameters or
/// NULL literals. Relation-wide inference uses this before emitting programs.
pub fn inferOutput(alloc: Allocator, expression: *const ast.Scalar, columns: []const Column, parameters: []const ?ast.ColumnType) !Type {
    return inferOutputWithInvocation(alloc, expression, columns, parameters, null);
}

pub fn inferOutputWithInvocation(alloc: Allocator, expression: *const ast.Scalar, columns: []const Column, parameters: []const ?ast.ColumnType, invocation: ?*@import("parameter_binding.zig").Invocation) !Type {
    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();
    var binder: Binder = .{ .alloc = arena.allocator(), .columns = columns, .limits = .{ .invocation = invocation }, .allow_unresolved = true, .typed_parameters = invocation != null };
    if (parameters.len > binder.parameters.len) return error.SqlProgramLimitExceeded;
    for (parameters, binder.parameters[0..parameters.len]) |kind, *descriptor| descriptor.* = .{ .kind = kind };
    if (invocation) |owner| {
        try owner.mergeCoarse(parameters);
        @memcpy(binder.parameters[0..owner.descriptors.len], owner.descriptors);
        for (owner.descriptors) |descriptor| binder.enum_inputs = binder.enum_inputs or descriptor.enum_view != null;
    }
    try binder.registerColumns();
    return binder.infer(expression, 0);
}

pub fn bindExpected(alloc: Allocator, expression: *const ast.Scalar, columns: []const Column, parameter_hints: []const ?ast.ColumnType, expected: ?ast.ColumnType, limits: BindLimits) !Program {
    return bindExpectedWithSettings(alloc, expression, columns, parameter_hints, expected, limits, null);
}

pub fn bindExpectedWithSettings(alloc: Allocator, expression: *const ast.Scalar, columns: []const Column, parameter_hints: []const ?ast.ColumnType, expected: ?ast.ColumnType, limits: BindLimits, settings: ?*const setting_catalog.View) !Program {
    if (limits.invocation) |invocation| {
        try invocation.mergeCoarse(parameter_hints);
        return bindDescriptors(alloc, expression, columns, invocation.descriptors, if (expected) |kind| Type{ .kind = kind } else null, limits, settings, true);
    }
    if (limits.parameters > 1024 or parameter_hints.len > limits.parameters or limits.nodes == 0) return error.SqlProgramLimitExceeded;
    var descriptors: [1024]Type = undefined;
    for (parameter_hints, descriptors[0..parameter_hints.len]) |kind, *descriptor| descriptor.* = .{ .kind = kind };
    return bindDescriptors(alloc, expression, columns, descriptors[0..parameter_hints.len], if (expected) |kind| Type{ .kind = kind } else null, limits, settings, false);
}

/// Precise native parameter binding; ingress must prepare an owned frame once
/// before row execution. JSON compatibility entry points remain guarded.
pub fn bindTyped(alloc: Allocator, expression: *const ast.Scalar, columns: []const Column, parameter_hints: []const Type, limits: BindLimits) !Program {
    return bindDescriptors(alloc, expression, columns, parameter_hints, null, limits, null, true);
}

pub fn bindTypedExpectedWithSettings(alloc: Allocator, expression: *const ast.Scalar, columns: []const Column, parameter_hints: []const Type, expected: ?Type, limits: BindLimits, settings: ?*const setting_catalog.View) !Program {
    return bindDescriptors(alloc, expression, columns, parameter_hints, expected, limits, settings, true);
}

pub fn inferTypedParameters(alloc: Allocator, expression: *const ast.Scalar, columns: []const Column, parameters: []Type, limits: BindLimits) !bool {
    return inferTypedParametersExpected(alloc, expression, columns, parameters, null, limits);
}

pub fn inferTypedParametersExpected(alloc: Allocator, expression: *const ast.Scalar, columns: []const Column, parameters: []Type, expected: ?Type, limits: BindLimits) !bool {
    if (limits.parameters > 1024 or parameters.len > limits.parameters) return error.SqlProgramLimitExceeded;
    // An expected array *family* is a constraint, not an input descriptor.
    // Element identity may already come from the expression or shared hints.
    // Authoritative input descriptors still require an explicit element type.
    if (expected) |descriptor| if (descriptor.kind != .array or descriptor.element_type != null) try validateParameterType(descriptor);
    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();
    var binder: Binder = .{ .alloc = arena.allocator(), .columns = columns, .limits = limits, .allow_unresolved = true, .typed_parameters = true, .assignment_target = expected };
    try binder.registerColumns();
    for (parameters) |descriptor| try validateParameterType(descriptor);
    for (parameters, binder.parameters[0..parameters.len]) |descriptor, *output| {
        output.* = try normalizeParameterType(descriptor);
        binder.enum_inputs = binder.enum_inputs or descriptor.enum_view != null;
    }
    _ = if (expected != null and expected.?.enum_view != null) try binder.compileOperatorOperand(expression, expected.?, 0) else try binder.compileTypedContext(expression, if (expected) |kind| kind.kind else null, if (expected) |kind| kind.element_type else null, if (expected) |kind| kind.temporal_kind else null, 0);
    if (binder.parameter_count > parameters.len) return error.InvalidSqlParameters;
    var changed = false;
    for (parameters, binder.parameters[0..parameters.len]) |*output, inferred| {
        if (!std.meta.eql(output.*, inferred)) changed = true;
        output.* = inferred;
    }
    return changed;
}

pub fn validateParameterDescriptorWire(descriptor: Type) !void {
    if (descriptor.domainReference()) |reference| {
        if (descriptor.domainView() != null or descriptor.kind == null) return error.InvalidSqlParameters;
        _ = EnumTypes.Identity.init(reference.id, 1, reference.generation, reference.origin_id) catch return error.InvalidSqlParameters;
        var base = descriptor;
        base.domain_binding = null;
        return validateParameterDescriptorWire(base);
    }
    if (descriptor.enum_reference) |reference| {
        if (descriptor.kind != .enumeration or descriptor.enum_view != null or descriptor.element_type != null or descriptor.temporal_kind != null or descriptor.numeric_modifier != null) return error.InvalidSqlParameters;
        _ = @import("../system_catalog/named_types.zig").Identity.init(reference.id, 1, reference.generation, reference.origin_id) catch return error.InvalidSqlParameters;
        return;
    }
    return validateParameterType(descriptor);
}
pub fn validateParameterType(descriptor: Type) !void {
    if (descriptor.enum_reference != null or descriptor.domainReference() != null) return error.InvalidSqlParameters;
    if (descriptor.domainView()) |view| {
        const physical = try domainType(view);
        if (descriptor.kind != physical.kind or descriptor.element_type != physical.element_type or descriptor.temporal_kind != physical.temporal_kind or !NumericModifier.eql(descriptor.numeric_modifier, physical.numeric_modifier) or !sameEnumDomain(descriptor.enum_view, physical.enum_view)) return error.InvalidSqlParameters;
    }
    if ((descriptor.kind == .enumeration) != (descriptor.enum_view != null)) return error.InvalidSqlParameters;
    if (descriptor.enum_view != null and (descriptor.element_type != null or descriptor.temporal_kind != null or descriptor.numeric_modifier != null)) return error.InvalidSqlParameters;
    if (descriptor.temporal_kind != null and (descriptor.kind != .datetime or descriptor.element_type != null)) return error.InvalidSqlParameters;
    if (descriptor.numeric_modifier) |modifier| {
        if ((descriptor.kind != .number and descriptor.kind != .array) or descriptor.element_type != .numeric) return error.InvalidSqlParameters;
        modifier.validate() catch return error.InvalidSqlParameters;
    }
    if (descriptor.kind == null) {
        if (descriptor.element_type != null) return error.InvalidSqlParameters;
        return;
    }
    if (descriptor.kind == .array) {
        if (descriptor.element_type == null) return error.InvalidSqlParameters;
    } else if (descriptor.element_type) |element| {
        if (ast.scalarTypeOf(element) != descriptor.kind.?) return error.InvalidSqlParameters;
    }
}

pub fn parameterElementType(descriptor: Type) !arrays.ElementType {
    try validateParameterType(descriptor);
    return descriptor.element_type orelse try arrayElementType(descriptor.kind orelse return error.UnknownSqlParameterType);
}

/// Only an unresolved root string literal inherits the target assignment domain.
/// Explicit text expressions retain their identity and require an SQL cast.
pub fn assignmentExpression(alloc: Allocator, expression: *const ast.Scalar, expected: Type) !*const ast.Scalar {
    const kind = expected.kind orelse return expression;
    if (kind == .string or (kind != .datetime and (expression.* != .literal or expression.literal != .string))) return expression;
    if (kind == .array and expected.element_type == null) return error.SqlAssignmentTypeMismatch;
    const cast = try alloc.create(ast.Scalar);
    cast.* = .{ .cast = .{ .operand = expression, .type = kind, .element_type = expected.element_type, .numeric_modifier = expected.numeric_modifier, .enum_view = expected.enum_view, .temporal_kind = expected.temporal_kind } };
    return cast;
}

test "SQL assignment root literals inherit target domains without casting typed text" {
    var arena: std.heap.ArenaAllocator = .init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    for ([_]struct { input: []const u8, target: Type }{
        .{ .input = "{\"n\":9007199254740993.1250}", .target = .{ .kind = .json, .element_type = .jsonb } },
        .{ .input = "A0EEBC999C0B4EF8BB6D6BB9BD380A11", .target = .{ .kind = .uuid, .element_type = .uuid } },
        .{ .input = "32767", .target = .{ .kind = .integer, .element_type = .int16 } },
        .{ .input = "9007199254740993.1250", .target = .{ .kind = .number, .element_type = .numeric } },
        .{ .input = "true", .target = .{ .kind = .boolean, .element_type = .boolean } },
        .{ .input = "[-1:1]={one,NULL,two}", .target = .{ .kind = .array, .element_type = .text } },
    }) |case| {
        const literal: ast.Scalar = .{ .literal = .{ .string = case.input } };
        const expression = try assignmentExpression(a, &literal, case.target);
        var program = try bind(std.testing.allocator, expression, &.{}, &.{}, .{});
        defer program.deinit();
        try std.testing.expectEqual(case.target.kind, program.output_type.kind);
        const value = try program.evaluate(a, &.{}, &.{}, .{});
        try std.testing.expect(!value.sql_null);
        const typed_text: ast.Scalar = .{ .cast = .{ .operand = &literal, .type = .string, .element_type = .text } };
        try std.testing.expect(try assignmentExpression(a, &typed_text, case.target) == &typed_text);
    }
}

test "SQL assignment text output retains PostgreSQL builtin identity nulls and demand" {
    const a = std.testing.allocator;
    const Golden = struct { assignment_contracts: []const struct { expression: []const u8, text: ?[]const u8, sql_null: bool } };
    var golden = try std.json.parseFromSlice(Golden, a, @import("parity_fixtures.zig").array_mutation_reference, .{ .ignore_unknown_fields = true });
    defer golden.deinit();
    for (golden.value.assignment_contracts) |contract| {
        errdefer std.debug.print("assignment output: {s}\n", .{contract.expression});
        var compiled = try @import("compiler.zig").compileScalar(a, contract.expression, .{});
        defer compiled.deinit();
        var program = try bindTypedExpectedWithSettings(a, compiled.expression, &.{}, &.{}, .{ .kind = .string, .element_type = .text }, .{ .assignment = true }, null);
        defer program.deinit();
        try std.testing.expectEqual(ast.ColumnType.string, program.output_type.kind.?);
        var arena = std.heap.ArenaAllocator.init(a);
        defer arena.deinit();
        const value = try program.evaluate(arena.allocator(), &.{}, &.{}, .{});
        try std.testing.expectEqual(contract.sql_null, value.sql_null);
        if (contract.text) |text| try std.testing.expectEqualStrings(text, value.value.string);
    }
    // A result hint is not an implicit cast outside assignment boundaries.
    var integer = try @import("compiler.zig").compileScalar(a, "42::bigint", .{});
    defer integer.deinit();
    var ordinary = try bindTypedExpectedWithSettings(a, integer.expression, &.{}, &.{}, .{ .kind = .string, .element_type = .text }, .{}, null);
    defer ordinary.deinit();
    try std.testing.expectEqual(ast.ColumnType.integer, ordinary.output_type.kind.?);
    var text = try @import("compiler.zig").compileScalar(a, "'42'::text", .{});
    defer text.deinit();
    try std.testing.expectError(error.SqlAssignmentTypeMismatch, bindTypedExpectedWithSettings(a, text.expression, &.{}, &.{}, .{ .kind = .integer, .element_type = .int64 }, .{ .assignment = true }, null));
    var explicit_cast = try @import("compiler.zig").compileScalar(a, "('42'::text)::bigint", .{});
    defer explicit_cast.deinit();
    var opposite = try bindTypedExpectedWithSettings(a, explicit_cast.expression, &.{}, &.{}, .{ .kind = .integer, .element_type = .int64 }, .{ .assignment = true }, null);
    defer opposite.deinit();
    try std.testing.expectEqual(ast.ColumnType.integer, opposite.output_type.kind.?);
    const Entropy = struct {
        calls: usize = 0,
        fn fill(raw: ?*anyopaque, bytes: []u8) std.Io.RandomSecureError!void {
            const self: *@This() = @ptrCast(@alignCast(raw.?));
            self.calls += 1;
            @memset(bytes, 0);
        }
    };
    var entropy: Entropy = .{};
    var vtable = std.testing.io.vtable.*;
    vtable.randomSecure = Entropy.fill;
    const io: std.Io = .{ .userdata = &entropy, .vtable = &vtable };
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    var uuid = try @import("compiler.zig").compileScalar(a, "gen_random_uuid()", .{});
    defer uuid.deinit();
    var generated = try bindTypedExpectedWithSettings(a, uuid.expression, &.{}, &.{}, .{ .kind = .string, .element_type = .text }, .{ .assignment = true }, null);
    defer generated.deinit();
    const value = try generated.evaluate(arena.allocator(), &.{}, &.{}, .{ .execution_io = io });
    try std.testing.expectEqualStrings("00000000-0000-4000-8000-000000000000", value.value.string);
    try std.testing.expectEqual(@as(usize, 1), entropy.calls);
    var lazy = try @import("compiler.zig").compileScalar(a, "CASE WHEN false THEN gen_random_uuid() ELSE NULL::uuid END", .{});
    defer lazy.deinit();
    var lazy_program = try bindTypedExpectedWithSettings(a, lazy.expression, &.{}, &.{}, .{ .kind = .string, .element_type = .text }, .{ .assignment = true }, null);
    defer lazy_program.deinit();
    try std.testing.expect((try lazy_program.evaluate(arena.allocator(), &.{}, &.{}, .{ .execution_io = io })).sql_null);
    try std.testing.expectEqual(@as(usize, 1), entropy.calls);
}

/// Shared assignment coercion for typed source cursors and mutation cells.
/// Identity borrows the source; converted cells belong to alloc, and dimension
/// metadata borrows the pinned source until the caller's ownership boundary.
pub fn assignText(alloc: Allocator, datum: Datum, source_identity: ?arrays.ElementType, limits: EvalLimits) !Datum {
    try datum.validateTemporal();
    if (datum.patterns() != null or (datum.array != null and (datum.numeric != null or datum.value != .null)) or (datum.numeric != null and datum.value != .null)) return error.SqlAssignmentTypeMismatch;
    if (datum.sql_null) {
        if (datum.value != .null or datum.array != null or datum.numeric != null or datum.extension != null) return error.SqlTypeMismatch;
        return datum;
    }
    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();
    const program: Program = .{ .arena = &arena, .instructions = &.{}, .root = 0, .output_type = .{}, .parameter_types = &.{}, .parameter_descriptors = &.{}, .required_columns = &.{} };
    var evaluator: Evaluator = .{ .program = &program, .alloc = alloc, .cells = &.{}, .parameters = &.{}, .limits = limits };
    if (datum.enumeration()) |atom| {
        if (atom.text.len > limits.output_bytes) return error.SqlProgramLimitExceeded;
        return Datum.json(.{ .string = try alloc.dupe(u8, atom.text) });
    }
    if (datum.range()) |range| {
        var context = evaluator.numericContext();
        return Datum.json(.{ .string = try @import("range/value.zig").formatLeaky(&context, range.*) });
    }
    if (datum.temporal() != null) return Datum.json(.{ .string = try evaluator.temporalText(datum) });
    if (datum.array) |array| {
        var text: std.Io.Writer.Allocating = .init(alloc);
        defer text.deinit();
        @import("array/text.zig").encode(alloc, array.*, &text.writer, .{ .wire_bytes = limits.output_bytes, .context = evaluator.workOwner() }) catch |err|
            return if (err == error.WriteFailed) error.OutOfMemory else err;
        const owned = try text.toOwnedSlice();
        errdefer alloc.free(owned);
        try evaluator.charge(owned.len);
        return Datum.json(.{ .string = owned });
    }
    // Unknown literals still use their target's ordinary input admission.
    // Never infer JSONB semantics merely from an untyped JSON payload shape.
    if (source_identity == null and datum.numeric == null) return datum;
    return evaluator.castDatumBuiltin(datum, if (datum.numeric != null) .numeric else source_identity, .text);
}

test "SQL streamed text assignments reuse exact PostgreSQL builtin output domains" {
    const a = std.testing.allocator;
    const Golden = struct { assignment_contracts: []const struct { expression: []const u8, text: ?[]const u8, sql_null: bool } };
    var golden = try std.json.parseFromSlice(Golden, a, @import("parity_fixtures.zig").array_mutation_reference, .{ .ignore_unknown_fields = true });
    defer golden.deinit();
    for (golden.value.assignment_contracts) |contract| {
        errdefer std.debug.print("stream assignment output: {s}\n", .{contract.expression});
        var compiled = try @import("compiler.zig").compileScalar(a, contract.expression, .{});
        defer compiled.deinit();
        var source = try bind(a, compiled.expression, &.{}, &.{}, .{});
        defer source.deinit();
        var arena = std.heap.ArenaAllocator.init(a);
        defer arena.deinit();
        const raw = try source.evaluate(arena.allocator(), &.{}, &.{}, .{});
        const identity = assignmentSourceIdentity(source.output_type.kind orelse return error.SqlTypeMismatch, source.output_type.element_type);
        const value = try assignText(arena.allocator(), raw, identity, .{});
        try std.testing.expectEqual(contract.sql_null, value.sql_null);
        if (contract.text) |text| try std.testing.expectEqualStrings(text, value.value.string);
    }
}

pub fn assignArray(alloc: Allocator, datum: Datum, target: arrays.ElementType, limits: EvalLimits) !Datum {
    if (datum.value != .null or datum.patterns() != null) return error.SqlAssignmentTypeMismatch;
    if (datum.sql_null) {
        if (datum.array != null) return error.SqlAssignmentTypeMismatch;
        return datum;
    }
    const source = datum.array orelse return error.SqlAssignmentTypeMismatch;
    if (!builtin_cast.assignmentAllowed(source.element_type, target)) return error.SqlAssignmentTypeMismatch;
    if (source.element_type == target) return datum;
    // Reuse the exact bounded scalar/array CAST kernel without constructing
    // instructions, serializing JSON, or registering another parameter frame.
    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();
    const program: Program = .{ .arena = &arena, .instructions = &.{}, .root = 0, .output_type = .{}, .parameter_types = &.{}, .parameter_descriptors = &.{}, .required_columns = &.{} };
    var evaluator: Evaluator = .{ .program = &program, .alloc = alloc, .cells = &.{}, .parameters = &.{}, .limits = limits };
    return evaluator.castArray(datum, target);
}

/// Numeric assignment uses PostgreSQL's narrowing/range/rounding rules,
/// without turning an already typed text/JSON value into numeric input.
pub fn assignNumeric(alloc: Allocator, datum: Datum, source_identity: ?arrays.ElementType, target: arrays.ElementType, limits: EvalLimits) !Datum {
    if (!builtin_cast.integral(target) and !builtin_cast.floating(target) and target != .numeric) return error.SqlAssignmentTypeMismatch;
    if (datum.array != null or datum.patterns() != null or datum.temporal() != null or datum.range() != null or datum.enumeration() != null or datum.bytes() != null) return error.SqlAssignmentTypeMismatch;
    if (datum.sql_null) {
        if (datum.value != .null or datum.numeric != null) return error.SqlTypeMismatch;
        return datum;
    }
    const source: arrays.ElementType = if (datum.numeric != null) source: {
        if (datum.value != .null) return error.SqlTypeMismatch;
        break :source .numeric;
    } else switch (datum.value) {
        .integer => if (source_identity) |kind| if (builtin_cast.integral(kind)) kind else return error.SqlTypeMismatch else .int64,
        .float => if (source_identity) |kind| if (builtin_cast.floating(kind)) kind else return error.SqlTypeMismatch else .float64,
        else => return datum, // Existing unknown-literal admission owns text.
    };
    if (!builtin_cast.assignmentAllowed(source, target)) return error.SqlAssignmentTypeMismatch;
    if (source == target) return datum;
    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();
    const program: Program = .{ .arena = &arena, .instructions = &.{}, .root = 0, .output_type = .{}, .parameter_types = &.{}, .parameter_descriptors = &.{}, .required_columns = &.{} };
    var evaluator: Evaluator = .{ .program = &program, .alloc = alloc, .cells = &.{}, .parameters = &.{}, .limits = limits };
    return evaluator.castDatumBuiltin(datum, source, target);
}

pub fn normalizeParameterType(descriptor: Type) !Type {
    try validateParameterType(descriptor);
    var result = descriptor;
    if (result.kind != null and result.kind != .datetime and result.kind != .enumeration and result.kind != .bytea and result.kind != .void and @import("range/value.zig").kindFromType(result.kind.?) == null and result.element_type == null) result.element_type = try parameterElementType(result);
    return result;
}

pub fn ownEnumView(a: Allocator, views: *std.AutoHashMapUnmanaged(*const @import("../common/sql_enum_value.zig").View, *const @import("../common/sql_enum_value.zig").View), source: ?*const @import("../common/sql_enum_value.zig").View) !?*const @import("../common/sql_enum_value.zig").View {
    const view = source orelse return null;
    if (views.get(view)) |owned| return owned;
    const owned = try a.create(@import("../common/sql_enum_value.zig").View);
    owned.* = try @import("../common/sql_enum_value.zig").View.init(a, try view.record.cloneOwned(a));
    try views.put(a, view, owned);
    return owned;
}
/// Retained wire/cursor metadata must own executable domain programs after
/// its producing statement is released. The caller owns this bounded region.
pub const DomainViews = std.AutoHashMapUnmanaged(*const domain_values.View, *const domain_values.View);
pub fn ownDomainView(a: Allocator, views: *DomainViews, source: ?*const domain_values.View) !?*const domain_values.View {
    const view = source orelse return null;
    if (views.get(view)) |owned| return owned;
    const registry = try a.create(domain_values.Registry);
    registry.* = try domain_coercion.capture(a, &.{view});
    const owned = &registry.byId(view.identity.?.id).?.executable.?.domain;
    try views.put(a, view, owned);
    return owned;
}

fn bindDescriptors(alloc: Allocator, expression: *const ast.Scalar, columns: []const Column, parameter_hints: []const Type, expected: ?Type, limits: BindLimits, settings: ?*const setting_catalog.View, typed_parameters: bool) !Program {
    if (limits.parameters > 1024 or parameter_hints.len > limits.parameters or limits.nodes == 0) return error.SqlProgramLimitExceeded;
    if (typed_parameters) for (parameter_hints) |descriptor| try validateParameterType(descriptor);
    if (typed_parameters) if (expected) |descriptor| if (descriptor.kind != .array or descriptor.element_type != null) try validateParameterType(descriptor);
    const arena = try alloc.create(std.heap.ArenaAllocator);
    errdefer alloc.destroy(arena);
    arena.* = std.heap.ArenaAllocator.init(alloc);
    errdefer arena.deinit();
    // Name and inference indexes are used only during compilation. Release
    // their fallback allocations as soon as the program has been emitted.
    var buffer: [2048]u8 = undefined;
    var scratch: std.heap.BufferFirstAllocator = .init(&buffer, @import("memory_budget.zig").reclaimingAllocator(alloc));
    var binder: Binder = .{ .alloc = arena.allocator(), .columns = columns, .limits = limits, .settings = settings, .typed_parameters = typed_parameters, .assignment_target = expected };
    binder.index_allocator = scratch.allocator();
    defer binder.names.deinit(scratch.allocator());
    defer binder.inferred.deinit(scratch.allocator());
    try binder.registerColumns();
    @memcpy(binder.parameters[0..parameter_hints.len], parameter_hints);
    for (parameter_hints) |descriptor| binder.enum_inputs = binder.enum_inputs or descriptor.enum_view != null;
    if (typed_parameters) for (binder.parameters[0..parameter_hints.len]) |*descriptor| {
        descriptor.* = try normalizeParameterType(descriptor.*);
    };
    binder.parameter_count = parameter_hints.len;
    const root = if (expected != null and expected.?.enum_view != null) try binder.compileOperatorOperand(expression, expected.?, 0) else try binder.compileTypedContext(expression, if (expected) |kind| kind.kind else null, if (expected) |kind| kind.element_type else null, if (expected) |kind| kind.temporal_kind else null, 0);
    var domain_sources: std.ArrayList(*const domain_values.View) = .empty;
    for (binder.instructions.items) |instruction| {
        if (instruction.type.domainView()) |view| try domain_sources.append(binder.alloc, view);
    }
    for (binder.parameters[0..binder.parameter_count]) |descriptor| if (descriptor.domainView()) |view| try domain_sources.append(binder.alloc, view);
    var domain_registry: ?domain_values.Registry = if (domain_sources.items.len != 0) try domain_coercion.capture(binder.alloc, domain_sources.items) else null;
    errdefer if (domain_registry) |*registry| registry.deinit();
    if (domain_registry) |*registry| {
        for (binder.instructions.items) |*instruction| {
            if (instruction.type.domainView()) |view| instruction.type.domain_binding = &registry.byId(view.identity.?.id).?.executable.?.domain.type_binding;
        }
        for (binder.parameters[0..binder.parameter_count]) |*descriptor| if (descriptor.domainView()) |view| {
            descriptor.domain_binding = &registry.byId(view.identity.?.id).?.executable.?.domain.type_binding;
        };
    }
    var views: std.AutoHashMapUnmanaged(*const @import("../common/sql_enum_value.zig").View, *const @import("../common/sql_enum_value.zig").View) = .empty;
    for (binder.instructions.items) |*instruction| {
        instruction.type.enum_view = try ownEnumView(binder.alloc, &views, instruction.type.enum_view);
        if (instruction.operation == .cast) instruction.operation.cast.enum_view = try ownEnumView(binder.alloc, &views, instruction.operation.cast.enum_view);
    }
    for (binder.parameters[0..binder.parameter_count]) |*descriptor| descriptor.enum_view = try ownEnumView(binder.alloc, &views, descriptor.enum_view);
    const output_type = binder.instructions.items[root].type;
    const instructions = try binder.instructions.toOwnedSlice(binder.alloc);
    const parameter_descriptors = try binder.alloc.dupe(Type, binder.parameters[0..binder.parameter_count]);
    const parameter_types = try binder.alloc.alloc(?ast.ColumnType, parameter_descriptors.len);
    for (parameter_types, parameter_descriptors) |*kind, descriptor| kind.* = descriptor.kind;
    const required_columns = try binder.dependencies.toOwnedSlice(binder.alloc);
    const external_effects = binder.uses_sequences or binder.uses_advisory or binder.uses_nested_effects or for (instructions) |instruction| {
        if (instruction.operation == .call and instruction.operation.call.function.decisionDescriptor() != null) break true;
    } else false;
    var program: Program = .{
        .bound_external_effects = external_effects,
        .domain_registry = domain_registry,
        .arena = arena,
        .instructions = instructions,
        .uses_sequences = binder.uses_sequences,
        .uses_advisory = binder.uses_advisory,
        .uses_nested_effects = binder.uses_nested_effects,
        .uses_nested_ordered_effects = binder.uses_nested_ordered_effects,
        .sequence_references = binder.sequence_references,
        .root = root,
        .output_type = output_type,
        .parameter_types = parameter_types,
        .parameter_descriptors = parameter_descriptors,
        .required_columns = required_columns,
        .settings = settings,
        .translations = binder.translations,
    };
    errdefer program.releaseConstants();
    try program.prepareConstantArrays(binder.alloc, limits);
    try program.prepareConcatNodes(binder.alloc);
    if (required_columns.len != 0) program.decimal_plan = try @import("decimal_program.zig").compile(binder.alloc, instructions, root);
    if (limits.invocation) |invocation| try invocation.register(&program);
    program.arena = arena;
    return program;
}

fn numeric(kind: ?ast.ColumnType) bool {
    return kind == .integer or kind == .number;
}

// PostgreSQL resolves array comparison operators on the declared element
// identity; unlike CASE/COALESCE, operator lookup does not promote the arrays.
fn arrayOperator(left: Type, right: Type) !void {
    if (left.kind == .array and right.kind == .array and left.element_type != right.element_type) return error.SqlUndefinedOperator;
}

test "SQL logical JSON parameters and identity casts never parse string payloads again" {
    const a = std.testing.allocator;
    for ([_][]const u8{ "$1", "CAST($1 AS json)", "CAST($1 AS jsonb)" }) |sql| {
        var compiled = try @import("compiler.zig").compileScalar(a, sql, .{});
        defer compiled.deinit();
        var program = try bind(a, compiled.expression, &.{}, &.{.json}, .{});
        defer program.deinit();
        var none = std.heap.FixedBufferAllocator.init(&.{});
        for ([_][]const u8{ "pro", "null", "true", "12", "[1,2]", "{\"x\":1}", "\"quoted\"" }) |text_value| {
            const result = try program.evaluate(none.allocator(), &.{}, &.{.{ .string = text_value }}, .{});
            try std.testing.expect(!result.sql_null);
            try std.testing.expectEqualStrings(text_value, result.value.string);
        }
        try std.testing.expect((try program.evaluate(none.allocator(), &.{}, &.{.null}, .{})).sql_null);
    }
    for ([_][]const u8{ "CAST(j AS json)", "CAST(j AS jsonb)" }) |sql| {
        var compiled = try @import("compiler.zig").compileScalar(a, sql, .{});
        defer compiled.deinit();
        var program = try bind(a, compiled.expression, &.{.{ .name = "j", .type = .json }}, &.{}, .{});
        defer program.deinit();
        var none = std.heap.FixedBufferAllocator.init(&.{});
        const string = try program.evaluate(none.allocator(), &.{Datum.json(.{ .string = "null" })}, &.{}, .{});
        try std.testing.expectEqualStrings("null", string.value.string);
        const json_null = try program.evaluate(none.allocator(), &.{Datum.json(.null)}, &.{}, .{});
        try std.testing.expect(!json_null.sql_null and json_null.value == .null);
    }
}

test "SQL document patch binds JSONB operands and preserves function namespace identity" {
    const a = std.testing.allocator;
    var compiled = try @import("compiler.zig").compileScalar(a, "antfly.json_patch('{\"a\":1}', '{\"ops\":[{\"op\":\"set\",\"path\":\"a\",\"value\":2}]}')", .{});
    defer compiled.deinit();
    var program = try bind(a, compiled.expression, &.{}, &.{}, .{});
    defer program.deinit();
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const result = try program.evaluate(arena.allocator(), &.{}, &.{}, .{});
    try std.testing.expect(!result.sql_null);
    try std.testing.expectEqual(std.math.Order.eq, try compare(result.value.object.get("a").?, .{ .integer = 2 }));
    for ([_][]const u8{ "\"antfly.json_patch\"('{}','{}')", "other.json_patch('{}','{}')", "\"Antfly\".json_patch('{}','{}')" }) |sql| {
        var invalid = try @import("compiler.zig").compileScalar(a, sql, .{});
        defer invalid.deinit();
        try std.testing.expectError(error.UnsupportedSqlShape, bind(a, invalid.expression, &.{}, &.{}, .{}));
    }
}

test "SQL JSONB path replacement matches PostgreSQL values NULLs and errors" {
    const fixture = try std.json.parseFromSlice(struct {
        reference: []const u8,
        entries: []const struct { sql: []const u8, value: Json, sql_null: bool = false },
        errors: []const struct { sql: []const u8, code: []const u8 },
    }, std.testing.allocator, @embedFile("fixtures/sql_json_path_update_reference.json"), .{});
    defer fixture.deinit();
    for (fixture.value.entries) |entry| {
        var compiled = try @import("compiler.zig").compileScalar(std.testing.allocator, entry.sql, .{});
        defer compiled.deinit();
        var program = try bind(std.testing.allocator, compiled.expression, &.{}, &.{}, .{});
        defer program.deinit();
        try std.testing.expectEqual(ast.ColumnType.json, program.output_type.kind.?);
        var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
        defer arena.deinit();
        const result = try program.evaluate(arena.allocator(), &.{}, &.{}, .{});
        try std.testing.expectEqual(entry.sql_null, result.sql_null);
        try std.testing.expectEqual(std.math.Order.eq, try compare(result.value, entry.value));
    }
    for (fixture.value.errors) |entry| {
        var compiled = try @import("compiler.zig").compileScalar(std.testing.allocator, entry.sql, .{});
        defer compiled.deinit();
        var program = bind(std.testing.allocator, compiled.expression, &.{}, &.{}, .{}) catch |err| {
            try std.testing.expectEqualStrings(entry.code, @import("errors.zig").describe(err).code);
            continue;
        };
        defer program.deinit();
        var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
        defer arena.deinit();
        if (program.evaluate(arena.allocator(), &.{}, &.{}, .{})) |_| return error.ExpectedJsonPathFailure else |err| {
            try std.testing.expectEqualStrings(entry.code, @import("errors.zig").describe(err).code);
        }
    }
}

test "SQL JSONB concatenation matches PostgreSQL typed scalar contracts" {
    const fixture = try std.json.parseFromSlice(struct {
        reference: []const u8,
        entries: []const struct { sql: []const u8, value: Json, sql_null: bool = false },
    }, std.testing.allocator, @embedFile("fixtures/sql_json_concat_reference.json"), .{});
    defer fixture.deinit();
    try std.testing.expectEqual(@as(usize, 20), fixture.value.entries.len);
    for (fixture.value.entries) |entry| {
        var compiled = try @import("compiler.zig").compileScalar(std.testing.allocator, entry.sql, .{});
        defer compiled.deinit();
        var program = try bind(std.testing.allocator, compiled.expression, &.{}, &.{}, .{});
        defer program.deinit();
        try std.testing.expectEqual(ast.ColumnType.json, program.output_type.kind.?);
        var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
        defer arena.deinit();
        const result = try program.evaluate(arena.allocator(), &.{}, &.{}, .{});
        try std.testing.expectEqual(entry.sql_null, result.sql_null);
        try std.testing.expectEqual(std.math.Order.eq, try compare(result.value, entry.value));
    }
}

test "SQL JSON and typed array containment match PostgreSQL scalar contracts" {
    const fixture = try std.json.parseFromSlice(struct {
        reference: []const u8,
        entries: []const struct { sql: []const u8, value: Json },
    }, std.testing.allocator, @embedFile("fixtures/sql_containment_reference.json"), .{});
    defer fixture.deinit();
    try std.testing.expectEqual(@as(usize, 30), fixture.value.entries.len);
    for (fixture.value.entries) |entry| {
        var compiled = try @import("compiler.zig").compileScalar(std.testing.allocator, entry.sql, .{});
        defer compiled.deinit();
        var program = try bind(std.testing.allocator, compiled.expression, &.{}, &.{}, .{});
        defer program.deinit();
        var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
        defer arena.deinit();
        const result = try program.evaluate(arena.allocator(), &.{}, &.{}, .{});
        try std.testing.expectEqual(entry.value == .null, result.sql_null);
        try std.testing.expectEqual(std.math.Order.eq, try compare(result.value, entry.value));
    }
}

test "SQL JSONB existence sets match PostgreSQL typed array semantics" {
    const a = std.testing.allocator;
    const fixture = try std.json.parseFromSlice(struct {
        reference: []const u8,
        entries: []const struct { sql: []const u8, value: Json },
        type_errors: []const []const u8,
    }, a, @embedFile("fixtures/sql_json_exists_reference.json"), .{});
    defer fixture.deinit();
    try std.testing.expectEqual(@as(usize, 22), fixture.value.entries.len);
    for (fixture.value.entries) |entry| {
        var compiled = try @import("compiler.zig").compileScalar(a, entry.sql, .{});
        defer compiled.deinit();
        var program = try bind(a, compiled.expression, &.{}, &.{}, .{});
        defer program.deinit();
        var arena = std.heap.ArenaAllocator.init(a);
        defer arena.deinit();
        const result = try program.evaluate(arena.allocator(), &.{}, &.{}, .{});
        try std.testing.expectEqual(entry.value == .null, result.sql_null);
        try std.testing.expectEqual(std.math.Order.eq, try compare(result.value, entry.value));
        try std.testing.expectEqual(ast.ColumnType.boolean, program.output_type.kind.?);
    }
    for (fixture.value.type_errors) |sql| {
        var compiled = try @import("compiler.zig").compileScalar(a, sql, .{});
        defer compiled.deinit();
        try std.testing.expectError(error.SqlUndefinedFunction, bind(a, compiled.expression, &.{}, &.{}, .{}));
    }
}

test "SQL JSONB existence sets own prepared keys and bound allocation-free row work" {
    const Faults = struct {
        fn run(a: Allocator) !void {
            var compiled = try @import("compiler.zig").compileScalar(a, "j ?& ARRAY['a','b',NULL]", .{});
            defer compiled.deinit();
            var program = try bind(a, compiled.expression, &.{.{ .name = "j", .type = .json }}, &.{}, .{});
            defer program.deinit();
            try std.testing.expectEqual(@as(usize, 1), program.constant_arrays.count());
            const parsed = try std.json.parseFromSlice(Json, a, "{\"a\":null,\"b\":false}", .{});
            defer parsed.deinit();
            var none = std.heap.FixedBufferAllocator.init(&.{});
            const result = try program.evaluate(none.allocator(), &.{Datum.json(parsed.value)}, &.{}, .{});
            try std.testing.expect(result.value.bool);
            try std.testing.expectError(error.SqlProgramLimitExceeded, program.evaluate(none.allocator(), &.{Datum.json(parsed.value)}, &.{}, .{ .steps = 4 }));
        }
    };
    try @import("antfly_platform").allocator.checkAllAllocationFailures(std.testing.allocator, Faults.run, .{});
    try Faults.run(std.testing.allocator);
}

test "SQL JSONB existence parameters infer text arrays and reuse owned frames" {
    const a = std.testing.allocator;
    var compiled = try @import("compiler.zig").compileScalar(a, "$1 ?& $2", .{});
    defer compiled.deinit();
    var program = try bindTyped(a, compiled.expression, &.{}, &.{}, .{});
    defer program.deinit();
    try std.testing.expectEqual(ast.ColumnType.json, program.parameter_descriptors[0].kind.?);
    try std.testing.expectEqual(ast.ColumnType.array, program.parameter_descriptors[1].kind.?);
    try std.testing.expectEqual(arrays.ElementType.text, program.parameter_descriptors[1].element_type.?);
    const json = try std.json.parseFromSlice(Json, a, "{\"a\":null,\"b\":false}", .{});
    defer json.deinit();
    const Frame = @import("parameter_frame.zig").Frame;
    const input = try a.dupe(u8, "[-1:0][2:3]={{a,b},{a,NULL}}");
    defer a.free(input);
    var frame = try Frame.prepare(a, program.parameter_descriptors, &.{ .{ .datum = Datum.json(json.value) }, .{ .text = input } }, .{});
    defer frame.deinit();
    @memset(input, 0);
    const prepared = try program.bindParameters(&frame);
    var none = std.heap.FixedBufferAllocator.init(&.{});
    const start = std.Io.Clock.now(.awake, std.testing.io).nanoseconds;
    for (0..10000) |_| {
        const result = try prepared.evaluate(none.allocator(), &.{}, .{});
        try std.testing.expect(!result.sql_null);
        try std.testing.expect(result.value.bool);
    }
    std.debug.print("SQL JSONB existence parameters: rows=10000 decode_count=1 scratch_bytes=0 elapsed_ns={}\n", .{std.Io.Clock.now(.awake, std.testing.io).nanoseconds - start});
    var null_frame = try Frame.prepare(a, program.parameter_descriptors, &.{ .sql_null, .{ .text = "{}" } }, .{});
    defer null_frame.deinit();
    try std.testing.expect((try (try program.bindParameters(&null_frame)).evaluate(none.allocator(), &.{}, .{})).sql_null);
}

test "SQL typed containment prepares immutable indexes and releases allocation failures" {
    const Faults = struct {
        fn run(a: Allocator) !void {
            var compiled = try @import("compiler.zig").compileScalar(a, "string_to_array($1,$2,$3) @> ARRAY['read']", .{});
            defer compiled.deinit();
            var program = try bind(a, compiled.expression, &.{}, &.{}, .{});
            defer program.deinit();
            var arena = std.heap.ArenaAllocator.init(a);
            defer arena.deinit();
            const value = try program.evaluate(arena.allocator(), &.{}, &.{ .{ .string = "read,NULL,write" }, .{ .string = "," }, .{ .string = "NULL" } }, .{});
            try std.testing.expectEqual(true, value.value.bool);
            try std.testing.expectError(error.SqlProgramLimitExceeded, program.evaluate(arena.allocator(), &.{}, &.{ .{ .string = "read,NULL,write" }, .{ .string = "," }, .{ .string = "NULL" } }, .{ .steps = 5 }));
        }
    };
    try @import("antfly_platform").allocator.checkAllAllocationFailures(std.testing.allocator, Faults.run, .{});
    var compiled = try @import("compiler.zig").compileScalar(std.testing.allocator, "string_to_array('read write',' ') @> ARRAY['read']", .{});
    defer compiled.deinit();
    var program = try bind(std.testing.allocator, compiled.expression, &.{}, &.{}, .{});
    defer program.deinit();
    try std.testing.expectEqual(@as(usize, 1), program.constant_memberships.count());
    var denied = std.testing.FailingAllocator.init(std.testing.allocator, .{ .fail_index = 0 });
    const start = std.Io.Clock.now(.awake, std.testing.io).nanoseconds;
    for (0..10000) |_| {
        const value = try program.evaluate(denied.allocator(), &.{}, &.{}, .{});
        try std.testing.expect(value.value.bool);
    }
    std.debug.print("SQL prepared containment: rows=10000 elapsed_ns={} row_allocations=0\n", .{std.Io.Clock.now(.awake, std.testing.io).nanoseconds - start});
}

test "SQL predicate modifiers match PostgreSQL values and boolean typing" {
    const alloc = std.testing.allocator;
    const fixture = try std.json.parseFromSlice(struct {
        entries: []const struct { expression: []const u8, expected: Json },
        type_errors: []const []const u8,
    }, alloc, @embedFile("fixtures/sql_predicate_reference.json"), .{});
    defer fixture.deinit();
    try std.testing.expectEqual(@as(usize, 28), fixture.value.entries.len);
    var none = std.heap.FixedBufferAllocator.init(&.{});
    for (fixture.value.entries) |entry| {
        var compiled = try @import("compiler.zig").compileScalar(alloc, entry.expression, .{});
        defer compiled.deinit();
        var program = try bind(alloc, compiled.expression, &.{}, &.{}, .{});
        defer program.deinit();
        const result = try program.evaluate(none.allocator(), &.{}, &.{}, .{});
        try std.testing.expectEqual(entry.expected == .null, result.sql_null);
        try std.testing.expectEqual(std.math.Order.eq, try compare(result.value, entry.expected));
        try std.testing.expectEqual(ast.ColumnType.boolean, program.output_type.kind.?);
    }
    for (fixture.value.type_errors) |expression| {
        var compiled = try @import("compiler.zig").compileScalar(alloc, expression, .{});
        defer compiled.deinit();
        try std.testing.expectError(error.SqlTypeMismatch, bind(alloc, compiled.expression, &.{}, &.{}, .{}));
    }
}

test "SQL predicate modifiers use bounded zero-allocation parameter evaluation and typed vectors" {
    const alloc = std.testing.allocator;
    var expression = try @import("compiler.zig").compileScalar(alloc, "n BETWEEN SYMMETRIC $1 AND $2", .{});
    defer expression.deinit();
    var program = try bind(alloc, expression.expression, &.{.{ .name = "n", .type = .integer }}, &.{ .integer, .integer }, .{});
    defer program.deinit();
    var none = std.heap.FixedBufferAllocator.init(&.{});
    const parameters: []const Json = &.{ .{ .integer = 9 }, .{ .integer = 2 } };
    const start = std.Io.Clock.now(.awake, std.testing.io).nanoseconds;
    var matched: usize = 0;
    for (0..10000) |i| {
        const result = try program.evaluate(none.allocator(), &.{Datum.json(.{ .integer = @intCast(i % 10) })}, parameters, .{});
        matched += @intFromBool(result.value.bool);
    }
    try std.testing.expectEqual(@as(usize, 8000), matched);
    std.debug.print("SQL symmetric BETWEEN: rows=10000 scratch_bytes=0 elapsed_ns={}\n", .{std.Io.Clock.now(.awake, std.testing.io).nanoseconds - start});
    try std.testing.expectError(error.SqlProgramLimitExceeded, program.evaluate(none.allocator(), &.{Datum.json(.{ .integer = 7 })}, parameters, .{ .steps = 1 }));
    for ([_][]const u8{ "b IS UNKNOWN", "b IS NOT UNKNOWN" }, 0..) |sql, mode| {
        var compiled = try @import("compiler.zig").compileScalar(alloc, sql, .{});
        defer compiled.deinit();
        var boolean = try bind(alloc, compiled.expression, &.{.{ .name = "b", .type = .boolean }}, &.{}, .{});
        defer boolean.deinit();
        try std.testing.expectEqual(if (mode == 0) ast.Scalar.Unary.is_null else .is_not_null, boolean.instructions[boolean.root].operation.unary.op);
        const rows: []const []const Datum = &.{ &.{.{}}, &.{Datum.json(.{ .bool = true })}, &.{Datum.json(.{ .bool = false })} };
        const vector = (try @import("vector_eval.zig").evaluate(alloc, &boolean, rows, &.{})).?;
        defer alloc.free(vector);
        for (rows, vector, 0..) |row, actual, i| {
            const scalar_value = try boolean.evaluate(none.allocator(), row, &.{}, .{});
            try std.testing.expect(!actual.sql_null);
            try std.testing.expectEqual((i == 0) == (mode == 0), actual.value.bool);
            try std.testing.expectEqual(scalar_value.value.bool, actual.value.bool);
        }
    }
}

test "SQL NUMERIC modifiers match PostgreSQL rounding overflow arrays and lazy execution" {
    const a = std.testing.allocator;
    const Entry = struct { sql: []const u8, expected: ?[]const u8 = null, @"error": ?[]const u8 = null, oid: ?u32 = null, typmod: ?i32 = null, prepared_typmod: ?i32 = null };
    const fixture = try std.json.parseFromSlice(struct { reference: []const u8, entries: []const Entry, queries: Json = .null }, a, @embedFile("fixtures/sql_numeric_typmod_reference.json"), .{});
    defer fixture.deinit();
    for (fixture.value.entries) |entry| {
        errdefer std.debug.print("NUMERIC modifier fixture: {s}\n", .{entry.sql});
        var compiled = @import("compiler.zig").compileScalar(a, entry.sql, .{}) catch |err| {
            try std.testing.expectEqualStrings(entry.@"error" orelse return err, @import("errors.zig").describe(err).code);
            continue;
        };
        defer compiled.deinit();
        var program = bind(a, compiled.expression, &.{}, &.{}, .{}) catch |err| {
            try std.testing.expectEqualStrings(entry.@"error" orelse return err, @import("errors.zig").describe(err).code);
            continue;
        };
        defer program.deinit();
        var arena = std.heap.ArenaAllocator.init(a);
        defer arena.deinit();
        const result = program.evaluate(arena.allocator(), &.{}, &.{}, .{}) catch |err| {
            try std.testing.expectEqualStrings(entry.@"error" orelse return err, @import("errors.zig").describe(err).code);
            continue;
        };
        try std.testing.expect(entry.@"error" == null);
        try std.testing.expectEqual(arrays.ElementType.numeric, program.output_type.element_type.?);
        try std.testing.expectEqual(entry.prepared_typmod.?, if (program.output_type.numeric_modifier) |m| try m.postgres() else @as(i32, -1));
        try std.testing.expectEqual(@as(u32, if (program.output_type.kind == .array) 1231 else 1700), entry.oid.?);
        if (compiled.expression.* == .cast) {
            const modifier = program.output_type.numeric_modifier;
            try std.testing.expectEqual(entry.typmod.?, if (modifier) |m| try m.postgres() else @as(i32, -1));
        }
        try std.testing.expectEqual(entry.expected == null, result.sql_null);
        if (entry.expected) |expected| {
            if (result.array) |array| {
                var buffer: [16384]u8 = undefined;
                var writer = std.Io.Writer.fixed(&buffer);
                try @import("array/text.zig").encode(a, array.*, &writer, .{});
                try std.testing.expectEqualStrings(expected, writer.buffered());
            } else {
                var context: @import("numeric/value.zig").Context = .{ .alloc = arena.allocator() };
                try std.testing.expectEqualStrings(expected, try @import("numeric/value.zig").format(&context, result.numeric.?.*));
            }
        }
    }
}

test "SQL NUMERIC modifier dynamic arrays retain bounds and unwind allocation faults" {
    const Faults = struct {
        fn run(a: Allocator, errors: bool) !void {
            var compiled = try @import("compiler.zig").compileScalar(a, "CAST($1 AS numeric(4,2)[])", .{});
            defer compiled.deinit();
            var program = try bind(a, compiled.expression, &.{}, &.{.string}, .{});
            defer program.deinit();
            var arena = std.heap.ArenaAllocator.init(a);
            defer arena.deinit();
            const result = try program.evaluate(arena.allocator(), &.{}, &.{.{ .string = "[-2:0]={12.345,NULL,-12.345}" }}, .{});
            var buffer: [16384]u8 = undefined;
            var writer = std.Io.Writer.fixed(&buffer);
            try @import("array/text.zig").encode(a, result.array.?.*, &writer, .{});
            try std.testing.expectEqualStrings("[-2:0]={12.35,NULL,-12.35}", writer.buffered());
            if (!errors) return;
            try std.testing.expectError(error.SqlNumericOutOfRange, program.evaluate(arena.allocator(), &.{}, &.{.{ .string = "{99.995}" }}, .{}));
            try std.testing.expectError(error.SqlProgramLimitExceeded, program.evaluate(arena.allocator(), &.{}, &.{.{ .string = "{12.345}" }}, .{ .steps = 1 }));
            try std.testing.expectError(error.SqlProgramLimitExceeded, program.evaluate(arena.allocator(), &.{}, &.{.{ .string = "{12.345}" }}, .{ .output_bytes = 0 }));
        }
    };
    try @import("antfly_platform").allocator.checkAllAllocationFailures(std.testing.allocator, Faults.run, .{false});
    try Faults.run(std.testing.allocator, true);
}

test "SQL NUMERIC modifier array work polls cancellation even for null cells" {
    const a = std.testing.allocator;
    var compiled = try @import("compiler.zig").compileScalar(a, "CAST(items AS numeric(4,2)[])", .{});
    defer compiled.deinit();
    var program = try bind(a, compiled.expression, &.{.{ .name = "items", .type = .array, .element_type = .numeric }}, &.{}, .{});
    defer program.deinit();
    const elements: [1024]arrays.Element = @splat(.{});
    var input = try arrays.Value.init(.numeric, &.{.{ .length = elements.len, .lower = -5 }}, &elements, .{});
    const Control = struct {
        calls: usize = 0,
        fn check(raw: ?*anyopaque) !void {
            const self: *@This() = @ptrCast(@alignCast(raw.?));
            self.calls += 1;
            if (self.calls == 2) return error.QueryCanceled;
        }
    };
    var control: Control = .{};
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const cells = [_]Datum{Datum.typedArray(&input)};
    try std.testing.expectError(error.QueryCanceled, program.evaluate(arena.allocator(), &cells, &.{}, .{ .checkpoint = Control.check, .checkpoint_context = &control }));
    try std.testing.expectEqual(@as(usize, 2), control.calls);
    try std.testing.expectError(error.SqlProgramLimitExceeded, program.evaluate(arena.allocator(), &cells, &.{}, .{ .steps = 100 }));
}

test "SQL NUMERIC modifier constants reuse exact results without row allocations" {
    for ([_][]const u8{ "12.345::numeric(4,2)", "ARRAY[12.345,NULL,-12.345]::numeric(4,2)[]" }) |sql| {
        var compiled = try @import("compiler.zig").compileScalar(std.testing.allocator, sql, .{});
        defer compiled.deinit();
        var program = try bind(std.testing.allocator, compiled.expression, &.{}, &.{}, .{});
        defer program.deinit();
        var buffer: [0]u8 = .{};
        var fixed = std.heap.FixedBufferAllocator.init(&buffer);
        const first = try program.evaluate(fixed.allocator(), &.{}, &.{}, .{});
        for (0..10000) |_| {
            const next = try program.evaluate(fixed.allocator(), &.{}, &.{}, .{});
            try std.testing.expectEqual(first.numeric, next.numeric);
            try std.testing.expectEqual(first.array, next.array);
        }
    }
}

test "SQL array text casts use the bounded typed array formatter" {
    const Check = struct {
        fn run(a: std.mem.Allocator) !void {
            var compiled = try @import("compiler.zig").compileScalar(a, "CAST(ARRAY['one',NULL,'two'] AS text)", .{});
            defer compiled.deinit();
            var program = try bind(a, compiled.expression, &.{}, &.{}, .{});
            defer program.deinit();
            var arena = std.heap.ArenaAllocator.init(a);
            defer arena.deinit();
            const value = try program.evaluate(arena.allocator(), &.{}, &.{}, .{});
            try std.testing.expectEqualStrings("{one,NULL,two}", value.value.string);
        }
    };
    try Check.run(std.testing.allocator);
    try @import("antfly_platform").allocator.checkAllAllocationFailures(std.testing.allocator, Check.run, .{});
}

test "SQL bound array expressions match PostgreSQL scalar contracts" {
    const Entry = struct { sql: []const u8, value: Json };
    const fixture = try std.json.parseFromSlice(struct { reference: []const u8, entries: []const Entry }, std.testing.allocator, @embedFile("fixtures/sql_array_expression_reference.json"), .{});
    defer fixture.deinit();
    try std.testing.expectEqual(@as(usize, 164), fixture.value.entries.len);
    for (fixture.value.entries) |entry| {
        var compiled = try @import("compiler.zig").compileScalar(std.testing.allocator, entry.sql, .{});
        defer compiled.deinit();
        var program = try bind(std.testing.allocator, compiled.expression, &.{}, &.{}, .{});
        defer program.deinit();
        var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
        defer arena.deinit();
        const result = try program.evaluate(arena.allocator(), &.{}, &.{}, .{});
        try std.testing.expectEqual(entry.value == .null, result.sql_null);
        try std.testing.expect(result.array == null);
        try std.testing.expectEqual(std.math.Order.eq, try compare(result.value, entry.value));
    }
}

test "SQL multidimensional constructors flatten typed cells and bound dynamic work" {
    const Faults = struct {
        fn run(a: Allocator) !void {
            var compiled = try @import("compiler.zig").compileScalar(a, "ARRAY[[$1,2],[$2,NULL]]::bigint[]", .{});
            defer compiled.deinit();
            var program = try bind(a, compiled.expression, &.{}, &.{ .integer, .integer }, .{});
            defer program.deinit();
            var arena = std.heap.ArenaAllocator.init(a);
            defer arena.deinit();
            const result = try program.evaluate(arena.allocator(), &.{}, &.{ .{ .integer = 9007199254740993 }, .{ .integer = -9223372036854775807 } }, .{});
            const array = result.array.?;
            try std.testing.expectEqual(arrays.ElementType.int64, array.element_type);
            try std.testing.expectEqual(@as(usize, 2), array.dimensions.len);
            try std.testing.expectEqual(@as(usize, 4), array.cardinality());
            try std.testing.expectEqual(@as(i64, 9007199254740993), array.flatCell(0).value.integer);
            try std.testing.expectEqual(@as(i64, -9223372036854775807), array.flatCell(2).value.integer);
            try std.testing.expect(array.flatCell(3).sql_null);
        }
    };
    try @import("antfly_platform").allocator.checkAllAllocationFailures(std.testing.allocator, Faults.run, .{});
    var constant = try @import("compiler.zig").compileScalar(std.testing.allocator, "needle = ANY(ARRAY[[1,2],[3,4]])", .{});
    defer constant.deinit();
    var dynamic = try @import("compiler.zig").compileScalar(std.testing.allocator, "needle = ANY(ARRAY[[$1,2],[$2,4]])", .{});
    defer dynamic.deinit();
    const columns = &.{Column{ .name = "needle", .type = .integer }};
    var cached = try bind(std.testing.allocator, constant.expression, columns, &.{}, .{});
    defer cached.deinit();
    var uncached = try bind(std.testing.allocator, dynamic.expression, columns, &.{ .integer, .integer }, .{});
    defer uncached.deinit();
    var none = std.heap.FixedBufferAllocator.init(&.{});
    var buffer: [4096]u8 = undefined;
    var scratch = std.heap.FixedBufferAllocator.init(&buffer);
    var elapsed: [2]i128 = undefined;
    var counts: [2]usize = .{ 0, 0 };
    var bytes: usize = 0;
    const parameters: []const Json = &.{ .{ .integer = 1 }, .{ .integer = 3 } };
    for ([_]*const Program{ &cached, &uncached }, 0..) |program, mode| {
        const start = std.Io.Clock.now(.awake, std.testing.io).nanoseconds;
        for (0..10000) |row| {
            scratch.reset();
            const result = try program.evaluate(if (mode == 0) none.allocator() else scratch.allocator(), &.{Datum.json(.{ .integer = if (row % 2 == 0) 1 else 9 })}, parameters, .{});
            counts[mode] += @intFromBool(result.value.bool);
            bytes = @max(bytes, scratch.end_index);
        }
        elapsed[mode] = std.Io.Clock.now(.awake, std.testing.io).nanoseconds - start;
    }
    try std.testing.expectEqual(@as(usize, 5000), counts[0]);
    try std.testing.expectEqual(counts[0], counts[1]);
    scratch.reset();
    try std.testing.expectError(error.SqlProgramLimitExceeded, uncached.evaluate(scratch.allocator(), &.{Datum.json(.{ .integer = 1 })}, parameters, .{ .output_bytes = 1 }));
    scratch.reset();
    try std.testing.expectError(error.SqlProgramLimitExceeded, uncached.evaluate(scratch.allocator(), &.{Datum.json(.{ .integer = 1 })}, parameters, .{ .steps = 12 }));
    std.debug.print("SQL multidimensional constructors: rows=10000 prepared_ns={} dynamic_ns={} prepared_scratch_bytes=0 dynamic_scratch_bytes={}\n", .{ elapsed[0], elapsed[1], bytes });
}

test "SQL multidimensional column constructors preserve bounds and admit heap scratch" {
    const Faults = struct {
        fn run(a: Allocator) !void {
            var compiled = try @import("compiler.zig").compileScalar(a, "ARRAY[v,v,v,v,v,v,v,v,v,v,v,v,v,v,v,v,v]", .{});
            defer compiled.deinit();
            var program = try bind(a, compiled.expression, &.{.{ .name = "v", .type = .array, .element_type = .text }}, &.{}, .{});
            defer program.deinit();
            const input = try arrays.Value.init(.text, &.{.{ .lower = -1, .length = 1 }}, &.{arrays.Element.json(.{ .string = "é" })}, .{});
            var arena = std.heap.ArenaAllocator.init(a);
            defer arena.deinit();
            const result = (try program.evaluate(arena.allocator(), &.{Datum.typedArray(&input)}, &.{}, .{})).array.?;
            try std.testing.expectEqual(@as(usize, 17), result.cardinality());
            try std.testing.expectEqual(@as(i32, -1), result.dimensions[1].lower);
            try std.testing.expectEqualStrings("é", result.flatCell(16).value.string);
        }
    };
    try @import("antfly_platform").allocator.checkAllAllocationFailures(std.testing.allocator, Faults.run, .{});
    var compiled = try @import("compiler.zig").compileScalar(std.testing.allocator, "ARRAY[a,b]", .{});
    defer compiled.deinit();
    var program = try bind(std.testing.allocator, compiled.expression, &.{ .{ .name = "a", .type = .array, .element_type = .int32 }, .{ .name = "b", .type = .array, .element_type = .int32 } }, &.{}, .{});
    defer program.deinit();
    const cells = &.{arrays.Element.json(.{ .integer = 1 })};
    const lower_zero = try arrays.Value.init(.int32, &.{.{ .lower = 0, .length = 1 }}, cells, .{});
    const lower_one = try arrays.Value.init(.int32, &.{.{ .lower = 1, .length = 1 }}, cells, .{});
    const six = try arrays.Value.init(.int32, &.{ .{ .length = 1 }, .{ .length = 1 }, .{ .length = 1 }, .{ .length = 1 }, .{ .length = 1 }, .{ .length = 1 } }, cells, .{});
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    try std.testing.expectError(error.SqlArraySubscriptError, program.evaluate(arena.allocator(), &.{ Datum.typedArray(&lower_zero), Datum.typedArray(&lower_one) }, &.{}, .{}));
    try std.testing.expectError(error.SqlArraySubscriptError, program.evaluate(arena.allocator(), &.{ Datum{}, Datum.typedArray(&lower_one) }, &.{}, .{}));
    try std.testing.expectError(error.SqlProgramLimitExceeded, program.evaluate(arena.allocator(), &.{ Datum.typedArray(&six), Datum.typedArray(&six) }, &.{}, .{}));
}

test "SQL constant preparation preserves PostgreSQL input validation and lazy runtime errors" {
    const a = std.testing.allocator;
    const Entry = struct { sql: []const u8, expected: ?[]const u8 = null, @"error": ?[]const u8 = null };
    var fixture = try std.json.parseFromSlice(struct { reference: []const u8, entries: []const Entry }, a, @embedFile("fixtures/sql_constant_preparation_reference.json"), .{});
    defer fixture.deinit();
    const Check = struct {
        fn run(alloc: Allocator, sql: []const u8, limits: BindLimits) ![]u8 {
            var compiled = try @import("compiler.zig").compileScalar(alloc, sql, .{});
            defer compiled.deinit();
            var program = try bind(alloc, compiled.expression, &.{}, &.{}, limits);
            defer program.deinit();
            var region = std.heap.ArenaAllocator.init(alloc);
            defer region.deinit();
            const r = region.allocator();
            const value = try program.evaluate(r, &.{}, &.{}, .{});
            if (value.numeric) |number| {
                var context: @import("numeric/value.zig").Context = .{ .alloc = r };
                return alloc.dupe(u8, try @import("numeric/value.zig").format(&context, number.*));
            }
            var writer: std.Io.Writer.Allocating = .init(r);
            try @import("array/text.zig").encode(r, value.array.?.*, &writer.writer, .{});
            return alloc.dupe(u8, writer.written());
        }
    };
    for (fixture.value.entries) |entry| for ([_]BindLimits{ .{}, .{ .constant_bytes = 0, .constant_steps = 0 } }) |limits| {
        errdefer std.debug.print("Constant preparation fixture: {s}\n", .{entry.sql});
        const actual = Check.run(a, entry.sql, limits) catch |err| {
            try std.testing.expectEqualStrings(entry.@"error" orelse return err, @import("errors.zig").describe(err).code);
            continue;
        };
        defer a.free(actual);
        try std.testing.expectEqualStrings(entry.expected orelse return error.ExpectedPostgresRejection, actual);
    };
}

test "SQL constant preparation owns adopted regions and unwinds every allocation fault" {
    const Faults = struct {
        fn run(alloc: Allocator) !void {
            var compiled = try @import("compiler.zig").compileScalar(alloc, "CASE WHEN flag THEN CAST(ARRAY[32768] AS smallint[]) ELSE ARRAY[1::smallint,2,NULL] END", .{});
            defer compiled.deinit();
            var program = try bind(alloc, compiled.expression, &.{.{ .name = "flag", .type = .boolean }}, &.{}, .{});
            defer program.deinit();
            const good = try program.evaluate(std.testing.failing_allocator, &.{Datum.json(.{ .bool = false })}, &.{}, .{});
            try std.testing.expectEqual(@as(i64, 1), good.array.?.flatCell(0).value.integer);
            try std.testing.expect(good.array.?.flatCell(2).sql_null);
            try std.testing.expect(program.constant_pool.?.memory.footprint() <= 8 * 1024 * 1024);
        }
    };
    try @import("antfly_platform").allocator.checkAllAllocationFailures(std.testing.allocator, Faults.run, .{});
}

test "SQL binding releases constant input storage on request cancellation" {
    const digits: [4096]u8 = @splat('7');
    var parsed = try @import("compiler.zig").compileScalar(std.testing.allocator, "'" ++ digits ++ "'::numeric", .{});
    defer parsed.deinit();
    const Cancel = struct {
        fn check(_: ?*anyopaque) anyerror!void {
            return error.QueryCanceled;
        }
    };
    try std.testing.expectError(error.QueryCanceled, bind(std.testing.allocator, parsed.expression, &.{}, &.{}, .{ .checkpoint = Cancel.check }));
}

test "SQL constant cache exhaustion stops speculative allocation without hiding backing faults" {
    const Run = struct {
        fn run(a: Allocator) !void {
            var parsed = try @import("compiler.zig").compileScalar(a, "ARRAY[ARRAY[1,2,3,4,5,6,7,8],ARRAY[1]]", .{});
            defer parsed.deinit();
            // The first candidate cannot fit, while a later smaller candidate
            // could. Do not retry with a sticky exhaustion flag that could
            // misclassify a subsequent genuine backing OOM as another quota.
            var program = try bind(a, parsed.expression, &.{}, &.{}, .{ .constant_bytes = 1024 });
            defer program.deinit();
            try std.testing.expect(program.constant_pool.?.memory.isExhausted());
            try std.testing.expectEqual(@as(usize, 0), program.constant_arrays.count());
        }
    };
    try @import("antfly_platform").allocator.checkAllAllocationFailures(std.testing.allocator, Run.run, .{});
}

test "SQL constant cache admission is bounded and does not change execution demand" {
    const a = std.testing.allocator;
    var compiled = try @import("compiler.zig").compileScalar(a, "ARRAY[1,2,3]", .{});
    defer compiled.deinit();
    var program = try bind(a, compiled.expression, &.{}, &.{}, .{ .constant_bytes = 1, .constant_steps = 1 });
    defer program.deinit();
    try std.testing.expectEqual(@as(u32, 0), program.constant_arrays.count());
    var region = std.heap.ArenaAllocator.init(a);
    defer region.deinit();
    const result = try program.evaluate(region.allocator(), &.{}, &.{}, .{});
    try std.testing.expectEqual(@as(usize, 3), result.array.?.cardinality());
    try std.testing.expectError(error.SqlProgramLimitExceeded, program.evaluate(region.allocator(), &.{}, &.{}, .{ .steps = 0 }));
    var input = try @import("compiler.zig").compileScalar(a, "'{1,2,NULL}'::integer[]", .{});
    defer input.deinit();
    try std.testing.expectError(error.SqlProgramLimitExceeded, bind(a, input.expression, &.{}, &.{}, .{ .input_steps = 0 }));
    var mandatory = try bind(a, input.expression, &.{}, &.{}, .{ .constant_bytes = 0, .constant_steps = 0 });
    defer mandatory.deinit();
    try std.testing.expect(mandatory.constant_inputs.count() != 0);
    const borrowed = try mandatory.evaluate(std.testing.failing_allocator, &.{}, &.{}, .{});
    try std.testing.expectEqual(@as(usize, 3), borrowed.array.?.cardinality());
    try std.testing.expectError(error.SqlProgramLimitExceeded, mandatory.evaluate(std.testing.failing_allocator, &.{}, &.{}, .{ .output_bytes = 0 }));
}

test "SQL constant input and modifier caches retain zero-allocation repeated execution" {
    const a = std.testing.allocator;
    var compiled = try @import("compiler.zig").compileScalar(a, "'[-2:0]={12.345,NULL,-12.345}'::numeric(4,2)[]", .{});
    defer compiled.deinit();
    var program = try bind(a, compiled.expression, &.{}, &.{}, .{});
    defer program.deinit();
    const before = program.constant_pool.?.memory.footprint();
    const start = std.Io.Clock.now(.awake, std.testing.io).nanoseconds;
    const first = try program.evaluate(std.testing.failing_allocator, &.{}, &.{}, .{});
    for (0..10000) |_| {
        const next = try program.evaluate(std.testing.failing_allocator, &.{}, &.{}, .{});
        try std.testing.expectEqual(first.array, next.array);
    }
    try std.testing.expectEqual(@as(i32, -2), first.array.?.dimensions[0].lower);
    try std.testing.expectEqual(before, program.constant_pool.?.memory.footprint());
    std.debug.print("SQL immutable constant regions: rows=10000 scratch_bytes=0 retained_bytes={} elapsed_ns={}\n", .{ before, std.Io.Clock.now(.awake, std.testing.io).nanoseconds - start });
}

test "SQL array casts match PostgreSQL rejection diagnostics" {
    const Entry = struct { sql: []const u8, code: []const u8 };
    const fixture = try std.json.parseFromSlice(struct { reference: []const u8, entries: []const Entry }, std.testing.allocator, @embedFile("fixtures/sql_array_cast_errors.json"), .{});
    defer fixture.deinit();
    try std.testing.expectEqual(@as(usize, 45), fixture.value.entries.len);
    const Check = struct {
        fn evaluate(sql: []const u8) !void {
            var compiled = try @import("compiler.zig").compileScalar(std.testing.allocator, sql, .{});
            defer compiled.deinit();
            var program = try bind(std.testing.allocator, compiled.expression, &.{}, &.{}, .{});
            defer program.deinit();
            var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
            defer arena.deinit();
            _ = try program.evaluate(arena.allocator(), &.{}, &.{}, .{});
        }
    };
    for (fixture.value.entries) |entry| {
        Check.evaluate(entry.sql) catch |err| {
            try std.testing.expectEqualStrings(entry.code, @import("errors.zig").describe(err).code);
            continue;
        };
        return error.ExpectedPostgresRejection;
    }
}

test "SQL array binding retains element identity NULL provenance and bounded allocation" {
    const Faults = struct {
        fn run(a: Allocator) !void {
            var compiled = try @import("compiler.zig").compileScalar(a, "2 = ANY (ARRAY[$1, 2, NULL])", .{});
            defer compiled.deinit();
            var program = try bind(a, compiled.expression, &.{}, &.{}, .{});
            defer program.deinit();
            try std.testing.expectEqual(ast.ColumnType.integer, program.parameter_types[0].?);
            var arena = std.heap.ArenaAllocator.init(a);
            defer arena.deinit();
            const result = try program.evaluate(arena.allocator(), &.{}, &.{.{ .integer = 1 }}, .{});
            try std.testing.expect(result.value.bool);
        }
        fn constant(backing: Allocator) !void {
            // Arena resize is an optional optimization: make allocation-fault
            // enumeration deterministic by exercising its allocate/copy path.
            var vtable = backing.vtable.*;
            vtable.resize = Allocator.noResize;
            vtable.remap = Allocator.noRemap;
            const a: Allocator = .{ .ptr = backing.ptr, .vtable = &vtable };
            var compiled = try @import("compiler.zig").compileScalar(a, "2 = ANY (ARRAY[1, 2, NULL]::smallint[]::bigint[])", .{});
            defer compiled.deinit();
            var program = try bind(a, compiled.expression, &.{}, &.{}, .{});
            defer program.deinit();
            var no_memory = std.heap.FixedBufferAllocator.init(&.{});
            try std.testing.expect((try program.evaluate(no_memory.allocator(), &.{}, &.{}, .{})).value.bool);
        }
    };
    try @import("antfly_platform").allocator.checkAllAllocationFailures(std.testing.allocator, Faults.run, .{});
    try @import("antfly_platform").allocator.checkAllAllocationFailures(std.testing.allocator, Faults.constant, .{});
    var compiled = try @import("compiler.zig").compileScalar(std.testing.allocator, "ARRAY[1, NULL]", .{});
    defer compiled.deinit();
    var program = try bind(std.testing.allocator, compiled.expression, &.{}, &.{}, .{});
    defer program.deinit();
    try std.testing.expectEqual(ast.ColumnType.array, program.output_type.kind.?);
    try std.testing.expectEqual(arrays.ElementType.int32, program.output_type.element_type.?);
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    try std.testing.expectError(error.SqlProgramLimitExceeded, program.evaluate(arena.allocator(), &.{}, &.{}, .{ .output_bytes = 1 }));
    const value = try program.evaluate(arena.allocator(), &.{}, &.{}, .{});
    try std.testing.expect(!value.sql_null);
    try std.testing.expect(value.array.?.flatCell(1).sql_null);
    const narrow = try arrays.Value.init(.int32, &.{.{ .length = 1 }}, &.{arrays.Element.json(.{ .integer = 1 })}, .{});
    var work: arrays.Budget = .{};
    try std.testing.expectEqual(@as(?bool, false), try narrow.quantified(arrays.Element.json(.{ .integer = 9223372036854775807 }), .eq, .any, &work));
    for ([_][]const u8{ "ARRAY[1] + ARRAY[2]", "lower(ARRAY[1])", "ARRAY[1] = ARRAY['1']", "jsonb_typeof(ARRAY[1])" }) |sql| {
        var invalid = try @import("compiler.zig").compileScalar(std.testing.allocator, sql, .{});
        defer invalid.deinit();
        try std.testing.expectError(if (std.mem.eql(u8, sql, "ARRAY[1] = ARRAY['1']")) error.SqlUndefinedOperator else error.SqlTypeMismatch, bind(std.testing.allocator, invalid.expression, &.{}, &.{}, .{}));
    }
    for ([_][]const u8{ "to_jsonb(ARRAY[1])", "jsonb_build_object('x', ARRAY[1])", "concat(ARRAY[1])", "concat_ws(',', ARRAY[1])" }) |sql| {
        var unsupported = try @import("compiler.zig").compileScalar(std.testing.allocator, sql, .{});
        defer unsupported.deinit();
        try std.testing.expectError(error.UnsupportedSqlShape, bind(std.testing.allocator, unsupported.expression, &.{}, &.{}, .{}));
    }
    var strict = try @import("compiler.zig").compileScalar(std.testing.allocator, "array_length(a, 1 / 0)", .{});
    defer strict.deinit();
    var strict_program = try bind(std.testing.allocator, strict.expression, &.{.{ .name = "a", .type = .array, .element_type = .int32 }}, &.{}, .{});
    defer strict_program.deinit();
    try std.testing.expectError(error.SqlDivisionByZero, strict_program.evaluate(arena.allocator(), &.{.{}}, &.{}, .{}));
}

test "SQL array pattern quantifiers bound work and avoid hot loop allocations" {
    const Faults = struct {
        fn run(a: Allocator) !void {
            var compiled = try @import("compiler.zig").compileScalar(a, "probe ILIKE ANY(ARRAY[$1, 'open%'])", .{});
            defer compiled.deinit();
            var program = try bind(a, compiled.expression, &.{.{ .name = "probe", .type = .string }}, &.{}, .{});
            defer program.deinit();
            var arena = std.heap.ArenaAllocator.init(a);
            defer arena.deinit();
            const result = try program.evaluate(arena.allocator(), &.{Datum.json(.{ .string = "READY-value" })}, &.{.{ .string = "ready%" }}, .{});
            try std.testing.expect(result.value.bool);
        }
    };
    try @import("antfly_platform").allocator.checkAllAllocationFailures(std.testing.allocator, Faults.run, .{});
    var compiled = try @import("compiler.zig").compileScalar(std.testing.allocator, "probe ILIKE ANY(ARRAY['ready%', 'open%'])", .{});
    defer compiled.deinit();
    var program = try bind(std.testing.allocator, compiled.expression, &.{.{ .name = "probe", .type = .string }}, &.{}, .{});
    defer program.deinit();
    try std.testing.expectEqual(@as(usize, 1), program.constant_arrays.count());
    var no_memory = std.heap.FixedBufferAllocator.init(&.{});
    try std.testing.expectError(error.SqlProgramLimitExceeded, program.evaluate(no_memory.allocator(), &.{Datum.json(.{ .string = "READY-value" })}, &.{}, .{ .pattern_steps = 1 }));
    const start = std.Io.Clock.now(.awake, std.testing.io).nanoseconds;
    var matched: usize = 0;
    for (0..10000) |row| {
        const result = try program.evaluate(no_memory.allocator(), &.{Datum.json(.{ .string = if (row % 2 == 0) "READY-value" else "closed" })}, &.{}, .{});
        matched += @intFromBool(result.value.bool);
    }
    try std.testing.expectEqual(@as(usize, 5000), matched);
    std.debug.print("SQL array pattern quantifiers: rows=10000 scratch_bytes=0 elapsed_ns={}\n", .{std.Io.Clock.now(.awake, std.testing.io).nanoseconds - start});
}

test "SQL text array casts prepare once and bound dynamic decoding allocation" {
    const Faults = struct {
        fn run(a: Allocator) !void {
            var compiled = try @import("compiler.zig").compileScalar(a, "3 = ANY(raw::int4[])", .{});
            defer compiled.deinit();
            var program = try bind(a, compiled.expression, &.{.{ .name = "raw", .type = .string }}, &.{}, .{});
            defer program.deinit();
            var arena = std.heap.ArenaAllocator.init(a);
            defer arena.deinit();
            try std.testing.expect((try program.evaluate(arena.allocator(), &.{Datum.json(.{ .string = "{1,2,3,NULL}" })}, &.{}, .{})).value.bool);
        }
    };
    try @import("antfly_platform").allocator.checkAllAllocationFailures(std.testing.allocator, Faults.run, .{});
    var constant = try @import("compiler.zig").compileScalar(std.testing.allocator, "probe = ANY('{1,2,3,4}'::integer[])", .{});
    defer constant.deinit();
    var dynamic = try @import("compiler.zig").compileScalar(std.testing.allocator, "probe = ANY(raw::integer[])", .{});
    defer dynamic.deinit();
    const columns = &.{ Column{ .name = "probe", .type = .integer }, Column{ .name = "raw", .type = .string } };
    var cached = try bind(std.testing.allocator, constant.expression, columns, &.{}, .{});
    defer cached.deinit();
    var uncached = try bind(std.testing.allocator, dynamic.expression, columns, &.{}, .{});
    defer uncached.deinit();
    try std.testing.expectEqual(@as(usize, 1), cached.constant_arrays.count());
    var none = std.heap.FixedBufferAllocator.init(&.{});
    var buffer: [4096]u8 = undefined;
    var scratch = std.heap.FixedBufferAllocator.init(&buffer);
    var elapsed: [2]i128 = undefined;
    var counts: [2]usize = .{ 0, 0 };
    var bytes: usize = 0;
    for ([_]*const Program{ &cached, &uncached }, 0..) |program, mode| {
        const start = std.Io.Clock.now(.awake, std.testing.io).nanoseconds;
        for (0..10000) |row| {
            scratch.reset();
            const result = try program.evaluate(if (mode == 0) none.allocator() else scratch.allocator(), &.{ Datum.json(.{ .integer = if (row % 2 == 0) 1 else 9 }), Datum.json(.{ .string = "{1,2,3,4}" }) }, &.{}, .{});
            counts[mode] += @intFromBool(result.value.bool);
            bytes = @max(bytes, scratch.end_index);
        }
        elapsed[mode] = std.Io.Clock.now(.awake, std.testing.io).nanoseconds - start;
    }
    try std.testing.expectEqual(@as(usize, 5000), counts[0]);
    try std.testing.expectEqual(counts[0], counts[1]);
    try std.testing.expectError(error.SqlProgramLimitExceeded, uncached.evaluate(scratch.allocator(), &.{ Datum.json(.{ .integer = 1 }), Datum.json(.{ .string = "{1,2,3,4}" }) }, &.{}, .{ .output_bytes = 1 }));
    std.debug.print("SQL text array casts: rows=10000 prepared_ns={} dynamic_ns={} prepared_scratch_bytes=0 dynamic_scratch_bytes={}\n", .{ elapsed[0], elapsed[1], bytes });
}

test "SQL array cast execution preserves bounds and releases allocations on every fault" {
    const Faults = struct {
        fn run(a: Allocator) !void {
            var compiled = try @import("compiler.zig").compileScalar(a, "a::integer[]", .{});
            defer compiled.deinit();
            var program = try bind(a, compiled.expression, &.{.{ .name = "a", .type = .array, .element_type = .jsonb }}, &.{}, .{});
            defer program.deinit();
            const source = try arrays.Value.init(.jsonb, &.{ .{ .length = 2, .lower = -4 }, .{ .length = 2, .lower = 7 } }, &.{ arrays.Element.json(.{ .number_string = "2.5" }), arrays.Element.json(.null), .{}, arrays.Element.json(.{ .number_string = "-2.5" }) }, .{});
            var arena = std.heap.ArenaAllocator.init(a);
            defer arena.deinit();
            const result = (try program.evaluate(arena.allocator(), &.{Datum.typedArray(&source)}, &.{}, .{})).array.?;
            try std.testing.expectEqualDeep(source.dimensions, result.dimensions);
            try std.testing.expectEqual(arrays.ElementType.int32, result.element_type);
            try std.testing.expectEqual(@as(i64, 3), result.flatCell(0).value.integer);
            try std.testing.expect(result.flatCell(1).sql_null);
            try std.testing.expect(result.flatCell(2).sql_null);
            try std.testing.expectEqual(@as(i64, -3), result.flatCell(3).value.integer);
        }
    };
    try @import("antfly_platform").allocator.checkAllAllocationFailures(std.testing.allocator, Faults.run, .{});
}

test "SQL constant array preparation eliminates hot loop constructor allocation" {
    var prepared = try @import("compiler.zig").compileScalar(std.testing.allocator, "probe = ANY (ARRAY[1,2,3,4,5,6,7,8])", .{});
    defer prepared.deinit();
    var dynamic = try @import("compiler.zig").compileScalar(std.testing.allocator, "probe = ANY (ARRAY[$1,2,3,4,5,6,7,8])", .{});
    defer dynamic.deinit();
    const columns = &.{Column{ .name = "probe", .type = .integer }};
    var cached = try bind(std.testing.allocator, prepared.expression, columns, &.{}, .{});
    defer cached.deinit();
    var uncached = try bind(std.testing.allocator, dynamic.expression, columns, &.{}, .{});
    defer uncached.deinit();
    try std.testing.expectEqual(@as(usize, 1), cached.constant_arrays.count());
    try std.testing.expectEqual(@as(usize, 0), uncached.constant_arrays.count());
    var none = std.heap.FixedBufferAllocator.init(&.{});
    var storage: [4096]u8 = undefined;
    var scratch = std.heap.FixedBufferAllocator.init(&storage);
    var counts: [2]usize = .{ 0, 0 };
    var elapsed: [2]i128 = undefined;
    var dynamic_bytes: usize = 0;
    for ([_]*const Program{ &cached, &uncached }, 0..) |program, mode| {
        const start = std.Io.Clock.now(.awake, std.testing.io).nanoseconds;
        for (0..10000) |i| {
            scratch.reset();
            const result = try program.evaluate(if (mode == 0) none.allocator() else scratch.allocator(), &.{Datum.json(.{ .integer = @intCast(i % 16) })}, &.{.{ .integer = 1 }}, .{});
            counts[mode] += @intFromBool(result.value.bool);
            dynamic_bytes = @max(dynamic_bytes, scratch.end_index);
        }
        elapsed[mode] = std.Io.Clock.now(.awake, std.testing.io).nanoseconds - start;
    }
    try std.testing.expectEqual(@as(usize, 5000), counts[0]);
    try std.testing.expectEqual(counts[0], counts[1]);
    std.debug.print("SQL array constructors: rows=10000 prepared_ns={} dynamic_ns={} prepared_scratch_bytes=0 dynamic_scratch_bytes={}\n", .{ elapsed[0], elapsed[1], dynamic_bytes });
}
fn arrayElementType(kind: ast.ColumnType) !arrays.ElementType {
    return switch (kind) {
        .string => .text,
        .uuid => .uuid,
        .integer => .int64,
        .number => .float64,
        .boolean => .boolean,
        .json => .jsonb,
        .void => error.SqlArrayTypeNotFound,
        .datetime, .array, .numrange, .daterange, .tsrange, .tstzrange, .enumeration, .bytea => error.UnsupportedSqlShape,
    };
}

fn mixedNumberQuantified(value: arrays.Value, probe: arrays.Element, op: arrays.Comparison, every: bool, work: *arrays.Budget) !?bool {
    var unknown = false;
    for (0..value.cardinality()) |array_cell_0| {
        const element = value.flatCell(array_cell_0);
        try work.consume(1);
        if (probe.sql_null or element.sql_null) {
            unknown = true;
            continue;
        }
        const accepted = op.accepts(try compareDatumsWithBudget(probe, element, work));
        if (accepted != every) return accepted;
    }
    return if (unknown) null else every;
}
fn uuidTextOperand(expression: *const ast.Scalar) bool {
    return expression.* == .literal and expression.literal == .string;
}
fn enumBinaryDomain(binary: anytype, left: Type, right: Type) !?Type {
    if (left.kind != .enumeration and right.kind != .enumeration) return null;
    switch (binary.op) {
        .eq, .neq, .lt, .lte, .gt, .gte, .is_distinct, .is_not_distinct => {},
        else => return error.SqlUndefinedOperator,
    }
    return enumUnknownOperandDomain(left, right, binary.left, binary.right) orelse (common(left, right) catch |err| switch (err) {
        error.SqlCommonTypeMismatch, error.SqlTypeMismatch => return error.SqlUndefinedOperator,
        else => return err,
    });
}
fn enumUnknownOperandDomain(left: Type, right: Type, left_expression: *const ast.Scalar, right_expression: *const ast.Scalar) ?Type {
    const selected = if (left.kind == .enumeration and uuidTextOperand(right_expression)) left else if (right.kind == .enumeration and uuidTextOperand(left_expression)) right else return null;
    var result = selected;
    result.nullable = left.nullable or right.nullable;
    return result;
}
fn jsonUnknownOperandDomain(left: Type, right: Type, left_expression: *const ast.Scalar, right_expression: *const ast.Scalar) ?Type {
    if ((left.kind == .json and uuidTextOperand(right_expression)) or
        (right.kind == .json and uuidTextOperand(left_expression)))
        return .{ .kind = .json, .element_type = .jsonb, .nullable = left.nullable or right.nullable };
    return null;
}
/// Hash keys must use the same resolved domain as the equality operator.
/// In particular exact NUMERIC and integer values have different physical
/// hashes until both operands have passed through their comparison coercion.
pub fn comparisonDomain(left: Type, right: Type) !Type {
    var merged = try common(left, right);
    if (merged.kind == .number and merged.element_type == .float32 and
        (left.element_type == .numeric or right.element_type == .numeric)) merged.element_type = .float64;
    return merged;
}
fn booleanLiteralSide(op: ast.Scalar.Binary, left: *const ast.Scalar, right: *const ast.Scalar, left_type: Type, right_type: Type) ?enum { left, right } {
    switch (op) {
        .eq, .neq, .lt, .lte, .gt, .gte, .is_distinct, .is_not_distinct => {},
        else => return null,
    }
    if (left_type.kind == .boolean and right.* == .literal and right.literal == .string) return .right;
    if (right_type.kind == .boolean and left.* == .literal and left.literal == .string) return .left;
    return null;
}

fn common(left: Type, right: Type) !Type {
    if (left.domainView() != null or right.domainView() != null) {
        var lhs = left;
        var rhs = right;
        lhs.domain_binding = null;
        rhs.domain_binding = null;
        var result = try common(lhs, rhs);
        if (left.domainView() != null and right.domainView() != null and sameDomain(left.domainView(), right.domainView())) result.domain_binding = left.domain_binding;
        return result;
    }
    if (left.kind == .enumeration or right.kind == .enumeration) {
        const selected = if (left.kind == .enumeration) left else right;
        const other = if (left.kind == .enumeration) right else left;
        const view = selected.enum_view orelse return error.InvalidSqlProgram;
        if (other.kind != null) {
            if (other.kind != .enumeration) return error.SqlCommonTypeMismatch;
            if (!view.record.sameValueDomain((other.enum_view orelse return error.InvalidSqlProgram).record)) return error.SqlCommonTypeMismatch;
        }
        var result = selected;
        if (other.enum_view) |other_view| if (other_view.record.definition.labels.len > view.record.definition.labels.len) {
            result = other;
        };
        result.nullable = left.nullable or right.nullable;
        return result;
    }
    if (left.kind == .datetime and right.kind == .datetime and (left.temporal_kind orelse .timestamp_tz) != (right.temporal_kind orelse .timestamp_tz)) return error.SqlTypeMismatch;
    if (left.kind == .array or right.kind == .array) {
        const chosen = if (left.kind == .array) left else right;
        const other = if (left.kind == .array) right else left;
        if (chosen.element_type == null or (other.kind != null and other.kind != .array)) return error.SqlTypeMismatch;
        var element = chosen.element_type.?;
        if (other.kind == .array and other.element_type != element) {
            const right_element = other.element_type orelse return error.SqlTypeMismatch;
            element = try builtin_cast.commonNumeric(element, right_element);
        }
        return .{ .kind = .array, .element_type = element, .nullable = left.nullable or right.nullable };
    }
    const kind = if (left.kind == null) right.kind else if (right.kind == null) left.kind else if (left.kind == right.kind) left.kind else if ((left.kind == .uuid and right.kind == .string) or (left.kind == .string and right.kind == .uuid)) ast.ColumnType.uuid else if (numeric(left.kind) and numeric(right.kind)) ast.ColumnType.number else return error.SqlTypeMismatch;
    const element: ?arrays.ElementType = if (left.kind == null) right.element_type else if (right.kind == null) left.element_type else if (kind == .integer)
        (if (left.element_type == null or right.element_type == null or left.element_type == .int64 or right.element_type == .int64) .int64 else if (left.element_type == .int32 or right.element_type == .int32) .int32 else .int16)
    else if (kind == .number)
        (if (left.element_type == .float64 or right.element_type == .float64 or (left.kind == .number and left.element_type == null) or (right.kind == .number and right.element_type == null)) .float64 else if (left.element_type == .float32 or right.element_type == .float32) .float32 else if (left.element_type == .numeric or right.element_type == .numeric) .numeric else null)
    else
        left.element_type orelse right.element_type;
    return .{ .kind = kind, .element_type = element, .temporal_kind = left.temporal_kind orelse right.temporal_kind, .nullable = left.nullable or right.nullable };
}

/// Typed operator boundaries use the same array conversion and admission as
/// explicit scalar casts. Identity casts borrow; promotions retain SQL NULLs,
/// dimensions and bounds without interpreting the JSON placeholder.
pub fn castArrayDatum(alloc: Allocator, datum: Datum, target: arrays.ElementType, limits: EvalLimits) !Datum {
    var context: Evaluator = .{ .program = undefined, .alloc = alloc, .cells = &.{}, .parameters = &.{}, .limits = limits };
    return context.castArray(datum, target);
}
fn cryptoBytes(input: Datum) ![]const u8 {
    if (input.bytes()) |data| return data;
    if (input.value == .string) return input.value.string;
    return error.SqlTypeMismatch;
}

fn literalType(value: ast.Value) Type {
    return .{ .kind = switch (value) {
        .null, .parameter => null,
        .boolean => .boolean,
        .integer => .integer,
        .number, .numeric => .number,
        .string => .string,
    }, .element_type = if (value == .numeric) .numeric else if (value == .integer) (if (std.math.cast(i32, value.integer) != null) .int32 else .int64) else null, .nullable = value == .null or value == .parameter };
}
pub fn statementConstant(node: *const ast.Scalar) bool {
    return switch (node.*) {
        .literal => true,
        .cast => |cast| statementConstant(cast.operand),
        else => false,
    };
}

// A known extension function explicitly qualified into pg_catalog has
// already failed lookup. Neither aggregate classification nor scalar binding
// should submit that name to the user routine resolver.
fn finalCatalogMiss(name: []const u8, err: anyerror) bool {
    return err == error.SqlUndefinedFunction and std.mem.startsWith(u8, name, "pg_catalog\x00");
}

pub fn builtinFunction(name: []const u8) bool {
    _ = functionId(name) catch |err| return finalCatalogMiss(name, err);
    return true;
}

// Only the field ordinal crosses the private native-unit boundary.
// Aliases, catalog rules and errors stay with the binder.
pub fn exactFunction(name: []const u8) ?Function {
    const root = @import("root");
    if (@hasDecl(root, "antfly_shared_functions") and root.antfly_shared_functions and !@inComptime()) {
        const native_lookup = @extern(*const fn ([*]const u8, usize) callconv(.c) u16, .{ .name = "antfly_sql_function_v1", .visibility = .hidden });
        const id = native_lookup(name.ptr, name.len);
        return if (id == std.math.maxInt(u16)) null else @fromBackingInt(@intCast(id));
    }
    return std.meta.stringToEnum(Function, name);
}

fn lookupNativeFunction(ptr: [*]const u8, len: usize) callconv(.c) u16 {
    const function = exactFunction(ptr[0..len]) orelse return std.math.maxInt(u16);
    return @backingInt(function);
}

pub fn provideNativeLookup() void {
    @export(&lookupNativeFunction, .{ .name = "antfly_sql_function_v1", .visibility = .hidden });
}

fn functionId(name: []const u8) !Function {
    // PostgreSQL has starts_with(text,text), not a symmetric ends_with
    // builtin. Do not accidentally promise a nonstandard overload.
    if (std.mem.eql(u8, name, "ends_with")) return error.SqlUndefinedFunction;
    if (std.mem.eql(u8, name, "uuidv4") or std.mem.eql(u8, name, "uuid_generate_v4")) return .gen_random_uuid;
    if (std.mem.eql(u8, name, "antfly\x00json_patch")) return .@"$document_patch";
    if (std.mem.startsWith(u8, name, "pg_catalog\x00")) {
        const builtin = try functionId(name[11..]);
        // pgcrypto lives outside pg_catalog. A qualified call must not
        // silently resolve to one of its unqualified extension functions.
        if (pgpSignature(builtin) != null or rawCipher(builtin)) return error.SqlUndefinedFunction;
        switch (builtin) {
            .armor, .dearmor, .pgp_key_id, .crypt, .gen_salt, .digest, .hmac, .gen_random_bytes, .fips_mode => return error.SqlUndefinedFunction,
            else => {},
        }
        if (std.mem.startsWith(u8, @tagName(builtin), "$") or std.mem.startsWith(u8, @tagName(builtin), "ai_")) return error.UnsupportedSqlShape;
        return builtin;
    }
    if (std.mem.eql(u8, name, "$regex_operator")) return .regexp_like;
    if (exactFunction(name)) |function| return function;
    if (std.mem.eql(u8, name, "char_length") or std.mem.eql(u8, name, "character_length")) return .length;
    if (std.mem.eql(u8, name, "ceiling")) return .ceil;
    if (std.mem.eql(u8, name, "substr")) return .substring;
    if (std.mem.eql(u8, name, "position")) return .strpos;
    if (std.mem.eql(u8, name, "btrim")) return .trim;
    return error.UnsupportedSqlShape;
}
fn arrayCompatibleFunction(function: Function) bool {
    return switch (function) {
        .array_position, .array_positions, .array_remove, .array_replace, .array_append, .array_prepend, .array_cat => true,
        else => false,
    };
}
fn arrayArgument(function: Function, index: usize) bool {
    return if (function == .array_cat) true else if (function == .array_prepend) index == 1 else index == 0;
}

test "SQL PostgreSQL array construction preserves ranks bounds NULLs and compatible types" {
    const Case = struct { sql: []const u8 };
    for ([_]Case{
        .{ .sql = "array_append(ARRAY[1,NULL],2) = ARRAY[1,NULL,2]" },
        .{ .sql = "array_prepend(1,'[0:1]={2,3}'::int4[]) = '[0:2]={1,2,3}'::int4[]" },
        .{ .sql = "array_append(NULL::int4[],1) = ARRAY[1]" },
        .{ .sql = "array_prepend(NULL,NULL) = ARRAY[NULL]::text[]" },
        .{ .sql = "array_cat(NULL::int4[],NULL::int4[]) IS NULL" },
        .{ .sql = "array_cat(ARRAY[]::int4[],NULL::int4[]) = ARRAY[]::int4[]" },
        .{ .sql = "array_cat(ARRAY[1],ARRAY[2,3]) = ARRAY[1,2,3]" },
        .{ .sql = "array_cat('[0:0][3:4]={{1,2}}'::int4[],'[9:9][3:4]={{3,4}}'::int4[]) = '[0:1][3:4]={{1,2},{3,4}}'::int4[]" },
        .{ .sql = "array_cat(ARRAY[1,2],'[0:0][1:2]={{3,4}}'::int4[]) = '[0:1][1:2]={{1,2},{3,4}}'::int4[]" },
        .{ .sql = "array_cat('[0:0][1:2]={{1,2}}'::int4[],ARRAY[3,4]) = '[0:1][1:2]={{1,2},{3,4}}'::int4[]" },
        .{ .sql = "array_append(ARRAY[1]::int2[],9007199254740993::int8) = ARRAY[1,9007199254740993]::int8[]" },
        .{ .sql = "array_cat(ARRAY[1]::int2[],ARRAY[9007199254740993]::int8[]) = ARRAY[1,9007199254740993]::int8[]" },
        .{ .sql = "(ARRAY[1] || NULL) = ARRAY[1]" },
        .{ .sql = "(ARRAY[1] || NULL::int4) = ARRAY[1,NULL]" },
        .{ .sql = "(ARRAY[1] || '{2,3}') = ARRAY[1,2,3]" },
        .{ .sql = "(1 || ARRAY[2,3]) = ARRAY[1,2,3]" },
        .{ .sql = "(ARRAY[1,2] || 3) = ARRAY[1,2,3]" },
        .{ .sql = "('x'::text || ARRAY['y']) = ARRAY['x','y']" },
        .{ .sql = "CASE WHEN false THEN cardinality(array_append(ARRAY[[1,2]],3)) = 0 ELSE true END" },
    }) |case| {
        var compiled = try @import("compiler.zig").compileScalar(std.testing.allocator, case.sql, .{});
        defer compiled.deinit();
        var program = try bind(std.testing.allocator, compiled.expression, &.{}, &.{}, .{});
        defer program.deinit();
        var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
        defer arena.deinit();
        const actual = try program.evaluate(arena.allocator(), &.{}, &.{}, .{});
        try std.testing.expect(!actual.sql_null and actual.value == .bool and actual.value.bool);
    }
}

test "SQL PostgreSQL array construction diagnoses incompatible shapes and overloads" {
    for ([_]struct { sql: []const u8, err: anyerror }{
        .{ .sql = "array_append(ARRAY[[1,2]],3)", .err = error.SqlArrayAppendDimensions },
        .{ .sql = "array_cat(ARRAY[[1,2]],ARRAY[[3]])", .err = error.SqlArrayConcatenationDimensions },
        .{ .sql = "array_cat(ARRAY[1],ARRAY[[[2]]])", .err = error.SqlArrayConcatenationDimensions },
        .{ .sql = "array_cat('[0:1]={1,2}'::int4[],ARRAY[[3,4]])", .err = error.SqlArrayConcatenationDimensions },
        .{ .sql = "ARRAY[1,2] || '7'", .err = error.SqlInvalidTextRepresentation },
        .{ .sql = "array_cat(ARRAY[1],ARRAY[true])", .err = error.SqlUndefinedFunction },
        .{ .sql = "array_append('[2147483646:2147483646]={1}'::int4[],2)", .err = error.SqlProgramLimitExceeded },
        .{ .sql = "array_cat('[2147483646:2147483646]={1}'::int4[],ARRAY[2])", .err = error.SqlProgramLimitExceeded },
    }) |case| {
        var compiled = try @import("compiler.zig").compileScalar(std.testing.allocator, case.sql, .{});
        defer compiled.deinit();
        var program = bind(std.testing.allocator, compiled.expression, &.{}, &.{}, .{}) catch |err| {
            try std.testing.expectEqual(case.err, err);
            continue;
        };
        defer program.deinit();
        var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
        defer arena.deinit();
        try std.testing.expectError(case.err, program.evaluate(arena.allocator(), &.{}, &.{}, .{}));
    }
}

test "SQL PostgreSQL array construction unwinds every allocation failure" {
    const Fixture = struct {
        fn run(a: Allocator) !void {
            var compiled = try @import("compiler.zig").compileScalar(a, "array_prepend('a',array_append(ARRAY['b',NULL],'c')) || ARRAY['d']", .{});
            defer compiled.deinit();
            var program = try bind(a, compiled.expression, &.{}, &.{}, .{});
            defer program.deinit();
            var arena = std.heap.ArenaAllocator.init(a);
            defer arena.deinit();
            const result = try program.evaluate(arena.allocator(), &.{}, &.{}, .{});
            try std.testing.expectEqual(@as(usize, 5), result.array.?.cardinality());
            try std.testing.expectEqualStrings("a", result.array.?.flatCell(0).value.string);
            try std.testing.expect(result.array.?.flatCell(2).sql_null);
            try std.testing.expectError(error.SqlProgramLimitExceeded, program.evaluate(arena.allocator(), &.{}, &.{}, .{ .output_bytes = 1 }));
        }
    };
    try @import("antfly_platform").allocator.checkAllAllocationFailures(std.testing.allocator, Fixture.run, .{});
}

test "SQL PostgreSQL array construction preserves prepared widths and borrows identity results" {
    const a = std.testing.allocator;
    var compiled = try @import("compiler.zig").compileScalar(a, "array_cat($1,$2)", .{});
    defer compiled.deinit();
    const hints: []const Type = &.{ .{ .kind = .array, .element_type = .int16 }, .{ .kind = .array, .element_type = .int64 } };
    var program = try bindTyped(a, compiled.expression, &.{}, hints, .{});
    defer program.deinit();
    try std.testing.expectEqual(arrays.ElementType.int64, program.output_type.element_type.?);
    for (hints, program.parameter_descriptors) |expected, actual| try std.testing.expectEqual(expected.element_type, actual.element_type);
    const Frame = @import("parameter_frame.zig").Frame;
    var frame = try Frame.prepare(a, program.parameter_descriptors, &.{ .{ .text = "[0:1]={1,NULL}" }, .{ .text = "{9007199254740993}" } }, .{});
    defer frame.deinit();
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const result = try (try program.bindParameters(&frame)).evaluate(arena.allocator(), &.{}, .{});
    try std.testing.expectEqual(@as(i32, 0), result.array.?.dimensions[0].lower);
    try std.testing.expect(result.array.?.flatCell(1).sql_null);
    try std.testing.expectEqual(@as(i64, 9007199254740993), result.array.?.flatCell(2).value.integer);

    var identity_sql = try @import("compiler.zig").compileScalar(a, "$1::int4[] || NULL", .{});
    defer identity_sql.deinit();
    var identity = try bindTyped(a, identity_sql.expression, &.{}, &.{}, .{});
    defer identity.deinit();
    var identity_frame = try Frame.prepare(a, identity.parameter_descriptors, &.{.{ .text = "[0:2]={1,NULL,2}" }}, .{});
    defer identity_frame.deinit();
    const prepared = try identity.bindParameters(&identity_frame);
    var none = std.heap.FixedBufferAllocator.init(&.{});
    const started = std.Io.Clock.now(.awake, std.testing.io).nanoseconds;
    for (0..10000) |_| {
        const value = try prepared.evaluate(none.allocator(), &.{}, .{});
        try std.testing.expect(value.array == identity_frame.values[0].array);
    }
    std.debug.print("SQL array concatenation identity: rows=10000 evaluation_scratch_bytes=0 elapsed_ns={}\n", .{std.Io.Clock.now(.awake, std.testing.io).nanoseconds - started});
}

test "SQL PostgreSQL array search and transform preserve typed NULLs bounds and promotion" {
    const Case = struct { sql: []const u8 };
    const Fixture = struct {
        fn run(a: Allocator) !void {
            for ([_]Case{
                .{ .sql = "array_position(ARRAY[1,NULL,2,NULL],NULL) = 2" },
                .{ .sql = "array_position(ARRAY[1,NULL,2,NULL],NULL,3) = 4" },
                .{ .sql = "array_position('[0:2]={4,5,4}'::int4[],4,-9) = 0" },
                .{ .sql = "array_position('[0:2]={4,5,4}'::int4[],4,1) = 2" },
                .{ .sql = "array_position(ARRAY[1,2],3) IS NULL" },
                .{ .sql = "array_position(ARRAY[]::text[],NULL) IS NULL" },
                .{ .sql = "array_position(NULL::int4[],1,NULL) IS NULL" },
                .{ .sql = "array_position(ARRAY[]::int4[],1,NULL) IS NULL" },
                .{ .sql = "array_position(ARRAY[1],1,'1') = 1" },
                .{ .sql = "array_positions(NULL,NULL) IS NULL" },
                .{ .sql = "array_positions('[0:3]={1,NULL,1,NULL}'::int4[],NULL) = ARRAY[1,3]" },
                .{ .sql = "array_positions(ARRAY[1,2],3) = ARRAY[]::int4[]" },
                .{ .sql = "array_positions(NULL::int4[],NULL) IS NULL" },
                .{ .sql = "array_remove('[0:3]={1,NULL,1,2}'::int4[],1) = '[0:1]={NULL,2}'::int4[]" },
                .{ .sql = "array_remove(ARRAY[1,1],1) = ARRAY[]::int4[]" },
                .{ .sql = "array_remove(ARRAY[1,NULL,2],NULL) = ARRAY[1,2]" },
                .{ .sql = "array_replace('[0:1][3:4]={{1,NULL},{1,2}}'::int4[],1,9) = '[0:1][3:4]={{9,NULL},{9,2}}'::int4[]" },
                .{ .sql = "array_replace(ARRAY[1,NULL,2],NULL,9) = ARRAY[1,9,2]" },
                .{ .sql = "array_replace(ARRAY[1,2],1,NULL) = ARRAY[NULL,2]" },
                .{ .sql = "array_replace(ARRAY[1]::int2[],1::int8,9007199254740993::int8) = ARRAY[9007199254740993]::int8[]" },
                .{ .sql = "array_remove(ARRAY['NaN'::float8,1::float8], 'NaN'::float8) = ARRAY[1::float8]" },
                .{ .sql = "array_replace(ARRAY['null'::jsonb,NULL], 'null'::jsonb, '1'::jsonb) = ARRAY['1'::jsonb,NULL]" },
                .{ .sql = "array_remove(ARRAY[1,2], '1') = ARRAY[2]" },
            }) |case| {
                var compiled = try @import("compiler.zig").compileScalar(a, case.sql, .{});
                defer compiled.deinit();
                var program = try bind(a, compiled.expression, &.{}, &.{}, .{});
                defer program.deinit();
                var arena = std.heap.ArenaAllocator.init(a);
                defer arena.deinit();
                const actual = try program.evaluate(arena.allocator(), &.{}, &.{}, .{});
                try std.testing.expect(!actual.sql_null and actual.value == .bool and actual.value.bool);
            }
        }
    };
    try Fixture.run(std.testing.allocator);
}

test "SQL PostgreSQL array search diagnoses dimensions initial position and signatures" {
    for ([_]struct { sql: []const u8, err: anyerror }{
        .{ .sql = "array_position(ARRAY[[1,2]],1)", .err = error.UnsupportedSqlShape },
        .{ .sql = "array_positions(ARRAY[[1,2]],1)", .err = error.UnsupportedSqlShape },
        .{ .sql = "array_remove(ARRAY[[1,2]],1)", .err = error.UnsupportedSqlShape },
        .{ .sql = "array_position(ARRAY[1],1,NULL)", .err = error.SqlNullValueNotAllowed },
        .{ .sql = "array_remove(ARRAY[1],true)", .err = error.SqlUndefinedFunction },
        .{ .sql = "array_position(ARRAY[1],1,1.5::float8)", .err = error.SqlUndefinedFunction },
        .{ .sql = "array_position(ARRAY[1],1,1::bigint)", .err = error.SqlUndefinedFunction },
        .{ .sql = "array_position(ARRAY[[1,2]],1,NULL)", .err = error.UnsupportedSqlShape },
        .{ .sql = "array_positions(ARRAY[1])", .err = error.SqlUndefinedFunction },
    }) |case| {
        var compiled = try @import("compiler.zig").compileScalar(std.testing.allocator, case.sql, .{});
        defer compiled.deinit();
        var program = bind(std.testing.allocator, compiled.expression, &.{}, &.{}, .{}) catch |err| {
            try std.testing.expectEqual(case.err, err);
            continue;
        };
        defer program.deinit();
        var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
        defer arena.deinit();
        try std.testing.expectError(case.err, program.evaluate(arena.allocator(), &.{}, &.{}, .{}));
    }
}

test "SQL PostgreSQL array search transforms unwind every allocation failure" {
    const Fixture = struct {
        fn run(a: Allocator) !void {
            var compiled = try @import("compiler.zig").compileScalar(a, "array_replace(array_remove(ARRAY['alpha',NULL,'alpha'],NULL), 'alpha','beta') = ARRAY['beta','beta'] AND array_positions(ARRAY[1,2,1],1) = ARRAY[1,3] AND array_position(ARRAY[1,NULL,2],NULL) = 2", .{});
            defer compiled.deinit();
            var program = try bind(a, compiled.expression, &.{}, &.{}, .{});
            defer program.deinit();
            var arena = std.heap.ArenaAllocator.init(a);
            defer arena.deinit();
            const actual = try program.evaluate(arena.allocator(), &.{}, &.{}, .{});
            try std.testing.expect(!actual.sql_null and actual.value.bool);
        }
    };
    try @import("antfly_platform").allocator.checkAllAllocationFailures(std.testing.allocator, Fixture.run, .{});
}

test "SQL pg_get_expr reads catalog expression text and propagates nulls" {
    const a = std.testing.allocator;
    var compiled = try @import("compiler.zig").compileScalar(a, "pg_catalog.pg_get_expr(NULL, 1259) IS NULL AND pg_get_expr('42', NULL) IS NULL AND pg_get_expr('42', 1259) = '42'", .{});
    defer compiled.deinit();
    var program = try bind(a, compiled.expression, &.{}, &.{}, .{});
    defer program.deinit();
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const value = try program.evaluate(arena.allocator(), &.{}, &.{}, .{});
    try std.testing.expect(!value.sql_null and value.value.bool);
}

test "SQL pg_is_in_recovery evaluates as a boolean on Antfly" {
    const a = std.testing.allocator;
    var compiled = try @import("compiler.zig").compileScalar(a, "pg_is_in_recovery() OR pg_catalog.PG_IS_IN_RECOVERY()", .{});
    defer compiled.deinit();
    var program = try bind(a, compiled.expression, &.{}, &.{}, .{});
    defer program.deinit();
    const result = try program.evaluate(a, &.{}, &.{}, .{});
    try std.testing.expect(!result.sql_null and !result.value.bool);

    var invalid = try @import("compiler.zig").compileScalar(a, "pg_is_in_recovery(true)", .{});
    defer invalid.deinit();
    try std.testing.expectError(error.SqlUndefinedFunction, bind(a, invalid.expression, &.{}, &.{}, .{}));
}

test "SQL array subscripts select typed cells using PostgreSQL bounds" {
    const a = std.testing.allocator;
    var compiled = try @import("compiler.zig").compileScalar(a,
        \\ ('[0:1]={first,second}'::text[])[0] = 'first'
        \\ AND (ARRAY[[1,2],[3,4]])[2][1] = 3
        \\ AND (ARRAY[1])[2] IS NULL
        \\ AND (ARRAY[1])[NULL] IS NULL
        \\ AND (ARRAY[NULL,1])[1] IS NULL
        \\ AND (NULL::int[])[1] IS NULL
    , .{});
    defer compiled.deinit();
    var program = try bind(a, compiled.expression, &.{}, &.{}, .{});
    defer program.deinit();
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const result = try program.evaluate(arena.allocator(), &.{}, &.{}, .{});
    try std.testing.expect(!result.sql_null and result.value.bool);

    var typed = try @import("compiler.zig").compileScalar(a, "a[$1]", .{});
    defer typed.deinit();
    var typed_program = try bindTyped(a, typed.expression, &.{.{ .name = "a", .type = .array, .element_type = .int16 }}, &.{}, .{});
    defer typed_program.deinit();
    try std.testing.expectEqual(arrays.ElementType.int16, typed_program.output_type.element_type.?);
    try std.testing.expectEqual(arrays.ElementType.int32, typed_program.parameter_descriptors[0].element_type.?);
}

test "SQL PostgreSQL array search prepared frames keep input widths and bounded hot lookup" {
    const a = std.testing.allocator;
    var compiled = try @import("compiler.zig").compileScalar(a, "array_replace($1,$2,$3)", .{});
    defer compiled.deinit();
    const hints: []const Type = &.{ .{ .kind = .array, .element_type = .int16 }, .{ .kind = .integer, .element_type = .int64 }, .{ .kind = .integer, .element_type = .int64 } };
    var program = try bindTyped(a, compiled.expression, &.{}, hints, .{});
    defer program.deinit();
    try std.testing.expectEqual(arrays.ElementType.int64, program.output_type.element_type.?);
    for (hints, program.parameter_descriptors) |expected, actual| {
        try std.testing.expectEqual(expected.kind, actual.kind);
        try std.testing.expectEqual(expected.element_type, actual.element_type);
    }
    var frame = try @import("parameter_frame.zig").Frame.prepare(a, program.parameter_descriptors, &.{ .{ .text = "[0:2]={1,NULL,2}" }, .{ .text = "1" }, .{ .text = "9007199254740993" } }, .{});
    defer frame.deinit();
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const prepared = try program.bindParameters(&frame);
    const result = try prepared.evaluate(arena.allocator(), &.{}, .{});
    try std.testing.expectEqual(@as(i32, 0), result.array.?.dimensions[0].lower);
    try std.testing.expectEqual(@as(i64, 9007199254740993), result.array.?.flatCell(0).value.integer);
    try std.testing.expect(result.array.?.flatCell(1).sql_null);
    try std.testing.expectError(error.SqlProgramLimitExceeded, prepared.evaluate(arena.allocator(), &.{}, .{ .output_bytes = 1 }));
    try std.testing.expectError(error.SqlProgramLimitExceeded, prepared.evaluate(arena.allocator(), &.{}, .{ .steps = 1 }));

    var lookup_sql = try @import("compiler.zig").compileScalar(a, "array_position(ARRAY[0,1,2,3,4,5,6,7,8,9,10,11,12,13,14,15], needle)", .{});
    defer lookup_sql.deinit();
    var lookup = try bind(a, lookup_sql.expression, &.{.{ .name = "needle", .type = .integer, .element_type = .int32 }}, &.{}, .{});
    defer lookup.deinit();
    try std.testing.expectEqual(@as(usize, 1), lookup.constant_memberships.count());
    var none = std.heap.FixedBufferAllocator.init(&.{});
    const started = std.Io.Clock.now(.awake, std.testing.io).nanoseconds;
    for (0..10000) |i| {
        const value = try lookup.evaluate(none.allocator(), &.{Datum.json(.{ .integer = @intCast(i % 16) })}, &.{}, .{});
        try std.testing.expectEqual(@as(i64, @intCast(i % 16 + 1)), value.value.integer);
    }
    std.debug.print("SQL array_position retained index: rows=10000 array_cells=16 evaluation_scratch_bytes=0 elapsed_ns={}\n", .{std.Io.Clock.now(.awake, std.testing.io).nanoseconds - started});
}
fn arrayStringScenario(a: Allocator) !void {
    const fixture = try record_reader.parseFromSlice(struct { entries: []const struct { expression: []const u8, expected: Json = .null, @"error": ?[]const u8 = null } }, a, @embedFile("fixtures/sql_array_string_reference.json"), .{});
    defer fixture.deinit();
    for (fixture.value.entries) |case| {
        var compiled = try @import("compiler.zig").compileScalar(a, case.expression, .{});
        defer compiled.deinit();
        if (case.@"error") |state| {
            try std.testing.expectEqualStrings("42883", state);
            var unexpected = bind(a, compiled.expression, &.{}, &.{}, .{}) catch |err| switch (err) {
                error.SqlUndefinedOperator => continue,
                else => return err,
            };
            unexpected.deinit();
            return error.TestExpectedError;
        }
        var program = try bind(a, compiled.expression, &.{}, &.{}, .{});
        defer program.deinit();
        var arena = std.heap.ArenaAllocator.init(a);
        defer arena.deinit();
        const value = try program.evaluate(arena.allocator(), &.{}, &.{}, .{});
        try std.testing.expectEqual(case.expected == .null, value.sql_null);
        if (case.expected != .null) try std.testing.expectEqualDeep(case.expected, value.value);
    }
}

test "SQL array overlap and string output preserve PostgreSQL builtin element semantics" {
    try arrayStringScenario(std.testing.allocator);
}

test "SQL array overlap and string output unwind every allocation failure" {
    try @import("antfly_platform").allocator.checkAllAllocationFailures(std.testing.allocator, arrayStringScenario, .{});
}

test "SQL array string output admits exact bytes and bounded work before retention" {
    const a = std.testing.allocator;
    var compiled = try @import("compiler.zig").compileScalar(a, "array_to_string(a,',','NULL')", .{});
    defer compiled.deinit();
    var program = try bind(a, compiled.expression, &.{.{ .name = "a", .type = .array, .element_type = .text }}, &.{}, .{});
    defer program.deinit();
    const value = try arrays.Value.init(.text, &.{.{ .length = 3, .lower = -1 }}, &.{ Datum.json(.{ .string = "read" }), .{}, Datum.json(.{ .string = "write" }) }, .{});
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    try std.testing.expectError(error.SqlProgramLimitExceeded, program.evaluate(arena.allocator(), &.{Datum.typedArray(&value)}, &.{}, .{ .output_bytes = 14 }));
    try std.testing.expectError(error.SqlProgramLimitExceeded, program.evaluate(arena.allocator(), &.{Datum.typedArray(&value)}, &.{}, .{ .steps = 4 }));
    const result = try program.evaluate(arena.allocator(), &.{Datum.typedArray(&value)}, &.{}, .{ .output_bytes = 15 });
    try std.testing.expectEqualStrings("read,NULL,write", result.value.string);
}

test "SQL array overlap prepares either constant operand without hot loop allocation" {
    const a = std.testing.allocator;
    var compiled = try @import("compiler.zig").compileScalar(a, "a && ARRAY[1,5,9]", .{});
    defer compiled.deinit();
    var program = try bind(a, compiled.expression, &.{.{ .name = "a", .type = .array, .element_type = .int32 }}, &.{}, .{});
    defer program.deinit();
    try std.testing.expectEqual(@as(usize, 1), program.constant_memberships.count());
    const value = try arrays.Value.init(.int32, &.{.{ .length = 3, .lower = -1 }}, &.{ Datum.json(.{ .integer = 7 }), .{}, Datum.json(.{ .integer = 9 }) }, .{});
    var none = std.heap.FixedBufferAllocator.init(&.{});
    const started = std.Io.Clock.now(.awake, std.testing.io).nanoseconds;
    for (0..10000) |_| {
        const result = try program.evaluate(none.allocator(), &.{Datum.typedArray(&value)}, &.{}, .{});
        try std.testing.expect(result.value.bool);
    }
    std.debug.print("SQL array overlap: rows=10000 constant_cells=3 evaluation_scratch_bytes=0 elapsed_ns={}\n", .{std.Io.Clock.now(.awake, std.testing.io).nanoseconds - started});
}

test "SQL regex cancellation releases the execution lease and permits a clean retry" {
    const a = std.testing.allocator;
    var compiled = try @import("compiler.zig").compileScalar(a, "regexp_replace('abc123','[0-9]+','X','g')", .{});
    defer compiled.deinit();
    var program = try bind(a, compiled.expression, &.{}, &.{}, .{});
    defer program.deinit();
    var owner = @import("regex_execution.zig").init(a, 16 * 1024 * 1024);
    defer owner.deinit();
    const Cancellation = struct {
        canceled: bool = true,
        fn check(raw: ?*anyopaque) !void {
            const self: *@This() = @ptrCast(@alignCast(raw.?));
            if (self.canceled) return error.QueryCanceled;
        }
    };
    var cancel: Cancellation = .{};
    const limits: EvalLimits = .{ .regex_execution = &owner, .regex_checkpoint = Cancellation.check, .regex_context = &cancel };
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    try std.testing.expectError(error.QueryCanceled, program.evaluate(arena.allocator(), &.{}, &.{}, limits));
    try std.testing.expectEqual(@as(usize, 0), owner.snapshot().active);
    cancel.canceled = false;
    const result = try program.evaluate(arena.allocator(), &.{}, &.{}, limits);
    try std.testing.expectEqualStrings("abcX", result.value.string);
    try std.testing.expectEqual(@as(usize, 0), owner.snapshot().active);
}

test "SQL scalar regex functions preserve PostgreSQL values OIDs NULLs and errors" {
    const Golden = struct { format: u32, collation: []const u8, entries: []const struct { id: []const u8, expression: []const u8, value: Json, oid: ?u32, sqlstate: ?[]const u8 } };
    const a = std.testing.allocator;
    const golden = try std.json.parseFromSlice(Golden, a, @embedFile("testdata/regex-postgres.json"), .{});
    defer golden.deinit();
    try std.testing.expectEqual(@as(u32, 1), golden.value.format);
    try std.testing.expectEqualStrings("C", golden.value.collation);
    var session = regex_functions.Session.init(a, .{}, 16 * 1024 * 1024);
    defer session.deinit();
    for (golden.value.entries) |case| {
        errdefer std.debug.print("PostgreSQL scalar regex fixture {s}: {s}\n", .{ case.id, case.expression });
        var compiled = @import("compiler.zig").compileScalar(a, case.expression, .{}) catch |err| {
            try std.testing.expectEqualStrings(case.sqlstate orelse return err, @import("errors.zig").describe(err).code);
            continue;
        };
        defer compiled.deinit();
        var program = bind(a, compiled.expression, &.{}, &.{}, .{}) catch |err| {
            try std.testing.expectEqualStrings(case.sqlstate orelse return err, @import("errors.zig").describe(err).code);
            continue;
        };
        defer program.deinit();
        var arena = std.heap.ArenaAllocator.init(a);
        defer arena.deinit();
        const result = program.evaluate(arena.allocator(), &.{}, &.{}, .{ .regex_session = &session }) catch |err| {
            try std.testing.expectEqualStrings(case.sqlstate orelse return err, @import("errors.zig").describe(err).code);
            continue;
        };
        try std.testing.expect(case.sqlstate == null);
        const expected: arrays.ElementType = switch (case.oid.?) {
            16 => .boolean,
            23 => .int32,
            25 => .text,
            else => return error.UnexpectedRegexResultType,
        };
        try std.testing.expectEqual(expected, program.output_type.element_type.?);
        try std.testing.expectEqual(case.value == .null, result.sql_null);
        try std.testing.expectEqualStrings(try std.json.Stringify.valueAlloc(arena.allocator(), case.value, .{}), try std.json.Stringify.valueAlloc(arena.allocator(), result.value, .{}));
    }
}

// Binder and evaluator use the same dense function inventory. Share only
// immutable bytes across native archives. Request state and error identities
// remain local. Counts beyond the largest bounded signature depend on parity
// (jsonb_build_object) or accept all trailing arguments.
const FunctionMetadata = extern struct {
    const size = std.meta.tags(Function).len;
    const undefined_function: u16 = 1 << 10;
    arity: [size]u16,
    volatility: [size]u8,

    fn build() @This() {
        @setEvalBranchQuota(500_000);
        if (arrays.max_rank + 1 > 7) @compileError("expand SQL function arity mask");
        var result: @This() = undefined;
        for (std.meta.tags(Function)) |id| {
            const i = @backingInt(id);
            result.volatility[i] = @backingInt(if (id.advisoryEffect() != null) Volatility.@"volatile" else id.classifyVolatility());
            var mask: u16 = 0;
            for (0..10) |count| {
                switch (arityRule(id, count)) {
                    .valid => mask |= @as(u16, 1) << @intCast(count),
                    .unknown => mask |= undefined_function,
                    .invalid => {},
                }
            }
            result.arity[i] = mask;
        }
        return result;
    }
};

const local_metadata = FunctionMetadata.build();
const metadata_symbol = "antfly_sql_function_metadata_v1";

inline fn functionMetadata() *const FunctionMetadata {
    const root = @import("root");
    if (@hasDecl(root, "antfly_shared_sql_metadata") and root.antfly_shared_sql_metadata and !@inComptime())
        return @extern(*const FunctionMetadata, .{ .name = metadata_symbol, .visibility = .hidden });
    return &local_metadata;
}

pub fn provideFunctionMetadata() void {
    @export(&local_metadata, .{ .name = metadata_symbol, .visibility = .hidden });
}

pub fn validateFunctionArity(function: Function, count: usize) !void {
    const mask = functionMetadata().arity[@backingInt(function)];
    const bit: u4 = @intCast(if (count < 8) count else 8 + (count & 1));
    if (mask & (@as(u16, 1) << bit) != 0) return;
    return if (mask & FunctionMetadata.undefined_function != 0) error.SqlUndefinedFunction else error.InvalidSqlParameters;
}

pub fn checkFunctionArity(function: Function, count: usize) error{ SqlUndefinedFunction, InvalidSqlParameters }!void {
    switch (arityRule(function, count)) {
        .valid => {},
        .invalid => return error.InvalidSqlParameters,
        .unknown => return error.SqlUndefinedFunction,
    }
}

fn arityRule(function: Function, count: usize) enum { valid, invalid, unknown } {
    if (function.advisoryEffect()) |advisory| {
        if (!advisory.validArity(count)) return .unknown;
        return .valid;
    }
    if (rangeConstructor(function) != null) {
        if (count != 2 and count != 3) return .unknown;
        return .valid;
    }
    if (rangeInformation(function)) {
        if (count != 1) return .unknown;
        return .valid;
    }
    if (regexFunction(function)) |regex| {
        if (!regex_functions.validArity(regex, count)) return .unknown;
        return .valid;
    }
    if (pgpSignature(function) != null) {
        if (count != 2 and count != 3) return .unknown;
        return .valid;
    }
    const valid_signature: ?bool = switch (function) {
        .armor => count == 1 or count == 3,
        .gen_salt => count == 1 or count == 2,
        .digest, .crypt, .get_byte, .get_bit => count == 2,
        .hmac, .encrypt, .decrypt, .set_byte, .set_bit, .convert => count == 3,
        .encrypt_iv, .decrypt_iv => count == 4,
        .dearmor, .pgp_key_id, .gen_random_bytes, .sha224, .sha256, .sha384, .sha512, .bit_count => count == 1,
        .fips_mode => count == 0,
        else => null,
    };
    if (valid_signature) |matches| {
        if (!matches) return .unknown;
        return .valid;
    }
    const valid = switch (function) {
        .sha224, .sha256, .sha384, .sha512 => unreachable,
        .digest, .hmac, .gen_random_bytes, .fips_mode, .encrypt, .decrypt, .encrypt_iv, .decrypt_iv, .crypt, .gen_salt => unreachable,
        .pgp_sym_encrypt, .pgp_sym_encrypt_bytea, .pgp_sym_decrypt, .pgp_sym_decrypt_bytea, .pgp_pub_encrypt, .pgp_pub_encrypt_bytea => unreachable,
        .cosine_similarity, .term_coverage => count == 2,
        .pg_advisory_lock, .pg_advisory_lock_shared, .pg_try_advisory_lock, .pg_try_advisory_lock_shared, .pg_advisory_unlock, .pg_advisory_unlock_shared, .pg_advisory_unlock_all, .pg_advisory_xact_lock, .pg_advisory_xact_lock_shared, .pg_try_advisory_xact_lock, .pg_try_advisory_xact_lock_shared => unreachable,
        .@"$routine" => false,
        .numrange, .daterange, .tsrange, .tstzrange, .isempty, .lower_inc, .upper_inc, .lower_inf, .upper_inf => unreachable,
        .armor, .dearmor, .pgp_key_id, .get_byte, .set_byte, .get_bit, .set_bit, .bit_count, .convert => unreachable,
        .convert_from, .convert_to, .encode, .decode => count == 2,
        .lastval => count == 0,
        .nextval, .currval => count == 1,
        .setval => count == 2 or count == 3,
        .now, .transaction_timestamp, .@"$current_date", .@"$current_user", .gen_random_uuid => count == 0,
        .uuidv7 => count <= 1,
        .uuid_extract_version, .uuid_extract_timestamp => count == 1,
        .@"$record_validate" => count == 1,
        .@"$record_field" => count == 3,
        .@"$current_timestamp" => count == 1,
        .value_identity, .is_missing, .current_schemas => count == 1,
        .regexp_like, .regexp_count, .regexp_instr, .regexp_substr, .regexp_replace => unreachable,
        .array_position => count == 2 or count == 3,
        .array_positions, .array_remove, .array_append, .array_prepend, .array_cat => count == 2,
        .array_replace, .@"$series_step" => count == 3,
        .pg_current_wal_lsn, .pg_current_xact_id => count == 0,
        .quote_ident => count == 1,
        .pg_get_expr, .has_schema_privilege, .pg_get_serial_sequence, .col_description => count == 2,
        .@"$like_escape" => count == 4,
        .@"$contains", .@"$overlaps", .@"$json_path", .@"$json_path_text", .jsonb_exists, .jsonb_exists_any, .jsonb_exists_all => count == 2,
        .array_to_string => count == 2 or count == 3,
        .string_to_array => count == 2 or count == 3,
        .jsonb_set => count == 3 or count == 4,
        .@"$document_patch" => count == 2,
        .@"$array" => true,
        .@"$array_subscript" => count >= 2 and count <= arrays.max_rank + 1,
        .@"$array_quantified" => count == 4,
        .cardinality, .array_ndims, .jsonb_array_length, .initcap, .md5, .soundex => count == 1,
        .array_length, .array_lower, .array_upper => count == 2,
        .ai_decide, .ai_probability => count == 3,
        .ai_choice, .ai_score => count == 4,
        .abs, .lower, .upper, .length, .octet_length, .ceil, .floor, .sign, .sqrt, .to_timestamp, .auth_attribute, .current_setting, .to_jsonb, .bit_length, .jsonb_typeof, .reverse, .ascii, .chr => count == 1,
        .round, .trunc => count == 1 or count == 2,
        .concat_ws => count >= 2,
        .jsonb_build_object => count % 2 == 0,
        .jsonb_extract_path_text, .jsonb_extract_path => count >= 2,
        .difference, .nullif, .power, .mod, .starts_with, .strpos, .repeat, .left, .right, .date_part, .extract, .date_trunc, .@"$single" => count == 2,
        .@"$pattern_quantified", .@"$array_pattern_quantified" => count == 5,
        .substring, .lpad, .rpad => count == 2 or count == 3,
        .replace, .translate, .split_part, .date_bin => count == 3,
        .overlay => count == 3 or count == 4,
        .trim, .ltrim, .rtrim => count == 1 or count == 2,
        .coalesce, .greatest, .least => count > 0,
        .concat => count > 0,
    };
    if (!valid) return if (function == .soundex or function == .difference or function == .convert_from or function == .convert_to or function == .encode or function == .decode or function == .date_bin or clockFunction(function) != null or arrayCompatibleFunction(function) or function == .uuid_extract_version or function == .uuid_extract_timestamp or function == .gen_random_uuid or function == .uuidv7 or function == .starts_with or function == .md5 or function == .jsonb_exists_any or function == .jsonb_exists_all or function == .jsonb_array_length or function == .initcap or function == .jsonb_extract_path or function == .jsonb_extract_path_text) .unknown else .invalid;
    return .valid;
}

const Binder = struct {
    alloc: Allocator,
    index_allocator: ?Allocator = null,
    columns: []const Column,
    limits: BindLimits,
    names: std.StringHashMapUnmanaged(u32) = .empty,
    inferred: std.AutoHashMapUnmanaged(*const ast.Scalar, Type) = .empty,
    assignment_target: ?Type = null,
    cast_functions: std.AutoHashMapUnmanaged(*const ast.Scalar, ?*const @import("routine_bindings.zig").Resolved) = .empty,
    explicit_arrays: std.AutoHashMapUnmanaged(*const ast.Scalar, arrays.ElementType) = .empty,
    instructions: std.ArrayList(Instruction) = .empty,
    uses_sequences: bool = false,
    uses_advisory: bool = false,
    uses_nested_effects: bool = false,
    uses_nested_ordered_effects: bool = false,
    sequence_references: std.AutoHashMapUnmanaged(u32, @import("sequence_effects.zig").Reference) = .empty,
    translations: std.AutoHashMapUnmanaged(u32, *const TextTranslation) = .empty,
    dependencies: std.ArrayList(u32) = .empty,
    parameters: [1024]Type = @splat(.{}),
    enum_inputs: bool = false,
    typed_parameters: bool = false,
    parameter_count: usize = 0,
    allow_unresolved: bool = false,
    settings: ?*const setting_catalog.View = null,

    fn commonModifier(self: *Binder, args: []const *const ast.Scalar, depth: usize) !?@import("../common/sql_builtin_type.zig").NumericModifier {
        if (args.len == 0) return null;
        const first = (try self.infer(args[0], depth + 1)).numeric_modifier orelse return null;
        for (args[1..]) |arg| {
            if (!@import("../common/sql_builtin_type.zig").NumericModifier.eql(first, (try self.infer(arg, depth + 1)).numeric_modifier)) return null;
        }
        return first;
    }

    /// PostgreSQL anycompatiblearray/anycompatible resolution is distinct
    /// from the exact anyarray identity used by equality operators. Unknown
    /// literal strings adopt the known domain; typed text never does so.
    fn arrayCompatibleElement(self: *Binder, call: anytype, function: Function, depth: usize) anyerror!arrays.ElementType {
        var chosen: ?arrays.ElementType = null;
        for (call.args, 0..) |arg, i| {
            const actual = try self.infer(arg, depth + 1);
            if (function == .array_position and i == 2) {
                const unknown_text = arg.* == .literal and arg.literal == .string;
                if (!unknown_text and actual.kind != null and (actual.kind != .integer or (actual.element_type orelse .int64) == .int64)) return error.SqlUndefinedFunction;
                continue;
            }
            if (actual.kind == null or (arg.* == .literal and arg.literal == .string)) continue;
            if (arrayArgument(function, i) != (actual.kind == .array)) return error.SqlUndefinedFunction;
            const element = actual.element_type orelse if (arrayArgument(function, i)) return error.UnknownSqlArrayType else try arrayElementType(actual.kind.?);
            if (chosen) |prior| {
                if (prior != element) chosen = builtin_cast.commonNumeric(prior, element) catch return error.SqlUndefinedFunction;
            } else chosen = element;
        }
        return chosen orelse .text;
    }

    /// Unknown string/NULL operands choose the array-array overload, as in
    /// PostgreSQL operator resolution. A typed scalar chooses append/prepend.
    /// Keep text and JSON concatenation on their existing scalar path.
    fn arrayConcatenation(self: *Binder, binary: anytype, depth: usize) anyerror!?*const ast.Scalar {
        if (binary.op != .concat) return null;
        const left = try self.infer(binary.left, depth + 1);
        const right = try self.infer(binary.right, depth + 1);
        if (left.kind != .array and right.kind != .array) return null;
        const operand = if (left.kind == .array) binary.right else binary.left;
        const other = if (left.kind == .array) right else left;
        const unknown = other.kind == null or (operand.* == .literal and operand.literal == .string);
        const name = if ((left.kind == .array and right.kind == .array) or unknown) "array_cat" else if (left.kind == .array) "array_append" else "array_prepend";
        const node = try self.alloc.create(ast.Scalar);
        node.* = .{ .call = .{ .name = name, .args = try self.alloc.dupe(*const ast.Scalar, &.{ binary.left, binary.right }) } };
        return node;
    }

    fn registerColumns(self: *Binder) !void {
        self.enum_inputs = self.enum_inputs or self.limits.named_types != null or
            (if (self.limits.invocation) |invocation| invocation.named_type_resolver != null else false);
        for (self.columns, 0..) |column, ordinal| {
            self.enum_inputs = self.enum_inputs or column.enum_view != null;
            if (column.aliases.len > 3) return error.SqlProgramLimitExceeded;
            try self.registerName(column.name, ordinal);
            for (column.aliases) |alias| try self.registerName(alias, ordinal);
        }
    }
    fn registerName(self: *Binder, name: []const u8, ordinal: usize) !void {
        if (self.names.count() >= self.limits.nodes) return error.SqlProgramLimitExceeded;
        const entry = try self.names.getOrPut(self.index_allocator orelse self.alloc, name);
        if (entry.found_existing and entry.value_ptr.* != ordinal) return error.AmbiguousSqlColumn;
        entry.value_ptr.* = @intCast(ordinal);
    }

    // Unknown SQL literals and parameters take the type of a known HMAC
    // operand. PostgreSQL prefers text when neither operand has a known type.
    fn pgcryptoInput(self: *Binder, args: []const *const ast.Scalar, function: Function, depth: usize) !Type {
        var kind: ?ast.ColumnType = if (rawCipher(function)) .bytea else null;
        var nullable = false;
        for (args, 0..) |arg, i| {
            const input = try self.infer(arg, depth + 1);
            nullable = nullable or input.nullable;
            if (arg.* == .literal and arg.literal == .string) continue;
            const actual = input.kind orelse continue;
            if (function == .gen_random_bytes or (function == .gen_salt and i == 1)) {
                if (actual != .integer or (input.element_type != null and input.element_type != .int16 and input.element_type != .int32))
                    return error.SqlUndefinedFunction;
            } else if (function == .crypt or function == .gen_salt or i == args.len - 1) {
                if (actual != .string) return error.SqlUndefinedFunction;
            } else {
                if (actual != .string and actual != .bytea) return error.SqlUndefinedFunction;
                if (kind != null and kind != actual) return error.SqlUndefinedFunction;
                kind = actual;
            }
        }
        return .{ .kind = if (function == .gen_random_bytes) .integer else kind orelse .string, .nullable = nullable };
    }

    fn infer(self: *Binder, expression: *const ast.Scalar, depth: usize) anyerror!Type {
        if (depth >= self.limits.depth) return error.SqlProgramLimitExceeded;
        if (self.inferred.get(expression)) |cached| return cached;
        if (self.inferred.count() % 128 == 127) if (self.limits.checkpoint) |check| try check(self.limits.checkpoint_context);
        if (self.inferred.count() >= self.limits.nodes) return error.SqlProgramLimitExceeded;
        const result: Type = switch (expression.*) {
            .literal => |value| if (value == .parameter) blk: {
                if (value.parameter == 0 or value.parameter > self.limits.parameters) return error.InvalidSqlParameters;
                const descriptor = self.parameters[value.parameter - 1];
                if (descriptor.kind == .array and !self.typed_parameters) return error.UnsupportedSqlShape;
                if (descriptor.kind == .array and descriptor.element_type == null) return error.UnknownSqlParameterType;
                break :blk descriptor;
            } else literalType(value),
            .column => |name| blk: {
                const column = self.columns[self.names.get(name) orelse return error.UnknownColumn];
                if (column.ambiguous) return error.AmbiguousSqlColumn;
                if (column.numeric_modifier) |modifier| {
                    if ((column.type != .number and column.type != .array) or column.element_type != .numeric) return error.InvalidSqlProgram;
                    try modifier.validate();
                }
                if ((column.type == .enumeration) != (column.enum_view != null)) return error.InvalidSqlProgram;
                if (column.type == .array and column.element_type == null) return error.InvalidSqlProgram;
                break :blk columnType(column);
            },
            .cast => |cast| blk: {
                if (cast.type == .array and cast.element_type == null) return error.InvalidSqlProgram;
                if (cast.numeric_modifier) |modifier| {
                    if ((cast.type != .number and cast.type != .array) or cast.element_type != .numeric) return error.InvalidSqlProgram;
                    try modifier.validate();
                }
                if (cast.type == .array) try self.typeArrayConstructors(cast.operand, cast.element_type.?, depth + 1);
                const source = try self.infer(cast.operand, depth + 1);
                const target: Type = if (cast.named_type) |intent| named: {
                    if (cast.enum_view != null) return error.InvalidSqlProgram;
                    if (self.limits.named_types) |resolver| break :named try resolver.resolve(resolver.ptr, self.alloc, intent);
                    if (self.limits.invocation) |invocation| break :named try invocation.resolveNamedType(intent);
                    return error.SqlNamedTypeNotFound;
                } else .{ .kind = cast.type, .element_type = cast.element_type, .numeric_modifier = cast.numeric_modifier, .enum_view = cast.enum_view, .domain_binding = if (cast.domain_view) |view| &view.type_binding else null, .temporal_kind = cast.temporal_kind };
                if (target.domainView() != null) {
                    try validateParameterType(target);
                    if (cast.operand.* == .literal and cast.operand.literal == .parameter) {
                        const slot = cast.operand.literal.parameter - 1;
                        if (self.parameters[slot].kind == null) self.parameters[slot] = target;
                    }
                    const rebound = try self.alloc.create(ast.Scalar);
                    var physical = cast;
                    physical.named_type = null;
                    physical.domain_view = null;
                    physical.type = target.kind.?;
                    physical.element_type = target.element_type;
                    physical.numeric_modifier = target.numeric_modifier;
                    physical.temporal_kind = target.temporal_kind;
                    physical.enum_view = target.enum_view;
                    rebound.* = .{ .cast = physical };
                    _ = try self.infer(rebound, depth + 1);
                    break :blk target;
                }
                if (target.enum_view != null) {
                    try validateParameterType(target);
                    const unknown = cast.operand.* == .literal and (cast.operand.literal == .string or cast.operand.literal == .null or cast.operand.literal == .parameter);
                    if (!unknown and !(cast.context == .explicit and source.kind == .string)) _ = try common(source, target);
                    break :blk target;
                }
                if (cast.named_type != null) {
                    const rebound = try self.alloc.create(ast.Scalar);
                    var value = cast;
                    value.named_type = null;
                    value.type = target.kind orelse return error.InvalidSqlProgram;
                    value.element_type = target.element_type;
                    value.temporal_kind = target.temporal_kind;
                    value.numeric_modifier = target.numeric_modifier;
                    rebound.* = .{ .cast = value };
                    break :blk try self.infer(rebound, depth + 1);
                }
                if (cast.type == .void or source.kind == .void) {
                    if (cast.type != source.kind and cast.type != .string and source.kind != .string and source.kind != null) return error.SqlCannotCoerce;
                    break :blk .{ .kind = cast.type, .element_type = if (cast.type == .string) .text else null, .nullable = source.nullable };
                }
                if (cast.type == .bytea or source.kind == .bytea) {
                    if (cast.type != source.kind and cast.type != .string and source.kind != .string and source.kind != null) return error.SqlCannotCoerce;
                    break :blk .{ .kind = cast.type, .nullable = source.nullable };
                }
                if (source.kind == .enumeration) {
                    if (cast.type != .string) return error.SqlCannotCoerce;
                    break :blk .{ .kind = .string, .element_type = .text, .nullable = source.nullable };
                }
                if (cast.type == .enumeration) return error.SqlCannotCoerce;
                const unknown_input = cast.operand.* == .literal and (cast.operand.literal == .string or cast.operand.literal == .null);
                if (!unknown_input) if (try self.catalogCast(expression, source, target, cast.context)) |function| {
                    var output = function.output;
                    output.numeric_modifier = cast.numeric_modifier;
                    break :blk output;
                };
                const range = @import("range/value.zig");
                if (range.kindFromType(cast.type) != null and source.kind != null and source.kind != .string and source.kind != cast.type) return error.SqlCannotCoerce;
                if (source.kind != null and range.kindFromType(source.kind.?) != null and cast.type != source.kind and cast.type != .string) return error.SqlCannotCoerce;
                if (source.kind != null and range.kindFromType(source.kind.?) != null and cast.type == .string) break :blk .{ .kind = .string, .element_type = .text, .nullable = source.nullable };
                // timestamp with time zone is not an epoch-number domain in
                // PostgreSQL. Resolve this at binding, even for SQL NULL or
                // dead branches; an evaluator must not invent unit conversion.
                if (cast.type == .datetime and source.kind == .datetime and !@import("temporal/cast.zig").allowed(source.temporal_kind orelse .timestamp_tz, cast.temporal_kind orelse .timestamp_tz, cast.coercion == .function))
                    return if (cast.coercion == .function) error.SqlUndefinedFunction else error.SqlCannotCoerce;
                if (cast.type == .datetime and source.kind != null and source.kind != .datetime and source.kind != .string)
                    return if (cast.coercion == .function) error.SqlUndefinedFunction else error.SqlCannotCoerce;
                if (source.kind == .datetime and cast.type != .datetime and cast.type != .string)
                    return if (cast.coercion == .function) error.SqlUndefinedFunction else error.SqlCannotCoerce;
                if (cast.coercion == .function and cast.type == .number and source.kind != null) {
                    // An explicit text/date/boolean cast is not an implicit
                    // numeric-function overload. Only unknown string literals
                    // can acquire that argument type during resolution.
                    const unknown = cast.operand.* == .literal and cast.operand.literal == .string;
                    if (!unknown and !numeric(source.kind)) return error.SqlUndefinedFunction;
                }
                if (cast.type == .array and source.kind != null and source.kind != .array and source.kind != .string) return error.SqlTypeMismatch;
                if (cast.type == .array and source.kind == .array and !builtin_cast.allowed(source.element_type.?, cast.element_type.?)) return error.SqlCannotCoerce;
                if (cast.type != .array and cast.element_type != null and source.kind != null and source.kind != .array and source.kind != .datetime) {
                    const source_element = source.element_type orelse try arrayElementType(source.kind.?);
                    if (!builtin_cast.allowed(source_element, cast.element_type.?)) return if (cast.coercion == .function) error.SqlUndefinedFunction else error.SqlCannotCoerce;
                }
                // Default decimal constructors need an exact NUMERIC array
                // representation before narrowing to integers. An explicit
                // real/double array cast supplies floating-point semantics.
                if (cast.type == .array and source.kind == .array and builtin_cast.floating(source.element_type.?) and (builtin_cast.integral(cast.element_type.?) or cast.element_type == .text) and cast.operand.* != .cast and cast.operand.* != .column) return error.UnsupportedSqlShape;
                // The shared array text encoder preserves dimensions, NULL,
                // quoting and element identity under this execution's budgets.
                if (cast.type != .array and cast.type != .string and source.kind == .array) return error.UnsupportedSqlShape;
                break :blk .{ .kind = cast.type, .element_type = cast.element_type, .numeric_modifier = cast.numeric_modifier, .temporal_kind = cast.temporal_kind, .nullable = source.nullable };
            },
            .unary => |unary| blk: {
                const input = try self.infer(unary.operand, depth + 1);
                switch (unary.op) {
                    .positive, .negative => {
                        if (input.kind != null and !numeric(input.kind)) return error.SqlTypeMismatch;
                        var output = input;
                        output.numeric_modifier = null;
                        break :blk output;
                    },
                    .not, .is_true, .is_not_true, .is_false, .is_not_false, .is_unknown, .is_not_unknown => if (input.kind != null and input.kind != .boolean) return error.SqlTypeMismatch,
                    else => {},
                }
                break :blk .{ .kind = .boolean, .element_type = .boolean, .nullable = unary.op == .not and input.nullable };
            },
            .binary => |binary| blk: {
                if (try self.arrayConcatenation(binary, depth)) |call| break :blk try self.infer(call, depth + 1);
                const left = try self.infer(binary.left, depth + 1);
                const right = try self.infer(binary.right, depth + 1);
                if (try temporalArithmetic(binary.op, left, right)) |result| break :blk result;
                if ((left.kind == .datetime and numeric(right.kind)) or (right.kind == .datetime and numeric(left.kind))) return error.SqlUndefinedFunction;
                try arrayOperator(left, right);
                if ((left.kind == .uuid and right.kind == .string and !uuidTextOperand(binary.right)) or
                    (left.kind == .string and right.kind == .uuid and !uuidTextOperand(binary.left))) return error.SqlTypeMismatch;
                if (binary.op == .json_get or binary.op == .json_text) {
                    if (left.kind != null and left.kind != .json) return error.SqlTypeMismatch;
                    if (right.kind != null and right.kind != .string and right.kind != .integer) return error.SqlTypeMismatch;
                    break :blk .{
                        .kind = if (binary.op == .json_get) .json else .string,
                        .element_type = if (binary.op == .json_get) .jsonb else .text,
                        .nullable = true,
                    };
                }
                const distinct = binary.op == .is_distinct or binary.op == .is_not_distinct;
                if (booleanLiteralSide(binary.op, binary.left, binary.right, left, right) != null)
                    break :blk .{ .kind = .boolean, .element_type = .boolean, .nullable = !distinct and (left.nullable or right.nullable) };
                const json_domain = jsonUnknownOperandDomain(left, right, binary.left, binary.right);
                if (json_domain == null and ((left.kind == .json and right.kind == .string) or
                    (right.kind == .json and left.kind == .string))) return error.SqlUndefinedFunction;
                if (left.kind == .void or right.kind == .void) {
                    if (binary.op == .concat and ((left.kind == .void and right.kind == .string) or (right.kind == .void and left.kind == .string))) break :blk .{ .kind = .string, .element_type = .text, .nullable = left.nullable or right.nullable };
                    return error.SqlUndefinedFunction;
                }
                const merged = (try enumBinaryDomain(binary, left, right)) orelse json_domain orelse try common(left, right);
                switch (binary.op) {
                    .add, .subtract, .multiply, .divide, .modulo => {
                        if (merged.kind != null and !numeric(merged.kind)) return error.SqlTypeMismatch;
                        var result_type = merged;
                        if (merged.kind == .number and (left.element_type == .float32 or right.element_type == .float32) and !(left.element_type == .float32 and right.element_type == .float32)) result_type.element_type = .float64;
                        break :blk result_type;
                    },
                    .concat => {
                        if (merged.kind != null and merged.kind != .string and merged.kind != .json) return error.SqlTypeMismatch;
                        break :blk .{ .kind = merged.kind orelse .string, .nullable = merged.nullable };
                    },
                    .like, .ilike => if (merged.kind != null and merged.kind != .string) return error.SqlTypeMismatch,
                    .@"and", .@"or" => if (merged.kind != null and merged.kind != .boolean) return error.SqlTypeMismatch,
                    else => {},
                }
                break :blk .{ .kind = if (binary.op == .concat) .string else .boolean, .element_type = if (binary.op == .concat) .text else .boolean, .nullable = if (binary.op == .is_distinct or binary.op == .is_not_distinct) false else merged.nullable };
            },
            .call => |call| blk: {
                if (call.aggregate != null) return error.SqlGroupingError;
                if (call.subquery != null or call.window != null or call.star or call.distinct or call.filter != null or call.within_group != null) return error.UnsupportedSqlShape;
                if (std.mem.eql(u8, call.name, "$validate")) {
                    if (call.args.len == 0) return error.InvalidSqlParameters;
                    for (call.args) |arg| _ = try self.infer(arg, depth + 1);
                    break :blk .{ .kind = .integer, .nullable = false };
                }
                if (std.mem.eql(u8, call.name, "pg_get_expr")) {
                    if (call.args.len != 2) return error.SqlUndefinedFunction;
                    const expression_type = try self.infer(call.args[0], depth + 1);
                    const relation_type = try self.infer(call.args[1], depth + 1);
                    if ((expression_type.kind != null and expression_type.kind != .string) or
                        (relation_type.kind != null and relation_type.kind != .integer)) return error.SqlUndefinedFunction;
                    break :blk .{ .kind = .string, .element_type = .text, .nullable = true };
                }
                if (std.mem.eql(u8, call.name, "pg_current_xact_id")) {
                    if (call.args.len != 0) return error.SqlUndefinedFunction;
                    break :blk .{ .kind = .number, .element_type = .numeric, .nullable = false };
                }
                if (std.mem.eql(u8, call.name, "pg_current_wal_lsn") or std.mem.eql(u8, call.name, "pg_last_wal_receive_lsn")) {
                    if (call.args.len != 0) return error.SqlUndefinedFunction;
                    break :blk .{ .kind = .string, .element_type = .text, .nullable = std.mem.eql(u8, call.name, "pg_last_wal_receive_lsn") };
                }
                if (std.mem.eql(u8, call.name, "pg_is_in_recovery")) {
                    if (call.args.len != 0) return error.SqlUndefinedFunction;
                    break :blk .{ .kind = .boolean, .element_type = .boolean, .nullable = false };
                }
                if (std.mem.eql(u8, call.name, "version") or isDatabaseNameFunction(call.name)) {
                    if (call.args.len != 0) return error.SqlUndefinedFunction;
                    break :blk .{ .kind = .string, .element_type = .text, .nullable = false };
                }
                if (pgHasRole(call.name)) {
                    try validatePgHasRole(call.args);
                    const user = try self.infer(call.args[0], depth + 1);
                    const role = try self.infer(call.args[1], depth + 1);
                    if ((user.kind != null and user.kind != .string) or (role.kind != null and role.kind != .string and role.kind != .integer))
                        return error.SqlUndefinedFunction;
                    break :blk .{ .kind = .boolean, .element_type = .boolean, .nullable = user.nullable or role.nullable };
                }
                const function = functionId(call.name) catch |err| {
                    if (!self.canResolveCallable(call.name, err)) return err;
                    break :blk (try self.resolveCallable(call.name, call.args, call.operator, depth + 1)).output;
                };
                try validateFunctionArity(function, call.args.len);
                if (function.advisoryEffect()) |advisory| {
                    for (call.args) |arg| {
                        const input = try self.infer(arg, depth + 1);
                        const unknown = arg.* == .literal and arg.literal == .string;
                        if (input.kind != null and input.kind != .integer and !unknown) return error.SqlUndefinedFunction;
                        if (call.args.len == 2 and input.kind == .integer and input.element_type == .int64) return error.SqlUndefinedFunction;
                    }
                    break :blk .{ .kind = if (advisory.booleanResult()) .boolean else .void, .nullable = call.args.len != 0 };
                }
                if (function.sequenceEffect() != null) {
                    for (call.args, 0..) |arg, ordinal| {
                        const input = try self.infer(arg, depth + 1);
                        const unknown = arg.* == .literal and arg.literal == .string;
                        const expected_kind: ast.ColumnType = if (ordinal == 0) .string else if (ordinal == 1) .integer else .boolean;
                        if (input.kind != null and input.kind != expected_kind and !unknown) return error.SqlUndefinedFunction;
                    }
                    break :blk .{ .kind = .integer, .element_type = .int64, .nullable = call.args.len != 0 };
                }
                const ranges = @import("range/value.zig");
                if (rangeConstructor(function)) |range_kind| {
                    const endpoint = rangeEndpointType(range_kind);
                    for (call.args[0..2]) |arg| {
                        const input = try self.infer(arg, depth + 1);
                        const unknown = arg.* == .literal and arg.literal == .string;
                        if (input.kind == null or unknown) continue;
                        if (endpoint.kind == .number) {
                            if (input.kind != .integer and !(input.kind == .number and input.element_type != .float32 and input.element_type != .float64)) return error.SqlUndefinedFunction;
                        } else if (input.kind != .datetime or (input.temporal_kind orelse .timestamp_tz) != endpoint.temporal_kind) return error.SqlUndefinedFunction;
                    }
                    if (call.args.len == 3) {
                        const bounds = try self.infer(call.args[2], depth + 1);
                        if (bounds.kind != null and bounds.kind != .string) return error.SqlUndefinedFunction;
                    }
                    break :blk .{ .kind = ranges.typeFromKind(ast.ColumnType, range_kind), .nullable = call.args.len == 3 and (try self.infer(call.args[2], depth + 1)).nullable };
                }
                if (rangeInformation(function) or function == .lower or function == .upper) {
                    const input = try self.infer(call.args[0], depth + 1);
                    if (input.kind != null) if (ranges.kindFromType(input.kind.?)) |range_kind| {
                        break :blk if (rangeInformation(function)) .{ .kind = .boolean, .element_type = .boolean, .nullable = input.nullable } else rangeEndpointType(range_kind);
                    };
                    if (rangeInformation(function)) return error.SqlUndefinedFunction;
                }
                if (function == .date_bin) {
                    const width = try self.infer(call.args[0], depth + 1);
                    const unknown_width = call.args[0].* == .literal and call.args[0].literal == .string;
                    if (width.kind != null and !(width.kind == .datetime and width.temporal_kind == .interval) and !unknown_width) return error.SqlUndefinedFunction;
                    var stamp: ?@import("temporal/value.zig").Kind = null;
                    var nullable = width.nullable;
                    for (call.args[1..]) |arg| {
                        const input = try self.infer(arg, depth + 1);
                        nullable = nullable or input.nullable;
                        if (input.kind == null or (arg.* == .literal and arg.literal == .string)) continue;
                        if (input.kind != .datetime) return error.SqlUndefinedFunction;
                        const identity = input.temporal_kind orelse .timestamp_tz;
                        switch (identity) {
                            .date => {},
                            .timestamp => if (stamp == null) {
                                stamp = .timestamp;
                            },
                            .timestamp_tz => stamp = .timestamp_tz,
                            else => return error.SqlUndefinedFunction,
                        }
                    }
                    // timestamptz is the preferred datetime overload when
                    // dates/unknowns alone cannot choose an exact timestamp.
                    break :blk .{ .kind = .datetime, .temporal_kind = stamp orelse .timestamp_tz, .nullable = nullable };
                }
                if (rawCipher(function) or function == .crypt or function == .gen_salt or function == .digest or function == .hmac or function == .gen_random_bytes) {
                    const input = try self.pgcryptoInput(call.args, function, depth);
                    if (function == .crypt or function == .gen_salt) break :blk .{ .kind = .string, .element_type = .text, .nullable = input.nullable };
                    break :blk .{ .kind = .bytea, .nullable = input.nullable };
                }
                if (function == .substring or indexedBytea(function) or function == .bit_count) {
                    const source = try self.infer(call.args[0], depth + 1);
                    if (function != .substring or source.kind == .bytea) {
                        const unknown_source = call.args[0].* == .literal and call.args[0].literal == .string;
                        if (source.kind != null and source.kind != .bytea and !unknown_source) return error.SqlUndefinedFunction;
                        if (function == .bit_count) {
                            if (source.kind == null or unknown_source) return error.SqlAmbiguousFunction;
                            break :blk .{ .kind = .integer, .element_type = .int64, .nullable = source.nullable };
                        }
                        var nullable = source.nullable;
                        for (call.args[1..], 1..) |arg, i| {
                            const bound = try self.infer(arg, depth + 1);
                            const unknown = arg.* == .literal and arg.literal == .string;
                            const wide = byteaOrdinalType(function, i) == .int64;
                            if (bound.kind != null and !unknown and (bound.kind != .integer or
                                (bound.element_type != null and bound.element_type != .int16 and bound.element_type != .int32 and
                                    !(wide and bound.element_type == .int64)))) return error.SqlUndefinedFunction;
                            // PostgreSQL also has bit-string overloads with int4
                            // offsets and a different bit order. Never interpret
                            // one of those calls as a bytea operation.
                            if (wide and (source.kind == null or unknown_source) and bound.element_type != .int64) {
                                if (bound.element_type == .int32) return error.SqlUndefinedFunction;
                                return error.SqlAmbiguousFunction;
                            }
                            nullable = nullable or bound.nullable;
                        }
                        if (function == .get_byte or function == .get_bit) break :blk .{ .kind = .integer, .element_type = .int32, .nullable = nullable };
                        break :blk .{ .kind = .bytea, .nullable = nullable };
                    }
                }
                const pgp = pgpSignature(function);
                const fixed_digest = byteaDigest(function) != null;
                const binary_input = fixed_digest or function == .convert or function == .convert_from or function == .encode or function == .armor or function == .pgp_key_id;
                if (pgp != null or binary_input or function == .decode or function == .convert_to or function == .dearmor) {
                    const first: ast.ColumnType = if (pgp) |sig| sig.input else if (binary_input) .bytea else .string;
                    const result: ast.ColumnType = if (pgp) |sig| sig.result else if (binary_input and !fixed_digest and function != .convert) .string else .bytea;
                    var nullable = false;
                    for (call.args, 0..) |arg, i| {
                        const input = try self.infer(arg, depth + 1);
                        const desired: ast.ColumnType = if (i == 0) first else if (i == 1 and pgp != null and pgp.?.public_key) .bytea else if (function == .armor) .array else .string;
                        const unknown = arg.* == .literal and arg.literal == .string;
                        if (input.kind != null and input.kind != desired and !unknown) return error.SqlUndefinedFunction;
                        if (desired == .array and input.element_type != null and input.element_type != .text)
                            return error.SqlUndefinedFunction;
                        nullable = nullable or input.nullable;
                    }
                    break :blk .{ .kind = result, .nullable = nullable };
                }
                if (function == .fips_mode) break :blk .{ .kind = .boolean, .element_type = .boolean, .nullable = false };
                if (function == .gen_random_uuid) break :blk .{ .kind = .uuid, .element_type = .uuid, .nullable = false };
                if (function == .uuidv7) {
                    if (call.args.len == 1) {
                        const arg = call.args[0];
                        const input = try self.infer(arg, depth + 1);
                        const unknown = arg.* == .literal and arg.literal == .string;
                        if (input.kind != null and !(input.kind == .datetime and input.temporal_kind == .interval) and !unknown) return error.SqlUndefinedFunction;
                    }
                    break :blk .{ .kind = .uuid, .element_type = .uuid, .nullable = call.args.len != 0 };
                }
                if (function == .uuid_extract_version or function == .uuid_extract_timestamp) {
                    const arg = call.args[0];
                    const input = try self.infer(arg, depth + 1);
                    const unknown = arg.* == .literal and arg.literal == .string;
                    if (input.kind != null and input.kind != .uuid and !unknown) return error.SqlUndefinedFunction;
                    break :blk .{ .kind = if (function == .uuid_extract_version) .integer else .datetime, .element_type = if (function == .uuid_extract_version) .int16 else null, .nullable = true };
                }
                if (function == .@"$record_field" or function == .@"$record_validate") {
                    const input = try self.infer(call.args[0], depth + 1);
                    if (input.kind != null and input.kind != .json) return error.SqlUndefinedFunction;
                    if (function == .@"$record_validate") break :blk .{ .kind = .boolean, .element_type = .boolean, .nullable = false };
                    const name = call.args[1];
                    if (name.* != .literal or name.literal != .string or call.args[2].* != .cast or call.args[2].cast.operand.* != .literal or call.args[2].cast.operand.literal != .null) return error.InvalidSqlProgram;
                    var result = try self.infer(call.args[2], depth + 1);
                    if (result.kind == null) return error.InvalidSqlProgram;
                    result.nullable = true;
                    break :blk result;
                }
                if (clockFunction(function) != null) {
                    if (function == .@"$current_timestamp") {
                        const arg = call.args[0];
                        if (arg.* != .literal or arg.literal != .integer or arg.literal.integer < 0 or arg.literal.integer > 6) return error.InvalidSqlProgram;
                    }
                    break :blk .{ .kind = .datetime, .temporal_kind = if (function == .@"$current_date") .date else null, .nullable = false };
                }
                if (function == .@"$json_path" or function == .@"$json_path_text") {
                    const input = try self.infer(call.args[0], depth + 1);
                    const path = try self.infer(call.args[1], depth + 1);
                    const unknown = call.args[0].* == .literal and call.args[0].literal == .string;
                    if (input.kind != null and input.kind != .json and !unknown) return error.SqlUndefinedFunction;
                    if (path.kind != null and (path.kind != .array or (path.element_type != null and path.element_type != .text))) return error.SqlUndefinedFunction;
                    break :blk .{ .kind = if (function == .@"$json_path") .json else .string, .element_type = if (function == .@"$json_path") .jsonb else .text, .nullable = true };
                }
                if (function == .value_identity or function == .is_missing) {
                    _ = try self.infer(call.args[0], depth + 1);
                    break :blk .{ .kind = if (function == .value_identity) .string else .boolean, .element_type = if (function == .value_identity) .text else .boolean, .nullable = function == .value_identity };
                }
                if (function == .jsonb_extract_path or function == .jsonb_extract_path_text) {
                    for (call.args, 0..) |arg, i| {
                        const actual = try self.infer(arg, depth + 1);
                        const desired: ast.ColumnType = if (i == 0) .json else .string;
                        const unknown = arg.* == .literal and arg.literal == .string;
                        if (actual.kind != null and actual.kind != desired and !unknown) return error.SqlUndefinedFunction;
                    }
                    break :blk .{ .kind = if (function == .jsonb_extract_path) .json else .string, .element_type = if (function == .jsonb_extract_path) .jsonb else .text, .nullable = true };
                }
                if (function == .date_part or function == .extract or function == .date_trunc) {
                    // Resolve signatures from declared types before capturing
                    // rows. Only unknown string literals may acquire a temporal
                    // type; a BIGINT or typed TEXT is not a timestamp overload.
                    var nullable = false;
                    for (call.args, 0..) |arg, index| {
                        const actual = try self.infer(arg, depth + 1);
                        const expected: ast.ColumnType = if (index == 0) .string else .datetime;
                        const unknown = arg.* == .literal and arg.literal == .string;
                        if (actual.kind != null and actual.kind != expected and !unknown) return error.SqlUndefinedFunction;
                        nullable = nullable or actual.nullable;
                    }
                    break :blk .{ .kind = if (function == .date_trunc) .datetime else .number, .element_type = if (function == .date_part) .float64 else if (function == .extract) .numeric else null, .nullable = nullable };
                }
                if (function == .starts_with or function == .md5 or function == .soundex or function == .difference) {
                    var nullable = false;
                    for (call.args) |arg| {
                        const actual = try self.infer(arg, depth + 1);
                        if (actual.kind != null and actual.kind != .string) return error.SqlUndefinedFunction;
                        nullable = nullable or actual.nullable;
                    }
                    break :blk .{ .kind = if (function == .difference) .integer else if (function == .starts_with) .boolean else .string, .element_type = if (function == .difference) .int32 else if (function == .starts_with) .boolean else .text, .nullable = nullable };
                }
                if (function == .cosine_similarity or function == .term_coverage) {
                    const expected: ast.ColumnType = if (function == .cosine_similarity) .json else .string;
                    for (call.args) |arg| {
                        const actual = try self.infer(arg, depth + 1);
                        if (actual.kind != null and actual.kind != expected and !(arg.* == .literal and arg.literal == .string)) return error.SqlUndefinedFunction;
                    }
                    break :blk .{ .kind = .number, .element_type = .float64, .nullable = true };
                }
                if (function == .jsonb_array_length or function == .initcap) {
                    const arg = call.args[0];
                    const actual = try self.infer(arg, depth + 1);
                    const desired: ast.ColumnType = if (function == .initcap) .string else .json;
                    const unknown = arg.* == .literal and arg.literal == .string;
                    if (actual.kind != null and actual.kind != desired and !unknown) return error.SqlUndefinedFunction;
                    break :blk .{ .kind = if (function == .initcap) .string else .integer, .element_type = if (function == .initcap) .text else .int32, .nullable = actual.nullable };
                }
                if (arrayCompatibleFunction(function)) {
                    const element = try self.arrayCompatibleElement(call, function, depth);
                    break :blk .{ .kind = if (function == .array_position) .integer else .array, .element_type = if (function == .array_position or function == .array_positions) .int32 else element, .nullable = true };
                }
                if (function == .@"$like_escape") {
                    for (call.args, 0..) |arg, i| {
                        const actual = try self.infer(arg, depth + 1);
                        if (actual.kind != null and actual.kind != (if (i == 3) ast.ColumnType.boolean else .string)) return error.SqlTypeMismatch;
                    }
                    break :blk .{ .kind = .boolean, .nullable = true };
                }
                if (function == .string_to_array) {
                    for (call.args) |arg| {
                        const actual = try self.infer(arg, depth + 1);
                        if (actual.kind != null and actual.kind != .string) return error.SqlTypeMismatch;
                    }
                    break :blk .{ .kind = .array, .element_type = .text, .nullable = true };
                }
                if (function == .array_to_string) {
                    const input = try self.infer(call.args[0], depth + 1);
                    if (input.kind != null and (input.kind != .array or input.element_type == null)) return error.SqlTypeMismatch;
                    for (call.args[1..]) |arg| {
                        const actual = try self.infer(arg, depth + 1);
                        if (actual.kind != null and actual.kind != .string) return error.SqlTypeMismatch;
                    }
                    break :blk .{ .kind = .string, .nullable = true };
                }
                if (function == .@"$contains" or function == .@"$overlaps" or function == .jsonb_exists) {
                    const left = try self.infer(call.args[0], depth + 1);
                    const right = try self.infer(call.args[1], depth + 1);
                    if (left.kind != null) if (ranges.kindFromType(left.kind.?)) |range_kind| {
                        if (right.kind != left.kind) {
                            if (function != .@"$contains") return error.SqlUndefinedOperator;
                            const endpoint = rangeEndpointType(range_kind);
                            const unknown = call.args[1].* == .literal and call.args[1].literal == .string;
                            if (right.kind != null and !unknown) {
                                if (endpoint.kind == .number) {
                                    if (right.kind != .number or right.element_type != .numeric) return error.SqlUndefinedOperator;
                                } else if (right.kind != .datetime or (right.temporal_kind orelse .timestamp_tz) != endpoint.temporal_kind) return error.SqlUndefinedOperator;
                            }
                        }
                        break :blk .{ .kind = .boolean, .element_type = .boolean, .nullable = left.nullable or right.nullable };
                    };
                    if (function == .jsonb_exists) {
                        if ((left.kind != null and left.kind != .json) or (right.kind != null and right.kind != .string)) return error.SqlTypeMismatch;
                    } else {
                        const merged = try common(left, right);
                        if (merged.kind != .array and (function == .@"$overlaps" or merged.kind != .json)) return error.SqlTypeMismatch;
                        if (merged.kind == .array) try arrayOperator(left, right);
                    }
                    break :blk .{ .kind = .boolean, .nullable = left.nullable or right.nullable };
                }
                if (function == .@"$array") {
                    if (call.args.len == 0) return error.UnknownSqlArrayType;
                    var element: Type = .{};
                    var unknown_text = false;
                    for (call.args) |arg| {
                        const actual = try self.infer(arg, depth + 1);
                        // Unadorned string literals have PostgreSQL's unknown
                        // identity, unlike an explicitly typed text value.
                        if (arg.* == .literal and arg.literal == .string) {
                            unknown_text = true;
                            continue;
                        }
                        element = common(element, actual) catch |err| return if (err == error.SqlTypeMismatch) (if (element.kind == .array and actual.kind == .array) error.SqlCannotCoerce else error.SqlArrayConstructorTypeMismatch) else err;
                    }
                    if (element.kind == null and unknown_text) element.kind = .string;
                    if (element.kind == .array) break :blk .{ .kind = .array, .nullable = false, .element_type = element.element_type, .numeric_modifier = try self.commonModifier(call.args, depth) };
                    if (element.kind == .void) return error.SqlArrayTypeNotFound;
                    var kind = try arrayElementType(element.kind orelse .string);
                    if (element.kind == .number and element.element_type != null) kind = element.element_type.?;
                    if (element.kind == .integer) {
                        kind = .int16;
                        for (call.args) |arg| {
                            if (arg.* == .literal and arg.literal == .string) continue;
                            const actual = try self.infer(arg, depth + 1);
                            if (actual.kind == null) continue;
                            const width: arrays.ElementType = if (arg.* == .literal and arg.literal == .integer) (if (std.math.cast(i32, arg.literal.integer) != null) .int32 else .int64) else actual.element_type orelse .int64;
                            if (width == .int64 or (width == .int32 and kind == .int16)) kind = width;
                        }
                    }
                    break :blk .{ .kind = .array, .nullable = false, .element_type = kind, .numeric_modifier = try self.commonModifier(call.args, depth) };
                }
                if (function == .quote_ident or function == .has_schema_privilege or function == .pg_get_serial_sequence or function == .col_description) {
                    for (call.args) |arg| {
                        const ty = try self.infer(arg, depth + 1);
                        if (ty.kind != null and ty.kind != (if (function == .col_description) ast.ColumnType.integer else .string)) return error.SqlUndefinedFunction;
                    }
                    break :blk if (function == .has_schema_privilege) .{ .kind = .boolean, .nullable = true } else .{ .kind = .string, .element_type = .text, .nullable = true };
                }
                if (function == .current_schemas) {
                    const include_implicit = try self.infer(call.args[0], depth + 1);
                    if (include_implicit.kind != null and include_implicit.kind != .boolean) return error.SqlUndefinedFunction;
                    break :blk .{ .kind = .array, .element_type = .text, .nullable = include_implicit.nullable };
                }
                if (function == .@"$series_step") {
                    for (call.args) |arg| {
                        const input = try self.infer(arg, depth + 1);
                        if (input.kind != null and input.kind != .integer) return error.SqlTypeMismatch;
                    }
                    break :blk .{ .kind = .integer, .element_type = .int64, .nullable = true };
                }
                if (function == .@"$array_subscript") {
                    const input = try self.infer(call.args[0], depth + 1);
                    if (input.kind != .array or input.element_type == null) return error.SqlTypeMismatch;
                    for (call.args[1..]) |index| {
                        const actual = try self.infer(index, depth + 1);
                        if (actual.kind != null and !numeric(actual.kind)) return error.SqlTypeMismatch;
                    }
                    break :blk .{ .kind = ast.scalarTypeOf(input.element_type.?), .element_type = input.element_type, .numeric_modifier = input.numeric_modifier, .nullable = true };
                }
                if (function == .@"$array_quantified" or function == .cardinality or function == .array_ndims or function == .array_length or function == .array_lower or function == .array_upper) {
                    const array_index: usize = if (function == .@"$array_quantified") 1 else 0;
                    const input = try self.infer(call.args[array_index], depth + 1);
                    if (input.kind != .array or input.element_type == null) return error.SqlTypeMismatch;
                    for (call.args, 0..) |arg, i| {
                        if (i == array_index) continue;
                        const actual = try self.infer(arg, depth + 1);
                        const desired: ast.ColumnType = if (function == .@"$array_quantified") (if (i == 0) ast.scalarTypeOf(input.element_type.?) else if (i == 2) .integer else .boolean) else .integer;
                        if (actual.kind != null and actual.kind != desired and !(numeric(actual.kind) and numeric(desired))) return error.SqlTypeMismatch;
                    }
                    // PostgreSQL array dimensions, bounds and cardinality are
                    // int4. Retain that width so SUM(array_length(...)) widens
                    // to int8, rather than accidentally choosing NUMERIC.
                    break :blk .{ .kind = if (function == .@"$array_quantified") .boolean else .integer, .element_type = if (function == .@"$array_quantified") .boolean else .int32, .nullable = true };
                }
                if (function == .jsonb_exists_any or function == .jsonb_exists_all) {
                    var nullable = false;
                    for (call.args, 0..) |arg, i| {
                        const actual = try self.infer(arg, depth + 1);
                        const desired: ast.ColumnType = if (i == 0) .json else .array;
                        if (actual.kind != null and actual.kind != desired and !(arg.* == .literal and arg.literal == .string)) return error.SqlUndefinedFunction;
                        if (i == 1 and actual.kind == .array and actual.element_type != .text) return error.SqlUndefinedFunction;
                        nullable = nullable or actual.nullable;
                    }
                    break :blk .{ .kind = .boolean, .nullable = nullable };
                }
                if (function == .@"$document_patch") {
                    for (call.args) |arg| {
                        const actual = try self.infer(arg, depth + 1);
                        if (actual.kind != null and actual.kind != .json and !(arg.* == .literal and arg.literal == .string)) return error.SqlUndefinedFunction;
                    }
                    break :blk .{ .kind = .json, .element_type = .jsonb, .nullable = true };
                }
                if (function == .jsonb_set) {
                    for (call.args, 0..) |arg, i| {
                        const actual = try self.infer(arg, depth + 1);
                        const desired: ast.ColumnType = if (i == 1) .array else if (i == 3) .boolean else .json;
                        if (actual.kind != null and actual.kind != desired and !(i < 3 and arg.* == .literal and arg.literal == .string)) return error.SqlTypeMismatch;
                        if (i == 1 and actual.kind == .array and actual.element_type != .text) return error.SqlTypeMismatch;
                    }
                    break :blk .{ .kind = .json, .nullable = true };
                }
                for (call.args) |arg| if ((try self.infer(arg, depth + 1)).kind == .array) {
                    switch (function) {
                        .coalesce, .nullif, .greatest, .least, .@"$single", .@"$array_pattern_quantified" => {},
                        // PostgreSQL has these array overloads, but they need
                        // lossless array-to-JSON/text conversion, not .value
                        // (which intentionally remains JSON null for arrays).
                        .to_jsonb, .jsonb_build_object, .concat, .concat_ws => return error.UnsupportedSqlShape,
                        .sqrt => return error.SqlUndefinedFunction,
                        else => return error.SqlTypeMismatch,
                    }
                };
                if (function.decisionDescriptor()) |desc| {
                    for (call.args, 0..) |arg, i| {
                        const actual = try self.infer(arg, depth + 1);
                        if (i > 0 and !statementConstant(arg)) return error.UnsupportedSqlShape;
                        const schema_arg = (function == .ai_decide and i == 1) or ((function == .ai_choice or function == .ai_score) and i == 2);
                        // Evidence may be JSONB messages; question schemas retain
                        // their existing JSON overload. Other arguments stay text.
                        if (actual.kind != null and actual.kind != .string and !((i == 0 or schema_arg) and actual.kind == .json)) return error.SqlTypeMismatch;
                    }
                    break :blk .{ .kind = switch (desc.result) {
                        .json => .json,
                        .string => .string,
                        .number => .number,
                    }, .nullable = true };
                }

                if (function == .@"$current_user") break :blk .{ .kind = .string, .nullable = false };
                if (function == .auth_attribute) {
                    const name = call.args[0];
                    if (name.* != .literal or name.literal != .string or !std.mem.eql(u8, name.literal.string, "tenant_id")) return error.UnsupportedSqlShape;
                    break :blk .{ .kind = .string, .nullable = false };
                }
                if (function == .current_setting) {
                    const name = call.args[0];
                    if (name.* != .literal or name.literal != .string) return error.UnsupportedSqlShape;
                    break :blk .{ .kind = .string, .nullable = false };
                }
                if (function == .@"$pattern_quantified" or function == .@"$array_pattern_quantified") {
                    for (call.args, 0..) |arg, index| {
                        const actual = try self.infer(arg, depth + 1);
                        const required: ast.ColumnType = if (index == 0) .string else if (index == 1) (if (function == .@"$array_pattern_quantified") .array else .json) else .boolean;
                        if (function == .@"$array_pattern_quantified" and index == 1 and actual.kind == .array) {
                            if (actual.element_type != .text) return error.SqlUndefinedOperator;
                            continue;
                        }
                        if (actual.kind != null and actual.kind != required) return error.SqlTypeMismatch;
                    }
                    break :blk .{ .kind = .boolean, .nullable = true };
                }
                var merged: Type = .{};
                if ((function == .round or function == .trunc) and call.args.len == 2) {
                    const value = try self.infer(call.args[0], depth + 1);
                    const scale = try self.infer(call.args[1], depth + 1);
                    const unknown_value = call.args[0].* == .literal and call.args[0].literal == .string;
                    const unknown_scale = call.args[1].* == .literal and call.args[1].literal == .string;
                    if (value.kind != null and !unknown_value and (!numeric(value.kind) or (value.element_type != null and builtin_cast.floating(value.element_type.?)))) return error.SqlUndefinedFunction;
                    if (scale.kind != null and !unknown_scale and (scale.kind != .integer or (scale.element_type != null and scale.element_type != .int16 and scale.element_type != .int32))) return error.SqlUndefinedFunction;
                    break :blk .{ .kind = .number, .element_type = .numeric, .nullable = value.nullable or scale.nullable };
                }
                if (regexFunction(function)) |regex| {
                    const replace_start = function == .regexp_replace and (call.args.len > 4 or (call.args.len == 4 and (try self.infer(call.args[3], depth + 1)).kind == .integer));
                    var nullable = function == .regexp_substr;
                    for (call.args, 0..) |arg, i| {
                        const actual = try self.infer(arg, depth + 1);
                        const desired: ast.ColumnType = if (regex_functions.argument(regex, call.args.len, i, replace_start) == .integer) .integer else .string;
                        const unknown = arg.* == .literal and arg.literal == .string;
                        if (actual.kind != null and actual.kind != desired and !unknown) return error.SqlUndefinedFunction;
                        if (desired == .integer and actual.kind == .integer) {
                            if (arg.* == .literal and arg.literal == .integer) {
                                if (std.math.cast(i32, arg.literal.integer) == null) return error.SqlUndefinedFunction;
                            } else if (actual.element_type != null and actual.element_type != .int16 and actual.element_type != .int32) return error.SqlUndefinedFunction;
                        }
                        nullable = nullable or actual.nullable;
                    }
                    break :blk .{ .kind = switch (regex) {
                        .regexp_like => .boolean,
                        .regexp_count, .regexp_instr => .integer,
                        else => .string,
                    }, .element_type = switch (regex) {
                        .regexp_like => .boolean,
                        .regexp_count, .regexp_instr => .int32,
                        else => .text,
                    }, .nullable = nullable };
                }
                if (function == .mod) for (call.args) |arg| {
                    const actual = try self.infer(arg, depth + 1);
                    // mod has integer/NUMERIC overloads, never float4/float8.
                    // Do not silently substitute fmod for PostgreSQL binding.
                    if (actual.kind == .number and actual.element_type != .numeric) return error.SqlUndefinedFunction;
                };
                if (function == .nullif) try arrayOperator(try self.infer(call.args[0], depth + 1), try self.infer(call.args[1], depth + 1));
                if (function == .coalesce or function == .nullif or function == .greatest or function == .least) {
                    for (call.args) |arg| {
                        const actual = try self.infer(arg, depth + 1);
                        if (actual.kind == .enumeration) merged = if (merged.kind == null) actual else try common(merged, actual);
                    }
                }
                var common_started = merged.kind != null;
                switch (function) {
                    .@"$single" => merged = try self.infer(call.args[0], depth + 1),
                    .coalesce, .nullif, .greatest, .least, .abs, .ceil, .floor, .round, .trunc, .sign, .sqrt, .power, .mod => for (call.args) |arg| {
                        if (merged.kind == .enumeration and uuidTextOperand(arg)) {
                            merged = merged.baseType();
                            continue;
                        }
                        const actual = try self.infer(arg, depth + 1);
                        if (function == .nullif and actual.kind == .void) return error.SqlUndefinedFunction;
                        merged = if (!common_started) actual else try common(merged, actual);
                        common_started = true;
                    },
                    else => for (call.args) |arg| {
                        _ = try self.infer(arg, depth + 1);
                    },
                }
                if ((function == .greatest or function == .least) and merged.kind == .void) return error.SqlUndefinedFunction;
                if (function == .nullif) {
                    const left = try self.infer(call.args[0], depth + 1);
                    const right = try self.infer(call.args[1], depth + 1);
                    if (numeric(left.kind) and numeric(right.kind)) {
                        // NULLIF returns the equality operator's first operand,
                        // rather than the CASE/COALESCE common result domain.
                        merged = left;
                        const left_floating = left.kind == .number and (left.element_type == null or builtin_cast.floating(left.element_type.?));
                        const right_floating = right.kind == .number and (right.element_type == null or builtin_cast.floating(right.element_type.?));
                        if (!left_floating and right_floating) {
                            merged.kind = .number;
                            merged.element_type = .float64;
                        } else if (left.kind == .integer and right.element_type == .numeric) {
                            merged.kind = .number;
                            merged.element_type = .numeric;
                        }
                    }
                }
                // These constructs select their own result type before an
                // enclosing expression can supply a coercion context.
                if (merged.kind == null) switch (function) {
                    .coalesce, .nullif, .greatest, .least => merged.kind = .string,
                    else => {},
                };
                if (function == .sqrt and merged.kind != null and !numeric(merged.kind)) {
                    const arg = call.args[0];
                    if (arg.* != .literal or arg.literal != .string) return error.SqlUndefinedFunction;
                    merged = .{ .kind = .number, .element_type = .float64 };
                }
                if (function == .abs or function == .ceil or function == .floor or function == .round or function == .trunc or function == .sign or function == .sqrt or function == .power or function == .mod) {
                    if (merged.kind != null and !numeric(merged.kind)) return error.SqlTypeMismatch;
                }
                switch (function) {
                    .ceil, .floor, .round, .trunc, .sign, .sqrt => if (merged.element_type != .numeric) {
                        // PostgreSQL has NUMERIC and double-precision overloads,
                        // not integer or real overloads, for these functions.
                        merged.kind = .number;
                        merged.element_type = .float64;
                    },
                    else => {},
                }
                break :blk .{ .element_type = switch (function) {
                    .power, .date_part => .float64,
                    .sqrt => merged.element_type,
                    .length, .octet_length, .bit_length, .strpos, .ascii => .int32,
                    .starts_with => .boolean,
                    .to_jsonb, .jsonb_build_object => .jsonb,
                    .date_bin, .date_trunc, .to_timestamp => null,
                    .coalesce, .nullif, .greatest, .least, .abs, .ceil, .floor, .round, .trunc, .sign, .mod, .@"$single" => merged.element_type,
                    else => .text,
                }, .kind = switch (function) {
                    .to_jsonb, .jsonb_build_object => .json,
                    .length, .octet_length, .bit_length, .strpos, .ascii => .integer,
                    .starts_with, .@"$pattern_quantified" => .boolean,
                    .sqrt, .power, .date_part => .number,
                    .date_bin, .date_trunc, .to_timestamp => .datetime,
                    .coalesce, .nullif, .greatest, .least, .abs, .ceil, .floor, .round, .trunc, .sign, .mod, .@"$single" => merged.kind,
                    else => .string,
                }, .domain_binding = switch (function) {
                    .coalesce, .greatest, .least, .@"$single" => merged.domain_binding,
                    else => null,
                }, .enum_view = switch (function) {
                    .coalesce, .nullif, .greatest, .least, .@"$single" => merged.enum_view,
                    else => null,
                }, .temporal_kind = switch (function) {
                    .coalesce, .nullif, .greatest, .least, .@"$single" => merged.temporal_kind,
                    else => null,
                }, .numeric_modifier = switch (function) {
                    .coalesce, .greatest, .least => try self.commonModifier(call.args, depth),
                    .nullif, .@"$single" => if (merged.element_type == .numeric)
                        (try self.infer(call.args[0], depth + 1)).numeric_modifier
                    else
                        null,
                    else => null,
                }, .nullable = function != .concat and function != .jsonb_build_object };
            },
            .case_when => |case| blk: {
                var enum_domain: Type = .{};
                if (self.enum_inputs) for (case.branches) |branch| {
                    const actual = try self.infer(branch.value, depth + 1);
                    if (actual.kind == .enumeration) enum_domain = if (enum_domain.kind == null) actual else try common(enum_domain, actual);
                };
                if (self.enum_inputs) if (case.otherwise) |other| {
                    const actual = try self.infer(other, depth + 1);
                    if (actual.kind == .enumeration) enum_domain = if (enum_domain.kind == null) actual else try common(enum_domain, actual);
                };
                var merged: Type = if (case.otherwise) |other| if (enum_domain.kind == .enumeration and uuidTextOperand(other)) enum_domain.baseType() else if (enum_domain.kind == .enumeration) try common(enum_domain, try self.infer(other, depth + 1)) else try self.infer(other, depth + 1) else enum_domain.baseType();
                var modifier = merged.numeric_modifier;
                for (case.branches) |branch| {
                    const condition = try self.infer(branch.condition, depth + 1);
                    if (condition.kind != null and condition.kind != .boolean) return error.SqlTypeMismatch;
                    const actual = try self.infer(branch.value, depth + 1);
                    if (!@import("../common/sql_builtin_type.zig").NumericModifier.eql(modifier, actual.numeric_modifier)) modifier = null;
                    if (merged.kind == .enumeration and uuidTextOperand(branch.value)) {
                        merged = merged.baseType();
                        continue;
                    }
                    merged = try common(merged, actual);
                }
                if (merged.kind == null) merged.kind = .string;
                merged.numeric_modifier = modifier;
                break :blk merged;
            },
            .in_list => |list| blk: {
                var merged = try self.infer(list.operand, depth + 1);
                for (list.values) |item| {
                    const item_type = try self.infer(item, depth + 1);
                    if (merged.kind == .void or item_type.kind == .void) return error.SqlUndefinedFunction;
                    try arrayOperator(merged, item_type);
                    merged = enumUnknownOperandDomain(merged, item_type, list.operand, item) orelse try common(merged, item_type);
                }
                break :blk .{ .kind = .boolean, .nullable = merged.nullable };
            },
        };
        try self.inferred.put(self.index_allocator orelse self.alloc, expression, result);
        return result;
    }

    /// An explicit constructor cast resolves/coerces its elements directly,
    /// before independent child defaults (notably NULL/text) are selected.
    fn typeArrayConstructors(self: *Binder, expression: *const ast.Scalar, element: arrays.ElementType, depth: usize) anyerror!void {
        if (depth >= self.limits.depth) return error.SqlProgramLimitExceeded;
        if (expression.* != .call or !std.mem.eql(u8, expression.call.name, "$array")) return;
        if (self.inferred.count() >= self.limits.nodes) return error.SqlProgramLimitExceeded;
        for (expression.call.args) |arg| {
            try self.typeArrayConstructors(arg, element, depth + 1);
            const actual = try self.infer(arg, depth + 1);
            if (actual.kind) |kind| {
                const source = actual.element_type orelse try arrayElementType(kind);
                if (!builtin_cast.allowed(source, element)) return error.SqlCannotCoerce;
                if (kind == .number and actual.element_type == null and (builtin_cast.integral(element) or element == .text)) return error.UnsupportedSqlShape;
            }
        }
        try self.explicit_arrays.put(self.alloc, expression, element);
        try self.inferred.put(self.index_allocator orelse self.alloc, expression, .{ .kind = .array, .nullable = false, .element_type = element });
    }

    fn compile(self: *Binder, expression: *const ast.Scalar, expected: ?ast.ColumnType, depth: usize) anyerror!u32 {
        return self.compileArrayContext(expression, expected, null, depth);
    }

    fn canResolveCallable(self: *const Binder, name: []const u8, err: anyerror) bool {
        if (finalCatalogMiss(name, err)) return false;
        return err != error.SqlUndefinedFunction or self.limits.routines != null or
            (self.limits.invocation != null and self.limits.invocation.?.routine_resolver != null);
    }

    fn resolveCallable(self: *Binder, name: []const u8, args: []const *const ast.Scalar, operator: bool, depth: usize) !*const @import("routine_bindings.zig").Resolved {
        const routines = @import("routine_bindings.zig");
        const resolver = self.limits.routines orelse (if (self.limits.invocation) |invocation| invocation.routine_resolver else null) orelse return error.UnsupportedSqlShape;
        if (args.len > routines.max_arguments or depth > self.limits.depth) return error.SqlProgramLimitExceeded;
        var inputs: [routines.max_arguments]routines.Argument = undefined;
        for (args, inputs[0..args.len]) |arg, *input| {
            input.* = .{ .type = try self.infer(arg, depth + 1), .unknown_literal = arg.* == .literal and (arg.literal == .string or arg.literal == .null) };
            // PostgreSQL gives unsuffixed integer constants the narrowest int4
            // or int8 domain that holds their value. Rows retain their declared
            // domain; only an actual literal participates in this defaulting.
            if (arg.* == .literal and arg.literal == .integer) input.type.element_type = if (std.math.cast(i32, arg.literal.integer) != null) .int32 else .int64;
        }
        const resolve = if (operator) resolver.resolve_operator orelse return error.SqlUndefinedOperator else resolver.resolve;
        const bound = try resolve(resolver.ptr, self.alloc, name, inputs[0..args.len]);
        if (bound.id == 0 or bound.generation == 0 or bound.arguments.len != args.len or bound.output.kind == null) return error.InvalidSqlProgram;
        return bound;
    }

    fn catalogCast(self: *Binder, key: *const ast.Scalar, source: Type, target: Type, context: @import("../system_catalog/casts.zig").Context) !?*const @import("routine_bindings.zig").Resolved {
        if (source.kind == null or target.kind == null) return null;
        const resolver = self.limits.routines orelse (if (self.limits.invocation) |invocation| invocation.routine_resolver else null) orelse return null;
        const lookup = resolver.resolve_cast orelse return null;
        const canonical_source = try normalizeParameterType(source);
        const canonical_target = try normalizeParameterType(target);
        if (target.numeric_modifier == null and canonical_source.kind == canonical_target.kind and canonical_source.element_type == canonical_target.element_type and canonical_source.temporal_kind == canonical_target.temporal_kind) return null;
        const cache = key.* == .cast and key.cast.context == context and key.cast.type == target.kind and key.cast.element_type == target.element_type and key.cast.temporal_kind == target.temporal_kind;
        if (cache) if (self.cast_functions.get(key)) |entry| return entry;
        const function = try lookup(resolver.ptr, self.alloc, canonical_source, canonical_target, context);
        if (function) |bound| {
            if (bound.arguments.len == 0 or bound.arguments.len > 3 or bound.output.kind != canonical_target.kind or bound.output.element_type != canonical_target.element_type or bound.output.temporal_kind != canonical_target.temporal_kind) return error.InvalidSqlProgram;
        }
        if (cache) try self.cast_functions.put(self.alloc, key, function);
        return function;
    }
    fn emitCastCall(self: *Binder, function: *const @import("routine_bindings.zig").Resolved, operand: u32, context: @import("../system_catalog/casts.zig").Context, modifier: ?@import("../common/sql_builtin_type.zig").NumericModifier) !u32 {
        if (function.arguments.len == 0 or function.arguments.len > 3 or self.instructions.items.len + function.arguments.len > self.limits.nodes) return error.SqlProgramLimitExceeded;
        const args = try self.alloc.alloc(u32, function.arguments.len);
        args[0] = operand;
        if (args.len >= 2) {
            args[1] = @intCast(self.instructions.items.len);
            const typmod: i64 = if (modifier) |value| try value.postgres() else -1;
            try self.instructions.append(self.alloc, .{ .type = .{ .kind = .integer, .element_type = .int32, .nullable = false }, .operation = .{ .literal = .{ .integer = typmod } } });
        }
        if (args.len >= 3) {
            args[2] = @intCast(self.instructions.items.len);
            try self.instructions.append(self.alloc, .{ .type = .{ .kind = .boolean, .element_type = .boolean, .nullable = false }, .operation = .{ .literal = .{ .bool = context == .explicit } } });
        }
        const result: u32 = @intCast(self.instructions.items.len);
        self.uses_nested_effects = self.uses_nested_effects or function.program.externalEffects();
        self.uses_nested_ordered_effects = self.uses_nested_ordered_effects or function.program.orderedEffects();
        self.uses_advisory = self.uses_advisory or function.program.uses_advisory;
        try self.instructions.append(self.alloc, .{ .type = function.output, .operation = .{ .call = .{ .function = .@"$routine", .args = args, .routine = function } } });
        return result;
    }

    fn arrayChildren(self: *const Binder, args: []const *const ast.Scalar) bool {
        for (args) |arg| if (self.inferred.get(arg)) |kind| {
            if (kind.kind == .array) return true;
        };
        return false;
    }

    fn compileOperatorOperand(self: *Binder, expression: *const ast.Scalar, domain: Type, depth: usize) anyerror!u32 {
        if (domain.enum_view) |view| {
            if (domain.kind != .enumeration) return error.InvalidSqlProgram;
            const unknown = expression.* == .literal and (expression.literal == .string or expression.literal == .null or expression.literal == .parameter);
            if (expression.* == .literal and expression.literal == .parameter) {
                const slot = expression.literal.parameter - 1;
                if (self.parameters[slot].kind == null or (!self.typed_parameters and self.parameters[slot].kind == .enumeration and self.parameters[slot].enum_view == null)) {
                    self.parameters[slot] = domain;
                    // Column NOT NULL constrains stored rows, not the enum
                    // input type. WHERE required_enum = $1 must accept NULL.
                    self.parameters[slot].nullable = true;
                } else {
                    _ = common(self.parameters[slot], domain) catch return error.ConflictingSqlParameterTypes;
                }
            }
            const source = try self.infer(expression, depth + 1);
            if (!unknown) _ = try common(source, domain);
            const index = try self.compileArrayContext(expression, if (unknown) null else domain.kind, null, depth + 1);
            if (self.instructions.items.len >= self.limits.nodes) return error.SqlProgramLimitExceeded;
            const result: u32 = @intCast(self.instructions.items.len);
            try self.instructions.append(self.alloc, .{ .type = domain, .input_function = expression.* == .literal and expression.literal == .string, .operation = .{ .cast = .{ .operand = index, .type = .enumeration, .enum_view = view } } });
            return result;
        }
        if (domain.kind == .json and expression.* == .literal and expression.literal == .string) {
            // PostgreSQL unknown literals use the selected operator's input
            // function. Keep the cast explicit so bounded constant preparation
            // parses it once, rather than retaining a text-valued JSON impostor.
            const cast = try self.alloc.create(ast.Scalar);
            cast.* = .{ .cast = .{ .operand = expression, .type = .json, .element_type = .jsonb } };
            return self.compileArrayContext(cast, .json, .jsonb, depth + 1);
        }
        return self.compileArrayContext(expression, domain.kind, domain.element_type, depth);
    }

    fn compileArrayContext(self: *Binder, expression: *const ast.Scalar, expected: ?ast.ColumnType, array_element: ?arrays.ElementType, depth: usize) anyerror!u32 {
        return self.compileTypedContext(expression, expected, array_element, null, depth);
    }

    /// Keep call-specific scratch off the recursive dispatch frame. Cast and
    /// literal nodes must not pay for every overload's Debug stack storage.
    fn compileCallOperation(self: *Binder, expression: *const ast.Scalar, kind: Type, depth: usize) anyerror!@FieldType(Instruction, "operation") {
        const call = expression.call;
        return blk: {
            if (call.aggregate != null) return error.SqlGroupingError;
            if (std.mem.eql(u8, call.name, "$validate")) {
                // Discarded EXISTS projections still bind names, types,
                // functions and parameters. Their code and column reads
                // must not become runtime dependencies of the count.
                var scratch = std.heap.ArenaAllocator.init(self.alloc);
                defer scratch.deinit();
                var validator: Binder = .{
                    .alloc = scratch.allocator(),
                    .columns = self.columns,
                    .limits = self.limits,
                    .names = self.names,
                    .parameters = self.parameters,
                    .typed_parameters = self.typed_parameters,
                    .parameter_count = self.parameter_count,
                    .allow_unresolved = self.allow_unresolved,
                };
                for (call.args) |arg| _ = try validator.compile(arg, null, depth + 1);
                self.parameters = validator.parameters;
                self.parameter_count = validator.parameter_count;
                break :blk .{ .literal = .{ .integer = 1 } };
            }
            if (std.mem.eql(u8, call.name, "version"))
                break :blk .{ .literal = .{ .string = postgres_version_banner } };
            // Antfly's distributed storage recovery is independent of
            // PostgreSQL physical standby mode, which pgwire never enters.
            if (std.mem.eql(u8, call.name, "pg_is_in_recovery"))
                break :blk .{ .literal = .{ .bool = false } };
            if (std.mem.eql(u8, call.name, "pg_last_wal_receive_lsn"))
                break :blk .{ .literal = .null };
            if (std.mem.eql(u8, call.name, "pg_get_expr")) {
                const first = try self.compile(call.args[0], .string, depth + 1);
                const second = try self.compile(call.args[1], .integer, depth + 1);
                // The compatibility catalog uses SQL text for adbin.
                // Retain strict NULL propagation for a missing definition.
                const args = try self.alloc.dupe(u32, &.{ first, second });
                break :blk .{ .call = .{ .function = .pg_get_expr, .args = args } };
            }
            if (isDatabaseNameFunction(call.name)) {
                if (self.allow_unresolved) break :blk .{ .literal = .{ .string = "" } };
                const view = self.settings orelse return error.SettingCatalogUnavailable;
                const value = view.scope.database;
                break :blk .{ .literal = .{ .string = try self.alloc.dupe(u8, value) } };
            }
            if (pgHasRole(call.name)) {
                const principal = if (self.allow_unresolved) "" else (self.settings orelse return error.SettingCatalogUnavailable).scope.principal;
                const role = try self.infer(call.args[1], depth + 1);
                const name_literal = try self.alloc.create(ast.Scalar);
                name_literal.* = .{ .literal = .{ .string = try self.alloc.dupe(u8, principal) } };
                const role_literal = try self.alloc.create(ast.Scalar);
                role_literal.* = if (role.kind == .integer) .{ .literal = .{ .integer = postgresRoleOid(principal) } } else name_literal.*;
                const is_user = try self.alloc.create(ast.Scalar);
                is_user.* = .{ .binary = .{ .op = .eq, .left = call.args[0], .right = name_literal } };
                const is_role = try self.alloc.create(ast.Scalar);
                is_role.* = .{ .binary = .{ .op = .eq, .left = call.args[1], .right = role_literal } };
                break :blk .{ .binary = .{ .op = .@"and", .left = try self.compile(is_user, .boolean, depth + 1), .right = try self.compile(is_role, .boolean, depth + 1) } };
            }
            const function = functionId(call.name) catch |err| {
                if (!self.canResolveCallable(call.name, err)) return err;
                const routine = try self.resolveCallable(call.name, call.args, call.operator, depth + 1);
                self.uses_nested_effects = self.uses_nested_effects or routine.program.externalEffects();
                self.uses_nested_ordered_effects = self.uses_nested_ordered_effects or routine.program.orderedEffects();
                self.uses_advisory = self.uses_advisory or routine.program.uses_advisory;
                const args = try self.alloc.alloc(u32, call.args.len);
                for (call.args, args, routine.arguments) |arg, *out, target| {
                    const cast = try self.alloc.create(ast.Scalar);
                    cast.* = .{ .cast = .{ .operand = arg, .type = target.kind orelse return error.InvalidSqlProgram, .element_type = target.element_type, .temporal_kind = target.temporal_kind, .coercion = .function, .context = .implicit } };
                    out.* = try self.compileTypedContext(cast, target.kind, target.element_type, target.temporal_kind, depth + 1);
                }
                break :blk .{ .call = .{ .function = .@"$routine", .args = args, .routine = routine } };
            };
            if (function.advisoryEffect() != null) {
                const args = try self.alloc.alloc(u32, call.args.len);
                for (call.args, args) |arg, *out| {
                    const coercion = try self.alloc.create(ast.Scalar);
                    coercion.* = .{ .cast = .{ .operand = arg, .type = .integer, .element_type = if (call.args.len == 2) .int32 else .int64, .coercion = .function, .context = .implicit } };
                    out.* = try self.compileTypedContext(coercion, .integer, coercion.cast.element_type, null, depth + 1);
                }
                break :blk .{ .call = .{ .function = function, .args = args } };
            }
            if (function.sequenceEffect() != null) {
                try validateFunctionArity(function, call.args.len);
                const args = try self.alloc.alloc(u32, call.args.len);
                for (call.args, args, 0..) |arg, *out, ordinal| {
                    const expected_kind: ast.ColumnType = if (ordinal == 0) .string else if (ordinal == 1) .integer else .boolean;
                    const coercion = try self.alloc.create(ast.Scalar);
                    coercion.* = .{ .cast = .{ .operand = arg, .type = expected_kind, .element_type = if (ordinal == 0) .text else if (ordinal == 1) .int64 else .boolean, .coercion = .function, .context = .implicit } };
                    out.* = try self.compileTypedContext(coercion, expected_kind, coercion.cast.element_type, null, depth + 1);
                }
                break :blk .{ .call = .{ .function = function, .args = args } };
            }

            if (function == .auth_attribute) {
                // The only admitted argument is a static tenant_id. Store
                // the opcode, never the binding user's value, in the catalog.
                if (call.args.len != 1 or call.args[0].* != .literal or call.args[0].literal != .string or
                    !std.mem.eql(u8, call.args[0].literal.string, "tenant_id")) return error.UnsupportedSqlShape;
                // SQL syntax analysis runs before any caller is bound.
                // Keep the symbolic opcode through that pass. Only the
                // evaluator may resolve it against the verified claim.
                break :blk .{ .call = .{ .function = function, .args = &.{} } };
            }
            if (function == .@"$current_user") {
                if (self.allow_unresolved) break :blk .{ .literal = .{ .string = "" } };
                _ = self.settings orelse return error.SettingCatalogUnavailable;
                break :blk .{ .call = .{ .function = function, .args = &.{} } };
            }
            if (function == .current_setting) {
                if (self.allow_unresolved) break :blk .{ .literal = .{ .string = "" } };
                const view = self.settings orelse return error.SettingCatalogUnavailable;
                if (call.args[0].* != .literal or call.args[0].literal != .string) return error.UnsupportedSqlShape;
                const resolved = try view.resolve(call.args[0].literal.string);
                break :blk .{ .call = .{ .function = function, .args = &.{}, .setting_identity = resolved.identity } };
            }
            const args = try self.alloc.alloc(u32, call.args.len);
            const ranges = @import("range/value.zig");
            if (rangeConstructor(function)) |range_kind| {
                const endpoint = rangeEndpointType(range_kind);
                for (call.args, args, 0..) |arg, *out, i| {
                    if (i == 2) {
                        out.* = try self.compile(arg, .string, depth + 1);
                        continue;
                    }
                    const cast = try self.alloc.create(ast.Scalar);
                    cast.* = .{ .cast = .{ .operand = arg, .type = endpoint.kind.?, .element_type = endpoint.element_type, .temporal_kind = endpoint.temporal_kind, .coercion = .function, .context = .implicit } };
                    out.* = try self.compileTypedContext(cast, endpoint.kind, endpoint.element_type, endpoint.temporal_kind, depth + 1);
                }
                break :blk .{ .call = .{ .function = function, .args = args } };
            }
            if (rangeInformation(function) or function == .lower or function == .upper or function == .@"$contains" or function == .@"$overlaps") {
                const input = try self.infer(call.args[0], depth + 1);
                if (input.kind != null) if (ranges.kindFromType(input.kind.?)) |range_kind| {
                    args[0] = try self.compileTypedContext(call.args[0], input.kind, null, null, depth + 1);
                    if (call.args.len == 2) {
                        const other = try self.infer(call.args[1], depth + 1);
                        const unknown = other.kind == null or (call.args[1].* == .literal and call.args[1].literal == .string);
                        if (other.kind == input.kind) args[1] = try self.compileTypedContext(call.args[1], input.kind, null, null, depth + 1) else if (unknown) {
                            // PostgreSQL's binary operator resolution first
                            // tries the known peer's type for an unknown
                            // operand. Containment therefore selects range
                            // containment, not the subtype-point overload.
                            const cast = try self.alloc.create(ast.Scalar);
                            cast.* = .{ .cast = .{ .operand = call.args[1], .type = input.kind.? } };
                            args[1] = try self.compileTypedContext(cast, input.kind, null, null, depth + 1);
                        } else {
                            const endpoint = rangeEndpointType(range_kind);
                            const cast = try self.alloc.create(ast.Scalar);
                            cast.* = .{ .cast = .{ .operand = call.args[1], .type = endpoint.kind.?, .element_type = endpoint.element_type, .temporal_kind = endpoint.temporal_kind, .coercion = .function, .context = .implicit } };
                            args[1] = try self.compileTypedContext(cast, endpoint.kind, endpoint.element_type, endpoint.temporal_kind, depth + 1);
                        }
                    }
                    break :blk .{ .call = .{ .function = function, .args = args } };
                };
            }
            if ((function == .round or function == .trunc) and call.args.len == 2) {
                for (call.args, args, 0..) |arg, *out, i| {
                    const target: arrays.ElementType = if (i == 0) .numeric else .int32;
                    const desired: ast.ColumnType = if (i == 0) .number else .integer;
                    const coercion = try self.alloc.create(ast.Scalar);
                    coercion.* = .{ .cast = .{ .operand = arg, .type = desired, .element_type = target } };
                    out.* = try self.compileArrayContext(coercion, desired, target, depth + 1);
                }
                break :blk .{ .call = .{ .function = function, .args = args } };
            }
            if (regexFunction(function)) |regex| {
                const replace_start = function == .regexp_replace and (call.args.len > 4 or (call.args.len == 4 and (try self.infer(call.args[3], depth + 1)).kind == .integer));
                for (call.args, args, 0..) |arg, *out, i| {
                    const integer = regex_functions.argument(regex, call.args.len, i, replace_start) == .integer;
                    const desired: ast.ColumnType = if (integer) .integer else .string;
                    const element: arrays.ElementType = if (integer) .int32 else .text;
                    if (integer and arg.* == .literal and arg.literal == .string) {
                        const coercion = try self.alloc.create(ast.Scalar);
                        coercion.* = .{ .cast = .{ .operand = arg, .type = .integer, .element_type = .int32 } };
                        out.* = try self.compileArrayContext(coercion, desired, element, depth + 1);
                    } else out.* = try self.compileArrayContext(arg, desired, element, depth + 1);
                }
                break :blk .{ .call = .{ .function = function, .args = args } };
            }
            if (kind.element_type == .float64) switch (function) {
                .ceil, .floor, .round, .trunc, .sign, .sqrt => {
                    const coercion = try self.alloc.create(ast.Scalar);
                    coercion.* = .{ .cast = .{ .operand = call.args[0], .type = .number, .element_type = .float64 } };
                    args[0] = try self.compileArrayContext(coercion, .number, .float64, depth + 1);
                    break :blk .{ .call = .{ .function = function, .args = args } };
                },
                else => {},
            };
            if (arrayCompatibleFunction(function)) {
                const element = try self.arrayCompatibleElement(call, function, depth);
                for (call.args, args, 0..) |arg, *out, i| {
                    const start = function == .array_position and i == 2;
                    const target: arrays.ElementType = if (start) .int32 else element;
                    const desired: ast.ColumnType = if (arrayArgument(function, i)) .array else ast.scalarTypeOf(target);
                    const coercion = try self.alloc.create(ast.Scalar);
                    coercion.* = .{ .cast = .{ .operand = arg, .type = desired, .element_type = target } };
                    out.* = try self.compileArrayContext(coercion, desired, target, depth + 1);
                }
                break :blk .{ .call = .{ .function = function, .args = args } };
            }
            if (numeric(kind.kind) and (function == .coalesce or function == .greatest or function == .least)) {
                // Common-type selectors coerce every argument in both
                // ordinary and prepared queries. The cast remains inside
                // COALESCE's demand boundary, preserving short-circuiting.
                const target = try parameterElementType(kind);
                for (call.args, args) |arg, *out| {
                    const coercion = try self.alloc.create(ast.Scalar);
                    coercion.* = .{ .cast = .{ .operand = arg, .type = kind.kind.?, .element_type = target, .coercion = .function, .context = .implicit } };
                    out.* = try self.compileArrayContext(coercion, kind.kind, target, depth + 1);
                }
                break :blk .{ .call = .{ .function = function, .args = args } };
            }
            if (rawCipher(function) or function == .crypt or function == .gen_salt or function == .digest or function == .hmac or function == .gen_random_bytes) {
                const input = try self.pgcryptoInput(call.args, function, depth);
                for (call.args, args, 0..) |arg, *out, i| {
                    const desired: ast.ColumnType = if (function == .gen_salt and i == 1)
                        .integer
                    else if (function == .gen_random_bytes or i != call.args.len - 1)
                        input.kind.?
                    else
                        .string;
                    const element: ?arrays.ElementType = switch (desired) {
                        .integer => .int32,
                        .bytea => null,
                        else => .text,
                    };
                    if (desired != .string and arg.* == .literal and arg.literal == .string) {
                        const coercion = try self.alloc.create(ast.Scalar);
                        coercion.* = .{ .cast = .{ .operand = arg, .type = desired, .element_type = element } };
                        out.* = try self.compileArrayContext(coercion, desired, element, depth + 1);
                    } else out.* = try self.compileArrayContext(arg, desired, element, depth + 1);
                }
                break :blk .{ .call = .{ .function = function, .args = args } };
            }
            const nested_constructor = function == .@"$array" and self.arrayChildren(call.args);
            for (call.args, args, 0..) |arg, *out, i| {
                const desired: ?ast.ColumnType = switch (function) {
                    .sha224, .sha256, .sha384, .sha512 => .bytea,
                    .pgp_pub_encrypt => if (i == 1) .bytea else .string,
                    .pgp_pub_encrypt_bytea => if (i < 2) .bytea else .string,
                    .pgp_key_id, .encode, .convert, .convert_from, .pgp_sym_decrypt, .pgp_sym_decrypt_bytea, .pgp_sym_encrypt_bytea => if (i == 0) .bytea else .string,
                    .armor => if (i == 0) .bytea else .array,
                    .dearmor, .decode, .convert_to, .pgp_sym_encrypt => .string,
                    .@"$record_validate" => .json,
                    .@"$record_field" => if (i == 0) .json else if (i == 1) .string else kind.kind,
                    .@"$like_escape" => if (i == 3) .boolean else .string,
                    .string_to_array => .string,
                    .jsonb_exists => if (i == 0) .json else .string,
                    .jsonb_exists_any, .jsonb_exists_all => if (i == 0) .json else .array,
                    .jsonb_set => if (i == 1) .array else if (i == 3) .boolean else .json,
                    .@"$document_patch" => .json,
                    .@"$contains", .@"$overlaps" => (try common(try self.infer(call.args[0], depth + 1), try self.infer(call.args[1], depth + 1))).kind,
                    .array_to_string => if (i == 0) .array else .string,
                    .@"$array" => if (nested_constructor) .array else ast.scalarTypeOf(kind.element_type orelse return error.InvalidSqlProgram),
                    .@"$array_quantified" => if (i == 0) (if ((try self.infer(arg, depth + 1)).kind == .number) .number else ast.scalarTypeOf((try self.infer(call.args[1], depth + 1)).element_type.?)) else if (i == 1) .array else if (i == 2) .integer else .boolean,
                    .@"$array_subscript", .cardinality, .array_ndims, .array_length, .array_lower, .array_upper => if (i == 0) .array else .integer,
                    .ai_decide, .ai_choice, .ai_score, .ai_probability => if ((try self.infer(arg, depth + 1)).kind == .json) .json else .string,
                    .@"$single" => if (i == 0) kind.kind else .integer,
                    .@"$pattern_quantified" => if (i == 0) .string else if (i == 1) .json else .boolean,
                    .@"$array_pattern_quantified" => if (i == 0) .string else if (i == 1) .array else .boolean,
                    // An untyped argument defaults to text. Preserve a resolved
                    // bytea input so length never measures its display encoding.
                    .length, .octet_length, .bit_length => if ((try self.infer(arg, depth + 1)).kind == .bytea) .bytea else .string,
                    .lower, .upper, .trim, .ltrim, .rtrim, .replace, .starts_with, .strpos, .reverse, .translate, .ascii => .string,
                    .concat_ws => if (i == 0) .string else null,
                    .jsonb_typeof, .jsonb_array_length, .cosine_similarity => .json,
                    .term_coverage => .string,
                    .initcap, .md5, .soundex, .difference => .string,
                    .substring => if (i == 0) kind.kind else .integer,
                    .get_byte, .set_byte, .get_bit, .set_bit, .bit_count => if (i == 0) .bytea else .integer,
                    .repeat, .left, .right => if (i == 0) .string else .integer,
                    .split_part => if (i == 2) .integer else .string,
                    .overlay => if (i < 2) .string else .integer,
                    .chr => .integer,
                    .lpad, .rpad => if (i == 1) .integer else .string,
                    .date_part, .extract, .date_trunc => if (i == 0) .string else .datetime,
                    .uuid_extract_version, .uuid_extract_timestamp => .uuid,
                    .to_timestamp => .number,
                    .@"$current_timestamp", .@"$series_step" => .integer,
                    .current_schemas => .boolean,
                    .quote_ident, .pg_get_serial_sequence, .has_schema_privilege => .string,
                    .col_description => .integer,
                    .concat => null,
                    .to_jsonb, .jsonb_build_object, .value_identity, .is_missing => null,
                    .jsonb_extract_path_text, .jsonb_extract_path => if (i == 0) .json else .string,
                    .@"$json_path", .@"$json_path_text" => if (i == 0) .json else .array,
                    else => kind.kind,
                };
                const actual = try self.infer(arg, depth + 1);
                if (function == .date_bin) {
                    const identity = if (i == 0) @import("temporal/value.zig").Kind.interval else kind.temporal_kind.?;
                    if (actual.kind == null or (arg.* == .literal and arg.literal == .string)) {
                        const coercion = try self.alloc.create(ast.Scalar);
                        coercion.* = .{ .cast = .{ .operand = arg, .type = .datetime, .temporal_kind = identity, .coercion = .function, .context = .implicit } };
                        out.* = try self.compileTypedContext(coercion, .datetime, null, identity, depth + 1);
                    } else out.* = try self.compileTypedContext(arg, .datetime, null, actual.temporal_kind, depth + 1);
                    continue;
                }
                if (function == .uuidv7) {
                    const coercion = try self.alloc.create(ast.Scalar);
                    coercion.* = .{ .cast = .{ .operand = arg, .type = .datetime, .temporal_kind = .interval, .coercion = .function, .context = .implicit } };
                    out.* = try self.compileArrayContext(coercion, .datetime, null, depth + 1);
                    continue;
                }
                if ((function == .cosine_similarity or function == .jsonb_array_length or ((function == .jsonb_extract_path or function == .jsonb_extract_path_text or function == .@"$json_path" or function == .@"$json_path_text") and i == 0)) and arg.* == .literal and arg.literal == .string) {
                    const coercion = try self.alloc.create(ast.Scalar);
                    coercion.* = .{ .cast = .{ .operand = arg, .type = .json, .element_type = .jsonb } };
                    out.* = try self.compileArrayContext(coercion, .json, .jsonb, depth + 1);
                    continue;
                }
                if ((function == .@"$json_path" or function == .@"$json_path_text") and i == 1) {
                    out.* = try self.compileArrayContext(arg, .array, .text, depth + 1);
                    continue;
                }
                if (((function == .jsonb_set and i < 3) or function == .@"$document_patch" or function == .jsonb_exists_any or function == .jsonb_exists_all) and arg.* == .literal and arg.literal == .string) {
                    const coercion = try self.alloc.create(ast.Scalar);
                    const identity: ?arrays.ElementType = if (function == .@"$document_patch") .jsonb else if (i == 1) .text else null;
                    coercion.* = .{ .cast = .{ .operand = arg, .type = desired.?, .element_type = identity } };
                    out.* = try self.compileArrayContext(coercion, desired, identity, depth + 1);
                    continue;
                }
                if (function == .@"$array" and self.explicit_arrays.contains(expression) and actual.kind != null) {
                    const target = kind.element_type orelse return error.InvalidSqlProgram;
                    const coercion = try self.alloc.create(ast.Scalar);
                    coercion.* = .{ .cast = .{ .operand = arg, .type = if (nested_constructor) .array else ast.scalarTypeOf(target), .element_type = target } };
                    out.* = try self.compileArrayContext(coercion, desired, target, depth + 1);
                    continue;
                }
                if (function == .@"$array" and arg.* == .literal and arg.literal == .string) {
                    // Unknown literals use the selected domain's input
                    // function during binding, just like an explicit raw
                    // literal cast. Keep that conversion in the program so
                    // query execution and durable lowering share the same
                    // bounded preparation and PostgreSQL error boundary.
                    const coercion = try self.alloc.create(ast.Scalar);
                    coercion.* = .{ .cast = .{ .operand = arg, .type = desired.?, .element_type = kind.element_type } };
                    out.* = try self.compileArrayContext(coercion, desired, kind.element_type, depth + 1);
                    continue;
                }
                if (function == .armor and i != 0) {
                    if (arg.* == .literal and arg.literal == .string) {
                        const coercion = try self.alloc.create(ast.Scalar);
                        coercion.* = .{ .cast = .{ .operand = arg, .type = .array, .element_type = .text } };
                        out.* = try self.compileArrayContext(coercion, .array, .text, depth + 1);
                    } else out.* = try self.compileArrayContext(arg, .array, .text, depth + 1);
                    continue;
                }
                if (i != 0 and (indexedBytea(function) or (function == .substring and kind.kind == .bytea))) {
                    const ordinal_type = byteaOrdinalType(function, i);
                    if (arg.* == .literal and arg.literal == .string) {
                        const coercion = try self.alloc.create(ast.Scalar);
                        coercion.* = .{ .cast = .{ .operand = arg, .type = .integer, .element_type = ordinal_type } };
                        out.* = try self.compileArrayContext(coercion, .integer, ordinal_type, depth + 1);
                    } else out.* = try self.compileArrayContext(arg, .integer, ordinal_type, depth + 1);
                    continue;
                }
                if (desired == .bytea and arg.* == .literal and arg.literal == .string) {
                    const coercion = try self.alloc.create(ast.Scalar);
                    coercion.* = .{ .cast = .{ .operand = arg, .type = .bytea } };
                    out.* = try self.compile(coercion, .bytea, depth + 1);
                    continue;
                }
                if (desired != null and actual.kind != null and desired != actual.kind and !(desired == .datetime and actual.kind == .string) and !(desired == .uuid and actual.kind == .string and uuidTextOperand(arg)) and !(desired == .enumeration and uuidTextOperand(arg)) and !(numeric(desired) and numeric(actual.kind))) return error.SqlTypeMismatch;
                const element_context: ?arrays.ElementType = if (function == .@"$array_subscript")
                    (if (i == 0) (try self.infer(arg, depth + 1)).element_type else .int32)
                else if (function == .uuid_extract_version or function == .uuid_extract_timestamp)
                    .uuid
                else if (function == .@"$record_field" or function == .@"$record_validate")
                    (if (i == 0) .jsonb else if (i == 1) .text else kind.element_type)
                else if (!self.typed_parameters) (if (kind.kind == .array) kind.element_type else null) else switch (function) {
                    .jsonb_exists_any, .jsonb_exists_all => if (i == 1) .text else null,
                    .jsonb_set => if (i == 1) .text else null,
                    .@"$contains", .@"$overlaps" => (try common(try self.infer(call.args[0], depth + 1), try self.infer(call.args[1], depth + 1))).element_type,
                    .array_to_string => if (i == 0) (try self.infer(arg, depth + 1)).element_type else .text,
                    // Known probes retain their declared domain. Forcing
                    // NUMERIC into real[]'s element type changes equality;
                    // only an unknown probe adopts the array domain.
                    .@"$array_quantified" => if (i == 0 and actual.kind != null) null else if (i < 2) (try self.infer(call.args[1], depth + 1)).element_type else if (i == 2) .int32 else .boolean,
                    .nullif => if (actual.kind != null) null else kind.element_type,
                    .@"$array_pattern_quantified" => if (i < 2) .text else .boolean,
                    .cardinality, .array_ndims, .array_length, .array_lower, .array_upper => if (i == 0) (try self.infer(arg, depth + 1)).element_type else .int32,
                    else => if (kind.kind == .array or desired == kind.kind) kind.element_type else null,
                };
                out.* = if (kind.kind == .enumeration) try self.compileOperatorOperand(arg, kind, depth + 1) else try self.compileTypedContext(arg, desired, element_context, if (desired == .datetime) kind.temporal_kind else null, depth + 1);
            }
            if (function == .translate) {
                const from = self.instructions.items[args[1]].operation;
                const to = self.instructions.items[args[2]].operation;
                if (from == .literal and from.literal == .string and to == .literal and to.literal == .string) {
                    // Program-owned literal slices outlive the parsed AST.
                    // A constant alphabet is prepared once, not per row.
                    const mapping = try self.alloc.create(TextTranslation);
                    mapping.* = .empty;
                    var source = (std.unicode.Utf8View.init(from.literal.string) catch return error.SqlTypeMismatch).iterator();
                    var target = (std.unicode.Utf8View.init(to.literal.string) catch return error.SqlTypeMismatch).iterator();
                    while (source.nextCodepoint()) |codepoint| {
                        const replacement = target.nextCodepointSlice() orelse "";
                        if (!mapping.contains(codepoint)) try mapping.put(self.alloc, codepoint, replacement);
                    }
                    try self.translations.put(self.alloc, @intCast(self.instructions.items.len), mapping);
                }
            }
            break :blk .{ .call = .{ .function = function, .args = args } };
        };
    }

    fn compileTypedContext(self: *Binder, expression: *const ast.Scalar, expected: ?ast.ColumnType, array_element: ?arrays.ElementType, temporal_kind: ?@import("temporal/value.zig").Kind, depth: usize) anyerror!u32 {
        if (self.instructions.items.len % 128 == 127) if (self.limits.checkpoint) |check| try check(self.limits.checkpoint_context);
        if (depth >= self.limits.depth or self.instructions.items.len >= self.limits.nodes) return error.SqlProgramLimitExceeded;
        if (expression.* == .cast and expression.cast.type == .number and expression.cast.element_type != null and builtin_cast.floating(expression.cast.element_type.?)) {
            const operand = expression.cast.operand;
            if (operand.* == .literal and operand.literal == .numeric)
                return self.compileArrayContext(operand, .number, expression.cast.element_type, depth + 1);
        }
        const empty_constructor = expression.* == .call and std.mem.eql(u8, expression.call.name, "$array") and expression.call.args.len == 0;
        if (depth == 0 and empty_constructor and self.limits.assignment) return error.UnknownSqlArrayType;
        var kind = if (empty_constructor and array_element != null) Type{ .kind = .array, .element_type = array_element, .nullable = false } else try self.infer(expression, depth);
        if (expected == .number and array_element == .numeric and kind.kind == .integer and expression.* != .literal) {
            // Context conversion is a boundary instruction, not an overload
            // substitution. Quantified/set producers still deliver NUMERIC,
            // while their integral computation retains its own overflow rules.
            const operand = try self.compileArrayContext(expression, null, null, depth + 1);
            if (self.instructions.items.len >= self.limits.nodes) return error.SqlProgramLimitExceeded;
            const index: u32 = @intCast(self.instructions.items.len);
            try self.instructions.append(self.alloc, .{
                .type = .{ .kind = .number, .element_type = .numeric, .nullable = kind.nullable },
                .operation = .{ .cast = .{ .operand = operand, .type = .number, .element_type = .numeric } },
            });
            return index;
        }
        // Assignment context may resolve a literal's input domain, but must
        // not select a different overload for an already-typed expression.
        // For example ABS(bigint_min) overflows before assignment to NUMERIC.
        if (expected == .number and array_element == .numeric and expression.* == .literal and
            (kind.kind == .integer or expression.literal == .string)) kind = .{ .kind = .number, .element_type = .numeric, .nullable = kind.nullable };
        if (expression.* == .literal and expression.literal == .parameter) kind = self.parameters[expression.literal.parameter - 1];
        if (kind.kind == null) {
            kind.kind = expected;
            kind.temporal_kind = temporal_kind;
        }
        if (self.typed_parameters and expression.* == .literal and expression.literal == .parameter and self.parameters[expression.literal.parameter - 1].kind == null) kind.element_type = array_element;
        if (kind.kind == .array and kind.element_type == null) kind.element_type = array_element;
        if (expected == .uuid and expression.* == .literal and expression.literal == .string) kind.kind = .uuid;
        var instruction: Instruction = .{ .type = kind, .operation = undefined };
        if (expression.* == .literal and expression.literal == .numeric and expected == .number and array_element != null and builtin_cast.floating(array_element.?)) {
            // Resolve a proven floating-domain constant once, retaining vector
            // eligibility without converting any NUMERIC-domain expression.
            var work: arrays.Budget = .{};
            const value = try numericTextLeaky(self.alloc, expression.literal.numeric, &work);
            var evaluator: Evaluator = .{ .program = undefined, .alloc = self.alloc, .cells = &.{}, .parameters = &.{}, .limits = .{} };
            const converted: ?Datum = evaluator.castDatumBuiltin(value, .numeric, array_element.?) catch |err| blk: {
                // A typed conversion failure belongs to execution demand,
                // not an unused CASE/COALESCE arm. Keep its runtime cast.
                if (std.mem.startsWith(u8, @import("errors.zig").describe(err).code, "22")) break :blk null;
                return err;
            };
            if (converted) |datum| {
                instruction.type = .{ .kind = .number, .element_type = array_element, .nullable = false };
                instruction.operation = .{ .literal = datum.value };
                try self.instructions.append(self.alloc, instruction);

                return @intCast(self.instructions.items.len - 1);
            }
        }
        instruction.operation = switch (expression.*) {
            .literal => |value| if (value == .parameter) blk: {
                if (kind.kind == .array and !self.typed_parameters) return error.UnsupportedSqlShape;
                if (kind.kind == .array and kind.element_type == null) return error.UnknownSqlParameterType;
                if (self.typed_parameters) kind = try normalizeParameterType(kind);
                instruction.type = kind;
                const resolved = kind.kind;
                if (resolved == null and !self.allow_unresolved) return error.UnknownSqlParameterType;
                const index = value.parameter - 1;
                if (self.parameters[index].kind) |prior| {
                    if (resolved != null and prior != resolved.?) return error.ConflictingSqlParameterTypes;
                }
                if (resolved != null) self.parameters[index] = kind;
                self.parameter_count = @max(self.parameter_count, value.parameter);
                break :blk .{ .parameter = index };
            } else .{ .literal = switch (value) {
                .null => .null,
                .boolean => |v| .{ .bool = v },
                .integer => |v| .{ .integer = v },
                .number => |v| .{ .float = v },
                .numeric => |v| .{ .number_string = try self.alloc.dupe(u8, v) },
                .string => |v| .{ .string = if (kind.kind == .uuid) @import("../common/uuid.zig").canonicalAlloc(self.alloc, v) catch |err| switch (err) {
                    error.InvalidUuid => return error.SqlInvalidTextRepresentation,
                    else => return err,
                } else try self.alloc.dupe(u8, v) },
                .parameter => unreachable,
            } },
            .column => |name| blk: {
                const ordinal = self.names.get(name).?;
                if (std.mem.indexOfScalar(u32, self.dependencies.items, ordinal) == null) try self.dependencies.append(self.alloc, ordinal);
                break :blk .{ .column = ordinal };
            },
            .cast => |cast| blk: {
                if (kind.domainView()) |view| {
                    const source = try self.infer(cast.operand, depth + 1);
                    const rebound = try self.alloc.create(ast.Scalar);
                    var physical = cast;
                    physical.named_type = null;
                    physical.domain_view = null;
                    physical.type = kind.kind.?;
                    physical.element_type = kind.element_type;
                    physical.numeric_modifier = kind.numeric_modifier;
                    physical.temporal_kind = kind.temporal_kind;
                    physical.enum_view = kind.enum_view;
                    rebound.* = .{ .cast = physical };
                    const operand = try self.compileTypedContext(rebound, kind.kind, kind.element_type, kind.temporal_kind, depth + 1);
                    const same_source = if (source.domainView()) |prior| prior.identity != null and prior.identity.?.id == view.identity.?.id else false;
                    break :blk .{ .cast = .{ .operand = operand, .type = kind.kind.?, .domain_check = true, .domain_source = same_source } };
                }
                if (kind.enum_view != null) {
                    const target = kind;
                    const source = try self.infer(cast.operand, depth + 1);
                    const unknown = cast.operand.* == .literal and (cast.operand.literal == .string or cast.operand.literal == .null or cast.operand.literal == .parameter);
                    if (!unknown and cast.context == .explicit and source.kind == .string) {
                        const operand = try self.compileTypedContext(cast.operand, source.kind, source.element_type, source.temporal_kind, depth + 1);
                        break :blk .{ .cast = .{ .operand = operand, .type = .enumeration, .enum_view = target.enum_view } };
                    }
                    const result = try self.compileOperatorOperand(cast.operand, target, depth + 1);
                    // The boundary appends its own topological instruction;
                    // reuse that operation at the enclosing cast's boundary.
                    const emitted = self.instructions.pop().?;
                    std.debug.assert(result == self.instructions.items.len);
                    break :blk emitted.operation;
                }
                if (cast.named_type != null) {
                    const rebound = try self.alloc.create(ast.Scalar);
                    var value = cast;
                    value.named_type = null;
                    value.type = kind.kind orelse return error.InvalidSqlProgram;
                    value.element_type = kind.element_type;
                    value.temporal_kind = kind.temporal_kind;
                    value.numeric_modifier = kind.numeric_modifier;
                    rebound.* = .{ .cast = value };
                    const index = try self.compileTypedContext(rebound, kind.kind, kind.element_type, kind.temporal_kind, depth + 1);
                    const emitted = self.instructions.pop().?;
                    std.debug.assert(index == self.instructions.items.len);
                    break :blk emitted.operation;
                }
                if (self.cast_functions.get(expression)) |optional| if (optional) |function| {
                    const source = try self.infer(cast.operand, depth + 1);
                    const operand = try self.compileTypedContext(cast.operand, source.kind, source.element_type, source.temporal_kind, depth + 1);
                    const index = try self.emitCastCall(function, operand, cast.context, cast.numeric_modifier);
                    if (cast.numeric_modifier != null and function.arguments.len == 1) break :blk .{ .cast = .{ .operand = index, .type = cast.type, .element_type = cast.element_type, .numeric_modifier = cast.numeric_modifier, .temporal_kind = cast.temporal_kind } };
                    // Keep argument instructions, then publish the call through
                    // the ordinary boundary so outer assignments still apply.
                    const call = self.instructions.pop().?;
                    break :blk call.operation;
                };
                // A default datetime cast already denotes timestamptz. When
                // its consumer requires the exact native domain, retain that
                // context through nested casts instead of detouring through
                // the legacy JSON nanosecond formatter.
                const exact_temporal = cast.temporal_kind orelse if (cast.type == .datetime and expected == .datetime and temporal_kind == .timestamp_tz) temporal_kind else null;
                if (cast.operand.* == .literal and cast.operand.literal == .parameter) {
                    const slot = cast.operand.literal.parameter - 1;
                    const prior = self.parameters[slot];
                    if (prior.kind == null) self.parameters[slot] = .{ .kind = cast.type, .element_type = cast.element_type, .temporal_kind = exact_temporal };
                    if (prior.kind == .datetime and cast.type == .datetime and prior.temporal_kind == null and exact_temporal == .timestamp_tz) self.parameters[slot].temporal_kind = .timestamp_tz;
                    if (prior.kind == .datetime and cast.type == .datetime and (prior.temporal_kind orelse .timestamp_tz) != (cast.temporal_kind orelse .timestamp_tz)) return error.ConflictingSqlParameterTypes;
                }
                break :blk .{ .cast = .{ .operand = if (cast.type == .array) try self.compileArrayContext(cast.operand, if (self.typed_parameters and cast.operand.* == .literal and cast.operand.literal == .parameter and self.parameters[cast.operand.literal.parameter - 1].kind == null) .array else null, cast.element_type, depth + 1) else try self.compileTypedContext(cast.operand, cast.type, if (self.typed_parameters) cast.element_type else null, exact_temporal, depth + 1), .type = cast.type, .element_type = cast.element_type, .numeric_modifier = cast.numeric_modifier, .temporal_kind = exact_temporal } };
            },
            // UNKNOWN is a boolean-only spelling of a null test. Validate its
            // operand first, then emit existing VM opcodes so persisted policy
            // DAGs do not require a new runtime capability for this syntax.
            .unary => |unary| .{ .unary = .{ .op = switch (unary.op) {
                .is_unknown => .is_null,
                .is_not_unknown => .is_not_null,
                else => unary.op,
            }, .operand = try self.compile(unary.operand, switch (unary.op) {
                .not, .is_true, .is_not_true, .is_false, .is_not_false, .is_unknown, .is_not_unknown => .boolean,
                .positive, .negative => kind.kind,
                else => null,
            }, depth + 1) } },
            .binary => |binary| blk: {
                if (try self.arrayConcatenation(binary, depth)) |call| return self.compileArrayContext(call, expected, array_element, depth + 1);
                if (binary.op == .json_get or binary.op == .json_text) break :blk .{ .binary = .{ .op = binary.op, .left = try self.compile(binary.left, .json, depth + 1), .right = try self.compile(binary.right, .string, depth + 1) } };
                const left_type = try self.infer(binary.left, depth + 1);
                const right_type = try self.infer(binary.right, depth + 1);
                if (booleanLiteralSide(binary.op, binary.left, binary.right, left_type, right_type)) |which| {
                    const literal = if (which == .left) binary.left else binary.right;
                    const cast = try self.alloc.create(ast.Scalar);
                    cast.* = .{ .cast = .{ .operand = literal, .type = .boolean, .element_type = .boolean } };
                    break :blk .{ .binary = .{
                        .op = binary.op,
                        .left = try self.compile(if (which == .left) cast else binary.left, .boolean, depth + 1),
                        .right = try self.compile(if (which == .right) cast else binary.right, .boolean, depth + 1),
                    } };
                }
                if (binary.op == .concat and (left_type.kind == .void or right_type.kind == .void)) {
                    const converted = try self.alloc.create(ast.Scalar);
                    converted.* = .{ .cast = .{ .operand = if (left_type.kind == .void) binary.left else binary.right, .type = .string, .element_type = .text } };
                    break :blk .{ .binary = .{ .op = .concat, .left = try self.compile(if (left_type.kind == .void) converted else binary.left, .string, depth + 1), .right = try self.compile(if (right_type.kind == .void) converted else binary.right, .string, depth + 1) } };
                }
                if (try temporalArithmetic(binary.op, left_type, right_type)) |_| break :blk .{ .binary = .{
                    .op = binary.op,
                    .left = try self.compileTypedContext(binary.left, left_type.kind, left_type.element_type, left_type.temporal_kind, depth + 1),
                    .right = try self.compileTypedContext(binary.right, right_type.kind, right_type.element_type, right_type.temporal_kind, depth + 1),
                } };
                const merged = (try enumBinaryDomain(binary, left_type, right_type)) orelse jsonUnknownOperandDomain(left_type, right_type, binary.left, binary.right) orelse try comparisonDomain(left_type, right_type);
                // PostgreSQL's mixed NUMERIC/real operators use float8;
                // CASE/COALESCE and array common types still select real.
                const operand_kind: ?ast.ColumnType = switch (binary.op) {
                    .@"and", .@"or" => .boolean,
                    .concat => merged.kind orelse .string,
                    .like, .ilike => .string,
                    .add, .subtract, .multiply, .divide, .modulo => merged.kind orelse expected,
                    else => merged.kind,
                };
                const operand_domain: Type = .{ .kind = operand_kind, .element_type = merged.element_type, .enum_view = merged.enum_view, .nullable = merged.nullable };
                break :blk .{ .binary = .{ .op = binary.op, .left = try self.compileOperatorOperand(binary.left, operand_domain, depth + 1), .right = try self.compileOperatorOperand(binary.right, operand_domain, depth + 1) } };
            },
            .call => try self.compileCallOperation(expression, kind, depth),
            .case_when => |case| blk: {
                const branches = try self.alloc.alloc(Instruction.Branch, case.branches.len);
                for (case.branches, branches) |branch, *out| {
                    if (kind.kind == .uuid and (try self.infer(branch.value, depth + 1)).kind == .string and !uuidTextOperand(branch.value)) return error.SqlTypeMismatch;
                    out.* = .{ .condition = try self.compile(branch.condition, .boolean, depth + 1), .value = if (kind.kind == .enumeration) try self.compileOperatorOperand(branch.value, kind, depth + 1) else try self.compileTypedContext(branch.value, kind.kind, kind.element_type, kind.temporal_kind, depth + 1) };
                }
                if (case.otherwise) |other| if (kind.kind == .uuid and (try self.infer(other, depth + 1)).kind == .string and !uuidTextOperand(other)) return error.SqlTypeMismatch;
                break :blk .{ .case_when = .{ .branches = branches, .otherwise = if (case.otherwise) |other| if (kind.kind == .enumeration) try self.compileOperatorOperand(other, kind, depth + 1) else try self.compileTypedContext(other, kind.kind, kind.element_type, kind.temporal_kind, depth + 1) else null } };
            },
            .in_list => |list| blk: {
                var merged = try self.infer(list.operand, depth + 1);
                for (list.values) |item| {
                    const item_type = try self.infer(item, depth + 1);
                    const numeric_operand = merged.element_type == .numeric or item_type.element_type == .numeric;
                    merged = enumUnknownOperandDomain(merged, item_type, list.operand, item) orelse try common(merged, item_type);
                    if (numeric_operand and merged.kind == .number and merged.element_type == .float32) merged.element_type = .float64;
                }
                if (merged.kind == .uuid) {
                    if ((try self.infer(list.operand, depth + 1)).kind == .string and !uuidTextOperand(list.operand)) return error.SqlTypeMismatch;
                    for (list.values) |item| if ((try self.infer(item, depth + 1)).kind == .string and !uuidTextOperand(item)) return error.SqlTypeMismatch;
                }
                const values = try self.alloc.alloc(u32, list.values.len);
                for (list.values, values) |item, *out| out.* = try self.compileOperatorOperand(item, merged, depth + 1);
                break :blk .{ .in_list = .{ .operand = try self.compileOperatorOperand(list.operand, merged, depth + 1), .values = values, .negated = list.negated } };
            },
        };
        if (self.instructions.items.len >= self.limits.nodes) return error.SqlProgramLimitExceeded;
        instruction.input_function = instruction.type.domainView() == null and expression.* == .cast and expression.cast.operand.* == .literal and expression.cast.operand.literal == .string;
        const index: u32 = @intCast(self.instructions.items.len);
        try self.instructions.append(self.alloc, instruction);
        const sequence_call = instruction.operation == .call and instruction.operation.call.function.sequenceEffect() != null;
        if (sequence_call) self.uses_sequences = true;
        if (instruction.operation == .call and instruction.operation.call.function.advisoryEffect() != null) self.uses_advisory = true;
        if (!self.allow_unresolved and sequence_call and expression.* == .call and expression.call.args.len != 0) {
            const name = expression.call.args[0];
            if (name.* == .literal and name.literal == .string) {
                const invocation = self.limits.invocation orelse return error.SequenceProviderUnavailable;
                const resolver = invocation.sequence_resolver orelse return error.SequenceProviderUnavailable;
                const reference = try resolver.resolve(resolver.ptr, self.alloc, name.literal.string);
                try reference.validate();
                try self.sequence_references.put(self.alloc, index, reference);
            }
        }
        if (kind.element_type == .numeric and expected == .number and
            (array_element == .float32 or array_element == .float64))
        {
            if (self.instructions.items.len >= self.limits.nodes) return error.SqlProgramLimitExceeded;
            const promoted: u32 = @intCast(self.instructions.items.len);
            try self.instructions.append(self.alloc, .{
                .type = .{ .kind = .number, .element_type = array_element, .nullable = kind.nullable },
                .operation = .{ .cast = .{ .operand = index, .type = .number, .element_type = array_element } },
            });
            return promoted;
        }
        if (depth == 0 and self.limits.assignment and expected != null and kind.kind != null) {
            const target = self.assignment_target orelse Type{ .kind = expected, .element_type = array_element orelse if (expected == .string) .text else null, .temporal_kind = temporal_kind };
            if (try self.catalogCast(expression, kind, target, .assignment)) |function| {
                const converted = try self.emitCastCall(function, index, .assignment, target.numeric_modifier);
                self.instructions.items[converted].type.numeric_modifier = target.numeric_modifier;
                if (target.numeric_modifier == null or function.arguments.len > 1) return converted;
                if (self.instructions.items.len >= self.limits.nodes) return error.SqlProgramLimitExceeded;
                const constrained: u32 = @intCast(self.instructions.items.len);
                try self.instructions.append(self.alloc, .{ .type = self.instructions.items[converted].type, .operation = .{ .cast = .{ .operand = converted, .type = target.kind.?, .element_type = target.element_type, .numeric_modifier = target.numeric_modifier, .temporal_kind = target.temporal_kind } } });
                return constrained;
            }
        }
        // PostgreSQL assignment to a string-category target uses the source's
        // output function. This is an assignment boundary only: retain the
        // original overload, volatility and lazy child evaluation, and never
        // introduce the same coercion for comparisons/common-type inference.
        if (depth == 0 and self.limits.assignment and expected == .string and kind.kind != .string and kind.kind != null) {
            if (self.instructions.items.len >= self.limits.nodes) return error.SqlProgramLimitExceeded;
            const promoted: u32 = @intCast(self.instructions.items.len);
            try self.instructions.append(self.alloc, .{ .type = .{ .kind = .string, .element_type = .text, .nullable = kind.nullable }, .operation = .{ .cast = .{ .operand = index, .type = .string } } });
            return promoted;
        }
        if (expected == .array and array_element != null and kind.kind == .array and kind.element_type != array_element) {
            if (depth == 0 and self.limits.assignment and !builtin_cast.assignmentAllowed(kind.element_type orelse return error.SqlAssignmentTypeMismatch, array_element.?)) return error.SqlAssignmentTypeMismatch;
            if (self.instructions.items.len >= self.limits.nodes) return error.SqlProgramLimitExceeded;
            const promoted: u32 = @intCast(self.instructions.items.len);
            try self.instructions.append(self.alloc, .{ .type = .{ .kind = .array, .element_type = array_element, .nullable = kind.nullable }, .operation = .{ .cast = .{ .operand = index, .type = .array, .element_type = array_element } } });
            return promoted;
        }
        // All mutation binders share this assignment boundary. An expected
        // result hint is not permission to reinterpret an incompatible source
        // family and let it reach physical encoding as an internal error.
        if (depth == 0 and self.limits.assignment and expected != null and kind.kind != null and
            kind.kind != expected and !builtin_cast.numericAssignmentAllowed(kind.kind, expected.?)) return error.SqlAssignmentTypeMismatch;
        return index;
    }
};

test "SQL array assignment casts match the PostgreSQL builtin matrix without relaxing explicit CAST" {
    const names = [_][]const u8{ "smallint", "integer", "bigint", "real", "double precision", "boolean", "text", "uuid", "jsonb" };
    const kinds = [_]arrays.ElementType{ .int16, .int32, .int64, .float32, .float64, .boolean, .text, .uuid, .jsonb };
    for (kinds, names, 0..) |source, name, source_index| {
        const text = try std.fmt.allocPrint(std.testing.allocator, "SELECT NULL::{s}[]", .{name});
        defer std.testing.allocator.free(text);
        var compiled = try @import("compiler.zig").compile(std.testing.allocator, text, .{});
        defer compiled.deinit();
        const expression = compiled.statement.select.columns[0].expression.?;
        for (kinds, 0..) |target, target_index| {
            const allowed = source_index == target_index or target_index == 6 or (source_index < 5 and target_index < 5);
            try std.testing.expectEqual(allowed, builtin_cast.assignmentAllowed(source, target));
            const expected: Type = .{ .kind = .array, .element_type = target };
            if (allowed) {
                var program = try bindTypedExpectedWithSettings(std.testing.allocator, expression, &.{}, &.{}, expected, .{ .assignment = true }, null);
                defer program.deinit();
                try std.testing.expectEqual(target, program.output_type.element_type.?);
            } else try std.testing.expectError(error.SqlAssignmentTypeMismatch, bindTypedExpectedWithSettings(std.testing.allocator, expression, &.{}, &.{}, expected, .{ .assignment = true }, null));
        }
    }
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    var empty = try @import("compiler.zig").compile(std.testing.allocator, "SELECT ARRAY[]", .{});
    defer empty.deinit();
    try std.testing.expectError(error.UnknownSqlArrayType, bindTypedExpectedWithSettings(std.testing.allocator, empty.statement.select.columns[0].expression.?, &.{}, &.{}, .{ .kind = .array, .element_type = .int64 }, .{ .assignment = true }, null));
    var input = try @import("array/text.zig").decode(std.testing.allocator, .int64, "[-3:-2]={32768,NULL}", .{});
    defer input.deinit();
    try std.testing.expectError(error.SqlNumericOutOfRange, assignArray(arena.allocator(), Datum.typedArray(&input.value), .int16, .{}));
    const text = try assignArray(arena.allocator(), Datum.typedArray(&input.value), .text, .{});
    try std.testing.expectEqual(@as(i32, -3), text.array.?.dimensions[0].lower);
    try std.testing.expectEqualStrings("32768", text.array.?.flatCell(0).value.string);
    try std.testing.expect(text.array.?.flatCell(1).sql_null);
    try std.testing.expectError(error.SqlAssignmentTypeMismatch, assignArray(arena.allocator(), text, .int64, .{}));
    try std.testing.expectError(error.SqlProgramLimitExceeded, assignArray(arena.allocator(), Datum.typedArray(&input.value), .text, .{ .steps = 0 }));
}

test "SQL shared scalar work owner charges nested kernels once and retains admission failure" {
    var none = std.heap.FixedBufferAllocator.init(&.{});
    var vm: Evaluator = .{ .program = undefined, .alloc = none.allocator(), .cells = &.{}, .parameters = &.{}, .limits = .{ .steps = 40, .output_bytes = 0 } };
    var arithmetic_work = vm.numericContext();
    try arithmetic_work.charge(7);
    var logical = vm.workBudget();
    try logical.consume(11);
    try vm.workOwner().charge(13);
    try std.testing.expectEqual(@as(usize, 31), vm.usedSteps());
    try std.testing.expectEqual(@as(usize, 9), vm.remainingSteps());
    try std.testing.expectError(error.SqlProgramLimitExceeded, vm.charge(1));
    // A fresh nested context must not hide a failed enclosing invocation.
    var next = vm.numericContext();
    try std.testing.expectError(error.SqlProgramLimitExceeded, next.charge(0));
    try std.testing.expectError(error.SqlProgramLimitExceeded, logical.consume(0));
    try std.testing.expectEqual(@as(usize, 31), vm.usedSteps());
}

test "SQL shared scalar work owner cancels NULL heavy casts quantifiers and patterns" {
    const a = std.testing.allocator;
    const Control = struct {
        calls: usize = 0,
        fn check(raw: ?*anyopaque) !void {
            const self: *@This() = @ptrCast(@alignCast(raw.?));
            self.calls += 1;
            if (self.calls == 2) return error.QueryCanceled;
        }
    };
    const elements: [1024]arrays.Element = @splat(.{});
    for ([_]struct { sql: []const u8, kind: arrays.ElementType }{
        .{ .sql = "CAST(items AS bigint[])", .kind = .int32 },
        .{ .sql = "NULL = ANY(items)", .kind = .numeric },
        .{ .sql = "'hello' LIKE ANY(items)", .kind = .text },
    }) |case| {
        var compiled = try @import("compiler.zig").compileScalar(a, case.sql, .{});
        defer compiled.deinit();
        var program = try bind(a, compiled.expression, &.{.{ .name = "items", .type = .array, .element_type = case.kind }}, &.{}, .{});
        defer program.deinit();
        var input = try arrays.Value.init(case.kind, &.{.{ .length = elements.len, .lower = -9 }}, &elements, .{});
        var arena = std.heap.ArenaAllocator.init(a);
        defer arena.deinit();
        const cells = [_]Datum{Datum.typedArray(&input)};
        var control: Control = .{};
        var vm: Evaluator = .{ .program = &program, .alloc = arena.allocator(), .cells = &cells, .parameters = &.{}, .limits = .{ .checkpoint = Control.check, .checkpoint_context = &control } };
        try std.testing.expectError(error.QueryCanceled, vm.runDatum(@intCast(program.instructions.len - 1), 0));
        try std.testing.expectEqual(@as(usize, 2), control.calls);
        try std.testing.expect(vm.usedSteps() <= 257);
        // Cancellation survives both another VM entry and another kernel.
        try std.testing.expectError(error.QueryCanceled, vm.runDatum(0, 0));
        var work = vm.workBudget();
        try std.testing.expectError(error.QueryCanceled, work.consume(0));
        try std.testing.expectEqual(@as(usize, 2), control.calls);
    }
}

test "SQL shared scalar work owner bounds wide JSON comparison validation and nested limits without allocation" {
    const Control = struct {
        calls: usize = 0,
        fn check(raw: ?*anyopaque) !void {
            const self: *@This() = @ptrCast(@alignCast(raw.?));
            self.calls += 1;
            if (self.calls == 2) return error.QueryCanceled;
        }
    };
    var cells: [1024]Json = @splat(.{ .integer = 7 });
    const value: Json = .{ .array = .fromOwnedSlice(std.testing.allocator, &cells) };
    for ([_]bool{ false, true }) |comparison_mode| {
        var none = std.heap.FixedBufferAllocator.init(&.{});
        var control: Control = .{};
        var vm: Evaluator = .{ .program = undefined, .alloc = none.allocator(), .cells = &.{}, .parameters = &.{}, .limits = .{ .checkpoint = Control.check, .checkpoint_context = &control } };
        if (comparison_mode) {
            try std.testing.expectError(error.QueryCanceled, vm.compareValues(Datum.json(value), Datum.json(value)));
        } else {
            try std.testing.expectError(error.QueryCanceled, vm.validateJson(value, 0));
        }
        try std.testing.expectEqual(@as(usize, 2), control.calls);
        try std.testing.expect(vm.usedSteps() <= 257);
        try std.testing.expectError(error.QueryCanceled, vm.compareJson(.null, .null));
        try std.testing.expectEqual(@as(usize, 0), none.end_index);
    }
    // Independent local contexts still share the exact enclosing admission.
    var none = std.heap.FixedBufferAllocator.init(&.{});
    var vm: Evaluator = .{ .program = undefined, .alloc = none.allocator(), .cells = &.{}, .parameters = &.{}, .limits = .{ .steps = 10 } };
    var one = vm.numericContext();
    try one.charge(6);
    var two = vm.workBudget();
    try two.consume(4);
    var three = vm.numericContext();
    try std.testing.expectError(error.SqlProgramLimitExceeded, three.charge(1));
    try std.testing.expectError(error.SqlProgramLimitExceeded, two.consume(0));
    try std.testing.expectEqual(@as(usize, 10), vm.usedSteps());
}

test "SQL shared scalar work owner retains zero allocation rows and linear array work" {
    const a = std.testing.allocator;
    var compiled = try @import("compiler.zig").compileScalar(a, "n + 1", .{});
    defer compiled.deinit();
    var program = try bind(a, compiled.expression, &.{.{ .name = "n", .type = .integer, .element_type = .int64 }}, &.{}, .{});
    defer program.deinit();
    const cells = [_]Datum{Datum.json(.{ .integer = 987 })};
    var none = std.heap.FixedBufferAllocator.init(&.{});
    const started = std.Io.Clock.now(.awake, std.testing.io).nanoseconds;
    for (0..10000) |_| {
        var vm: Evaluator = .{ .program = &program, .alloc = none.allocator(), .cells = &cells, .parameters = &.{}, .limits = .{} };
        const result = try vm.runDatum(@intCast(program.instructions.len - 1), 0);
        try std.testing.expectEqual(@as(i64, 988), result.value.integer);
        try std.testing.expectEqual(@as(usize, 3), vm.usedSteps());
    }
    try std.testing.expectEqual(@as(usize, 0), none.end_index);
    std.debug.print("SQL shared scalar work: rows=10000 work=30000 allocated_bytes=0 elapsed_ns={}\n", .{std.Io.Clock.now(.awake, std.testing.io).nanoseconds - started});
    var measured: [2]usize = undefined;
    for ([_]usize{ 128, 1024 }, &measured) |count, *work_count| {
        var arena = std.heap.ArenaAllocator.init(a);
        defer arena.deinit();
        const values = try arena.allocator().alloc(arrays.Element, count);
        @memset(values, .{});
        var input = try arrays.Value.init(.int32, &.{.{ .length = @intCast(count), .lower = -11 }}, values, .{});
        var vm: Evaluator = .{ .program = undefined, .alloc = arena.allocator(), .cells = &.{}, .parameters = &.{}, .limits = .{} };
        const result = try vm.castArray(Datum.typedArray(&input), .int64);
        try std.testing.expectEqual(@as(i32, -11), result.array.?.dimensions[0].lower);
        try std.testing.expectEqual(std.math.Order.eq, try vm.compareValues(result, result));
        work_count.* = vm.usedSteps();
        try std.testing.expect(work_count.* >= count);
        try std.testing.expect(work_count.* <= count * 8 + 64);
    }
    try std.testing.expect(measured[1] >= measured[0] * 7);
    try std.testing.expect(measured[1] <= measured[0] * 8 + 64);
    std.debug.print("SQL shared array cast/compare work: rows=128 work={} rows=1024 work={}\n", .{ measured[0], measured[1] });
}

fn supportedFixedArrayKind(kind: arrays.ElementType) bool {
    return @import("array/compact.zig").supported(kind) and kind != .text;
}

const Evaluator = struct {
    program: *const Program,
    alloc: Allocator,
    cells: []const Datum,
    parameters: []const Json,
    typed_parameters: ?[]const Datum = null,
    folded_values: ?[]const ?Datum = null,
    parameter_lookup: @import("parameter_frame.zig").Frame.Lookup = .{},
    limits: EvalLimits,
    work_owner: ?@import("numeric/value.zig").Context = null,
    pattern_steps: usize = 0,
    bytes: usize = 0,
    // Constant caching is speculative: modifier overflow in an unselected
    // branch must remain an execution-time error, not a binding-time error.
    constant_preparation: bool = false,
    input_validation: bool = false,
    input_bytes: usize = 0,

    /// One invocation owns all VM, JSON, array and exact-arithmetic work.
    /// Nested codecs may impose tighter local limits, never a fresh request
    /// budget or cancellation identity. Failure remains sticky across them.
    fn inputBytes(self: *Evaluator) *usize {
        return if (self.limits.shared_budget) |owner| &owner.input_bytes else &self.input_bytes;
    }
    fn outputBytes(self: *Evaluator) *usize {
        return if (self.limits.shared_budget) |owner| &owner.output_bytes else &self.bytes;
    }
    fn workOwner(self: *Evaluator) *@import("numeric/value.zig").Context {
        if (self.limits.effect_work) |shared| return shared;
        if (self.limits.shared_budget) |owner| return &owner.work;
        if (self.work_owner == null) self.work_owner = .{
            .alloc = self.alloc,
            .remaining = self.limits.steps,
            .checkpoint = self.limits.checkpoint,
            .ptr = self.limits.checkpoint_context,
        };
        return &self.work_owner.?;
    }

    fn remainingSteps(self: *Evaluator) usize {
        return @intCast(self.workOwner().remaining);
    }

    fn usedSteps(self: *Evaluator) usize {
        return self.limits.steps -| self.remainingSteps();
    }

    fn workBudget(self: *Evaluator) arrays.Budget {
        return .{ .remaining = self.remainingSteps(), .shared = self.workOwner() };
    }

    fn compareValues(self: *Evaluator, left: Datum, right: Datum) !std.math.Order {
        if (!left.sql_null and !right.sql_null and left.value == .string and right.value == .string) return self.compareJson(left.value, right.value);
        // As for text, charge binary comparison bytes to the input
        // allowance. The expression step limit is smaller than two
        // supported managed BYTEA keys.
        if (!left.sql_null and !right.sql_null and left.bytes() != null and right.bytes() != null) {
            try self.workOwner().charge(1);
            const remaining = self.limits.input_bytes -| self.inputBytes().*;
            var work: json_order.Budget = .{ .remaining = remaining };
            defer self.inputBytes().* += remaining - work.remaining;
            return compareDatumsWithBudget(left, right, &work);
        }
        var work = self.workBudget();
        return compareDatumsWithBudget(left, right, &work);
    }

    fn compareJson(self: *Evaluator, left: Json, right: Json) !std.math.Order {
        if (left == .string and right == .string) {
            try self.workOwner().charge(0);
            const remaining = self.limits.input_bytes -| self.inputBytes().*;
            var work: json_order.Budget = .{ .remaining = remaining };
            defer self.inputBytes().* += remaining - work.remaining;
            return compareWithBudget(left, right, &work);
        }
        var work = self.workBudget();
        return compareWithBudget(left, right, &work);
    }

    fn quantifiedEqualAny(self: *Evaluator, input: u32, array: *const arrays.Value, element: Datum, work: *arrays.Budget) !?bool {
        if (element.sql_null) return array.quantified(element, .eq, .any, work);
        if (self.program.constant_memberships.get(input)) |index| return index.equalAny(element, work);
        const parameters = self.typed_parameters orelse return array.quantified(element, .eq, .any, work);
        const lookup = if (self.program.invocation) |invocation| (if (invocation.frame) |*bound_frame| bound_frame.lookup() else self.parameter_lookup) else self.parameter_lookup;
        // Only identity casts can borrow a parameter's immutable index. A
        // conversion creates a different array and retains ordinary execution.
        var node = input;
        while (true) {
            const instruction = self.program.instructions[node];
            switch (instruction.operation) {
                .parameter => |ordinal| return lookup.equalAny(ordinal, array, parameters, element, work),
                .cast => |cast| {
                    if (cast.type != .array or cast.numeric_modifier != null or self.program.instructions[cast.operand].type.element_type != instruction.type.element_type) return array.quantified(element, .eq, .any, work);
                    node = cast.operand;
                },
                else => return array.quantified(element, .eq, .any, work),
            }
        }
    }

    fn parseBytes(self: *Evaluator, text: []const u8) !Datum {
        const bytes = try Bytea.parseAlloc(self.alloc, text, self.limits.output_bytes -| self.outputBytes().*);
        errdefer self.alloc.free(bytes);
        try self.charge(bytes.len + @sizeOf(Bytea.Value));
        const owned = try self.alloc.create(Bytea.Value);
        owned.* = .{ .bytes = bytes };
        return Datum.typedBytes(owned);
    }

    fn charge(self: *Evaluator, bytes: usize) !void {
        try self.workOwner().charge(0);
        if (bytes > self.limits.output_bytes -| self.outputBytes().*) return self.workOwner().limit();
        self.outputBytes().* += bytes;
    }

    fn run(self: *Evaluator, index: u32, depth: usize) anyerror!Json {
        const result = try self.runDatum(index, depth);
        if (result.array != null or result.numeric != null or result.temporal() != null or result.range() != null) return error.SqlTypeMismatch;
        return result.value;
    }

    fn literalNull(self: *const Evaluator, start: u32) bool {
        var index = start;
        for (0..self.limits.depth) |_| {
            if (index >= self.program.instructions.len) return false;
            switch (self.program.instructions[index].operation) {
                .literal => |value| return value == .null,
                .cast => |cast| {
                    if (cast.domain_check) return false;
                    index = cast.operand;
                },
                else => return false,
            }
        }
        return false;
    }

    // Match strict routine and sequence evaluation. A literal NULL folds
    // the whole call before volatile siblings run. A row or parameter NULL
    // suppresses the operation only after all arguments have been evaluated.
    fn strictCryptoInputs(self: *Evaluator, args: []const u32, inputs: []Datum, depth: usize) anyerror!bool {
        if (args.len > inputs.len) return error.InvalidSqlProgram;
        for (args) |arg| if (self.literalNull(arg)) return false;
        var any_null = false;
        for (args, inputs[0..args.len]) |arg, *input| {
            input.* = try self.runDatum(arg, depth + 1);
            any_null = any_null or input.sql_null;
        }
        return !any_null;
    }

    fn selectedCase(self: *Evaluator, case: anytype, depth: usize) !?u32 {
        for (case.branches) |branch| {
            const condition = try self.runDatum(branch.condition, depth + 1);
            if (!condition.sql_null) {
                if (condition.value != .bool) return error.SqlTypeMismatch;
                if (condition.value.bool) return branch.value;
            }
        }
        return case.otherwise;
    }

    fn runOutput(self: *Evaluator, index: u32, depth: usize) anyerror!Output {
        const instruction = &self.program.instructions[index];
        // Typed coercions and modifiers must always use the regular VM.
        if (instruction.type.kind == .json) switch (instruction.operation) {
            .column => |ordinal| if (self.limits.output_column_loader) |loader| {
                if (depth >= self.limits.depth) return self.workOwner().limit();
                const limits: @import("raw_json_budget.zig").Limits = .{
                    .wire_bytes = self.limits.output_bytes,
                    .depth = self.limits.depth,
                    .checkpoint = self.limits.checkpoint,
                    .checkpoint_context = self.limits.checkpoint_context,
                };
                if (loader.normalized) |prepared| if (try prepared(loader.context, ordinal)) |value| {
                    try self.workOwner().charge(1);
                    try value.charge(limits, self.workOwner());
                    return .{ .raw = .{ .value = value, .column = ordinal } };
                };
                if (try loader.read(loader.context, self.alloc, ordinal)) |raw| {
                    try self.workOwner().charge(1);
                    const normalized = try @import("raw_json_budget.zig").normalizePrepared(self.alloc, raw, limits, self.workOwner());
                    return .{ .raw = .{ .value = normalized, .column = ordinal } };
                }
            },
            .case_when => |case| {
                if (depth >= self.limits.depth) return self.workOwner().limit();
                try self.workOwner().charge(1);
                return if (try self.selectedCase(case, depth)) |selected| self.runOutput(selected, depth + 1) else .{ .datum = .{} };
            },
            else => {},
        };
        return .{ .datum = try self.runDatum(index, depth) };
    }

    fn runDatum(self: *Evaluator, index: u32, depth: usize) anyerror!Datum {
        if (depth >= self.limits.depth) return self.workOwner().limit();
        try self.workOwner().charge(1);
        if (self.folded_values) |values| if (index < values.len) if (values[index]) |value| return value;
        const instruction = &self.program.instructions[index];
        // Resolve the frame slot once. Publish only after all result checks.
        const volatile_slot: ?*?Datum = if (self.limits.volatile_values) |values| blk: {
            if (instruction.operation != .call or instruction.operation.call.function.volatility() != .@"volatile") break :blk null;
            if (index >= values.len) return error.InvalidSqlProgram;
            if (values[index]) |value| return value;
            break :blk &values[index];
        } else null;
        if (self.program.constant_numerics.get(index)) |number| return Datum.typedNumeric(number);
        var result: Datum = switch (instruction.operation) {
            .parameter => |slot| blk: {
                if (self.typed_parameters) |parameters| {
                    if (slot >= parameters.len) return error.InvalidSqlParameters;
                    break :blk parameters[slot];
                }
                if (self.program.invocation != null) return error.InvalidSqlParameters;
                if (instruction.type.kind == .array) return error.UnsupportedSqlShape;
                if (slot >= self.parameters.len) return error.InvalidSqlParameters;
                const value = self.parameters[slot];
                if (value == .null) break :blk .{};
                // Compatibility ingress supplies decoded logical JSON values,
                // not PostgreSQL text-format bytes. A JSON string stays a
                // string even when its contents happen to be valid JSON text.
                if (instruction.type.kind == .json) break :blk Datum.json(value);
                if (instruction.type.kind == .bytea) {
                    if (value != .string) return error.SqlTypeMismatch;
                    break :blk try self.parseBytes(value.string);
                }
                if (instruction.type.enum_view != null) break :blk try @import("describe.zig").coerceDatumTyped(self.alloc, Datum.json(value), instruction.type);
                if (instruction.type.kind != null) if (@import("range/value.zig").kindFromType(instruction.type.kind.?)) |range_kind| {
                    if (value != .string) return error.SqlTypeMismatch;
                    var context = self.numericContext();
                    break :blk try self.ownRange(try @import("range/value.zig").parseLeaky(&context, range_kind, value.string));
                };
                if (instruction.type.temporal_kind) |temporal_kind| {
                    if (value != .string) return error.SqlTypeMismatch;
                    const parsed = try @import("temporal/text.zig").parseInput(temporal_kind, value.string);
                    try self.charge(@sizeOf(@import("temporal/value.zig").Value));
                    const owned = try self.alloc.create(@import("temporal/value.zig").Value);
                    owned.* = parsed;
                    break :blk Datum.typedTemporal(owned);
                }
                break :blk Datum.json(try self.convert(value, instruction.type.kind.?));
            },
            .column => |ordinal| try (try self.loadColumn(ordinal)).demand(),
            .cast => |cast| blk: {
                if (cast.domain_check) {
                    const view = instruction.type.domainView() orelse return error.InvalidSqlProgram;
                    const datum = try self.runDatum(cast.operand, depth + 1);
                    try self.validateDomainDatum(view, datum, if (cast.domain_source) referenceOf(view) else null);
                    break :blk datum;
                }
                if (cast.type == .array) if (self.program.constant_arrays.get(index)) |prepared| {
                    try self.charge(try prepared.retainedBytes());
                    break :blk Datum.typedArray(prepared);
                };
                if (self.program.constant_inputs.get(index)) |input| {
                    if (input.array) |array| try self.charge(try array.retainedBytes());
                    break :blk if (!self.input_validation and cast.numeric_modifier != null) try self.constrainNumeric(input, cast.numeric_modifier.?) else input;
                }
                if (cast.type == .array and cast.element_type != null and cast.numeric_modifier == null) {
                    // A leaf operand cannot contain a composable producer.
                    // Keep trivial row casts out of recursive eligibility work.
                    const operand = self.program.instructions[cast.operand].operation;
                    if (operand != .column and operand != .parameter and operand != .literal) if (try self.fusedConcat(index, depth)) |value| break :blk value;
                }
                const datum = try self.runDatum(cast.operand, depth + 1);
                if (datum.sql_null) break :blk .{};
                if (cast.enum_view) |view| {
                    if (cast.type != .enumeration) return error.InvalidSqlProgram;
                    break :blk try @import("describe.zig").coerceDatumTyped(self.alloc, datum, .{ .kind = .enumeration, .enum_view = view });
                }
                if (cast.type == .void) {
                    if (!datum.isVoid() and datum.value != .string) return error.SqlCannotCoerce;
                    break :blk Datum.voidValue();
                }
                if (datum.isVoid()) {
                    if (cast.type != .string) return error.SqlCannotCoerce;
                    break :blk Datum.json(.{ .string = "" });
                }
                if (datum.bytes()) |bytes| {
                    if (cast.type == .bytea) break :blk datum;
                    if (cast.type != .string) return error.SqlCannotCoerce;
                    const text = try @import("bytea_value.zig").formatAlloc(self.alloc, bytes, self.limits.output_bytes -| self.bytes);
                    try self.charge(text.len);
                    break :blk Datum.json(.{ .string = text });
                }
                if (cast.type == .bytea) {
                    if (datum.value != .string) return error.SqlCannotCoerce;
                    try self.workOwner().charge(datum.value.string.len);
                    break :blk try self.parseBytes(datum.value.string);
                }
                if (datum.enumeration()) |atom| {
                    try datum.validateTemporal();
                    if (cast.type != .string) return error.SqlCannotCoerce;
                    try self.charge(atom.text.len);
                    break :blk Datum.json(.{ .string = try self.alloc.dupe(u8, atom.text) });
                }
                if (datum.range()) |range| {
                    if (cast.type == self.program.instructions[cast.operand].type.kind) break :blk datum;
                    if (cast.type != .string) return error.SqlCannotCoerce;
                    var context = self.numericContext();
                    const text = try @import("range/value.zig").formatLeaky(&context, range.*);
                    try self.charge(text.len);
                    break :blk Datum.json(.{ .string = text });
                }
                if (@import("range/value.zig").kindFromType(cast.type)) |range_kind| {
                    if (datum.value != .string) return error.SqlCannotCoerce;
                    var context = self.numericContext();
                    const range = try @import("range/value.zig").parseLeaky(&context, range_kind, datum.value.string);
                    try self.charge(datum.value.string.len * 2);
                    break :blk try self.ownRange(range);
                }
                if (datum.temporal() != null) {
                    try datum.validateTemporal();
                    if (cast.type == .datetime and cast.element_type == null) {
                        const target = cast.temporal_kind orelse .timestamp_tz;
                        if (datum.temporal().?.kind() == target) break :blk datum;
                        const converted = try @import("temporal/cast.zig").castUtc(datum.temporal().?.*, target);
                        try self.charge(@sizeOf(@import("temporal/value.zig").Value));
                        const owned = try self.alloc.create(@import("temporal/value.zig").Value);
                        owned.* = converted;
                        break :blk Datum.typedTemporal(owned);
                    }
                    if (cast.type != .string) return error.UnsupportedSqlShape;
                    break :blk Datum.json(.{ .string = try self.temporalText(datum) });
                }
                if (cast.type == .datetime) {
                    const temporal_kind = cast.temporal_kind orelse .timestamp_tz;
                    if (datum.value != .string) return error.SqlCannotCoerce;
                    const value = try @import("temporal/text.zig").parseInput(temporal_kind, datum.value.string);
                    try self.charge(@sizeOf(@import("temporal/value.zig").Value));
                    const owned = try self.alloc.create(@import("temporal/value.zig").Value);
                    owned.* = value;
                    break :blk Datum.typedTemporal(owned);
                }
                if (cast.type == .array) {
                    if (datum.array == null and datum.value == .string) {
                        const decoded = try @import("array/text.zig").decodeLeaky(self.alloc, cast.element_type orelse return error.InvalidSqlProgram, datum.value.string, .{ .values = .{ .bytes = self.limits.output_bytes -| self.outputBytes().*, .work = self.remainingSteps() }, .context = self.workOwner() });
                        try self.charge(decoded.allocated_bytes + @sizeOf(arrays.Value));
                        const value = try self.alloc.create(arrays.Value);
                        value.* = decoded.value;
                        const converted = Datum.typedArray(value);
                        break :blk if (!self.input_validation and cast.numeric_modifier != null) try self.constrainNumeric(converted, cast.numeric_modifier.?) else converted;
                    }
                    const converted = try self.castArray(datum, cast.element_type orelse return error.InvalidSqlProgram);
                    break :blk if (!self.input_validation and cast.numeric_modifier != null) try self.constrainNumeric(converted, cast.numeric_modifier.?) else converted;
                }
                if (datum.array) |array| {
                    if (cast.type != .string) return error.SqlTypeMismatch;
                    var text: std.Io.Writer.Allocating = .init(self.alloc);
                    defer text.deinit();
                    @import("array/text.zig").encode(self.alloc, array.*, &text.writer, .{ .wire_bytes = self.limits.output_bytes -| self.bytes, .context = self.workOwner() }) catch |err|
                        return if (err == error.WriteFailed) error.OutOfMemory else err;
                    const owned = try text.toOwnedSlice();
                    errdefer self.alloc.free(owned);
                    try self.charge(owned.len);
                    break :blk Datum.json(.{ .string = owned });
                }
                if (cast.element_type) |target| {
                    const source = self.program.instructions[cast.operand].type;
                    const source_element = source.element_type orelse (if (source.kind == null or source.kind == .datetime or source.kind == .number) null else try arrayElementType(source.kind.?));
                    if (source_element == .jsonb and datum.value == .null and target != .text and target != .jsonb) break :blk .{};
                    const converted = try self.castDatumBuiltin(datum, source_element, target);
                    break :blk if (!self.input_validation and cast.numeric_modifier != null) try self.constrainNumeric(converted, cast.numeric_modifier.?) else converted;
                }
                if (datum.numeric != null) break :blk try self.castDatumBuiltin(datum, .numeric, try arrayElementType(cast.type));
                if (cast.type == .string and self.program.instructions[cast.operand].type.kind == .json) break :blk Datum.json(.{ .string = try self.jsonText(datum.value) });
                if (cast.type == .json and self.program.instructions[cast.operand].type.kind == .json) break :blk datum;
                if (datum.value == .null and cast.type == .string) break :blk Datum.json(.{ .string = "null" });
                if (datum.value == .null and cast.type != .json) return error.SqlTypeMismatch;
                break :blk Datum.json(try self.convert(datum.value, cast.type));
            },
            .unary => |unary| if (unary.op == .is_null or unary.op == .is_not_null or unary.op == .is_unknown or unary.op == .is_not_unknown) blk: {
                const datum = try self.runDatum(unary.operand, depth + 1);
                break :blk Datum.json(.{ .bool = datum.sql_null == (unary.op == .is_null or unary.op == .is_unknown) });
            } else if (instruction.type.element_type == .numeric) blk: {
                const operand = try self.runDatum(unary.operand, depth + 1);
                if (operand.sql_null) break :blk .{};
                const exact = try self.castDatumBuiltin(operand, self.program.instructions[unary.operand].type.element_type, .numeric);
                if (unary.op == .positive) break :blk exact;
                if (unary.op != .negative) return error.SqlTypeMismatch;
                const number = try self.alloc.create(@import("numeric/value.zig").Value);
                number.* = exact.numeric.?.*;
                switch (number.kind) {
                    .positive_infinity => number.kind = .negative_infinity,
                    .negative_infinity => number.kind = .positive_infinity,
                    .finite => if (!number.isZero()) {
                        number.negative = !number.negative;
                    },
                    .nan => {},
                }
                try self.charge(@sizeOf(@import("numeric/value.zig").Value));
                break :blk Datum.typedNumeric(number);
            } else Datum.fromJson(try self.runLegacy(index, depth)),
            .binary => |binary| if (binary.op == .json_get or binary.op == .json_text) blk: {
                const left = try self.runDatum(binary.left, depth + 1);
                const right = try self.runDatum(binary.right, depth + 1);
                if (left.sql_null or right.sql_null) break :blk .{};
                if (left.array != null or right.array != null) return error.SqlTypeMismatch;
                const value: Json = if (left.value == .object and right.value == .string)
                    left.value.object.get(right.value.string) orelse break :blk .{}
                else if (left.value == .array and right.value == .integer) selected: {
                    const items = left.value.array.items;
                    const slot = if (right.value.integer < 0) @as(i128, @intCast(items.len)) + right.value.integer else right.value.integer;
                    if (slot < 0 or slot >= items.len) break :blk .{};
                    break :selected items[@intCast(slot)];
                } else break :blk .{};
                if (binary.op == .json_get) break :blk Datum.json(value);
                if (value == .null) break :blk .{};
                break :blk Datum.json(.{ .string = if (value == .string) value.string else try self.jsonText(value) });
            } else if (binary.op == .add or binary.op == .subtract or binary.op == .multiply or binary.op == .divide or binary.op == .modulo) blk: {
                var left = try self.runDatum(binary.left, depth + 1);
                var right = try self.runDatum(binary.right, depth + 1);
                if (left.sql_null or right.sql_null) break :blk .{};
                if (instruction.type.kind == .datetime) {
                    try left.validateTemporal();
                    try right.validateTemporal();
                    var stamp = try temporalArithmeticValue(left, self.program.instructions[binary.left].type);
                    var shift = try temporalArithmeticValue(right, self.program.instructions[binary.right].type);
                    if (stamp.kind() == .interval) std.mem.swap(@import("temporal/value.zig").Value, &stamp, &shift);
                    if (shift.kind() != .interval) return error.SqlTypeMismatch;
                    const source = switch (stamp) {
                        .timestamp, .timestamp_tz => |v| v,
                        else => return error.SqlTypeMismatch,
                    };
                    const result = try @import("temporal/math.zig").timestamp(source, shift.interval, binary.op == .subtract);
                    try self.charge(@sizeOf(@import("temporal/value.zig").Value));
                    const owned = try self.alloc.create(@import("temporal/value.zig").Value);
                    owned.* = if (stamp.kind() == .timestamp) .{ .timestamp = result } else .{ .timestamp_tz = result };
                    break :blk Datum.typedTemporal(owned);
                }
                if (instruction.type.element_type == .numeric) {
                    left = try self.castDatumBuiltin(left, self.program.instructions[binary.left].type.element_type, .numeric);
                    right = try self.castDatumBuiltin(right, self.program.instructions[binary.right].type.element_type, .numeric);
                    break :blk try self.numericArithmetic(binary.op, left, right);
                }
                if (left.numeric != null) left = try self.castDatumBuiltin(left, .numeric, instruction.type.element_type orelse .float64);
                if (right.numeric != null) right = try self.castDatumBuiltin(right, .numeric, instruction.type.element_type orelse .float64);
                if (left.value == .null or right.value == .null) break :blk .{};
                break :blk Datum.json(try arithmetic(binary.op, left.value, right.value));
            } else if (binary.op == .concat and instruction.type.kind == .json) blk: {
                const left = try self.runDatum(binary.left, depth + 1);
                const right = try self.runDatum(binary.right, depth + 1);
                if (left.sql_null or right.sql_null) break :blk .{};
                if (left.array != null or right.array != null) return error.SqlTypeMismatch;
                var work = self.workBudget();
                const joined = try @import("json_concat.zig").concat(self.alloc, left.value, right.value, self.limits.output_bytes -| self.outputBytes().*, &work);
                try self.charge(joined.allocated_bytes);
                break :blk Datum.json(joined.value);
            } else if (binary.op == .eq or binary.op == .neq or binary.op == .lt or binary.op == .lte or binary.op == .gt or binary.op == .gte or binary.op == .is_distinct or binary.op == .is_not_distinct) blk: {
                var left = try self.runDatum(binary.left, depth + 1);
                var right = try self.runDatum(binary.right, depth + 1);
                // Numeric/real operators resolve in double precision, while
                // NUMERIC/integer comparisons retain exact integer identity.
                if ((left.numeric != null and right.value == .float) or (right.numeric != null and left.value == .float)) {
                    if (left.numeric != null) left = try self.castDatumBuiltin(left, .numeric, .float64);
                    if (right.numeric != null) right = try self.castDatumBuiltin(right, .numeric, .float64);
                }
                if (binary.op == .is_distinct or binary.op == .is_not_distinct) {
                    const equal = if (left.sql_null or right.sql_null) left.sql_null and right.sql_null else (try self.compareValues(left, right)) == .eq;
                    break :blk Datum.json(.{ .bool = equal == (binary.op == .is_not_distinct) });
                }
                if (left.sql_null or right.sql_null) break :blk .{};
                break :blk Datum.json(comparison(binary.op, try self.compareValues(left, right)));
            } else Datum.fromJson(try self.runLegacy(index, depth)),
            .case_when => |case| blk: {
                break :blk if (try self.selectedCase(case, depth)) |selected| try self.runDatum(selected, depth + 1) else .{};
            },
            .in_list => |list| blk: {
                const operand = try self.runDatum(list.operand, depth + 1);
                var unknown = operand.sql_null;
                for (list.values) |item| {
                    const value = try self.runDatum(item, depth + 1);
                    if (operand.sql_null or value.sql_null) {
                        unknown = true;
                        continue;
                    }
                    if ((try self.compareValues(operand, value)) == .eq) break :blk Datum.json(.{ .bool = !list.negated });
                }
                break :blk if (unknown) .{} else Datum.json(.{ .bool = list.negated });
            },
            .call => |call| blk: {
                if (call.routine) |routine| {
                    if (call.function != .@"$routine" or call.args.len > @import("routine_bindings.zig").max_arguments) return error.InvalidSqlProgram;
                    if (routine.strict) for (call.args) |arg| if (self.literalNull(arg)) break :blk .{};
                    var local_arguments: [8]Datum = undefined;
                    const arguments = if (call.args.len <= local_arguments.len) local_arguments[0..call.args.len] else wide: {
                        try self.charge(call.args.len * @sizeOf(Datum));
                        break :wide try self.alloc.alloc(Datum, call.args.len);
                    };
                    defer if (call.args.len > local_arguments.len) self.alloc.free(arguments);
                    var null_argument = false;
                    for (call.args, arguments) |arg, *value| {
                        value.* = try self.runDatum(arg, depth + 1);
                        null_argument = null_argument or value.sql_null;
                    }
                    if (routine.strict and null_argument) break :blk .{};
                    if (routine.native_call) |native_call| {
                        if (self.limits.checkpoint) |check| try check(self.limits.checkpoint_context);
                        const result = try native_call.invoke(native_call.ptr, self.alloc, arguments, self.limits);
                        _ = try self.validateJson(result.value, 0);
                        break :blk result;
                    }
                    var callee = self.*;
                    callee.program = routine.program;
                    callee.cells = arguments;
                    callee.parameters = &.{};
                    callee.typed_parameters = arguments;
                    callee.folded_values = null;
                    callee.parameter_lookup = .{};
                    callee.limits.effect_work = self.workOwner();
                    callee.work_owner = null;
                    // The complete scalar invocation is cached at this caller's
                    // instruction identity. Child instruction ordinals must not
                    // alias another program's suspended-effect cache.
                    callee.limits.volatile_values = null;
                    callee.limits.sequence_values = null;
                    callee.limits.advisory_values = null;
                    callee.limits.decision_values = null;
                    if (routine.program.externalEffects()) {
                        if (self.limits.call_frames) |frames| {
                            const count = frames.frames.count();
                            const frame = try frames.child(self.alloc, self.limits.call_frame_id, index, routine.program);
                            if (frames.frames.count() != count) try self.charge(@sizeOf(CallFrames.Frame) +| frame.values.len *| @sizeOf(?Datum));
                            callee.limits.call_frame_id = frame.id;
                            callee.limits.volatile_values = frame.values;
                            callee.limits.sequence_values = frame.values;
                            callee.limits.advisory_values = frame.values;
                            callee.limits.decision_values = frame.values;
                        }
                    }

                    defer {
                        self.bytes = callee.bytes;
                        self.input_bytes = callee.input_bytes;
                        self.pattern_steps = callee.pattern_steps;
                    }
                    break :blk try callee.runDatum(routine.program.root, depth + 1);
                }
                if (call.function == .@"$routine") return error.InvalidSqlProgram;
                if (call.function.advisoryEffect()) |advisory| {
                    if (self.limits.advisory_values) |values| if (values[index]) |value| break :blk value;
                    for (call.args) |arg| if (self.literalNull(arg)) break :blk .{};
                    const args = try self.alloc.alloc(Datum, call.args.len);
                    var null_argument = false;
                    for (call.args, args) |arg, *value| {
                        value.* = try self.runDatum(arg, depth + 1);
                        null_argument = null_argument or value.sql_null;
                    }
                    if (null_argument) break :blk .{};
                    if (self.limits.advisory_demand) |pending| pending.* = .{ .instruction = index, .destination = if (self.limits.advisory_values) |values| &values[index] else null, .function = advisory, .args = args };
                    return error.AdvisoryNotEvaluated;
                }
                if (call.function.sequenceEffect()) |sequence_function| {
                    if (self.limits.sequence_values) |values| if (values[index]) |value| break :blk value;
                    // PostgreSQL simplifies strict calls with a constant NULL
                    // before executing volatile siblings. A row/parameter NULL
                    // remains runtime evaluation and does not skip arguments.
                    for (call.args) |arg| if (self.literalNull(arg)) break :blk .{};
                    const args = try self.alloc.alloc(Datum, call.args.len);
                    var null_argument = false;
                    for (call.args, args) |arg, *value| {
                        value.* = try self.runDatum(arg, depth + 1);
                        null_argument = null_argument or value.sql_null;
                    }
                    if (null_argument) break :blk .{};
                    if (self.limits.sequence_demand) |pending| pending.* = .{ .instruction = index, .destination = if (self.limits.sequence_values) |values| &values[index] else null, .function = sequence_function, .reference = self.program.sequence_references.get(index), .args = args };
                    return error.SequenceNotEvaluated;
                }

                const ranges = @import("range/value.zig");
                if (rangeConstructor(call.function)) |range_kind| {
                    const left = try self.runDatum(call.args[0], depth + 1);
                    const right = try self.runDatum(call.args[1], depth + 1);
                    const bounds: []const u8 = if (call.args.len == 2) "[)" else flags: {
                        const input = try self.runDatum(call.args[2], depth + 1);
                        if (input.sql_null) break :blk .{};
                        if (input.value != .string) return error.SqlUndefinedFunction;
                        break :flags input.value.string;
                    };
                    if (bounds.len != 2 or (bounds[0] != '[' and bounds[0] != '(') or (bounds[1] != ']' and bounds[1] != ')')) return error.SqlInvalidParameterValue;
                    var context = self.numericContext();
                    break :blk try self.ownRange(try ranges.canonical(&context, .{
                        .kind = range_kind,
                        .lower = if (left.sql_null) null else try rangeEndpointDatum(left, range_kind),
                        .upper = if (right.sql_null) null else try rangeEndpointDatum(right, range_kind),
                        .lower_inc = bounds[0] == '[',
                        .upper_inc = bounds[1] == ']',
                    }));
                }
                if (rangeInformation(call.function) or call.function == .lower or call.function == .upper or call.function == .@"$contains" or call.function == .@"$overlaps") {
                    const source_type = self.program.instructions[call.args[0]].type.kind;
                    if (source_type != null and ranges.kindFromType(source_type.?) != null) {
                        const input = try self.runDatum(call.args[0], depth + 1);
                        if (input.sql_null) break :blk .{};
                        const range = input.range() orelse return error.SqlTypeMismatch;
                        if (call.function == .lower or call.function == .upper) {
                            const point = if (range.empty) null else if (call.function == .lower) range.lower else range.upper;
                            if (point == null) break :blk .{};
                            switch (point.?) {
                                .number => |v| {
                                    try self.charge(@sizeOf(@import("numeric/value.zig").Value));
                                    const owned = try self.alloc.create(@import("numeric/value.zig").Value);
                                    owned.* = v;
                                    break :blk Datum.typedNumeric(owned);
                                },
                                .date, .timestamp => {
                                    try self.charge(@sizeOf(@import("temporal/value.zig").Value));
                                    const owned = try self.alloc.create(@import("temporal/value.zig").Value);
                                    owned.* = switch (point.?) {
                                        .date => |v| .{ .date = v },
                                        .timestamp => |v| if (range.kind == .tsrange) .{ .timestamp = v } else .{ .timestamp_tz = v },
                                        else => unreachable,
                                    };
                                    break :blk Datum.typedTemporal(owned);
                                },
                            }
                        }
                        if (rangeInformation(call.function)) break :blk Datum.json(.{ .bool = switch (call.function) {
                            .isempty => range.empty,
                            .lower_inc => range.lower_inc,
                            .upper_inc => range.upper_inc,
                            .lower_inf => !range.empty and range.lower == null,
                            .upper_inf => !range.empty and range.upper == null,
                            else => unreachable,
                        } });
                        const other = try self.runDatum(call.args[1], depth + 1);
                        if (other.sql_null) break :blk .{};
                        var context = self.numericContext();
                        const accepted = if (call.function == .@"$overlaps") try ranges.overlaps(&context, range.*, (other.range() orelse return error.SqlTypeMismatch).*) else if (other.range()) |rhs| try ranges.contains(&context, range.*, rhs.*) else try ranges.containsPoint(&context, range.*, try rangeEndpointDatum(other, range.kind));
                        break :blk Datum.json(.{ .bool = accepted });
                    }
                }
                if (call.function == .date_trunc) {
                    const unit = try self.runDatum(call.args[0], depth + 1);
                    const source = try self.runDatum(call.args[1], depth + 1);
                    if (unit.sql_null or source.sql_null) break :blk .{};
                    if (unit.value != .string) return error.SqlUndefinedFunction;
                    const temporal = @import("temporal/value.zig");
                    const value = if (source.temporal()) |native| native.* else raw: {
                        if (source.value != .string) return error.SqlUndefinedFunction;
                        break :raw try @import("temporal/text.zig").parseInput(.timestamp_tz, source.value.string);
                    };
                    if (value.kind() != .timestamp_tz) return error.UnsupportedSqlShape;
                    const truncated = try @import("temporal/extract.zig").truncate(value.timestamp_tz, unit.value.string);
                    try self.charge(@sizeOf(temporal.Value));
                    const owned = try self.alloc.create(temporal.Value);
                    owned.* = .{ .timestamp_tz = truncated };
                    break :blk Datum.typedTemporal(owned);
                }
                if (call.function == .extract or call.function == .date_part) {
                    const unit = try self.runDatum(call.args[0], depth + 1);
                    const source = try self.runDatum(call.args[1], depth + 1);
                    if (unit.sql_null or source.sql_null) break :blk .{};
                    if (unit.value != .string) return error.SqlUndefinedFunction;
                    const temporal = @import("temporal/value.zig");
                    const timestamp = if (source.temporal()) |value| t: {
                        if (value.kind() != .timestamp_tz) return error.SqlUndefinedFunction;
                        break :t value.timestamp_tz;
                    } else t: {
                        if (source.value != .string) return error.SqlUndefinedFunction;
                        const ns = datetime.parseDateTimeToSignedNs(source.value.string) orelse return error.InvalidSqlDateTime;
                        break :t try temporal.Timestamp.fromUnixNanoseconds(ns);
                    };
                    const part = try @import("temporal/extract.zig").timestamp(timestamp, unit.value.string);
                    if (call.function == .date_part) {
                        const numerator: f64 = @floatFromInt(part.coefficient);
                        break :blk Datum.json(.{ .float = numerator / std.math.pow(f64, 10, @floatFromInt(part.scale)) });
                    }
                    const exact = @import("numeric/value.zig");
                    var context = self.numericContext();
                    var value = try exact.fromScaledInteger(&context, part.coefficient, part.scale);
                    errdefer value.deinit();
                    try self.charge(@sizeOf(exact.Value) + value.allocation.len * @sizeOf(u16));
                    const owned = try self.alloc.create(exact.Value);
                    owned.* = value.value;
                    break :blk Datum.typedNumeric(owned);
                }
                if (indexedBytea(call.function)) {
                    const input = try self.runDatum(call.args[0], depth + 1);
                    const offset = try self.runDatum(call.args[1], depth + 1);
                    const replacement = if (call.args.len == 3) try self.runDatum(call.args[2], depth + 1) else null;
                    if (input.sql_null or offset.sql_null or (replacement != null and replacement.?.sql_null)) break :blk .{};
                    if (offset.value != .integer or (replacement != null and replacement.?.value != .integer)) return error.SqlTypeMismatch;
                    const bytes = input.bytes() orelse return error.SqlTypeMismatch;
                    const bits = bitOffset(call.function);
                    const raw_offset = std.math.cast(u64, offset.value.integer) orelse return error.SqlArraySubscriptError;
                    const position = std.math.cast(usize, if (bits) raw_offset >> 3 else raw_offset) orelse return error.SqlArraySubscriptError;
                    if (position >= bytes.len) return error.SqlArraySubscriptError;
                    // For bytea, bit zero is the low bit of the first octet.
                    const shift: u3 = @truncate(raw_offset);
                    const value = replacement orelse break :blk Datum.json(.{ .integer = if (bits) (bytes[position] >> shift) & 1 else bytes[position] });
                    if (bits and value.value.integer != 0 and value.value.integer != 1) return error.SqlInvalidParameterValue;

                    // Parameters, columns and bytea slices can alias the same
                    // storage. Modify only the caller's result copy.
                    try self.charge(@sizeOf(Bytea.Value) + bytes.len);
                    try self.workOwner().charge(bytes.len);
                    const owned = try self.alloc.create(Bytea.Value);
                    errdefer self.alloc.destroy(owned);
                    const updated = try self.alloc.dupe(u8, bytes);
                    if (bits) {
                        const mask = @as(u8, 1) << shift;
                        updated[position] = if (value.value.integer == 1) bytes[position] | mask else bytes[position] & ~mask;
                    } else updated[position] = @intCast(value.value.integer & 0xff);
                    owned.* = .{ .bytes = updated };
                    break :blk Datum.typedBytes(owned);
                }
                if (call.function == .substring and instruction.type.kind == .bytea) {
                    const input = try self.runDatum(call.args[0], depth + 1);
                    const origin = try self.runDatum(call.args[1], depth + 1);
                    const width = if (call.args.len == 3) try self.runDatum(call.args[2], depth + 1) else null;
                    if (input.sql_null or origin.sql_null or (width != null and width.?.sql_null)) break :blk .{};
                    if (origin.value != .integer or (width != null and width.?.value != .integer)) return error.SqlTypeMismatch;
                    const bytes = input.bytes() orelse return error.SqlTypeMismatch;
                    // The requested end is relative to the original one-based
                    // start. Clamp both only after adding the optional width.
                    const start = origin.value.integer;
                    const end = if (width) |n| limit: {
                        if (n.value.integer < 0) return error.SqlSubstringError;
                        break :limit start +| n.value.integer;
                    } else std.math.maxInt(i64);
                    const first: usize = @intCast(@min(bytes.len, @max(start, 1) - 1));
                    const last: usize = @intCast(@min(bytes.len, @max(end, 1) - 1));
                    // Like text slices, borrow from the input datum's lifetime.
                    try self.charge(@sizeOf(Bytea.Value) + (last - first));
                    const slice = try self.alloc.create(Bytea.Value);
                    slice.* = .{ .bytes = bytes[first..last] };
                    break :blk Datum.typedBytes(slice);
                }
                if ((call.function == .length or call.function == .octet_length or call.function == .bit_length or call.function == .bit_count) and
                    self.program.instructions[call.args[0]].type.kind == .bytea)
                {
                    const input = try self.runDatum(call.args[0], depth + 1);
                    if (input.sql_null) break :blk .{};
                    const bytes = input.bytes() orelse return error.SqlTypeMismatch;
                    if (call.function == .bit_count) break :blk Datum.json(.{ .integer = try byteaBitCount(bytes, self.workOwner()) });
                    const scale: usize = if (call.function == .bit_length) 8 else 1;
                    if (bytes.len > @as(usize, std.math.maxInt(i32)) / scale) return error.SqlNumericOutOfRange;
                    break :blk Datum.json(.{ .integer = @intCast(bytes.len * scale) });
                }
                if (call.function == .uuid_extract_version or call.function == .uuid_extract_timestamp) {
                    const input = try self.runDatum(call.args[0], depth + 1);
                    if (input.sql_null) break :blk .{};
                    if (input.value != .string) return error.SqlUndefinedFunction;
                    const uuid = @import("../common/uuid.zig");
                    const bytes = uuid.parse(input.value.string) catch return error.SqlInvalidTextRepresentation;
                    if (call.function == .uuid_extract_version) break :blk if (uuid.version(bytes)) |v| Datum.json(.{ .integer = v }) else .{};
                    const micros = uuid.timestampUnixMicros(bytes) orelse break :blk .{};
                    const temporal = @import("temporal/value.zig");
                    const timestamp = try temporal.Timestamp.fromUnixMicroseconds(micros);
                    try self.charge(@sizeOf(temporal.Value));
                    const owned = try self.alloc.create(temporal.Value);
                    owned.* = .{ .timestamp_tz = timestamp };
                    break :blk Datum.typedTemporal(owned);
                }
                if (call.function == .crypt or call.function == .gen_salt) {
                    const codec = @import("pgcrypto_crypt.zig");
                    var inputs: [2]Datum = undefined;
                    if (!try self.strictCryptoInputs(call.args, &inputs, depth)) break :blk .{};
                    const first = inputs[0];
                    const second = if (call.args.len == 2) inputs[1] else Datum.json(.{ .integer = 0 });
                    if (first.value != .string) return error.SqlTypeMismatch;
                    var buffer: [codec.max_length]u8 = undefined;
                    defer std.crypto.secureZero(u8, &buffer);
                    const result = if (call.function == .gen_salt) salt: {
                        if (second.value != .integer) return error.SqlTypeMismatch;
                        break :salt try codec.generate(&buffer, first.value.string, second.value.integer, self.limits.execution_io, self.workOwner());
                    } else hashed: {
                        if (second.value != .string) return error.SqlTypeMismatch;
                        break :hashed try codec.hash(&buffer, first.value.string, second.value.string, self.workOwner());
                    };
                    try self.charge(result.len);
                    break :blk Datum.json(.{ .string = try self.alloc.dupe(u8, result) });
                }
                if (rawCipher(call.function)) {
                    const Cipher = @import("pgcrypto_cipher.zig").Cipher;
                    var inputs: [4]Datum = undefined;
                    if (!try self.strictCryptoInputs(call.args, &inputs, depth)) break :blk .{};
                    const data = inputs[0].bytes() orelse return error.SqlTypeMismatch;
                    const key = inputs[1].bytes() orelse return error.SqlTypeMismatch;
                    const iv = if (call.args.len == 4) inputs[2].bytes() orelse return error.SqlTypeMismatch else "";
                    const name = inputs[call.args.len - 1].value;
                    if (name != .string) return error.SqlTypeMismatch;
                    const decrypt = call.function == .decrypt or call.function == .decrypt_iv;
                    const cipher = try Cipher.parse(name.string, decrypt, self.workOwner());
                    const capacity = try cipher.capacity(data.len);
                    try self.charge(@sizeOf(Bytea.Value));
                    try self.charge(capacity);
                    const owned = try self.alloc.create(Bytea.Value);
                    errdefer self.alloc.destroy(owned);
                    const bytes = try self.alloc.alloc(u8, capacity);
                    errdefer self.alloc.free(bytes);
                    const n = try cipher.transform(bytes, data, key, iv, self.workOwner());
                    owned.* = .{ .bytes = bytes[0..n] };
                    break :blk Datum.typedBytes(owned);
                }
                const fixed_digest = byteaDigest(call.function);
                if (fixed_digest != null or call.function == .digest or call.function == .hmac or call.function == .gen_random_bytes) {
                    const codec = @import("pgcrypto_hash.zig");
                    var inputs: [3]Datum = undefined;
                    if (!try self.strictCryptoInputs(call.args, &inputs, depth)) break :blk .{};
                    const random = call.function == .gen_random_bytes;
                    const algorithm: ?codec.Algorithm = if (random) null else fixed_digest orelse selected: {
                        const name = inputs[call.args.len - 1].value;
                        if (name != .string) return error.SqlTypeMismatch;
                        break :selected try codec.Algorithm.parse(name.string);
                    };
                    const size = if (algorithm) |selected| selected.outputSize() else requested: {
                        const count = inputs[0].value;
                        if (count != .integer) return error.SqlTypeMismatch;
                        if (count.integer < 1 or count.integer > 1024) return error.PgcryptoRandomByteCount;
                        break :requested @as(usize, @intCast(count.integer));
                    };
                    try self.charge(size + @sizeOf(Bytea.Value));
                    const bytes = try self.alloc.alloc(u8, size);
                    errdefer {
                        std.crypto.secureZero(u8, bytes);
                        self.alloc.free(bytes);
                    }
                    if (algorithm) |selected| {
                        const data = if (fixed_digest != null) inputs[0].bytes() orelse return error.SqlTypeMismatch else try cryptoBytes(inputs[0]);
                        const key = if (call.function == .hmac) try cryptoBytes(inputs[1]) else null;
                        try selected.compute(bytes, data, key, self.workOwner());
                    } else {
                        const io = self.limits.execution_io orelse return error.SqlEntropyUnavailable;
                        try self.workOwner().charge(size);
                        io.randomSecure(bytes) catch |err| switch (err) {
                            error.Canceled => return error.Canceled,
                            else => return error.SqlEntropyUnavailable,
                        };
                    }
                    const owned = try self.alloc.create(Bytea.Value);
                    owned.* = .{ .bytes = bytes };
                    break :blk Datum.typedBytes(owned);
                }
                if (call.function == .pgp_key_id) {
                    const input = try self.runDatum(call.args[0], depth + 1);
                    if (input.sql_null) break :blk .{};
                    const data = input.bytes() orelse return error.SqlTypeMismatch;
                    var id: [16]u8 = undefined;
                    const text = try @import("pgcrypto_value.zig").keyId(data, &id, self.workOwner());
                    try self.charge(text.len);
                    break :blk Datum.json(.{ .string = try self.alloc.dupe(u8, text) });
                }
                if (call.function == .armor or call.function == .dearmor) {
                    var inputs: [3]Datum = undefined;
                    if (!try self.strictCryptoInputs(call.args, &inputs, depth)) break :blk .{};
                    const input = inputs[0];
                    const codec = @import("pgcrypto_armor.zig");
                    const limit = self.limits.output_bytes -| self.outputBytes().*;
                    if (call.function == .armor) {
                        const data = input.bytes() orelse return error.SqlTypeMismatch;
                        const headers: ?codec.Headers = if (call.args.len == 3) .{
                            .keys = inputs[1].array orelse return error.SqlTypeMismatch,
                            .values = inputs[2].array orelse return error.SqlTypeMismatch,
                        } else null;
                        const text = try codec.encode(self.alloc, data, headers, limit, self.workOwner());
                        errdefer {
                            std.crypto.secureZero(u8, text);
                            self.alloc.free(text);
                        }
                        try self.charge(text.len);
                        break :blk Datum.json(.{ .string = text });
                    }
                    if (input.value != .string) return error.SqlTypeMismatch;
                    const bytes = try codec.decode(self.alloc, input.value.string, limit, self.workOwner());
                    errdefer {
                        std.crypto.secureZero(u8, bytes);
                        self.alloc.free(bytes);
                    }
                    try self.charge(bytes.len + @sizeOf(Bytea.Value));
                    const owned = try self.alloc.create(Bytea.Value);
                    owned.* = .{ .bytes = bytes };
                    break :blk Datum.typedBytes(owned);
                }
                if (pgpSignature(call.function)) |pgp| {
                    var inputs: [3]Datum = undefined;
                    if (!try self.strictCryptoInputs(call.args, &inputs, depth)) break :blk .{};
                    const input = inputs[0];
                    const pass = inputs[1];
                    if (!pgp.public_key and pass.value != .string) return error.SqlTypeMismatch;
                    const value = if (pgp.input == .bytea) input.bytes() orelse return error.SqlTypeMismatch else if (input.value == .string) input.value.string else return error.SqlTypeMismatch;
                    const codec = @import("pgcrypto_value.zig");
                    const profile = if (call.args.len == 3) selected: {
                        const options = inputs[2];
                        if (options.value != .string) return error.SqlTypeMismatch;
                        try self.workOwner().charge(options.value.string.len);
                        break :selected try codec.parseOptionsFor(options.value.string, if (pgp.encrypting) .encrypt else .decrypt);
                    } else codec.Options{};
                    const limit = self.limits.output_bytes -| self.outputBytes().*;
                    const bytes = if (pgp.encrypting) encrypted: {
                        const io = self.limits.execution_io orelse return error.SqlEntropyUnavailable;
                        var entropy: [codec.entropy_size]u8 = undefined;
                        defer std.crypto.secureZero(u8, &entropy);
                        io.randomSecure(&entropy) catch |err| switch (err) {
                            error.Canceled => return error.Canceled,
                            else => return error.SqlEntropyUnavailable,
                        };
                        const kind: codec.Kind = if (pgp.input == .bytea) .binary else .text;
                        if (pgp.public_key) break :encrypted try codec.encryptPublic(self.alloc, profile, kind, value, pass.bytes() orelse return error.SqlTypeMismatch, &entropy, io, limit, self.workOwner());
                        break :encrypted try codec.encrypt(self.alloc, profile, kind, value, pass.value.string, &entropy, limit, self.workOwner());
                    } else try codec.decryptWithOptions(self.alloc, profile, if (pgp.result == .bytea) .binary else .text, value, pass.value.string, limit, self.workOwner());
                    errdefer {
                        std.crypto.secureZero(u8, bytes);
                        self.alloc.free(bytes);
                    }
                    try self.charge(bytes.len);
                    if (pgp.result == .string) break :blk Datum.json(.{ .string = bytes });
                    try self.charge(@sizeOf(Bytea.Value));
                    const owned = try self.alloc.create(Bytea.Value);
                    owned.* = .{ .bytes = bytes };
                    break :blk Datum.typedBytes(owned);
                }
                if (call.function == .convert) {
                    var inputs: [3]Datum = undefined;
                    if (!try self.strictCryptoInputs(call.args, &inputs, depth)) break :blk .{};
                    const bytes = inputs[0].bytes() orelse return error.SqlTypeMismatch;
                    if (inputs[1].value != .string or inputs[2].value != .string) return error.SqlTypeMismatch;
                    var work = self.workBudget();
                    try self.charge(@sizeOf(Bytea.Value));
                    const limit = self.limits.output_bytes -| self.outputBytes().*;
                    const output = try @import("text_conversion.zig").transcodeAlloc(self.alloc, bytes, inputs[1].value.string, inputs[2].value.string, limit, &work) orelse {
                        try self.charge(bytes.len);
                        break :blk inputs[0];
                    };
                    errdefer {
                        std.crypto.secureZero(u8, output);
                        self.alloc.free(output);
                    }
                    try self.charge(output.len);
                    const owned = try self.alloc.create(Bytea.Value);
                    owned.* = .{ .bytes = output };
                    break :blk Datum.typedBytes(owned);
                }
                if (call.function == .convert_from or call.function == .convert_to or call.function == .encode or call.function == .decode) {
                    const binary_input = call.function == .convert_from or call.function == .encode;
                    const input = try self.runDatum(call.args[0], depth + 1);
                    const encoding = try self.runDatum(call.args[1], depth + 1);
                    if (input.sql_null or encoding.sql_null) break :blk .{};
                    if (encoding.value != .string) return error.SqlTypeMismatch;
                    const bytes = if (binary_input) input.bytes() orelse return error.SqlTypeMismatch else if (input.value == .string) input.value.string else return error.SqlTypeMismatch;
                    var work = self.workBudget();
                    if (call.function == .convert_from) if (try @import("text_conversion.zig").borrowUtf8(bytes, encoding.value.string, self.limits.output_bytes -| self.bytes, &work)) |borrowed| {
                        try self.charge(borrowed.len);
                        break :blk Datum.json(.{ .string = borrowed });
                    };
                    const output = if (call.function == .encode or call.function == .decode) try @import("binary_encoding.zig").convertAlloc(self.alloc, bytes, encoding.value.string, binary_input, self.limits.output_bytes -| self.bytes, &work) else try @import("text_conversion.zig").convertAlloc(self.alloc, bytes, encoding.value.string, call.function == .convert_from, self.limits.output_bytes -| self.bytes, &work);
                    try self.charge(output.len);
                    if (binary_input) break :blk Datum.json(.{ .string = output });
                    try self.charge(@sizeOf(@import("bytea_value.zig").Value));
                    const owned = try self.alloc.create(@import("bytea_value.zig").Value);
                    owned.* = .{ .bytes = output };
                    break :blk Datum.typedBytes(owned);
                }
                // pgcrypto 1.4 reports the SQL provider's mode. Antfly uses
                // native Zig primitives without a FIPS provider. A host TLS
                // setting cannot enable FIPS mode for these value functions.
                if (call.function == .fips_mode) break :blk Datum.json(.{ .bool = false });
                if (call.function == .gen_random_uuid) {
                    const io = self.limits.execution_io orelse return error.SqlEntropyUnavailable;
                    const bytes = try @import("uuid_functions.zig").generate4(io);
                    try self.charge(36);
                    const text = @import("../common/uuid.zig").format(bytes);
                    break :blk Datum.json(.{ .string = try self.alloc.dupe(u8, &text) });
                }
                if (call.function == .uuidv7) {
                    var shift: ?@import("temporal/value.zig").Interval = null;
                    if (call.args.len == 1) {
                        const input = try self.runDatum(call.args[0], depth + 1);
                        if (input.sql_null) break :blk .{};
                        try input.validateTemporal();
                        const value = input.temporal() orelse return error.SqlUndefinedFunction;
                        if (value.kind() != .interval) return error.SqlUndefinedFunction;
                        shift = value.interval;
                    }
                    if (shift) |value| if (value.infinity() != 0) return error.TemporalOutOfRange;
                    const io = self.limits.execution_io orelse return error.SqlEntropyUnavailable;
                    const bytes = try @import("uuid_functions.zig").generate(io, self.limits.uuid_clock orelse &@import("uuid_functions.zig").process_clock, shift);
                    const text = @import("../common/uuid.zig").format(bytes);
                    try self.charge(text.len);
                    break :blk Datum.json(.{ .string = try self.alloc.dupe(u8, &text) });
                }
                if (call.function == .date_bin) {
                    var input: [3]@import("temporal/value.zig").Value = undefined;
                    for (call.args, &input) |arg, *output| {
                        const datum = try self.runDatum(arg, depth + 1);
                        if (datum.sql_null) break :blk .{};
                        try datum.validateTemporal();
                        output.* = try temporalArithmeticValue(datum, self.program.instructions[arg].type);
                    }
                    if (input[0] != .interval) return error.InvalidSqlProgram;
                    const bins = @import("temporal/bin.zig");
                    const stamp = try bins.bin(input[0].interval, try @import("temporal/cast.zig").asTimestamp(input[1]), try @import("temporal/cast.zig").asTimestamp(input[2]));
                    try self.charge(@sizeOf(@import("temporal/value.zig").Value));
                    const output = try self.alloc.create(@import("temporal/value.zig").Value);
                    output.* = if (instruction.type.temporal_kind == .timestamp) .{ .timestamp = stamp } else .{ .timestamp_tz = stamp };
                    break :blk Datum.typedTemporal(output);
                }
                if (clockFunction(call.function)) |function| {
                    const frame = self.limits.clock_values orelse return error.SqlClockUnavailable;
                    const precision: u8 = if (call.function == .@"$current_timestamp") p: {
                        const value = try self.runDatum(call.args[0], depth + 1);
                        if (value.sql_null or value.value != .integer or value.value.integer < 0 or value.value.integer > 6) return error.InvalidSqlProgram;
                        break :p @intCast(value.value.integer);
                    } else 6;
                    break :blk Datum.typedTemporal(if (call.function == .@"$current_date") &frame.transaction_date else try frame.value(function, precision));
                }
                if (call.function.decisionDescriptor()) |desc| {
                    if (self.limits.decision_values) |values| if (index < values.len) if (values[index]) |value| break :blk value;
                    const args = try self.alloc.alloc(Json, call.args.len);
                    for (call.args, args) |arg, *out| {
                        const value = try self.runDatum(arg, depth + 1);
                        if (value.sql_null) break :blk .{};
                        out.* = value.value;
                    }
                    if (self.limits.decision_demand) |demand| demand.* = .{ .instruction = index, .destination = if (self.limits.decision_values) |values| @constCast(&values[index]) else null, .function = desc.function, .args = args };
                    return error.DecisionNotEvaluated;
                }
                if (call.function == .auth_attribute) {
                    const view = self.program.settings orelse return error.SettingCatalogUnavailable;
                    break :blk Datum.json(.{ .string = view.policy_tenant orelse return error.RowPolicyAuthenticationRequired });
                }
                if (call.function == .@"$current_user") {
                    const view = self.program.settings orelse return error.SettingCatalogUnavailable;
                    break :blk Datum.json(.{ .string = view.sql_user orelse view.scope.principal });
                }
                if (call.function == .current_setting) {
                    const view = self.program.settings orelse return error.SettingCatalogUnavailable;
                    break :blk Datum.json(.{ .string = try view.renderDependencyLeaky(self.alloc, call.setting_identity orelse return error.InvalidSqlProgram) });
                }
                switch (call.function) {
                    .value_identity, .is_missing => {
                        const operand = self.program.instructions[call.args[0]].operation;
                        if (self.limits.column_loader) |loader| if (operand == .column) {
                            break :blk try loader.read(loader.context, self.alloc, operand.column, if (call.function == .value_identity) .identity else .missing);
                        };
                        const value = try self.runDatum(call.args[0], depth + 1);
                        break :blk try self.readColumnValue(value, self.program.instructions[call.args[0]].type, if (call.function == .is_missing) .missing else .identity);
                    },
                    .array_append, .array_prepend, .array_cat => {
                        if (try self.fusedConcat(index, depth)) |value| break :blk value;
                        const left = try self.runDatum(call.args[0], depth + 1);
                        const right = try self.runDatum(call.args[1], depth + 1);
                        if (call.function == .array_cat) {
                            if (left.sql_null) break :blk right;
                            if (right.sql_null) break :blk left;
                            if (left.array.?.cardinality() == 0) break :blk right;
                            if (right.array.?.cardinality() == 0) break :blk left;
                        }
                        var work = self.workBudget();
                        const limits: arrays.Limits = .{ .bytes = self.limits.output_bytes -| self.outputBytes().* };
                        const prepend = call.function == .array_prepend;
                        const input = if (prepend) right else left;
                        const empty: arrays.Value = .{ .element_type = instruction.type.element_type.?, .dimensions = &.{}, .elements = &.{} };
                        const output = if (call.function == .array_cat) try left.array.?.concatenate(self.alloc, right.array.?.*, limits, &work) else try (input.array orelse &empty).append(self.alloc, if (prepend) left else right, prepend, limits, &work);
                        try self.charge(try output.admissionBytes());
                        const owned = try self.alloc.create(arrays.Value);
                        owned.* = output;
                        break :blk Datum.typedArray(owned);
                    },
                    .array_position, .array_positions, .array_remove, .array_replace => {
                        // These functions are deliberately non-strict in the
                        // searched value/replacement: NULL is a matchable cell.
                        const input = try self.runDatum(call.args[0], depth + 1);
                        const needle = try self.runDatum(call.args[1], depth + 1);
                        const third = if (call.args.len == 3) try self.runDatum(call.args[2], depth + 1) else Datum{};
                        if (input.sql_null) break :blk .{};
                        const array = input.array orelse return error.SqlTypeMismatch;
                        var work = self.workBudget();
                        if (call.function == .array_position) {
                            if (array.dimensions.len > 1) return error.UnsupportedSqlShape;
                            if (array.cardinality() == 0) break :blk .{};
                            if (call.args.len == 3 and third.sql_null) return error.SqlNullValueNotAllowed;
                            const start = if (call.args.len == 3) std.math.cast(i32, third.value.integer) orelse return error.SqlNumericOutOfRange else null;
                            const answer = if (call.args.len == 2 and self.program.constant_memberships.contains(call.args[0])) try self.program.constant_memberships.get(call.args[0]).?.firstPosition(needle, &work) else try array.position(needle, start, &work);
                            break :blk if (answer) |value| Datum.json(.{ .integer = value }) else .{};
                        }
                        const limits: arrays.Limits = .{ .bytes = self.limits.output_bytes -| self.outputBytes().* };
                        const output = if (call.function == .array_positions) try array.positions(self.alloc, needle, limits, &work) else try array.transform(self.alloc, needle, if (call.function == .array_remove) null else third, limits, &work);
                        try self.charge(try output.admissionBytes());
                        const owned = try self.alloc.create(arrays.Value);
                        owned.* = output;
                        break :blk Datum.typedArray(owned);
                    },
                    .@"$like_escape" => {
                        const input = try self.runDatum(call.args[0], depth + 1);
                        const pattern = try self.runDatum(call.args[1], depth + 1);
                        const escape = try self.runDatum(call.args[2], depth + 1);
                        const insensitive = try self.runDatum(call.args[3], depth + 1);
                        if (input.sql_null or pattern.sql_null or escape.sql_null or insensitive.sql_null) break :blk .{};
                        if (escape.value != .string or insensitive.value != .bool) return error.SqlTypeMismatch;
                        var points = (std.unicode.Utf8View.init(escape.value.string) catch return error.SqlInvalidEscapeString).iterator();
                        _ = points.nextCodepoint();
                        if (points.nextCodepoint() != null) return error.SqlInvalidEscapeString;
                        break :blk Datum.json(.{ .bool = try self.likeWithEscape(input.value, pattern.value, insensitive.value.bool, escape.value.string) });
                    },
                    .string_to_array => {
                        if (self.program.constant_arrays.get(index)) |prepared| break :blk Datum.typedArray(prepared);
                        const input = try self.runDatum(call.args[0], depth + 1);
                        const delimiter = try self.runDatum(call.args[1], depth + 1);
                        const null_text = if (call.args.len == 3) try self.runDatum(call.args[2], depth + 1) else Datum{};
                        if (input.sql_null) break :blk .{};
                        if (input.value != .string or (!delimiter.sql_null and delimiter.value != .string) or (!null_text.sql_null and null_text.value != .string)) return error.SqlTypeMismatch;
                        var work = self.workBudget();
                        const output = try @import("text_array.zig").split(self.alloc, input.value.string, if (delimiter.sql_null) null else delimiter.value.string, if (null_text.sql_null) null else null_text.value.string, self.limits.output_bytes -| self.outputBytes().*, &work);
                        try self.charge(output.bytes);
                        break :blk Datum.typedArray(output.value);
                    },
                    .array_to_string => {
                        const input = try self.runDatum(call.args[0], depth + 1);
                        const delimiter = try self.runDatum(call.args[1], depth + 1);
                        const null_text = if (call.args.len == 3) try self.runDatum(call.args[2], depth + 1) else Datum{};
                        if (input.sql_null or delimiter.sql_null) break :blk .{};
                        if (delimiter.value != .string or (!null_text.sql_null and null_text.value != .string)) return error.SqlTypeMismatch;
                        var work = self.workBudget();
                        const text = try @import("text_array.zig").join(self.alloc, input.array orelse return error.SqlTypeMismatch, delimiter.value.string, if (null_text.sql_null) null else null_text.value.string, self.limits.output_bytes -| self.outputBytes().*, &work);
                        try self.charge(text.len);
                        break :blk Datum.json(.{ .string = text });
                    },
                    .@"$contains", .@"$overlaps", .jsonb_exists, .jsonb_exists_any, .jsonb_exists_all => {
                        const left = try self.runDatum(call.args[0], depth + 1);
                        const right = try self.runDatum(call.args[1], depth + 1);
                        if (left.sql_null or right.sql_null) break :blk .{};
                        var work = self.workBudget();
                        const accepted = if (call.function == .jsonb_exists) exists: {
                            if (left.array != null or right.value != .string) return error.SqlTypeMismatch;
                            break :exists try @import("json_containment.zig").exists(left.value, right.value.string, &work);
                        } else if (call.function == .jsonb_exists_any or call.function == .jsonb_exists_all) exists: {
                            if (left.array != null) return error.SqlTypeMismatch;
                            break :exists try @import("json_containment.zig").existsKeys(left.value, (right.array orelse return error.SqlTypeMismatch).*, call.function == .jsonb_exists_all, &work);
                        } else if (left.array) |array| contains: {
                            const other = right.array orelse return error.SqlTypeMismatch;
                            if (self.program.constant_memberships.get(call.args[0])) |prepared| break :contains if (call.function == .@"$overlaps") try prepared.overlaps(other.*, &work) else try prepared.contains(other.*, &work);
                            if (call.function == .@"$overlaps") if (self.program.constant_memberships.get(call.args[1])) |prepared| break :contains try prepared.overlaps(array.*, &work);
                            // Temporary index bytes are bounded by remaining output
                            // headroom and released before returning the boolean;
                            // they are not retained result bytes to charge again.
                            break :contains try arrays.dynamicMembership(self.alloc, array.*, other.*, call.function == .@"$overlaps", .{ .bytes = self.limits.output_bytes -| self.outputBytes().* }, &work);
                        } else try @import("json_containment.zig").contains(left.value, right.value, &work, 0);
                        break :blk Datum.json(.{ .bool = accepted });
                    },
                    .@"$array" => {
                        const kind = instruction.type.element_type orelse return error.InvalidSqlProgram;
                        if (self.program.constant_arrays.get(index)) |prepared| {
                            try self.charge(try prepared.retainedBytes());
                            break :blk Datum.typedArray(prepared);
                        }
                        for (call.args) |arg| if (self.program.instructions[arg].type.kind == .array) {
                            break :blk try self.nestedArray(call.args, kind, depth + 1);
                        };
                        const results = @import("array/compact.zig").ResultBuilder;
                        const count = call.args.len;
                        const dimensions: [1]arrays.Dimension = .{.{ .length = std.math.cast(u32, count) orelse return error.SqlProgramLimitExceeded }};
                        const axes = dimensions[0..@intFromBool(count != 0)];
                        try self.charge(try results.allocationBytes(kind, count, axes.len));
                        const limits: arrays.Limits = .{ .bytes = @min((arrays.Limits{}).bytes, self.limits.output_bytes) };
                        var output = try results.init(self.alloc, kind, axes, count, limits);
                        var work = self.workBudget();
                        for (call.args) |arg| {
                            const child = try self.runDatum(arg, depth + 1);
                            if (child.array != null) return error.SqlTypeMismatch;
                            try output.append(if (child.sql_null) .{} else try self.castDatumBuiltin(child, self.program.instructions[arg].type.element_type, kind), &work);
                        }
                        const value = try self.alloc.create(arrays.Value);
                        value.* = try output.finish(self.alloc, limits, &work);
                        break :blk Datum.typedArray(value);
                    },
                    .@"$array_quantified" => {
                        const probe = try self.runDatum(call.args[0], depth + 1);
                        const input = try self.runDatum(call.args[1], depth + 1);
                        const op = try self.run(call.args[2], depth + 1);
                        const every = try self.run(call.args[3], depth + 1);
                        if (input.sql_null) break :blk .{};
                        const array = input.array orelse return error.SqlTypeMismatch;
                        if (probe.array != null or op != .integer or every != .bool) return error.SqlTypeMismatch;
                        const compare_op = std.enums.fromInt(arrays.Comparison, op.integer) orelse return error.InvalidSqlProgram;
                        const mixed_number = probe.value == .float and ast.scalarTypeOf(array.element_type) == .integer;
                        const exact_number = probe.numeric != null or array.element_type == .numeric;
                        const element: arrays.Element = if (exact_number) probe else if (probe.sql_null) .{} else if (mixed_number or builtin_cast.floating(array.element_type))
                            try self.castDatumBuiltin(probe, self.program.instructions[call.args[0]].type.element_type, .float64)
                        else if (array.element_type == .jsonb and self.program.instructions[call.args[0]].type.kind == .json)
                            // JSONB operands already contain logical JSON. In
                            // particular, a string is not serialized JSON text.
                            probe
                        else
                            arrays.Element.json(try self.convert(probe.value, ast.scalarTypeOf(array.element_type)));
                        const accepted = if (exact_number) try self.numericQuantified(probe, array.*, compare_op, every.bool) else ordinary: {
                            var work = self.workBudget();
                            if (!mixed_number and ((compare_op == .eq and !every.bool) or (compare_op == .ne and every.bool))) {
                                const found = try self.quantifiedEqualAny(call.args[1], array, element, &work);
                                break :ordinary if (found) |yes| (if (every.bool) !yes else yes) else null;
                            }
                            break :ordinary if (mixed_number) try mixedNumberQuantified(array.*, element, compare_op, every.bool, &work) else try array.quantified(element, compare_op, if (every.bool) .all else .any, &work);
                        };
                        break :blk if (accepted) |value| Datum.json(.{ .bool = value }) else .{};
                    },
                    .quote_ident, .col_description, .has_schema_privilege, .pg_get_serial_sequence => {
                        const first = try self.runDatum(call.args[0], depth + 1);
                        if (first.sql_null) break :blk .{};
                        if (call.function == .quote_ident) break :blk Datum.json(.{ .string = try setting_catalog.quotePgIdentifier(self.alloc, first.value.string) });
                        const second = try self.runDatum(call.args[1], depth + 1);
                        if (second.sql_null) break :blk .{};
                        const view = self.program.settings orelse return error.SettingCatalogUnavailable;
                        if (call.function == .has_schema_privilege) {
                            if (!std.ascii.eqlIgnoreCase(second.value.string, "USAGE")) return error.SqlInvalidParameterValue;
                            break :blk Datum.json(.{ .bool = view.namespace_usage.contains(first.value.string) });
                        }
                        const value = if (call.function == .col_description) value: {
                            const oid = std.math.cast(u32, first.value.integer) orelse break :blk .{};
                            const ordinal = std.math.cast(u16, second.value.integer) orelse break :blk .{};
                            break :value view.column_comments.get((@as(u64, oid) << 32) | ordinal);
                        } else try view.serialSequence(self.alloc, first.value.string, second.value.string);
                        break :blk if (value) |str| Datum.json(.{ .string = try self.alloc.dupe(u8, str) }) else .{};
                    },
                    .pg_get_expr => {
                        const expression_value = try self.runDatum(call.args[0], depth + 1);
                        const relation = try self.runDatum(call.args[1], depth + 1);
                        break :blk if (relation.sql_null) .{} else expression_value;
                    },
                    .pg_current_xact_id => {
                        const view = self.program.settings orelse return error.NoActiveSqlTransaction;
                        const xid = view.transaction_xid orelse return error.NoActiveSqlTransaction;
                        var buffer: [20]u8 = undefined;
                        const text = std.fmt.bufPrint(&buffer, "{d}", .{xid}) catch unreachable;
                        var work = self.workBudget();
                        break :blk try numericTextLeaky(self.alloc, text, &work);
                    },
                    .pg_current_wal_lsn => {
                        const view = self.program.settings orelse return error.SqlSnapshotLsnUnavailable;
                        const lsn = view.snapshot_lsn orelse return error.SqlSnapshotLsnUnavailable;
                        break :blk Datum.json(.{ .string = try std.fmt.allocPrint(self.alloc, "{X}/{X}", .{ lsn >> 32, lsn & 0xffffffff }) });
                    },
                    .current_schemas => {
                        const implicit = try self.runDatum(call.args[0], depth + 1);
                        if (implicit.sql_null) break :blk .{};
                        if (implicit.value != .bool) return error.SqlTypeMismatch;
                        const view = self.program.settings orelse return error.SettingCatalogUnavailable;
                        const names = view.schema_search_path orelse return error.SettingCatalogUnavailable;
                        const add_catalog = implicit.value.bool and for (names) |name| {
                            if (std.mem.eql(u8, name, "pg_catalog")) break false;
                        } else true;
                        const offset: usize = @intFromBool(add_catalog);
                        const elements = try self.alloc.alloc(arrays.Element, names.len + offset);
                        if (add_catalog) elements[0] = Datum.json(.{ .string = "pg_catalog" });
                        for (names, elements[offset..]) |name, *element| element.* = Datum.json(.{ .string = try self.alloc.dupe(u8, name) });
                        const shape = try self.alloc.alloc(arrays.Dimension, @intFromBool(elements.len != 0));
                        if (shape.len != 0) shape[0] = .{ .length = @intCast(elements.len) };
                        const result_array = try self.alloc.create(arrays.Value);
                        var work = self.workBudget();
                        result_array.* = try arrays.Value.initWithBudget(.text, shape, elements, .{ .bytes = self.limits.output_bytes }, &work);
                        break :blk Datum.typedArray(result_array);
                    },
                    .@"$series_step" => {
                        const start = try self.runDatum(call.args[0], depth + 1);
                        const stop = try self.runDatum(call.args[1], depth + 1);
                        const step = try self.runDatum(call.args[2], depth + 1);
                        if (start.sql_null or stop.sql_null or step.sql_null) break :blk .{};
                        if (step.value != .integer) return error.SqlTypeMismatch;
                        if (step.value.integer == 0) return error.SqlZeroSeriesStep;
                        break :blk step;
                    },
                    .@"$array_subscript" => {
                        const input = try self.runDatum(call.args[0], depth + 1);
                        var indices: [6]i32 = undefined;
                        var null_input = input.sql_null;
                        // Every index expression is evaluated even for a NULL
                        // source; PostgreSQL still raises demanded index errors.
                        for (call.args[1..], 0..) |argument, subscript_ordinal| {
                            const value = try self.runDatum(argument, depth + 1);
                            if (value.sql_null) {
                                null_input = true;
                                continue;
                            }
                            if (value.value != .integer) return error.SqlTypeMismatch;
                            indices[subscript_ordinal] = std.math.cast(i32, value.value.integer) orelse return error.SqlNumericOutOfRange;
                        }
                        if (null_input) break :blk .{};
                        const array = input.array orelse return error.SqlTypeMismatch;
                        break :blk array.at(indices[0 .. call.args.len - 1]) orelse .{};
                    },
                    .cardinality, .array_ndims, .array_length, .array_lower, .array_upper => {
                        const input = try self.runDatum(call.args[0], depth + 1);
                        if (call.function == .cardinality or call.function == .array_ndims) {
                            if (input.sql_null) break :blk .{};
                            const array = input.array orelse return error.SqlTypeMismatch;
                            if (call.function == .cardinality) break :blk Datum.json(.{ .integer = @intCast(array.cardinality()) });
                            break :blk if (array.dimensions.len == 0) .{} else Datum.json(.{ .integer = @intCast(array.dimensions.len) });
                        }
                        // Strict functions evaluate every argument, even when
                        // an earlier argument is NULL (unlike CASE/coalesce).
                        const axis = try self.runDatum(call.args[1], depth + 1);
                        if (input.sql_null or axis.sql_null) break :blk .{};
                        const array = input.array orelse return error.SqlTypeMismatch;
                        if (axis.array != null or axis.value != .integer) return error.SqlTypeMismatch;
                        const dimension = std.math.cast(i32, axis.value.integer) orelse return error.SqlNumericOutOfRange;
                        const answer: ?i64 = switch (call.function) {
                            .array_lower => if (array.lower(dimension)) |value| @as(i64, value) else null,
                            .array_upper => if (array.upper(dimension)) |value| @as(i64, value) else null,
                            .array_length => if (dimension > 0 and dimension <= array.dimensions.len) array.dimensions[@intCast(dimension - 1)].length else null,
                            else => unreachable,
                        };
                        break :blk if (answer) |value| Datum.json(.{ .integer = value }) else .{};
                    },
                    .@"$document_patch" => {
                        const target = try self.runDatum(call.args[0], depth + 1);
                        const patch = try self.runDatum(call.args[1], depth + 1);
                        if (target.sql_null or patch.sql_null) break :blk .{};
                        if (target.array != null or patch.array != null) return error.SqlTypeMismatch;
                        var work = self.workBudget();
                        const changed = try @import("json_document_patch.zig").apply(self.alloc, target.value, patch.value, self.limits.output_bytes -| self.bytes, &work);
                        try self.charge(changed.allocated_bytes);
                        break :blk Datum.json(changed.value);
                    },
                    .jsonb_set => {
                        // Strict SQL functions evaluate all arguments before
                        // NULL propagation, unlike CASE and COALESCE.
                        const target = try self.runDatum(call.args[0], depth + 1);
                        const path = try self.runDatum(call.args[1], depth + 1);
                        const replacement = try self.runDatum(call.args[2], depth + 1);
                        const create = if (call.args.len == 4) try self.runDatum(call.args[3], depth + 1) else Datum.json(.{ .bool = true });
                        if (target.sql_null or path.sql_null or replacement.sql_null or create.sql_null) break :blk .{};
                        if (target.array != null or replacement.array != null or create.array != null or create.value != .bool) return error.SqlTypeMismatch;
                        var work = self.workBudget();
                        const changed = try @import("json_path_update.zig").set(self.alloc, target.value, path.array orelse return error.SqlTypeMismatch, replacement.value, create.value.bool, self.limits.output_bytes -| self.outputBytes().*, &work);
                        try self.charge(changed.allocated_bytes);
                        break :blk Datum.json(changed.value);
                    },
                    .cosine_similarity, .term_coverage => {
                        const search = @import("exact_search.zig");
                        const left = try self.runDatum(call.args[0], depth + 1);
                        const right = try self.runDatum(call.args[1], depth + 1);
                        if (left.sql_null or right.sql_null) break :blk .{};
                        if (call.function == .cosine_similarity) {
                            if (left.value != .array or right.value != .array or left.array != null or right.array != null) return error.SqlTypeMismatch;
                            try self.textWork(left.value.array.items.len +| right.value.array.items.len);
                            break :blk Datum.json(.{ .float = try search.cosine(left.value, right.value) });
                        }
                        if (left.value != .string or right.value != .string) return error.SqlTypeMismatch;
                        try self.textWork((left.value.string.len +| right.value.string.len) *| 32);
                        break :blk Datum.json(.{ .float = try search.coverage(left.value.string, right.value.string) });
                    },
                    .jsonb_array_length => {
                        const datum = try self.runDatum(call.args[0], depth + 1);
                        if (datum.sql_null) break :blk .{};
                        // JSON null is a scalar error, not SQL NULL. The
                        // immutable parsed array already owns its cardinality;
                        // neither contents nor nested arrays need scanning.
                        if (datum.array != null or datum.value != .array) return error.InvalidSqlParameters;
                        const count = std.math.cast(i32, datum.value.array.items.len) orelse return error.SqlNumericOutOfRange;
                        break :blk Datum.json(.{ .integer = count });
                    },
                    .jsonb_typeof => {
                        const datum = try self.runDatum(call.args[0], depth + 1);
                        if (datum.sql_null) break :blk .{};
                        break :blk Datum.json(.{ .string = switch (datum.value) {
                            .null => "null",
                            .bool => "boolean",
                            .integer, .float, .number_string => "number",
                            .string => "string",
                            .array => "array",
                            .object => "object",
                        } });
                    },
                    .concat_ws => {
                        const separator = try self.runDatum(call.args[0], depth + 1);
                        if (separator.sql_null) break :blk .{};
                        if (separator.value != .string) return error.SqlTypeMismatch;
                        var output: std.ArrayList(u8) = .empty;
                        errdefer output.deinit(self.alloc);
                        var emitted = false;
                        for (call.args[1..]) |arg| {
                            const datum = try self.runDatum(arg, depth + 1);
                            if (datum.sql_null) continue;
                            const string = try self.sqlText(datum, self.program.instructions[arg].type);
                            if (emitted) {
                                try self.charge(separator.value.string.len);
                                try output.appendSlice(self.alloc, separator.value.string);
                            }
                            try self.charge(string.len);
                            try output.appendSlice(self.alloc, string);
                            emitted = true;
                        }
                        break :blk Datum.json(.{ .string = try output.toOwnedSlice(self.alloc) });
                    },
                    .to_jsonb => {
                        // JSON scalar null is a value, unlike a SQL NULL cell.
                        const input = try self.runDatum(call.args[0], depth + 1);
                        break :blk if (input.sql_null) input else Datum.json(try self.sqlJson(input, self.program.instructions[call.args[0]].type));
                    },
                    .jsonb_build_object => {
                        var object: std.json.ObjectMap = .empty;
                        errdefer object.deinit(self.alloc);
                        var i: usize = 0;
                        while (i < call.args.len) : (i += 2) {
                            const key = try self.runDatum(call.args[i], depth + 1);
                            if (key.sql_null) return error.InvalidSqlParameters;
                            const key_type = self.program.instructions[call.args[i]].type;
                            // PostgreSQL rejects the JSON input domain even
                            // when its payload is a scalar string or number.
                            if (key_type.kind == .json or key.array != null) return error.InvalidSqlParameters;
                            if (key.numeric == null and (key.value == .null or key.value == .object or key.value == .array)) return error.InvalidSqlParameters;
                            const name = try self.sqlText(key, key_type);
                            try self.charge(name.len + @sizeOf(Json) + @sizeOf([]const u8));
                            const value = try self.runDatum(call.args[i + 1], depth + 1);
                            try object.put(self.alloc, name, try self.sqlJson(value, self.program.instructions[call.args[i + 1]].type));
                        }
                        break :blk Datum.json(.{ .object = object });
                    },
                    .@"$record_validate", .@"$record_field" => {
                        const input = try self.runDatum(call.args[0], depth + 1);
                        if (!input.sql_null and (input.array != null or input.numeric != null or input.value != .object)) return error.InvalidSqlParameters;
                        if (call.function == .@"$record_validate") break :blk Datum.json(.{ .bool = true });
                        if (input.sql_null) break :blk .{};
                        const name = try self.runDatum(call.args[1], depth + 1);
                        if (name.sql_null or name.value != .string) return error.InvalidSqlProgram;
                        const value = input.value.object.get(name.value.string) orelse break :blk .{};
                        const target = self.program.instructions[call.args[2]].type;
                        break :blk try self.recordField(value, target);
                    },
                    .jsonb_extract_path_text, .jsonb_extract_path, .@"$json_path", .@"$json_path_text" => {
                        var value = try self.runDatum(call.args[0], depth + 1);
                        var path_work = self.workBudget();
                        if (call.function == .@"$json_path" or call.function == .@"$json_path_text") {
                            const input = try self.runDatum(call.args[1], depth + 1);
                            if (input.sql_null) break :blk .{};
                            const path = input.array orelse return error.InvalidSqlProgram;
                            if (path.element_type != .text) return error.InvalidSqlProgram;
                            for (0..path.cardinality()) |ordinal| {
                                try path_work.consume(1);
                                const key = path.flatCell(ordinal);
                                if (key.sql_null) {
                                    value = .{};
                                    continue;
                                }
                                if (key.value != .string) return error.InvalidSqlProgram;
                                if (value.sql_null) continue;
                                value.value = try @import("json_path.zig").extract(value.value, key.value.string, &path_work) orelse {
                                    value = .{};
                                    continue;
                                };
                            }
                        } else for (call.args[1..]) |arg| {
                            // Strict calls evaluate every argument, even after
                            // SQL NULL or a missing intermediate component.
                            const key = try self.runDatum(arg, depth + 1);
                            if (key.sql_null) {
                                value = .{};
                                continue;
                            }
                            if (key.array != null or key.value != .string) return error.SqlTypeMismatch;
                            if (value.sql_null) continue;
                            value.value = try @import("json_path.zig").extract(value.value, key.value.string, &path_work) orelse {
                                value = .{};
                                continue;
                            };
                        }
                        if (value.sql_null) break :blk .{};
                        // JSON null is retained by JSONB extraction but maps
                        // to SQL NULL for its text-returning counterpart.
                        if (call.function == .jsonb_extract_path or call.function == .@"$json_path") break :blk value;
                        if (value.value == .null) break :blk .{};
                        if (value.value == .string) break :blk value;
                        var work = self.workBudget();
                        const text = try @import("jsonb_text.zig").format(self.alloc, value.value, self.limits.output_bytes -| self.outputBytes().*, &work);
                        errdefer self.alloc.free(text);
                        try self.charge(text.len);
                        break :blk Datum.json(.{ .string = text });
                    },
                    .@"$single" => {
                        const count = try self.runDatum(call.args[1], depth + 1);
                        if (!count.sql_null and (count.value != .integer or count.value.integer > 1)) return error.SqlCardinalityViolation;
                        break :blk try self.runDatum(call.args[0], depth + 1);
                    },
                    .coalesce => {
                        for (call.args) |arg| {
                            const datum = try self.runDatum(arg, depth + 1);
                            if (!datum.sql_null) break :blk datum;
                        }
                        break :blk .{};
                    },
                    .nullif => {
                        var left = try self.runDatum(call.args[0], depth + 1);
                        if (instruction.type.kind == .number) {
                            const target = instruction.type.element_type orelse .float64;
                            if ((target == .numeric and left.numeric == null) or
                                (builtin_cast.floating(target) and (left.numeric != null or left.value == .integer)))
                                left = try self.castDatumBuiltin(left, self.program.instructions[call.args[0]].type.element_type, target);
                        }
                        var right = try self.runDatum(call.args[1], depth + 1);
                        // Mixed NUMERIC/floating equality uses float8, while
                        // an already floating first operand keeps its width.
                        if (!right.sql_null and instruction.type.kind == .number) {
                            const target = instruction.type.element_type orelse .float64;
                            if (target == .numeric and right.numeric == null)
                                right = try self.castDatumBuiltin(right, self.program.instructions[call.args[1]].type.element_type, .numeric)
                            else if (builtin_cast.floating(target) and (right.numeric != null or right.value == .integer))
                                right = try self.castDatumBuiltin(right, self.program.instructions[call.args[1]].type.element_type, .float64);
                        }
                        if (left.sql_null) break :blk .{};
                        if (right.sql_null) break :blk left;
                        const order = if (left.value == .float and right.value == .float) floating: {
                            var work = self.workBudget();
                            break :floating try arrays.compareElement(.float64, left, right, &work);
                        } else try self.compareValues(left, right);
                        break :blk if (order == .eq) .{} else left;
                    },
                    .greatest, .least => {
                        var best: Datum = .{};
                        for (call.args) |arg| {
                            const datum = try self.runDatum(arg, depth + 1);
                            if (datum.sql_null) continue;
                            if (best.sql_null) {
                                best = datum;
                                continue;
                            }
                            const order = if (datum.value == .float and best.value == .float) floating: {
                                var work = self.workBudget();
                                break :floating try arrays.compareElement(.float64, datum, best, &work);
                            } else try self.compareValues(datum, best);
                            if (order == (if (call.function == .greatest) std.math.Order.gt else .lt)) best = datum;
                        }
                        break :blk best;
                    },
                    .concat => {
                        var output: std.ArrayList(u8) = .empty;
                        errdefer output.deinit(self.alloc);
                        for (call.args) |arg| {
                            const datum = try self.runDatum(arg, depth + 1);
                            if (datum.sql_null) continue;
                            const string = try self.sqlText(datum, self.program.instructions[arg].type);
                            try self.charge(string.len);
                            try output.appendSlice(self.alloc, string);
                        }
                        break :blk Datum.json(.{ .string = try output.toOwnedSlice(self.alloc) });
                    },
                    .abs, .ceil, .floor, .round, .trunc, .sign, .mod, .sqrt => break :blk if (instruction.type.element_type == .numeric) try self.numericFunction(call.function, call.args, depth + 1) else Datum.fromJson(try self.invokeFunction(call.function, call.args, self.program.translations.get(index), depth + 1)),
                    else => break :blk Datum.fromJson(try self.invokeFunction(call.function, call.args, self.program.translations.get(index), depth + 1)),
                }
            },
            else => Datum.fromJson(try self.runLegacy(index, depth)),
        };
        if (!result.sql_null and instruction.type.kind == .number and instruction.type.element_type == .numeric) result = try self.castDatumBuiltin(result, null, .numeric) else if (!result.sql_null and instruction.type.kind == .number and result.value == .integer) result.value = try finite(@floatFromInt(result.value.integer));
        if (!result.sql_null and result.value == .integer) if (instruction.type.element_type) |kind| if (builtin_cast.integral(kind)) {
            _ = try builtin_cast.checkedInteger(result.value.integer, kind);
        };
        if (!result.sql_null and result.value == .float and instruction.type.element_type == .float32) result.value = .{ .float = try builtin_cast.floatValue(f32, result.value) };
        if (instruction.type.kind == .void and !result.sql_null and !result.isVoid()) {
            if (result.value != .string or result.value.string.len != 0 or result.extension_kind != .none or result.numeric != null or result.array != null) return error.SqlTypeMismatch;
            result = Datum.voidValue();
        }
        if (result.isVoid() and instruction.type.kind != .void) return error.SqlTypeMismatch;
        try result.validateTemporal();
        if (instruction.type.enum_view != null) {
            result = try @import("describe.zig").coerceDatumTyped(self.alloc, result, instruction.type);
        } else if (result.enumeration() != null) return error.SqlTypeMismatch;
        if (result.bytes()) |bytes| {
            try result.validateTemporal();
            if (instruction.type.kind != .bytea) return error.SqlTypeMismatch;
            if (bytes.len > self.limits.output_bytes) return self.workOwner().limit();
        } else if (instruction.type.kind == .bytea and !result.sql_null) return error.SqlTypeMismatch;
        // Client parameter metadata is a requested coercion, not trusted
        // already-domain provenance. Qualify it only after fresh validation.
        if (instruction.operation == .parameter) if (instruction.type.domainView()) |view|
            try self.validateDomainDatum(view, result, null);
        if (volatile_slot) |slot| slot.* = result;
        return result;
    }

    fn loadColumn(self: *Evaluator, ordinal: u32) !Datum {
        if (self.limits.column_loader) |loader| return loader.read(loader.context, self.alloc, ordinal, .value);
        if (ordinal >= self.cells.len) return error.InvalidSqlBackendResponse;
        return self.cells[ordinal];
    }

    fn runLegacy(self: *Evaluator, index: u32, depth: usize) anyerror!Json {
        const instruction = &self.program.instructions[index];
        return switch (instruction.operation) {
            .literal => |value| value,
            .column => |ordinal| (try (try self.loadColumn(ordinal)).demand()).value,
            .parameter => |slot| if (slot < self.parameters.len) try self.convert(self.parameters[slot], instruction.type.kind.?) else error.InvalidSqlParameters,
            .cast => |cast| try self.convert(try self.run(cast.operand, depth + 1), cast.type),
            .unary => |unary| blk: {
                const value = try self.run(unary.operand, depth + 1);
                if (unary.op == .is_null or unary.op == .is_not_null or unary.op == .is_unknown or unary.op == .is_not_unknown) break :blk .{ .bool = (value == .null) == (unary.op == .is_null or unary.op == .is_unknown) };
                if (unary.op == .is_true or unary.op == .is_not_true or unary.op == .is_false or unary.op == .is_not_false) {
                    const target = unary.op == .is_true or unary.op == .is_not_true;
                    const matches = value == .bool and value.bool == target;
                    break :blk .{ .bool = matches != (unary.op == .is_not_true or unary.op == .is_not_false) };
                }
                if (value == .null) break :blk .null;
                break :blk switch (unary.op) {
                    .not => if (value == .bool) .{ .bool = !value.bool } else error.SqlTypeMismatch,
                    .positive => if (value == .integer or value == .float) value else error.SqlTypeMismatch,
                    .negative => switch (value) {
                        .integer => |v| .{ .integer = std.math.negate(v) catch return error.SqlNumericOutOfRange },
                        .float => |v| .{ .float = -v },
                        else => error.SqlTypeMismatch,
                    },
                    else => unreachable,
                };
            },
            .binary => |binary| blk: {
                const left = try self.run(binary.left, depth + 1);
                if (binary.op == .@"and" and left == .bool and !left.bool) break :blk left;
                if (binary.op == .@"or" and left == .bool and left.bool) break :blk left;
                const right = try self.run(binary.right, depth + 1);
                if (binary.op == .@"and" or binary.op == .@"or") {
                    if ((left != .null and left != .bool) or (right != .null and right != .bool)) return error.SqlTypeMismatch;
                    const decisive = binary.op == .@"or";
                    if ((left == .bool and left.bool == decisive) or (right == .bool and right.bool == decisive)) break :blk .{ .bool = decisive };
                    break :blk if (left == .null or right == .null) .null else .{ .bool = !decisive };
                }
                if (binary.op == .is_distinct or binary.op == .is_not_distinct) {
                    const equal = if (left == .null or right == .null) left == .null and right == .null else (try self.compareJson(left, right)) == .eq;
                    break :blk .{ .bool = equal == (binary.op == .is_not_distinct) };
                }
                if (left == .null or right == .null) break :blk .null;
                break :blk switch (binary.op) {
                    .add, .subtract, .multiply, .divide, .modulo => try arithmetic(binary.op, left, right),
                    .concat => try self.concat(&.{ left, right }, false),
                    .like, .ilike => .{ .bool = try self.like(left, right, binary.op == .ilike) },
                    .eq, .neq, .lt, .lte, .gt, .gte => comparison(binary.op, try self.compareJson(left, right)),
                    else => unreachable,
                };
            },
            .call => |call| try self.invokeFunction(call.function, call.args, self.program.translations.get(index), depth + 1),
            .case_when => |case| blk: {
                for (case.branches) |branch| {
                    const condition = try self.run(branch.condition, depth + 1);
                    if (condition == .bool and condition.bool) break :blk try self.run(branch.value, depth + 1);
                    if (condition != .bool and condition != .null) return error.SqlTypeMismatch;
                }
                break :blk if (case.otherwise) |other| try self.run(other, depth + 1) else .null;
            },
            .in_list => unreachable,
        };
    }

    fn jsonText(self: *Evaluator, value: Json) ![]const u8 {
        _ = try self.validateJson(value, 0);
        // SQL casts/path text use PostgreSQL JSONB display, not compact API
        // JSON serialization. Reuse the exact-output, cooperatively budgeted
        // formatter rather than serializing/reparsing the typed DOM.
        var work = self.workBudget();
        const text = try @import("jsonb_text.zig").format(self.alloc, value, self.limits.output_bytes -| self.bytes, &work);
        errdefer self.alloc.free(text);
        try self.charge(text.len);
        return text;
    }

    fn validateJson(self: *Evaluator, value: Json, depth: usize) anyerror!usize {
        if (depth >= self.limits.depth) return self.workOwner().limit();
        try self.workOwner().charge(1);
        var size: usize = 8;
        switch (value) {
            .string => |string| {
                if (!std.unicode.utf8ValidateSlice(string)) return error.SqlTypeMismatch;
                size = string.len;
            },
            .number_string => |string| {
                size = string.len;
            },
            .array => |array| for (array.items) |item| {
                size +|= try self.validateJson(item, depth + 1);
            },
            .object => |object| for (object.keys(), object.values()) |key, item| {
                size +|= key.len +| try self.validateJson(item, depth + 1);
            },
            else => {},
        }
        if (size > self.limits.output_bytes) return self.workOwner().limit();
        return size;
    }

    fn convert(self: *Evaluator, value: Json, kind: ast.ColumnType) anyerror!Json {
        if (value == .null) return .null;
        return switch (kind) {
            .numrange, .daterange, .tsrange, .tstzrange => error.InvalidSqlProgram,
            .void => if (value == .string) .{ .string = "" } else error.SqlTypeMismatch,
            .array, .enumeration, .bytea => error.SqlTypeMismatch,
            .integer => switch (value) {
                .integer => value,
                .float => |v| blk: {
                    const rounded = @round(v);
                    if (!std.math.isFinite(rounded) or rounded < -9223372036854775808.0 or rounded >= 9223372036854775808.0) return error.SqlNumericOutOfRange;
                    break :blk .{ .integer = @intFromFloat(rounded) };
                },
                .string, .number_string => |v| .{ .integer = std.fmt.parseInt(i64, v, 10) catch return error.SqlTypeMismatch },
                .bool => |v| .{ .integer = @intFromBool(v) },
                else => error.SqlTypeMismatch,
            },
            .number => switch (value) {
                .integer => |v| finite(@floatFromInt(v)),
                .float => |v| finite(v),
                .string, .number_string => |v| finite(std.fmt.parseFloat(f64, v) catch return error.SqlTypeMismatch),
                else => error.SqlTypeMismatch,
            },
            .boolean => switch (value) {
                .bool => value,
                .integer => |v| .{ .bool = v != 0 },
                .string => |v| if (std.ascii.eqlIgnoreCase(v, "true") or std.ascii.eqlIgnoreCase(v, "t") or std.ascii.eqlIgnoreCase(v, "yes") or std.mem.eql(u8, v, "1")) .{ .bool = true } else if (std.ascii.eqlIgnoreCase(v, "false") or std.ascii.eqlIgnoreCase(v, "f") or std.ascii.eqlIgnoreCase(v, "no") or std.mem.eql(u8, v, "0")) .{ .bool = false } else error.SqlTypeMismatch,
                else => error.SqlTypeMismatch,
            },
            .string => .{ .string = try self.formatText(value) },
            .uuid => if (value == .string) blk: {
                // Canonical inputs borrow their existing lifetime, as TEXT
                // identity conversion does. Still validate generic backend
                // rows rather than trusting their declared UUID type.
                const uuid = @import("../common/uuid.zig");
                if (uuid.isCanonical(value.string)) break :blk value;
                const canonical = uuid.format(uuid.parse(value.string) catch return error.SqlInvalidTextRepresentation);
                try self.charge(canonical.len);
                break :blk .{ .string = try self.alloc.dupe(u8, &canonical) };
            } else error.SqlTypeMismatch,
            .datetime => blk: {
                if (value != .string) return error.SqlTypeMismatch;
                const ns = datetime.parseDateTimeToSignedNs(value.string) orelse return error.InvalidSqlDateTime;
                try self.charge(30);
                break :blk .{ .string = try datetime.formatDateTimeSignedNsAlloc(self.alloc, ns) };
            },
            .json => if (value == .string) blk: {
                try self.charge(value.string.len);
                var work = self.workBudget();
                const parsed = try json_order.parseTextLeaky(self.alloc, value.string, &work);
                try json_order.validateTextDomain(parsed, &work, 0);
                break :blk parsed;
            } else value,
        };
    }

    /// Evaluate children once, admit a rectangular layout, then flatten into
    /// a typed result or small cell vector. Payloads borrow the enclosing row/program
    /// region; no JSON reconstruction or repeated evaluation is involved.
    fn nestedArray(self: *Evaluator, args: []const u32, kind: arrays.ElementType, depth: usize) !Datum {
        var local: [16]Datum = undefined;
        const children = if (args.len <= local.len) local[0..args.len] else blk: {
            try self.charge(std.math.mul(usize, args.len, @sizeOf(Datum)) catch return error.SqlProgramLimitExceeded);
            break :blk try self.alloc.alloc(Datum, args.len);
        };
        var admitted: @import("../common/sql_array_layout.zig").StackShape = .{};
        var non_null: ?usize = 0;
        var text_bytes: ?usize = if (kind == .text) 0 else null;
        for (args, children) |arg, *child| {
            child.* = try self.runDatum(arg, depth);
            const shape: []const arrays.Dimension = if (child.sql_null) &.{} else (child.array orelse return error.SqlTypeMismatch).dimensions;
            var context = self.numericContext();
            try context.charge(1 + shape.len);
            try admitted.append(shape);
            if (!child.sql_null and text_bytes != null) {
                if (try child.array.?.knownTextBytes()) |bytes| {
                    text_bytes = std.math.add(usize, text_bytes.?, bytes) catch return error.SqlProgramLimitExceeded;
                } else text_bytes = null;
            }
            if (!child.sql_null and non_null != null) {
                const array = child.array.?;
                // These casts preserve NULLs; JSONB conversions can create them.
                const count_preserved = array.element_type == kind or (supportedFixedArrayKind(array.element_type) and supportedFixedArrayKind(kind));
                if (count_preserved) {
                    if (try array.knownNonNullCount()) |present| non_null.? += present else non_null = null;
                } else non_null = null;
            }
        }
        const stacked = try admitted.finish((arrays.Limits{}).elements);
        const count: usize = stacked.count;
        const rank: usize = stacked.rank;
        const results = @import("array/compact.zig").ResultBuilder;
        const shape = stacked.axes[0..rank];
        try self.charge(try results.allocationBytesPlanned(kind, count, rank, non_null, text_bytes));
        const limits: arrays.Limits = .{ .bytes = @min((arrays.Limits{}).bytes, self.limits.output_bytes) };
        var output = try results.initPlanned(self.alloc, kind, shape, count, non_null, text_bytes, limits);
        var work = self.workBudget();
        for (children) |child| if (child.array) |array| {
            if (array.element_type == kind and array.stored != null and array.stored.?.validation != null) {
                try self.workOwner().charge(array.cardinality());
                try output.appendValue(array.*, &work);
                continue;
            }
            if (try output.appendConverted(array.*, &work)) continue;
            for (0..array.cardinality()) |array_cell_0| {
                const element = array.flatCell(array_cell_0);
                try self.workOwner().charge(1);
                try output.append(if (element.sql_null) .{} else try self.castDatumBuiltin(element, array.element_type, kind), &work);
            }
        };
        const value = try self.alloc.create(arrays.Value);
        value.* = try output.finish(self.alloc, limits, &work);
        return Datum.typedArray(value);
    }

    fn recordLeaf(raw: *anyopaque, value: Json, target: arrays.ElementType) anyerror!Datum {
        const self: *Evaluator = @ptrCast(@alignCast(raw));
        try self.workOwner().charge(1);
        if (value == .null) return .{};
        if (target == .jsonb) return Datum.json(value);
        const text = if (value == .string) value.string else try self.jsonText(value);
        // Record conversion uses the destination type's text input function,
        // not SQL JSONB cast rules (which intentionally differ).
        return self.castDatumBuiltin(Datum.json(.{ .string = text }), .text, target);
    }
    fn recordCharge(raw: *anyopaque, bytes: usize) anyerror!void {
        const self: *Evaluator = @ptrCast(@alignCast(raw));
        try self.workOwner().charge(1);
        try self.charge(bytes);
    }
    fn recordField(self: *Evaluator, value: Json, target: Type) anyerror!Datum {
        if (value == .null) return .{};
        var converted: Datum = undefined;
        if (target.kind == .array) {
            const element = target.element_type orelse return error.InvalidSqlProgram;
            if (value == .string) {
                const decoded = try @import("array/text.zig").decodeLeaky(self.alloc, element, value.string, .{ .values = .{ .bytes = self.limits.output_bytes -| self.bytes, .work = self.remainingSteps() }, .context = self.workOwner() });
                try self.charge(decoded.allocated_bytes + @sizeOf(arrays.Value));
                const array = try self.alloc.create(arrays.Value);
                array.* = decoded.value;
                converted = Datum.typedArray(array);
            } else {
                var work = self.workBudget();
                converted = try @import("json_record_array.zig").decode(self.alloc, value, element, .{ .ptr = self, .convert = recordLeaf, .charge = recordCharge, .work = &work });
            }
        } else if (target.kind == .datetime) {
            const text = if (value == .string) value.string else try self.jsonText(value);
            converted = Datum.json(try self.convert(.{ .string = text }, .datetime));
        } else {
            converted = try recordLeaf(self, value, target.element_type orelse try arrayElementType(target.kind orelse return error.InvalidSqlProgram));
        }
        return if (target.numeric_modifier) |modifier| try self.constrainNumeric(converted, modifier) else converted;
    }

    const ConcatLeaf = union(enum) {
        array: *const arrays.Value,
        scalar: struct { value: Datum, kind: arrays.ElementType },

        fn cardinality(self: ConcatLeaf) usize {
            return switch (self) {
                .array => |value| value.cardinality(),
                .scalar => 1,
            };
        }
        fn arrayValue(self: ConcatLeaf) ?*const arrays.Value {
            return switch (self) {
                .array => |value| value,
                .scalar => null,
            };
        }
        fn knownNonNullCount(self: ConcatLeaf) !?usize {
            return switch (self) {
                .array => |value| value.knownNonNullCount(),
                .scalar => |cell| @as(?usize, @intFromBool(!cell.value.sql_null)),
            };
        }
        fn knownTextBytes(self: ConcatLeaf) !?usize {
            return switch (self) {
                .array => |value| value.knownTextBytes(),
                .scalar => |cell| if (cell.kind == .text) @as(?usize, if (cell.value.sql_null) 0 else cell.value.value.string.len) else null,
            };
        }
    };
    const ConcatPlan = struct {
        leaves: [64]ConcatLeaf = undefined,
        count: usize = 0,
    };
    const ConcatNode = struct { shape: arrays.ConcatLayout = .{}, sql_null: bool = true };

    // Follow only identity and total widening casts. A final primitive writer
    // composes these lossless conversions; fallible/modifier/constant-owner
    // boundaries still execute before later operands in the original tree.
    fn concatNode(self: *const Evaluator, index: u32, kind: arrays.ElementType) ?u32 {
        const instruction = &self.program.instructions[index];
        if (instruction.type.kind != .array or instruction.type.element_type == null) return null;
        const node_kind = instruction.type.element_type.?;
        if (node_kind != kind and !totalArrayWidening(node_kind, kind)) return null;
        if (self.program.concat_nodes.len != 0) return self.program.concat_nodes[index].node;
        if (self.program.constant_arrays.contains(index) or self.program.constant_inputs.contains(index)) return null;
        switch (instruction.operation) {
            .call => |call| if (call.function == .array_cat or call.function == .array_append or call.function == .array_prepend) return index,
            .cast => |cast| {
                const source = self.program.instructions[cast.operand].type;
                if (cast.type == .array and cast.element_type == node_kind and cast.numeric_modifier == null and source.kind == .array and source.element_type != null and (source.element_type.? == node_kind or totalArrayWidening(source.element_type.?, node_kind))) return cast.operand;
            },
            else => {},
        }
        return null;
    }
    const ConcatEligibility = struct { leaves: usize, widenings: usize = 0 };
    const ConcatMetadata = struct { node: ?u32 = null, height: u32 = 1, leaves: u8 = 1, widenings: u8 = 0 };
    fn concatLeaves(self: *Evaluator, index: u32, kind: arrays.ElementType, remaining: usize) ConcatEligibility {
        if (remaining == 0) return .{ .leaves = 65 };
        if (self.program.concat_nodes.len != 0) {
            // Parent widening can only cross the same total, transitive
            // primitive edges admitted for this instruction's own element kind.
            const entry = self.program.concat_nodes[index];
            return if (entry.height > remaining) .{ .leaves = 65 } else .{ .leaves = entry.leaves, .widenings = entry.widenings };
        }
        const node = self.concatNode(index, kind) orelse return .{ .leaves = 1 };
        if (node != index) {
            var child = self.concatLeaves(node, kind, remaining - 1);
            child.widenings += @intFromBool(self.program.instructions[index].type.element_type != self.program.instructions[node].type.element_type);
            return child;
        }
        const call = self.program.instructions[node].operation.call;
        if (call.function != .array_cat) {
            const child = self.concatLeaves(call.args[@intFromBool(call.function == .array_prepend)], kind, remaining - 1);
            return .{ .leaves = @min(65, child.leaves + 1), .widenings = child.widenings };
        }
        const left = self.concatLeaves(call.args[0], kind, remaining - 1);
        if (left.leaves > 64) return .{ .leaves = 65 };
        const right = self.concatLeaves(call.args[1], kind, remaining - 1);
        return .{ .leaves = @min(65, left.leaves + right.leaves), .widenings = left.widenings + right.widenings };
    }
    fn totalArrayWidening(source: arrays.ElementType, target: arrays.ElementType) bool {
        return switch (source) {
            .int16 => target == .int32 or target == .int64,
            .int32 => target == .int64,
            .float32 => target == .float64,
            else => false,
        };
    }

    fn planConcat(self: *Evaluator, index: u32, kind: arrays.ElementType, depth: usize, root: bool, plan: *ConcatPlan) anyerror!ConcatNode {
        if (depth >= self.limits.depth) return self.workOwner().limit();
        if (self.concatNode(index, kind)) |node| {
            if (!root) try self.workOwner().charge(1);
            if (node != index) {
                const first = plan.count;
                const child = try self.planConcat(node, kind, depth + 1, false, plan);
                if (!child.sql_null and self.program.instructions[index].type.element_type != self.program.instructions[node].type.element_type) {
                    _ = try arrays.validateShape(child.shape.axes[0..child.shape.rank], child.shape.count, .{});
                    // An identity subtree with a small/prepared input retains
                    // ordinary checked casting. Prepaying it and validating
                    // again at finalization would charge its emission twice.
                    var source = plan.leaves[plan.count - 1].arrayValue();
                    var nonempty: usize = 0;
                    var native = true;
                    var has_scalar = false;
                    for (plan.leaves[first..plan.count]) |leaf| if (leaf.cardinality() != 0) {
                        source = leaf.arrayValue();
                        nonempty += 1;
                        if (leaf.arrayValue()) |array| native = native and array.stored != null and array.stored.?.validation != null else has_scalar = true;
                    };
                    if ((!native and nonempty > 1) or (has_scalar and nonempty <= 1)) {
                        // Preserve the narrower staging boundary for unknown
                        // NULL counts. Dense wide staging could otherwise
                        // exceed an admission that the compacted child fits.
                        const materialized = try self.finishConcat(plan.leaves[first..plan.count], child.shape, self.program.instructions[node].type.element_type.?);
                        source = materialized.array.?;
                        plan.leaves[first] = .{ .array = source.? };
                        plan.count = first + 1;
                        nonempty = @intFromBool(source.?.cardinality() != 0);
                    }
                    if (nonempty <= 1 and source != null and source.?.element_type == self.program.instructions[node].type.element_type and (source.?.cardinality() < 32 or source.?.stored == null or source.?.stored.?.validation == null)) {
                        const converted = try self.castArray(Datum.typedArray(source.?), self.program.instructions[index].type.element_type.?);
                        plan.leaves[first] = .{ .array = converted.array.? };
                        plan.count = first + 1;
                    } else {
                        // Charge each original cast after its operand's shape
                        // has resolved, before any later sibling executes.
                        try self.workOwner().charge(child.shape.count * 2);
                    }
                }
                return child;
            }
            const call = self.program.instructions[node].operation.call;
            if (call.function != .array_cat) return self.planAppend(index, kind, depth, plan);
            const left = try self.planConcat(call.args[0], kind, depth + 1, false, plan);
            const right = try self.planConcat(call.args[1], kind, depth + 1, false, plan);
            // Preserve the original tree's error order, including mixed ranks.
            if (left.sql_null) return right;
            if (right.sql_null) return left;
            if (left.shape.count == 0) return right;
            if (right.shape.count == 0) return left;
            const shape = try arrays.ConcatLayout.combine(left.shape, right.shape);
            _ = try arrays.validateShape(shape.axes[0..shape.rank], shape.count, .{});
            return .{ .sql_null = false, .shape = shape };
        }
        const value = try self.runDatum(index, depth);
        if (value.sql_null) return .{};
        const array = value.array orelse return error.SqlTypeMismatch;
        if (array.element_type != self.program.instructions[index].type.element_type or (array.element_type != kind and !totalArrayWidening(array.element_type, kind))) return error.SqlTypeMismatch;
        if (plan.count == plan.leaves.len) return error.SqlProgramLimitExceeded;
        plan.leaves[plan.count] = .{ .array = array };
        plan.count += 1;
        return .{ .sql_null = false, .shape = try arrays.ConcatLayout.from(array.*) };
    }
    fn planAppend(self: *Evaluator, index: u32, kind: arrays.ElementType, depth: usize, plan: *ConcatPlan) anyerror!ConcatNode {
        const instruction = &self.program.instructions[index];
        const call = instruction.operation.call;
        const prepend = call.function == .array_prepend;
        const first = plan.count;
        // Prepend evaluates its scalar before the array; append does the reverse.
        const before = if (prepend) try self.runDatum(call.args[0], depth + 1) else Datum{};
        const child = try self.planConcat(call.args[@intFromBool(prepend)], kind, depth + 1, false, plan);
        const value = if (prepend) before else try self.runDatum(call.args[1], depth + 1);
        if (child.shape.rank > 1) return error.SqlArrayAppendDimensions;
        var work = self.workBudget();
        const cell_kind = instruction.type.element_type.?;
        try arrays.validateElement(cell_kind, value, &work);
        const shape = try child.shape.appended(.{});
        if (plan.count == plan.leaves.len) return error.SqlProgramLimitExceeded;
        if (prepend) std.mem.copyBackwards(ConcatLeaf, plan.leaves[first + 1 .. plan.count + 1], plan.leaves[first..plan.count]);
        plan.leaves[if (prepend) first else plan.count] = .{ .scalar = .{ .value = value, .kind = cell_kind } };
        plan.count += 1;
        return .{ .shape = shape, .sql_null = false };
    }

    fn fusedConcat(self: *Evaluator, index: u32, depth: usize) !?Datum {
        const kind = self.program.instructions[index].type.element_type orelse return null;
        const leaves = self.concatLeaves(index, kind, self.limits.depth -| depth);
        if (leaves.leaves > 64 or (leaves.leaves == 1 and leaves.widenings < 2) or (leaves.leaves == 2 and leaves.widenings == 0)) return null;
        var plan: ConcatPlan = .{};
        const node = try self.planConcat(index, kind, depth, true, &plan);
        if (node.sql_null) return Datum{};
        return try self.finishConcat(plan.leaves[0..plan.count], node.shape, kind);
    }

    fn finishConcat(self: *Evaluator, leaves: []const ConcatLeaf, shape: arrays.ConcatLayout, kind: arrays.ElementType) !Datum {
        var nonempty: usize = 0;
        var identity = leaves[leaves.len - 1].arrayValue();
        var has_scalar = false;
        var present: ?usize = 0;
        var text_bytes: ?usize = if (kind == .text) 0 else null;
        for (leaves) |array| {
            if (array.cardinality() != 0) {
                nonempty += 1;
                identity = array.arrayValue();
            }
            has_scalar = has_scalar or array == .scalar;
            if (present != null) {
                if (try array.knownNonNullCount()) |n| present.? += n else present = null;
            }
            if (text_bytes != null) {
                if (try array.knownTextBytes()) |n| text_bytes = std.math.add(usize, text_bytes.?, n) catch return error.SqlProgramLimitExceeded else text_bytes = null;
            }
        }
        if (nonempty <= 1 and !has_scalar and identity != null and identity.?.element_type == kind) return Datum.typedArray(identity.?);
        const results = @import("array/compact.zig").ResultBuilder;
        const axes = shape.axes[0..shape.rank];
        const limits: arrays.Limits = .{ .bytes = self.limits.output_bytes -| self.outputBytes().* };
        var output = try results.initPlanned(self.alloc, kind, axes, shape.count, present, text_bytes, limits);
        var work = self.workBudget();
        for (leaves) |leaf| switch (leaf) {
            .array => |array| {
                if (array.element_type == kind) {
                    try output.appendValue(array.*, &work);
                } else if (!try output.appendConvertedWithWork(array.*, if (nonempty <= 1) .prepaid else .emission, &work)) {
                    // Prepared cells and small results retain checked scalar
                    // emission. Only total primitive widenings can reach here.
                    for (0..array.cardinality()) |cell| try output.append(try self.castDatumBuiltin(array.flatCell(cell), array.element_type, kind), &work);
                }
            },
            .scalar => |cell| try output.append(if (cell.kind == kind) cell.value else try self.castDatumBuiltin(cell.value, cell.kind, kind), &work),
        };
        const result = try output.finish(self.alloc, limits, &work);
        try self.charge(try result.admissionBytes());
        const owned = try self.alloc.create(arrays.Value);
        owned.* = result;
        return Datum.typedArray(owned);
    }

    fn castArray(self: *Evaluator, datum: Datum, target: arrays.ElementType) !Datum {
        try self.workOwner().charge(0);
        if (datum.sql_null) return datum;
        const source = datum.array orelse return error.UnsupportedSqlShape;
        if (source.element_type == target) return datum;
        if (!builtin_cast.allowed(source.element_type, target)) return error.SqlCannotCoerce;
        const results = @import("array/compact.zig").ResultBuilder;
        const non_null = if (supportedFixedArrayKind(source.element_type) and supportedFixedArrayKind(target)) try source.knownNonNullCount() else null;
        try self.charge(try results.allocationBytesKnown(target, source.cardinality(), source.dimensions.len, non_null));
        const limits: arrays.Limits = .{ .bytes = self.limits.output_bytes };
        var output = try results.initKnown(self.alloc, target, source.dimensions, source.cardinality(), non_null, limits);
        var work = self.workBudget();
        if (!try output.appendConverted(source.*, &work)) for (0..source.cardinality()) |array_cell_0| {
            const element = source.flatCell(array_cell_0);
            try self.workOwner().charge(1);
            try output.append(if (element.sql_null or (source.element_type == .jsonb and element.value == .null and target != .text and target != .jsonb)) .{} else try self.castDatumBuiltin(element, source.element_type, target), &work);
        };
        const value = try self.alloc.create(arrays.Value);
        value.* = try output.finish(self.alloc, limits, &work);
        return Datum.typedArray(value);
    }

    fn constrainNumeric(self: *Evaluator, datum: Datum, modifier: @import("../common/sql_builtin_type.zig").NumericModifier) anyerror!Datum {
        try modifier.validate();
        if (datum.sql_null) return datum;
        if (datum.array) |source| {
            if (source.element_type != .numeric) return error.InvalidSqlProgram;
            try self.charge(@sizeOf(arrays.Value) + source.cardinality() * @sizeOf(arrays.Element));
            const cells = try self.alloc.alloc(arrays.Element, source.cardinality());
            for (0..source.cardinality(), cells) |array_cell_0, *cell| {
                const element = source.flatCell(array_cell_0);
                try self.workOwner().charge(1);
                cell.* = try self.constrainNumeric(element, modifier);
            }
            var work = self.workBudget();
            const result = try arrays.Value.initWithBudget(.numeric, source.dimensions, cells, .{}, &work);
            const owner = try self.alloc.create(arrays.Value);
            owner.* = result;
            return Datum.typedArray(owner);
        }
        const exact = @import("numeric/value.zig");
        const input = datum.numeric orelse return error.InvalidSqlProgram;
        var context = self.numericContext();
        var result = exact.applyTypeModifier(&context, input.*, modifier) catch |err| switch (err) {
            error.InvalidSqlNumber => return if (self.constant_preparation) error.NumericModifierNotPreparable else error.SqlNumericOutOfRange,
            else => return err,
        };
        errdefer result.deinit();
        try self.charge(@sizeOf(exact.Value) + result.allocation.len * @sizeOf(u16));
        const owner = try self.alloc.create(exact.Value);
        owner.* = result.value;
        return Datum.typedNumeric(owner);
    }

    fn ownRange(self: *Evaluator, value: @import("range/value.zig").Value) !Datum {
        try self.charge(@sizeOf(@import("range/value.zig").Value));
        const owned = try self.alloc.create(@import("range/value.zig").Value);
        owned.* = value;
        return Datum.typedRange(owned);
    }

    fn validateDomainDatum(self: *Evaluator, view: *const domain_values.View, datum: Datum, source: ?EnumReference) anyerror!void {
        var available = self.limits.output_bytes -| self.bytes;
        const before = available;
        var execution = @import("../schema/relational_expression.zig").Execution.init(self.alloc, &available);
        execution.numeric = self.numericContext();
        defer self.bytes += before - available;
        try domain_coercion.validate(&execution, view, datum, source);
    }

    fn numericContext(self: *Evaluator) @import("numeric/value.zig").Context {
        return .{
            .alloc = self.alloc,
            .remaining = self.remainingSteps(),
            .max_output_bytes = self.limits.output_bytes -| self.outputBytes().*,
            .max_groups = (self.limits.output_bytes -| self.outputBytes().*) / 2,
            .parent = self.workOwner(),
        };
    }

    /// SQL floating values enter JSONB through their declared output format,
    /// then exact decimal parsing. JSON numbers have neither a float width
    /// nor NaN/infinity payloads; PostgreSQL represents specials as strings.
    fn readColumnValue(self: *Evaluator, value: Datum, descriptor: Type, demand: ColumnRead) !Datum {
        return switch (demand) {
            .value => value,
            .missing => Datum.json(.{ .bool = value.missing }),
            .identity => identity: {
                if (value.missing) break :identity .{};
                const logical = if (value.sql_null) Json.null else if (value.array) |array|
                    try @import("array/wire.zig").toJsonLeaky(self.alloc, array.*, .{ .values = .{ .bytes = self.limits.output_bytes }, .wire_bytes = self.limits.output_bytes })
                else
                    try self.sqlJson(value, descriptor);
                const token = try @import("../common/value_identity.zig").identity(logical);
                break :identity Datum.json(.{ .string = try self.alloc.dupe(u8, &token) });
            },
        };
    }

    fn sqlJson(self: *Evaluator, datum: Datum, descriptor: Type) !Json {
        if (datum.range() != null or datum.enumeration() != null or datum.bytes() != null) return .{ .string = try self.sqlText(datum, descriptor) };
        if (datum.temporal() != null) return error.UnsupportedSqlShape; // JSON temporal spelling needs exact type activation
        if (datum.sql_null) return .null;
        if (datum.numeric != null) return self.numericJson(datum);
        if (descriptor.kind == .number and datum.value == .float) {
            const number = datum.value.float;
            var buffer: [64]u8 = undefined;
            const text = if (descriptor.element_type == .float32)
                try builtin_cast.floatText(f32, @floatCast(number), &buffer)
            else
                try builtin_cast.floatText(f64, number, &buffer);
            if (!std.math.isFinite(number)) {
                try self.charge(text.len);
                return .{ .string = try self.alloc.dupe(u8, text) };
            }
            const exact = @import("numeric/value.zig");
            var context = self.numericContext();
            var decimal = try exact.parse(&context, text);
            defer decimal.deinit();
            const output = try exact.format(&context, decimal.value);
            try self.charge(output.len);
            return .{ .number_string = output };
        }
        return datum.value;
    }

    fn numericJson(self: *Evaluator, datum: Datum) !Json {
        const exact = @import("numeric/value.zig");
        const number = datum.numeric orelse return error.SqlTypeMismatch;
        var context = self.numericContext();
        const text = try exact.format(&context, number.*);
        try self.charge(text.len);
        return if (number.kind == .finite) .{ .number_string = text } else .{ .string = text };
    }

    fn numericFunction(self: *Evaluator, function: Function, args: []const u32, depth: usize) !Datum {
        const exact = @import("numeric/value.zig");
        var selected: [2]Datum = undefined;
        var has_null = false;
        for (args, 0..) |arg, i| {
            selected[i] = try self.runDatum(arg, depth);
            has_null = has_null or selected[i].sql_null;
        }
        // Strict calls evaluate selected arguments before NULL propagation.
        // A NULL value must not hide an error in its scale/divisor expression.
        if (has_null) return .{};
        const input = try self.castDatumBuiltin(selected[0], self.program.instructions[args[0]].type.element_type, .numeric);
        if (function == .mod) return self.numericArithmetic(.modulo, input, try self.castDatumBuiltin(selected[1], self.program.instructions[args[1]].type.element_type, .numeric));
        const scale: i32 = if (args.len == 2) requested_scale: {
            if (selected[1].value != .integer) return error.SqlTypeMismatch;
            break :requested_scale std.math.cast(i32, selected[1].value.integer) orelse return error.SqlNumericOutOfRange;
        } else 0;
        // Borrow remaining work only after argument evaluation. Nested scale
        // expressions never receive a second copy of the invocation budget.
        var ctx = self.numericContext();
        const functions = @import("numeric/functions.zig");
        const operation = numericKernelFunction(function) orelse return error.InvalidSqlProgram;
        var result = try functions.numeric(&ctx, operation, input.numeric.?.*, scale);
        errdefer result.deinit();
        try self.charge(@sizeOf(exact.Value) + result.allocation.len * 2);
        const owned = try self.alloc.create(exact.Value);
        owned.* = result.value;
        return Datum.typedNumeric(owned);
    }

    fn numericQuantified(self: *Evaluator, probe: Datum, array: arrays.Value, op: arrays.Comparison, every: bool) !?bool {
        const exact = @import("numeric/value.zig");
        const floating = builtin_cast.floating(array.element_type) or probe.value == .float;
        const needle = if (!probe.sql_null and floating) try self.castDatumBuiltin(probe, null, .float64) else probe;
        var unknown = false;
        for (0..array.cardinality()) |array_cell_0| {
            const element = array.flatCell(array_cell_0);
            try self.workOwner().charge(1);
            if (needle.sql_null or element.sql_null) {
                unknown = true;
                continue;
            }
            const order = if (floating) float: {
                const right = try self.castDatumBuiltin(element, array.element_type, .float64);
                break :float try self.compareJson(needle.value, right.value);
            } else logical: {
                var left_storage: [5]u16 = undefined;
                var right_storage: [5]u16 = undefined;
                const left = if (needle.numeric) |value| value.* else if (needle.value == .integer) exact.integerView(needle.value.integer, &left_storage) else return error.SqlTypeMismatch;
                const right = if (element.numeric) |value| value.* else if (element.value == .integer) exact.integerView(element.value.integer, &right_storage) else return error.SqlTypeMismatch;
                var context = self.numericContext();
                break :logical try exact.order(&context, left, right);
            };
            const accepted = op.accepts(order);
            if (accepted != every) return accepted;
        }
        return if (unknown) null else every;
    }

    fn numericArithmetic(self: *Evaluator, operation: ast.Scalar.Binary, left: Datum, right: Datum) !Datum {
        const exact = @import("numeric/value.zig");
        var context = self.numericContext();
        var result = switch (operation) {
            .add => try exact.add(&context, left.numeric.?.*, right.numeric.?.*),
            .subtract => try exact.subtract(&context, left.numeric.?.*, right.numeric.?.*),
            .multiply => try exact.multiply(&context, left.numeric.?.*, right.numeric.?.*),
            .divide => try exact.divide(&context, left.numeric.?.*, right.numeric.?.*),
            .modulo => try exact.remainder(&context, left.numeric.?.*, right.numeric.?.*),
            else => unreachable,
        };
        errdefer result.deinit();
        try self.charge(@sizeOf(exact.Value) + result.allocation.len * 2);
        const value = try self.alloc.create(exact.Value);
        value.* = result.value;
        return Datum.typedNumeric(value);
    }

    fn castDatumBuiltin(self: *Evaluator, datum: Datum, source: ?arrays.ElementType, target: arrays.ElementType) !Datum {
        try self.workOwner().charge(0);
        if (datum.sql_null) return .{};
        if (datum.numeric != null and target == .numeric) return datum;
        const exact = @import("numeric/value.zig");
        var ctx = self.numericContext();
        if (target == .numeric) {
            var buffer: [20]u8 = undefined;
            var owned = switch (datum.value) {
                .integer => |integer| try exact.parse(&ctx, try std.fmt.bufPrint(&buffer, "{d}", .{integer})),
                .string => |text| if (source == .jsonb) return error.SqlTypeMismatch else try exact.parse(&ctx, text),
                .number_string => |text| try exact.parse(&ctx, text),
                .float => |number| try exact.fromFloat(&ctx, number, source == .float32),
                else => return error.SqlTypeMismatch,
            };
            errdefer owned.deinit();
            try self.charge(@sizeOf(exact.Value) + owned.allocation.len * 2);
            const value = try self.alloc.create(exact.Value);
            value.* = owned.value;
            return Datum.typedNumeric(value);
        }
        if (datum.numeric) |number| {
            if (builtin_cast.integral(target)) return Datum.json(.{ .integer = switch (target) {
                .int16 => try exact.toInteger(i16, &ctx, number.*),
                .int32 => try exact.toInteger(i32, &ctx, number.*),
                else => try exact.toInteger(i64, &ctx, number.*),
            } });
            if (target != .text and target != .float32 and target != .float64) return error.SqlCannotCoerce;
            const text = try exact.format(&ctx, number.*);
            if (target == .text) {
                try self.charge(text.len);
                return Datum.json(.{ .string = text });
            }
            defer self.alloc.free(text);
            return Datum.json(.{ .float = if (target == .float32) try builtin_cast.floatValue(f32, .{ .string = text }) else try builtin_cast.floatValue(f64, .{ .string = text }) });
        }
        return Datum.json(try self.castBuiltin(datum.value, source, target));
    }

    fn castBuiltin(self: *Evaluator, value: Json, source: ?arrays.ElementType, target: arrays.ElementType) !Json {
        if (value == .string or value == .number_string) {
            const length = if (value == .string) value.string.len else value.number_string.len;
            // Linear input decoding has a byte quota independent of the
            // instruction/arithmetic work quota and includes cancellation.
            try self.workOwner().charge(0);
            if (length > self.limits.input_bytes -| self.inputBytes().*) return self.workOwner().limit();
            self.inputBytes().* += length;
        }
        if (source == .jsonb and target != .jsonb and target != .text) {
            if (value == .null or value == .array or value == .object or value == .string) return error.SqlTypeMismatch;
            if (target == .boolean and value != .bool) return error.SqlTypeMismatch;
        }
        return switch (target) {
            .numeric => error.SqlTypeMismatch, // Exact values use castDatumBuiltin.
            .int16, .int32, .int64 => .{ .integer = try builtin_cast.checkedInteger(switch (value) {
                .integer => |integer| integer,
                .float => |number| blk: {
                    if (source == .jsonb or source == null) {
                        var buffer: [347]u8 = undefined;
                        const text = try std.fmt.float.render(&buffer, number, .{ .mode = .decimal });
                        var work = self.workBudget();
                        const integer = try json_order.roundedInteger(text, &work);
                        break :blk try builtin_cast.checkedInteger(integer, target);
                    }
                    break :blk try builtin_cast.floatingInteger(number, target);
                },
                .number_string => |text| blk: {
                    var work = self.workBudget();
                    const result = try json_order.roundedInteger(text, &work);
                    break :blk result;
                },
                .string => |text| try builtin_cast.integerText(text, target),
                .bool => |boolean| @intFromBool(boolean),
                else => return error.SqlTypeMismatch,
            }, target) },
            .float32 => .{ .float = try builtin_cast.floatValue(f32, value) },
            .float64 => .{ .float = try builtin_cast.floatValue(f64, value) },
            .boolean => .{ .bool = switch (value) {
                .bool => |boolean| boolean,
                .integer => |integer| integer != 0,
                .string => |text| try builtin_cast.booleanText(text),
                else => return error.SqlTypeMismatch,
            } },
            .text => blk: {
                if (source == .jsonb) break :blk .{ .string = try self.jsonText(value) };
                if (value == .float and source != null) {
                    var buffer: [64]u8 = undefined;
                    const text = if (source == .float32) try builtin_cast.floatText(f32, @floatCast(value.float), &buffer) else try builtin_cast.floatText(f64, value.float, &buffer);
                    try self.charge(text.len);
                    break :blk .{ .string = try self.alloc.dupe(u8, text) };
                }
                break :blk .{ .string = try self.formatText(value) };
            },
            .jsonb => if (source == .jsonb) value else try self.convert(value, .json),
            .uuid => try self.convert(value, .uuid),
        };
    }

    /// Text consumers preserve the SQL domain's output spelling. In particular,
    /// floating object keys are text, so JSON numeric canonicalization would
    /// incorrectly expand exponents and discard the sign of negative zero.
    fn sqlText(self: *Evaluator, datum: Datum, descriptor: Type) ![]const u8 {
        if (datum.bytes()) |bytes| {
            const text = try @import("bytea_value.zig").formatAlloc(self.alloc, bytes, self.limits.output_bytes -| self.bytes);
            try self.charge(text.len);
            return text;
        }
        if (datum.enumeration()) |atom| {
            try datum.validateTemporal();
            try self.charge(atom.text.len);
            return self.alloc.dupe(u8, atom.text);
        }
        if (datum.range()) |range| {
            var context = self.numericContext();
            const text = try @import("range/value.zig").formatLeaky(&context, range.*);
            try self.charge(text.len);
            return text;
        }
        if (datum.temporal() != null) return self.temporalText(datum);
        if (datum.numeric != null) return self.formatText(try self.numericJson(datum));
        if (descriptor.kind == .json) return self.jsonText(datum.value);
        if (descriptor.kind == .number and datum.value == .float)
            return (try self.castBuiltin(datum.value, descriptor.element_type orelse .float64, .text)).string;
        return self.formatText(datum.value);
    }

    fn temporalText(self: *Evaluator, datum: Datum) ![]const u8 {
        try datum.validateTemporal();
        const codec = @import("temporal/text.zig");
        var output: [codec.output_capacity]u8 = undefined;
        const text = try codec.format(datum.temporal().?.*, &output);
        try self.charge(text.len);
        return self.alloc.dupe(u8, text);
    }

    fn formatText(self: *Evaluator, value: Json) ![]const u8 {
        if (value == .string) return value.string;
        if (value == .number_string) return value.number_string;
        if (value == .bool) return if (value.bool) "true" else "false";
        if (value == .null) return "";
        try self.charge(64);
        return switch (value) {
            .integer => |v| try std.fmt.allocPrint(self.alloc, "{d}", .{v}),
            .float => |v| try std.fmt.allocPrint(self.alloc, "{d}", .{v}),
            else => error.SqlTypeMismatch,
        };
    }

    fn concat(self: *Evaluator, values: []const Json, ignore_null: bool) !Json {
        var result: std.ArrayList(u8) = .empty;
        errdefer result.deinit(self.alloc);
        for (values) |value| {
            if (value == .null) {
                if (ignore_null) continue;
                return .null;
            }
            const text_value = try self.formatText(value);
            try self.charge(text_value.len);
            try result.appendSlice(self.alloc, text_value);
        }
        return .{ .string = try result.toOwnedSlice(self.alloc) };
    }

    fn invokeFunction(self: *Evaluator, function: Function, args: []const u32, translation: ?*const TextTranslation, depth: usize) anyerror!Json {
        if (function == .@"$pattern_quantified" or function == .@"$array_pattern_quantified") {
            const operand = try self.run(args[0], depth + 1);
            const set_datum = try self.runDatum(args[1], depth + 1);
            const set = set_datum.value;
            const all = try self.run(args[2], depth + 1);
            const insensitive = try self.run(args[3], depth + 1);
            const negated = try self.run(args[4], depth + 1);
            if (all != .bool or insensitive != .bool or negated != .bool) return error.SqlTypeMismatch;
            if (function == .@"$array_pattern_quantified") {
                if (set_datum.sql_null) return .null;
                const array = set_datum.array orelse return error.InvalidSqlProgram;
                if (array.element_type != .text) return error.SqlUndefinedOperator;
                if (array.cardinality() == 0) return .{ .bool = all.bool };
                if (operand == .null) return .null;
                var unknown = false;
                for (0..array.cardinality()) |array_cell_0| {
                    const pattern = array.flatCell(array_cell_0);
                    try self.workOwner().charge(1);
                    if (pattern.sql_null) {
                        unknown = true;
                        continue;
                    }
                    const matches = (try self.like(operand, pattern.value, insensitive.bool)) != negated.bool;
                    if (matches != all.bool) return .{ .bool = matches };
                }
                return if (unknown) .null else .{ .bool = all.bool };
            }
            if (set != .null and set != .array) return error.SqlTypeMismatch;
            const patterns: []const Json = if (set == .null) &.{} else set.array.items;
            if (set_datum.patterns()) |source| {
                if (source.count == 0) return .{ .bool = all.bool };
                if (operand == .null) return .null;
                var scratch = std.heap.ArenaAllocator.init(self.alloc);
                defer scratch.deinit();
                var offset: u64 = 0;
                var saw_null = false;
                while (true) {
                    _ = scratch.reset(.free_all);
                    const pattern = (try source.next(source.ptr, scratch.allocator(), &offset)) orelse break;
                    try self.workOwner().charge(1);
                    if (pattern.sql_null) {
                        saw_null = true;
                        continue;
                    }
                    const matches = (try self.like(operand, pattern.value, insensitive.bool)) != negated.bool;
                    if (matches != all.bool) return .{ .bool = matches };
                }
                return if (saw_null) .null else .{ .bool = all.bool };
            }
            if (patterns.len == 0) return .{ .bool = all.bool };
            if (operand == .null) return .null;
            var saw_null = false;
            for (patterns) |pattern| {
                try self.workOwner().charge(1);
                if (pattern == .null) {
                    saw_null = true;
                    continue;
                }
                const matches = (try self.like(operand, pattern, insensitive.bool)) != negated.bool;
                if (matches != all.bool) return .{ .bool = matches };
            }
            return if (saw_null) .null else .{ .bool = all.bool };
        }
        if (function == .@"$single") {
            const count = try self.run(args[1], depth + 1);
            if (count != .null and (count != .integer or count.integer > 1)) return error.SqlCardinalityViolation;
            return self.run(args[0], depth + 1);
        }
        if (function == .coalesce) {
            for (args) |arg| {
                const value = try self.run(arg, depth);
                if (value != .null) return value;
            }
            return .null;
        }
        if (function == .greatest or function == .least) {
            var best: Json = .null;
            for (args) |arg| {
                const value = try self.run(arg, depth);
                if (value == .null) continue;
                if (best == .null or (try self.compareJson(value, best)) == (if (function == .greatest) std.math.Order.gt else .lt)) best = value;
            }
            return best;
        }
        if (function == .concat) {
            var result: std.ArrayList(u8) = .empty;
            errdefer result.deinit(self.alloc);
            for (args) |arg| {
                const value = try self.run(arg, depth);
                if (value == .null) continue;
                const text_value = try self.formatText(value);
                try self.charge(text_value.len);
                try result.appendSlice(self.alloc, text_value);
            }
            return .{ .string = try result.toOwnedSlice(self.alloc) };
        }
        var values: [7]Json = @splat(.null);
        for (args, 0..) |arg, i| values[i] = try self.run(arg, depth);
        if (function == .nullif) return if (values[0] == .null or (values[1] != .null and (try self.compareJson(values[0], values[1])) == .eq)) .null else values[0];
        for (values[0..args.len]) |value| if (value == .null) return .null;
        if (regexFunction(function)) |regex| {
            const lease = if (self.limits.regex_execution) |owner| try owner.acquire() else null;
            defer if (lease) |owned| owned.deinit();
            var budget: regex_functions.Budget = .{ .remaining = self.limits.pattern_steps -| self.pattern_steps, .checkpoint = self.limits.regex_checkpoint, .ptr = self.limits.regex_context, .checkpoint_interval = 256 };
            const initial = budget.remaining;
            defer self.pattern_steps += initial - budget.remaining;
            const maximum = self.limits.output_bytes -| self.outputBytes().*;
            const value = if (lease) |owned|
                try owned.evaluate(self.alloc, regex, values[0..args.len], maximum, &budget)
            else blk: {
                var fallback: regex_functions.Session = undefined;
                const session = self.limits.regex_session orelse init: {
                    fallback = regex_functions.Session.init(self.alloc, .{}, 16 * 1024 * 1024);
                    break :init &fallback;
                };
                defer if (self.limits.regex_session == null) fallback.deinit();
                break :blk try regex_functions.evaluate(self.alloc, session, regex, values[0..args.len], maximum, &budget);
            };
            if (value == .string) try self.charge(value.string.len);
            return value;
        }
        const first = values[0];
        switch (function) {
            .chr => {
                if (first != .integer) return error.SqlTypeMismatch;
                if (first.integer < 0) return error.InvalidSqlParameters;
                const codepoint = std.math.cast(u21, first.integer) orelse return error.InvalidSqlCharacterCode;
                if (codepoint == 0) return error.InvalidSqlCharacterCode;
                var buffer: [4]u8 = undefined;
                const size = std.unicode.utf8Encode(codepoint, &buffer) catch return error.InvalidSqlCharacterCode;
                try self.charge(size);
                return .{ .string = try self.alloc.dupe(u8, buffer[0..size]) };
            },
            .date_bin => {
                if (first != .string or values[1] != .string or values[2] != .string) return error.SqlTypeMismatch;
                const every = datetime.durationNs(first.string) orelse return error.InvalidSqlParameters;
                const ns = datetime.parseDateTimeToSignedNs(values[1].string) orelse return error.InvalidSqlDateTime;
                const origin = datetime.parseDateTimeToSignedNs(values[2].string) orelse return error.InvalidSqlDateTime;
                const start = datetime.binSigned(ns, every, origin) orelse return error.InvalidSqlDateTime;
                try self.charge(30);
                return .{ .string = try datetime.formatDateTimeSignedNsAlloc(self.alloc, start) };
            },
            .date_part, .date_trunc => {
                if (first != .string or values[1] != .string) return error.SqlTypeMismatch;
                const field = datetime.unit(first.string) orelse return error.InvalidSqlParameters;
                const ns = datetime.parseDateTimeToSignedNs(values[1].string) orelse return error.InvalidSqlDateTime;
                if (function == .date_part) return .{ .float = datetime.partSigned(ns, field) };
                const truncated = datetime.truncateSigned(ns, field) orelse return error.InvalidSqlDateTime;
                try self.charge(30);
                return .{ .string = try datetime.formatDateTimeSignedNsAlloc(self.alloc, truncated) };
            },
            .to_timestamp => {
                const seconds = try asFloat(first);
                const nanos = @round(seconds * std.time.ns_per_s);
                if (!std.math.isFinite(nanos) or nanos < 0 or nanos >= 18446744073709551616.0) return error.InvalidSqlDateTime;
                try self.charge(30);
                return .{ .string = try datetime.formatDateTimeNsAlloc(self.alloc, @intFromFloat(nanos)) };
            },
            .abs => return switch (first) {
                .integer => |v| .{ .integer = if (v < 0) std.math.negate(v) catch return error.SqlNumericOutOfRange else v },
                .float => |v| .{ .float = try @import("numeric/functions.zig").floating(self.workOwner(), .abs, v) },
                else => error.SqlTypeMismatch,
            },
            .ceil, .floor, .round, .trunc => return if (first == .integer) first else if (first == .float) .{ .float = try @import("numeric/functions.zig").floating(self.workOwner(), numericKernelFunction(function).?, first.float) } else error.SqlTypeMismatch,
            .sign => return switch (first) {
                .integer => |value| .{ .integer = if (value < 0) -1 else if (value > 0) 1 else 0 },
                .float => |value| .{ .float = try @import("numeric/functions.zig").floating(self.workOwner(), .sign, value) },
                else => error.SqlTypeMismatch,
            },
            .sqrt => {
                const v = if (first == .float) first.float else try asFloat(first);
                return .{ .float = try @import("numeric/functions.zig").floating(self.workOwner(), .sqrt, v) };
            },
            .power => {
                const base = try arithmeticNumber(first);
                const exponent = try arithmeticNumber(values[1]);
                // NaN inputs follow POSIX identities before domain checks.
                if (std.math.isNan(base) or std.math.isNan(exponent))
                    return .{ .float = if (exponent == 0 or base == 1) 1 else std.math.nan(f64) };
                if ((base == 0 and exponent < 0) or (base < 0 and @floor(exponent) != exponent))
                    return error.SqlInvalidPowerArgument;
                const result = std.math.pow(f64, base, exponent);
                if (std.math.isFinite(base) and std.math.isFinite(exponent)) {
                    if (result == 0 and base != 0) return error.SqlNumericOutOfRange;
                    return finite(result);
                }
                return .{ .float = result };
            },
            .mod => return arithmetic(.modulo, first, values[1]),
            else => {},
        }
        if (first != .string) return error.SqlTypeMismatch;
        const text_value = first.string;
        return switch (function) {
            .left, .right => blk: {
                if (values[1] != .integer) return error.SqlTypeMismatch;
                try self.textWork(text_value.len *| 2);
                const count: i128 = std.unicode.utf8CountCodepoints(text_value) catch return error.SqlTypeMismatch;
                const requested: i128 = values[1].integer;
                // PostgreSQL 18 right(text, INT_MIN) returns the full input;
                // preserve the observed contract without signed negation.
                const length: usize = if (function == .right and requested == std.math.minInt(i32)) @intCast(count) else @intCast(@min(count, @max(0, if (requested < 0) count + requested else requested)));
                const begin: usize = if (function == .left) 0 else @as(usize, @intCast(count)) - length;
                break :blk .{ .string = try textSlice(text_value, begin, begin + length) };
            },
            .ascii => blk: {
                var iterator = (std.unicode.Utf8View.init(text_value) catch return error.SqlTypeMismatch).iterator();
                break :blk .{ .integer = iterator.nextCodepoint() orelse 0 };
            },
            .split_part => blk: {
                if (values[1] != .string or values[2] != .integer) return error.SqlTypeMismatch;
                const field = values[2].integer;
                if (field == 0) return error.InvalidSqlParameters;
                const delimiter = values[1].string;
                if (delimiter.len == 0) break :blk .{ .string = if (field == 1 or field == -1) text_value else "" };
                try self.textWork(text_value.len *| @max(delimiter.len, 1) *| 2);
                var chunks = std.mem.splitSequence(u8, text_value, delimiter);
                var target: i128 = field;
                if (field < 0) {
                    var count: i128 = 0;
                    while (chunks.next() != null) count += 1;
                    target = count + field + 1;
                    chunks.reset();
                }
                if (target <= 0) break :blk .{ .string = "" };
                var index: i128 = 1;
                while (chunks.next()) |chunk| : (index += 1) if (index == target) break :blk .{ .string = chunk };
                break :blk .{ .string = "" };
            },
            .translate => try self.translateText(text_value, values[1], values[2], translation),
            .overlay => blk: {
                if (values[1] != .string or values[2] != .integer or (args.len == 4 and values[3] != .integer)) return error.SqlTypeMismatch;
                const start = values[2].integer;
                if (start <= 0) return error.SqlSubstringError;
                const replacement = values[1].string;
                try self.textWork(text_value.len *| 2 +| replacement.len);
                const count: i128 = std.unicode.utf8CountCodepoints(text_value) catch return error.SqlTypeMismatch;
                const replaced: i128 = if (args.len == 4) values[3].integer else std.unicode.utf8CountCodepoints(replacement) catch return error.SqlTypeMismatch;
                // PostgreSQL permits negative counts: prefix and suffix may
                // overlap. Use wide arithmetic even at the signed extremes.
                const end = @min(count, @max(0, @as(i128, start) - 1 + replaced));
                const prefix = try textSlice(text_value, 0, @intCast(@min(count, start - 1)));
                const suffix = try textSlice(text_value, @intCast(end), @intCast(count));
                const size = std.math.add(usize, prefix.len, replacement.len) catch return error.SqlProgramLimitExceeded;
                const total = std.math.add(usize, size, suffix.len) catch return error.SqlProgramLimitExceeded;
                try self.charge(total);
                const output = try self.alloc.alloc(u8, total);
                @memcpy(output[0..prefix.len], prefix);
                @memcpy(output[prefix.len..size], replacement);
                @memcpy(output[size..], suffix);
                break :blk .{ .string = output };
            },
            .ai_decide, .ai_choice, .ai_score, .ai_probability => error.DecisionNotEvaluated,
            .length => .{ .integer = @intCast(std.unicode.utf8CountCodepoints(text_value) catch return error.SqlTypeMismatch) },
            .octet_length => .{ .integer = @intCast(text_value.len) },
            .bit_length => .{ .integer = std.math.mul(i64, std.math.cast(i64, text_value.len) orelse return error.SqlNumericOutOfRange, 8) catch return error.SqlNumericOutOfRange },
            .repeat => blk: {
                if (values[1] != .integer) return error.SqlTypeMismatch;
                if (values[1].integer <= 0 or text_value.len == 0) break :blk .{ .string = "" };
                const count = std.math.cast(usize, values[1].integer) orelse return error.SqlProgramLimitExceeded;
                const size = std.math.mul(usize, text_value.len, count) catch return error.SqlProgramLimitExceeded;
                try self.charge(size);
                const output = try self.alloc.alloc(u8, size);
                for (0..count) |index| @memcpy(output[index * text_value.len ..][0..text_value.len], text_value);
                break :blk .{ .string = output };
            },
            .reverse => blk: {
                var iterator = (std.unicode.Utf8View.init(text_value) catch return error.SqlTypeMismatch).iterator();
                try self.charge(text_value.len);
                const output = try self.alloc.alloc(u8, text_value.len);
                var offset = text_value.len;
                while (iterator.nextCodepointSlice()) |character| {
                    offset -= character.len;
                    @memcpy(output[offset..][0..character.len], character);
                }
                break :blk .{ .string = output };
            },
            .lpad, .rpad => try self.padText(function == .lpad, text_value, values[1], if (args.len == 3) values[2] else .{ .string = " " }),
            .strpos => .{ .integer = try self.strpos(text_value, values[1].string) },
            .initcap => blk: {
                try self.charge(text_value.len);
                const output = try self.alloc.alloc(u8, text_value.len);
                errdefer self.alloc.free(output);
                var in_word = false;
                var offset: usize = 0;
                while (offset < text_value.len) {
                    const end = offset + @min(256, text_value.len - offset);
                    try self.workOwner().charge(end - offset);
                    // PostgreSQL C collation uses ASCII word characters.
                    // UTF-8 bytes remain unchanged and form word boundaries;
                    // digits continue words but have no case.
                    for (text_value[offset..end], output[offset..end]) |byte, *out| {
                        out.* = if (in_word) std.ascii.toLower(byte) else std.ascii.toUpper(byte);
                        in_word = std.ascii.isAlphanumeric(byte);
                    }
                    offset = end;
                }
                break :blk .{ .string = output };
            },
            .lower, .upper => blk: {
                try self.charge(text_value.len);
                const output = try self.alloc.dupe(u8, text_value);
                if (function == .lower) _ = std.ascii.lowerString(output, output) else _ = std.ascii.upperString(output, output);
                break :blk .{ .string = output };
            },
            .starts_with => blk: {
                if (values[1] != .string) return error.SqlTypeMismatch;
                const affix = values[1].string;
                if (affix.len > text_value.len) break :blk .{ .bool = false };
                var offset: usize = 0;
                while (offset < affix.len) {
                    const end = offset + @min(256, affix.len - offset);
                    try self.workOwner().charge(end - offset);
                    if (!std.mem.eql(u8, text_value[offset..end], affix[offset..end])) break :blk .{ .bool = false };
                    offset = end;
                }
                break :blk .{ .bool = true };
            },
            .soundex => blk: {
                const code = try @import("phonetic_value.zig").soundex(text_value, self.workOwner());
                try self.charge(code.len);
                break :blk .{ .string = try self.alloc.dupe(u8, code.slice()) };
            },
            .difference => blk: {
                if (values[1] != .string) return error.SqlTypeMismatch;
                break :blk .{ .integer = try @import("phonetic_value.zig").difference(text_value, values[1].string, self.workOwner()) };
            },
            .md5 => blk: {
                // SQL's compatibility fingerprint, not a security primitive.
                // Hash borrowed UTF-8 bytes; retain only the fixed-size result.
                try self.charge(32);
                const bytes = try @import("text_value.zig").md5(text_value, self.workOwner());
                const output = try self.alloc.alloc(u8, 32);
                @memcpy(output, &bytes);
                break :blk .{ .string = output };
            },
            .trim, .ltrim, .rtrim => blk: {
                const trim_chars = if (args.len == 1) " " else if (values[1] == .string) values[1].string else return error.SqlTypeMismatch;
                var characters: std.AutoHashMapUnmanaged(u21, void) = .empty;
                defer characters.deinit(self.alloc);
                var character_iterator = (std.unicode.Utf8View.init(trim_chars) catch return error.SqlTypeMismatch).iterator();
                while (character_iterator.nextCodepoint()) |codepoint| {
                    try self.workOwner().charge(1);
                    try characters.put(self.alloc, codepoint, {});
                }
                var iterator = (std.unicode.Utf8View.init(text_value) catch return error.SqlTypeMismatch).iterator();
                var begin: usize = 0;
                var end: usize = 0;
                var leading = true;
                while (iterator.nextCodepointSlice()) |bytes| {
                    try self.workOwner().charge(1);
                    const trimmed = characters.contains(std.unicode.utf8Decode(bytes) catch return error.SqlTypeMismatch);
                    const after = @intFromPtr(bytes.ptr) - @intFromPtr(text_value.ptr) + bytes.len;
                    if (leading and trimmed) begin = after else leading = false;
                    if (!trimmed) end = after;
                }
                const start = if (function == .rtrim) 0 else begin;
                const stop = if (function == .ltrim) text_value.len else @max(start, end);
                break :blk .{ .string = text_value[start..stop] };
            },
            .substring => blk: {
                if (values[1] != .integer or (args.len == 3 and values[2] != .integer)) return error.SqlTypeMismatch;
                const start = values[1].integer;
                const length = if (args.len == 3) values[2].integer else std.math.maxInt(i64);
                if (length < 0) return error.SqlSubstringError;
                const end = if (args.len == 3) start +| length else std.math.maxInt(i64);
                var iterator = (std.unicode.Utf8View.init(text_value) catch return error.SqlTypeMismatch).iterator();
                var position: i64 = 1;
                var begin_byte: usize = text_value.len;
                var end_byte: usize = text_value.len;
                while (iterator.nextCodepointSlice()) |bytes| : (position += 1) {
                    const offset = @intFromPtr(bytes.ptr) - @intFromPtr(text_value.ptr);
                    if (position >= @max(start, 1) and begin_byte == text_value.len) begin_byte = offset;
                    if (position >= end) {
                        end_byte = offset;
                        break;
                    }
                }
                break :blk .{ .string = text_value[@min(begin_byte, end_byte)..end_byte] };
            },
            .replace => blk: {
                if (values[1] != .string or values[2] != .string) return error.SqlTypeMismatch;
                const result = try @import("text_value.zig").replace(self.alloc, text_value, values[1].string, values[2].string, self.limits.output_bytes -| self.bytes, self.workOwner());
                errdefer if (result.owned) self.alloc.free(result.bytes);
                try self.charge(result.allocated_bytes);
                break :blk .{ .string = result.bytes };
            },
            else => unreachable,
        };
    }

    fn chargePattern(self: *Evaluator, steps: usize) !void {
        if (steps > self.limits.pattern_steps - self.pattern_steps) return error.SqlProgramLimitExceeded;
        self.pattern_steps += steps;
    }

    fn strpos(self: *Evaluator, text: []const u8, needle: []const u8) !i64 {
        try self.chargePattern(text.len);
        try self.chargePattern(needle.len);
        const view = std.unicode.Utf8View.init(text) catch return error.SqlTypeMismatch;
        _ = std.unicode.Utf8View.init(needle) catch return error.SqlTypeMismatch;
        if (needle.len == 0) return 1;
        var iterator = view.iterator();
        var position: i64 = 1;
        while (iterator.i < text.len) : (position += 1) {
            const offset = iterator.i;
            _ = iterator.nextCodepointSlice();
            if (needle.len > text.len - offset) return 0;
            var matched = true;
            for (needle, text[offset..][0..needle.len]) |expected, actual| {
                try self.chargePattern(1);
                if (expected != actual) {
                    matched = false;
                    break;
                }
            }
            if (matched) return position;
        }
        return 0;
    }

    fn textWork(self: *Evaluator, bytes: usize) !void {
        if (bytes > self.limits.pattern_steps -| self.pattern_steps) return error.SqlProgramLimitExceeded;
        self.pattern_steps += bytes;
    }

    fn translateText(self: *Evaluator, text: []const u8, from: Json, to: Json, prepared: ?*const TextTranslation) !Json {
        if (from != .string or to != .string) return error.SqlTypeMismatch;
        try self.textWork(text.len *| 2 +| (if (prepared == null) from.string.len +| to.string.len else 0));
        var mapping: std.AutoHashMapUnmanaged(u21, []const u8) = .empty;
        defer mapping.deinit(self.alloc);
        var source = (std.unicode.Utf8View.init(from.string) catch return error.SqlTypeMismatch).iterator();
        var target = (std.unicode.Utf8View.init(to.string) catch return error.SqlTypeMismatch).iterator();
        while (prepared == null) {
            const codepoint = source.nextCodepoint() orelse break;
            const replacement = target.nextCodepointSlice() orelse "";
            if (!mapping.contains(codepoint)) {
                try self.charge(@sizeOf(u21) + @sizeOf([]const u8) + 16);
                try mapping.put(self.alloc, codepoint, replacement);
            }
        }
        const lookup = prepared orelse &mapping;
        var input = (std.unicode.Utf8View.init(text) catch return error.SqlTypeMismatch).iterator();
        var size: usize = 0;
        while (input.nextCodepointSlice()) |bytes| {
            const replacement = lookup.get(std.unicode.utf8Decode(bytes) catch return error.SqlTypeMismatch) orelse bytes;
            size = std.math.add(usize, size, replacement.len) catch return error.SqlProgramLimitExceeded;
        }
        try self.charge(size);
        const output = try self.alloc.alloc(u8, size);
        input.i = 0;
        var offset: usize = 0;
        while (input.nextCodepointSlice()) |bytes| {
            const replacement = lookup.get(std.unicode.utf8Decode(bytes) catch return error.SqlTypeMismatch) orelse bytes;
            @memcpy(output[offset..][0..replacement.len], replacement);
            offset += replacement.len;
        }
        return .{ .string = output };
    }

    fn padText(self: *Evaluator, left: bool, text: []const u8, length: Json, filling: Json) !Json {
        if (length != .integer or filling != .string) return error.SqlTypeMismatch;
        if (length.integer <= 0) return .{ .string = "" };
        const wanted = std.math.cast(usize, length.integer) orelse return error.SqlProgramLimitExceeded;
        const count = std.unicode.utf8CountCodepoints(text) catch return error.SqlTypeMismatch;
        if (wanted <= count) {
            var iterator = (std.unicode.Utf8View.init(text) catch return error.SqlTypeMismatch).iterator();
            for (0..wanted) |_| _ = iterator.nextCodepointSlice();
            return .{ .string = text[0..iterator.i] };
        }
        const fill = filling.string;
        const fill_count = std.unicode.utf8CountCodepoints(fill) catch return error.SqlTypeMismatch;
        if (fill_count == 0) return .{ .string = text };
        const padding = wanted - count;
        const cycles = padding / fill_count;
        var iterator = (std.unicode.Utf8View.init(fill) catch return error.SqlTypeMismatch).iterator();
        for (0..padding % fill_count) |_| _ = iterator.nextCodepointSlice();
        const partial = fill[0..iterator.i];
        const full_bytes = std.math.mul(usize, cycles, fill.len) catch return error.SqlProgramLimitExceeded;
        const pad_bytes = std.math.add(usize, full_bytes, partial.len) catch return error.SqlProgramLimitExceeded;
        const size = std.math.add(usize, pad_bytes, text.len) catch return error.SqlProgramLimitExceeded;
        try self.charge(size);
        const output = try self.alloc.alloc(u8, size);
        const start = if (left) 0 else text.len;
        for (0..cycles) |index| @memcpy(output[start + index * fill.len ..][0..fill.len], fill);
        @memcpy(output[start + full_bytes ..][0..partial.len], partial);
        @memcpy(output[if (left) pad_bytes else 0..][0..text.len], text);
        return .{ .string = output };
    }

    fn like(self: *Evaluator, text_value: Json, pattern: Json, insensitive: bool) !bool {
        return self.likeWithEscape(text_value, pattern, insensitive, "\\");
    }

    fn likeWithEscape(self: *Evaluator, text_value: Json, pattern: Json, insensitive: bool, escape: []const u8) !bool {
        if (text_value != .string or pattern != .string) return error.SqlTypeMismatch;
        const text = text_value.string;
        const glob = pattern.string;
        try self.chargePattern(text.len);
        try self.chargePattern(glob.len);
        try self.chargePattern(escape.len);
        _ = std.unicode.Utf8View.init(text) catch return error.SqlTypeMismatch;
        const pattern_view = std.unicode.Utf8View.init(glob) catch return error.SqlTypeMismatch;
        const escape_view = std.unicode.Utf8View.init(escape) catch return error.SqlInvalidEscapeSequence;
        var escape_iterator = escape_view.iterator();
        _ = escape_iterator.nextCodepointSlice();
        if (escape_iterator.nextCodepointSlice() != null) return error.SqlInvalidEscapeSequence;
        // Reject a dangling escape even if an earlier mismatch would skip it.
        var pattern_iterator = pattern_view.iterator();
        while (pattern_iterator.nextCodepointSlice()) |character| {
            if (escape.len > 0 and std.mem.eql(u8, character, escape) and pattern_iterator.nextCodepointSlice() == null) return error.SqlInvalidEscapeSequence;
        }
        var i: usize = 0;
        var j: usize = 0;
        var star: ?usize = null;
        var restart: usize = 0;
        while (i < text.len) {
            try self.chargePattern(1);
            const pattern_start = j;
            const escaped = escape.len > 0 and std.mem.startsWith(u8, glob[j..], escape);
            if (escaped) j += escape.len;
            if (!escaped and j < glob.len and glob[j] == '%') {
                if (j + 1 == glob.len) return true;
                star = j + 1;
                j += 1;
                restart = i;
                continue;
            }
            if (!escaped and j < glob.len and glob[j] == '_') {
                i += std.unicode.utf8ByteSequenceLength(text[i]) catch return error.SqlTypeMismatch;
                j += 1;
                continue;
            }
            if (j < glob.len and (if (insensitive) std.ascii.toLower(text[i]) == std.ascii.toLower(glob[j]) else text[i] == glob[j])) {
                i += 1;
                j += 1;
                continue;
            }
            j = pattern_start;
            if (star) |next| {
                restart += std.unicode.utf8ByteSequenceLength(text[restart]) catch return error.SqlTypeMismatch;
                i = restart;
                j = next;
            } else return false;
        }
        while (j < glob.len and glob[j] == '%' and !(escape.len > 0 and std.mem.startsWith(u8, glob[j..], escape))) : (j += 1) {}
        return j == glob.len;
    }
};

fn finite(value: f64) !Json {
    if (!std.math.isFinite(value)) return error.SqlNumericOutOfRange;
    return .{ .float = value };
}
fn asFloat(value: Json) !f64 {
    return switch (value) {
        .integer => |v| @floatFromInt(v),
        .float => |v| if (std.math.isFinite(v)) v else error.SqlNumericOutOfRange,
        else => error.SqlTypeMismatch,
    };
}
pub fn arithmetic(op: ast.Scalar.Binary, left: Json, right: Json) !Json {
    if (left == .integer and right == .integer) {
        const a = left.integer;
        const b = right.integer;
        return .{ .integer = switch (op) {
            .add => std.math.add(i64, a, b) catch return error.SqlNumericOutOfRange,
            .subtract => std.math.sub(i64, a, b) catch return error.SqlNumericOutOfRange,
            .multiply => std.math.mul(i64, a, b) catch return error.SqlNumericOutOfRange,
            .divide => if (b == 0) return error.SqlDivisionByZero else if (a == std.math.minInt(i64) and b == -1) return error.SqlNumericOutOfRange else @divTrunc(a, b),
            .modulo => if (b == 0) return error.SqlDivisionByZero else if (a == std.math.minInt(i64) and b == -1) 0 else @rem(a, b),
            else => unreachable,
        } };
    }
    const a = try arithmeticNumber(left);
    const b = try arithmeticNumber(right);
    const result = switch (op) {
        .add => a + b,
        .subtract => a - b,
        .multiply => a * b,
        .divide => if (b == 0 and !std.math.isNan(a)) return error.SqlDivisionByZero else a / b,
        .modulo => if (b == 0) return error.SqlDivisionByZero else @rem(a, b),
        else => unreachable,
    };
    // Multiplication and division of finite nonzero operands must not
    // silently round to zero. Zero inputs and division by infinity are valid.
    if ((op == .multiply or op == .divide) and result == 0 and a != 0 and b != 0 and std.math.isFinite(a) and std.math.isFinite(b))
        return error.SqlNumericOutOfRange;
    return if (std.math.isFinite(a) and std.math.isFinite(b)) finite(result) else .{ .float = result };
}
fn arithmeticNumber(value: Json) !f64 {
    return switch (value) {
        .integer => |v| @floatFromInt(v),
        .float => |v| v,
        else => error.SqlTypeMismatch,
    };
}
fn compareIntFloat(integer: i64, number: f64) !std.math.Order {
    if (!std.math.isFinite(number)) return error.SqlNumericOutOfRange;
    if (number >= 9223372036854775808.0) return .lt;
    if (number < -9223372036854775808.0) return .gt;
    const truncated: i64 = @intFromFloat(number);
    const order = std.math.order(integer, truncated);
    if (order != .eq) return order;
    return std.math.order(@as(f64, @floatFromInt(truncated)), number);
}
pub fn compare(left: Json, right: Json) !std.math.Order {
    var budget: json_order.Budget = .{};
    return compareWithBudget(left, right, &budget);
}

pub fn compareWithBudget(left: Json, right: Json, budget: *json_order.Budget) !std.math.Order {
    try budget.consume(1);
    if (left == .array or left == .object or left == .number_string or right == .array or right == .object or right == .number_string) {
        return json_order.compare(left, right, budget, 0);
    }
    if (left == .null or right == .null) return if (left == .null and right == .null) .eq else if (left == .null) .lt else .gt;
    if (left == .integer and right == .integer) return std.math.order(left.integer, right.integer);
    if (left == .integer and right == .float) return compareIntFloat(left.integer, right.float);
    if (left == .float and right == .integer) return (try compareIntFloat(right.integer, left.float)).invert();
    if (left == .float and right == .float) {
        _ = try asFloat(left);
        _ = try asFloat(right);
        return std.math.order(left.float, right.float);
    }
    if (left == .string and right == .string) {
        // Immutable borrowed operands can prove equality by identity. Do not
        // scan (or validate as an output) a discarded wide source twice.
        if (left.string.ptr == right.string.ptr and left.string.len == right.string.len) return .eq;
        return budget.orderBytes(left.string, right.string);
    }
    if (left == .bool and right == .bool) return std.math.order(@intFromBool(left.bool), @intFromBool(right.bool));
    return json_order.compare(left, right, budget, 0);
}

pub fn semanticHash(value: Json) !u64 {
    var budget: json_order.Budget = .{};
    return json_order.hash(value, &budget, 0);
}

/// Physical operators compare the complete typed cell, never its JSON-only
/// payload. NULL ordering here matches array element ordering; row operators
/// apply their explicit NULLS FIRST/LAST before calling this helper.
pub fn compareDatums(left: Datum, right: Datum) anyerror!std.math.Order {
    var work: json_order.Budget = .{};
    return compareDatumsWithBudget(left, right, &work);
}

pub fn compareDatumsWithBudget(left: Datum, right: Datum, work: *json_order.Budget) anyerror!std.math.Order {
    try work.consume(1);
    try left.validateTemporal();
    try right.validateTemporal();
    if (left.isVoid() or right.isVoid()) return error.SqlUndefinedFunction;
    if (left.sql_null or right.sql_null) return if (left.sql_null == right.sql_null) .eq else if (left.sql_null) .gt else .lt;
    if (left.bytes()) |bytes| {
        const other = right.bytes() orelse return error.SqlTypeMismatch;
        try work.consume(bytes.len +| other.len);
        return std.mem.order(u8, bytes, other);
    }
    if (right.bytes() != null) return error.SqlTypeMismatch;
    if (left.enumeration()) |value| {
        const other = right.enumeration() orelse return error.SqlTypeMismatch;
        // Dense ranks are bounded but variable-width. Account for their
        // comparison and repeated label validation in the shared work quota.
        try work.consume(2 * (value.text.len + other.text.len) + @min(value.order_key.len, other.order_key.len) + 1);
        return value.compare(other.*);
    }
    if (right.enumeration() != null) return error.SqlTypeMismatch;
    if (left.range()) |range| {
        var none = std.heap.FixedBufferAllocator.init(&.{});
        var context = work.numericContext(none.allocator());
        defer work.remaining = @intCast(context.remaining);
        return @import("range/value.zig").order(&context, range.*, (right.range() orelse return error.SqlTypeMismatch).*);
    }
    if (right.range() != null) return error.SqlTypeMismatch;
    if (left.temporal()) |value| return @import("temporal/ops.zig").compare(value.*, (right.temporal() orelse return error.SqlTypeMismatch).*);
    if (right.temporal() != null) return error.SqlTypeMismatch;
    if (left.numeric) |number| {
        var none = std.heap.FixedBufferAllocator.init(&.{});
        var ctx = work.numericContext(none.allocator());
        defer work.remaining = @intCast(ctx.remaining);
        return @import("numeric/value.zig").order(&ctx, number.*, (right.numeric orelse return error.SqlTypeMismatch).*);
    }
    if (right.numeric != null) return error.SqlTypeMismatch;
    if (left.array) |array| {
        return array.compare((right.array orelse return error.SqlTypeMismatch).*, work);
    }
    if (right.array != null) return error.SqlTypeMismatch;
    // SQL floats order NaN above all other values and treat NaNs as equal.
    // Keep JSON comparison's finite-number admission separate from SQL cells.
    if (left.value == .float and right.value == .float)
        return arrays.compareElement(.float64, left, right, work);
    if (left.value == .integer and right.value == .float and !std.math.isFinite(right.value.float))
        return arrays.compareElement(.float64, Datum.json(.{ .float = @floatFromInt(left.value.integer) }), right, work);
    if (left.value == .float and right.value == .integer and !std.math.isFinite(left.value.float))
        return arrays.compareElement(.float64, left, Datum.json(.{ .float = @floatFromInt(right.value.integer) }), work);
    return compareWithBudget(left.value, right.value, work);
}

pub fn semanticHashDatum(value: Datum) anyerror!u64 {
    try value.validateTemporal();
    if (value.sql_null) return 0;
    if (value.bytes()) |bytes| return std.hash.Wyhash.hash(0, bytes);
    if (value.enumeration()) |atom| {
        var hash = std.hash.Wyhash.init(0);
        try atom.hash(&hash);
        return hash.final();
    }
    if (value.range()) |range| {
        var none = std.heap.FixedBufferAllocator.init(&.{});
        var context: @import("numeric/value.zig").Context = .{ .alloc = none.allocator() };
        var hasher = std.hash.Wyhash.init(0);
        try @import("range/value.zig").hash(&context, range.*, &hasher);
        return hasher.final();
    }
    if (value.temporal()) |temporal| return @import("temporal/ops.zig").hash(temporal.*);
    if (value.numeric) |number| {
        var none = std.heap.FixedBufferAllocator.init(&.{});
        var ctx: @import("numeric/value.zig").Context = .{ .alloc = none.allocator() };
        var hash = std.hash.Wyhash.init(0);
        try @import("numeric/value.zig").hash(&ctx, number.*, &hash);
        return hash.final();
    }
    if (value.array) |array| {
        var work: json_order.Budget = .{};
        return array.semanticHash(&work);
    }
    if (value.value == .float and !std.math.isFinite(value.value.float)) {
        // All NaN signs and payloads represent one SQL grouping key.
        const bits: u64 = if (std.math.isNan(value.value.float)) 0x7ff8000000000000 else @bitCast(value.value.float);
        return std.hash.Wyhash.hash(0, std.mem.asBytes(&bits));
    }
    return semanticHash(value.value);
}
/// Borrow a UTF-8 character interval; callers account for its linear work.
fn textSlice(text: []const u8, begin: usize, end: usize) ![]const u8 {
    var iterator = (std.unicode.Utf8View.init(text) catch return error.SqlTypeMismatch).iterator();
    for (0..begin) |_| _ = iterator.nextCodepointSlice();
    const offset = iterator.i;
    for (begin..end) |_| _ = iterator.nextCodepointSlice();
    return text[offset..iterator.i];
}

pub fn comparison(op: ast.Scalar.Binary, order: std.math.Order) Json {
    return .{ .bool = switch (op) {
        .eq => order == .eq,
        .neq => order != .eq,
        .lt => order == .lt,
        .lte => order != .gt,
        .gt => order == .gt,
        .gte => order != .lt,
        else => unreachable,
    } };
}

test "SQL PostgreSQL text reference preserves Unicode slicing replacement and errors" {
    const fixture = try std.json.parseFromSlice(Json, std.testing.allocator, @embedFile("fixtures/sql_text_reference.json"), .{});
    defer fixture.deinit();
    for (fixture.value.object.get("entries").?.array.items) |case| {
        const sql = case.object.get("sql").?.string;
        var compiled = try @import("compiler.zig").compileScalar(std.testing.allocator, sql, .{});
        defer compiled.deinit();
        var program = try bind(std.testing.allocator, compiled.expression, &.{}, &.{}, .{});
        defer program.deinit();
        var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
        defer arena.deinit();
        if (case.object.get("error")) |code| {
            const expected_error = if (std.mem.eql(u8, code.string, "22011")) error.SqlSubstringError else if (std.mem.eql(u8, code.string, "54000")) error.InvalidSqlCharacterCode else error.InvalidSqlParameters;
            try std.testing.expectError(expected_error, program.evaluate(arena.allocator(), &.{}, &.{}, .{}));
            try std.testing.expectEqualStrings(code.string, @import("errors.zig").describe(expected_error).code);
        } else {
            const expected = case.object.get("value").?;
            const actual = try program.evaluate(arena.allocator(), &.{}, &.{}, .{});
            try std.testing.expectEqual(expected == .null, actual.sql_null);
            try std.testing.expectEqualStrings(try std.json.Stringify.valueAlloc(arena.allocator(), expected, .{}), try std.json.Stringify.valueAlloc(arena.allocator(), actual.value, .{}));
        }
    }
}

test "SQL PostgreSQL scalar kernels preserve JSON cardinality text casing signatures and errors" {
    try checkScalarKernelReference(@embedFile("fixtures/sql_scalar_kernel_reference.json"));
}

test "SQL PostgreSQL JSON path extraction preserves JSON null strict arguments and signatures" {
    try checkScalarKernelReference(@embedFile("fixtures/sql_json_path_reference.json"));
}

test "SQL PostgreSQL JSON path operators preserve typed paths comparison inputs and precedence" {
    try checkScalarKernelReference(@embedFile("fixtures/sql_json_path_operator_reference.json"));
}

fn checkScalarKernelReference(bytes: []const u8) !void {
    const a = std.testing.allocator;
    const Golden = struct { entries: []const struct { sql: []const u8, value: Json = .null, sql_null: ?bool = null, oid: ?u32 = null, @"error": ?[]const u8 = null } };
    const fixture = try record_reader.parseFromSlice(Golden, a, bytes, .{ .ignore_unknown_fields = true });
    defer fixture.deinit();
    for (fixture.value.entries) |case| {
        errdefer std.debug.print("scalar kernel fixture: {s}\n", .{case.sql});
        var compiled = @import("compiler.zig").compileScalar(a, case.sql, .{}) catch |err| {
            try std.testing.expectEqualStrings(case.@"error" orelse return err, @import("errors.zig").describe(err).code);
            continue;
        };
        defer compiled.deinit();
        var program = bind(a, compiled.expression, &.{}, &.{}, .{}) catch |err| {
            try std.testing.expectEqualStrings(case.@"error" orelse return err, @import("errors.zig").describe(err).code);
            continue;
        };
        defer program.deinit();
        var arena = std.heap.ArenaAllocator.init(a);
        defer arena.deinit();
        const actual = program.evaluate(arena.allocator(), &.{}, &.{}, .{}) catch |err| {
            try std.testing.expectEqualStrings(case.@"error" orelse return err, @import("errors.zig").describe(err).code);
            continue;
        };
        try std.testing.expect(case.@"error" == null);
        const actual_kind = program.output_type.kind orelse {
            std.debug.print("scalar kernel missing result identity: {s}\n", .{case.sql});
            return error.MissingScalarResultIdentity;
        };
        // Scalar kinds have canonical defaults; explicit widths/identities
        // override them. Exercise the same distinction as public descriptors.
        const actual_type = program.output_type.element_type orelse try arrayElementType(actual_kind);
        try std.testing.expectEqual(switch (case.oid.?) {
            16 => arrays.ElementType.boolean,
            23 => arrays.ElementType.int32,
            25 => .text,
            3802 => .jsonb,
            else => return error.UnexpectedScalarKernelResultType,
        }, actual_type);
        try std.testing.expectEqual(case.sql_null orelse (case.value == .null), actual.sql_null);
        try std.testing.expectEqualStrings(try std.json.Stringify.valueAlloc(arena.allocator(), case.value, .{}), try std.json.Stringify.valueAlloc(arena.allocator(), actual.value, .{}));
    }
}

test "SQL JSON path extraction borrows immutable values without allocations and shares work limits" {
    const a = std.testing.allocator;
    for ([_][]const u8{ "jsonb_extract_path(doc, 'a', ' 1')", "doc #> '{a,1}'" }) |sql| {
        var compiled = try @import("compiler.zig").compileScalar(a, sql, .{});
        defer compiled.deinit();
        var program = try bind(a, compiled.expression, &.{.{ .name = "doc", .type = .json, .element_type = .jsonb }}, &.{}, .{});
        defer program.deinit();
        const document = try std.json.parseFromSlice(Json, a, "{\"a\":[0,\"borrowed\"]}", .{});
        defer document.deinit();
        const source = document.value.object.get("a").?.array.items[1].string;
        var no_memory = std.heap.FixedBufferAllocator.init(&.{});
        for (0..1000) |_| {
            const result = try program.evaluate(no_memory.allocator(), &.{Datum.json(document.value)}, &.{}, .{ .steps = 32 });
            try std.testing.expect(!result.sql_null);
            try std.testing.expectEqualStrings("borrowed", result.value.string);
            try std.testing.expect(result.value.string.ptr == source.ptr);
        }
        try std.testing.expectEqual(@as(usize, 0), no_memory.end_index);
        try std.testing.expectError(error.SqlProgramLimitExceeded, program.evaluate(no_memory.allocator(), &.{Datum.json(document.value)}, &.{}, .{ .steps = 3 }));
    }
}

test "SQL JSON path parameters infer text arrays and reuse owned frames without row allocations" {
    const a = std.testing.allocator;
    var compiled = try @import("compiler.zig").compileScalar(a, "$1 #>> $2", .{});
    defer compiled.deinit();
    var program = try bindTyped(a, compiled.expression, &.{}, &.{}, .{});
    defer program.deinit();
    try std.testing.expectEqual(ast.ColumnType.json, program.parameter_descriptors[0].kind.?);
    try std.testing.expectEqual(ast.ColumnType.array, program.parameter_descriptors[1].kind.?);
    try std.testing.expectEqual(arrays.ElementType.text, program.parameter_descriptors[1].element_type.?);
    const json = try std.json.parseFromSlice(Json, a, "{\"a\":[1,\"borrowed\"]}", .{});
    defer json.deinit();
    const Frame = @import("parameter_frame.zig").Frame;
    const input = try a.dupe(u8, "[-1:0][2:2]={{a},{-1}}");
    defer a.free(input);
    var frame = try Frame.prepare(a, program.parameter_descriptors, &.{ .{ .datum = Datum.json(json.value) }, .{ .text = input } }, .{});
    defer frame.deinit();
    @memset(input, 0);
    const prepared = try program.bindParameters(&frame);
    const source = frame.values[0].value.object.get("a").?.array.items[1].string;
    var none = std.heap.FixedBufferAllocator.init(&.{});
    const start = std.Io.Clock.now(.awake, std.testing.io).nanoseconds;
    for (0..10000) |_| {
        const result = try prepared.evaluate(none.allocator(), &.{}, .{});
        try std.testing.expect(!result.sql_null);
        try std.testing.expectEqualStrings("borrowed", result.value.string);
        try std.testing.expect(result.value.string.ptr == source.ptr);
    }
    try std.testing.expectEqual(@as(usize, 0), none.end_index);
    try std.testing.expectError(error.SqlProgramLimitExceeded, prepared.evaluate(none.allocator(), &.{}, .{ .steps = 3 }));
    var null_frame = try Frame.prepare(a, program.parameter_descriptors, &.{ .{ .datum = Datum.json(json.value) }, .sql_null }, .{});
    defer null_frame.deinit();
    const null_prepared = try program.bindParameters(&null_frame);
    try std.testing.expect((try null_prepared.evaluate(none.allocator(), &.{}, .{})).sql_null);
    std.debug.print("SQL JSON path parameters: rows=10000 decode_count=1 scratch_bytes=0 elapsed_ns={}\n", .{std.Io.Clock.now(.awake, std.testing.io).nanoseconds - start});
}

test "SQL JSON comparison prepares unknown input literals once without row allocations" {
    const a = std.testing.allocator;
    var compiled = try @import("compiler.zig").compileScalar(a, "jsonb_extract_path(doc,'a') = '[\"rated\"]'", .{});
    defer compiled.deinit();
    var program = try bind(a, compiled.expression, &.{.{ .name = "doc", .type = .json, .element_type = .jsonb }}, &.{}, .{});
    defer program.deinit();
    try std.testing.expectEqual(@as(usize, 1), program.constant_inputs.count());
    const document = try std.json.parseFromSlice(Json, a, "{\"a\":[\"rated\"]}", .{});
    defer document.deinit();
    var none = std.heap.FixedBufferAllocator.init(&.{});
    for (0..10000) |_| {
        const result = try program.evaluate(none.allocator(), &.{Datum.json(document.value)}, &.{}, .{});
        try std.testing.expect(!result.sql_null and result.value.bool);
    }
    try std.testing.expectEqual(@as(usize, 0), none.end_index);
}

test "SQL JSON cardinality reads parsed arrays without allocation or element work" {
    const a = std.testing.allocator;
    var compiled = try @import("compiler.zig").compileScalar(a, "jsonb_array_length(doc)", .{});
    defer compiled.deinit();
    var program = try bind(a, compiled.expression, &.{.{ .name = "doc", .type = .json, .element_type = .jsonb }}, &.{}, .{});
    defer program.deinit();
    var cells: [16 * 1024]Json = @splat(.null);
    const input = Datum.json(.{ .array = .fromOwnedSlice(a, &cells) });
    var none = std.heap.FixedBufferAllocator.init(&.{});
    for (0..10000) |_| {
        const result = try program.evaluate(none.allocator(), &.{input}, &.{}, .{ .steps = 16 });
        try std.testing.expectEqual(@as(i64, cells.len), result.value.integer);
    }
    try std.testing.expectEqual(@as(usize, 0), none.end_index);
    const missing = try program.evaluate(none.allocator(), &.{.{}}, &.{}, .{});
    try std.testing.expect(missing.sql_null);
    try std.testing.expectError(error.InvalidSqlParameters, program.evaluate(none.allocator(), &.{Datum.json(.null)}, &.{}, .{}));
}

test "SQL initcap uses one bounded output allocation with cancellation and OOM cleanup" {
    const a = std.testing.allocator;
    var compiled = try @import("compiler.zig").compileScalar(a, "initcap(s)", .{});
    defer compiled.deinit();
    var program = try bind(a, compiled.expression, &.{.{ .name = "s", .type = .string }}, &.{}, .{});
    defer program.deinit();
    const input = "hELLO 1FOO éABC";
    var bytes: [input.len]u8 = undefined;
    var output = std.heap.FixedBufferAllocator.init(&bytes);
    const result = try program.evaluate(output.allocator(), &.{Datum.json(.{ .string = input })}, &.{}, .{});
    try std.testing.expectEqualStrings("Hello 1foo éAbc", result.value.string);
    try std.testing.expectEqual(input.len, output.end_index);
    var none = std.heap.FixedBufferAllocator.init(&.{});
    try std.testing.expectError(error.OutOfMemory, program.evaluate(none.allocator(), &.{Datum.json(.{ .string = input })}, &.{}, .{}));
    try std.testing.expectError(error.SqlProgramLimitExceeded, program.evaluate(none.allocator(), &.{Datum.json(.{ .string = input })}, &.{}, .{ .output_bytes = input.len - 1 }));
    const Control = struct {
        calls: usize = 0,
        fn check(raw: ?*anyopaque) !void {
            const self: *@This() = @ptrCast(@alignCast(raw.?));
            self.calls += 1;
            if (self.calls == 2) return error.QueryCanceled;
        }
    };
    const wide: [4096]u8 = @splat('A');
    var control: Control = .{};
    // Use the leak-checking allocator directly: cancellation must release the
    // unpublished output rather than relying on an arena being discarded.
    try std.testing.expectError(error.QueryCanceled, program.evaluate(a, &.{Datum.json(.{ .string = &wide })}, &.{}, .{ .checkpoint = Control.check, .checkpoint_context = &control }));
    try std.testing.expectEqual(@as(usize, 2), control.calls);
    const Harness = struct {
        fn run(alloc: Allocator) !void {
            var expression = try @import("compiler.zig").compileScalar(alloc, "initcap($1)", .{});
            defer expression.deinit();
            var bound = try bind(alloc, expression.expression, &.{}, &.{}, .{});
            defer bound.deinit();
            const value = try bound.evaluate(alloc, &.{}, &.{.{ .string = "héLLO😀wORLD" }}, .{});
            defer alloc.free(value.value.string);
            try std.testing.expectEqualStrings("HéLlo😀World", value.value.string);
        }
    };
    try @import("antfly_platform").allocator.checkAllAllocationFailures(a, Harness.run, .{});
}

test "SQL literal replacement shares invocation admission and borrows unchanged rows" {
    const a = std.testing.allocator;
    var compiled = try @import("compiler.zig").compileScalar(a, "replace(s,$1,$2)", .{});
    defer compiled.deinit();
    var program = try bind(a, compiled.expression, &.{.{ .name = "s", .type = .string }}, &.{}, .{});
    defer program.deinit();
    var none = std.heap.FixedBufferAllocator.init(&.{});
    const text = "aaaaaaaaaaaaaaaa";
    // Output size remains admitted even when its bytes borrow the input.
    const unchanged = try program.evaluate(none.allocator(), &.{Datum.json(.{ .string = text })}, &.{ .{ .string = "aaab" }, .{ .string = "wider" } }, .{ .output_bytes = text.len });
    try std.testing.expectEqual(@intFromPtr(text.ptr), @intFromPtr(unchanged.value.string.ptr));
    try std.testing.expectError(error.SqlProgramLimitExceeded, program.evaluate(a, &.{Datum.json(.{ .string = text })}, &.{ .{ .string = "aaab" }, .{ .string = "wider" } }, .{ .steps = 10 }));
    try std.testing.expectError(error.SqlProgramLimitExceeded, program.evaluate(a, &.{Datum.json(.{ .string = "aaaa" })}, &.{ .{ .string = "a" }, .{ .string = "wide" } }, .{ .output_bytes = 15 }));
    var exact: [16]u8 = undefined;
    var memory = std.heap.FixedBufferAllocator.init(&exact);
    const changed = try program.evaluate(memory.allocator(), &.{Datum.json(.{ .string = "aaaa" })}, &.{ .{ .string = "a" }, .{ .string = "wide" } }, .{ .output_bytes = 16 });
    try std.testing.expectEqualStrings("widewidewidewide", changed.value.string);
}

test "SQL affix and digest kernels bound work allocations and cancellation" {
    const a = std.testing.allocator;
    const input: [4096]u8 = @splat('a');
    var none = std.heap.FixedBufferAllocator.init(&.{});
    for ([_][]const u8{"starts_with(s,$1)"}) |sql| {
        var compiled = try @import("compiler.zig").compileScalar(a, sql, .{});
        defer compiled.deinit();
        var program = try bind(a, compiled.expression, &.{.{ .name = "s", .type = .string }}, &.{}, .{});
        defer program.deinit();
        // No scratch/output allocation, even for a long equal affix.
        const result = try program.evaluate(none.allocator(), &.{Datum.json(.{ .string = &input })}, &.{.{ .string = &input }}, .{ .steps = 8192 });
        try std.testing.expect(result.value.bool);
        try std.testing.expectError(error.SqlProgramLimitExceeded, program.evaluate(none.allocator(), &.{Datum.json(.{ .string = &input })}, &.{.{ .string = &input }}, .{ .steps = 128 }));
        // A tiny prefix must not scan or charge the unrelated large tail.
        const short = try program.evaluate(none.allocator(), &.{Datum.json(.{ .string = &input })}, &.{.{ .string = "a" }}, .{ .steps = 16 });
        try std.testing.expect(short.value.bool);
    }
    var compiled = try @import("compiler.zig").compileScalar(a, "md5(s)", .{});
    defer compiled.deinit();
    var program = try bind(a, compiled.expression, &.{.{ .name = "s", .type = .string }}, &.{}, .{});
    defer program.deinit();
    var memory: [32]u8 = undefined;
    var exact = std.heap.FixedBufferAllocator.init(&memory);
    const result = try program.evaluate(exact.allocator(), &.{Datum.json(.{ .string = "abc" })}, &.{}, .{});
    try std.testing.expectEqualStrings("900150983cd24fb0d6963f7d28e17f72", result.value.string);
    try std.testing.expectError(error.OutOfMemory, program.evaluate(none.allocator(), &.{Datum.json(.{ .string = "abc" })}, &.{}, .{}));
    try std.testing.expectError(error.SqlProgramLimitExceeded, program.evaluate(none.allocator(), &.{Datum.json(.{ .string = &input })}, &.{}, .{ .steps = 128 }));
    try std.testing.expectError(error.SqlProgramLimitExceeded, program.evaluate(none.allocator(), &.{Datum.json(.{ .string = "abc" })}, &.{}, .{ .output_bytes = 31 }));
    const Control = struct {
        calls: usize = 0,
        fn check(raw: ?*anyopaque) !void {
            const self: *@This() = @ptrCast(@alignCast(raw.?));
            self.calls += 1;
            if (self.calls == 2) return error.QueryCanceled;
        }
    };
    var control: Control = .{};
    try std.testing.expectError(error.QueryCanceled, program.evaluate(a, &.{Datum.json(.{ .string = &input })}, &.{}, .{ .checkpoint = Control.check, .checkpoint_context = &control }));
    try std.testing.expectEqual(@as(usize, 2), control.calls);
}

test "SQL digest scaling retains constant output space and cleans allocation failures" {
    const a = std.testing.allocator;
    var compiled = try @import("compiler.zig").compileScalar(a, "md5(s)", .{});
    defer compiled.deinit();
    var program = try bind(a, compiled.expression, &.{.{ .name = "s", .type = .string }}, &.{}, .{});
    defer program.deinit();
    const input: [16384]u8 = @splat('a');
    for ([_]usize{ 4096, 16384 }) |length| {
        var memory: [32]u8 = undefined;
        var exact = std.heap.FixedBufferAllocator.init(&memory);
        // Fourfold subject growth admits exactly linear hashing work and no
        // larger scratch/output allocation. This is not a latency benchmark.
        const result = try program.evaluate(exact.allocator(), &.{Datum.json(.{ .string = input[0..length] })}, &.{}, .{ .steps = length + 128 });
        try std.testing.expectEqual(@as(usize, 32), result.value.string.len);
    }
    const Harness = struct {
        fn run(alloc: Allocator) !void {
            var expression = try @import("compiler.zig").compileScalar(alloc, "md5($1)", .{});
            defer expression.deinit();
            var bound = try bind(alloc, expression.expression, &.{}, &.{}, .{});
            defer bound.deinit();
            const result = try bound.evaluate(alloc, &.{}, &.{.{ .string = "héllo😀" }}, .{});
            defer alloc.free(result.value.string);
            try std.testing.expectEqualStrings("9c837c88949d76509749939beea9e092", result.value.string);
        }
    };
    try @import("antfly_platform").allocator.checkAllAllocationFailures(a, Harness.run, .{});
}

test "SQL UTF8 text transforms bound work allocation and parameter types" {
    const Harness = struct {
        fn prepared(alloc: Allocator) !void {
            var program = blk: {
                var compiled = try @import("compiler.zig").compileScalar(alloc, "translate($1,'aé🍎','xê')", .{});
                defer compiled.deinit();
                break :blk try bind(alloc, compiled.expression, &.{}, &.{}, .{});
            };
            defer program.deinit();
            var buffer: [6]u8 = undefined;
            var output_memory = std.heap.FixedBufferAllocator.init(&buffer);
            const output = try program.evaluate(output_memory.allocator(), &.{}, &.{.{ .string = "aé🍎aé🍎" }}, .{});
            try std.testing.expectEqualStrings("xêxê", output.value.string);
        }

        fn run(alloc: Allocator) !void {
            var compiled = try @import("compiler.zig").compileScalar(alloc, "overlay(translate($1,$2,$3) placing chr(127822) from 2 for 1)", .{});
            defer compiled.deinit();
            var program = try bind(alloc, compiled.expression, &.{}, &.{}, .{});
            defer program.deinit();
            try std.testing.expectEqualSlices(?ast.ColumnType, &.{ .string, .string, .string }, program.parameter_types);
            var arena = std.heap.ArenaAllocator.init(alloc);
            defer arena.deinit();
            const parameters: []const Json = &.{ .{ .string = "abcé" }, .{ .string = "acé" }, .{ .string = "xê" } };
            const output = try program.evaluate(arena.allocator(), &.{}, parameters, .{});
            try std.testing.expectEqualStrings("x🍎ê", output.value.string);
            try std.testing.expectError(error.SqlProgramLimitExceeded, program.evaluate(arena.allocator(), &.{}, parameters, .{ .output_bytes = 1 }));
            try std.testing.expectError(error.SqlProgramLimitExceeded, program.evaluate(arena.allocator(), &.{}, parameters, .{ .pattern_steps = 1 }));
        }
    };
    try @import("antfly_platform").allocator.checkAllAllocationFailures(std.testing.allocator, Harness.run, .{});
    try @import("antfly_platform").allocator.checkAllAllocationFailures(std.testing.allocator, Harness.prepared, .{});
    for ([_][]const u8{ "left($1,2)", "right($1,-1)", "split_part($1,'🍎',-2)" }) |sql| {
        var compiled = try @import("compiler.zig").compileScalar(std.testing.allocator, sql, .{});
        defer compiled.deinit();
        var program = try bind(std.testing.allocator, compiled.expression, &.{}, &.{}, .{});
        defer program.deinit();
        var no_memory = std.heap.FixedBufferAllocator.init(&.{});
        _ = try program.evaluate(no_memory.allocator(), &.{}, &.{.{ .string = "aé🍎z" }}, .{});
    }
}

test "SQL prepared Unicode translation owns literals and avoids per row map allocation" {
    const compiler = @import("compiler.zig");
    var compiled = try compiler.compileScalar(std.testing.allocator, "translate($1,'aé🍎','xê')", .{});
    var program = bind(std.testing.allocator, compiled.expression, &.{}, &.{}, .{}) catch |err| {
        compiled.deinit();
        return err;
    };
    compiled.deinit();
    defer program.deinit();
    try std.testing.expect(program.translations.contains(program.root));
    var dynamic_compiled = try compiler.compileScalar(std.testing.allocator, "translate($1,$2,$3)", .{});
    defer dynamic_compiled.deinit();
    var dynamic = try bind(std.testing.allocator, dynamic_compiled.expression, &.{}, &.{}, .{});
    defer dynamic.deinit();
    for ([_]*const Program{ &program, &dynamic }, 0..) |bound, index| {
        var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
        defer arena.deinit();
        const parameters: []const Json = if (index == 0) &.{.{ .string = "aé🍎aé🍎" }} else &.{ .{ .string = "aé🍎aé🍎" }, .{ .string = "aé🍎" }, .{ .string = "xê" } };
        const start = std.Io.Clock.now(.awake, std.testing.io).nanoseconds;
        for (0..50000) |_| {
            const output = try bound.evaluate(arena.allocator(), &.{}, parameters, .{});
            try std.testing.expectEqualStrings("xêxê", output.value.string);
            try std.testing.expect(arena.reset(.retain_capacity));
        }
        std.debug.print("SQL translate hot loop: prepared={} rows=50000 scratch_bytes={} elapsed_ns={}\n", .{ index == 0, arena.queryCapacity(), std.Io.Clock.now(.awake, std.testing.io).nanoseconds - start });
    }
    var six_bytes: [6]u8 = undefined;
    var exact = std.heap.FixedBufferAllocator.init(&six_bytes);
    const output = try program.evaluate(exact.allocator(), &.{}, &.{.{ .string = "aé🍎aé🍎" }}, .{});
    try std.testing.expectEqualStrings("xêxê", output.value.string);
    try std.testing.expectEqual(@as(usize, 6), exact.end_index);
}

test "SQL NUMERIC JSON and text conversions never expose the typed placeholder" {
    const a = std.testing.allocator;
    const cases = [_]struct { sql: []const u8, expected: []const u8 }{
        .{ .sql = "to_jsonb('9007199254740993.1200'::numeric)", .expected = "9007199254740993.1200" },
        .{ .sql = "jsonb_build_object('n','9007199254740993.1200'::numeric)", .expected = "{\"n\":9007199254740993.1200}" },
        .{ .sql = "to_jsonb('Infinity'::numeric)", .expected = "\"Infinity\"" },
        .{ .sql = "concat('n=', '9007199254740993.1200'::numeric)", .expected = "\"n=9007199254740993.1200\"" },
        .{ .sql = "concat_ws(':','n','9007199254740993.1200'::numeric)", .expected = "\"n:9007199254740993.1200\"" },
        .{ .sql = "'32767.4'::numeric::smallint", .expected = "32767" },
    };
    for (cases) |case| {
        var compiled = try @import("compiler.zig").compileScalar(a, case.sql, .{});
        defer compiled.deinit();
        var program = try bindTyped(a, compiled.expression, &.{}, &.{}, .{});
        defer program.deinit();
        var arena = std.heap.ArenaAllocator.init(a);
        defer arena.deinit();
        const output = try program.evaluate(arena.allocator(), &.{}, &.{}, .{});
        try std.testing.expect(output.numeric == null and !output.sql_null);
        const encoded = try std.json.Stringify.valueAlloc(arena.allocator(), output.value, .{});
        try std.testing.expectEqualStrings(case.expected, encoded);
    }
}

test "SQL NUMERIC mixed comparisons and common expressions match PostgreSQL promotion" {
    const Harness = struct {
        fn run(a: Allocator) !void {
            const cases = [_]struct { sql: []const u8, expected: bool }{
                .{ .sql = "'2.0000001'::numeric = '2'::real", .expected = false },
                .{ .sql = "'9007199254740993'::numeric = '9007199254740992'::double precision", .expected = true },
                .{ .sql = "'2.0000001'::numeric = 2", .expected = false },
                .{ .sql = "'2.0000001'::numeric IN ('2'::real)", .expected = false },
                .{ .sql = "'2.0000001'::numeric IN ('2'::real,'3'::real)", .expected = false },
                .{ .sql = "CASE WHEN true THEN '2.0000001'::numeric ELSE '2'::real END = '2'::real", .expected = true },
                .{ .sql = "coalesce('2.0000001'::numeric,'2'::real) = '2'::real", .expected = true },
            };
            for (cases) |case| {
                var compiled = try @import("compiler.zig").compileScalar(a, case.sql, .{});
                defer compiled.deinit();
                var program = try bindTyped(a, compiled.expression, &.{}, &.{}, .{});
                defer program.deinit();
                var arena = std.heap.ArenaAllocator.init(a);
                defer arena.deinit();
                const output = try program.evaluate(arena.allocator(), &.{}, &.{}, .{});
                try std.testing.expect(!output.sql_null and output.value == .bool);
                try std.testing.expectEqual(case.expected, output.value.bool);
            }
        }
    };
    try Harness.run(std.testing.allocator);
    try @import("antfly_platform").allocator.checkAllAllocationFailures(std.testing.allocator, Harness.run, .{});
}

test "SQL NUMERIC scalar operators retain exact values and scale" {
    const a = std.testing.allocator;
    const cases = [_]struct { sql: []const u8, expected: []const u8 }{
        .{ .sql = "'9007199254740993.1200'::numeric + 1", .expected = "9007199254740994.1200" },
        .{ .sql = "'9007199254740993.1200'::numeric - 1", .expected = "9007199254740992.1200" },
        .{ .sql = "'1'::numeric / '3'::numeric", .expected = "0.33333333333333333333" },
        .{ .sql = "'1.20'::numeric * '2.30'::numeric", .expected = "2.7600" },
        .{ .sql = "'-5.50'::numeric % '2'::numeric", .expected = "-1.50" },
        .{ .sql = "-'9007199254740993.1200'::numeric", .expected = "-9007199254740993.1200" },
    };
    for (cases) |case| {
        var compiled = try @import("compiler.zig").compileScalar(a, case.sql, .{});
        defer compiled.deinit();
        var program = try bindTyped(a, compiled.expression, &.{}, &.{}, .{});
        defer program.deinit();
        var arena = std.heap.ArenaAllocator.init(a);
        defer arena.deinit();
        const output = try program.evaluate(arena.allocator(), &.{}, &.{}, .{});
        try std.testing.expect(!output.sql_null and output.numeric != null);
        var context: @import("numeric/value.zig").Context = .{ .alloc = arena.allocator() };
        try std.testing.expectEqualStrings(case.expected, try @import("numeric/value.zig").format(&context, output.numeric.?.*));
    }
}

test "SQL NUMERIC square root retains domain diagnostics strict nulls and request cancellation" {
    const a = std.testing.allocator;
    const Harness = struct {
        fn run(sql: []const u8) !void {
            var compiled = try @import("compiler.zig").compileScalar(std.testing.allocator, sql, .{});
            defer compiled.deinit();
            var program = try bind(std.testing.allocator, compiled.expression, &.{}, &.{}, .{});
            defer program.deinit();
            var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
            defer arena.deinit();
            _ = try program.evaluate(arena.allocator(), &.{}, &.{}, .{});
        }
    };
    for ([_]struct { sql: []const u8, err: anyerror, code: []const u8 }{
        .{ .sql = "sqrt(-1.0)", .err = error.SqlInvalidPowerArgument, .code = "2201F" },
        .{ .sql = "sqrt('-Infinity'::numeric)", .err = error.SqlInvalidPowerArgument, .code = "2201F" },
        .{ .sql = "sqrt(-1)", .err = error.SqlInvalidPowerArgument, .code = "2201F" },
        .{ .sql = "sqrt('1'::text)", .err = error.SqlUndefinedFunction, .code = "42883" },
        .{ .sql = "sqrt(true)", .err = error.SqlUndefinedFunction, .code = "42883" },
        .{ .sql = "sqrt(ARRAY[1])", .err = error.SqlUndefinedFunction, .code = "42883" },
        .{ .sql = "sqrt('bad')", .err = error.SqlInvalidTextRepresentation, .code = "22P02" },
    }) |case| {
        try std.testing.expectError(case.err, Harness.run(case.sql));
        try std.testing.expectEqualStrings(case.code, @import("errors.zig").describe(case.err).code);
    }
    for ([_][]const u8{ "sqrt(NULL)", "sqrt(NULL::numeric)" }) |sql| try Harness.run(sql);
    for ([_][]const u8{
        "CASE WHEN false THEN ARRAY[sqrt(-1.0)] ELSE ARRAY[2.0] END",
        "COALESCE(ARRAY[2.0], ARRAY[sqrt(-1.0)])",
    }) |sql| try Harness.run(sql);
    var compiled = try @import("compiler.zig").compileScalar(a, "sqrt(n)", .{});
    defer compiled.deinit();
    var program = try bind(a, compiled.expression, &.{.{ .name = "n", .type = .number, .element_type = .numeric }}, &.{}, .{});
    defer program.deinit();
    const exact = @import("numeric/value.zig");
    var context: exact.Context = .{ .alloc = a };
    var number = try exact.parse(&context, "2");
    defer number.deinit();
    const Control = struct {
        calls: usize = 0,
        fn check(raw: ?*anyopaque) !void {
            const self: *@This() = @ptrCast(@alignCast(raw.?));
            self.calls += 1;
            if (self.calls == 2) return error.QueryCanceled;
        }
    };
    var control: Control = .{};
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const cells = [_]Datum{Datum.typedNumeric(&number.value)};
    try std.testing.expectError(error.QueryCanceled, program.evaluate(arena.allocator(), &cells, &.{}, .{ .checkpoint = Control.check, .checkpoint_context = &control }));
    try std.testing.expectEqual(@as(usize, 2), control.calls);
    try std.testing.expectError(error.SqlProgramLimitExceeded, program.evaluate(arena.allocator(), &cells, &.{}, .{ .steps = 20 }));
    try std.testing.expectError(error.SqlProgramLimitExceeded, program.evaluate(arena.allocator(), &cells, &.{}, .{ .output_bytes = 2 }));
    const result = try program.evaluate(arena.allocator(), &cells, &.{}, .{});
    const text = try exact.format(&context, result.numeric.?.*);
    defer a.free(text);
    try std.testing.expectEqualStrings("1.414213562373095", text);
}

test "SQL shared numeric functions preserve PostgreSQL overloads values NULLs and selected errors" {
    const a = std.testing.allocator;
    const Entry = struct { domain: enum { numeric, float64 }, input: ?[]const u8, sql: []const u8, expected: ?[]const u8, sqlstate: ?[]const u8 };
    const Strict = struct { sql: []const u8, sqlstate: []const u8 };
    const fixture = try std.json.parseFromSlice(struct { entries: []const Entry, strict_errors: []const Strict }, a, @embedFile("fixtures/sql_numeric_functions_reference.json"), .{ .ignore_unknown_fields = true });
    defer fixture.deinit();
    try std.testing.expectEqual(@as(usize, 210), fixture.value.entries.len);
    for (fixture.value.entries) |entry| {
        errdefer std.debug.print("numeric function SQL oracle: {s}\n", .{entry.sql});
        var compiled = try @import("compiler.zig").compileScalar(a, entry.sql, .{});
        defer compiled.deinit();
        var program = try bind(a, compiled.expression, &.{}, &.{.string}, .{});
        defer program.deinit();
        var arena = std.heap.ArenaAllocator.init(a);
        defer arena.deinit();
        const result = program.evaluate(arena.allocator(), &.{}, &.{if (entry.input) |input| .{ .string = input } else .null}, .{}) catch |err| {
            try std.testing.expectEqualStrings(entry.sqlstate orelse return err, @import("errors.zig").describe(err).code);
            continue;
        };
        try std.testing.expect(entry.sqlstate == null);
        try std.testing.expectEqual(entry.expected == null, result.sql_null);
        if (result.sql_null) continue;
        if (entry.domain == .numeric) {
            try std.testing.expectEqual(arrays.ElementType.numeric, program.output_type.element_type.?);
            var context: @import("numeric/value.zig").Context = .{ .alloc = arena.allocator() };
            try std.testing.expectEqualStrings(entry.expected.?, try @import("numeric/value.zig").format(&context, result.numeric.?.*));
        } else {
            try std.testing.expectEqual(arrays.ElementType.float64, program.output_type.element_type.?);
            var hex: [16]u8 = undefined;
            try std.testing.expectEqualStrings(entry.expected.?, try std.fmt.bufPrint(&hex, "{x:0>16}", .{@as(u64, @bitCast(result.value.float))}));
        }
    }
    try std.testing.expectEqual(@as(usize, 4), fixture.value.strict_errors.len);
    for (fixture.value.strict_errors) |entry| {
        var compiled = try @import("compiler.zig").compileScalar(a, entry.sql, .{});
        defer compiled.deinit();
        var program = try bind(a, compiled.expression, &.{}, &.{.integer}, .{});
        defer program.deinit();
        var arena = std.heap.ArenaAllocator.init(a);
        defer arena.deinit();
        _ = program.evaluate(arena.allocator(), &.{}, &.{.{ .integer = 0 }}, .{}) catch |err| {
            try std.testing.expectEqualStrings(entry.sqlstate, @import("errors.zig").describe(err).code);
            continue;
        };
        return error.TestUnexpectedResult;
    }
}

test "SQL shared numeric functions preserve PostgreSQL unary cast precedence" {
    const a = std.testing.allocator;
    const Entry = struct { sql: []const u8, expected: ?[]const u8, sqlstate: ?[]const u8 };
    const fixture = try std.json.parseFromSlice(struct { cast_precedence: []const Entry }, a, @embedFile("fixtures/sql_numeric_functions_reference.json"), .{ .ignore_unknown_fields = true });
    defer fixture.deinit();
    try std.testing.expectEqual(@as(usize, 11), fixture.value.cast_precedence.len);
    for (fixture.value.cast_precedence) |entry| {
        const sql = try std.fmt.allocPrint(a, "({s})::text", .{entry.sql});
        defer a.free(sql);
        var compiled = try @import("compiler.zig").compileScalar(a, sql, .{});
        defer compiled.deinit();
        var program = bind(a, compiled.expression, &.{}, &.{}, .{}) catch |err| {
            try std.testing.expectEqualStrings(entry.sqlstate orelse return err, @import("errors.zig").describe(err).code);
            continue;
        };
        defer program.deinit();
        var arena = std.heap.ArenaAllocator.init(a);
        defer arena.deinit();
        const result = program.evaluate(arena.allocator(), &.{}, &.{}, .{}) catch |err| {
            try std.testing.expectEqualStrings(entry.sqlstate orelse return err, @import("errors.zig").describe(err).code);
            continue;
        };
        try std.testing.expect(entry.sqlstate == null);
        try std.testing.expectEqualStrings(entry.expected.?, result.value.string);
    }
}

test "SQL NUMERIC prepared literals rounding and integer array probes require no hot allocation" {
    const a = std.testing.allocator;
    for ([_][]const u8{
        "9007199254740993.1200",
        "round(1.255, 2)",
        "sqrt(2.0)",
        "abs(-1.2300)",
        "9007199254740993.0 = ANY(ARRAY[9007199254740992,9007199254740993])",
        "-9223372036854775808.0 = ANY(ARRAY[-9223372036854775808])",
    }) |sql| {
        var compiled = try @import("compiler.zig").compileScalar(a, sql, .{});
        var program = bind(a, compiled.expression, &.{}, &.{}, .{}) catch |err| {
            compiled.deinit();
            return err;
        };
        defer program.deinit();
        compiled.deinit();
        var none = std.heap.FixedBufferAllocator.init(&.{});
        for (0..1000) |_| {
            const result = try program.evaluate(none.allocator(), &.{}, &.{}, .{});
            try std.testing.expect(!result.sql_null);
            if (result.numeric == null) try std.testing.expectEqual(true, result.value.bool);
        }
    }
}

test "SQL scalar bound programs preserve lazy truth exact integers and function semantics" {
    const cases = [_]struct { sql: []const u8, expected: []const u8 }{
        .{ .sql = "1 + 2 * 3", .expected = "7" },
        .{ .sql = "trunc(-7.9)", .expected = "-7" },
        .{ .sql = "trunc(7.9)", .expected = "7" },
        .{ .sql = "trunc(9007199254740993)", .expected = "9007199254740992" },
        .{ .sql = "trunc(NULL)", .expected = "null" },
        .{ .sql = "sign(-9223372036854775808)", .expected = "-1" },
        .{ .sql = "sign(9223372036854775807)", .expected = "1" },
        .{ .sql = "sign(-0.0)", .expected = "0" },
        .{ .sql = "sign(-0.01)", .expected = "-1" },
        .{ .sql = "sign(0.01)", .expected = "1" },
        .{ .sql = "sign(NULL)", .expected = "null" },
        .{ .sql = "-7 / 2", .expected = "-3" },
        .{ .sql = "NULL AND FALSE", .expected = "false" },
        .{ .sql = "NULL OR TRUE", .expected = "true" },
        .{ .sql = "NULL OR FALSE", .expected = "null" },
        .{ .sql = "FALSE AND 1 / 0 = 1", .expected = "false" },
        .{ .sql = "TRUE OR 1 / 0 = 1", .expected = "true" },
        .{ .sql = "coalesce(NULL, 7, 1 / 0)", .expected = "7" },
        .{ .sql = "CASE WHEN TRUE THEN 7 ELSE 1 / 0 END", .expected = "7" },
        .{ .sql = "CASE 2 WHEN 1 THEN 9 WHEN 2 THEN 7 END", .expected = "7" },
        .{ .sql = "9007199254740993 > 9007199254740992.0", .expected = "true" },
        .{ .sql = "NULL IS NOT DISTINCT FROM NULL", .expected = "true" },
        .{ .sql = "CAST('12' AS bigint) + 1", .expected = "13" },
        .{ .sql = "length('é🍎')", .expected = "2" },
        .{ .sql = "substring('aé🍎z', 2, 2)", .expected = "\"é🍎\"" },
        .{ .sql = "trim('éêé', 'é')", .expected = "\"ê\"" },
        .{ .sql = "ltrim('🍎x🍎', '🍎')", .expected = "\"x🍎\"" },
        .{ .sql = "rtrim('🍎x🍎', '🍎')", .expected = "\"🍎x\"" },
        .{ .sql = "trim('éé', 'é')", .expected = "\"\"" },
        .{ .sql = "replace('abcabc','b','XY')", .expected = "\"aXYcaXYc\"" },
        .{ .sql = "'héllo' LIKE 'h_llo'", .expected = "true" },
        .{ .sql = "'bot_agent' LIKE 'bot!_%' ESCAPE '!'", .expected = "true" },
        .{ .sql = "'bot_agent' NOT LIKE 'bot!_%' ESCAPE '!'", .expected = "false" },
        .{ .sql = "'BOT_agent' ILIKE 'bot!_%' ESCAPE '!'", .expected = "true" },
        .{ .sql = "'a_b' LIKE 'aé_b' ESCAPE 'é'", .expected = "true" },
        .{ .sql = "'a%b' LIKE 'a%%b' ESCAPE '%'", .expected = "true" },
        .{ .sql = "'a_b' LIKE 'a__b' ESCAPE '_'", .expected = "true" },
        .{ .sql = "'a!xb' LIKE 'a!_b' ESCAPE ''", .expected = "true" },
        .{ .sql = "'a' LIKE 'a' ESCAPE NULL", .expected = "null" },
        .{ .sql = "7 BETWEEN 2 AND 9", .expected = "true" },
        .{ .sql = "7 NOT BETWEEN 2 AND 9", .expected = "false" },
        .{ .sql = "7 IN (1, 7, NULL)", .expected = "true" },
        .{ .sql = "7 NOT IN (1, NULL)", .expected = "null" },
        .{ .sql = "'hello' NOT LIKE 'z%'", .expected = "true" },
        .{ .sql = "('{\"a\":12}'::json ->> 'a')::bigint", .expected = "12" },
        .{ .sql = "'[1,2,3]'::json -> -1", .expected = "3" },
        .{ .sql = "'2024-02-29'::datetime", .expected = "\"2024-02-29T00:00:00.000000000Z\"" },
        .{ .sql = "date_part('year', '2024-02-29'::datetime)", .expected = "2024" },
        .{ .sql = "date_bin('5m', '2026-11-06T12:07:30+01:00'::datetime, '1970-01-01T00:02:00Z'::datetime)", .expected = "\"2026-11-06T11:07:00.000000000Z\"" },
        .{ .sql = "date_trunc('month', '2024-02-29T13:14:15+01:00'::datetime)", .expected = "\"2024-02-01T00:00:00.000000000Z\"" },
        .{ .sql = "to_timestamp(0)", .expected = "\"1970-01-01T00:00:00.000000000Z\"" },
    };
    for (cases) |case| {
        var compiled = try @import("compiler.zig").compileScalar(std.testing.allocator, case.sql, .{});
        defer compiled.deinit();
        var program = try bind(std.testing.allocator, compiled.expression, &.{}, &.{}, .{});
        defer program.deinit();
        var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
        defer arena.deinit();
        const value = try program.evaluate(arena.allocator(), &.{}, &.{}, .{});
        if (value.temporal()) |actual| {
            const expected = try std.json.parseFromSlice(Json, arena.allocator(), case.expected, .{});
            defer expected.deinit();
            try std.testing.expectEqual(std.math.Order.eq, try @import("temporal/ops.zig").compare(actual.*, try @import("temporal/text.zig").parseInput(actual.kind(), expected.value.string)));
            continue;
        }
        var exact_context: @import("numeric/value.zig").Context = .{ .alloc = arena.allocator() };
        const logical: Json = if (value.numeric) |number| .{ .number_string = try @import("numeric/value.zig").format(&exact_context, number.*) } else value.value;
        const encoded = try std.json.Stringify.valueAlloc(arena.allocator(), logical, .{});
        try std.testing.expectEqualStrings(case.expected, encoded);
    }
}

test "SQL trunc and sign reject invalid types arity and nonfinite numeric inputs" {
    for ([_][]const u8{ "trunc('text')", "sign(TRUE)" }) |sql| {
        var compiled = try @import("compiler.zig").compileScalar(std.testing.allocator, sql, .{});
        defer compiled.deinit();
        try std.testing.expectError(error.SqlTypeMismatch, bind(std.testing.allocator, compiled.expression, &.{}, &.{}, .{}));
    }
    for ([_][]const u8{ "trunc(1, 2, 3)", "sign()" }) |sql| {
        var compiled = try @import("compiler.zig").compileScalar(std.testing.allocator, sql, .{});
        defer compiled.deinit();
        try std.testing.expectError(error.InvalidSqlParameters, bind(std.testing.allocator, compiled.expression, &.{}, &.{}, .{}));
    }
    var compiled = try @import("compiler.zig").compileScalar(std.testing.allocator, "sign($1)", .{});
    defer compiled.deinit();
    var program = try bind(std.testing.allocator, compiled.expression, &.{}, &.{.number}, .{});
    defer program.deinit();
    for ([_]f64{ std.math.inf(f64), std.math.nan(f64) }) |value| {
        try std.testing.expectError(error.SqlNumericOutOfRange, program.evaluate(std.testing.allocator, &.{}, &.{.{ .float = value }}, .{}));
    }
}

test "SQL scalar binding resolves ordinals and parameter types once" {
    var compiled = try @import("compiler.zig").compileScalar(std.testing.allocator, "price * $1 + 2", .{});
    defer compiled.deinit();
    var program = try bind(std.testing.allocator, compiled.expression, &.{.{ .name = "price", .type = .integer, .nullable = false }}, &.{}, .{});
    defer program.deinit();
    try std.testing.expectEqual(ast.ColumnType.integer, program.parameter_types[0].?);
    try std.testing.expectEqualSlices(u32, &.{0}, program.required_columns);
    try std.testing.expectEqual(@as(i64, 23), (try program.evaluate(std.testing.allocator, &.{Datum.json(.{ .integer = 7 })}, &.{.{ .integer = 3 }}, .{})).value.integer);
    try std.testing.expectError(error.SqlNumericOutOfRange, program.evaluate(std.testing.allocator, &.{Datum.json(.{ .integer = std.math.maxInt(i64) })}, &.{.{ .integer = 3 }}, .{}));
    try std.testing.expectError(error.SqlProgramLimitExceeded, program.evaluate(std.testing.allocator, &.{Datum.json(.{ .integer = 7 })}, &.{.{ .integer = 3 }}, .{ .steps = 1 }));
}

test "SQL UUID comparison and cast canonicalize typed literals and parameters" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const alloc = arena.allocator();
    const canonical = "a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11";
    var comparison_expr = try @import("compiler.zig").compileScalar(std.testing.allocator, "id = 'A0EEBC999C0B4EF8BB6D6BB9BD380A11'", .{});
    defer comparison_expr.deinit();
    var program = try bind(std.testing.allocator, comparison_expr.expression, &.{.{ .name = "id", .type = .uuid }}, &.{}, .{});
    defer program.deinit();
    const result = try program.evaluate(alloc, &.{Datum.json(.{ .string = canonical })}, &.{}, .{});
    try std.testing.expect(result.value.bool);

    var parameter = try @import("compiler.zig").compileScalar(std.testing.allocator, "id = $1", .{});
    defer parameter.deinit();
    var bound = try bind(std.testing.allocator, parameter.expression, &.{.{ .name = "id", .type = .uuid }}, &.{}, .{});
    defer bound.deinit();
    try std.testing.expectEqual(ast.ColumnType.uuid, bound.parameter_types[0].?);
    try std.testing.expect((try bound.evaluate(alloc, &.{Datum.json(.{ .string = canonical })}, &.{.{ .string = "{A0EEBC999C0B4EF8BB6D6BB9BD380A11}" }}, .{})).value.bool);
    try std.testing.expectError(error.SqlInvalidTextRepresentation, bound.evaluate(alloc, &.{Datum.json(.{ .string = canonical })}, &.{.{ .string = "bad" }}, .{}));
    var mismatched = try @import("compiler.zig").compileScalar(std.testing.allocator, "id = label", .{});
    defer mismatched.deinit();
    try std.testing.expectError(error.SqlTypeMismatch, bind(std.testing.allocator, mismatched.expression, &.{ .{ .name = "id", .type = .uuid }, .{ .name = "label", .type = .string } }, &.{}, .{}));
    var mismatched_list = try @import("compiler.zig").compileScalar(std.testing.allocator, "id IN (label)", .{});
    defer mismatched_list.deinit();
    try std.testing.expectError(error.SqlTypeMismatch, bind(std.testing.allocator, mismatched_list.expression, &.{ .{ .name = "id", .type = .uuid }, .{ .name = "label", .type = .string } }, &.{}, .{}));
}

test "SQL discarded EXISTS projection binds parameters without retaining column dependencies" {
    var compiled = try @import("compiler.zig").compileScalar(std.testing.allocator, "concat(price / $1, lower(payload), CAST('bad' AS BIGINT))", .{});
    defer compiled.deinit();
    // Lowering constructs this helper in the IR; it is not user SQL syntax.
    const validation: ast.Scalar = .{ .call = .{ .name = "$validate", .args = compiled.expression.call.args } };
    var program = try bind(std.testing.allocator, &validation, &.{ .{ .name = "price", .type = .integer, .nullable = false }, .{ .name = "payload", .type = .string } }, &.{}, .{});
    defer program.deinit();
    try std.testing.expectEqual(ast.ColumnType.integer, program.parameter_types[0].?);
    try std.testing.expectEqual(@as(usize, 0), program.required_columns.len);
    // No row payload is needed, and a zero divisor must never be evaluated.
    try std.testing.expectEqual(@as(i64, 1), (try program.evaluate(std.testing.allocator, &.{}, &.{.{ .integer = 0 }}, .{})).value.integer);
}

test "SQL scalar JSON null remains distinct from SQL NULL through casts and lazy branches" {
    const cases = [_]struct { sql: []const u8, sql_null: bool, expected: []const u8 }{
        .{ .sql = "CAST('null' AS json)", .sql_null = false, .expected = "null" },
        .{ .sql = "CAST(NULL AS json)", .sql_null = true, .expected = "null" },
        .{ .sql = "CAST('null' AS json) IS NULL", .sql_null = false, .expected = "false" },
        .{ .sql = "CAST('null' AS json) IS DISTINCT FROM NULL", .sql_null = false, .expected = "true" },
        .{ .sql = "coalesce(CAST('null' AS json), CAST('{}' AS json))", .sql_null = false, .expected = "null" },
        .{ .sql = "CAST(CAST('null' AS json) AS text)", .sql_null = false, .expected = "\"null\"" },
        .{ .sql = "('{\"a\":null}'::json -> 'a') IS NULL", .sql_null = false, .expected = "false" },
        .{ .sql = "('{\"a\":null}'::json ->> 'a') IS NULL", .sql_null = false, .expected = "true" },
        .{ .sql = "('{\"a\":null}'::json -> 'missing') IS NULL", .sql_null = false, .expected = "true" },
    };
    for (cases) |case| {
        var compiled = try @import("compiler.zig").compileScalar(std.testing.allocator, case.sql, .{});
        defer compiled.deinit();
        var program = try bind(std.testing.allocator, compiled.expression, &.{}, &.{}, .{});
        defer program.deinit();
        var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
        defer arena.deinit();
        const value = try program.evaluate(arena.allocator(), &.{}, &.{}, .{});
        try std.testing.expectEqual(case.sql_null, value.sql_null);
        try std.testing.expectEqualStrings(case.expected, try std.json.Stringify.valueAlloc(arena.allocator(), value.value, .{}));
    }
}

test "SQL scalar parameter constraints remain unknown until shared statement context resolves them" {
    var projected = try @import("compiler.zig").compileScalar(std.testing.allocator, "$1", .{});
    defer projected.deinit();
    var arithmetic_expression = try @import("compiler.zig").compileScalar(std.testing.allocator, "$1 + 2", .{});
    defer arithmetic_expression.deinit();
    var parameters: [1]?ast.ColumnType = .{null};
    try std.testing.expect(!try inferParameters(std.testing.allocator, projected.expression, &.{}, &parameters, null, .{}));
    try std.testing.expectEqual(@as(?ast.ColumnType, null), parameters[0]);
    try std.testing.expect(try inferParameters(std.testing.allocator, arithmetic_expression.expression, &.{}, &parameters, null, .{}));
    var program = try bind(std.testing.allocator, projected.expression, &.{}, &parameters, .{});
    defer program.deinit();
    try std.testing.expectEqual(ast.ColumnType.integer, program.output_type.kind.?);
    try std.testing.expectEqual(@as(i64, 3), (try program.evaluate(std.testing.allocator, &.{}, &.{.{ .integer = 3 }}, .{})).value.integer);
    var chain = try @import("compiler.zig").compileScalar(std.testing.allocator, "$1 = $2 AND $2 > 3", .{});
    defer chain.deinit();
    var chain_parameters: [2]?ast.ColumnType = .{ null, null };
    _ = try inferParameters(std.testing.allocator, chain.expression, &.{}, &chain_parameters, .boolean, .{});
    _ = try inferParameters(std.testing.allocator, chain.expression, &.{}, &chain_parameters, .boolean, .{});
    try std.testing.expectEqualSlices(?ast.ColumnType, &.{ .integer, .integer }, &chain_parameters);
}

test "SQL scalar binding and computed output clean up on allocation failures" {
    const Harness = struct {
        fn run(alloc: Allocator) !void {
            var compiled = try @import("compiler.zig").compileScalar(alloc, "CASE WHEN price > $1 THEN concat(trim('éêé', 'é'), 'null'::json) ELSE 'none' END", .{});
            defer compiled.deinit();
            var program = try bind(alloc, compiled.expression, &.{.{ .name = "price", .type = .integer }}, &.{}, .{});
            defer program.deinit();
            var arena = std.heap.ArenaAllocator.init(alloc);
            defer arena.deinit();
            const result = try program.evaluate(arena.allocator(), &.{Datum.json(.{ .integer = 9 })}, &.{.{ .integer = 2 }}, .{});
            try std.testing.expectEqualStrings("ênull", result.value.string);
        }
    };
    try @import("antfly_platform").allocator.checkAllAllocationFailures(std.testing.allocator, Harness.run, .{});
}

test "SQL scalar bound arithmetic hot loop does not allocate per row" {
    var compiled = try @import("compiler.zig").compileScalar(std.testing.allocator, "CASE WHEN price > $1 THEN price * 3 + 7 ELSE 0 END", .{});
    defer compiled.deinit();
    var program = try bind(std.testing.allocator, compiled.expression, &.{.{ .name = "price", .type = .integer }}, &.{}, .{});
    defer program.deinit();
    var no_memory = std.heap.FixedBufferAllocator.init(&.{});
    var checksum: i64 = 0;
    const start = std.Io.Clock.now(.awake, std.testing.io).nanoseconds;
    for (0..100000) |i| {
        const result = try program.evaluate(no_memory.allocator(), &.{Datum.json(.{ .integer = @intCast(i) })}, &.{.{ .integer = 100 }}, .{});
        checksum += result.value.integer;
    }
    const elapsed = std.Io.Clock.now(.awake, std.testing.io).nanoseconds - start;
    try std.testing.expectEqual(@as(i64, 15000534143), checksum);
    std.debug.print("SQL scalar hot loop: rows=100000 instructions={} allocated_bytes=0 checksum={} elapsed_ns={}\n", .{ program.instructions.len, checksum, elapsed });
}

test "SQL LIKE admits large ordinary text with an independent bounded work budget" {
    var compiled = try @import("compiler.zig").compileScalar(std.testing.allocator, "$1 ILIKE $2", .{});
    defer compiled.deinit();
    var program = try bind(std.testing.allocator, compiled.expression, &.{}, &.{ .string, .string }, .{});
    defer program.deinit();
    const text = try std.testing.allocator.alloc(u8, 64 * 1024);
    defer std.testing.allocator.free(text);
    @memset(text, 'X');
    @memcpy(text[text.len - 6 ..], "needle");
    for ([_][]const u8{ "%NEEDLE", "%NEEDLE%", "%absent%" }, [_]bool{ true, true, false }) |pattern, expected| {
        const actual = try program.evaluate(std.testing.allocator, &.{}, &.{ .{ .string = text }, .{ .string = pattern } }, .{});
        try std.testing.expectEqual(expected, actual.value.bool);
    }
    try std.testing.expectError(error.SqlProgramLimitExceeded, program.evaluate(std.testing.allocator, &.{}, &.{ .{ .string = text }, .{ .string = "%absent%" } }, .{ .pattern_steps = 32 }));
}

test "SQL document and read text primitives preserve Unicode NULLs and bounded outputs" {
    for ([_][]const u8{ "concat_ws(':')", "concat()" }) |sql| {
        var invalid = try @import("compiler.zig").compileScalar(std.testing.allocator, sql, .{});
        defer invalid.deinit();
        try std.testing.expectError(error.InvalidSqlParameters, bind(std.testing.allocator, invalid.expression, &.{}, &.{}, .{}));
    }
    const cases = [_]struct { sql: []const u8, json: []const u8, sql_null: bool = false }{
        .{ .sql = "concat_ws(':','a',NULL,'',3)", .json = "\"a::3\"" },
        .{ .sql = "concat_ws(':',NULL,NULL)", .json = "\"\"" },
        .{ .sql = "concat_ws(NULL,'a')", .json = "null", .sql_null = true },
        .{ .sql = "concat_ws(':',CAST('null' AS json),'a')", .json = "\"null:a\"" },
        .{ .sql = "bit_length('é')", .json = "16" },
        .{ .sql = "lpad('é',4,'🍎x')", .json = "\"🍎x🍎é\"" },
        .{ .sql = "rpad('é',4,'🍎x')", .json = "\"é🍎x🍎\"" },
        .{ .sql = "lpad('é🍎',1,'x')", .json = "\"é\"" },
        .{ .sql = "rpad('é',3,'')", .json = "\"é\"" },
        .{ .sql = "lpad('é',3)", .json = "\"  é\"" },
        .{ .sql = "lpad('é',-1)", .json = "\"\"" },
        .{ .sql = "repeat('é🍎',2)", .json = "\"é🍎é🍎\"" },
        .{ .sql = "repeat('é',-1)", .json = "\"\"" },
        .{ .sql = "repeat('',9223372036854775807)", .json = "\"\"" },
        .{ .sql = "reverse('aé🍎')", .json = "\"🍎éa\"" },
        .{ .sql = "lpad('é',NULL)", .json = "null", .sql_null = true },
        .{ .sql = "NULL ISNULL", .json = "true" },
        .{ .sql = "NULL NOTNULL", .json = "false" },
        .{ .sql = "1 ISNULL", .json = "false" },
        .{ .sql = "NULL ISNULL AND 1 NOTNULL", .json = "true" },
        .{ .sql = "strpos('aé🍎z','🍎')", .json = "3" },
        .{ .sql = "strpos('aé','')", .json = "1" },
        .{ .sql = "strpos('aé','x')", .json = "0" },
        .{ .sql = "jsonb_typeof(CAST('null' AS json))", .json = "\"null\"" },
        .{ .sql = "jsonb_typeof(CAST(NULL AS json))", .json = "null", .sql_null = true },
        .{ .sql = "jsonb_typeof(to_jsonb(9007199254740993))", .json = "\"number\"" },
        .{ .sql = "jsonb_typeof(to_jsonb(true))", .json = "\"boolean\"" },
    };
    for (cases) |case| {
        var compiled = try @import("compiler.zig").compileScalar(std.testing.allocator, case.sql, .{});
        defer compiled.deinit();
        var program = try bind(std.testing.allocator, compiled.expression, &.{}, &.{}, .{});
        defer program.deinit();
        var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
        defer arena.deinit();
        const datum = try program.evaluate(arena.allocator(), &.{}, &.{}, .{});
        try std.testing.expectEqual(case.sql_null, datum.sql_null);
        try std.testing.expectEqualStrings(case.json, try std.json.Stringify.valueAlloc(arena.allocator(), datum.value, .{}));
    }
    var compiled = try @import("compiler.zig").compileScalar(std.testing.allocator, "concat_ws(':','long','value')", .{});
    defer compiled.deinit();
    var program = try bind(std.testing.allocator, compiled.expression, &.{}, &.{}, .{});
    defer program.deinit();
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    try std.testing.expectError(error.SqlProgramLimitExceeded, program.evaluate(arena.allocator(), &.{}, &.{}, .{ .output_bytes = 2 }));
    for ([_][]const u8{ "repeat('ab',9223372036854775807)", "lpad('é',9223372036854775807,'🍎')", "rpad('x',128,'a')", "reverse('abcdef')" }) |sql| {
        var bounded = try @import("compiler.zig").compileScalar(std.testing.allocator, sql, .{});
        defer bounded.deinit();
        var bounded_program = try bind(std.testing.allocator, bounded.expression, &.{}, &.{}, .{});
        defer bounded_program.deinit();
        try std.testing.expectError(error.SqlProgramLimitExceeded, bounded_program.evaluate(arena.allocator(), &.{}, &.{}, .{ .output_bytes = 2 }));
    }
}

test "SQL Unicode text hot loop reuses bounded output scratch" {
    var compiled = try @import("compiler.zig").compileScalar(std.testing.allocator, "rpad(reverse($1),128,'é')", .{});
    defer compiled.deinit();
    var program = try bind(std.testing.allocator, compiled.expression, &.{}, &.{.string}, .{});
    defer program.deinit();
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    var checksum: usize = 0;
    const started = std.Io.Clock.now(.awake, std.testing.io).nanoseconds;
    for (0..50000) |_| {
        if (!arena.reset(.retain_capacity)) return error.OutOfMemory;
        const value = try program.evaluate(arena.allocator(), &.{}, &.{.{ .string = "antfly 🍎" }}, .{ .output_bytes = 1024 });
        checksum += value.value.string.len;
    }
    try std.testing.expectEqual(@as(usize, 12550000), checksum);
    try std.testing.expect(arena.queryCapacity() <= 8192);
    std.debug.print("SQL Unicode text: rows=50000 scratch_bytes={d} elapsed_ns={d}\n", .{ arena.queryCapacity(), std.Io.Clock.now(.awake, std.testing.io).nanoseconds - started });
}

test "SQL JSONB casts and path text share canonical display and NULL provenance" {
    const cases = [_]struct { sql: []const u8, text: ?[]const u8 }{
        .{ .sql = "CAST('{\"zz\":1.2300e2,\"a\":[true,null]}'::jsonb AS text)", .text = "{\"a\": [true, null], \"zz\": 123.00}" },
        .{ .sql = "'{\"a\":{\"zz\":1.2300e2,\"b\":2}}'::jsonb ->> 'a'", .text = "{\"b\": 2, \"zz\": 123.00}" },
        .{ .sql = "CAST('\"text\"'::jsonb AS text)", .text = "\"text\"" },
        .{ .sql = "CAST('null'::jsonb AS text)", .text = "null" },
        .{ .sql = "CAST(NULL::jsonb AS text)", .text = null },
    };
    for (cases) |case| {
        var compiled = try @import("compiler.zig").compileScalar(std.testing.allocator, case.sql, .{});
        defer compiled.deinit();
        var program = try bind(std.testing.allocator, compiled.expression, &.{}, &.{}, .{});
        defer program.deinit();
        var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
        defer arena.deinit();
        const value = try program.evaluate(arena.allocator(), &.{}, &.{}, .{});
        try std.testing.expectEqual(case.text == null, value.sql_null);
        if (case.text) |text| try std.testing.expectEqualStrings(text, value.value.string);
    }
}

test "SQL typed JSON construction and path extraction preserve scalar and NULL provenance" {
    const cases = [_]struct { sql: []const u8, json: []const u8, sql_null: bool = false }{
        .{ .sql = "to_jsonb('wrapped')", .json = "\"wrapped\"" },
        .{ .sql = "to_jsonb(9007199254740993)", .json = "9007199254740993" },
        .{ .sql = "to_jsonb(NULL)", .json = "null", .sql_null = true },
        .{ .sql = "to_jsonb(CAST('null' AS json))", .json = "null" },
        .{ .sql = "jsonb_build_object()", .json = "{}" },
        .{ .sql = "jsonb_build_object('a',1,'b',NULL,'a',2,'json',CAST('null' AS json))", .json = "{\"a\":2,\"b\":null,\"json\":null}" },
        .{ .sql = "jsonb_extract_path_text(CAST('{\"a\":[1,\"last\"]}' AS json),'a','-1')", .json = "\"last\"" },
        .{ .sql = "jsonb_extract_path_text(CAST('{\"a\":null}' AS json),'a')", .json = "null", .sql_null = true },
        .{ .sql = "jsonb_extract_path_text(CAST('{}' AS json),'missing')", .json = "null", .sql_null = true },
        .{ .sql = "jsonb_extract_path_text(CAST('[1]' AS json),'9223372036854775807')", .json = "null", .sql_null = true },
        .{ .sql = "jsonb_extract_path_text(CAST('{\"a\":true}' AS json),'a')", .json = "\"true\"" },
        .{ .sql = "'{\"a\":[1,\"last\"]}'::jsonb #>> '{a,-1}'", .json = "\"last\"" },
        .{ .sql = "'{\"a\":null}'::jsonb #> ARRAY['a']", .json = "null" },
        .{ .sql = "'{\"a\":null}'::jsonb #>> ARRAY['a']", .json = "null", .sql_null = true },
        .{ .sql = "'true'::jsonb #> '{}'::text[]", .json = "true" },
        .{ .sql = "'true'::jsonb #>> '{}'::text[]", .json = "\"true\"" },
        .{ .sql = "'{}'::jsonb #> '{absent}'", .json = "null", .sql_null = true },
        .{ .sql = "'{\"a\":1}'::jsonb #>> ARRAY['a',NULL]", .json = "null", .sql_null = true },
        .{ .sql = "'{\"a\":1}'::jsonb #> NULL::text[]", .json = "null", .sql_null = true },
        .{ .sql = "'{\"a\":[1,2]}'::jsonb #>> '[-2:-1]={a,-1}'::text[]", .json = "\"2\"" },
    };
    for (cases) |case| {
        var compiled = try @import("compiler.zig").compileScalar(std.testing.allocator, case.sql, .{});
        defer compiled.deinit();
        var program = try bind(std.testing.allocator, compiled.expression, &.{}, &.{}, .{});
        defer program.deinit();
        var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
        defer arena.deinit();
        const actual = try program.evaluate(arena.allocator(), &.{}, &.{}, .{});
        try std.testing.expectEqual(case.sql_null, actual.sql_null);
        const expected = try std.json.parseFromSlice(Json, arena.allocator(), case.json, .{});
        defer expected.deinit();
        try std.testing.expectEqualStrings(try std.json.Stringify.valueAlloc(arena.allocator(), expected.value, .{}), try std.json.Stringify.valueAlloc(arena.allocator(), actual.value, .{}));
    }
    var compiled = try @import("compiler.zig").compileScalar(std.testing.allocator, "jsonb_build_object(NULL,1)", .{});
    defer compiled.deinit();
    var program = try bind(std.testing.allocator, compiled.expression, &.{}, &.{}, .{});
    defer program.deinit();
    try std.testing.expectError(error.InvalidSqlParameters, program.evaluate(std.testing.allocator, &.{}, &.{}, .{}));
    var bounded = try @import("compiler.zig").compileScalar(std.testing.allocator, "jsonb_build_object('large',1)", .{});
    defer bounded.deinit();
    var bounded_program = try bind(std.testing.allocator, bounded.expression, &.{}, &.{}, .{});
    defer bounded_program.deinit();
    try std.testing.expectError(error.SqlProgramLimitExceeded, bounded_program.evaluate(std.testing.allocator, &.{}, &.{}, .{ .output_bytes = 1 }));
}

test "SQL special float keys canonicalize NaN payloads without admitting JSON numbers" {
    const left = Datum.json(.{ .float = @bitCast(@as(u64, 0x7ff8000000000001)) });
    const right = Datum.json(.{ .float = @bitCast(@as(u64, 0xfff8000000000002)) });
    try std.testing.expectEqual(std.math.Order.eq, try compareDatums(left, right));
    try std.testing.expectEqual(try semanticHashDatum(left), try semanticHashDatum(right));
    try std.testing.expect((try semanticHashDatum(left)) != (try semanticHashDatum(Datum.json(.{ .float = std.math.inf(f64) }))));
    try std.testing.expectError(error.SqlNumericOutOfRange, semanticHash(left.value));
}

test "SQL strpos rejects invalid UTF8 and bounds adversarial substring work" {
    const alloc = std.testing.allocator;
    var compiled = try @import("compiler.zig").compileScalar(alloc, "strpos($1,$2)", .{});
    defer compiled.deinit();
    var program = try bind(alloc, compiled.expression, &.{}, &.{}, .{});
    defer program.deinit();
    const invalid = [_]u8{0xff};
    try std.testing.expectError(error.SqlTypeMismatch, program.evaluate(alloc, &.{}, &.{ .{ .string = &invalid }, .{ .string = "x" } }, .{}));
    try std.testing.expectError(error.SqlTypeMismatch, program.evaluate(alloc, &.{}, &.{ .{ .string = "x" }, .{ .string = &invalid } }, .{}));
    try std.testing.expectError(error.SqlProgramLimitExceeded, program.evaluate(alloc, &.{}, &.{ .{ .string = "aaaaaaaaaaaaab" }, .{ .string = "aaaaab" } }, .{ .pattern_steps = 24 }));
}

test "SQL scalar repeatability includes lazy pure programs and excludes external calls" {
    for ([_][]const u8{
        "CASE WHEN score>0 AND score IN (1,2,3) THEN abs(score) ELSE 1/(score-score) END",
        "coalesce(nullif(score,0),7)",
        "length(lower(concat('x',CAST(score AS TEXT))))",
        "ai_score('refund','Severity','[\"low\",\"high\"]','local')",
        "now()",
        "gen_random_uuid()",
        "numrange(1,2,'[)')",
    }, [_]bool{ true, true, true, false, true, false, true }) |text, expected| {
        var compiled = try @import("compiler.zig").compileScalar(std.testing.allocator, text, .{});
        defer compiled.deinit();
        var program = try bind(std.testing.allocator, compiled.expression, &.{.{ .name = "score", .type = .integer }}, &.{}, .{});
        defer program.deinit();
        try std.testing.expectEqual(expected, program.repeatable());
    }
}

test "SQL computed array scalar producers retain compact results under tight output budgets" {
    const a = std.testing.allocator;
    const repeated = try std.mem.join(a, ",", &@as([32][]const u8, @splat("n")));
    defer a.free(repeated);
    const flat = try std.fmt.allocPrint(a, "ARRAY[{s}]", .{repeated});
    defer a.free(flat);
    const nested = try std.fmt.allocPrint(a, "ARRAY[{s},{s}]", .{ flat, flat });
    defer a.free(nested);
    for ([_][]const u8{ flat, nested }) |expression| {
        var compiled = try @import("compiler.zig").compileScalar(a, expression, .{});
        defer compiled.deinit();
        var program = try bind(a, compiled.expression, &.{.{ .name = "n", .type = .integer, .element_type = .int64 }}, &.{}, .{});
        defer program.deinit();
        var arena = std.heap.ArenaAllocator.init(a);
        defer arena.deinit();
        const result = try program.evaluate(arena.allocator(), &.{Datum.json(.{ .integer = 7 })}, &.{}, .{ .output_bytes = 2048 });
        const value = result.array.?;
        try std.testing.expect(value.stored != null);
        for (0..value.cardinality()) |i| try std.testing.expectEqual(@as(i64, 7), value.flatCell(i).value.integer);
    }
    var cells: [64]Datum = @splat(Datum.json(.{ .integer = 7 }));
    cells[1] = .{};
    const source = try arrays.Value.init(.int32, &.{.{ .length = 64, .lower = -7 }}, &cells, .{});
    for ([_][]const u8{ "a::bigint[]", "array_append(a, 9)", "array_prepend(9, a)", "a || a", "array_remove(a, 999)", "array_replace(a, 7, 9)", "array_positions(a, 7)" }) |expression| {
        var compiled = try @import("compiler.zig").compileScalar(a, expression, .{});
        defer compiled.deinit();
        var program = try bind(a, compiled.expression, &.{.{ .name = "a", .type = .array, .element_type = .int32 }}, &.{}, .{});
        defer program.deinit();
        var arena = std.heap.ArenaAllocator.init(a);
        defer arena.deinit();
        const result = try program.evaluate(arena.allocator(), &.{Datum.typedArray(&source)}, &.{}, .{ .output_bytes = 2048 });
        try std.testing.expect(result.array.?.stored != null);
        _ = try result.array.?.validate(.{});
    }
}

test "SQL computed array sparse staging capacity stays inside evaluator admission without resize" {
    const a = std.testing.allocator;
    const cells: [64]Datum = @splat(.{});
    const source = try arrays.Value.init(.int32, &.{.{ .length = 64, .lower = -7 }}, &cells, .{});
    var compiled = try @import("compiler.zig").compileScalar(a, "array_append(a, NULL) || array_append(a, NULL)", .{});
    defer compiled.deinit();
    var program = try bind(a, compiled.expression, &.{.{ .name = "a", .type = .array, .element_type = .int32 }}, &.{}, .{});
    defer program.deinit();
    const results = @import("array/compact.zig").ResultBuilder;
    // Fusion removes both append buffers. Unknown prepared NULL counts still
    // retain this final buffer's dense construction capacity after compaction.
    const required = try results.allocationBytes(.int32, 130, 1);
    for ([_]bool{ false, true }) |admitted| {
        var arena = std.heap.ArenaAllocator.init(a);
        defer arena.deinit();
        var nr: @import("../storage/lite/test_allocator.zig").NoResizeAllocator = .{ .backing = arena.allocator() };
        const result = program.evaluate(nr.allocator(), &.{Datum.typedArray(&source)}, &.{}, .{ .output_bytes = required - @intFromBool(!admitted) });
        if (admitted) {
            const value = (try result).array.?;
            try std.testing.expect(value.stored != null);
            try std.testing.expectEqual(@as(usize, 130), value.cardinality());
            try std.testing.expectEqual(@as(i32, -7), value.dimensions[0].lower);
        } else try std.testing.expectError(error.SqlProgramLimitExceeded, result);
    }
}

test "SQL sparse native array scalar paths fit bounded allocator and exact output admission" {
    const a = std.testing.allocator;
    var source_arena = std.heap.ArenaAllocator.init(a);
    defer source_arena.deinit();
    var source_builder = try @import("array/compact.zig").ResultBuilder.initKnown(source_arena.allocator(), .int64, &.{.{ .length = 32768, .lower = -7 }}, 32768, 0, .{});
    var work: arrays.Budget = .{};
    for (0..32768) |_| try source_builder.append(.{}, &work);
    const source = try source_builder.finish(source_arena.allocator(), .{}, &work);
    const cases = [_]struct { expression: []const u8, count: usize, rank: usize }{
        .{ .expression = "a || a", .count = 65536, .rank = 1 },
        .{ .expression = "array_append(a, NULL)", .count = 32769, .rank = 1 },
        .{ .expression = "array_prepend(NULL, a)", .count = 32769, .rank = 1 },
        .{ .expression = "ARRAY[a,a]", .count = 65536, .rank = 2 },
        .{ .expression = "a::int4[]", .count = 32768, .rank = 1 },
        .{ .expression = "array_remove(a, 999)", .count = 32768, .rank = 1 },
        .{ .expression = "array_replace(a, NULL, NULL)", .count = 32768, .rank = 1 },
        .{ .expression = "array_replace(a, 999, NULL)", .count = 32768, .rank = 1 },
    };
    for (cases) |case| {
        var compiled = try @import("compiler.zig").compileScalar(a, case.expression, .{});
        defer compiled.deinit();
        var program = try bind(a, compiled.expression, &.{.{ .name = "a", .type = .array, .element_type = .int64 }}, &.{}, .{});
        defer program.deinit();
        var counter: @import("../storage/lite/test_allocator.zig").BudgetAllocator = .{ .backing = a, .limit = 64 * 1024 };
        {
            var arena = std.heap.ArenaAllocator.init(counter.allocator());
            defer arena.deinit();
            const value = (try program.evaluate(arena.allocator(), &.{Datum.typedArray(&source)}, &.{}, .{ .output_bytes = 64 * 1024, .steps = 1_048_576 })).array.?;
            try std.testing.expectEqual(case.count, value.cardinality());
            try std.testing.expectEqual(case.rank, value.dimensions.len);
            try std.testing.expectEqual(@as(?usize, 0), try value.knownNonNullCount());
            try std.testing.expect(value.flatCell(0).sql_null and value.flatCell(case.count - 1).sql_null);
            try std.testing.expectEqual(try value.retainedBytes(), try value.admissionBytes());
            const bounds = value.dimensions[case.rank - 1];
            try std.testing.expectEqual(@as(i32, -7), bounds.lower);
        }
        try std.testing.expectEqual(@as(usize, 0), counter.live);
        // Authentication without validation cannot supply a planning summary.
        if (std.mem.eql(u8, case.expression, "a || a")) {
            var view = source.stored.?.*;
            view.validation = null;
            var unproven = source;
            unproven.stored = &view;
            try std.testing.expectError(error.SqlProgramLimitExceeded, program.evaluate(std.testing.failing_allocator, &.{Datum.typedArray(&unproven)}, &.{}, .{ .output_bytes = 64 * 1024, .steps = 1_048_576 }));
        }
    }
}

test "SQL native text scalar producers fit bounded memory through nested arrays concat and append" {
    const a = std.testing.allocator;
    var source_arena = std.heap.ArenaAllocator.init(a);
    defer source_arena.deinit();
    const count = 8192;
    var builder = try @import("array/compact.zig").CheckedBuilder.init(source_arena.allocator(), .text, &.{.{ .length = count, .lower = -7 }}, count, count / 16, count / 16 * 5, .{});
    var work: arrays.Budget = .{};
    for (0..count) |i| try builder.appendChecked(if (i % 16 == 0) .json(.{ .string = "é☺" }) else .{}, .text, .{}, &work);
    const source = try builder.finish(source_arena.allocator(), .{});
    for ([_][]const u8{ "a || a", "ARRAY[a,a]", "array_append(a, 'é☺')", "array_prepend('é☺', a)", "array_replace(a, 'é☺', 'new')", "array_remove(a, 'é☺')" }) |expression| {
        var compiled = try @import("compiler.zig").compileScalar(a, expression, .{});
        defer compiled.deinit();
        var program = try bind(a, compiled.expression, &.{.{ .name = "a", .type = .array, .element_type = .text }}, &.{}, .{});
        defer program.deinit();
        var counter: @import("../storage/lite/test_allocator.zig").BudgetAllocator = .{ .backing = a, .limit = 128 * 1024 };
        {
            var arena = std.heap.ArenaAllocator.init(counter.allocator());
            defer arena.deinit();
            const result = (try program.evaluate(arena.allocator(), &.{Datum.typedArray(&source)}, &.{}, .{ .output_bytes = 128 * 1024 })).array.?;
            try std.testing.expect(result.stored != null);
            _ = try @import("../common/sql_array_layout.zig").View.open(.text, result.stored.?.bytes, .{});
            const bounds = result.dimensions[result.dimensions.len - 1];
            try std.testing.expectEqual(@as(i32, -7), bounds.lower);
        }
        try std.testing.expectEqual(@as(usize, 0), counter.live);
    }
}

test "SQL fused concat retains one allocation shape identity errors and bounded work" {
    const Fixture = struct {
        fn run(a: Allocator) !void {
            var source_arena = std.heap.ArenaAllocator.init(a);
            defer source_arena.deinit();
            const results = @import("array/compact.zig").ResultBuilder;
            var builder = try results.initKnown(source_arena.allocator(), .int64, &.{.{ .length = 8192 }}, 8192, 8192, .{});
            var work: arrays.Budget = .{};
            for (0..8192) |i| try builder.append(.json(.{ .integer = @intCast(i) }), &work);
            const source = try builder.finish(source_arena.allocator(), .{}, &work);
            var compiled = try @import("compiler.zig").compileScalar(a, "a || a || a || a || a || a || a || a", .{});
            defer compiled.deinit();
            var program = try bind(a, compiled.expression, &.{.{ .name = "a", .type = .array, .element_type = .int64 }}, &.{}, .{});
            defer program.deinit();
            var counter: @import("../storage/lite/test_allocator.zig").BudgetAllocator = .{ .backing = a, .limit = 1024 * 1024 };
            {
                var arena = std.heap.ArenaAllocator.init(counter.allocator());
                defer arena.deinit();
                const result = (try program.evaluate(arena.allocator(), &.{Datum.typedArray(&source)}, &.{}, .{ .output_bytes = 1024 * 1024, .steps = 131072 })).array.?;
                try std.testing.expectEqual(@as(usize, 65536), result.cardinality());
                for (0..65536) |i| try std.testing.expectEqual(@as(i64, @intCast(i % 8192)), result.flatCell(i).value.integer);
                _ = try @import("../common/sql_array_layout.zig").View.open(.int64, result.stored.?.bytes, .{});
                std.debug.print("SQL_FUSED_CONCAT cells=65536 operands=8 peak={} retained={}\n", .{ counter.peak, try result.retainedBytes() });
            }
            try std.testing.expectEqual(@as(usize, 0), counter.live);
            try std.testing.expectError(error.SqlProgramLimitExceeded, program.evaluate(std.testing.failing_allocator, &.{Datum.typedArray(&source)}, &.{}, .{ .output_bytes = 100 }));
            try std.testing.expectError(error.SqlProgramLimitExceeded, program.evaluate(std.testing.failing_allocator, &.{Datum.typedArray(&source)}, &.{}, .{ .steps = 0 }));
        }
    };
    // A separate small fixture enumerates allocation faults below; the large
    // fixture proves the allocator and explicit shared-work bounds together.
    try Fixture.run(std.testing.allocator);
}

test "SQL fused concat preserves tree errors NULL identities and modifier boundaries" {
    const a = std.testing.allocator;
    var source_arena = std.heap.ArenaAllocator.init(a);
    defer source_arena.deinit();
    const source = (try @import("array/text.zig").decodeLeaky(source_arena.allocator(), .int64, "[0:1]={1,2}", .{ .compact = true })).value;
    const incompatible = (try @import("array/text.zig").decodeLeaky(source_arena.allocator(), .int64, "[1:1][1:2]={{3,4}}", .{ .compact = true })).value;
    const cases = [_]struct { sql: []const u8, err: ?anyerror = null }{
        .{ .sql = "(a || b) || bad::int8[]", .err = error.SqlArrayConcatenationDimensions },
        .{ .sql = "bad::int8[] || (a || b)", .err = error.SqlInvalidTextRepresentation },
        .{ .sql = "NULL::int8[] || a || NULL::int8[]" },
        .{ .sql = "a || ARRAY[]::int8[] || NULL::int8[]" },
    };
    for (cases) |case| {
        var compiled = try @import("compiler.zig").compileScalar(a, case.sql, .{});
        defer compiled.deinit();
        var program = try bind(a, compiled.expression, &.{ .{ .name = "a", .type = .array, .element_type = .int64 }, .{ .name = "b", .type = .array, .element_type = .int64 }, .{ .name = "bad", .type = .string } }, &.{}, .{});
        defer program.deinit();
        if (case.err) |err| {
            try std.testing.expectError(err, program.evaluate(std.testing.failing_allocator, &.{ Datum.typedArray(&source), Datum.typedArray(&incompatible), Datum.json(.{ .string = "bad" }) }, &.{}, .{}));
        } else {
            const result = (try program.evaluate(std.testing.failing_allocator, &.{ Datum.typedArray(&source), Datum.typedArray(&incompatible), Datum.json(.{ .string = "bad" }) }, &.{}, .{})).array.?;
            try std.testing.expect(result == &source);
        }
    }
    {
        var arena = std.heap.ArenaAllocator.init(a);
        defer arena.deinit();
        const numeric_source = (try @import("array/text.zig").decodeLeaky(arena.allocator(), .numeric, "{999}", .{})).value;
        var compiled = try @import("compiler.zig").compileScalar(a, "(n || n)::numeric(2,0)[] || n || n", .{});
        defer compiled.deinit();
        var program = try bind(a, compiled.expression, &.{.{ .name = "n", .type = .array, .element_type = .numeric }}, &.{}, .{});
        defer program.deinit();
        try std.testing.expectError(error.SqlNumericOutOfRange, program.evaluate(arena.allocator(), &.{Datum.typedArray(&numeric_source)}, &.{}, .{}));
    }
    {
        var arena = std.heap.ArenaAllocator.init(a);
        defer arena.deinit();
        const text_source = (try @import("array/text.zig").decodeLeaky(arena.allocator(), .text, "{other}", .{ .compact = true })).value;
        var compiled = try @import("compiler.zig").compileScalar(a, "s::text::text[] || t || t", .{});
        defer compiled.deinit();
        var program = try bind(a, compiled.expression, &.{ .{ .name = "s", .type = .string }, .{ .name = "t", .type = .array, .element_type = .text } }, &.{}, .{});
        defer program.deinit();
        const result = (try program.evaluate(arena.allocator(), &.{ Datum.json(.{ .string = "{first}" }), Datum.typedArray(&text_source) }, &.{}, .{})).array.?;
        try std.testing.expectEqual(@as(usize, 3), result.cardinality());
        try std.testing.expectEqualStrings("first", result.flatCell(0).value.string);
        try std.testing.expectEqualStrings("other", result.flatCell(2).value.string);
    }
    {
        var arena = std.heap.ArenaAllocator.init(a);
        defer arena.deinit();
        const text_source = (try @import("array/text.zig").decodeLeaky(arena.allocator(), .text, "{other}", .{ .compact = true })).value;
        // 128 leaves exceed the fixed plan. Bounded subtrees must still fuse
        // correctly, and the ordinary parent must join their results.
        var expression: []const u8 = "t";
        for (0..7) |_| expression = try std.fmt.allocPrint(arena.allocator(), "({s} || {s})", .{ expression, expression });
        var compiled = try @import("compiler.zig").compileScalar(a, expression, .{});
        defer compiled.deinit();
        var program = try bind(a, compiled.expression, &.{.{ .name = "t", .type = .array, .element_type = .text }}, &.{}, .{});
        defer program.deinit();
        const result = (try program.evaluate(arena.allocator(), &.{Datum.typedArray(&text_source)}, &.{}, .{})).array.?;
        try std.testing.expectEqual(@as(usize, 128), result.cardinality());
        try std.testing.expectEqualStrings("other", result.flatCell(127).value.string);
        _ = try @import("../common/sql_array_layout.zig").View.open(.text, result.stored.?.bytes, .{});
    }
    const Probe = struct {
        fn run(backing: Allocator) !void {
            var arena = std.heap.ArenaAllocator.init(backing);
            defer arena.deinit();
            var compiled = try @import("compiler.zig").compileScalar(backing, "a || a || a", .{});
            defer compiled.deinit();
            var program = try bind(backing, compiled.expression, &.{.{ .name = "a", .type = .array, .element_type = .int64 }}, &.{}, .{});
            defer program.deinit();
            const cells: [32]Datum = @splat(.json(.{ .integer = 1 }));
            const source_value = try arrays.Value.init(.int64, &.{.{ .length = 32 }}, &cells, .{});
            const result = (try program.evaluate(arena.allocator(), &.{Datum.typedArray(&source_value)}, &.{}, .{})).array.?;
            try std.testing.expectEqual(@as(usize, 96), result.cardinality());
        }
    };
    try @import("antfly_platform").allocator.checkAllAllocationFailures(a, Probe.run, .{});
}

test "SQL native primitive block casts match scalar codecs across widths NULLs rounding and errors" {
    const a = std.testing.allocator;
    const kinds = [_]arrays.ElementType{ .boolean, .int16, .int32, .int64, .float32, .float64 };
    const names = [_][]const u8{ "bool", "int2", "int4", "int8", "float4", "float8" };
    for (kinds) |source_kind| for (kinds, names) |target, name| {
        if (!builtin_cast.allowed(source_kind, target)) continue;
        for (0..3) |pattern| {
            var arena = std.heap.ArenaAllocator.init(a);
            defer arena.deinit();
            const region = arena.allocator();
            const cells = try region.alloc(Datum, 129);
            var present: usize = 0;
            for (cells, 0..) |*cell, i| {
                cell.* = if (pattern == 2 or (pattern == 1 and i % 7 != 0)) .{} else .json(switch (source_kind) {
                    .boolean => .{ .bool = i % 2 == 0 },
                    .float32, .float64 => .{ .float = if (pattern == 0 and i == 127) std.math.nan(f64) else if (i == 0) -0.0 else @as(f64, @floatFromInt(@as(i64, @intCast(i)) - 64)) + 0.5 },
                    else => .{ .integer = @as(i64, @intCast(i)) - 64 },
                });
                present += @intFromBool(!cell.sql_null);
            }
            const prepared = try arrays.Value.init(source_kind, &.{.{ .length = 129, .lower = -7 }}, cells, .{});
            var builder = try @import("array/compact.zig").CheckedBuilder.init(region, source_kind, prepared.dimensions, 129, present, 0, .{});
            var work: arrays.Budget = .{};
            for (cells) |cell| try builder.appendChecked(cell, source_kind, .{}, &work);
            const native = try builder.finish(region, .{});
            const sql = try std.fmt.allocPrint(region, "a::{s}[]", .{name});
            var compiled = try @import("compiler.zig").compileScalar(a, sql, .{});
            defer compiled.deinit();
            var program = try bind(a, compiled.expression, &.{.{ .name = "a", .type = .array, .element_type = source_kind }}, &.{}, .{});
            defer program.deinit();
            const reference = program.evaluate(region, &.{Datum.typedArray(&prepared)}, &.{}, .{});
            const result = program.evaluate(region, &.{Datum.typedArray(&native)}, &.{}, .{});
            if (reference) |expected| {
                const value = try result;
                const expected_bytes = try @import("array/storage.zig").encodeAlloc(region, expected.array.?.*, .{});
                const actual = try @import("array/storage.zig").encodeAlloc(region, value.array.?.*, .{});
                try std.testing.expectEqualSlices(u8, expected_bytes, actual);
                _ = try @import("../common/sql_array_layout.zig").View.open(target, actual, .{});
            } else |err| try std.testing.expectError(err, result);
        }
    };
    // Explicit float narrowing overflow/underflow and integer narrowing.
    const edges = [_]struct { kind: arrays.ElementType, cell: Datum, sql: []const u8 }{
        .{ .kind = .int64, .cell = .json(.{ .integer = std.math.maxInt(i64) }), .sql = "a::int2[]" },
        .{ .kind = .float64, .cell = .json(.{ .float = 1e300 }), .sql = "a::float4[]" },
        .{ .kind = .float64, .cell = .json(.{ .float = 1e-300 }), .sql = "a::float4[]" },
        .{ .kind = .float64, .cell = .json(.{ .float = std.math.inf(f64) }), .sql = "a::int8[]" },
    };
    for (edges) |edge| {
        var arena = std.heap.ArenaAllocator.init(a);
        defer arena.deinit();
        var builder = try @import("array/compact.zig").CheckedBuilder.init(arena.allocator(), edge.kind, &.{.{ .length = 64 }}, 64, 64, 0, .{});
        var work: arrays.Budget = .{};
        for (0..64) |_| try builder.appendChecked(edge.cell, edge.kind, .{}, &work);
        const source = try builder.finish(arena.allocator(), .{});
        var compiled = try @import("compiler.zig").compileScalar(a, edge.sql, .{});
        defer compiled.deinit();
        var program = try bind(a, compiled.expression, &.{.{ .name = "a", .type = .array, .element_type = edge.kind }}, &.{}, .{});
        defer program.deinit();
        try std.testing.expectError(error.SqlNumericOutOfRange, program.evaluate(arena.allocator(), &.{Datum.typedArray(&source)}, &.{}, .{}));
    }
}

test "SQL fused native operation measurements retain identical canonical results" {
    const a = std.testing.allocator;
    for (0..4) |operation| {
        const kind: arrays.ElementType = if (operation == 1) .text else if (operation == 3) .int32 else .int64;
        var source_arena = std.heap.ArenaAllocator.init(a);
        defer source_arena.deinit();
        const count = 8192;
        const present: usize = if (operation == 1) count / 16 else count;
        var builder = try @import("array/compact.zig").CheckedBuilder.init(source_arena.allocator(), kind, &.{.{ .length = count }}, count, present, if (kind == .text) present * 5 else 0, .{});
        var source_work: arrays.Budget = .{};
        for (0..count) |i| try builder.appendChecked(if (kind == .text and i % 16 != 0) .{} else if (kind == .text) .json(.{ .string = if (i == 64) "match" else "é☺" }) else .json(.{ .integer = @intCast(i) }), kind, .{}, &source_work);
        const source = try builder.finish(source_arena.allocator(), .{});
        var unproven_view = source.stored.?.*;
        unproven_view.validation = null;
        var unproven = source;
        unproven.stored = &unproven_view;
        const sql = switch (operation) {
            0 => "a || a || a || a || a || a || a || a",
            1 => "array_replace(a, 'match', 'new')",
            3 => "a::int8[] || a::int8[] || a::int8[] || a::int8[] || a::int8[] || a::int8[] || a::int8[] || a::int8[]",
            else => "a::int4[]",
        };
        var compiled = try @import("compiler.zig").compileScalar(a, sql, .{});
        defer compiled.deinit();
        var program = try bind(a, compiled.expression, &.{.{ .name = "a", .type = .array, .element_type = kind }}, &.{}, .{});
        defer program.deinit();
        var oracle: ?[]u8 = null;
        defer if (oracle) |bytes| a.free(bytes);
        for (0..2) |mode| {
            var counter: @import("../storage/lite/test_allocator.zig").BudgetAllocator = .{ .backing = a, .limit = 8 * 1024 * 1024 };
            var elapsed: i96 = 0;
            for (0..20) |_| {
                var arena = std.heap.ArenaAllocator.init(counter.allocator());
                defer arena.deinit();
                const region = arena.allocator();
                const start = std.Io.Clock.now(.awake, std.testing.io).nanoseconds;
                const result = if (operation == 0 and mode == 0) unfused: {
                    var value = source;
                    var work: arrays.Budget = .{};
                    for (0..7) |_| value = try value.concatenate(region, source, .{}, &work);
                    break :unfused value;
                } else if (operation == 3 and mode == 0) materialized: {
                    // Previous concat fusion retained all eight native cast
                    // outputs before building its final native result.
                    var vm: Evaluator = .{ .program = &program, .alloc = region, .cells = &.{}, .parameters = &.{}, .limits = .{ .steps = 1_048_576 } };
                    var converted_arrays: [8]*const arrays.Value = undefined;
                    for (&converted_arrays) |*item| item.* = (try vm.castArray(Datum.typedArray(&source), .int64)).array.?;
                    const results = @import("array/compact.zig").ResultBuilder;
                    var output = try results.initKnown(region, .int64, &.{.{ .length = 65536 }}, 65536, 65536, .{});
                    var work = vm.workBudget();
                    for (converted_arrays) |item| try output.appendValue(item.*, &work);
                    break :materialized try output.finish(region, .{}, &work);
                } else (try program.evaluate(region, &.{Datum.typedArray(if (mode == 0) &unproven else &source)}, &.{}, .{ .steps = 1_048_576 })).array.?.*;
                elapsed += @intCast(std.Io.Clock.now(.awake, std.testing.io).nanoseconds - start);
                const bytes = try @import("array/storage.zig").encodeAlloc(a, result, .{});
                defer a.free(bytes);
                if (oracle) |expected| try std.testing.expectEqualSlices(u8, expected, bytes) else oracle = try a.dupe(u8, bytes);
            }
            try std.testing.expectEqual(@as(usize, 0), counter.live);
            std.debug.print("SQL_FUSED_NATIVE operation={s} native={} repetitions=20 peak={} elapsed_ns={} identical_canonical=true\n", .{ switch (operation) {
                0 => "concat",
                1 => "transform",
                3 => "widening_concat",
                else => "cast",
            }, mode == 1, counter.peak, elapsed });
        }
    }
}

test "SQL fused widening concat preserves conversion boundaries small fallbacks and native layouts" {
    const a = std.testing.allocator;
    const kinds = [_]arrays.ElementType{ .int16, .int32, .float32 };
    const targets = [_]arrays.ElementType{ .int32, .int64, .float64 };
    const names = [_][]const u8{ "int4", "int8", "float8" };
    for (kinds) |kind| for (targets, names) |target, name| {
        if (!Evaluator.totalArrayWidening(kind, target)) continue;
        for ([_]usize{ 17, 129 }) |count| for (0..3) |pattern| {
            var arena = std.heap.ArenaAllocator.init(a);
            defer arena.deinit();
            const region = arena.allocator();
            const cells = try region.alloc(Datum, count);
            for (cells, 0..) |*cell, i| cell.* = if (pattern == 2 or (pattern == 1 and i % 7 != 0)) .{} else .json(if (kind == .float32) .{ .float = if (i == 0) -0.0 else if (i == 128) std.math.nan(f64) else @as(f64, @floatFromInt(i)) + 0.5 } else .{ .integer = @as(i64, @intCast(i)) - 64 });
            const prepared = try arrays.Value.init(kind, &.{.{ .length = @intCast(count), .lower = -7 }}, cells, .{});
            const encoded = try @import("array/storage.zig").encodeAlloc(region, prepared, .{});
            const source = try @import("array/storage.zig").viewLeaky(region, kind, encoded, .{});
            for (0..2) |expression| {
                const sql = if (expression == 0) try std.fmt.allocPrint(region, "a::{s}[] || a::{s}[]", .{ name, name }) else try std.fmt.allocPrint(region, "a::{s}[] || NULL || NULL", .{name});
                var compiled = try @import("compiler.zig").compileScalar(a, sql, .{});
                defer compiled.deinit();
                var program = try bind(a, compiled.expression, &.{.{ .name = "a", .type = .array, .element_type = kind }}, &.{}, .{});
                defer program.deinit();
                var native_vm: Evaluator = .{ .program = &program, .alloc = region, .cells = &.{Datum.typedArray(&source)}, .parameters = &.{}, .limits = .{} };
                var scalar_vm: Evaluator = .{ .program = &program, .alloc = region, .cells = &.{Datum.typedArray(&prepared)}, .parameters = &.{}, .limits = .{} };
                const root: u32 = @intCast(program.instructions.len - 1);
                const actual = (try native_vm.runDatum(root, 0)).array.?;
                const expected = (try scalar_vm.runDatum(root, 0)).array.?;
                // Prepared fallbacks may additionally pack unknown NULL counts.
                // Fusion retains cast work and never exceeds that allowance.
                try std.testing.expect(native_vm.usedSteps() <= scalar_vm.usedSteps());
                try std.testing.expect(native_vm.usedSteps() >= count * 2);
                try std.testing.expectEqual(target, actual.element_type);
                try std.testing.expectEqual(@as(i32, -7), actual.dimensions[0].lower);
                try std.testing.expectEqualSlices(u8, try @import("array/storage.zig").encodeAlloc(region, expected.*, .{}), try @import("array/storage.zig").encodeAlloc(region, actual.*, .{}));
            }
        };
    };
}

test "SQL fused widening concat preserves fallible casts quotas cancellation and allocation cleanup" {
    const a = std.testing.allocator;
    var source_arena = std.heap.ArenaAllocator.init(a);
    defer source_arena.deinit();
    const region = source_arena.allocator();
    const cells: [64]Datum = @splat(.json(.{ .integer = 1 }));
    const prepared = try arrays.Value.init(.int16, &.{.{ .length = 64 }}, &cells, .{});
    const source = try @import("array/storage.zig").viewLeaky(region, .int16, try @import("array/storage.zig").encodeAlloc(region, prepared, .{}), .{});
    const incompatible = (try @import("array/text.zig").decodeLeaky(region, .int16, "[1:1][1:1][1:1]={{{1}}}", .{ .compact = true })).value;
    for ([_]struct { sql: []const u8, err: anyerror }{
        .{ .sql = "(a::int8[] || b::int8[]) || bad::int2[]::int8[]", .err = error.SqlArrayConcatenationDimensions },
        .{ .sql = "bad::int2[]::int8[] || (a::int8[] || b::int8[])", .err = error.SqlNumericOutOfRange },
    }) |case| {
        var compiled = try @import("compiler.zig").compileScalar(a, case.sql, .{});
        defer compiled.deinit();
        var program = try bind(a, compiled.expression, &.{ .{ .name = "a", .type = .array, .element_type = .int16 }, .{ .name = "b", .type = .array, .element_type = .int16 }, .{ .name = "bad", .type = .array, .element_type = .int64 } }, &.{}, .{});
        defer program.deinit();
        const bad_cells: [32]Datum = @splat(.json(.{ .integer = std.math.maxInt(i64) }));
        const bad = try arrays.Value.init(.int64, &.{.{ .length = 32 }}, &bad_cells, .{});
        try std.testing.expectError(case.err, program.evaluate(region, &.{ Datum.typedArray(&source), Datum.typedArray(&incompatible), Datum.typedArray(&bad) }, &.{}, .{}));
    }
    var compiled = try @import("compiler.zig").compileScalar(a, "a::int8[] || a::int8[]", .{});
    defer compiled.deinit();
    var program = try bind(a, compiled.expression, &.{.{ .name = "a", .type = .array, .element_type = .int16 }}, &.{}, .{});
    defer program.deinit();
    const Probe = struct {
        fn run(backing: Allocator, p: *const Program, input: *const arrays.Value) !void {
            var arena = std.heap.ArenaAllocator.init(backing);
            defer arena.deinit();
            const result = (try p.evaluate(arena.allocator(), &.{Datum.typedArray(input)}, &.{}, .{})).array.?;
            try std.testing.expectEqual(@as(usize, 128), result.cardinality());
        }
        fn canceled(_: ?*anyopaque) !void {
            return error.QueryCanceled;
        }
    };
    try @import("antfly_platform").allocator.checkAllAllocationFailures(a, Probe.run, .{ &program, &source });
    try std.testing.expectError(error.SqlProgramLimitExceeded, program.evaluate(std.testing.failing_allocator, &.{Datum.typedArray(&source)}, &.{}, .{ .output_bytes = 1 }));
    try std.testing.expectError(error.SqlProgramLimitExceeded, program.evaluate(std.testing.failing_allocator, &.{Datum.typedArray(&source)}, &.{}, .{ .steps = 10 }));
    try std.testing.expectError(error.QueryCanceled, program.evaluate(std.testing.failing_allocator, &.{Datum.typedArray(&source)}, &.{}, .{ .checkpoint = Probe.canceled }));
}

test "SQL fused producer widening composes chains and concat under one bounded allocation" {
    const a = std.testing.allocator;
    var source_arena = std.heap.ArenaAllocator.init(a);
    defer source_arena.deinit();
    const region = source_arena.allocator();
    var builder = try @import("array/compact.zig").ResultBuilder.initKnown(region, .int16, &.{.{ .length = 8192, .lower = -7 }}, 8192, 8192, .{});
    var work: arrays.Budget = .{};
    for (0..8192) |i| try builder.append(.json(.{ .integer = @intCast(i) }), &work);
    const source = try builder.finish(region, .{}, &work);
    var oracle: ?[]const u8 = null;
    for ([_][]const u8{
        "a::int8[] || a::int8[] || a::int8[] || a::int8[] || a::int8[] || a::int8[] || a::int8[] || a::int8[]",
        "a::int4[]::int8[] || a::int4[]::int8[] || a::int4[]::int8[] || a::int4[]::int8[] || a::int4[]::int8[] || a::int4[]::int8[] || a::int4[]::int8[] || a::int4[]::int8[]",
        "(a || a || a || a || a || a || a || a)::int8[]",
    }, 0..) |sql, mode| {
        var compiled = try @import("compiler.zig").compileScalar(a, sql, .{});
        defer compiled.deinit();
        var program = try bind(a, compiled.expression, &.{.{ .name = "a", .type = .array, .element_type = .int16 }}, &.{}, .{});
        defer program.deinit();
        var counter: @import("../storage/lite/test_allocator.zig").BudgetAllocator = .{ .backing = a, .limit = 1024 * 1024 };
        var elapsed: i96 = 0;
        for (0..20) |_| {
            var arena = std.heap.ArenaAllocator.init(counter.allocator());
            defer arena.deinit();
            const start = std.Io.Clock.now(.awake, std.testing.io).nanoseconds;
            const result = (try program.evaluate(arena.allocator(), &.{Datum.typedArray(&source)}, &.{}, .{ .steps = 1_048_576, .output_bytes = 1024 * 1024 })).array.?;
            elapsed += @intCast(std.Io.Clock.now(.awake, std.testing.io).nanoseconds - start);
            try std.testing.expectEqual(@as(i32, -7), result.dimensions[0].lower);
            try std.testing.expectEqual(@as(usize, 65536), result.cardinality());
            for (0..65536) |i| try std.testing.expectEqual(@as(i64, @intCast(i % 8192)), result.flatCell(i).value.integer);
            const bytes = try @import("array/storage.zig").encodeAlloc(region, result.*, .{});
            if (oracle) |expected| try std.testing.expectEqualSlices(u8, expected, bytes) else oracle = bytes;
        }
        try std.testing.expectEqual(@as(usize, 0), counter.live);
        std.debug.print("SQL_PRODUCER_WIDENING mode={} peak={} elapsed_ns={} repetitions=20 canonical_equal=true\n", .{ mode, counter.peak, elapsed });
        try std.testing.expectError(error.SqlProgramLimitExceeded, program.evaluate(std.testing.failing_allocator, &.{Datum.typedArray(&source)}, &.{}, .{ .output_bytes = 1, .steps = 1_048_576 }));
        try std.testing.expectError(error.SqlProgramLimitExceeded, program.evaluate(std.testing.failing_allocator, &.{Datum.typedArray(&source)}, &.{}, .{ .steps = 10 }));
    }
}

test "SQL fused producer widening retains fallible boundaries shape order depth and faults" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const region = arena.allocator();
    const source = (try @import("array/text.zig").decodeLeaky(region, .int16, "[0:1]={1,2}", .{ .compact = true })).value;
    const incompatible = (try @import("array/text.zig").decodeLeaky(region, .int16, "[1:1][1:2]={{3,4}}", .{ .compact = true })).value;
    for ([_]struct { sql: []const u8, err: anyerror }{
        .{ .sql = "(a || b)::int4[]::int8[] || bad::int8[]", .err = error.SqlArrayConcatenationDimensions },
        .{ .sql = "bad::int8[] || (a || b)::int4[]::int8[]", .err = error.SqlInvalidTextRepresentation },
    }) |case| {
        var compiled = try @import("compiler.zig").compileScalar(a, case.sql, .{});
        defer compiled.deinit();
        var program = try bind(a, compiled.expression, &.{ .{ .name = "a", .type = .array, .element_type = .int16 }, .{ .name = "b", .type = .array, .element_type = .int16 }, .{ .name = "bad", .type = .string } }, &.{}, .{});
        defer program.deinit();
        try std.testing.expectError(case.err, program.evaluate(region, &.{ Datum.typedArray(&source), Datum.typedArray(&incompatible), Datum.json(.{ .string = "bad" }) }, &.{}, .{}));
    }
    for ([_]usize{ 17, 64 }) |count| {
        const cells = try region.alloc(Datum, count);
        for (cells, 0..) |*cell, n| cell.* = if (n % 3 == 0) .{} else .json(.{ .integer = @intCast(n) });
        const prepared = try arrays.Value.init(.int16, &.{.{ .length = @intCast(count), .lower = -7 }}, cells, .{});
        const native = try @import("array/storage.zig").viewLeaky(region, .int16, try @import("array/storage.zig").encodeAlloc(region, prepared, .{}), .{});
        var chain_compiled = try @import("compiler.zig").compileScalar(a, "a::int4[]::int8[]", .{});
        defer chain_compiled.deinit();
        var chain_program = try bind(a, chain_compiled.expression, &.{.{ .name = "a", .type = .array, .element_type = .int16 }}, &.{}, .{});
        defer chain_program.deinit();
        const actual = (try chain_program.evaluate(region, &.{Datum.typedArray(&native)}, &.{}, .{})).array.?;
        const expected = (try chain_program.evaluate(region, &.{Datum.typedArray(&prepared)}, &.{}, .{})).array.?;
        try std.testing.expectEqualSlices(u8, try @import("array/storage.zig").encodeAlloc(region, expected.*, .{}), try @import("array/storage.zig").encodeAlloc(region, actual.*, .{}));
        try std.testing.expectEqual(@as(i32, -7), actual.dimensions[0].lower);
        for (0..count) |n| {
            const cell = actual.flatCell(n);
            try std.testing.expectEqual(n % 3 == 0, cell.sql_null);
            if (!cell.sql_null) try std.testing.expectEqual(@as(i64, @intCast(n)), cell.value.integer);
        }
    }
    {
        const cells = try region.alloc(Datum, 14000);
        @memset(cells, .json(.{ .integer = 1 }));
        const prepared = try arrays.Value.init(.int16, &.{.{ .length = 14000 }}, cells, .{});
        var quota_compiled = try @import("compiler.zig").compileScalar(a, "a::int4[]::int8[]", .{});
        defer quota_compiled.deinit();
        var quota_program = try bind(a, quota_compiled.expression, &.{.{ .name = "a", .type = .array, .element_type = .int16 }}, &.{}, .{});
        defer quota_program.deinit();
        const result = (try quota_program.evaluate(region, &.{Datum.typedArray(&prepared)}, &.{}, .{ .steps = 60000 })).array.?;
        try std.testing.expectEqual(@as(usize, 14000), result.cardinality());
    }
    {
        const cells = try region.alloc(Datum, 8192);
        @memset(cells, .{});
        const prepared = try arrays.Value.init(.int16, &.{.{ .length = 8192 }}, cells, .{});
        var sparse_compiled = try @import("compiler.zig").compileScalar(a, "(a || a)::int8[]", .{});
        defer sparse_compiled.deinit();
        var sparse_program = try bind(a, sparse_compiled.expression, &.{.{ .name = "a", .type = .array, .element_type = .int16 }}, &.{}, .{});
        defer sparse_program.deinit();
        const result = (try sparse_program.evaluate(region, &.{Datum.typedArray(&prepared)}, &.{}, .{ .steps = 131072, .output_bytes = 64 * 1024 })).array.?;
        try std.testing.expectEqual(@as(usize, 16384), result.cardinality());
        try std.testing.expectEqual(@as(?usize, 0), try result.knownNonNullCount());
    }
    {
        const custom: arrays.Limits = .{ .elements = 65537 };
        var oversized_builder = try @import("array/compact.zig").ResultBuilder.initKnown(region, .int16, &.{.{ .length = 65537 }}, 65537, 0, custom);
        var oversized_work: arrays.Budget = .{};
        for (0..65537) |_| try oversized_builder.append(.{}, &oversized_work);
        const oversized = try oversized_builder.finish(region, custom, &oversized_work);
        var limit_compiled = try @import("compiler.zig").compileScalar(a, "a::int4[] || bad::int4[]", .{});
        defer limit_compiled.deinit();
        var limit_program = try bind(a, limit_compiled.expression, &.{ .{ .name = "a", .type = .array, .element_type = .int16 }, .{ .name = "bad", .type = .string } }, &.{}, .{});
        defer limit_program.deinit();
        try std.testing.expectError(error.SqlProgramLimitExceeded, limit_program.evaluate(region, &.{ Datum.typedArray(&oversized), Datum.json(.{ .string = "bad" }) }, &.{}, .{ .steps = 1_048_576 }));
    }
    const float_source = (try @import("array/text.zig").decodeLeaky(region, .float64, "{16777217}", .{ .compact = true })).value;
    var float_compiled = try @import("compiler.zig").compileScalar(a, "f::float4[]::float8[] || f::float4[]::float8[]", .{});
    defer float_compiled.deinit();
    var float_program = try bind(a, float_compiled.expression, &.{.{ .name = "f", .type = .array, .element_type = .float64 }}, &.{}, .{});
    defer float_program.deinit();
    const rounded = (try float_program.evaluate(region, &.{Datum.typedArray(&float_source)}, &.{}, .{})).array.?;
    try std.testing.expectEqual(@as(f64, 16777216), rounded.flatCell(0).value.float);
    var compiled = try @import("compiler.zig").compileScalar(a, "(a || a)::int4[]::int8[]", .{});
    defer compiled.deinit();
    var program = try bind(a, compiled.expression, &.{.{ .name = "a", .type = .array, .element_type = .int16 }}, &.{}, .{});
    defer program.deinit();
    const Probe = struct {
        fn run(backing: Allocator, p: *const Program, input: *const arrays.Value) !void {
            var output_arena = std.heap.ArenaAllocator.init(backing);
            defer output_arena.deinit();
            const result = (try p.evaluate(output_arena.allocator(), &.{Datum.typedArray(input)}, &.{}, .{})).array.?;
            try std.testing.expectEqual(@as(usize, 4), result.cardinality());
            try std.testing.expectEqual(@as(i64, 2), result.flatCell(3).value.integer);
        }
    };
    try @import("antfly_platform").allocator.checkAllAllocationFailures(a, Probe.run, .{ &program, &source });
    try std.testing.expectError(error.SqlProgramLimitExceeded, program.evaluate(std.testing.failing_allocator, &.{Datum.typedArray(&source)}, &.{}, .{ .depth = 1 }));
}

test "SQL fused append prepend and concat share bounded final storage" {
    const a = std.testing.allocator;
    var source_arena = std.heap.ArenaAllocator.init(a);
    defer source_arena.deinit();
    const region = source_arena.allocator();
    var builder = try @import("array/compact.zig").ResultBuilder.initKnown(region, .int64, &.{.{ .length = 8192, .lower = -7 }}, 8192, 8192, .{});
    var source_work: arrays.Budget = .{};
    for (0..8192) |i| try builder.append(.json(.{ .integer = @intCast(i) }), &source_work);
    const source = try builder.finish(region, .{}, &source_work);
    for ([_][]const u8{
        "array_append(array_append(array_append(array_append(array_append(array_append(array_append(array_append(a,1),2),3),4),5),6),7),8)",
        "array_prepend(8,array_prepend(7,array_prepend(6,array_prepend(5,array_prepend(4,array_prepend(3,array_prepend(2,array_prepend(1,a))))))))",
    }, 0..) |sql, mode| {
        var compiled = try @import("compiler.zig").compileScalar(a, sql, .{});
        defer compiled.deinit();
        var program = try bind(a, compiled.expression, &.{.{ .name = "a", .type = .array, .element_type = .int64 }}, &.{}, .{});
        defer program.deinit();
        var counter: @import("../storage/lite/test_allocator.zig").BudgetAllocator = .{ .backing = a, .limit = 128 * 1024 };
        var elapsed: i96 = 0;
        for (0..20) |_| {
            var arena = std.heap.ArenaAllocator.init(counter.allocator());
            defer arena.deinit();
            const start = std.Io.Clock.now(.awake, std.testing.io).nanoseconds;
            const result = (try program.evaluate(arena.allocator(), &.{Datum.typedArray(&source)}, &.{}, .{ .output_bytes = 128 * 1024, .steps = 1_048_576 })).array.?;
            elapsed += @intCast(std.Io.Clock.now(.awake, std.testing.io).nanoseconds - start);
            var expected = source;
            var work: arrays.Budget = .{};
            for (1..9) |i| expected = try expected.append(region, .json(.{ .integer = @intCast(i) }), mode == 1, .{}, &work);
            try std.testing.expectEqual(@as(usize, 8200), result.cardinality());
            try std.testing.expectEqual(@as(i32, -7), result.dimensions[0].lower);
            try std.testing.expectEqualSlices(u8, try @import("array/storage.zig").encodeAlloc(region, expected, .{}), try @import("array/storage.zig").encodeAlloc(region, result.*, .{}));
        }
        try std.testing.expectEqual(@as(usize, 0), counter.live);
        std.debug.print("SQL_FUSED_APPEND prepend={} repetitions=20 peak={} elapsed_ns={} canonical_equal=true\n", .{ mode == 1, counter.peak, elapsed });
        try std.testing.expectError(error.SqlProgramLimitExceeded, program.evaluate(std.testing.failing_allocator, &.{Datum.typedArray(&source)}, &.{}, .{ .output_bytes = 100, .steps = 1_048_576 }));
        try std.testing.expectError(error.SqlProgramLimitExceeded, program.evaluate(std.testing.failing_allocator, &.{Datum.typedArray(&source)}, &.{}, .{ .steps = 1 }));
    }
}

test "SQL fused scalar leaves preserve native prepared NULL text floats and widening" {
    const a = std.testing.allocator;
    for ([_]arrays.ElementType{ .boolean, .int16, .int32, .int64, .float32, .float64, .text, .uuid, .numeric, .jsonb }) |kind| {
        var arena = std.heap.ArenaAllocator.init(a);
        defer arena.deinit();
        const region = arena.allocator();
        const scalar_kind = ast.scalarTypeOf(kind);
        var numeric_work: arrays.Budget = .{};
        const x = if (kind == .numeric) try numericTextLeaky(region, "12.340", &numeric_work) else Datum.json(switch (kind) {
            .boolean => .{ .bool = true },
            .int16, .int32, .int64 => .{ .integer = 3 },
            .float32, .float64 => .{ .float = -0.0 },
            .text => .{ .string = "é☺" },
            .uuid => .{ .string = "00112233-4455-6677-8899-aabbccddeeff" },
            .jsonb => .null,
            else => unreachable,
        });
        var cells: [65]Datum = undefined;
        for (&cells, 0..) |*cell, i| cell.* = if (i % 3 == 0) .{} else x;
        const prepared = try arrays.Value.init(kind, &.{.{ .length = 65, .lower = -7 }}, &cells, .{});
        const native = try @import("array/storage.zig").viewLeaky(region, kind, try @import("array/storage.zig").encodeAlloc(region, prepared, .{}), .{});
        const empty: arrays.Value = .{ .element_type = kind, .dimensions = &.{} };
        for (0..3) |input_mode| for ([_]Datum{ x, .{} }) |probe| for ([_][]const u8{
            "array_prepend(x,array_append(a,x))",
            "array_append(array_prepend(x,a),NULL)",
            "array_append(a,x) || a",
            "array_prepend(x,a || a)",
        }, 0..) |sql, expression| {
            var compiled = try @import("compiler.zig").compileScalar(a, sql, .{});
            defer compiled.deinit();
            var program = try bind(a, compiled.expression, &.{ .{ .name = "a", .type = .array, .element_type = kind }, .{ .name = "x", .type = scalar_kind, .element_type = kind } }, &.{}, .{});
            defer program.deinit();
            const input = if (input_mode == 0) &native else if (input_mode == 1) &prepared else &empty;
            const actual = (try program.evaluate(region, &.{ if (input_mode == 2) Datum{} else Datum.typedArray(input), probe }, &.{}, .{})).array.?;
            var work: arrays.Budget = .{};
            const expected = switch (expression) {
                0 => try (try input.append(region, probe, false, .{}, &work)).append(region, probe, true, .{}, &work),
                1 => try (try input.append(region, probe, true, .{}, &work)).append(region, .{}, false, .{}, &work),
                2 => try (try input.append(region, probe, false, .{}, &work)).concatenate(region, input.*, .{}, &work),
                else => try (try input.concatenate(region, input.*, .{}, &work)).append(region, probe, true, .{}, &work),
            };
            try std.testing.expectEqualSlices(u8, try @import("array/storage.zig").encodeAlloc(region, expected, .{}), try @import("array/storage.zig").encodeAlloc(region, actual.*, .{}));
        };
    }
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const source = (try @import("array/text.zig").decodeLeaky(arena.allocator(), .int16, "[0:1]={1,2}", .{ .compact = true })).value;
    var compiled = try @import("compiler.zig").compileScalar(a, "array_prepend(0::int2,array_append(a,3::int2))::int4[]::int8[]", .{});
    defer compiled.deinit();
    var program = try bind(a, compiled.expression, &.{.{ .name = "a", .type = .array, .element_type = .int16 }}, &.{}, .{});
    defer program.deinit();
    const result = (try program.evaluate(arena.allocator(), &.{Datum.typedArray(&source)}, &.{}, .{})).array.?;
    try std.testing.expectEqual(@as(i32, 0), result.dimensions[0].lower);
    for (0..4) |i| try std.testing.expectEqual(@as(i64, @intCast(i)), result.flatCell(i).value.integer);
}

test "SQL fused append preserves bounds scalar error order cancellation and allocation faults" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const region = arena.allocator();
    const matrix = (try @import("array/text.zig").decodeLeaky(region, .int64, "{{1,2}}", .{ .compact = true })).value;
    const high = (try @import("array/text.zig").decodeLeaky(region, .int64, "[2147483646:2147483646]={1}", .{ .compact = true })).value;
    for ([_]struct { sql: []const u8, err: anyerror }{
        .{ .sql = "array_append(array_append(a,1),bad::int8)", .err = error.SqlArrayAppendDimensions },
        .{ .sql = "array_append(array_append(a,bad::int8),1)", .err = error.SqlInvalidTextRepresentation },
        .{ .sql = "array_prepend(bad::int8,array_append(a,1))", .err = error.SqlInvalidTextRepresentation },
        .{ .sql = "array_append(array_append(h,1),bad::int8)", .err = error.SqlProgramLimitExceeded },
    }) |case| {
        var compiled = try @import("compiler.zig").compileScalar(a, case.sql, .{});
        defer compiled.deinit();
        var program = try bind(a, compiled.expression, &.{ .{ .name = "a", .type = .array, .element_type = .int64 }, .{ .name = "h", .type = .array, .element_type = .int64 }, .{ .name = "bad", .type = .string } }, &.{}, .{});
        defer program.deinit();
        try std.testing.expectError(case.err, program.evaluate(std.testing.failing_allocator, &.{ Datum.typedArray(&matrix), Datum.typedArray(&high), Datum.json(.{ .string = "bad" }) }, &.{}, .{}));
    }
    const source = (try @import("array/text.zig").decodeLeaky(region, .int64, "[0:1]={1,2}", .{ .compact = true })).value;
    var compiled = try @import("compiler.zig").compileScalar(a, "array_prepend(0,array_append(a,3))", .{});
    defer compiled.deinit();
    var program = try bind(a, compiled.expression, &.{.{ .name = "a", .type = .array, .element_type = .int64 }}, &.{}, .{});
    defer program.deinit();
    const Probe = struct {
        fn run(backing: Allocator, p: *const Program, input: *const arrays.Value) !void {
            var output_arena = std.heap.ArenaAllocator.init(backing);
            defer output_arena.deinit();
            const result = (try p.evaluate(output_arena.allocator(), &.{Datum.typedArray(input)}, &.{}, .{})).array.?;
            try std.testing.expectEqual(@as(usize, 4), result.cardinality());
            for (0..4) |i| try std.testing.expectEqual(@as(i64, @intCast(i)), result.flatCell(i).value.integer);
        }
        fn canceled(_: ?*anyopaque) !void {
            return error.QueryCanceled;
        }
    };
    try @import("antfly_platform").allocator.checkAllAllocationFailures(a, Probe.run, .{ &program, &source });
    try std.testing.expectError(error.QueryCanceled, program.evaluate(std.testing.failing_allocator, &.{Datum.typedArray(&source)}, &.{}, .{ .checkpoint = Probe.canceled }));
    try std.testing.expectError(error.SqlProgramLimitExceeded, program.evaluate(std.testing.failing_allocator, &.{Datum.typedArray(&source)}, &.{}, .{ .depth = 1 }));
    var expression: []const u8 = "a";
    for (1..66) |i| expression = try std.fmt.allocPrint(region, "array_append({s},{})", .{ expression, i });
    var large_compiled = try @import("compiler.zig").compileScalar(a, expression, .{ .max_depth = 256 });
    defer large_compiled.deinit();
    var large_program = try bind(a, large_compiled.expression, &.{.{ .name = "a", .type = .array, .element_type = .int64 }}, &.{}, .{ .depth = 256 });
    defer large_program.deinit();
    const large = (try large_program.evaluate(region, &.{Datum.typedArray(&source)}, &.{}, .{ .depth = 256 })).array.?;
    try std.testing.expectEqual(@as(usize, 67), large.cardinality());
    for (1..66) |i| try std.testing.expectEqual(@as(i64, @intCast(i)), large.flatCell(i + 1).value.integer);
}

test "SQL trivial array casts skip producer discovery without allocation" {
    const a = std.testing.allocator;
    var compiled = try @import("compiler.zig").compileScalar(a, "a::int8[]", .{});
    defer compiled.deinit();
    var program = try bind(a, compiled.expression, &.{.{ .name = "a", .type = .array, .element_type = .int64 }}, &.{}, .{});
    defer program.deinit();
    const cells: [1]Datum = .{.json(.{ .integer = 7 })};
    const source0 = try arrays.Value.init(.int64, &.{.{ .length = 1 }}, &cells, .{});
    var source1 = source0;
    source1.dimensions = &.{.{ .length = 1, .lower = -1 }};
    source1.prepared_footprint = null;
    try std.testing.expect(program.instructions[program.root].operation == .cast);
    try std.testing.expect(@sizeOf(Evaluator.ConcatPlan) <= 8192);
    var total: i96 = 0;
    for (0..5) |_| {
        const start = std.Io.Clock.now(.awake, std.testing.io).nanoseconds;
        for (0..100000) |i| {
            const input = if (i % 2 == 0) &source0 else &source1;
            const result = try program.evaluate(std.testing.failing_allocator, &.{Datum.typedArray(input)}, &.{}, .{});
            try std.testing.expect(result.array.? == input);
        }
        total += @intCast(std.Io.Clock.now(.awake, std.testing.io).nanoseconds - start);
    }
    std.debug.print("SQL_TRIVIAL_ARRAY_CAST rows=500000 elapsed_ns={} allocations=0 plan_bytes={}\n", .{ total, @sizeOf(Evaluator.ConcatPlan) });
    var parameter_compiled = try @import("compiler.zig").compileScalar(a, "$1::int8[]", .{});
    defer parameter_compiled.deinit();
    var parameter_program = try bindTyped(a, parameter_compiled.expression, &.{}, &.{.{ .kind = .array, .element_type = .int64 }}, .{});
    defer parameter_program.deinit();
    var vm: Evaluator = .{ .program = &parameter_program, .alloc = std.testing.failing_allocator, .cells = &.{}, .parameters = &.{}, .typed_parameters = &.{Datum.typedArray(&source0)}, .limits = .{} };
    try std.testing.expect((try vm.runDatum(parameter_program.root, 0)).array.? == &source0);
}

test "SQL fused append widening writes packed scalar and array leaves directly" {
    const a = std.testing.allocator;
    for ([_]arrays.ElementType{ .int16, .int32, .float32 }) |kind| {
        var arena = std.heap.ArenaAllocator.init(a);
        defer arena.deinit();
        const region = arena.allocator();
        var cells: [129]Datum = undefined;
        for (&cells, 0..) |*cell, i| cell.* = if (i % 3 == 0) .{} else .json(if (kind == .float32) .{ .float = if (i % 7 == 0) std.math.nan(f64) else @as(f64, @floatFromInt(i)) * 0.5 } else .{ .integer = @intCast(i) });
        const prepared = try arrays.Value.init(kind, &.{.{ .length = 129, .lower = -7 }}, &cells, .{});
        const source = try @import("array/storage.zig").viewLeaky(region, kind, try @import("array/storage.zig").encodeAlloc(region, prepared, .{}), .{});
        const probe: Datum = .json(if (kind == .float32) .{ .float = -0.0 } else .{ .integer = 3 });
        const sql = if (kind == .float32) "array_prepend(x,array_append(a,x))::float8[]" else if (kind == .int16) "array_prepend(x,array_append(a,x))::int4[]::int8[]" else "array_prepend(x,array_append(a,x))::int8[]";
        var compiled = try @import("compiler.zig").compileScalar(a, sql, .{});
        defer compiled.deinit();
        var program = try bind(a, compiled.expression, &.{ .{ .name = "a", .type = .array, .element_type = kind }, .{ .name = "x", .type = ast.scalarTypeOf(kind), .element_type = kind } }, &.{}, .{});
        defer program.deinit();
        const actual = (try program.evaluate(region, &.{ Datum.typedArray(&source), probe }, &.{}, .{})).array.?;
        var work: arrays.Budget = .{};
        const intermediate = try (try source.append(region, probe, false, .{}, &work)).append(region, probe, true, .{}, &work);
        var vm: Evaluator = .{ .program = &program, .alloc = region, .cells = &.{}, .parameters = &.{}, .limits = .{} };
        const expected = (try vm.castArray(Datum.typedArray(&intermediate), if (kind == .float32) .float64 else .int64)).array.?;
        try std.testing.expectEqualSlices(u8, try @import("array/storage.zig").encodeAlloc(region, expected.*, .{}), try @import("array/storage.zig").encodeAlloc(region, actual.*, .{}));
        try std.testing.expect(actual.stored.?.compact);
        try std.testing.expectEqual(@as(i32, -7), actual.dimensions[0].lower);
        try std.testing.expectEqual(@as(usize, 131), actual.cardinality());
    }
}

test "SQL prepared fusion metadata preserves fallback depth work and allocation free rows" {
    const a = std.testing.allocator;
    const cells: [1]Datum = .{.json(.{ .integer = 7 })};
    const source = try arrays.Value.init(.int64, &.{.{ .length = 1, .lower = -7 }}, &cells, .{});
    var alternate = source;
    alternate.dimensions = &.{.{ .length = 1, .lower = 17 }};
    alternate.prepared_footprint = null;
    try std.testing.expect(@sizeOf(Evaluator.ConcatMetadata) <= 16);
    var compiled = try @import("compiler.zig").compileScalar(a, "NULL::int8[] || a || NULL::int8[] || NULL::int8[] || NULL::int8[]", .{});
    defer compiled.deinit();
    var program = try bind(a, compiled.expression, &.{.{ .name = "a", .type = .array, .element_type = .int64 }}, &.{}, .{});
    defer program.deinit();
    try std.testing.expect(program.concat_nodes.len == program.instructions.len);
    var fallback = program;
    fallback.concat_nodes = &.{};
    for ([_]*const Program{ &fallback, &program }, 0..) |p, mode| {
        var elapsed: i96 = 0;
        for (0..5) |_| {
            const start = std.Io.Clock.now(.awake, std.testing.io).nanoseconds;
            for (0..20000) |row| {
                const input = if (row % 2 == 0) &source else &alternate;
                const result = try p.evaluate(std.testing.failing_allocator, &.{Datum.typedArray(input)}, &.{}, .{});
                try std.testing.expect(result.array.? == input);
            }
            elapsed += @intCast(std.Io.Clock.now(.awake, std.testing.io).nanoseconds - start);
        }
        std.debug.print("SQL_PREPARED_FUSION cached={} rows=100000 allocations=0 elapsed_ns={}\n", .{ mode == 1, elapsed });
    }
    for (1..20) |depth| {
        var fast: Evaluator = .{ .program = &program, .alloc = std.testing.failing_allocator, .cells = &.{Datum.typedArray(&source)}, .parameters = &.{}, .limits = .{ .depth = depth } };
        var slow = fast;
        slow.program = &fallback;
        const expected = slow.runDatum(program.root, 0);
        const actual = fast.runDatum(program.root, 0);
        if (expected) |value| {
            try std.testing.expect((try actual).array.? == value.array.?);
        } else |err| try std.testing.expectError(err, actual);
        try std.testing.expectEqual(slow.usedSteps(), fast.usedSteps());
    }
}

test "SQL native dynamic containment scratch measurement" {
    const a = std.testing.allocator;
    var source_arena = std.heap.ArenaAllocator.init(a);
    defer source_arena.deinit();
    const region = source_arena.allocator();
    const count = 8192;
    var builder = try @import("array/compact.zig").ResultBuilder.initKnown(region, .int64, &.{.{ .length = count }}, count, count, .{});
    var work: arrays.Budget = .{};
    for (0..count) |i| try builder.append(.json(.{ .integer = @intCast(i) }), &work);
    const source = try builder.finish(region, .{}, &work);
    var cells: [256]Datum = undefined;
    var compiled = try @import("compiler.zig").compileScalar(a, "a @> b", .{});
    defer compiled.deinit();
    var program = try bind(a, compiled.expression, &.{ .{ .name = "a", .type = .array, .element_type = .int64 }, .{ .name = "b", .type = .array, .element_type = .int64 } }, &.{}, .{});
    defer program.deinit();
    for ([_]usize{ 0, 1, 4, 32, 65, 256 }) |probes| {
        for (cells[0..probes], 0..) |*cell, i| cell.* = .json(.{ .integer = @intCast(count - probes + i) });
        const right = try arrays.Value.init(.int64, if (probes == 0) &.{} else &.{.{ .length = @intCast(probes) }}, cells[0..probes], .{});
        var counter: @import("../storage/lite/test_allocator.zig").BudgetAllocator = .{ .backing = a, .limit = 64 * 1024 * 1024 };
        var arena = std.heap.ArenaAllocator.init(counter.allocator());
        defer arena.deinit();
        const start = std.Io.Clock.now(.awake, std.testing.io).nanoseconds;
        for (0..20) |_| {
            const result = try program.evaluate(arena.allocator(), &.{ Datum.typedArray(&source), Datum.typedArray(&right) }, &.{}, .{ .steps = 1_048_576 });
            try std.testing.expect(result.value.bool);
            try std.testing.expectEqual(@as(usize, 0), counter.live);
        }
        const elapsed = std.Io.Clock.now(.awake, std.testing.io).nanoseconds - start;
        std.debug.print("SQL_DYNAMIC_CONTAINMENT repetitions=20 source_cells={} probes={} peak={} retained={} elapsed_ns={}\n", .{ count, probes, counter.peak, counter.live, elapsed });
    }
}

test "SQL native constant equality quantifiers share bounded immutable indexes" {
    const a = std.testing.allocator;
    for ([_][]const u8{ "needle = ANY('", "needle <> ALL('" }) |prefix| {
        var sql: std.Io.Writer.Allocating = .init(a);
        defer sql.deinit();
        try sql.writer.writeAll(prefix);
        try sql.writer.writeAll("{NULL");
        for (0..64) |i| try sql.writer.print(",{d}", .{i});
        try sql.writer.writeAll("}'::bigint[])");
        var compiled = try @import("compiler.zig").compileScalar(a, sql.written(), .{});
        defer compiled.deinit();
        var program = try bindTyped(a, compiled.expression, &.{.{ .name = "needle", .type = .integer, .element_type = .int64 }}, &.{}, .{});
        defer program.deinit();
        try std.testing.expectEqual(@as(usize, 1), program.constant_memberships.count());
        for ([_]Datum{ .{}, .json(.{ .integer = 7 }), .json(.{ .integer = 999 }) }, 0..) |cell, i| {
            const result = try program.evaluate(std.testing.failing_allocator, &.{cell}, &.{}, .{});
            if (i != 1) try std.testing.expect(result.sql_null) else try std.testing.expectEqual(std.mem.indexOf(u8, prefix, "<>") == null, result.value.bool);
        }
    }
}

test "SQL native constant membership borrows a source larger than index headroom" {
    const a = std.testing.allocator;
    const payload: [1024]u8 = @splat('a');
    var sql: std.Io.Writer.Allocating = .init(a);
    defer sql.deinit();
    try sql.writer.writeAll("needle = ANY('{");
    for (0..32) |i| {
        if (i != 0) try sql.writer.writeByte(',');
        try sql.writer.writeAll(&payload);
    }
    try sql.writer.writeAll("}'::text[])");
    var compiled = try @import("compiler.zig").compileScalar(a, sql.written(), .{});
    defer compiled.deinit();
    var program = try bindTyped(a, compiled.expression, &.{.{ .name = "needle", .type = .string, .element_type = .text }}, &.{}, .{ .constant_bytes = 2048 });
    defer program.deinit();
    try std.testing.expectEqual(@as(usize, 1), program.constant_memberships.count());
    var indexes = program.constant_memberships.valueIterator();
    const index = indexes.next().?.*;
    try std.testing.expect(try index.value.retainedBytes() > 2048);
    try std.testing.expect(index.budget.peak <= 2048);
    try std.testing.expect((try program.evaluate(std.testing.failing_allocator, &.{.json(.{ .string = &payload })}, &.{}, .{})).value.bool);
    try std.testing.expect(!(try program.evaluate(std.testing.failing_allocator, &.{.json(.{ .string = "missing" })}, &.{}, .{})).value.bool);
}

test "SQL quantified generic UUID rows preserve normalization validation and quotas" {
    const a = std.testing.allocator;
    const canonical = "a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11";
    var compiled = try @import("compiler.zig").compileScalar(a, "id = ANY(items)", .{});
    defer compiled.deinit();
    var program = try bindTyped(a, compiled.expression, &.{ .{ .name = "id", .type = .uuid, .element_type = .uuid }, .{ .name = "items", .type = .array, .element_type = .uuid } }, &.{}, .{});
    defer program.deinit();
    // Backend column types do not prove that the payload was normalized.
    const source = try arrays.Value.init(.uuid, &.{.{ .length = 1 }}, &.{.json(.{ .string = canonical })}, .{});
    const cells: [2]Datum = .{ .json(.{ .string = canonical }), .typedArray(&source) };
    try std.testing.expect((try program.evaluate(std.testing.failing_allocator, &cells, &.{}, .{ .output_bytes = 8 })).value.bool);
    for ([_][]const u8{ "A0EEBC99-9C0B-4EF8-BB6D-6BB9BD380A11", "{a0eebc999c0b4ef8bb6d6bb9bd380a11}" }) |input| {
        const row: [2]Datum = .{ .json(.{ .string = input }), .typedArray(&source) };
        var buffer: [36]u8 = undefined;
        var arena = std.heap.FixedBufferAllocator.init(&buffer);
        try std.testing.expect((try program.evaluate(arena.allocator(), &row, &.{}, .{})).value.bool);
        try std.testing.expectEqual(@as(usize, 36), arena.end_index);
        try std.testing.expectError(error.OutOfMemory, program.evaluate(std.testing.failing_allocator, &row, &.{}, .{}));
        try std.testing.expectError(error.SqlProgramLimitExceeded, program.evaluate(std.testing.failing_allocator, &row, &.{}, .{ .output_bytes = 35 }));
    }
    for ([_][]const u8{ "bad", "a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a1z" }) |input|
        try std.testing.expectError(error.SqlInvalidTextRepresentation, program.evaluate(std.testing.failing_allocator, &.{ .json(.{ .string = input }), .typedArray(&source) }, &.{}, .{}));
    const Cancel = struct {
        fn check(_: ?*anyopaque) !void {
            return error.Canceled;
        }
    };
    try std.testing.expectError(error.Canceled, program.evaluate(std.testing.failing_allocator, &cells, &.{}, .{ .checkpoint = Cancel.check }));
    try std.testing.expectError(error.SqlProgramLimitExceeded, program.evaluate(std.testing.failing_allocator, &cells, &.{}, .{ .steps = 0 }));
}

test "SQL quantified JSONB compatibility inputs are logical while text casts still parse" {
    const a = std.testing.allocator;
    const source = try arrays.Value.init(.jsonb, &.{.{ .length = 1 }}, &.{.json(.{ .string = "alpha" })}, .{});
    for ([_][]const u8{ "$1 = ANY(items)", "needle = ANY(items)", "needle::jsonb = ANY(items)" }) |sql| {
        var compiled = try @import("compiler.zig").compileScalar(a, sql, .{});
        defer compiled.deinit();
        var program = try bindTyped(a, compiled.expression, &.{ .{ .name = "needle", .type = .json, .element_type = .jsonb }, .{ .name = "items", .type = .array, .element_type = .jsonb } }, &.{.{ .kind = .json, .element_type = .jsonb }}, .{});
        defer program.deinit();
        try std.testing.expect((try program.evaluate(std.testing.failing_allocator, &.{ .json(.{ .string = "alpha" }), .typedArray(&source) }, &.{.{ .string = "alpha" }}, .{})).value.bool);
    }
    var compiled = try @import("compiler.zig").compileScalar(a, "needle::jsonb = ANY(items)", .{});
    defer compiled.deinit();
    var program = try bindTyped(a, compiled.expression, &.{ .{ .name = "needle", .type = .string, .element_type = .text }, .{ .name = "items", .type = .array, .element_type = .jsonb } }, &.{}, .{});
    defer program.deinit();
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    try std.testing.expect((try program.evaluate(arena.allocator(), &.{ .json(.{ .string = "\"alpha\"" }), .typedArray(&source) }, &.{}, .{})).value.bool);
    try std.testing.expectError(error.SqlInvalidTextRepresentation, program.evaluate(arena.allocator(), &.{ .json(.{ .string = "alpha" }), .typedArray(&source) }, &.{}, .{}));
}

test "SQL builtin signatures reject temporal and floating MOD mismatches before evaluation" {
    const a = std.testing.allocator;
    const columns = [_]Column{
        .{ .name = "i", .type = .integer, .element_type = .int64 },
        .{ .name = "f", .type = .number, .element_type = .float64 },
        .{ .name = "r", .type = .number, .element_type = .float32 },
        .{ .name = "t", .type = .string, .element_type = .text },
    };
    for ([_][]const u8{
        "date_trunc('hour',i)", "date_part('epoch',i)",
        "date_trunc('day',t)",  "date_part(42,'2026-01-01'::datetime)",
        "mod(f,f)",             "mod(r,r)",
        "mod(i,f)",
    }) |sql| {
        var parsed = try @import("compiler.zig").compileScalar(a, sql, .{});
        defer parsed.deinit();
        try std.testing.expectError(error.SqlUndefinedFunction, inferOutput(a, parsed.expression, &columns, &.{}));
    }
    for ([_][]const u8{ "mod(i,i)", "mod(1.25,0.5)", "date_part('year','2026-01-01'::datetime)", "date_trunc('day','2026-01-01'::datetime)" }) |sql| {
        var parsed = try @import("compiler.zig").compileScalar(a, sql, .{});
        defer parsed.deinit();
        _ = try inferOutput(a, parsed.expression, &columns, &.{});
    }
}

test "SQL array navigation retains PostgreSQL int4 result identity" {
    for ([_][]const u8{ "cardinality(ARRAY[1,2])", "array_ndims(ARRAY[1,2])", "array_length(ARRAY[1,2],1)", "array_lower(ARRAY[1,2],1)", "array_upper(ARRAY[1,2],1)" }) |sql| {
        var parsed = try @import("compiler.zig").compileScalar(std.testing.allocator, sql, .{});
        defer parsed.deinit();
        const actual = try inferOutput(std.testing.allocator, parsed.expression, &.{}, &.{});
        try std.testing.expectEqual(@as(?ast.ColumnType, .integer), actual.kind);
        try std.testing.expectEqual(@as(?arrays.ElementType, .int32), actual.element_type);
    }
}

test "SQL temporal arithmetic matches PostgreSQL calendar and elapsed boundaries" {
    const a = std.testing.allocator;
    const fixture = try std.json.parseFromSlice(struct {
        vectors: []const struct { expression: []const u8, timestamp: []const u8, result: ?[]const u8, sqlstate: ?[]const u8 },
    }, a, @embedFile("fixtures/sql_temporal_arithmetic_reference.json"), .{ .ignore_unknown_fields = true });
    defer fixture.deinit();
    for (fixture.value.vectors) |vector| {
        var binary: [8]u8 = undefined;
        const bytes = try std.fmt.hexToBytes(&binary, vector.timestamp);
        const timestamp = try @import("temporal/value.zig").decode(.timestamp_tz, bytes);
        var parsed = try @import("compiler.zig").compileScalar(a, vector.expression, .{});
        defer parsed.deinit();
        // Disable constant preparation so these witnesses also exercise the
        // row evaluator used for timestamp columns, not just a folding path.
        var program = bind(a, parsed.expression, &.{.{ .name = "v", .type = .datetime }}, &.{}, .{ .constant_bytes = 0, .constant_steps = 0 }) catch |err| {
            if (vector.sqlstate) |code| {
                try std.testing.expectEqualStrings(code, @import("errors.zig").describe(err).code);
                continue;
            }
            std.debug.print("temporal arithmetic bind {s}: {s}\n", .{ vector.expression, @errorName(err) });
            return err;
        };
        defer program.deinit();
        var arena = std.heap.ArenaAllocator.init(a);
        defer arena.deinit();
        const datum = program.evaluate(arena.allocator(), &.{Datum.typedTemporal(&timestamp)}, &.{}, .{}) catch |err| {
            if (vector.sqlstate) |code| {
                try std.testing.expectEqualStrings(code, @import("errors.zig").describe(err).code);
                continue;
            }
            std.debug.print("temporal arithmetic evaluate {s}: {s}\n", .{ vector.expression, @errorName(err) });
            return err;
        };
        if (vector.sqlstate) |code| std.debug.print("temporal unexpected success binary={s} expression={s} expected={s}\n", .{ vector.timestamp, vector.expression, code });
        try std.testing.expect(vector.sqlstate == null);
        var output: [@import("temporal/text.zig").output_capacity]u8 = undefined;
        try std.testing.expectEqualStrings(vector.result.?, try @import("temporal/text.zig").format(datum.temporal().?.*, &output));
    }
}

test "SQL temporal arithmetic preserves overload identity nulls and execution budgets" {
    const a = std.testing.allocator;
    const temporal = @import("temporal/value.zig");
    const value = try @import("temporal/text.zig").parseCanonical(.timestamp_tz, "2024-01-31 12:00:00+00");
    for ([_][]const u8{ "v + INTERVAL '1 month'", "INTERVAL '1 month' + v", "v - INTERVAL '-1 month'" }) |query| {
        var parsed = try @import("compiler.zig").compileScalar(a, query, .{});
        defer parsed.deinit();
        var program = try bind(a, parsed.expression, &.{.{ .name = "v", .type = .datetime }}, &.{}, .{});
        defer program.deinit();
        try std.testing.expectEqual(temporal.Kind.timestamp_tz, program.output_type.temporal_kind.?);
        try std.testing.expect(!@import("typed_kernel.zig").supported(&program));
        var arena = std.heap.ArenaAllocator.init(a);
        defer arena.deinit();
        const result = try program.evaluate(arena.allocator(), &.{Datum.typedTemporal(&value)}, &.{}, .{});
        var output: [@import("temporal/text.zig").output_capacity]u8 = undefined;
        try std.testing.expectEqualStrings("2024-02-29 12:00:00+00", try @import("temporal/text.zig").format(result.temporal().?.*, &output));
        var none = std.heap.FixedBufferAllocator.init(&.{});
        try std.testing.expect((try program.evaluate(none.allocator(), &.{.{}}, &.{}, .{})).sql_null);
        try std.testing.expectError(error.SqlProgramLimitExceeded, program.evaluate(arena.allocator(), &.{Datum.typedTemporal(&value)}, &.{}, .{ .output_bytes = 1 }));
    }
    for ([_][]const u8{ "v + 1", "1 + v", "v * INTERVAL '1 month'", "INTERVAL '1 month' - v" }) |query| {
        var parsed = try @import("compiler.zig").compileScalar(a, query, .{});
        defer parsed.deinit();
        try std.testing.expectError(error.SqlUndefinedOperator, bind(a, parsed.expression, &.{.{ .name = "v", .type = .datetime }}, &.{}, .{}));
    }
}

test "SQL temporal arithmetic normalizes bound timestamp casts without implicit text operators" {
    const a = std.testing.allocator;
    for ([_]BindLimits{ .{}, .{ .constant_bytes = 0, .constant_steps = 0 } }) |limits| {
        var parsed = try @import("compiler.zig").compileScalar(a, "TIMESTAMPTZ '2024-01-31T13:30:00+01:30' + INTERVAL '1 month'", .{});
        defer parsed.deinit();
        var program = try bind(a, parsed.expression, &.{}, &.{}, limits);
        defer program.deinit();
        var arena = std.heap.ArenaAllocator.init(a);
        defer arena.deinit();
        const result = try program.evaluate(arena.allocator(), &.{}, &.{}, .{});
        var output: [@import("temporal/text.zig").output_capacity]u8 = undefined;
        try std.testing.expectEqualStrings("2024-02-29 12:00:00+00", try @import("temporal/text.zig").format(result.temporal().?.*, &output));
    }
}

test {
    _ = @import("range/value.zig");
    _ = @import("range/key.zig");
    _ = @import("range/binary.zig");
}

test "SQL range casts constructors accessors and predicates retain PostgreSQL domains" {
    _ = @import("typed_store.zig");
    _ = @import("parameter_frame.zig");
    _ = @import("../storage/db/relational/indexes/keys.zig");
    const a = std.testing.allocator;
    const ranges = @import("range/value.zig");
    const fixture = try std.json.parseFromSlice(struct { entries: []const struct { kind: ranges.Kind, input: []const u8, sqlstate: ?[]const u8, text: ?[]const u8 = null } }, a, @embedFile("fixtures/sql_range_reference.json"), .{ .ignore_unknown_fields = true });
    defer fixture.deinit();
    for (fixture.value.entries) |entry| {
        const escaped = try std.mem.replaceOwned(u8, a, entry.input, "'", "''");
        defer a.free(escaped);
        const expression = try std.fmt.allocPrint(a, "'{s}'::{s}", .{ escaped, @tagName(entry.kind) });
        defer a.free(expression);
        var parsed = try @import("compiler.zig").compileScalar(a, expression, .{});
        defer parsed.deinit();
        var program = bind(a, parsed.expression, &.{}, &.{}, .{}) catch |err| {
            try std.testing.expectEqualStrings(entry.sqlstate orelse return err, @import("errors.zig").describe(err).code);
            continue;
        };
        defer program.deinit();
        var arena = std.heap.ArenaAllocator.init(a);
        defer arena.deinit();
        const value = program.evaluate(arena.allocator(), &.{}, &.{}, .{}) catch |err| {
            try std.testing.expectEqualStrings(entry.sqlstate orelse return err, @import("errors.zig").describe(err).code);
            continue;
        };
        try std.testing.expect(entry.sqlstate == null);
        try std.testing.expectEqual(ranges.typeFromKind(ast.ColumnType, entry.kind), program.output_type.kind.?);
        try std.testing.expect(!value.sql_null);
        var ctx: ranges.Context = .{ .alloc = arena.allocator() };
        try std.testing.expectEqualStrings(entry.text.?, try ranges.formatLeaky(&ctx, value.range().?.*));
    }
    const cases = [_]struct { sql: []const u8, expected: []const u8 }{
        .{ .sql = "numrange(-5,15)::text", .expected = "[-5,15)" },
        .{ .sql = "daterange(DATE '2025-01-01',DATE '2025-02-01','(]')::text", .expected = "[2025-01-02,2025-02-02)" },
        .{ .sql = "tstzrange('2025-01-01T01:30:00+01:30','2025-01-02T00:00:00Z')::text", .expected = "[\"2025-01-01 00:00:00+00\",\"2025-01-02 00:00:00+00\")" },
        .{ .sql = "tsrange('2025-01-01 00:00:00','2025-01-02 00:00:00')::text", .expected = "[\"2025-01-01 00:00:00\",\"2025-01-02 00:00:00\")" },
        .{ .sql = "lower(numrange(-5,15))::text", .expected = "-5" },
        .{ .sql = "upper(numrange(-5,15))::text", .expected = "15" },
        .{ .sql = "(numrange(-5,15) @> 3::numeric)::text", .expected = "true" },
        .{ .sql = "(numrange(-5,15) && numrange(10,20))::text", .expected = "true" },
        .{ .sql = "isempty(numrange(1,1))::text", .expected = "true" },
        .{ .sql = "('[1.00,10.000)'::numrange = '[1,10)'::numrange)::text", .expected = "true" },
        .{ .sql = "('empty'::numrange < '[1,10)'::numrange)::text", .expected = "true" },
        .{ .sql = "('[1,10)'::numrange IS DISTINCT FROM '[1.00,10.000)'::numrange)::text", .expected = "false" },
    };
    for (cases) |case| {
        var parsed = try @import("compiler.zig").compileScalar(a, case.sql, .{});
        defer parsed.deinit();
        var program = try bind(a, parsed.expression, &.{}, &.{}, .{});
        defer program.deinit();
        var arena = std.heap.ArenaAllocator.init(a);
        defer arena.deinit();
        errdefer std.debug.print("range scalar {s}\n", .{case.sql});
        const value = try program.evaluate(arena.allocator(), &.{}, &.{}, .{});
        try std.testing.expectEqualStrings(case.expected, value.value.string);
    }
}

test "SQL range containment overloads match PostgreSQL polymorphic endpoint identity" {
    const a = std.testing.allocator;
    const Case = struct { expression: []const u8, sqlstate: ?[]const u8, output: struct { rows: []const []const Json } };
    const reference = try std.json.parseFromSlice(struct { operators: []const Case }, a, @embedFile("fixtures/sql_temporal_key_reference.json"), .{ .ignore_unknown_fields = true });
    defer reference.deinit();
    for (reference.value.operators) |case| {
        errdefer std.debug.print("range overload: {s}\n", .{case.expression});
        var parsed = try @import("compiler.zig").compileScalar(a, case.expression, .{});
        defer parsed.deinit();
        var program = bind(a, parsed.expression, &.{}, &.{}, .{}) catch |err| {
            try std.testing.expectEqualStrings(case.sqlstate orelse return err, @import("errors.zig").describe(err).code);
            continue;
        };
        defer program.deinit();
        var owner = std.heap.ArenaAllocator.init(a);
        defer owner.deinit();
        const actual = program.evaluate(owner.allocator(), &.{}, &.{}, .{}) catch |err| {
            try std.testing.expectEqualStrings(case.sqlstate orelse return err, @import("errors.zig").describe(err).code);
            continue;
        };
        errdefer std.debug.print("range overload: {s}\n", .{case.expression});
        try std.testing.expect(case.sqlstate == null);
        const expected = case.output.rows[0][0];
        if (expected == .null) try std.testing.expect(actual.sql_null) else {
            try std.testing.expect(!actual.sql_null);
            try std.testing.expectEqualStrings(expected.string, actual.value.string);
        }
    }
}

test "SQL temporal bins match PostgreSQL overloads signed arithmetic infinities and errors" {
    const a = std.testing.allocator;
    const Case = struct { expression: []const u8, oid: ?u32, result: ?[]const u8, sqlstate: ?[]const u8 };
    const reference = try std.json.parseFromSlice(struct { vectors: []const Case }, a, @import("parity_fixtures.zig").temporal_bin_reference, .{ .ignore_unknown_fields = true });
    defer reference.deinit();
    for (reference.value.vectors) |case| {
        var compiled = @import("compiler.zig").compileScalar(a, case.expression, .{}) catch |err| {
            std.debug.print("temporal bin compile expression={s} error={s}\n", .{ case.expression, @errorName(err) });
            return err;
        };
        defer compiled.deinit();
        var program = bind(a, compiled.expression, &.{}, &.{}, .{}) catch |err| {
            if (case.sqlstate) |expected| {
                try std.testing.expectEqualStrings(expected, @import("errors.zig").describe(err).code);
                continue;
            }
            std.debug.print("temporal bin binding expression={s} error={s}\n", .{ case.expression, @errorName(err) });
            return err;
        };
        defer program.deinit();
        var arena = std.heap.ArenaAllocator.init(a);
        defer arena.deinit();
        const datum = program.evaluate(arena.allocator(), &.{}, &.{}, .{}) catch |err| {
            if (case.sqlstate) |expected| {
                try std.testing.expectEqualStrings(expected, @import("errors.zig").describe(err).code);
                continue;
            }
            std.debug.print("temporal bin evaluation expression={s} error={s}\n", .{ case.expression, @errorName(err) });
            return err;
        };
        if (case.sqlstate) |expected| {
            std.debug.print("temporal bin expected error={s} expression={s}\n", .{ expected, case.expression });
            return error.TestUnexpectedResult;
        }
        try std.testing.expectEqual(ast.ColumnType.datetime, program.output_type.kind.?);
        const temporal_kind: @import("temporal/value.zig").Kind = program.output_type.temporal_kind orelse .timestamp_tz;
        try std.testing.expectEqual(case.oid.?, temporal_kind.oid());
        if (case.result) |expected| {
            var output: [@import("temporal/text.zig").output_capacity]u8 = undefined;
            const text = try @import("temporal/text.zig").format(datum.temporal().?.*, &output);
            try std.testing.expectEqualStrings(expected, text);
        } else try std.testing.expect(datum.sql_null);
    }
}

test "SQL temporal bins and transaction dates retain prepared types and borrow pinned clocks" {
    const a = std.testing.allocator;
    const clock = @import("statement_clock.zig");
    const temporal = @import("temporal/value.zig");
    const Case = struct { timestamp: []const u8, result: []const u8 };
    const reference = try std.json.parseFromSlice(struct { transaction_dates: []const Case }, a, @import("parity_fixtures.zig").temporal_bin_reference, .{ .ignore_unknown_fields = true });
    defer reference.deinit();
    var compiled = try @import("compiler.zig").compileScalar(a, "CURRENT_DATE", .{});
    defer compiled.deinit();
    var program = try bind(a, compiled.expression, &.{}, &.{}, .{});
    defer program.deinit();
    try std.testing.expectEqual(@as(?temporal.Kind, .date), program.output_type.temporal_kind);
    try std.testing.expect(program.constant_pool == null);
    var none = std.testing.FailingAllocator.init(a, .{ .fail_index = 0 });
    for (reference.value.transaction_dates) |case| {
        const value = try @import("temporal/text.zig").parseInput(.timestamp_tz, case.timestamp);
        var frame = try clock.Frame.init(.{ .source = .{ .io = std.testing.io }, .transaction = value.timestamp_tz, .statement = .{ .micros = 0 } });
        for (0..1024) |_| {
            const datum = try program.evaluate(none.allocator(), &.{}, &.{}, .{ .clock_values = &frame });
            try std.testing.expect(datum.temporal() == &frame.transaction_date);
            var output: [@import("temporal/text.zig").output_capacity]u8 = undefined;
            try std.testing.expectEqualStrings(case.result, try @import("temporal/text.zig").format(datum.temporal().?.*, &output));
        }
    }
    var prepared = try @import("compiler.zig").compileScalar(a, "date_bin($1,$2,$3)", .{});
    defer prepared.deinit();
    var signature = try bind(a, prepared.expression, &.{}, &.{ null, null, null }, .{});
    defer signature.deinit();
    for (signature.parameter_descriptors, [_]temporal.Kind{ .interval, .timestamp_tz, .timestamp_tz }) |descriptor, kind| {
        try std.testing.expectEqual(@as(?temporal.Kind, kind), descriptor.temporal_kind);
    }
    try std.testing.expectEqual(@as(?temporal.Kind, .timestamp_tz), signature.output_type.temporal_kind);
}

test "SQL temporal bins preserve logical ingress lazy branches and allocation failure ownership" {
    const a = std.testing.allocator;
    const Run = struct {
        fn run(fault: std.mem.Allocator) !void {
            var compiled = try @import("compiler.zig").compileScalar(fault, "date_bin('15 minutes',v,'2000-01-01')", .{});
            defer compiled.deinit();
            var program = try bind(fault, compiled.expression, &.{.{ .name = "v", .type = .datetime }}, &.{}, .{});
            defer program.deinit();
            var arena = std.heap.ArenaAllocator.init(fault);
            defer arena.deinit();
            const datum = try program.evaluate(arena.allocator(), &.{Datum.fromJson(.{ .string = "1999-12-31T23:59:59.999999Z" })}, &.{}, .{});
            var output: [@import("temporal/text.zig").output_capacity]u8 = undefined;
            try std.testing.expectEqualStrings("1999-12-31 23:45:00+00", try @import("temporal/text.zig").format(datum.temporal().?.*, &output));
        }
    };
    try Run.run(a);
    try @import("antfly_platform").allocator.checkAllAllocationFailures(a, Run.run, .{});
    for ([_][]const u8{
        "CASE WHEN false THEN date_bin(INTERVAL '1 month',TIMESTAMP '2000-01-01',TIMESTAMP '2000-01-01') ELSE TIMESTAMP '2000-01-01' END",
        "COALESCE(TIMESTAMP '2000-01-01',date_bin(INTERVAL '0',TIMESTAMP '2000-01-01',TIMESTAMP '2000-01-01'))",
        "CASE WHEN false THEN CURRENT_DATE ELSE DATE '2000-01-01' END",
    }) |text| {
        var compiled = try @import("compiler.zig").compileScalar(a, text, .{});
        defer compiled.deinit();
        var program = try bind(a, compiled.expression, &.{}, &.{}, .{});
        defer program.deinit();
        var arena = std.heap.ArenaAllocator.init(a);
        defer arena.deinit();
        _ = try program.evaluate(arena.allocator(), &.{}, &.{}, .{});
    }
}

test "SQL mutation assignment domains match PostgreSQL before physical encoding" {
    const a = std.testing.allocator;
    const Vector = struct { expression: []const u8, target: Type, result: ?[]const u8, sqlstate: ?[]const u8 };
    var golden = try std.json.parseFromSlice(struct { assignment_vectors: []const Vector }, a, @import("parity_fixtures.zig").temporal_domain_reference, .{ .ignore_unknown_fields = true });
    defer golden.deinit();
    try std.testing.expectEqual(@as(usize, 56), golden.value.assignment_vectors.len);
    for (golden.value.assignment_vectors) |vector| {
        errdefer std.debug.print("mutation assignment expression={s} target={any}\n", .{ vector.expression, vector.target });
        var compiled = try @import("compiler.zig").compileScalar(a, vector.expression, .{});
        defer compiled.deinit();
        var arena: std.heap.ArenaAllocator = .init(a);
        defer arena.deinit();
        const expression = try assignmentExpression(arena.allocator(), compiled.expression, vector.target);
        if (vector.sqlstate) |code| {
            try std.testing.expectEqualStrings("42804", code);
            try std.testing.expectError(error.SqlAssignmentTypeMismatch, bindTypedExpectedWithSettings(a, expression, &.{}, &.{}, vector.target, .{ .assignment = true }, null));
        } else {
            var program = try bindTypedExpectedWithSettings(a, expression, &.{}, &.{}, vector.target, .{ .assignment = true }, null);
            defer program.deinit();
            const value = try program.evaluate(arena.allocator(), &.{}, &.{}, .{});
            try std.testing.expectEqual(vector.result == null, value.sql_null);
            if (vector.result) |text| try std.testing.expectEqualStrings(text, value.value.string);
        }
    }
}

test "SQL mutation temporal frames preserve every precise parameter identity" {
    const a = std.testing.allocator;
    const temporal = @import("temporal/value.zig");
    const Frame = @import("parameter_frame.zig").Frame;
    const expression: ast.Scalar = .{ .literal = .{ .parameter = 1 } };
    for (std.enums.values(temporal.Kind)) |expected| {
        var program = try bindTyped(a, &expression, &.{}, &.{.{ .kind = .datetime, .temporal_kind = expected }}, .{});
        defer program.deinit();
        for (std.enums.values(temporal.Kind)) |actual| {
            var frame = try Frame.prepare(a, &.{.{ .kind = .datetime, .temporal_kind = actual }}, &.{.sql_null}, .{});
            defer frame.deinit();
            if (actual == expected) {
                const bound = try program.bindParameters(&frame);
                try std.testing.expect((try bound.evaluate(a, &.{}, .{})).sql_null);
            } else try std.testing.expectError(error.ConflictingSqlParameterTypes, program.bindParameters(&frame));
        }
    }
    var legacy = try bindTyped(a, &expression, &.{}, &.{.{ .kind = .datetime }}, .{});
    defer legacy.deinit();
    var explicit = try Frame.prepare(a, &.{.{ .kind = .datetime, .temporal_kind = .timestamp_tz }}, &.{.sql_null}, .{});
    defer explicit.deinit();
    _ = try legacy.bindParameters(&explicit);
}

test "SQL routine bound calls evaluate arguments once share work budgets and avoid row catalog callbacks" {
    const a = std.testing.allocator;
    var body = try @import("compiler.zig").compileScalar(a, "$1 = $1", .{});
    defer body.deinit();
    var program = try bindTypedExpectedWithSettings(a, body.expression, &.{}, &.{.{ .kind = .uuid, .element_type = .uuid }}, .{ .kind = .boolean }, .{}, null);
    defer program.deinit();
    var routine: @import("routine_bindings.zig").Resolved = .{ .id = 7, .generation = 1, .arguments = &.{.{ .kind = .uuid, .element_type = .uuid }}, .output = .{ .kind = .boolean, .element_type = .boolean }, .program = &program };
    const Owner = struct {
        routine: *@import("routine_bindings.zig").Resolved,
        lookups: usize = 0,
        fn resolve(raw: *anyopaque, _: Allocator, name: []const u8, args: []const @import("routine_bindings.zig").Argument) !*const @import("routine_bindings.zig").Resolved {
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.lookups += 1;
            if (!std.mem.eql(u8, name, "same_id") or args.len != 1 or args[0].type.kind != .uuid) return error.SqlUndefinedFunction;
            return self.routine;
        }
    };
    var owner: Owner = .{ .routine = &routine };
    var call = try @import("compiler.zig").compileScalar(a, "same_id(gen_random_uuid())", .{});
    defer call.deinit();
    var caller = try bind(a, call.expression, &.{}, &.{}, .{ .routines = .{ .ptr = &owner, .resolve = Owner.resolve } });
    defer caller.deinit();
    const prepared_lookups = owner.lookups;
    var arena: std.heap.ArenaAllocator = .init(a);
    defer arena.deinit();
    for (0..64) |_| {
        const result = try caller.evaluate(arena.allocator(), &.{}, &.{}, .{ .execution_io = std.testing.io });
        try std.testing.expect(result.value.bool);
    }
    try std.testing.expectEqual(prepared_lookups, owner.lookups);
    try std.testing.expectError(error.SqlProgramLimitExceeded, caller.evaluate(arena.allocator(), &.{}, &.{}, .{ .execution_io = std.testing.io, .steps = 1 }));
    try std.testing.expectError(error.SqlProgramLimitExceeded, caller.evaluate(arena.allocator(), &.{}, &.{}, .{ .execution_io = std.testing.io, .depth = 1 }));
}

test "SQL database casts bind typed VM calls once and preserve explicit assignment and NULL contexts" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const definitions = @import("routine_definition.zig");
    const bindings = @import("routine_bindings.zig");
    const CastContext = @import("../system_catalog/casts.zig").Context;
    const function = try definitions.prepare(arena.allocator(), .{ .id = 72, .generation = 1, .definition = .{ .arguments = &.{ .{ .type = .{ .scalar = .jsonb } }, .{ .type = .{ .scalar = .int32 } }, .{ .type = .{ .scalar = .boolean } } }, .result = .{ .scalar = .text }, .body = "SELECT concat($2::text,':',$3::text)", .owner = .auth_disabled } }, null, null);
    const Fixture = struct {
        function: *const bindings.Resolved,
        context: CastContext = .assignment,
        calls: usize = 0,
        fn lookup(_: *anyopaque, _: Allocator, _: []const u8, _: []const bindings.Argument) anyerror!*const bindings.Resolved {
            return error.UnexpectedFunctionLookup;
        }
        fn cast(raw: *anyopaque, _: Allocator, source: Type, target: Type, context: CastContext) anyerror!?*const bindings.Resolved {
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.calls += 1;
            if (source.kind != .json or target.kind != .string) return null;
            if (!self.context.allows(context)) return error.SqlAssignmentTypeMismatch;
            return self.function;
        }
    };
    var fixture: Fixture = .{ .function = function };
    const resolver: bindings.Resolver = .{ .ptr = &fixture, .resolve = Fixture.lookup, .resolve_cast = Fixture.cast };
    var expression = try @import("compiler.zig").compileScalar(a, "payload::text", .{});
    defer expression.deinit();
    var explicit = try bind(a, expression.expression, &.{.{ .name = "payload", .type = .json, .element_type = .jsonb }}, &.{}, .{ .routines = resolver });
    defer explicit.deinit();
    try std.testing.expectEqual(@as(usize, 1), fixture.calls);
    var scratch = std.heap.ArenaAllocator.init(a);
    defer scratch.deinit();
    for (0..10000) |index| {
        _ = scratch.reset(.retain_capacity);
        const result = try explicit.evaluate(scratch.allocator(), &.{if (index % 2 == 0) Datum.json(.null) else Datum{}}, &.{}, .{});
        try std.testing.expect(!result.sql_null);
        try std.testing.expectEqualStrings("-1:true", result.value.string);
    }
    try std.testing.expectEqual(@as(usize, 1), fixture.calls);
    var assignment_expression = try @import("compiler.zig").compileScalar(a, "payload", .{});
    defer assignment_expression.deinit();
    var assignment = try bindTypedExpectedWithSettings(a, assignment_expression.expression, &.{.{ .name = "payload", .type = .json, .element_type = .jsonb }}, &.{}, .{ .kind = .string, .element_type = .text }, .{ .routines = resolver, .assignment = true }, null);
    defer assignment.deinit();
    const assigned = try assignment.evaluate(scratch.allocator(), &.{Datum{}}, &.{}, .{});
    try std.testing.expectEqualStrings("-1:false", assigned.value.string);
    fixture.context = .explicit;
    try std.testing.expectError(error.SqlAssignmentTypeMismatch, bindTypedExpectedWithSettings(a, assignment_expression.expression, &.{.{ .name = "payload", .type = .json, .element_type = .jsonb }}, &.{}, .{ .kind = .string, .element_type = .text }, .{ .routines = resolver, .assignment = true }, null));
}

test "SQL database cast assignment carries numeric typmods through inference and execution" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const definitions = @import("routine_definition.zig");
    const bindings = @import("routine_bindings.zig");
    const CastContext = @import("../system_catalog/casts.zig").Context;
    const function = try definitions.prepare(arena.allocator(), .{ .id = 74, .generation = 1, .definition = .{ .arguments = &.{ .{ .type = .{ .scalar = .uuid } }, .{ .type = .{ .scalar = .int32 } }, .{ .type = .{ .scalar = .boolean } } }, .result = .{ .scalar = .numeric }, .body = "SELECT $2::numeric", .owner = .auth_disabled } }, null, null);
    const Fixture = struct {
        function: *const bindings.Resolved,
        fn lookup(_: *anyopaque, _: Allocator, _: []const u8, _: []const bindings.Argument) anyerror!*const bindings.Resolved {
            return error.UnexpectedFunctionLookup;
        }
        fn cast(raw: *anyopaque, _: Allocator, source: Type, target: Type, _: CastContext) anyerror!?*const bindings.Resolved {
            if (source.kind != .uuid or target.element_type != .numeric) return null;
            return (@as(*@This(), @ptrCast(@alignCast(raw)))).function;
        }
    };
    var fixture: Fixture = .{ .function = function };
    const resolver: bindings.Resolver = .{ .ptr = &fixture, .resolve = Fixture.lookup, .resolve_cast = Fixture.cast };
    var expression = try @import("compiler.zig").compileScalar(a, "payload", .{});
    defer expression.deinit();
    const modifier: @import("../common/sql_builtin_type.zig").NumericModifier = .{ .precision = 8, .scale = 2 };
    var program = try bindTypedExpectedWithSettings(a, expression.expression, &.{.{ .name = "payload", .type = .uuid, .element_type = .uuid }}, &.{}, .{ .kind = .number, .element_type = .numeric, .numeric_modifier = modifier }, .{ .routines = resolver, .assignment = true }, null);
    defer program.deinit();
    try std.testing.expectEqualDeep(modifier, program.output_type.numeric_modifier.?);
    const result = try program.evaluate(arena.allocator(), &.{Datum.fromJson(.{ .string = "a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11" })}, &.{}, .{});
    var context: @import("numeric/value.zig").Context = .{ .alloc = arena.allocator() };
    const encoded = try @import("numeric/value.zig").format(&context, result.numeric.?.*);
    try std.testing.expectEqualStrings("524294", encoded);
    fixture.function = try definitions.prepare(arena.allocator(), .{ .id = 75, .generation = 1, .definition = .{ .arguments = &.{.{ .type = .{ .scalar = .uuid } }}, .result = .{ .scalar = .numeric }, .body = "SELECT 123.456::numeric", .owner = .auth_disabled } }, null, null);
    var constrained = try bindTypedExpectedWithSettings(a, expression.expression, &.{.{ .name = "payload", .type = .uuid, .element_type = .uuid }}, &.{}, .{ .kind = .number, .element_type = .numeric, .numeric_modifier = modifier }, .{ .routines = resolver, .assignment = true }, null);
    defer constrained.deinit();
    const rounded = try constrained.evaluate(arena.allocator(), &.{Datum{}}, &.{}, .{});
    try std.testing.expectEqualStrings("123.46", try @import("numeric/value.zig").format(&context, rounded.numeric.?.*));
}

test "SQL bytea length overloads preserve binary, null and text semantics" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    for ([_]struct { sql: []const u8, expected: ?i64 }{
        .{ .sql = "length('\\x00ff'::bytea)", .expected = 2 },
        .{ .sql = "octet_length('\\x'::bytea)", .expected = 0 },
        .{ .sql = "bit_length('\\x00ff'::bytea)", .expected = 16 },
        .{ .sql = "octet_length(NULL::bytea)", .expected = null },
        .{ .sql = "length('é')", .expected = 1 },
        .{ .sql = "octet_length('é')", .expected = 2 },
    }) |case| {
        var parsed = try @import("compiler.zig").compileScalar(a, case.sql, .{});
        defer parsed.deinit();
        var bound = try bindTyped(a, parsed.expression, &.{}, &.{}, .{});
        defer bound.deinit();
        try std.testing.expect(bound.output_type.element_type == .int32);
        const result = try bound.evaluate(arena.allocator(), &.{}, &.{}, .{});
        if (case.expected) |expected|
            try std.testing.expectEqual(expected, result.value.integer)
        else
            try std.testing.expect(result.sql_null);
    }
}

test "SQL bytea conversions own typed parameters and compose with JSON predicates" {
    _ = @import("bytea_value.zig");
    _ = @import("text_conversion.zig");
    const a = std.testing.allocator;
    const compiler = @import("compiler.zig");
    var compiled = try compiler.compileScalar(a, "convert_from($1,'UTF8')::jsonb", .{});
    defer compiled.deinit();
    var program = try bindTyped(a, compiled.expression, &.{}, &.{}, .{});
    defer program.deinit();
    try std.testing.expectEqual(ast.ColumnType.bytea, program.parameter_descriptors[0].kind.?);
    var frame = try @import("parameter_frame.zig").Frame.prepare(a, program.parameter_descriptors, &.{.{ .text = "{\"source\":\"decoded\"}" }}, .{});
    defer frame.deinit();
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const output = try (try program.bindParameters(&frame)).evaluate(arena.allocator(), &.{}, .{});
    try std.testing.expectEqualStrings("decoded", output.value.object.get("source").?.string);
    var predicate_sql = try compiler.compileScalar(a, "jsonb_typeof(convert_from($1,'UTF8')::jsonb) = 'object'", .{});
    defer predicate_sql.deinit();
    var predicate = try bindTyped(a, predicate_sql.expression, &.{}, &.{}, .{});
    defer predicate.deinit();
    try std.testing.expect((try (try predicate.bindParameters(&frame)).evaluate(arena.allocator(), &.{}, .{})).value.bool);
    for ([_][]const u8{ "convert_from(convert_to('café','UTF8'),'UTF8')", "convert_from('\\x636166e9'::bytea,'LATIN1')", "convert_from('caf\\351','LATIN1')" }) |sql| {
        var parsed = try compiler.compileScalar(a, sql, .{});
        defer parsed.deinit();
        var bound = try bindTyped(a, parsed.expression, &.{}, &.{}, .{});
        defer bound.deinit();
        try std.testing.expectEqualStrings("café", (try bound.evaluate(arena.allocator(), &.{}, &.{}, .{})).value.string);
    }
    var wrong = try compiler.compileScalar(a, "convert_from('text'::text,'UTF8')", .{});
    defer wrong.deinit();
    try std.testing.expectError(error.SqlUndefinedFunction, bindTyped(a, wrong.expression, &.{}, &.{}, .{}));
}

test "pgcrypto SQL bytea convert binds binary data and strict text operands" {
    const a = std.testing.allocator;
    const compiler = @import("compiler.zig");
    const Frame = @import("parameter_frame.zig").Frame;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    var parsed = try compiler.compileScalar(a, "pg_catalog.convert($1,$2,$3)", .{});
    defer parsed.deinit();
    var bound = try bindTyped(a, parsed.expression, &.{}, &.{}, .{});
    defer bound.deinit();
    try std.testing.expect(bound.output_type.kind == .bytea);
    try std.testing.expect(bound.parameter_descriptors[0].kind == .bytea);
    for (bound.parameter_descriptors[1..]) |descriptor| try std.testing.expect(descriptor.kind == .string);
    var frame = try Frame.prepare(a, bound.parameter_descriptors, &.{ .{ .text = "\\x80e9" }, .{ .text = "Windows 1252" }, .{ .text = "UTF-8" } }, .{});
    defer frame.deinit();
    const ready = try bound.bindParameters(&frame);
    const converted = try ready.evaluate(arena.allocator(), &.{}, .{});
    try std.testing.expectEqualSlices(u8, "€é", converted.bytes().?);
    try std.testing.expectEqualSlices(u8, "\x80\xe9", frame.values[0].bytes().?);
    try std.testing.expectError(error.SqlProgramLimitExceeded, ready.evaluate(std.testing.failing_allocator, &.{}, .{ .output_bytes = @sizeOf(Bytea.Value) + 4 }));
    // A previous expression consumed one byte. Reject the five-byte
    // conversion before allocation even when the nominal limit would fit.
    var shared: EvaluationBudget = .{ .work = .{ .alloc = a }, .output_bytes = 1 };
    const limits: EvalLimits = .{ .output_bytes = @sizeOf(Bytea.Value) + 5, .shared_budget = &shared };
    try std.testing.expectError(error.SqlProgramLimitExceeded, ready.evaluate(std.testing.failing_allocator, &.{}, limits));

    var identity = try Frame.prepare(a, bound.parameter_descriptors, &.{ .{ .text = "\\x81" }, .{ .text = "WIN1250" }, .{ .text = "SQL_ASCII" } }, .{});
    defer identity.deinit();
    const borrowed = try (try bound.bindParameters(&identity)).evaluate(std.testing.failing_allocator, &.{}, .{});
    try std.testing.expect(borrowed.bytes().?.ptr == identity.values[0].bytes().?.ptr);
    for ([_][]const u8{
        "convert(NULL::bytea, 'bad', 'unknown')",
        "convert(gen_random_bytes(0), NULL::text, 'UTF8')",
        "convert(gen_random_bytes(0), 'UTF8', NULL::text)",
    }) |sql| {
        var expression = try compiler.compileScalar(a, sql, .{});
        defer expression.deinit();
        var program = try bindTyped(a, expression.expression, &.{}, &.{}, .{});
        defer program.deinit();
        try std.testing.expect((try program.evaluate(arena.allocator(), &.{}, &.{}, .{})).sql_null);
    }
    for ([_][]const u8{
        "convert('x'::text, 'UTF8', 'UTF8')",
        "convert('x', 'UTF8')",
        "convert('x', 1, 'UTF8')",
        "convert('x', 'UTF8', 1)",
    }) |sql| {
        var expression = try compiler.compileScalar(a, sql, .{});
        defer expression.deinit();
        try std.testing.expectError(error.SqlUndefinedFunction, bindTyped(a, expression.expression, &.{}, &.{}, .{}));
    }
}

test "SQL bytea PostgreSQL reference preserves strict codecs types and diagnostics" {
    const Fixture = struct { scalars: []const struct { sql: []const u8, value: Json, oid: ?u32, sqlstate: ?[]const u8 } };
    const a = std.testing.allocator;
    var reference = try std.json.parseFromSlice(Fixture, a, @import("parity_fixtures.zig").bytea_reference, .{ .ignore_unknown_fields = true });
    defer reference.deinit();
    try std.testing.expectEqual(@as(usize, 1058), reference.value.scalars.len);
    for (reference.value.scalars) |entry| {
        errdefer std.debug.print("bytea reference expression={s}\n", .{entry.sql});
        var compiled = try @import("compiler.zig").compileScalar(a, entry.sql, .{});
        defer compiled.deinit();
        var program = bindTyped(a, compiled.expression, &.{}, &.{}, .{}) catch |err| {
            try std.testing.expectEqualStrings(entry.sqlstate orelse return err, @import("errors.zig").describe(err).code);
            continue;
        };
        defer program.deinit();
        var arena = std.heap.ArenaAllocator.init(a);
        defer arena.deinit();
        const result = program.evaluate(arena.allocator(), &.{}, &.{}, .{}) catch |err| {
            try std.testing.expectEqualStrings(entry.sqlstate orelse return err, @import("errors.zig").describe(err).code);
            continue;
        };
        try std.testing.expect(entry.sqlstate == null);
        try std.testing.expectEqual(entry.value == .null, result.sql_null);
        try std.testing.expectEqual(entry.oid.?, @as(u32, if (program.output_type.kind == .bytea) 17 else if (program.output_type.kind == .json) 3802 else 25));
        if (!result.sql_null) {
            const value = if (result.bytes()) |bytes| Json{ .string = try Bytea.formatAlloc(arena.allocator(), bytes, 4096) } else result.value;
            try std.testing.expectEqual(std.math.Order.eq, try compare(entry.value, value));
        }
    }
}

test "SQL bytea UTF8 prepared conversion borrows immutable input with zero row allocations" {
    const a = std.testing.allocator;
    var compiled = try @import("compiler.zig").compileScalar(a, "convert_from($1,'UTF8')", .{});
    defer compiled.deinit();
    var program = try bindTyped(a, compiled.expression, &.{}, &.{}, .{});
    defer program.deinit();
    var frame = try @import("parameter_frame.zig").Frame.prepare(a, program.parameter_descriptors, &.{.{ .text = "immutable café payload" }}, .{});
    defer frame.deinit();
    const prepared = try program.bindParameters(&frame);
    var none = std.heap.FixedBufferAllocator.init(&.{});
    const start = std.Io.Clock.now(.awake, std.testing.io).nanoseconds;
    for (0..10000) |_| {
        const output = try prepared.evaluate(none.allocator(), &.{}, .{});
        try std.testing.expect(output.value.string.ptr == frame.values[0].bytes().?.ptr);
    }
    std.debug.print("SQL UTF8 conversion: rows=10000 parameter_decode_count=1 row_scratch_bytes=0 elapsed_ns={}\n", .{std.Io.Clock.now(.awake, std.testing.io).nanoseconds - start});
}

test "SQL phonetic prepared programs retain typed nullability and match PostgreSQL row kernels" {
    const a = std.testing.allocator;
    var fixture = try std.json.parseFromSlice(struct { values: []const struct { input: []const u8, soundex: []const u8, difference: i32 }, probes: []const struct { sql: []const u8, code: []const u8 } }, a, @import("parity_fixtures.zig").phonetic_reference, .{ .ignore_unknown_fields = true });
    defer fixture.deinit();
    var region: std.heap.ArenaAllocator = .init(a);
    defer region.deinit();
    const owned = region.allocator();
    var parsed = try @import("compiler.zig").compileScalar(owned, "soundex($1)", .{});
    defer parsed.deinit();
    var parameters: [1]?ast.ColumnType = .{.string};
    var first = try bind(owned, parsed.expression, &.{}, &parameters, .{});
    defer first.deinit();
    var second_parsed = try @import("compiler.zig").compileScalar(owned, "difference($1,'Robert')", .{});
    defer second_parsed.deinit();
    var second = try bind(owned, second_parsed.expression, &.{}, &parameters, .{});
    defer second.deinit();
    const kind = try inferOutput(owned, second_parsed.expression, &.{}, &parameters);
    try std.testing.expectEqual(ast.ColumnType.integer, kind.kind.?);
    try std.testing.expectEqual(arrays.ElementType.int32, kind.element_type.?);
    var scratch: std.heap.ArenaAllocator = .init(a);
    defer scratch.deinit();
    for (fixture.value.values) |entry| {
        _ = scratch.reset(.retain_capacity);
        const values = [_]Json{.{ .string = entry.input }};
        const text_value = try first.evaluate(scratch.allocator(), &.{}, &values, .{});
        const difference_value = try second.evaluate(scratch.allocator(), &.{}, &values, .{});
        try std.testing.expectEqualStrings(entry.soundex, text_value.value.string);
        try std.testing.expectEqual(@as(i64, entry.difference), difference_value.value.integer);
    }
    try std.testing.expect((try first.evaluate(owned, &.{}, &.{.null}, .{})).sql_null);
    try std.testing.expect((try second.evaluate(owned, &.{}, &.{.null}, .{})).sql_null);
    for (fixture.value.probes) |probe| {
        try std.testing.expectEqualStrings("42883", probe.code);
        var invalid = try @import("compiler.zig").compileScalar(a, probe.sql["SELECT ".len..], .{});
        defer invalid.deinit();
        try std.testing.expectError(error.SqlUndefinedFunction, bind(a, invalid.expression, &.{}, &.{}, .{}));
    }
    var uuid = try @import("compiler.zig").compileScalar(owned, "uuid_generate_v4()", .{});
    defer uuid.deinit();
    var program = try bind(owned, uuid.expression, &.{}, &.{}, .{});
    defer program.deinit();
    try std.testing.expectEqual(Volatility.@"volatile", Function.gen_random_uuid.volatility());
    const generated = try program.evaluate(owned, &.{}, &.{}, .{ .execution_io = std.testing.io });
    try std.testing.expectEqual(@as(usize, 36), generated.value.string.len);
    try std.testing.expectEqual(@as(u8, '4'), generated.value.string[14]);
}

test "SQL trigger-compatible PostgreSQL array subscripts preserve bounds rank NULLs and element widths" {
    for ([_][]const u8{
        "('[0:1]={a,b}'::text[])[0] = 'a'",
        "('[-2:-1]={a,b}'::text[])[-1] = 'b'",
        "(ARRAY[[1,2],[3,4]])[2][1] = 3",
        "(ARRAY[[1,2],[3,4]])[2] IS NULL",
        "(ARRAY[1,2])[0] IS NULL",
        "(ARRAY[1,NULL])[2] IS NULL",
        "(ARRAY[1,2])[NULL] IS NULL",
        "(NULL::int4[])[1] IS NULL",
        "(ARRAY[1.25::numeric(4,2)])[1] = 1.25",
    }) |sql| {
        var parsed = try @import("compiler.zig").compileScalar(std.testing.allocator, sql, .{});
        defer parsed.deinit();
        var program = try bind(std.testing.allocator, parsed.expression, &.{}, &.{}, .{});
        defer program.deinit();
        var arena: std.heap.ArenaAllocator = .init(std.testing.allocator);
        defer arena.deinit();
        const result = try program.evaluate(arena.allocator(), &.{}, &.{}, .{});
        try std.testing.expect(!result.sql_null and result.value == .bool and result.value.bool);
    }
    var parsed = try @import("compiler.zig").compileScalar(std.testing.allocator, "(ARRAY[1]::int2[])[1]", .{});
    defer parsed.deinit();
    var program = try bind(std.testing.allocator, parsed.expression, &.{}, &.{}, .{});
    defer program.deinit();
    try std.testing.expectEqual(arrays.ElementType.int16, program.output_type.element_type.?);
}

test "SQL trigger-compatible array subscripts retain PostgreSQL grammar and demanded index errors" {
    for ([_][]const u8{ "ARRAY[1,2][1]", "string_to_array('a,b',',')[1]", "CAST(ARRAY[1,2] AS int4[])[1]" }) |sql| {
        try std.testing.expectError(error.InvalidSqlSyntax, @import("compiler.zig").compileScalar(std.testing.allocator, sql, .{}));
    }
    for ([_]struct { sql: []const u8, err: anyerror }{
        .{ .sql = "(NULL::int4[])[1/0]", .err = error.SqlDivisionByZero },
        .{ .sql = "(ARRAY[1,2])[999999999999]", .err = error.SqlNumericOutOfRange },
    }) |case| {
        var parsed = try @import("compiler.zig").compileScalar(std.testing.allocator, case.sql, .{});
        defer parsed.deinit();
        var program = try bind(std.testing.allocator, parsed.expression, &.{}, &.{}, .{});
        defer program.deinit();
        var arena: std.heap.ArenaAllocator = .init(std.testing.allocator);
        defer arena.deinit();
        try std.testing.expectError(case.err, program.evaluate(arena.allocator(), &.{}, &.{}, .{}));
    }
}

test "SQL bounded linear certificates retain segment axes and exact numeric domains" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const N = @import("cypher").linear_numeric;
    const columns = [_]Column{ .{ .name = "a", .type = .integer }, .{ .name = "b", .type = .integer } };
    const fields = [_]@import("cypher").linear_bounds.Field{
        .{ .name = "a", .bounds = .{ .low = 0, .high = 1024 }, .numeric = try N.Form.column(arena.allocator(), .{ .low = 0, .high = 1024 }, 2, 0) },
        .{ .name = "b", .bounds = .{ .low = 0, .high = 1024 }, .numeric = try N.Form.column(arena.allocator(), .{ .low = 0, .high = 1024 }, 2, 1) },
    };
    const Case = struct { sql: []const u8, admitted: bool, total: bool = false };
    for ([_]Case{
        .{ .sql = "a+b", .admitted = true, .total = true },
        .{ .sql = "a-b", .admitted = true },
        .{ .sql = "2.0*a", .admitted = true },
        .{ .sql = "CAST(a AS numeric)*2.0", .admitted = true },
        .{ .sql = "CAST(a AS numeric(6,1))*2.0", .admitted = false },
        .{ .sql = "(a+b)/2.0", .admitted = false },
        .{ .sql = "CAST(a+b AS float8)/2.0", .admitted = true, .total = true },
        .{ .sql = "CAST(a AS float8)*2", .admitted = true },
        .{ .sql = "0.1*a", .admitted = false },
        .{ .sql = "a/3.0", .admitted = false },
        .{ .sql = "a/2", .admitted = false },
        .{ .sql = "a/0.0", .admitted = false },
        .{ .sql = "a/1152921504606846976.0", .admitted = false },
        .{ .sql = "(a+9223372036854775807)-b", .admitted = false },
        .{ .sql = "a*b", .admitted = false },
    }) |entry| {
        errdefer std.debug.print("numeric certificate expression={s}\n", .{entry.sql});
        var compiled = try @import("compiler.zig").compileScalar(a, entry.sql, .{});
        defer compiled.deinit();
        var program = try bind(a, compiled.expression, &columns, &.{}, .{});
        defer program.deinit();
        const proof = try program.numericProof(arena.allocator(), &columns, &fields, &.{});
        try std.testing.expectEqual(entry.admitted, proof != null);
        if (entry.admitted) try std.testing.expect(program.numericLinearCandidate());
        if (proof) |form| try std.testing.expectEqual(entry.total, form.total());
    }
}

test "SQL polynomial certificates retain every narrow integer intermediate" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const columns = [_]Column{.{ .name = "n", .type = .integer, .element_type = .int32 }};
    const fields = [_]@import("cypher").linear_bounds.Field{.{ .name = "n", .bounds = .{ .low = 0, .high = 50000 }, .polynomial = try @import("cypher").statistic.Form.column(arena.allocator(), 1, 0, 50000) }};
    for ([_][]const u8{ "n*n", "(n+2147483647)-2147483647" }) |sql| {
        var compiled = try @import("compiler.zig").compileScalar(a, sql, .{});
        defer compiled.deinit();
        var program = try bind(a, compiled.expression, &columns, &.{}, .{});
        defer program.deinit();
        try std.testing.expect(try program.statisticProof(arena.allocator(), &columns, &fields, &.{}) == null);
        const numeric_fields = [_]@import("cypher").linear_bounds.Field{.{ .name = "n", .bounds = .{ .low = 0, .high = 50000 }, .numeric = try @import("cypher").linear_numeric.Form.column(arena.allocator(), .{ .low = 0, .high = 50000 }, 1, 0) }};
        try std.testing.expect(try program.numericProof(arena.allocator(), &columns, &numeric_fields, &.{}) == null);
        try std.testing.expectError(error.SqlNumericOutOfRange, program.evaluate(arena.allocator(), &.{Datum.json(.{ .integer = 50000 })}, &.{}, .{}));
    }
}

test "SQL integer statistic casts retain value and checked width" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const columns = [_]Column{.{ .name = "n", .type = .integer, .element_type = .int32 }};
    const fields = [_]@import("cypher").linear_bounds.Field{.{ .name = "n", .bounds = .{ .low = 0, .high = 50000 }, .polynomial = try @import("cypher").statistic.Form.column(arena.allocator(), 1, 0, 50000) }};
    var compiled = try @import("compiler.zig").compileScalar(a, "CAST(n AS bigint)*CAST(n AS bigint)", .{});
    defer compiled.deinit();
    var program = try bind(a, compiled.expression, &columns, &.{}, .{});
    defer program.deinit();
    try std.testing.expect(program.statisticCandidate());
    try std.testing.expect(try program.statisticProof(arena.allocator(), &columns, &fields, &.{}) != null);
    try std.testing.expectEqual(@as(i64, 2500000000), (try program.evaluate(arena.allocator(), &.{Datum.json(.{ .integer = 50000 })}, &.{}, .{})).value.integer);
}

test "SQL serialized scalar fragments reconstruct unique column dependencies for sparse readers" {
    const instructions: []const Instruction = &.{
        .{ .type = .{ .kind = .boolean }, .operation = .{ .column = 5 } },
        .{ .type = .{ .kind = .boolean }, .operation = .{ .column = 5 } },
        .{ .type = .{ .kind = .boolean }, .operation = .{ .binary = .{ .op = .@"or", .left = 0, .right = 1 } } },
    };
    var program = try Program.fromTypedInstructions(std.testing.allocator, instructions, 2, .{ .kind = .boolean }, .{});
    defer program.deinit();
    try std.testing.expectEqualSlices(u32, &.{5}, program.required_columns);
}

test "SQL derived column reads share invocation work and byte admission with the VM" {
    const a = std.testing.allocator;
    var region = std.heap.ArenaAllocator.init(a);
    defer region.deinit();
    const sa = region.allocator();
    var context: @import("numeric/value.zig").Context = .{ .alloc = sa };
    const number = try @import("numeric/value.zig").parse(&context, "123456789.01");
    const instructions: []const Instruction = &.{.{ .type = .{ .kind = .boolean }, .operation = .{ .literal = .{ .bool = true } } }};
    var program = try Program.fromTypedInstructions(a, instructions, 0, .{ .kind = .boolean }, .{});
    defer program.deinit();
    var budget: EvaluationBudget = .{ .work = .{ .alloc = sa, .remaining = 65536 } };
    const limits: EvalLimits = .{ .output_bytes = 16, .shared_budget = &budget };
    const value = Datum.typedNumeric(&number.value);
    const descriptor: Type = .{ .kind = .number, .element_type = .numeric };
    try std.testing.expect((try program.readColumnValue(sa, value, descriptor, .identity, limits)).value == .string);
    try std.testing.expect(budget.output_bytes > 0);
    try std.testing.expectError(error.SqlProgramLimitExceeded, program.readColumnValue(sa, value, descriptor, .identity, limits));
    try std.testing.expectError(error.SqlProgramLimitExceeded, program.evaluate(sa, &.{}, &.{}, limits));
}

test "SQL package native callbacks retain strict lazy typed execution and preparation-only lookup" {
    const a = std.testing.allocator;
    var body = try @import("compiler.zig").compileScalar(a, "NULL::bigint", .{});
    defer body.deinit();
    var shape = try bind(a, body.expression, &.{}, &.{}, .{});
    defer shape.deinit();
    const State = struct {
        calls: usize = 0,
        resolves: usize = 0,
        routine: *@import("routine_bindings.zig").Resolved,
        fn invoke(raw: *anyopaque, _: Allocator, args: []const Datum, _: EvalLimits) !Datum {
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.calls += 1;
            if (args.len != 1 or args[0].sql_null or args[0].value != .integer) return error.SqlTypeMismatch;
            return .json(.{ .integer = args[0].value.integer + 1 });
        }
        fn resolve(raw: *anyopaque, _: Allocator, name: []const u8, _: []const @import("routine_bindings.zig").Argument) !*const @import("routine_bindings.zig").Resolved {
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.resolves += 1;
            if (!std.mem.eql(u8, name, "package_increment")) return error.SqlUndefinedFunction;
            return self.routine;
        }
        fn canceled(_: ?*anyopaque) !void {
            return error.Canceled;
        }
    };
    var routine: @import("routine_bindings.zig").Resolved = .{ .id = 7, .generation = 1, .arguments = &.{.{ .kind = .integer, .element_type = .int64 }}, .output = .{ .kind = .integer, .element_type = .int64 }, .program = &shape, .strict = true };
    var state: State = .{ .routine = &routine };
    routine.native_call = .{ .ptr = &state, .invoke = State.invoke };
    const queries = [_]struct { sql: []const u8, expected: ?i64, calls: usize }{
        .{ .sql = "package_increment(5)", .expected = 6, .calls = 1 },
        .{ .sql = "package_increment(NULL)", .expected = null, .calls = 0 },
        .{ .sql = "CASE WHEN false THEN package_increment(5) ELSE 9 END", .expected = 9, .calls = 0 },
    };
    for (queries) |query| {
        var compiled = try @import("compiler.zig").compileScalar(a, query.sql, .{});
        defer compiled.deinit();
        var program = try bind(a, compiled.expression, &.{}, &.{}, .{ .routines = .{ .ptr = &state, .resolve = State.resolve } });
        defer program.deinit();
        const before = state.calls;
        const resolves = state.resolves;
        const value = try program.evaluate(a, &.{}, &.{}, .{});
        if (query.expected) |expected| try std.testing.expectEqual(expected, value.value.integer) else try std.testing.expect(value.sql_null);
        try std.testing.expectEqual(before + query.calls, state.calls);
        try std.testing.expectEqual(resolves, state.resolves);
    }
    const before = state.calls;
    try std.testing.expectError(error.Canceled, Program.invokeRoutine(&routine, a, &.{.json(.{ .integer = 1 })}, .{ .checkpoint = State.canceled }));
    try std.testing.expectEqual(before, state.calls);
}

test "time series date_bin is repeatable within a statement" {
    var compiled = try @import("compiler.zig").compileScalar(std.testing.allocator, "date_bin('5m', '2026-11-06T12:07:30Z'::datetime, '1970-01-01T00:02:00Z'::datetime)", .{});
    defer compiled.deinit();
    var program = try bind(std.testing.allocator, compiled.expression, &.{}, &.{}, .{});
    defer program.deinit();
    try std.testing.expect(program.repeatable());
}

test "SQL document view deferred read failures obey CASE COALESCE and actual loader demand" {
    const a = std.testing.allocator;
    // Declared read-column failures are datatype mismatches, distinct from
    // generic invalid parameters. Closed transport/spill tags stay unchanged.
    try std.testing.expectEqual(@as(u8, 1), @backingInt(ReadFailure.type_mismatch));
    try std.testing.expectEqual(@as(?ReadFailure, .type_mismatch), ReadFailure.fromError(error.SqlTypeMismatch));
    try std.testing.expectEqual(@as(?ReadFailure, .type_mismatch), ReadFailure.fromError(error.SqlAssignmentTypeMismatch));
    try std.testing.expectEqualStrings("42804", @import("errors.zig").describe(ReadFailure.type_mismatch.raise()).code);
    try std.testing.expectEqualStrings("22023", @import("errors.zig").describe(error.SqlTypeMismatch).code);
    const failures = [_]Datum{ .deferredReadFailure(.type_mismatch), .deferredReadFailure(.numeric_out_of_range) };
    const Loader = struct {
        value: Datum,
        calls: usize = 0,
        fn read(raw: *anyopaque, _: Allocator, _: u32, _: ColumnRead) anyerror!Datum {
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.calls += 1;
            return self.value;
        }
    };
    for ([_]struct { sql: []const u8, demanded: bool }{
        .{ .sql = "CASE WHEN true THEN 'kept' ELSE bad END", .demanded = false },
        .{ .sql = "CASE WHEN false THEN 'kept' ELSE bad END", .demanded = true },
        .{ .sql = "COALESCE('kept', bad)", .demanded = false },
        .{ .sql = "COALESCE(CAST(NULL AS TEXT), bad)", .demanded = true },
        .{ .sql = "bad", .demanded = true },
        .{ .sql = "bad IS NULL", .demanded = true },
    }) |case| {
        var compiled = try @import("compiler.zig").compileScalar(a, case.sql, .{});
        defer compiled.deinit();
        var program = try bind(a, compiled.expression, &.{.{ .name = "bad", .type = .string }}, &.{}, .{});
        defer program.deinit();
        for (failures) |failure| {
            var arena = std.heap.ArenaAllocator.init(a);
            defer arena.deinit();
            if (case.demanded) try std.testing.expectError(failure.read_failure.?.raise(), program.evaluate(arena.allocator(), &.{failure}, &.{}, .{})) else {
                const result = try program.evaluate(arena.allocator(), &.{failure}, &.{}, .{});
                try std.testing.expectEqualStrings("kept", result.value.string);
            }
            var loader: Loader = .{ .value = failure };
            const limits: EvalLimits = .{ .column_loader = .{ .context = &loader, .read = Loader.read } };
            if (case.demanded) try std.testing.expectError(failure.read_failure.?.raise(), program.evaluate(arena.allocator(), &.{}, &.{}, limits)) else {
                const result = try program.evaluate(arena.allocator(), &.{}, &.{}, limits);
                try std.testing.expectEqualStrings("kept", result.value.string);
            }
            try std.testing.expectEqual(@as(usize, if (case.demanded) 1 else 0), loader.calls);
        }
    }
    // Allocation/cancellation/IO/authorization can never become row data.
    for ([_]anyerror{ error.OutOfMemory, error.QueryCanceled, error.Forbidden, error.StorageBusy }) |cause| try std.testing.expect(ReadFailure.fromError(cause) == null);
}

test "pgcrypto digest and core SHA-2 share bounded bytea results" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const allocator = arena.allocator();
    for ([_]struct { sql: []const u8, expected: []const u8 }{
        .{ .sql = "sha224('\\x0001ff807f'::bytea)", .expected = "a08e70ce6ddb3402a79921f938fb20a6660c39e2e0cd92a9c6d22f4e" },
        .{ .sql = "pg_catalog.sha256('\\x0001ff807f')", .expected = "a7bdecc019b926fd25ab897060a618043e23421448d44e161dbf676fff82e8dc" },
        .{ .sql = "sha384('\\x0001ff807f')", .expected = "7ab266fcdd79d43769931276c593bc6be94265017b6d640d6d74ed9b722e1789e9640ff1eeee23d0506947538a3bafba" },
        .{ .sql = "pg_catalog.sha512('\\x0001ff807f'::bytea)", .expected = "9ab88408e822a945451f3671c0ba3080527f1dd968941cd4e90cf17047edb1658e87b7ea416c2ae10ab1a46fbbf6bedbcdcb76bb0036f8d44208df33d72ede0c" },
    }) |case| {
        var compiled = try @import("compiler.zig").compileScalar(a, case.sql, .{});
        defer compiled.deinit();
        var program = try bind(a, compiled.expression, &.{}, &.{}, .{});
        defer program.deinit();
        try std.testing.expectEqual(ast.ColumnType.bytea, program.output_type.kind.?);
        var expected: [64]u8 = undefined;
        const bytes = try std.fmt.hexToBytes(expected[0 .. case.expected.len / 2], case.expected);
        const result = try program.evaluate(allocator, &.{}, &.{}, .{});
        try std.testing.expectEqualSlices(u8, bytes, result.bytes().?);
        try std.testing.expectError(error.SqlProgramLimitExceeded, program.evaluate(allocator, &.{}, &.{}, .{ .output_bytes = 0 }));
    }
    var nullable = try @import("compiler.zig").compileScalar(a, "sha256(NULL)", .{});
    defer nullable.deinit();
    var strict = try bind(a, nullable.expression, &.{}, &.{}, .{});
    defer strict.deinit();
    try std.testing.expect((try strict.evaluate(allocator, &.{}, &.{}, .{})).sql_null);
    for ([_][]const u8{ "sha224()", "sha256('abc'::text)", "sha384(42)", "sha512('abc','sha512')" }) |query| {
        var invalid = try @import("compiler.zig").compileScalar(a, query, .{});
        defer invalid.deinit();
        try std.testing.expectError(error.SqlUndefinedFunction, bind(a, invalid.expression, &.{}, &.{}, .{}));
    }
}

test "pgcrypto armor and key ID signatures resolve before strict NULL evaluation" {
    const a = std.testing.allocator;
    const compiler = @import("compiler.zig");
    const routines = @import("routine_bindings.zig");
    const Owner = struct {
        fn resolve(_: *anyopaque, _: Allocator, _: []const u8, _: []const routines.Argument) anyerror!*const routines.Resolved {
            return error.UnexpectedRoutineLookup;
        }
    };
    var owner: u8 = 0;
    try std.testing.expect(builtinFunction("pg_catalog\x00armor"));
    try std.testing.expect(!builtinFunction("public\x00custom_armor"));
    for ([_][]const u8{
        "armor()",
        "armor(NULL::bytea, NULL::text[])",
        "armor(NULL::bytea, NULL::text[], NULL::text[], NULL::text[])",
        "dearmor()",
        "dearmor(NULL::text, NULL::text)",
        "pgp_key_id()",
        "pgp_key_id(NULL::bytea, NULL::bytea)",
        "armor(10)",
        "dearmor(NULL::bytea)",
        "pgp_key_id(NULL::text)",
        "pg_catalog.armor(NULL::bytea)",
        "pg_catalog.dearmor(NULL::text)",
        "pg_catalog.pgp_key_id(NULL::bytea)",
    }) |query| {
        var parsed = try compiler.compileScalar(a, query, .{});
        defer parsed.deinit();
        try std.testing.expectError(error.SqlUndefinedFunction, bind(a, parsed.expression, &.{}, &.{}, .{}));
        try std.testing.expectError(error.SqlUndefinedFunction, bind(a, parsed.expression, &.{}, &.{}, .{
            .routines = .{ .ptr = &owner, .resolve = Owner.resolve },
        }));
    }

    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    for ([_][]const u8{
        "armor(NULL::bytea)",
        "armor('x'::bytea, NULL::text[], ARRAY['value'])",
        "dearmor(NULL::text)",
        "pgp_key_id(NULL::bytea)",
    }) |query| {
        var parsed = try compiler.compileScalar(a, query, .{});
        defer parsed.deinit();
        var program = try bind(a, parsed.expression, &.{}, &.{}, .{});
        defer program.deinit();
        try std.testing.expect((try program.evaluate(arena.allocator(), &.{}, &.{}, .{})).sql_null);
    }
}

test "pgcrypto strict calls distinguish constant NULL from row and parameter NULL" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const compiler = @import("compiler.zig");
    // The volatile sibling would fail if evaluated. No entropy is available.
    for ([_][]const u8{
        "digest(gen_random_bytes(0), NULL::text)",
        "hmac(NULL::bytea, gen_random_bytes(0), 'sha256')",
        "encrypt_iv(gen_random_bytes(0), 'key', NULL::bytea, 'aes')",
        "crypt(encode(gen_random_bytes(0), 'hex'), NULL::text)",
        "gen_salt(encode(gen_random_bytes(0), 'hex'), NULL::integer)",
        "pgp_sym_encrypt(encode(gen_random_bytes(0), 'hex'), NULL::text)",
        "armor(gen_random_bytes(0), NULL::text[], ARRAY['value'])",
    }) |sql| {
        var compiled = try compiler.compileScalar(a, sql, .{});
        defer compiled.deinit();
        var program = try bind(a, compiled.expression, &.{}, &.{}, .{});
        defer program.deinit();
        try std.testing.expect((try program.evaluate(arena.allocator(), &.{}, &.{}, .{})).sql_null);
    }
    // A parameter NULL must leave the later expression observable, while
    // still suppressing option parsing, key handling and entropy requests.
    for ([_][]const u8{
        "armor($1::bytea, ARRAY['Key'], ARRAY[get_byte('x'::bytea, $2::int)::text])",
        "pgp_sym_encrypt($1::text, 'pw', get_byte('x'::bytea, $2::int)::text)",
        "pgp_sym_decrypt('x'::bytea, $1::text, get_byte('x'::bytea, $2::int)::text)",
        "pgp_pub_encrypt($1::text, 'x'::bytea, get_byte('x'::bytea, $2::int)::text)",
    }) |sql| {
        var compiled = try compiler.compileScalar(a, sql, .{});
        defer compiled.deinit();
        var program = try bind(a, compiled.expression, &.{}, &.{}, .{});
        defer program.deinit();
        try std.testing.expect((try program.evaluate(arena.allocator(), &.{}, &.{ .null, .{ .integer = 0 } }, .{})).sql_null);
        try std.testing.expectError(error.SqlArraySubscriptError, program.evaluate(arena.allocator(), &.{}, &.{ .null, .{ .integer = 1 } }, .{}));
    }
}

test "pgcrypto fips_mode reports the native SQL provider as a volatile boolean" {
    const a = std.testing.allocator;
    var compiled = try @import("compiler.zig").compileScalar(a, "fips_mode()", .{});
    defer compiled.deinit();
    var program = try bind(a, compiled.expression, &.{}, &.{}, .{});
    defer program.deinit();
    try std.testing.expectEqual(ast.ColumnType.boolean, program.output_type.kind.?);
    try std.testing.expectEqual(arrays.ElementType.boolean, program.output_type.element_type.?);
    try std.testing.expect(!program.output_type.nullable);
    try std.testing.expectEqual(Volatility.@"volatile", Function.fips_mode.volatility());
    try std.testing.expect(program.constant_pool == null);
    const result = try program.evaluate(a, &.{}, &.{}, .{});
    try std.testing.expect(!result.sql_null and !result.value.bool);
    try std.testing.expectError(error.SqlUndefinedFunction, validateFunctionArity(.fips_mode, 1));
    try std.testing.expectError(error.SqlUndefinedFunction, functionId("pg_catalog\x00fips_mode"));
}

test "pgcrypto bcrypt SQL observes strict NULLs, volatility and entropy" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    try std.testing.expectEqual(Volatility.@"volatile", Function.gen_salt.volatility());
    try std.testing.expectEqual(Volatility.immutable, Function.crypt.volatility());
    var parsed = try @import("compiler.zig").compileScalar(a, "crypt('sample',gen_salt('BF','4'))", .{});
    defer parsed.deinit();
    var program = try bind(a, parsed.expression, &.{}, &.{}, .{});
    defer program.deinit();
    try std.testing.expectError(error.SqlEntropyUnavailable, program.evaluate(arena.allocator(), &.{}, &.{}, .{}));
    const result = try program.evaluate(arena.allocator(), &.{}, &.{}, .{ .execution_io = std.testing.io });
    try std.testing.expectEqualStrings("$2a$04$", result.value.string[0..7]);
    try std.testing.expectEqual(@as(usize, 60), result.value.string.len);
    for ([_][]const u8{ "crypt(NULL,'invalid')", "gen_salt(NULL,3)", "gen_salt('bf',NULL)" }) |sql| {
        var nullable = try @import("compiler.zig").compileScalar(a, sql, .{});
        defer nullable.deinit();
        var bound = try bind(a, nullable.expression, &.{}, &.{}, .{});
        defer bound.deinit();
        try std.testing.expect((try bound.evaluate(arena.allocator(), &.{}, &.{}, .{})).sql_null);
    }
}

test "pgcrypto raw cipher binds bytea arguments and evaluates without entropy" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    for ([_][]const u8{
        "decrypt(encrypt($1::bytea,'key','aes'),'key','aes')",
        "decrypt_iv(encrypt_iv($1::bytea,'key','iv','aes-cfb'),'key','iv','aes-cfb')",
    }) |sql| {
        var compiled = try @import("compiler.zig").compileScalar(a, sql, .{});
        defer compiled.deinit();
        var program = try bind(a, compiled.expression, &.{}, &.{}, .{});
        defer program.deinit();
        const params = [_]Json{.{ .string = "\\x00ff01" }};
        const result = try program.evaluate(arena.allocator(), &.{}, &params, .{});
        try std.testing.expectEqualSlices(u8, &.{ 0, 255, 1 }, result.bytes().?);
        try std.testing.expect((try program.evaluate(arena.allocator(), &.{}, &.{.null}, .{})).sql_null);
        try std.testing.expectError(error.SqlProgramLimitExceeded, program.evaluate(arena.allocator(), &.{}, &params, .{ .output_bytes = 1 }));
    }
}

test "pgcrypto SQL functions bind typed values and require entropy only for non-null encryption" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const cases = [_]struct { sql: []const u8, expected: []const u8, binary: bool }{
        .{ .sql = "pgp_key_id(pgp_sym_encrypt('message', 'pw'))", .expected = "SYMKEY", .binary = false },
        .{ .sql = "pgp_sym_decrypt(pgp_sym_encrypt('snow 雪', 'pw'), 'pw')", .expected = "snow 雪", .binary = false },
        .{ .sql = "pgp_sym_decrypt_bytea(pgp_sym_encrypt_bytea($1::bytea, 'pw'), 'pw')", .expected = &.{ 0, 255, 1 }, .binary = true },
        .{ .sql = "pgp_sym_decrypt(pgp_sym_encrypt('mode', 'pw'), 'pw', 's2k-mode=0')", .expected = "mode", .binary = false },
        .{ .sql = "pgp_sym_decrypt_bytea(pgp_sym_encrypt_bytea($1::bytea, 'pw'), 'pw', 's2k-mode=1')", .expected = &.{ 0, 255, 1 }, .binary = true },
        .{ .sql = "pgp_sym_decrypt(pgp_sym_encrypt('rotated', 'pw', 'cipher-algo=aes256'), 'pw', 'cipher-algo=aes128')", .expected = "rotated", .binary = false },
        .{ .sql = "pgp_sym_decrypt(pgp_sym_encrypt('left' || chr(10) || 'right', 'pw', 'convert-crlf=1'), 'pw', 'convert-crlf=1')", .expected = "left\nright", .binary = false },
        .{ .sql = "pgp_sym_decrypt(pgp_sym_encrypt('left' || chr(10) || 'right', 'pw', 'convert-crlf=1'), 'pw')", .expected = "left\r\nright", .binary = false },
        .{ .sql = "pgp_sym_decrypt_bytea(pgp_sym_encrypt_bytea($1::bytea, 'pw', 'cipher-algo=aes256,s2k-digest-algo=sha256'), 'pw')", .expected = &.{ 0, 255, 1 }, .binary = true },
    };
    for (cases) |case| {
        var compiled = try @import("compiler.zig").compileScalar(a, case.sql, .{});
        defer compiled.deinit();
        var program = try bind(a, compiled.expression, &.{}, &.{}, .{});
        defer program.deinit();
        const params: []const Json = if (case.binary) &.{.{ .string = "\\x00ff01" }} else &.{};
        try std.testing.expectError(error.SqlEntropyUnavailable, program.evaluate(arena.allocator(), &.{}, params, .{}));
        const result = try program.evaluate(arena.allocator(), &.{}, params, .{ .execution_io = std.testing.io });
        try std.testing.expectEqualSlices(u8, case.expected, if (case.binary) result.bytes().? else result.value.string);
        try std.testing.expectError(error.SqlProgramLimitExceeded, program.evaluate(arena.allocator(), &.{}, params, .{ .execution_io = std.testing.io, .steps = 64 }));
    }
    var compiled = try @import("compiler.zig").compileScalar(a, "pgp_sym_encrypt(NULL::text, 'pw')", .{});
    defer compiled.deinit();
    var program = try bind(a, compiled.expression, &.{}, &.{}, .{});
    defer program.deinit();
    try std.testing.expect((try program.evaluate(arena.allocator(), &.{}, &.{}, .{})).sql_null);
}

test "pgcrypto hash and random byte calls honor typed results and execution limits" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const allocator = arena.allocator();
    for ([_]struct { sql: []const u8, expected_hex: []const u8 }{
        .{ .sql = "digest('abc', 'SM3')", .expected_hex = "66c7f0f462eeedd9d1f2d46bdc10e4e24167c4875cf2f7a2297da02b8f4ba8e0" },
        .{ .sql = "hmac('abc', 'key', 'sm3')", .expected_hex = "28e63256e7c5a087b1f073265dc53092163f7b82729735d06f28f10af9d52393" },
        .{ .sql = "digest('abc', 'md5-sha1')", .expected_hex = "900150983cd24fb0d6963f7d28e17f72a9993e364706816aba3e25717850c26c9cd0d89d" },
        .{ .sql = "hmac('abc', 'key', 'MD5-SHA1')", .expected_hex = "a76e5cc4bdaa99b87cc7de69e0606e7d74fd2771909f120bb3b9a4649bb99bea2b4cec32" },
        .{ .sql = "digest('abc', 'SHA-256')", .expected_hex = "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad" },
        .{ .sql = "hmac('abc', 'key'::bytea, 'SHA-224')", .expected_hex = "f524670b7e34f31467de0aa96593861cf65117d414fb2d86158d760e" },
    }) |case| {
        var parsed = try @import("compiler.zig").compileScalar(a, case.sql, .{});
        defer parsed.deinit();
        var program = try bind(a, parsed.expression, &.{}, &.{}, .{});
        defer program.deinit();
        var expected: [64]u8 = undefined;
        const expected_bytes = try std.fmt.hexToBytes(expected[0 .. case.expected_hex.len / 2], case.expected_hex);
        const value = try program.evaluate(allocator, &.{}, &.{}, .{});
        try std.testing.expectEqualSlices(u8, expected_bytes, value.bytes().?);
        try std.testing.expectError(error.SqlProgramLimitExceeded, program.evaluate(allocator, &.{}, &.{}, .{ .output_bytes = 0 }));
    }
    var parsed = try @import("compiler.zig").compileScalar(a, "gen_random_bytes('32')", .{});
    defer parsed.deinit();
    var program = try bind(a, parsed.expression, &.{}, &.{}, .{});
    defer program.deinit();
    try std.testing.expectEqual(Volatility.@"volatile", Function.gen_random_bytes.volatility());
    try std.testing.expectError(error.SqlEntropyUnavailable, program.evaluate(allocator, &.{}, &.{}, .{}));
    const first = (try program.evaluate(allocator, &.{}, &.{}, .{ .execution_io = std.testing.io })).bytes().?;
    const second = (try program.evaluate(allocator, &.{}, &.{}, .{ .execution_io = std.testing.io })).bytes().?;
    try std.testing.expectEqual(@as(usize, 32), first.len);
    try std.testing.expectEqual(first.len, second.len);
    try std.testing.expect(!std.mem.eql(u8, first, second));
}

test "SQL binary comparison charges cumulative input and expression steps separately" {
    const value: ByteaValue = .{ .bytes = "wide" };
    const key = Datum.typedBytes(&value);
    var vm: Evaluator = .{
        .program = undefined,
        .alloc = std.testing.allocator,
        .cells = &.{},
        .parameters = &.{},
        .limits = .{ .steps = 2, .input_bytes = 16 },
    };
    try std.testing.expectEqual(std.math.Order.eq, try vm.compareValues(key, key));
    try std.testing.expectEqual(1, vm.remainingSteps());
    try std.testing.expectError(error.SqlProgramLimitExceeded, vm.compareValues(key, key));
    vm.limits.input_bytes = 128;
    try std.testing.expectError(error.SqlProgramLimitExceeded, vm.compareValues(key, key));
}

test "pgcrypto get_byte and set_byte use zero-based raw octets and preserve bound inputs" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const compiler = @import("compiler.zig");
    for ([_]struct { sql: []const u8, expected: ?i64 }{
        .{ .sql = "get_byte(decode('00ff11','hex'), 1)", .expected = 255 },
        .{ .sql = "get_byte(digest('abc','sha256'), 0)", .expected = 186 },
        .{ .sql = "pg_catalog.get_byte(pg_catalog.set_byte('abc', 1::smallint, 200::smallint), '1')", .expected = 200 },
        .{ .sql = "get_byte(set_byte('abc', 2, 256), 2)", .expected = 0 },
        .{ .sql = "get_byte(NULL::bytea, -1)", .expected = null },
        .{ .sql = "get_byte('a', NULL::int)", .expected = null },
        .{ .sql = "get_byte(set_byte('a', 222, NULL::int), 0)", .expected = null },
    }) |case| {
        var parsed = try compiler.compileScalar(a, case.sql, .{});
        defer parsed.deinit();
        var bound = try bindTyped(a, parsed.expression, &.{}, &.{}, .{});
        defer bound.deinit();
        try std.testing.expect(bound.output_type.kind == .integer and bound.output_type.element_type == .int32);
        const result = try bound.evaluate(arena.allocator(), &.{}, &.{}, .{});
        if (case.expected) |expected|
            try std.testing.expectEqual(expected, result.value.integer)
        else
            try std.testing.expect(result.sql_null);
    }

    var parsed = try compiler.compileScalar(a, "set_byte($1, $2, $3)", .{});
    defer parsed.deinit();
    var bound = try bindTyped(a, parsed.expression, &.{}, &.{}, .{});
    defer bound.deinit();
    try std.testing.expect(bound.output_type.kind == .bytea);
    try std.testing.expect(bound.parameter_descriptors[0].kind == .bytea);
    for (bound.parameter_descriptors[1..]) |descriptor| try std.testing.expect(descriptor.element_type == .int32);
    var frame = try @import("parameter_frame.zig").Frame.prepare(a, bound.parameter_descriptors, &.{ .{ .text = "\\x00ff11" }, .{ .text = "1" }, .{ .text = "-3" } }, .{});
    defer frame.deinit();
    const ready = try bound.bindParameters(&frame);
    const updated = try ready.evaluate(arena.allocator(), &.{}, .{});
    try std.testing.expectEqualSlices(u8, "\x00\xfd\x11", updated.bytes().?);
    try std.testing.expectEqualSlices(u8, "\x00\xff\x11", frame.values[0].bytes().?);
    try std.testing.expectError(error.SqlProgramLimitExceeded, ready.evaluate(arena.allocator(), &.{}, .{ .output_bytes = @sizeOf(Bytea.Value) + 2 }));
}

test "pgcrypto byte offsets check typed signatures and reject invalid subscripts" {
    const a = std.testing.allocator;
    const compiler = @import("compiler.zig");
    for ([_][]const u8{
        "get_byte('abc')",
        "get_byte('abc'::text, 1)",
        "get_byte('abc', 1::bigint)",
        "set_byte('abc', 1)",
        "set_byte('abc', 1, 0::bigint)",
    }) |query| {
        var parsed = try compiler.compileScalar(a, query, .{});
        defer parsed.deinit();
        try std.testing.expectError(error.SqlUndefinedFunction, bindTyped(a, parsed.expression, &.{}, &.{}, .{}));
    }
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    for ([_][]const u8{ "get_byte('abc', -1)", "get_byte('abc', 3)", "set_byte('', 0, 0)", "set_byte('abc', 3, 0)" }) |query| {
        var parsed = try compiler.compileScalar(a, query, .{});
        defer parsed.deinit();
        var bound = try bindTyped(a, parsed.expression, &.{}, &.{}, .{});
        defer bound.deinit();
        try std.testing.expectError(error.SqlArraySubscriptError, bound.evaluate(arena.allocator(), &.{}, &.{}, .{}));
    }
}

test "pgcrypto bytea bit offsets are low bit first and preserve bound inputs" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const compiler = @import("compiler.zig");
    for ([_]struct { sql: []const u8, expected: ?i64 }{
        .{ .sql = "get_bit(decode('8102','hex'), 0)", .expected = 1 },
        .{ .sql = "get_bit(decode('8102','hex'), 1::smallint)", .expected = 0 },
        .{ .sql = "get_bit(decode('8102','hex'), 7::bigint)", .expected = 1 },
        .{ .sql = "get_bit(decode('8102','hex'), 8)", .expected = 0 },
        .{ .sql = "get_bit(decode('8102','hex'), 9)", .expected = 1 },
        .{ .sql = "pg_catalog.get_bit(pg_catalog.set_bit(decode('8102','hex'), 15, 1), '15')", .expected = 1 },
        .{ .sql = "get_bit(NULL::bytea, -1)", .expected = null },
        .{ .sql = "get_bit('a'::bytea, NULL::bigint)", .expected = null },
        .{ .sql = "get_bit(set_bit('a'::bytea, -1, NULL::int), 0)", .expected = null },
    }) |case| {
        var parsed = try compiler.compileScalar(a, case.sql, .{});
        defer parsed.deinit();
        var bound = try bindTyped(a, parsed.expression, &.{}, &.{}, .{});
        defer bound.deinit();
        try std.testing.expect(bound.output_type.kind == .integer and bound.output_type.element_type == .int32);
        const result = try bound.evaluate(arena.allocator(), &.{}, &.{}, .{});
        if (case.expected) |expected|
            try std.testing.expectEqual(expected, result.value.integer)
        else
            try std.testing.expect(result.sql_null);
    }

    var parsed = try compiler.compileScalar(a, "set_bit($1::bytea, $2, $3)", .{});
    defer parsed.deinit();
    var bound = try bindTyped(a, parsed.expression, &.{}, &.{}, .{});
    defer bound.deinit();
    try std.testing.expect(bound.output_type.kind == .bytea);
    try std.testing.expect(bound.parameter_descriptors[0].kind == .bytea);
    try std.testing.expect(bound.parameter_descriptors[1].element_type == .int64);
    try std.testing.expect(bound.parameter_descriptors[2].element_type == .int32);
    var frame = try @import("parameter_frame.zig").Frame.prepare(a, bound.parameter_descriptors, &.{ .{ .text = "\\x00ff11" }, .{ .text = "9" }, .{ .text = "0" } }, .{});
    defer frame.deinit();
    const ready = try bound.bindParameters(&frame);
    const updated = try ready.evaluate(arena.allocator(), &.{}, .{});
    try std.testing.expectEqualSlices(u8, "\x00\xfd\x11", updated.bytes().?);
    try std.testing.expectEqualSlices(u8, "\x00\xff\x11", frame.values[0].bytes().?);
    try std.testing.expectError(error.SqlProgramLimitExceeded, ready.evaluate(arena.allocator(), &.{}, .{ .output_bytes = @sizeOf(Bytea.Value) + 2 }));
}

test "pgcrypto bit_count charges bytea scans including partial words and returns bigint" {
    const a = std.testing.allocator;
    const compiler = @import("compiler.zig");
    var parsed = try compiler.compileScalar(a, "pg_catalog.bit_count(payload)", .{});
    defer parsed.deinit();
    var bound = try bindTyped(a, parsed.expression, &.{.{ .name = "payload", .type = .bytea }}, &.{}, .{});
    defer bound.deinit();
    try std.testing.expect(bound.output_type.kind == .integer and bound.output_type.element_type == .int64);
    var raw: [4107]u8 = @splat(0xff);
    raw[4096] = 0x81;
    const payload: Bytea.Value = .{ .bytes = &raw };
    const values: []const Datum = &.{Datum.typedBytes(&payload)};
    const result = try bound.evaluate(a, values, &.{}, .{});
    try std.testing.expectEqual(@as(i64, 8 * raw.len - 6), result.value.integer);
    try std.testing.expectError(error.SqlProgramLimitExceeded, bound.evaluate(a, values, &.{}, .{ .steps = 4100 }));
    const empty: Bytea.Value = .{ .bytes = "" };
    try std.testing.expectEqual(@as(i64, 0), (try bound.evaluate(a, &.{Datum.typedBytes(&empty)}, &.{}, .{})).value.integer);
    try std.testing.expect((try bound.evaluate(a, &.{Datum{}}, &.{}, .{})).sql_null);
}

test "pgcrypto bytea bit access rejects incompatible and ambiguous signatures and checks bounds first" {
    const a = std.testing.allocator;
    const compiler = @import("compiler.zig");
    for ([_][]const u8{ "bit_count(NULL)", "bit_count('a')", "get_bit($1, $2)", "set_bit($1, $2, $3)" }) |query| {
        var parsed = try compiler.compileScalar(a, query, .{});
        defer parsed.deinit();
        try std.testing.expectError(error.SqlAmbiguousFunction, bindTyped(a, parsed.expression, &.{}, &.{}, .{}));
    }
    for ([_][]const u8{
        "bit_count(1)",
        "bit_count('a'::bytea, 1)",
        "get_bit('abc'::text, 1)",
        "get_bit('101', 1)",
        "set_bit('abc'::bytea, 1)",
        "set_bit('abc'::bytea, 1, 0::bigint)",
    }) |query| {
        var parsed = try compiler.compileScalar(a, query, .{});
        defer parsed.deinit();
        try std.testing.expectError(error.SqlUndefinedFunction, bindTyped(a, parsed.expression, &.{}, &.{}, .{}));
    }
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    for ([_]struct { sql: []const u8, failure: anyerror }{
        .{ .sql = "get_bit('a'::bytea, -1)", .failure = error.SqlArraySubscriptError },
        .{ .sql = "get_bit('a'::bytea, 9223372036854775807)", .failure = error.SqlArraySubscriptError },
        .{ .sql = "set_bit('a'::bytea, 8, 2)", .failure = error.SqlArraySubscriptError },
        .{ .sql = "set_bit('a'::bytea, -1, 2)", .failure = error.SqlArraySubscriptError },
        .{ .sql = "set_bit('a'::bytea, 0, 2)", .failure = error.SqlInvalidParameterValue },
        .{ .sql = "set_bit('a'::bytea, 7, -1)", .failure = error.SqlInvalidParameterValue },
    }) |case| {
        var parsed = try compiler.compileScalar(a, case.sql, .{});
        defer parsed.deinit();
        var bound = try bindTyped(a, parsed.expression, &.{}, &.{}, .{});
        defer bound.deinit();
        try std.testing.expectError(case.failure, bound.evaluate(arena.allocator(), &.{}, &.{}, .{}));
    }
}

test "pgcrypto bytea substring slices raw octets and preserves strict SQL semantics" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const compiler = @import("compiler.zig");
    for ([_]struct { sql: []const u8, expected: ?[]const u8 }{
        .{ .sql = "substring(decode('00ff6180','hex') FROM 2 FOR 2)", .expected = "\xffa" },
        .{ .sql = "substring('\\x00ff'::bytea FOR 1)", .expected = "\x00" },
        .{ .sql = "substr('\\x00ff'::bytea, '2')", .expected = "\xff" },
        .{ .sql = "substr('\\x00ff'::bytea, 0, 2)", .expected = "\x00" },
        .{ .sql = "substr('\\x00ff'::bytea, -3, 3)", .expected = "" },
        .{ .sql = "substr('\\x00ff'::bytea, 2, 2147483647)", .expected = "\xff" },
        .{ .sql = "substr('\\x00ff'::bytea, 2147483647)", .expected = "" },
        .{ .sql = "substr(NULL::bytea, 2, -1)", .expected = null },
        .{ .sql = "substr('\\x00ff'::bytea, NULL, 1)", .expected = null },
        .{ .sql = "substr('\\x00ff'::bytea, 1, NULL)", .expected = null },
    }) |case| {
        var parsed = try compiler.compileScalar(a, case.sql, .{});
        defer parsed.deinit();
        var bound = try bindTyped(a, parsed.expression, &.{}, &.{}, .{});
        defer bound.deinit();
        try std.testing.expect(bound.output_type.kind == .bytea);
        const value = try bound.evaluate(arena.allocator(), &.{}, &.{}, .{});
        if (case.expected) |expected|
            try std.testing.expectEqualSlices(u8, expected, value.bytes().?)
        else
            try std.testing.expect(value.sql_null);
    }
    var parsed = try compiler.compileScalar(a, "encode(substr($1::bytea, $2, $3), 'hex')", .{});
    defer parsed.deinit();
    var bound = try bindTyped(a, parsed.expression, &.{}, &.{}, .{});
    defer bound.deinit();
    try std.testing.expect(bound.parameter_descriptors[0].kind == .bytea);
    for (bound.parameter_descriptors[1..]) |descriptor| try std.testing.expect(descriptor.element_type == .int32);
    var frame = try @import("parameter_frame.zig").Frame.prepare(a, bound.parameter_descriptors, &.{ .{ .text = "\\x00ff80" }, .{ .text = "2" }, .{ .text = "2" } }, .{});
    defer frame.deinit();
    const ready = try bound.bindParameters(&frame);
    try std.testing.expectEqualStrings("ff80", (try ready.evaluate(arena.allocator(), &.{}, .{})).value.string);
    var negative = try compiler.compileScalar(a, "substr('\\x00ff'::bytea, 1, -1)", .{});
    defer negative.deinit();
    var invalid = try bindTyped(a, negative.expression, &.{}, &.{}, .{});
    defer invalid.deinit();
    try std.testing.expectError(error.SqlSubstringError, invalid.evaluate(arena.allocator(), &.{}, &.{}, .{}));
}

test "pgcrypto binary codecs compose and obey output limits" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    for ([_][]const u8{ "encode(decode('00 ff', 'HeX'),'hex')", "encode(decode('AP8=', 'base64'),'hex')", "encode(decode(encode(decode('00ff','hex'),'escape'),'escape'),'hex')" }) |sql| {
        var parsed = try @import("compiler.zig").compileScalar(a, sql, .{});
        defer parsed.deinit();
        var bound = try bindTyped(a, parsed.expression, &.{}, &.{}, .{});
        defer bound.deinit();
        try std.testing.expectEqualStrings("00ff", (try bound.evaluate(arena.allocator(), &.{}, &.{}, .{})).value.string);
    }
    const convert = @import("binary_encoding.zig").convertAlloc;
    var work: @import("json_order.zig").Budget = .{};
    try std.testing.expectError(error.SqlProgramLimitExceeded, convert(.failing, &(@as([57]u8, @splat(97))), "base64", true, 76, &work));
    try std.testing.expectError(error.SqlInvalidParameterValue, convert(.failing, "a b", "hex", false, 1, &work));
    try std.testing.expectError(error.SqlInvalidTextRepresentation, convert(.failing, "\\x41", "escape", false, 8, &work));
}

test "pgcrypto PostgreSQL binary codec boundaries and round trips" {
    const convert = @import("binary_encoding.zig").convertAlloc;
    var work: @import("json_order.zig").Budget = .{};
    const a = std.testing.allocator;
    var all: [256]u8 = undefined;
    for (&all, 0..) |*b, i| b.* = @intCast(i);
    for ([_][]const u8{ "HeX", "escape", "BASE64" }) |fmt| {
        for ([_]usize{ 0, 1, 2, 55, 56, 57, 58, 114, 256 }) |n| {
            const encoded = try convert(a, all[0..n], fmt, true, 1024, &work);
            defer a.free(encoded);
            if (fmt[0] == 'B') try std.testing.expectEqual(n / 57, std.mem.count(u8, encoded, "\n"));
            const decoded = try convert(a, encoded, fmt, false, n, &work);
            defer a.free(decoded);
            try std.testing.expectEqualSlices(u8, all[0..n], decoded);
        }
    }
    for ([_][]const u8{ "YQ=a", "Y Q\t=\r=\n", "YQ==YWJj" }) |input| {
        const decoded = try convert(a, input, "base64", false, 2, &work);
        defer a.free(decoded);
        try std.testing.expectEqualStrings(if (std.mem.endsWith(u8, input, "Jj")) "aa" else "a", decoded);
    }
    for ([_][]const u8{ "YQ=", "=AAA", "YQ\x0c==", "-_8=" }) |input| try std.testing.expectError(error.SqlInvalidParameterValue, convert(.failing, input, "base64", false, 8, &work));
}
