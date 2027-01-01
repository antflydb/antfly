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

//! Non-executing semantic binding shared by Describe and Execute. Resolving a
//! catalog definition authorizes access but never opens a row reader or stages
//! a mutation. Parameter inference is structural, not dummy-value execution.
const std = @import("std");
const ast = @import("ast.zig");
const catalog = @import("catalog.zig");
const compiler = @import("compiler.zig");
const bound_scalars = @import("bound_scalars.zig");
const Json = std.json.Value;

test "SQL DDL description has no fabricated table or mutation side effects" {
    const Backend = struct {
        fn checkpoint(_: *anyopaque) !void {}
        fn ddl(_: *anyopaque, _: catalog.DdlAllocators, _: catalog.Ddl) !catalog.DdlOutcome {
            return error.UnexpectedMutation;
        }
    };
    var compiled = try compiler.compile(std.testing.allocator, "CREATE TABLE t (id BIGINT)", .{});
    defer compiled.deinit();
    var description = try describe(std.testing.allocator, .{ .ptr = undefined, .vtable = &.{ .resolve = undefined, .scan = undefined, .mutate = undefined, .checkpoint = Backend.checkpoint, .ddl = Backend.ddl } }, &compiled, &.{});
    defer description.deinit();
    try std.testing.expect(description.binding.table == null);
    try std.testing.expectEqual(@as(usize, 0), description.binding.columns.len);
    try std.testing.expectEqual(@as(usize, 0), description.binding.parameter_types.len);
}

pub const Column = struct {
    name: []const u8,
    type: ast.ColumnType,
    temporal_kind: ?@import("temporal/value.zig").Kind = null,
    element_type: ?@import("array/value.zig").ElementType = null,
    numeric_modifier: ?@import("../common/sql_builtin_type.zig").NumericModifier = null,
    enum_view: ?*const @import("../common/sql_enum_value.zig").View = null,
    domain_view: ?*const @import("../schema/domain_value.zig").View = null,
    /// NULL without a concrete SQL type can adopt an assignment/set context.
    /// It must not be confused with a typed string expression that is NULL.
    untyped_null: bool = false,

    pub fn jsonStringify(self: Column, writer: anytype) !void {
        if (self.domain_view) |view| {
            const identity = view.identity.?;
            const origin = std.fmt.bytesToHex(identity.origin_id, .lower);
            try writer.beginObject();
            try writer.objectField("name");
            try writer.write(self.name);
            try writer.objectField("type");
            try writer.write(self.type);
            try writer.objectField("named_type");
            try writer.write(.{ .id = identity.id, .namespace_id = identity.namespace_id, .generation = identity.generation, .origin_id = @as([]const u8, &origin), .oid = identity.oid, .array_oid = identity.array_oid });
            if (self.element_type) |element| {
                try writer.objectField("element_type");
                try writer.write(element);
            }
            if (self.numeric_modifier) |modifier| {
                try writer.objectField("numeric_modifier");
                try writer.write(modifier);
            }
            if (self.temporal_kind) |kind| {
                try writer.objectField("temporal_kind");
                try writer.write(kind);
            }
            try writer.endObject();
            return;
        }
        if (self.enum_view) |view| {
            const identity = view.record.identity;
            const origin = std.fmt.bytesToHex(identity.origin_id, .lower);
            return writer.write(.{ .name = self.name, .type = self.type, .named_type = .{ .id = identity.id, .namespace_id = identity.namespace_id, .generation = identity.generation, .origin_id = @as([]const u8, &origin), .oid = identity.oid, .array_oid = identity.array_oid } });
        }
        if (self.temporal_kind) |kind| return writer.write(.{ .name = self.name, .type = self.type, .temporal_kind = kind });
        if (self.numeric_modifier) |modifier| {
            return writer.write(.{ .name = self.name, .type = self.type, .element_type = self.element_type, .numeric_modifier = modifier });
        }
        if (self.type == .array or self.element_type != null) {
            try writer.write(.{ .name = self.name, .type = self.type, .element_type = self.element_type });
        } else try writer.write(.{ .name = self.name, .type = self.type });
    }
};

fn internalKind(kind: ?ast.ColumnType) ast.ColumnType {
    return kind orelse .string;
}

test "SQL column JSON excludes internal unknown NULL provenance" {
    const encoded = try std.json.Stringify.valueAlloc(std.testing.allocator, Column{ .name = "value", .type = .integer, .untyped_null = true }, .{});
    defer std.testing.allocator.free(encoded);
    try std.testing.expectEqualStrings("{\"name\":\"value\",\"type\":\"integer\"}", encoded);
    const array = try std.json.Stringify.valueAlloc(std.testing.allocator, Column{ .name = "items", .type = .array, .element_type = .int32 }, .{});
    defer std.testing.allocator.free(array);
    try std.testing.expectEqualStrings("{\"name\":\"items\",\"type\":\"array\",\"element_type\":\"int32\"}", array);
    const decimal = try std.json.Stringify.valueAlloc(std.testing.allocator, Column{ .name = "n", .type = .number, .element_type = .numeric }, .{});
    defer std.testing.allocator.free(decimal);
    try std.testing.expectEqualStrings("{\"name\":\"n\",\"type\":\"number\",\"element_type\":\"numeric\"}", decimal);
    for ([_]@import("array/value.zig").ElementType{ .int16, .int32, .int64, .float32, .float64 }) |identity| {
        const text = try std.json.Stringify.valueAlloc(std.testing.allocator, Column{ .name = "typed", .type = if (identity == .float32 or identity == .float64) .number else .integer, .element_type = identity, .untyped_null = true }, .{});
        defer std.testing.allocator.free(text);
        const decoded = try std.json.parseFromSlice(std.json.Value, std.testing.allocator, text, .{});
        defer decoded.deinit();
        try std.testing.expectEqualStrings(@tagName(identity), decoded.value.object.get("element_type").?.string);
        try std.testing.expect(decoded.value.object.get("untyped_null") == null);
    }
}
pub const OrderKey = struct {
    source: union(enum) { output: usize, column: catalog.Column, expression: usize },
    descending: bool,
    nulls_first: ?bool = null,
};
/// Direct column ordering can be negotiated with a snapshot-pinned provider.
/// Expressions keep the ordinary sort path until a typed expression proof exists.
pub fn scanOrder(a: std.mem.Allocator, binding: BoundStatement, statement: ast.Select) ![]const catalog.Scan.Order {
    const table = binding.table orelse return &.{};
    const result = try a.alloc(catalog.Scan.Order, binding.order_keys.len);
    for (binding.order_keys, result) |key, *out| {
        const column = switch (key.source) {
            .column => |column| column,
            .expression => return &.{},
            .output => |index| blk: {
                if (statement.columns.len == 0) {
                    if (index >= table.columns.len) return &.{};
                    break :blk table.columns[index];
                }
                if (index >= statement.columns.len or statement.columns[index].expression != null) return &.{};
                break :blk try table.column(statement.columns[index].field);
            },
        };
        // Only negotiate complete public orders. A hidden key, output
        // alias or ordinal still resolves to its physical source. A private
        // tie-breaker keeps the entire sort in the authorized SQL operator.
        if (table.isManagedPrivateColumn(column)) return &.{};
        out.* = .{ .column = column.path, .descending = key.descending, .nulls_first = key.nulls_first orelse key.descending };
    }
    return result;
}
pub const BoundStatement = struct {
    const ProjectionProtection = @import("relation_binding.zig").ProjectionProtection;

    pub fn projectionProtection(self: *const BoundStatement) ProjectionProtection {
        if (self.relation) |relation| return relation.protection;
        return if (self.private_inputs) |inputs| inputs.* else .{};
    }

    fn authorizeManagedReads(self: *BoundStatement, a: std.mem.Allocator, backend: *const catalog.Backend) !void {
        // Only the fresh, unpublished binding is mutable. Every alias has
        // its own table copy even when resolution shares a catalog identity.
        if (self.relation) |relation| {
            for (relation.scans) |*scan| {
                if (scan.table.managed_read_pending) try backend.authorizeManagedRead(a, @constCast(&scan.table));
            }
            if (relation.pending_references != null) @constCast(relation).pending_references = null;
        }
        if (self.table) |*table| if (table.managed_read_pending) {
            // Window lowering owns a second copy of the same physical
            // input. Combine its demand before authorizing the owner once.
            if (self.window) |window| {
                const input = window.input.table orelse return error.InvalidSqlBackendResponse;
                if (!input.managed_read_pending or input.id != table.id or !std.meta.eql(input.managed_relational, table.managed_relational))
                    return error.InvalidSqlBackendResponse;
                table.managed_read_selection = (table.managed_read_selection orelse return error.Forbidden) |
                    (input.managed_read_selection orelse return error.Forbidden);
            }
            try backend.authorizeManagedRead(a, table);
            if (self.window) |window| @constCast(window.input).table = table.*;
        };
        try self.requireManagedAdmission();
    }

    pub fn requireManagedAdmission(self: *const BoundStatement) !void {
        if (self.table) |table| try table.requireManagedAdmission();
        if (self.relation) |relation| {
            if (relation.pending_references != null) return error.Forbidden;
            for (relation.scans) |*scan| try scan.table.requireManagedAdmission();
        }
    }

    pub fn projectsManagedPlaintext(self: *const BoundStatement) bool {
        if (self.projectionProtection().sources() != 0) return true;
        if (self.table) |table| if (table.managed_private_projections.len != 0) return true;
        if (self.relation) |relation| {
            // A materialized producer or a residual expression may open
            // protected inputs even if neither final rows nor outputs use them.
            for (relation.scans) |scan| {
                if (scan.table.managed_private_projections.len != 0) return true;
            }
        }
        // A consumer may forward public output only, while an internal
        // producer still needs erasing memory and local execution. Child
        // bindings form an owned statement tree, separate from CTE replays.
        if (self.effect_graph) |graph| {
            for (graph.steps) |*step| if (step.binding.projectsManagedPlaintext()) return true;
            if (graph.root.binding.projectsManagedPlaintext()) return true;
        }
        if (self.insert_source) |source| if (source.projectsManagedPlaintext()) return true;
        if (self.returning) |output| if (output.projectsManagedPlaintext()) return true;
        if (self.joined_mutation) |mutation| {
            if (mutation.input.projectsManagedPlaintext()) return true;
            if (mutation.returning_binding) |output| if (output.projectsManagedPlaintext()) return true;
        }
        if (self.merge_mutation) |mutation| if (mutation.input.projectsManagedPlaintext()) return true;
        return false;
    }

    /// Direct scans and nested virtual frames carry the same protection
    /// contract as a flattened relation. Native statements need no allocation.
    private_inputs: ?*const ProjectionProtection = null,
    locking: ?*const @import("locking.zig").Plan = null,
    effect_graph: ?*const @import("statement_effects.zig").Bound = null,
    copy_filter: ?bound_scalars.Bound = null,
    parameter_invocation: ?*@import("parameter_binding.zig").Invocation = null,
    procedure: ?@import("procedure.zig").Call = null,
    parameter_descriptors: []const @import("scalar.zig").Type = &.{},
    joined_mutation: ?*const @import("joined_mutation.zig").Bound = null,
    merge_mutation: ?*const @import("merge_mutation.zig").Candidates = null,
    conflict: ?@import("conflict.zig").Bound = null,
    insert_source: ?*const BoundStatement = null,
    normalized_insert_columns: ?[]const []const u8 = null,
    returning: ?*const BoundStatement = null,
    returning_projections: ?[]const ast.Projection = null,
    returning_query: ?ast.Select = null,
    relation: ?*const @import("relation_binding.zig").Bound = null,
    aggregate: ?*const @import("aggregate_binding.zig").Bound = null,
    window: ?*const @import("window_binding.zig").Bound = null,
    scalars: bound_scalars.Bound = .{},
    order_keys: []const OrderKey = &.{},
    primary_order: bool = false,
    /// Physical table identity and schema version belong to this binding,
    /// never the reusable schema-independent Compiled statement. Rebinding
    /// after catalog publication is mandatory before a later execution.
    table: ?catalog.Table,
    action: catalog.Action,
    columns: []const Column,
    /// One entry per positional slot, including unused holes. Null means the
    /// context and optional explicit hints provide no type for that slot.
    parameter_types: []const ?ast.ColumnType,
    /// Parsed typed JSON literals, deduplicated by their SQL string contents.
    /// Keys and complete trees belong to this binding's allocator. Execute
    /// reuses these immutable values instead of parsing literals a second time.
    json_literals: std.StringHashMapUnmanaged(Json),
};

pub const Description = struct {
    // Bound view providers may retain this allocator for lazy evaluation.
    arena: *std.heap.ArenaAllocator,
    binding: BoundStatement,
    settings: ?*@import("setting_catalog.zig").View = null,

    pub fn deinit(self: *Description) void {
        if (self.settings) |view| view.deinit();
        const arena = self.arena;
        const allocator = arena.child_allocator;
        arena.deinit();
        allocator.destroy(arena);
        self.* = undefined;
    }
};

pub fn describe(allocator: std.mem.Allocator, backend: catalog.Backend, compiled: *const compiler.Compiled, explicit_parameter_types: []const ?ast.ColumnType) !Description {
    const arena = try allocator.create(std.heap.ArenaAllocator);
    errdefer allocator.destroy(arena);
    arena.* = std.heap.ArenaAllocator.init(allocator);
    errdefer arena.deinit();
    var statement_backend = backend;
    var settings: ?*@import("setting_catalog.zig").View = null;
    if (try backend.captureSettings(allocator)) |captured| {
        var owned = captured;
        errdefer owned.deinit();
        const view = try arena.allocator().create(@import("setting_catalog.zig").View);
        view.* = owned;
        settings = view;
        statement_backend.settings_view = view;
    }
    errdefer if (settings) |view| view.deinit();
    const binding = try bind(arena.allocator(), statement_backend, compiled, explicit_parameter_types);
    return .{ .arena = arena, .binding = binding, .settings = settings };
}

fn assignmentLiteral(value: ast.Value, kind: ast.ColumnType) !ast.Value {
    if (value == .parameter or value == .null or value == .numeric) return value;
    const raw: std.json.Value = switch (value) {
        .integer => |v| .{ .integer = v },
        .number => |v| .{ .float = v },
        .numeric => unreachable,
        .boolean => |v| .{ .bool = v },
        .string => |v| .{ .string = v },
        .null, .parameter => unreachable,
    };
    return switch (try coerce(raw, kind)) {
        .integer => |v| .{ .integer = v },
        .float => |v| .{ .number = v },
        .bool => |v| .{ .boolean = v },
        .string => |v| .{ .string = v },
        .null => .null,
        else => error.SqlTypeMismatch,
    };
}

fn typedValuesSource(allocator: std.mem.Allocator, source: *const ast.Select, insertion: ast.Insert, table: catalog.Table, row_index: *usize) anyerror!*const ast.Select {
    const result = try allocator.create(ast.Select);
    result.* = source.*;
    if (source.values_arms.len != 0) {
        const arms = try allocator.alloc(*const ast.Select, source.values_arms.len);
        for (source.values_arms, arms) |arm, *out| out.* = try typedValuesSource(allocator, arm, insertion, table, row_index);
        result.values_arms = arms;
        return result;
    }
    if (source.set_operation) |set| {
        result.set_operation = .{
            .kind = set.kind,
            .all = set.all,
            .left = try typedValuesSource(allocator, set.left, insertion, table, row_index),
            .right = try typedValuesSource(allocator, set.right, insertion, table, row_index),
        };
        return result;
    }
    if (row_index.* >= insertion.values_source_rows.len or source.columns.len != insertion.columns.len + (if (insertion.conflict) |clause| clause.capture_count else @as(usize, 0))) return error.InvalidSqlParameters;
    const row = insertion.values_source_rows[row_index.*];
    const default_row = row_index.*;
    row_index.* += 1;
    if (row.len != insertion.columns.len) return error.InvalidSqlParameters;
    const projections = try allocator.dupe(ast.Projection, source.columns);
    for (projections[0..insertion.columns.len], row, insertion.columns, 0..) |*projection, original, name, cell_index| {
        if (insertion.isDefault(default_row, cell_index)) {
            // DEFAULT is evaluated by native row preparation, not by this
            // source. Its masked placeholder still needs the target domain so
            // VALUES cannot resolve an all-default slot to unrelated text.
            const column = try table.column(name);
            const empty = try allocator.create(ast.Scalar);
            empty.* = .{ .literal = .null };
            const placeholder = try allocator.create(ast.Scalar);
            placeholder.* = .{ .cast = .{ .operand = empty, .type = column.type, .element_type = column.element_type, .numeric_modifier = column.numeric_modifier, .enum_view = column.enum_view, .domain_view = @import("scalar.zig").domainViewOf(column), .temporal_kind = column.temporal_kind } };
            projection.expression = placeholder;
            continue;
        }
        const expression = projection.expression orelse return error.InvalidSqlBackendResponse;
        if (expression.* != .literal or original == .parameter) continue;
        const column = try table.column(name);
        if (column.type == .array and original == .string) {
            const cast = try allocator.create(ast.Scalar);
            cast.* = .{ .cast = .{ .operand = expression, .type = .array, .element_type = column.element_type orelse return error.SqlAssignmentTypeMismatch, .numeric_modifier = column.numeric_modifier, .enum_view = column.enum_view, .domain_view = @import("scalar.zig").domainViewOf(column), .temporal_kind = column.temporal_kind } };
            projection.expression = cast;
            continue;
        }
        const literal = try allocator.create(ast.Scalar);
        literal.* = .{ .literal = try assignmentLiteral(original, (try table.column(name)).type) };
        projection.expression = literal;
    }
    result.columns = projections;
    return result;
}

/// All returned data belongs to allocator. Callers must supply a bounded
/// request/description arena and discard that arena on binding failure.
/// The backend's definition lookup occurs once;
/// execution reuses binding.table instead of resolving another schema epoch.
/// Read only the authenticated target binding before choosing the existing
/// SQL session/read-set owner. No scalar, default or trigger executes here.
pub fn requiresMutationCoordination(a: std.mem.Allocator, backend: catalog.Backend, statement: ast.Statement) !bool {
    return (try mutationAdmission(a, backend, statement, false)).guarded;
}

pub fn mutationCoordination(a: std.mem.Allocator, backend: catalog.Backend, statement: ast.Statement) anyerror!MutationAdmission {
    return mutationAdmission(a, backend, statement, false);
}

const MutationAdmission = struct {
    required: bool = false,
    managed_relational: bool = false,
    native: bool = false,
    outgoing_fk: bool = false,
    guarded: bool = false,
    command_scope: bool = false,
};

pub fn mutationAdmission(a: std.mem.Allocator, backend: catalog.Backend, statement: ast.Statement, discover_command_scope: bool) anyerror!MutationAdmission {
    const target: ast.Name = switch (statement) {
        .insert => |v| v.table,
        .update => |v| v.table,
        .delete => |v| v.table,
        .merge => |v| v.table,
        .effect_block => |block| {
            if (!discover_command_scope) return .{};
            if ((try mutationAdmission(a, backend, block.statement.*, true)).command_scope) return .{ .command_scope = true };
            for (block.definitions) |definition| switch (definition.body) {
                .query => {},
                .mutation => |mutation| if ((try mutationAdmission(a, backend, mutation.*, true)).command_scope) return .{ .command_scope = true },
            };
            return .{};
        },
        else => return .{},
    };
    const action: catalog.Action = if (statement == .merge or @import("mutation_policy.zig").selectRequired(statement)) .read_write else .write;
    const table = try backend.vtable.resolve(backend.ptr, a, target, action);
    const effects = @import("statement_effects.zig");
    const changes_parent_rows = switch (statement) {
        .insert => |insert| if (insert.conflict) |conflict| conflict.assignments.len != 0 else false,
        else => true,
    };
    const native_target = table.sql_persistence != null;
    const publication_scope = discover_command_scope and table.publication_capture;
    const native_foreign_key = discover_command_scope and native_target and
        for (table.constraints) |constraint| {
            if (constraint.kind == .foreign_key) break true;
        } else false;
    // Native FK targets need a transaction even when the statement has no
    // triggers or incoming effects to bind into the ordered statement graph.
    // An incoming stamp proves coverage without identifying child storage.
    return .{
        .required = @import("statement_effects.zig").requiresCoordination(table),
        .managed_relational = table.managed_relational != null,
        .native = table.sql_persistence != null,
        .outgoing_fk = for (table.constraints) |constraint| {
            if (constraint.kind == .foreign_key) break true;
        } else false,
        .guarded = effects.requiresCoordination(table) or native_foreign_key or publication_scope,
        .command_scope = discover_command_scope and
            (publication_scope or native_target or (changes_parent_rows and effects.mayHaveIncomingForeignKeys(table))),
    };
}

pub fn bind(allocator: std.mem.Allocator, backend: catalog.Backend, compiled: *const compiler.Compiled, explicit_parameter_types: []const ?ast.ColumnType) anyerror!BoundStatement {
    const result = try bindInternal(allocator, backend, compiled, explicit_parameter_types);
    for (result.columns) |column| if (column.type == .array and column.element_type == null) return error.SqlTypeMismatch;
    var bound = result;
    if (backend.copy_filter) |source| {
        if (compiled.statement != .insert) return error.UnsupportedSqlExecution;
        const table = result.table orelse return error.InvalidSqlBackendResponse;
        const expression = try bound_scalars.predicateScalar(allocator, table, source.predicate);
        try validateCopyExpression(expression, 0);
        const invocation = try @import("parameter_binding.zig").Invocation.initLeaky(allocator, source.parameter_count);
        invocation.sequence_resolver = backend.sequence_resolver;
        invocation.routine_resolver = backend.routine_resolver;
        invocation.named_type_resolver = backend.named_type_resolver;
        try invocation.mergeInferred(source.descriptors);
        const types = try allocator.alloc(?ast.ColumnType, source.parameter_count);
        for (types, invocation.descriptors) |*kind, descriptor| kind.* = descriptor.kind;
        // COPY filters candidates, never a native scan. Force a typed residual
        // even when an ordinary DELETE could use a complete storage seek.
        const residual = try allocator.create(ast.Predicate);
        residual.* = .{ .scalar = expression };
        var filter = try bound_scalars.bindWithInvocation(allocator, table, .{ .delete = .{ .table = compiled.statement.insert.table, .predicate = residual } }, types, backend.settings_view, &.{}, invocation);
        for (filter.required) |ordinal| if (ordinal < table.columns.len and table.columns[ordinal].generated) return error.SqlCopyGeneratedReference;
        filter.parameter_descriptors = invocation.descriptors;
        bound.copy_filter = filter;
    }
    return @import("statement_effects.zig").coordinateMutation(allocator, backend, compiled.statement, bound);
}

fn validateCopyExpression(expression: *const ast.Scalar, depth: usize) !void {
    if (depth > 64) return error.SqlProgramLimitExceeded;
    switch (expression.*) {
        .call => |call| {
            if (call.subquery != null) return error.UnsupportedSqlShape;
            if (call.window != null) return error.SqlWindowingError;
            if (@import("aggregate_binding.zig").aggregateKind(call.name) != null or call.star or call.distinct or call.within_group != null or call.filter != null) return error.SqlGroupingError;
            for (call.args) |arg| try validateCopyExpression(arg, depth + 1);
        },
        .unary => |node| try validateCopyExpression(node.operand, depth + 1),
        .binary => |node| {
            try validateCopyExpression(node.left, depth + 1);
            try validateCopyExpression(node.right, depth + 1);
        },
        .cast => |node| try validateCopyExpression(node.operand, depth + 1),
        .case_when => |node| {
            for (node.branches) |branch| {
                try validateCopyExpression(branch.condition, depth + 1);
                try validateCopyExpression(branch.value, depth + 1);
            }
            if (node.otherwise) |value| try validateCopyExpression(value, depth + 1);
        },
        .in_list => |node| {
            try validateCopyExpression(node.operand, depth + 1);
            for (node.values) |value| try validateCopyExpression(value, depth + 1);
        },
        else => {},
    }
}

/// Bind COPY input with ordinary INSERT authority and assignment inference.
/// The one immutable target owns expansion of the implicit column list.
/// Execution admission, including FREEZE generation ownership, is separate.
pub fn copyWrite(allocator: std.mem.Allocator, backend: catalog.Backend, compiled: *const compiler.Compiled) !struct { compiled: compiler.Compiled, binding_backend: catalog.Backend } {
    const input = compiled.statement.copy_from;
    const adapter = try allocator.create(CopyWriteAdapter);
    adapter.* = .{ .backend = backend, .name = input.table, .table = try backend.vtable.resolve(backend.ptr, allocator, input.table, .write) };
    var names: std.ArrayList([]const u8) = .empty;
    if (input.columns.len != 0) try names.appendSlice(allocator, input.columns) else for (adapter.table.columns) |column| {
        if (!column.generated) try names.append(allocator, column.name);
    }
    if (names.items.len == 0) return error.UnsupportedSqlShape;
    const row = try allocator.alloc(ast.Value, names.items.len);
    for (row, 0..) |*value, i| value.* = .{ .parameter = @intCast(i + 1) };
    const rows = try allocator.alloc([]const ast.Value, 1);
    rows[0] = row;
    var lowered = compiled.*;
    lowered.parameter_count = @intCast(row.len);
    lowered.statement = .{ .insert = .{ .table = input.table, .columns = try names.toOwnedSlice(allocator), .rows = rows, .overriding = .system } };
    var binding_backend = adapter.iface();
    binding_backend.copy_filter = if (input.predicate) |predicate| .{ .predicate = predicate, .parameter_count = compiled.parameter_count, .descriptors = backend.parameter_descriptor_hints } else null;
    binding_backend.parameter_descriptor_hints = &.{};
    binding_backend.parameter_fallback_types = &.{};
    return .{ .compiled = lowered, .binding_backend = binding_backend };
}

// Description-only INSERT binding may reuse exactly the authorized target.
// The shared read adapter deliberately rejects write authority; keep it so.
const CopyWriteAdapter = struct {
    backend: catalog.Backend,
    name: ast.Name,
    table: catalog.Table,
    const with_identity: catalog.Backend.VTable = .{ .resolve = resolve, .checkpoint = checkpoint, .scan = scan, .mutate = mutate, .generate_row_id = generateRowId };
    const without_identity: catalog.Backend.VTable = .{ .resolve = resolve, .checkpoint = checkpoint, .scan = scan, .mutate = mutate };
    fn iface(self: *@This()) catalog.Backend {
        var result = self.backend;
        result.ptr = self;
        result.vtable = if (self.backend.vtable.generate_row_id != null) &with_identity else &without_identity;
        return result;
    }
    fn resolve(raw: *anyopaque, _: std.mem.Allocator, name: ast.Name, action: catalog.Action) !catalog.Table {
        const self: *@This() = @ptrCast(@alignCast(raw));
        if (action != .write or !std.meta.eql(self.name, name)) return error.UnsupportedSqlExecution;
        return self.table;
    }
    fn generateRowId(raw: *anyopaque, a: std.mem.Allocator) ![]const u8 {
        const self: *@This() = @ptrCast(@alignCast(raw));
        const generate = self.backend.vtable.generate_row_id orelse return error.UnsupportedSqlExecution;
        return generate(self.backend.ptr, a);
    }
    fn checkpoint(raw: *anyopaque) !void {
        const self: *@This() = @ptrCast(@alignCast(raw));
        try self.backend.vtable.checkpoint(self.backend.ptr);
    }
    fn scan(_: *anyopaque, _: std.mem.Allocator, _: catalog.Table, _: catalog.Scan) !catalog.Page {
        return error.UnsupportedSqlExecution;
    }
    fn mutate(_: *anyopaque, _: std.mem.Allocator, _: std.mem.Allocator, _: catalog.Table, _: []const catalog.Mutation) !catalog.MutationOutcome {
        return error.UnsupportedSqlExecution;
    }
};

pub fn copyRead(allocator: std.mem.Allocator, backend: catalog.Backend, compiled: *const compiler.Compiled) !struct { compiled: compiler.Compiled, binding_backend: catalog.Backend } {
    var read = compiled.*;
    const command = compiled.statement.copy_to;
    var query = command.query.*;
    var binding_backend = backend;
    if (command.implicit_columns) {
        const adapter = try allocator.create(@import("relation_binding.zig").ResolveAdapter);
        adapter.* = .{ .backend = backend, .table = try backend.vtable.resolve(backend.ptr, allocator, query.table.?, .read) };
        var projections: std.ArrayList(ast.Projection) = .empty;
        for (adapter.table.columns) |column| {
            if (column.generated or adapter.table.isManagedPrivateColumn(column)) continue;
            try projections.append(allocator, .{ .field = column.name });
        }
        if (projections.items.len == 0) return error.UnsupportedSqlShape;
        query.columns = try projections.toOwnedSlice(allocator);
        binding_backend = adapter.iface();
    }
    read.statement = .{ .select = query };
    return .{ .compiled = read, .binding_backend = binding_backend };
}

/// Internal plans retain full typed descriptors. Wire validation belongs only
/// at the public statement boundary, never at a derived relation boundary.
pub fn bindInternal(allocator: std.mem.Allocator, backend: catalog.Backend, compiled: *const compiler.Compiled, explicit_parameter_types: []const ?ast.ColumnType) anyerror!BoundStatement {
    var result = try bindWithQueryShape(allocator, backend, compiled, explicit_parameter_types, .adaptive);
    try result.authorizeManagedReads(allocator, &backend);
    return result;
}

/// DISTINCT and window lowering inspect a SELECT before its complete
/// demand is known. The returned input remains pending and is rejected
/// by execution until its owning SELECT completes authorization.
pub fn bindProjectionInput(allocator: std.mem.Allocator, backend: catalog.Backend, compiled: *const compiler.Compiled, explicit_parameter_types: []const ?ast.ColumnType) anyerror!BoundStatement {
    if (compiled.statement != .select) return error.InvalidSqlProgram;
    return bindWithQueryShape(allocator, backend, compiled, explicit_parameter_types, .adaptive);
}

const QueryShape = enum { adaptive, cursor };

/// Mutation producers require a pullable complete query, including singleton
/// and single-table inputs. Bind that shape once while preserving the ordinary
/// authorization, parameter inference and lowering path. Public simple SELECTs
/// retain their direct execution shape.
fn bindWithQueryShape(allocator: std.mem.Allocator, backend: catalog.Backend, compiled: *const compiler.Compiled, explicit_parameter_types: []const ?ast.ColumnType, shape: QueryShape) anyerror!BoundStatement {
    // Locking is an execution capability, not a decoration on a read. Keep
    // every lowering path closed until the provider can retain native grants.
    if (compiled.statement == .select and compiled.statement.select.locking != null) return @import("locking.zig").bind(allocator, backend, compiled, explicit_parameter_types);
    if (compiled.uses_row_locks and compiled.statement != .explain) return error.UnsupportedSqlExecution;
    if (compiled.statement == .lock_table) return @import("locking.zig").bindTables(allocator, backend, compiled.statement.lock_table);
    if (compiled.statement == .notification) {
        if (backend.notification_provider == null) return error.UnsupportedSqlExecution;
        try compiled.statement.notification.validate();
        return .{ .table = null, .action = .read_write, .columns = &.{}, .parameter_types = &.{}, .json_literals = .empty };
    }
    if (compiled.statement == .copy_to) {
        const read = try copyRead(allocator, backend, compiled);
        return bindInternal(allocator, read.binding_backend, &read.compiled, explicit_parameter_types);
    }
    var statement_backend = backend;
    if (statement_backend.parameter_invocation == null and (compiled.parameter_count != 0 or (compiled.uses_sequences and backend.sequence_resolver != null) or backend.routine_resolver != null or backend.procedure_resolver != null or backend.named_type_resolver != null)) {
        const invocation = try @import("parameter_binding.zig").Invocation.initLeaky(allocator, compiled.parameter_count);
        invocation.sequence_resolver = backend.sequence_resolver;
        invocation.routine_resolver = backend.routine_resolver;
        invocation.named_type_resolver = backend.named_type_resolver;
        invocation.fallbacks = backend.parameter_fallback_types;
        try invocation.mergeInferred(backend.parameter_descriptor_hints);
        statement_backend.parameter_invocation = invocation;
    }
    if (statement_backend.parameter_invocation) |invocation| {
        if (invocation.sequence_resolver == null) invocation.sequence_resolver = backend.sequence_resolver;
        if (invocation.routine_resolver == null) invocation.routine_resolver = backend.routine_resolver;
        if (invocation.named_type_resolver == null) invocation.named_type_resolver = backend.named_type_resolver;
        try invocation.mergeCoarse(explicit_parameter_types);
    }
    var result = try bindImpl(allocator, statement_backend, compiled, explicit_parameter_types, shape);
    if (compiled.statement == .select and result.relation == null and result.private_inputs == null) {
        if (result.table) |*table| result.private_inputs = try BoundStatement.ProjectionProtection.direct(allocator, table, compiled.statement.select);
    }
    result.parameter_invocation = statement_backend.parameter_invocation;
    if (statement_backend.parameter_invocation) |invocation| {
        try invocation.mergeCoarse(result.parameter_types);
        result.parameter_descriptors = invocation.descriptors;
    }
    return result;
}

fn bindImpl(allocator: std.mem.Allocator, backend: catalog.Backend, compiled: *const compiler.Compiled, explicit_parameter_types: []const ?ast.ColumnType, shape: QueryShape) anyerror!BoundStatement {
    if (compiled.statement == .effect_block) return @import("statement_effects.zig").bind(allocator, backend, compiled, explicit_parameter_types);
    if (compiled.statement == .call) {
        const parameters = try allocator.alloc(?ast.ColumnType, compiled.parameter_count);
        @memset(parameters, null);
        @memcpy(parameters[0..explicit_parameter_types.len], explicit_parameter_types);
        const call = try @import("procedure.zig").bind(allocator, backend, backend.parameter_invocation, compiled.statement.call, parameters);
        return .{ .action = .read, .table = null, .columns = &.{}, .parameter_types = parameters, .json_literals = .empty, .procedure = call };
    }
    if (compiled.statement == .explain) {
        const inner: compiler.Compiled = .{ .arena = undefined, .statement = compiled.statement.explain.statement.*, .parameter_count = compiled.parameter_count };
        var inspected = try bindInternal(allocator, backend, &inner, explicit_parameter_types);
        // Keep the complete inner identity manifest for prepared/pgwire
        // validation. An EXPLAIN of a join must not pin only its first table.
        inspected.action = .read;
        inspected.columns = try allocator.dupe(Column, &.{.{ .name = "QUERY PLAN", .type = .string }});
        return inspected;
    }
    if (explicit_parameter_types.len > compiled.parameter_count) return error.InvalidSqlParameters;
    if (compiled.statement == .select and compiled.statement.select.distinct != null) {
        var lowered = compiled.*;
        lowered.statement = .{ .select = try @import("distinct_lowering.zig").lower(allocator, backend, compiled, explicit_parameter_types) };
        return bindWithQueryShape(allocator, backend, &lowered, explicit_parameter_types, shape);
    }
    if (compiled.statement == .select) try @import("window_binding.zig").validatePlacement(compiled.statement.select);
    if (compiled.statement == .select and compiled.statement.select.source == null and compiled.statement.select.table != null and backend.vtable.resolve_read != null and backend.prepared_read == null and !(backend.statement_ctes != null or @import("relation_binding.zig").acceptsWithCatalog(compiled.statement.select, backend.routine_resolver)) and !@import("subquery_lowering.zig").accepts(compiled.statement.select)) {
        const name = compiled.statement.select.table.?;
        const resolved = try backend.resolveRead(allocator, name);
        if (resolved == .view) {
            var rewritten = compiled.*;
            const source = try allocator.create(ast.Relation);
            source.* = .{ .table = .{ .name = name } };
            rewritten.statement.select.source = source;
            rewritten.statement.select.table = null;
            const prepared = try allocator.create(catalog.Backend.PreparedRead);
            prepared.* = .{ .name = name, .relation = resolved };
            var pinned = backend;
            pinned.prepared_read = prepared;
            return bindWithQueryShape(allocator, pinned, &rewritten, explicit_parameter_types, shape);
        }
        var adapter: @import("relation_binding.zig").ResolveAdapter = .{ .backend = backend, .table = resolved.table };
        return bindWithQueryShape(allocator, adapter.iface(), compiled, explicit_parameter_types, shape);
    }
    if (compiled.statement == .select and @import("subquery_lowering.zig").accepts(compiled.statement.select) and !@import("subquery_lowering.zig").needsProjectionDomain(compiled.statement.select)) {
        var lowered = compiled.*;
        lowered.statement = .{ .select = try @import("subquery_lowering.zig").lower(allocator, compiled.statement.select) };
        return bindWithQueryShape(allocator, backend, &lowered, explicit_parameter_types, shape);
    }
    // A mutation scalar subquery needs the same captured, decorrelated source
    // plan as joined DML. Route target-only UPDATE/DELETE through that planner
    // so the inner relation is scanned once under the statement snapshot,
    // never once per target row or outside the mutation's range proof.
    if (compiled.statement == .update and compiled.statement.update.source == null) {
        const lowering = @import("subquery_lowering.zig");
        var mutation = compiled.statement.update;
        var needs_relation = if (mutation.predicate) |predicate| lowering.predicateHas(predicate) else false;
        needs_relation = needs_relation or returningReads(mutation.returning);
        for (mutation.assignments) |assignment| {
            needs_relation = needs_relation or assignment.use_default;
            if (assignment.expression) |expression| needs_relation = needs_relation or lowering.has(expression);
        }
        if (needs_relation) {
            const source = try allocator.create(ast.Relation);
            source.* = .{ .table = .{ .name = mutation.table, .alias = mutation.alias, .mutation_target = true, .mutation_document = true, .mutation_presence = true } };
            mutation.source = source;
            var lowered = compiled.*;
            lowered.statement = .{ .update = mutation };
            return bindWithQueryShape(allocator, backend, &lowered, explicit_parameter_types, shape);
        }
    }
    if (compiled.statement == .delete and compiled.statement.delete.source == null) {
        const lowering = @import("subquery_lowering.zig");
        var mutation = compiled.statement.delete;
        if ((if (mutation.predicate) |predicate| lowering.predicateHas(predicate) else false) or returningReads(mutation.returning)) {
            const source = try allocator.create(ast.Relation);
            source.* = .{ .table = .{ .name = mutation.table, .alias = mutation.alias, .mutation_target = true, .mutation_presence = true } };
            mutation.source = source;
            var lowered = compiled.*;
            lowered.statement = .{ .delete = mutation };
            return bindWithQueryShape(allocator, backend, &lowered, explicit_parameter_types, shape);
        }
    }
    if (compiled.statement == .select and (backend.statement_ctes != null or @import("relation_binding.zig").acceptsWithCatalog(compiled.statement.select, backend.routine_resolver) or (shape == .cursor and !compiled.statement.select.catalog_calls_bound and compiled.statement.select.windows.len == 0))) {
        return bindRelationSelect(allocator, backend, compiled, explicit_parameter_types);
    }
    if (compiled.statement == .select and compiled.statement.select.windows.len != 0) {
        // Validate even unused WINDOW declarations without evaluating them.
        // Pin the same table for validation and the executable projection.
        const relations = @import("relation_binding.zig");
        var adapter: ?relations.ResolveAdapter = null;
        const pinned = if (compiled.statement.select.table) |name| blk: {
            adapter = .{ .backend = backend, .table = try backend.vtable.resolve(backend.ptr, allocator, name, .read) };
            break :blk adapter.?.iface();
        } else backend;
        // The executable projection below drops the declarations. Bind
        // managed aliases once in the relation scope so the retained grant
        // also covers unused definitions, including on a bare SELECT *.
        if (adapter) |owner| if (owner.table.managed_read_pending)
            return bindRelationSelect(allocator, pinned, compiled, explicit_parameter_types);
        var validation = compiled.*;
        const query = &validation.statement.select;
        var projections: std.ArrayList(ast.Projection) = .empty;
        try projections.appendSlice(allocator, query.columns);
        if (query.count_all) {
            const count = try allocator.create(ast.Scalar);
            count.* = .{ .call = .{ .name = "count", .args = &.{}, .star = true } };
            try projections.append(allocator, .{ .expression = count });
        }
        for (query.windows) |definition| {
            const row_number = try allocator.create(ast.Scalar);
            row_number.* = .{ .call = .{ .name = "row_number", .args = &.{}, .window = definition.window } };
            try projections.append(allocator, .{ .expression = row_number });
        }
        query.columns = try projections.toOwnedSlice(allocator);
        query.windows = &.{};
        query.count_all = false;
        query.order_by = &.{};
        const validated = try bindWithQueryShape(allocator, pinned, &validation, explicit_parameter_types, shape);
        var executable = compiled.*;
        executable.statement.select.windows = &.{};
        return bindWithQueryShape(allocator, pinned, &executable, validated.parameter_types, shape);
    }
    if (@import("ddl_runtime.zig").accepts(compiled.statement)) {
        if (compiled.statement == .catalog_ddl) if (compiled.statement.catalog_ddl.population) |intent| {
            if (backend.vtable.ddl == null) return error.UnsupportedSqlExecution;
            if (intent.query) |query| {
                var read = compiled.*;
                read.statement = .{ .select = query.* };
                var bound = try bindInternal(allocator, backend, &read, explicit_parameter_types);
                // Retain source identity/parameter constraints for prepared
                // validation, but population DDL has no result row metadata.
                bound.columns = &.{};
                bound.action = .admin;
                return bound;
            }
        };
        if (compiled.parameter_count != 0) return error.InvalidSqlParameters;
        if (backend.vtable.ddl == null) return error.UnsupportedSqlExecution;
        try backend.vtable.checkpoint(backend.ptr);
        if (compiled.statement == .create_table) {
            const schema_json = try @import("ddl_runtime.zig").createSchemaAlloc(allocator, compiled.statement.create_table);
            allocator.free(schema_json);
        }
        // DDL has no result row or existing table binding. Describe must never
        // create/drop an object merely to discover its protocol metadata.
        return .{ .table = null, .action = .admin, .columns = &.{}, .parameter_types = &.{}, .json_literals = .empty };
    }
    if (compiled.statement == .select and @import("window_binding.zig").accepts(compiled.statement.select)) {
        const window = try allocator.create(@import("window_binding.zig").Bound);
        window.* = try @import("window_binding.zig").bind(allocator, backend, compiled, explicit_parameter_types);
        const columns = try allocator.alloc(Column, window.outputs.len);
        for (columns, window.names, window.outputs) |*column, name, program| column.* = .{ .name = name, .type = internalKind(program.output_type.kind), .element_type = program.output_type.element_type, .numeric_modifier = program.output_type.numeric_modifier, .enum_view = program.output_type.enum_view, .domain_view = @import("scalar.zig").domainViewOf(program.output_type), .temporal_kind = program.output_type.temporal_kind, .untyped_null = program.output_type.kind == null };
        return .{ .table = window.input.table, .action = .read, .columns = columns, .parameter_types = window.input.parameter_types, .json_literals = .empty, .window = window };
    }
    if (compiled.statement == .select and @import("aggregate_binding.zig").accepts(compiled.statement.select)) {
        try backend.vtable.checkpoint(backend.ptr);
        const table = if (compiled.statement.select.table) |name| try backend.vtable.resolve(backend.ptr, allocator, name, .read) else null;
        const parameters = try allocator.alloc(?ast.ColumnType, compiled.parameter_count);
        @memset(parameters, null);
        @memcpy(parameters[0..explicit_parameter_types.len], explicit_parameter_types);
        const aggregate = try allocator.create(@import("aggregate_binding.zig").Bound);
        aggregate.* = try @import("aggregate_binding.zig").bindWithInvocation(allocator, table, compiled.statement.select, parameters, backend.settings_view, backend.parameter_invocation);
        const columns = try allocator.alloc(Column, aggregate.outputs.len);
        for (columns, aggregate.names, aggregate.outputs) |*column, name, program| column.* = .{ .name = name, .type = internalKind(program.output_type.kind), .element_type = program.output_type.element_type, .numeric_modifier = program.output_type.numeric_modifier, .enum_view = program.output_type.enum_view, .domain_view = @import("scalar.zig").domainViewOf(program.output_type), .temporal_kind = program.output_type.temporal_kind, .untyped_null = program.output_type.kind == null };
        var json_literals: std.StringHashMapUnmanaged(Json) = .empty;
        if (table) |definition| {
            const contexts = try allocator.alloc(?ast.ColumnType, parameters.len);
            @memset(contexts, null);
            var context: Context = .{ .allocator = allocator, .backend = backend, .table = definition, .parameters = parameters, .contexts = contexts };
            try context.predicate(compiled.statement.select.predicate);
            json_literals = context.json_literals;
        }
        return .{ .table = table, .action = .read, .columns = columns, .parameter_types = parameters, .json_literals = json_literals, .scalars = aggregate.input, .aggregate = aggregate };
    }
    if (compiled.statement == .select and compiled.statement.select.table == null) {
        try backend.vtable.checkpoint(backend.ptr);
        return bindConstantSelect(allocator, compiled, explicit_parameter_types, backend.settings_view, backend.parameter_fallback_types, backend.parameter_invocation);
    }
    if (compiled.statement == .merge) {
        try backend.vtable.checkpoint(backend.ptr);
        const merge = compiled.statement.merge;
        var target_table = try backend.vtable.resolve(backend.ptr, allocator, merge.table, .read_write);
        target_table.sql_select_required = true;
        try @import("mutation_policy.zig").bindPrivileges(&target_table, compiled.statement);
        const bound = try allocator.create(@import("merge_mutation.zig").Candidates);
        bound.* = try @import("merge_mutation.zig").bindCandidates(allocator, backend, target_table, compiled, explicit_parameter_types);
        return .{ .table = target_table, .action = .read_write, .columns = if (bound.returning_plan) |plan| plan.columns else &.{}, .parameter_types = bound.parameter_types, .json_literals = .empty, .merge_mutation = bound };
    }
    return bindTableStatement(allocator, backend, compiled, explicit_parameter_types);
}

fn bindRelationSelect(allocator: std.mem.Allocator, backend: catalog.Backend, compiled: *const compiler.Compiled, explicit_parameter_types: []const ?ast.ColumnType) anyerror!BoundStatement {
    const relations = @import("relation_binding.zig");
    const parameters = try allocator.alloc(?ast.ColumnType, compiled.parameter_count);
    @memset(parameters, null);
    @memcpy(parameters[0..explicit_parameter_types.len], explicit_parameter_types);
    const relation = try allocator.create(relations.Bound);
    relation.* = try relations.bind(allocator, backend, compiled.statement.select, parameters);
    var adapter: relations.ResolveAdapter = .{ .backend = backend, .table = relation.table };
    var resolved_statement = relation.statement;
    resolved_statement.catalog_calls_bound = true;
    const lowered: compiler.Compiled = .{ .arena = undefined, .statement = .{ .select = resolved_statement }, .parameter_count = compiled.parameter_count };
    var result = try bindInternal(allocator, adapter.iface(), &lowered, parameters);
    result.relation = relation;
    const output_columns = try allocator.dupe(Column, result.columns);
    for (output_columns, 0..) |*column, index| column.untyped_null = column.untyped_null or relations.outputUntypedNull(relation.*, index);
    result.columns = output_columns;
    return result;
}

// Table mutation and RETURNING binding has its own scratch frame. Recursive
// query rewrites and derived relations must not reserve that frame at every level.
fn bindTableStatement(allocator: std.mem.Allocator, backend: catalog.Backend, compiled_input: *const compiler.Compiled, explicit_parameter_types: []const ?ast.ColumnType) anyerror!BoundStatement {
    // Normalize only this owned binding. Cached compiler syntax is immutable.
    var insertion_compiled = compiled_input.*;
    const compiled = &insertion_compiled;
    const target: struct { name: ast.Name, action: catalog.Action } = switch (compiled.statement) {
        .select => |statement| .{ .name = statement.table.?, .action = .read },
        .insert => |statement| .{ .name = statement.table, .action = if (@import("mutation_policy.zig").selectRequired(compiled.statement)) .read_write else .write },
        .update => |statement| .{ .name = statement.table, .action = if (@import("mutation_policy.zig").selectRequired(compiled.statement)) .read_write else .write },
        .delete => |statement| .{ .name = statement.table, .action = if (@import("mutation_policy.zig").selectRequired(compiled.statement)) .read_write else .write },
        else => return error.UnsupportedSqlExecution,
    };
    try backend.vtable.checkpoint(backend.ptr);
    var table = try backend.vtable.resolve(backend.ptr, allocator, target.name, target.action);
    // The parser encodes an unqualified, standalone star as zero columns.
    // Discovery has the entire private schema, so let the normal relation
    // expander select public outputs while retaining hidden predicate and
    // order inputs. Reuse the same authorized resolution for the scan.
    if (table.managed_read_pending and compiled.statement == .select and
        compiled.statement.select.columns.len == 0 and !compiled.statement.select.count_all)
    {
        var adapter: @import("relation_binding.zig").ResolveAdapter = .{ .backend = backend, .table = table };
        return bindRelationSelect(allocator, adapter.iface(), compiled, explicit_parameter_types);
    }
    if (compiled.statement == .insert and compiled.statement.insert.implicit_columns) {
        if (table.storage_mode != .relational) return error.UnsupportedSqlShape;
        const insertion = &compiled.statement.insert;
        const width = if (insertion.source) |source| source_width: {
            const slots = try allocator.alloc(?ast.ColumnType, compiled.parameter_count);
            @memset(slots, null);
            @memcpy(slots[0..explicit_parameter_types.len], explicit_parameter_types);
            const degree = try @import("relation_binding.zig").assignmentWidth(allocator, backend, source.*, slots);
            const captures = if (insertion.conflict) |clause| clause.capture_count else 0;
            if (degree < captures) return error.InvalidSqlBackendResponse;
            break :source_width degree - captures;
        } else if (insertion.rows.len != 0) insertion.rows[0].len else 0;
        if (width > table.columns.len) return error.InvalidSqlSyntax;
        const names = try allocator.alloc([]const u8, width);
        for (table.columns[0..width], names) |column, *name| name.* = column.name;
        insertion.columns = names;
        insertion.implicit_columns = false;
    }
    // Analyze assignment indirection before source binding/evaluation. The
    // read resolver intentionally accepts qualified names; INSERT cannot use
    // that interpretation for metadata.profile or table.column targets.
    if (compiled.statement == .insert) try table.validateInsertTargets(compiled.statement.insert.columns);
    table.row_policy_purpose = @import("mutation_policy.zig").scanPurpose(compiled.statement);
    table.sql_select_required = @import("mutation_policy.zig").selectRequired(compiled.statement);
    try @import("mutation_policy.zig").bindPrivileges(&table, compiled.statement);
    const parameters = try allocator.alloc(?ast.ColumnType, compiled.parameter_count);
    @memset(parameters, null);
    @memcpy(parameters[0..explicit_parameter_types.len], explicit_parameter_types);
    const joined = switch (compiled.statement) {
        .update => |statement| statement.source != null,
        .delete => |statement| statement.source != null,
        else => false,
    };
    const returning_columns: ?[]const ast.Projection = switch (compiled.statement) {
        .insert => |statement| statement.returning,
        .update => |statement| statement.returning,
        .delete => |statement| statement.returning,
        else => null,
    };
    var projection_name = target.name;
    switch (compiled.statement) {
        .insert => |statement| if (statement.alias) |alias| {
            projection_name.table = alias;
        },
        .update => |statement| if (statement.alias) |alias| {
            projection_name.table = alias;
        },
        .delete => |statement| if (statement.alias) |alias| {
            projection_name.table = alias;
        },
        else => {},
    }
    const target_aliased = switch (compiled.statement) {
        .insert => |statement| statement.alias != null,
        .update => |statement| statement.alias != null,
        .delete => |statement| statement.alias != null,
        else => false,
    };
    const relational_returning = returningReads(returning_columns);
    var returning_scope_failure: ?anyerror = null;
    const returning_select: ?ast.Select = if (returning_columns) |projections| selection: {
        if (joined) break :selection null;
        if (!relational_returning) {
            const normalized = @import("relation_binding.zig").normalizeTargetProjection(allocator, backend, table, projection_name, target_aliased, projections) catch |err| {
                // PostgreSQL analyzes ON CONFLICT before RETURNING. Retain a
                // definite later scope failure without rebinding a valid
                // projection or losing its shared parameter inference. Memory,
                // cancellation and authority failures remain immediate.
                if (compiled.statement == .insert and compiled.statement.insert.conflict != null and (err == error.UndefinedColumn or err == error.AmbiguousSqlColumn or err == error.UndefinedTable)) {
                    returning_scope_failure = err;
                    break :selection null;
                }
                return err;
            };
            break :selection .{ .table = target.name, .columns = normalized };
        }
        const source = try allocator.create(ast.Relation);
        source.* = .{ .table = .{ .name = target.name, .alias = if (target_aliased) projection_name.table else null, .prepared_rows = true } };
        break :selection .{ .source = source, .columns = projections, .ctes = switch (compiled.statement) {
            .update => |mutation| mutation.ctes,
            .delete => |mutation| mutation.ctes,
            else => &.{},
        } };
    } else null;
    if (returning_select) |selection| {
        if (@import("aggregate_binding.zig").accepts(selection)) return error.UnsupportedSqlShape;
        var adapter: @import("relation_binding.zig").TargetResolveAdapter = .{ .backend = backend, .table = table, .name = target.name, .prepared_images = true };
        var returning_backend = adapter.iface();
        if (!relational_returning) returning_backend.statement_ctes = null;
        try @import("relation_binding.zig").inferExpected(allocator, returning_backend, selection, parameters, &.{});
    }
    const contexts = try allocator.alloc(?ast.ColumnType, compiled.parameter_count);
    defer allocator.free(contexts);
    @memset(contexts, null);
    var context: Context = .{ .allocator = allocator, .backend = backend, .table = table, .parameters = parameters, .contexts = contexts };
    if (!joined) context.scalars = try bound_scalars.bindWithInvocation(allocator, table, compiled.statement, parameters, backend.settings_view, backend.parameter_fallback_types, backend.parameter_invocation);
    const columns: []const Column = if (joined) &.{} else switch (compiled.statement) {
        .select => |statement| try context.select(statement),
        .insert => |statement| blk: {
            try context.insert(statement);
            break :blk &.{};
        },
        .update => |statement| blk: {
            try context.update(statement);
            break :blk &.{};
        },
        .delete => |statement| blk: {
            try context.predicate(statement.predicate);
            break :blk &.{};
        },
        else => unreachable,
    };
    var result: BoundStatement = .{ .table = table, .action = target.action, .columns = columns, .parameter_types = parameters, .json_literals = context.json_literals, .scalars = context.scalars, .order_keys = context.order_keys, .primary_order = context.primary_order };
    if (compiled.statement == .insert and compiled_input.statement.insert.implicit_columns) result.normalized_insert_columns = compiled.statement.insert.columns;
    if (joined) {
        const bound = try allocator.create(@import("joined_mutation.zig").Bound);
        bound.* = try @import("joined_mutation.zig").bind(allocator, backend, table, compiled, parameters);
        result.joined_mutation = bound;
        result.parameter_types = bound.input.parameter_types;
        if (bound.returning_plan) |plan| result.columns = plan.columns;
        if (bound.returning_binding) |output| {
            result.returning = output;
            result.returning_query = bound.returning_query;
            result.returning_projections = bound.returning_query.?.columns;
            result.columns = output.columns;
            result.parameter_types = output.parameter_types;
        }
    }
    if (compiled.statement == .insert) if (compiled.statement.insert.source) |source| {
        const insertion = compiled.statement.insert;
        var source_query = source.*;
        if (insertion.values_source_rows.len != 0) {
            // Direct VALUES parameters inherit the destination before the
            // generated source resolves a common set type. Parameters inside
            // scalar subqueries retain their own PostgreSQL inference boundary.
            if (backend.parameter_invocation) |invocation| for (insertion.values_source_rows, 0..) |row, row_index| {
                for (row, insertion.columns, 0..) |original, name, cell| {
                    if (original != .parameter or insertion.isDefault(row_index, cell)) continue;
                    const column = try table.column(name);
                    const expression: ast.Scalar = .{ .literal = original };
                    _ = try invocation.infer(allocator, &expression, &.{}, parameters, .{ .kind = column.type, .element_type = column.element_type, .numeric_modifier = column.numeric_modifier, .enum_view = column.enum_view, .domain_binding = @import("scalar.zig").domainBindingOf(column), .temporal_kind = column.temporal_kind }, .{ .assignment = true });
                }
            };
            var row_index: usize = 0;
            source_query = (try typedValuesSource(allocator, source, insertion, table, &row_index)).*;
            if (row_index != insertion.values_source_rows.len) return error.InvalidSqlParameters;
        }
        // Only still-unknown root string literals inherit a target array
        // domain. Typed text and strings already resolved inside a derived
        // relation keep their identity and require an explicit SQL cast.
        if (insertion.values_source_rows.len == 0) {
            const projections = try allocator.dupe(ast.Projection, source_query.columns);
            for (projections[0..@min(projections.len, insertion.columns.len)], insertion.columns[0..@min(projections.len, insertion.columns.len)]) |*projection, name| {
                const column = try table.column(name);
                if (column.type != .array) continue;
                const expression = projection.expression orelse continue;
                if (expression.* != .literal or expression.literal != .string) continue;
                const cast = try allocator.create(ast.Scalar);
                cast.* = .{ .cast = .{ .operand = expression, .type = .array, .element_type = column.element_type orelse return error.SqlAssignmentTypeMismatch, .numeric_modifier = column.numeric_modifier, .enum_view = column.enum_view, .domain_view = @import("scalar.zig").domainViewOf(column), .temporal_kind = column.temporal_kind } };
                projection.expression = cast;
            }
            source_query.columns = projections;
        }
        // Assignment context supplies the type of otherwise-untyped positional
        // parameters. The SELECT binder retains all source authorization and
        // immutable catalog identities separately from the target binding.
        const capture_count = if (insertion.conflict) |clause| clause.capture_count else 0;
        const expected = try allocator.alloc(ast.ColumnType, insertion.columns.len + capture_count);
        const expected_types = try allocator.alloc(@import("scalar.zig").Type, expected.len);
        for (insertion.columns, expected[0..insertion.columns.len], expected_types[0..insertion.columns.len]) |name, *kind, *descriptor| {
            const column = try table.column(name);
            kind.* = column.type;
            descriptor.* = .{ .kind = column.type, .element_type = column.element_type, .numeric_modifier = column.numeric_modifier, .enum_view = column.enum_view, .domain_binding = @import("scalar.zig").domainBindingOf(column), .temporal_kind = column.temporal_kind };
        }
        if (capture_count != 0) for (insertion.conflict.?.assignments) |assignment| if (assignment.capture_ordinal) |ordinal| {
            for (ordinal..ordinal + assignment.capture_span) |capture_index| {
                const column = try table.assignmentColumn(assignment.field);
                expected[insertion.columns.len + capture_index] = column.type;
                expected_types[insertion.columns.len + capture_index] = .{ .kind = column.type, .element_type = column.element_type, .numeric_modifier = column.numeric_modifier, .enum_view = column.enum_view, .domain_binding = @import("scalar.zig").domainBindingOf(column), .temporal_kind = column.temporal_kind };
            }
        };
        try @import("relation_binding.zig").inferExpectedTypes(allocator, backend, source_query, parameters, expected_types);
        const lowered: compiler.Compiled = .{ .arena = undefined, .statement = .{ .select = source_query }, .parameter_count = compiled.parameter_count };
        const bound = try allocator.create(BoundStatement);
        bound.* = try bindWithQueryShape(allocator, backend, &lowered, parameters, .cursor);
        try bound.authorizeManagedReads(allocator, &backend);
        if (bound.columns.len != expected.len) return error.InvalidSqlParameters;
        for (bound.columns[0..insertion.columns.len], insertion.columns) |source_column, name| {
            const destination = try table.column(name);
            if (source_column.type == .array and destination.type == .array and !@import("builtin_cast.zig").assignmentAllowed(source_column.element_type orelse return error.SqlAssignmentTypeMismatch, destination.element_type orelse return error.SqlAssignmentTypeMismatch)) return error.SqlAssignmentTypeMismatch;
            const untyped_null = source_column.untyped_null;
            if (!untyped_null and source_column.type != destination.type and destination.type != .string and !@import("builtin_cast.zig").numericAssignmentAllowed(source_column.type, destination.type) and !(insertion.values_source_rows.len != 0 and source_column.type == .string and (destination.type == .datetime or destination.type == .json or destination.type == .uuid))) return error.SqlAssignmentTypeMismatch;
        }
        result.insert_source = bound;
        result.parameter_types = bound.parameter_types;
    };
    if (compiled.statement == .insert) if (compiled.statement.insert.conflict) |clause| {
        const capture_types = try allocator.alloc(@import("scalar.zig").Type, clause.capture_count);
        if (clause.capture_count != 0) {
            const source = result.insert_source orelse return error.InvalidSqlBackendResponse;
            for (source.columns[compiled.statement.insert.columns.len..], capture_types) |column, *descriptor| descriptor.* = .{ .kind = column.type, .element_type = column.element_type, .numeric_modifier = column.numeric_modifier, .enum_view = column.enum_view, .domain_binding = @import("scalar.zig").domainBindingOf(column), .temporal_kind = column.temporal_kind };
        }
        result.conflict = try @import("conflict.zig").bind(allocator, backend, table, projection_name, target_aliased, clause, parameters, capture_types);
    };
    if (returning_scope_failure) |err| return err;
    if (returning_select) |selection| {
        var adapter: @import("relation_binding.zig").TargetResolveAdapter = .{ .backend = backend, .table = table, .name = target.name, .prepared_images = true };
        const returning_compiled: compiler.Compiled = .{ .arena = undefined, .statement = .{ .select = selection }, .parameter_count = compiled.parameter_count };
        const returning_bound = try allocator.create(BoundStatement);
        var returning_backend = adapter.iface();
        // Scalar RETURNING names belong to the pinned target. A surrounding
        // WITH scope must not force relation lowering and replace those names
        // with internal scan aliases. Subqueries retain their lexical scope.
        if (!relational_returning) returning_backend.statement_ctes = null;
        returning_bound.* = try bindInternal(allocator, returning_backend, &returning_compiled, result.parameter_types);
        // Backends with a revision assignment hook can supply NEW versions
        // before projecting RETURNING. A source INSERT on other backends can
        // still return no rows or fail on a duplicate without projecting NEW.
        const may_return_empty_insert = compiled.statement == .insert and
            compiled.statement.insert.source != null and compiled.statement.insert.values_source_rows.len == 0;
        if (table.storage_mode == .document and compiled.statement != .delete and
            backend.vtable.assign_document_revisions == null and !may_return_empty_insert)
        {
            for (selection.columns) |projection| if (!projection.wildcard and projection.expression == null and table.isDocumentVersion(projection.field)) return error.UnsupportedSqlShape;
            for (returning_bound.scalars.required) |ordinal| if (table.isDocumentVersion(returning_bound.scalars.columns[ordinal].name)) return error.UnsupportedSqlShape;
        }
        result.returning = returning_bound;
        result.returning_projections = selection.columns;
        if (relational_returning) result.returning_query = selection;
        result.columns = returning_bound.columns;
        result.parameter_types = returning_bound.parameter_types;
    }
    return result;
}

/// Locate physical dependencies through complete statement graphs. Receipt
/// validation must include producers and nested input/RETURNING plans even
/// when LIMIT 0 prevents their physical cursors from opening.
pub fn findPhysicalTable(bound: BoundStatement, id: u64) !?catalog.Table {
    var remaining: usize = 16384;
    return findPhysicalTableInner(bound, id, 0, &remaining);
}
fn findPhysicalTableInner(bound: BoundStatement, id: u64, depth: usize, remaining: *usize) anyerror!?catalog.Table {
    if (depth >= 64 or remaining.* == 0) return error.SqlProgramLimitExceeded;
    remaining.* -= 1;
    if (bound.relation) |relation| {
        for (relation.scans) |scan| if (scan.table.id == id) return scan.table;
    } else if (bound.table) |table| if (table.id == id) return table;
    if (bound.effect_graph) |graph| {
        for (graph.steps, graph.scope.definitions) |step, definition| {
            if (!step.mutation and (!step.demanded or definition.inline_read)) continue;
            if (try findPhysicalTableInner(step.binding, id, depth + 1, remaining)) |table| return table;
        }
        if (try findPhysicalTableInner(graph.root.binding, id, depth + 1, remaining)) |table| return table;
    }
    if (bound.window) |window| if (try findPhysicalTableInner(window.input.*, id, depth + 1, remaining)) |table| return table;
    if (bound.joined_mutation) |mutation| if (try findPhysicalTableInner(mutation.input.*, id, depth + 1, remaining)) |table| return table;
    if (bound.merge_mutation) |mutation| if (try findPhysicalTableInner(mutation.input.*, id, depth + 1, remaining)) |table| return table;
    if (bound.insert_source) |input| if (try findPhysicalTableInner(input.*, id, depth + 1, remaining)) |table| return table;
    if (bound.returning) |output| if (try findPhysicalTableInner(output.*, id, depth + 1, remaining)) |table| return table;
    return null;
}

pub fn returningReads(projections: ?[]const ast.Projection) bool {
    for (projections orelse return false) |projection| if (projection.expression) |expression| {
        if (@import("subquery_lowering.zig").has(expression)) return true;
    };
    return false;
}

/// Bind a mutation-owned prepared relation through the ordinary SELECT
/// planner, including demand-masked subqueries and captured physical scans.
pub fn bindPreparedReturning(allocator: std.mem.Allocator, backend: catalog.Backend, statement: ast.Select, parameters: []?ast.ColumnType, scope: []const @import("relation_binding.zig").Column) !BoundStatement {
    if (@import("aggregate_binding.zig").accepts(statement)) return error.UnsupportedSqlShape;
    if (@import("window_binding.zig").accepts(statement)) return error.UnsupportedSqlShape;
    const relations = @import("relation_binding.zig");
    const relation = try allocator.create(relations.Bound);
    relation.* = try relations.bindPreparedScope(allocator, backend, statement, parameters, scope);
    var adapter: relations.ResolveAdapter = .{ .backend = backend, .table = relation.table };
    const lowered: compiler.Compiled = .{ .arena = undefined, .statement = .{ .select = relation.statement }, .parameter_count = std.math.cast(u32, parameters.len) orelse return error.TooManyParameters };
    var result = try bindInternal(allocator, adapter.iface(), &lowered, parameters);
    result.relation = relation;
    try result.authorizeManagedReads(allocator, &backend);
    const columns = try allocator.dupe(Column, result.columns);
    for (columns, 0..) |*column, index| column.untyped_null = column.untyped_null or relations.outputUntypedNull(relation.*, index);
    result.columns = columns;
    return result;
}

fn bindConstantSelect(alloc: std.mem.Allocator, compiled: *const compiler.Compiled, hints: []const ?ast.ColumnType, settings: ?*const @import("setting_catalog.zig").View, fallbacks: []const ?ast.ColumnType, invocation: ?*@import("parameter_binding.zig").Invocation) !BoundStatement {
    const statement = compiled.statement.select;
    if (!statement.count_all and statement.columns.len == 0) return error.UndefinedColumn;
    const parameters = try alloc.alloc(?ast.ColumnType, compiled.parameter_count);
    @memset(parameters, null);
    @memcpy(parameters[0..hints.len], hints);
    for ([_]?ast.Value{ statement.limit, statement.offset }) |optional| if (optional) |node| {
        switch (node) {
            .integer => {},
            .null => {},
            .parameter => |slot| {
                if (slot == 0 or slot > parameters.len) return error.InvalidSqlParameters;
                if (parameters[slot - 1]) |kind| if (kind != .integer) return error.ConflictingSqlParameterTypes;
                parameters[slot - 1] = .integer;
            },
            else => return error.InvalidSqlLimit,
        }
    };
    const scalars = try bound_scalars.bindWithInvocation(alloc, null, compiled.statement, parameters, settings, fallbacks, invocation);
    const columns = try alloc.alloc(Column, if (statement.count_all) 1 else statement.columns.len);
    if (statement.count_all) {
        columns[0] = .{ .name = try alloc.dupe(u8, statement.count_alias orelse "count"), .type = .integer };
    } else for (statement.columns, scalars.projections, columns) |projection, program, *column| {
        const expression = program orelse return error.UndefinedColumn;
        column.* = .{ .name = try alloc.dupe(u8, projection.alias orelse "?column?"), .type = internalKind(expression.output_type.kind), .element_type = expression.output_type.element_type, .numeric_modifier = expression.output_type.numeric_modifier, .enum_view = expression.output_type.enum_view, .domain_view = @import("scalar.zig").domainViewOf(expression.output_type), .temporal_kind = expression.output_type.temporal_kind, .untyped_null = expression.output_type.kind == null };
    }
    // Ordering a singleton changes nothing, but names must still resolve.
    for (statement.order_by) |order| {
        if (order.expression != null) continue;
        if (order.position) |position| {
            if (position == 0 or position > columns.len) return error.UndefinedColumn;
            continue;
        }
        var found: usize = 0;
        for (columns) |column| if (std.mem.eql(u8, column.name, order.field)) {
            found += 1;
        };
        if (found == 0) return error.UndefinedColumn;
        if (found > 1) return error.AmbiguousSqlColumn;
    }
    return .{ .table = null, .action = .read, .columns = columns, .parameter_types = parameters, .json_literals = .empty, .scalars = scalars };
}

const Context = struct {
    scalars: bound_scalars.Bound = .{},
    order_keys: []const OrderKey = &.{},
    primary_order: bool = false,
    allocator: std.mem.Allocator,
    backend: catalog.Backend,
    table: catalog.Table,
    parameters: []?ast.ColumnType,
    contexts: []?ast.ColumnType,
    predicate_terms: usize = 0,
    json_literals: std.StringHashMapUnmanaged(Json) = .empty,

    fn parameter(self: *Context, index: u32, expected: ast.ColumnType) !void {
        if (index == 0 or index > self.parameters.len) return error.InvalidSqlParameters;
        const slot = index - 1;
        if (self.contexts[slot]) |prior| {
            if (prior != expected) return error.ConflictingSqlParameterTypes;
        } else self.contexts[slot] = expected;
        if (self.parameters[slot]) |provided| {
            // Only lossless/declared native widening is implicit. In
            // particular, an explicitly typed text parameter does not become
            // an integer merely because some future value might parse as one.
            if (provided != expected and !(provided == .integer and expected == .number)) return error.ConflictingSqlParameterTypes;
        } else self.parameters[slot] = expected;
    }

    fn value(self: *Context, node: ast.Value, column: catalog.Column, assignment: bool) !void {
        if (node == .parameter) {
            if (column.enum_view != null) if (self.backend.parameter_invocation) |invocation| {
                const expression: ast.Scalar = .{ .literal = node };
                _ = try invocation.infer(self.allocator, &expression, &.{}, self.parameters, @import("scalar.zig").columnType(column), .{ .assignment = assignment });
            };
            return self.parameter(node.parameter, column.type);
        }
        const typed = if (node == .string and column.type == .json) json: {
            const entry = try self.json_literals.getOrPut(self.allocator, node.string);
            if (!entry.found_existing) {
                entry.key_ptr.* = try self.allocator.dupe(u8, node.string);
                entry.value_ptr.* = try bindLiteral(self.allocator, node, column.type);
            }
            break :json entry.value_ptr.*;
        } else try bindColumnLiteral(self.allocator, node, column);
        // NOT NULL is a row constraint, not a literal/type-binding error.
        // In particular PREPARE must not execute or suppress volatile defaults.
        _ = typed;
    }

    fn predicate(self: *Context, maybe_node: ?*const ast.Predicate) anyerror!void {
        const node = maybe_node orelse return;
        switch (node.*) {
            .comparison => |comparison| {
                const column = try self.table.column(comparison.field);
                if (std.mem.eql(u8, column.name, "_id")) {
                    try self.value(comparison.value, column, false);
                    if (comparison.value == .string and !std.unicode.utf8ValidateSlice(comparison.value.string)) return error.SqlTypeMismatch;
                    return;
                }
                try self.value(comparison.value, column, false);
                self.predicate_terms += 1;
            },
            .is_null => |test_null| {
                const column = try self.table.column(test_null.field);
                if (std.mem.eql(u8, column.name, "_id")) return;
                self.predicate_terms += 1;
            },
            .conjunction => |both| {
                try self.predicate(both.left);
                try self.predicate(both.right);
            },
            .disjunction => |both| {
                try self.predicate(both.left);
                try self.predicate(both.right);
            },
            .negation => |inner| try self.predicate(inner),
            .scalar => {}, // Already typed by the shared scalar binder.
        }
        if (self.predicate_terms > 256) return error.SqlProgramLimitExceeded;
    }

    fn rowBound(self: *Context, maybe_node: ?ast.Value) !void {
        const node = maybe_node orelse return;
        try self.value(node, .{ .name = "limit", .path = "limit", .type = .integer }, false);
        switch (node) {
            .integer => {},
            .null => {},
            .parameter => {},
            else => return error.InvalidSqlLimit,
        }
    }

    fn select(self: *Context, statement: ast.Select) ![]const Column {
        try self.predicate(statement.predicate);
        try self.rowBound(statement.limit);
        try self.rowBound(statement.offset);
        self.order_keys = try bindOrder(self.allocator, self.table, statement);
        if (self.order_keys.len == 1 and !self.order_keys[0].descending and !statement.count_all) {
            const field = switch (self.order_keys[0].source) {
                .column => |column| column.name,
                .output => |index| if (statement.columns.len == 0) self.table.columns[index].name else statement.columns[index].field,
                .expression => "",
            };
            self.primary_order = std.mem.eql(u8, field, "_id");
        }
        if (statement.count_all) {
            const columns = try self.allocator.alloc(Column, 1);
            columns[0] = .{ .name = try self.allocator.dupe(u8, statement.count_alias orelse "count"), .type = .integer, .element_type = .int64 };
            return columns;
        }
        if (statement.columns.len == 0) {
            if (self.table.columns.len > 256) return error.SqlProgramLimitExceeded;
            const columns = try self.allocator.alloc(Column, self.table.columns.len);
            for (self.table.columns, columns) |column, *output| output.* = .{ .name = try self.allocator.dupe(u8, column.name), .type = internalKind(column.type), .element_type = column.element_type, .numeric_modifier = column.numeric_modifier, .enum_view = column.enum_view, .domain_view = @import("scalar.zig").domainViewOf(column), .temporal_kind = column.temporal_kind };
            return columns;
        }
        const columns = try self.allocator.alloc(Column, statement.columns.len);
        var native_fields: std.StringHashMapUnmanaged(void) = .empty;
        defer native_fields.deinit(self.allocator);
        for (statement.columns, columns, 0..) |projection, *output, index| {
            if (projection.expression != null) {
                const program = self.scalars.projections[index] orelse return error.InvalidSqlBackendResponse;
                output.* = .{ .name = try self.allocator.dupe(u8, projection.alias orelse "?column?"), .type = internalKind(program.output_type.kind), .element_type = program.output_type.element_type, .numeric_modifier = program.output_type.numeric_modifier, .enum_view = program.output_type.enum_view, .domain_view = @import("scalar.zig").domainViewOf(program.output_type), .temporal_kind = program.output_type.temporal_kind, .untyped_null = program.output_type.kind == null };
                continue;
            }
            const column = try self.table.column(projection.field);
            if (!std.mem.eql(u8, column.name, "_id")) {
                _ = try native_fields.getOrPut(self.allocator, column.path);
                if (native_fields.count() > 256 and !statement.internal_projection) return error.SqlProgramLimitExceeded;
            }
            output.* = .{ .name = try self.allocator.dupe(u8, projection.alias orelse column.name), .type = internalKind(column.type), .element_type = column.element_type, .numeric_modifier = column.numeric_modifier, .enum_view = column.enum_view, .domain_view = @import("scalar.zig").domainViewOf(column), .temporal_kind = column.temporal_kind };
        }
        return columns;
    }

    fn insert(self: *Context, statement: ast.Insert) !void {
        try self.table.validateDocumentWriteColumns(statement.columns);
        const columns = try self.allocator.alloc(catalog.Column, statement.columns.len);
        defer self.allocator.free(columns);
        const value_rows = if (statement.values_source_rows.len != 0) statement.values_source_rows else statement.rows;
        if (statement.defaults.len != 0) {
            if (statement.defaults.len != value_rows.len) return error.InvalidSqlParameters;
            for (statement.defaults) |mask| if (mask.len != columns.len) return error.InvalidSqlParameters;
        }
        var seen: std.StringHashMapUnmanaged(void) = .empty;
        defer seen.deinit(self.allocator);
        var identity_column: ?usize = null;
        for (statement.columns, columns, 0..) |name, *column, i| {
            if ((try seen.getOrPut(self.allocator, name)).found_existing) return error.DuplicateColumn;
            column.* = try self.table.column(name);
            if (self.table.isDocumentRoot(column.name)) {
                for (value_rows, 0..) |_, row_index| if (statement.isDefault(row_index, i)) return error.SqlNotNullViolation;
            }
            if (column.sequence_default) |binding| if (binding.generation == .always and statement.overriding == .none) {
                if (value_rows.len == 0) return error.SqlGeneratedColumnWrite;
                for (value_rows, 0..) |_, row_index| if (!statement.isDefault(row_index, i)) return error.SqlGeneratedColumnWrite;
            };
            if (column.generated) {
                if (value_rows.len == 0) return error.SqlGeneratedColumnWrite;
                for (value_rows, 0..) |_, row_index| if (!statement.isDefault(row_index, i)) return error.SqlGeneratedColumnWrite;
            }
            if (std.mem.eql(u8, name, "_id")) identity_column = i;
        }
        if (self.backend.vtable.generate_row_id == null) {
            const key_column = identity_column orelse return error.SqlRowIdentityRequired;
            for (value_rows, 0..) |_, row_index| if (statement.isDefault(row_index, key_column)) return error.SqlRowIdentityRequired;
        }
        for (statement.rows, 0..) |row, row_index| {
            try self.backend.vtable.checkpoint(self.backend.ptr);
            if (row.len != columns.len) return error.InvalidSqlParameters;
            for (columns, row, 0..) |column, node, cell_index| {
                if (statement.isDefault(row_index, cell_index)) continue;
                if (self.scalars.insert_rows.len != 0 and self.scalars.insert_rows[row_index][cell_index] != null) continue;
                try self.value(node, column, true);
            }
            const key_column = identity_column orelse continue;
            if (statement.isDefault(row_index, key_column)) continue;
            if (self.scalars.insert_rows.len != 0 and self.scalars.insert_rows[row_index][key_column] != null) continue;
            switch (row[key_column]) {
                .parameter => {},
                .string => |key| {
                    if (key.len == 0) return error.SqlRowIdentityRequired;
                    if (!std.unicode.utf8ValidateSlice(key)) return error.SqlTypeMismatch;
                },
                else => return error.SqlRowIdentityRequired,
            }
        }
    }

    fn update(self: *Context, statement: ast.Update) !void {
        if (self.table.storage_mode == .document) {
            const names = try self.allocator.alloc([]const u8, statement.assignments.len);
            defer self.allocator.free(names);
            for (statement.assignments, names) |assignment, *name| name.* = assignment.field;
            try self.table.validateDocumentWriteColumns(names);
        }
        try self.predicate(statement.predicate);
        var root_assignment = false;
        for (statement.assignments) |assignment| root_assignment = root_assignment or self.table.isDocumentRoot(assignment.field);
        if (root_assignment and statement.assignments.len != 1) return error.UnsupportedSqlShape;
        var seen: std.StringHashMapUnmanaged(void) = .empty;
        defer seen.deinit(self.allocator);
        for (statement.assignments, 0..) |assignment, index| {
            const column = try self.table.updateTarget(assignment.field);
            if (column.generated) return error.SqlGeneratedColumnWrite;
            if (column.sequence_default) |binding| if (binding.generation == .always and !assignment.use_default) return error.SqlGeneratedColumnWrite;
            if ((try seen.getOrPut(self.allocator, assignment.field)).found_existing) return error.DuplicateColumn;
            if (assignment.expression == null and (index >= self.scalars.assignments.len or self.scalars.assignments[index] == null)) try self.value(assignment.value, column, true);
        }
        // Execution's patch-by-replacement plan reads only untouched columns;
        // replacing a wide table must not require projecting overwritten data.
        var untouched: usize = 0;
        for (self.table.columns) |column| {
            if (!column.generated and !seen.contains(column.name)) untouched += 1;
        }
        if (untouched > 256) return error.SqlProgramLimitExceeded;
    }
};

/// Bind an SQL literal, whose string tokens are untyped input text rather than
/// already typed JSON parameter values. In particular '{}'/JSON means an object,
/// while an externally supplied JSON string parameter remains a JSON string.
/// Parsed data belongs to the caller's request arena.
pub fn bindColumnLiteral(a: std.mem.Allocator, node: ast.Value, column: catalog.Column) !Json {
    if (column.enum_view) |view| {
        if (node == .null) return .null;
        if (node != .string) return error.SqlTypeMismatch;
        return .{ .string = try a.dupe(u8, (try view.input(node.string)).text) };
    }
    return bindLiteral(a, node, column.type);
}

pub fn bindLiteral(allocator: std.mem.Allocator, node: ast.Value, kind: ast.ColumnType) !Json {
    if (node == .parameter) return error.InvalidSqlParameters;
    if (node == .string and kind == .uuid) return .{ .string = @import("../common/uuid.zig").canonicalAlloc(allocator, node.string) catch |err| switch (err) {
        error.InvalidUuid => return error.SqlTypeMismatch,
        else => return err,
    } };
    if (node == .string) if (@import("range/value.zig").kindFromType(kind)) |range_kind| {
        const ranges = @import("range/value.zig");
        var context: ranges.Context = .{ .alloc = allocator };
        const value = try ranges.parseLeaky(&context, range_kind, node.string);
        return .{ .string = try ranges.formatLeaky(&context, value) };
    };
    if (node == .string and kind == .json) {
        // Admit nesting before constructing the tree: otherwise a 1 MiB SQL
        // string of brackets could allocate a huge dynamic JSON value before
        // the later copy's depth guard gets a chance to reject it.
        var work: @import("json_order.zig").Budget = .{};
        return @import("json_order.zig").parseTextLeaky(allocator, node.string, &work);
    }
    return coerce(switch (node) {
        .null => .null,
        .boolean => |value_| .{ .bool = value_ },
        .integer => |value_| .{ .integer = value_ },
        .number => |value_| .{ .float = value_ },
        .numeric => |value_| .{ .number_string = value_ },
        .string => |value_| .{ .string = value_ },
        .parameter => unreachable,
    }, kind);
}

/// Output aliases have SQL precedence over source columns in ORDER BY.
fn bindOrder(alloc: std.mem.Allocator, table: catalog.Table, statement: ast.Select) ![]const OrderKey {
    const keys = try alloc.alloc(OrderKey, statement.order_by.len);
    for (statement.order_by, keys, 0..) |order, *key, order_index| {
        if (order.position) |position| {
            const count: usize = if (statement.count_all) 1 else if (statement.columns.len == 0) table.columns.len else statement.columns.len;
            if (position == 0 or position > count) return error.UndefinedColumn;
            key.* = .{ .source = .{ .output = position - 1 }, .descending = order.descending, .nulls_first = order.nulls_first };
            continue;
        }
        if (order.expression != null) {
            if (statement.count_all) return error.UnsupportedSqlExecution;
            key.* = .{ .source = .{ .expression = order_index }, .descending = order.descending, .nulls_first = order.nulls_first };
            continue;
        }
        if (statement.count_all) {
            if (!std.mem.eql(u8, order.field, statement.count_alias orelse "count")) return error.UnsupportedSqlExecution;
            key.* = .{ .source = .{ .output = 0 }, .descending = order.descending, .nulls_first = order.nulls_first };
            continue;
        }
        var selected: ?usize = null;
        for (statement.columns, 0..) |projection, index| {
            if (!std.mem.eql(u8, projection.alias orelse projection.field, order.field)) continue;
            if (selected) |prior| {
                const previous = statement.columns[prior];
                if (previous.expression != null or projection.expression != null or !std.mem.eql(u8, previous.field, projection.field)) return error.AmbiguousSqlColumn;
            }
            selected = index;
        }
        key.* = .{ .source = if (selected) |index| .{ .output = index } else .{ .column = try table.column(order.field) }, .descending = order.descending, .nulls_first = order.nulls_first };
    }
    return keys;
}

/// Shared literal/parameter coercion. Exact integer columns never pass through
/// f64. Native number columns intentionally have IEEE-754 semantics.
/// Typed internal boundaries must never coerce an array's JSON placeholder.
/// Array element descriptors are part of the type, not inferred from values.
/// Preserve the source builtin through PostgreSQL assignment casts. In
/// particular real->numeric must not acquire double precision's formatting.
pub fn assignDatum(alloc: std.mem.Allocator, raw: @import("scalar.zig").Datum, source_identity: ?@import("array/value.zig").ElementType, kind: ast.ColumnType, element_type: ?@import("array/value.zig").ElementType, limits: @import("scalar.zig").EvalLimits) !@import("scalar.zig").Datum {
    const assigned = if (kind == .string) try @import("scalar.zig").assignText(alloc, raw, source_identity, limits) else if (kind == .array) try @import("scalar.zig").assignArray(alloc, raw, element_type orelse return error.SqlAssignmentTypeMismatch, limits) else if (kind == .integer or kind == .number) try @import("scalar.zig").assignNumeric(alloc, raw, source_identity, element_type orelse (if (kind == .integer) .int64 else .float64), limits) else raw;
    return coerceDatum(alloc, assigned, kind, element_type);
}

/// Convert physical table values while the source page is pinned. Other
/// SQL inputs (including bound parameters) have distinct wire semantics.
pub fn coerceStorageDatumTyped(alloc: std.mem.Allocator, raw: @import("scalar.zig").Datum, descriptor: @import("scalar.zig").Type) !@import("scalar.zig").Datum {
    if (descriptor.kind == .bytea) return @import("document_row.zig").storageBytes(alloc, raw);
    return coerceDatumTyped(alloc, raw, descriptor);
}

/// Logical row/derived relation boundary retains the complete SQL domain.
/// Physical assignment keeps the older coarse wrapper and cannot acquire an
/// interval domain merely because its JSON representation is a string.
pub fn coerceDatumTyped(alloc: std.mem.Allocator, raw: @import("scalar.zig").Datum, descriptor: @import("scalar.zig").Type) !@import("scalar.zig").Datum {
    if (raw.read_failure != null) {
        try raw.validateCarrier();
        return raw;
    }
    if (raw.isVoid() and descriptor.kind != .void) return error.SqlTypeMismatch;
    if (descriptor.kind == .void) {
        if (descriptor.element_type != null or descriptor.temporal_kind != null or descriptor.numeric_modifier != null or descriptor.enum_view != null or descriptor.enum_reference != null or descriptor.domainView() != null or descriptor.domainReference() != null) return error.SqlTypeMismatch;
        return coerceVoid(raw);
    }

    if (descriptor.enum_view) |view| {
        if (descriptor.kind != .enumeration or descriptor.element_type != null or descriptor.temporal_kind != null) return error.SqlTypeMismatch;
        try raw.validateTemporal();
        if (raw.sql_null) return raw;
        if (raw.enumeration()) |atom| {
            _ = try view.output(atom);
            return raw;
        }
        if (raw.value != .string or raw.extension != null or raw.array != null or raw.numeric != null) return error.SqlTypeMismatch;
        return .typedEnum(try view.input(raw.value.string));
    }
    if (descriptor.temporal_kind orelse (if (descriptor.kind == .datetime) @as(?@import("temporal/value.zig").Kind, .timestamp_tz) else null)) |kind| {
        if (descriptor.kind != .datetime or descriptor.element_type != null) return error.SqlTypeMismatch;
        try raw.validateTemporal();
        if (raw.sql_null) return raw;
        if (raw.temporal()) |value| {
            if (value.kind() != kind) return error.SqlTypeMismatch;
            return raw;
        }
        // Native datetime pages store signed epoch nanoseconds. Keep their
        // canonical RFC3339 representation through sorting and projection;
        // PostgreSQL temporal descriptors have explicit microsecond precision.
        if (descriptor.temporal_kind == null and raw.extension == null and raw.array == null and raw.numeric == null) {
            switch (raw.value) {
                .integer, .number_string => return coerceDatum(alloc, raw, .datetime, null),
                .string => |text| if (@import("../datetime.zig").parseRfc3339ToSignedNs(text) != null)
                    return coerceDatum(alloc, raw, .datetime, null),
                else => {},
            }
        }
        if (raw.value != .string or raw.array != null or raw.numeric != null or raw.patterns() != null) return error.SqlTypeMismatch;
        const value = if (descriptor.temporal_kind != null) try @import("temporal/text.zig").parseCanonical(kind, raw.value.string) else try @import("temporal/text.zig").parseInput(kind, raw.value.string);
        const owned = try alloc.create(@import("temporal/value.zig").Value);
        owned.* = value;
        return .typedTemporal(owned);
    }
    return coerceDatum(alloc, raw, descriptor.kind orelse return error.UnknownSqlParameterType, descriptor.element_type);
}

fn coerceVoid(raw: @import("scalar.zig").Datum) !@import("scalar.zig").Datum {
    try raw.validateTemporal();
    if (raw.sql_null) {
        if (raw.value != .null or raw.numeric != null or raw.array != null or raw.extension_kind != .none) return error.SqlTypeMismatch;
        return raw;
    }
    if (raw.isVoid()) return raw;
    if (raw.numeric != null or raw.array != null or raw.extension_kind != .none or raw.value != .string) return error.SqlTypeMismatch;
    return @import("scalar.zig").Datum.voidValue();
}

pub fn coerceDatum(alloc: std.mem.Allocator, raw: @import("scalar.zig").Datum, kind: ast.ColumnType, element_type: ?@import("array/value.zig").ElementType) !@import("scalar.zig").Datum {
    if (raw.read_failure != null) {
        try raw.validateCarrier();
        return raw;
    }
    if (kind == .void) {
        if (element_type != null) return error.SqlTypeMismatch;
        return coerceVoid(raw);
    }
    if (raw.isVoid()) return error.SqlTypeMismatch;
    if (kind == .bytea) {
        try raw.validateTemporal();
        if (element_type != null) return error.SqlTypeMismatch;
        if (raw.sql_null or raw.bytes() != null) return raw;
        return error.SqlTypeMismatch;
    }
    if (raw.bytes() != null) return error.SqlTypeMismatch;
    const ranges = @import("range/value.zig");
    if (ranges.kindFromType(kind)) |range_kind| {
        try raw.validateTemporal();
        if (element_type != null) return error.SqlTypeMismatch;
        if (raw.sql_null) return raw;
        if (raw.range()) |value| {
            if (value.kind != range_kind) return error.SqlTypeMismatch;
            return raw;
        }
        if (raw.value != .string or raw.array != null or raw.numeric != null or raw.extension != null) return error.SqlTypeMismatch;
        var context: ranges.Context = .{ .alloc = alloc };
        const owned = try alloc.create(ranges.Value);
        owned.* = try ranges.parseLeaky(&context, range_kind, raw.value.string);
        return .typedRange(owned);
    }
    if (raw.range() != null or raw.enumeration() != null) return error.SqlTypeMismatch;
    if (raw.temporal() != null) {
        try raw.validateTemporal();
        if (kind == .datetime and element_type == null and raw.temporal().?.kind() == .timestamp_tz) return raw;
        // Other temporal types still require exact schema/type activation.
        return error.UnsupportedSqlShape;
    }
    if (raw.sql_null and raw.value != .null) return error.SqlTypeMismatch;
    if (raw.numeric) |value| {
        if (kind != .number or element_type != .numeric or raw.sql_null or raw.value != .null or raw.array != null or raw.patterns() != null) return error.SqlTypeMismatch;
        var context: @import("numeric/value.zig").Context = .{ .alloc = alloc };
        try @import("numeric/value.zig").validateCanonical(&context, value.*);
        return raw;
    }
    if (kind == .number and element_type == .numeric and !raw.sql_null) {
        var work: @import("array/value.zig").Budget = .{};
        var buffer: [20]u8 = undefined;
        const text = switch (raw.value) {
            .string, .number_string => |text| text,
            .integer => |integer| try std.fmt.bufPrint(&buffer, "{d}", .{integer}),
            else => return error.SqlTypeMismatch,
        };
        return @import("scalar.zig").numericTextLeaky(alloc, text, &work);
    }
    if (raw.array) |array| {
        if (kind != .array or element_type == null or element_type.? != array.element_type or raw.sql_null or raw.value != .null or raw.patterns() != null) return error.SqlTypeMismatch;
        return raw;
    }
    if (kind == .array and (!raw.sql_null or element_type == null)) return error.SqlTypeMismatch;
    var result = raw;
    if (!raw.sql_null and kind == .number and element_type != null and @import("builtin_cast.zig").floating(element_type.?)) {
        // Typed SQL row boundaries retain IEEE special values and the declared
        // width; native untyped number coercion still uses its own admission.
        result.value = .{ .float = if (element_type == .float32)
            try @import("builtin_cast.zig").floatValue(f32, raw.value)
        else
            try @import("builtin_cast.zig").floatValue(f64, raw.value) };
        return result;
    }
    result.value = try coerceAlloc(alloc, raw.value, kind);
    if (!result.sql_null) if (element_type) |element| {
        const casts = @import("builtin_cast.zig");
        if (kind == .integer and casts.integral(element)) result.value = .{ .integer = try casts.checkedInteger(result.value.integer, element) };
        if (kind == .number and element == .float32) result.value = .{ .float = try casts.floatValue(f32, result.value) };
    };
    return result;
}

/// Native storage uses unsigned epoch nanos; external lake timestamps can be
/// signed. Convert both exactly at the SQL boundary so projection, ordering and
/// scalar evaluation share the same canonical datetime representation.
pub fn coerceAlloc(alloc: std.mem.Allocator, raw: Json, kind: ast.ColumnType) !Json {
    if (kind == .datetime and raw != .null) {
        const datetime = @import("../datetime.zig");
        const ns: i128 = switch (raw) {
            .integer => |value| value,
            .number_string => |text| std.fmt.parseInt(i128, text, 10) catch return error.InvalidSqlDateTime,
            .string => |text| datetime.parseDateTimeToSignedNs(text) orelse return error.InvalidSqlDateTime,
            else => return error.SqlTypeMismatch,
        };
        return .{ .string = datetime.formatDateTimeSignedNsAlloc(alloc, ns) catch |err| switch (err) {
            error.InvalidDateTime => return error.InvalidSqlDateTime,
            else => return err,
        } };
    }
    return coerce(raw, kind);
}

pub fn coerce(raw: Json, kind: ast.ColumnType) !Json {
    if (raw == .null) return .null;
    return switch (kind) {
        .void => if (raw == .string) .{ .string = "" } else error.SqlTypeMismatch,
        .numrange, .daterange, .tsrange, .tstzrange => error.SqlTypeMismatch,
        .array, .enumeration, .bytea => error.SqlTypeMismatch,
        .integer => switch (raw) {
            .integer => raw,
            .number_string, .string => |text| .{ .integer = std.fmt.parseInt(i64, text, 10) catch return error.SqlTypeMismatch },
            else => error.SqlTypeMismatch,
        },
        .number => switch (raw) {
            .integer => |value| .{ .float = @floatFromInt(value) },
            .float => |value| if (std.math.isFinite(value)) raw else error.SqlTypeMismatch,
            .number_string, .string => |text| blk: {
                const value = std.fmt.parseFloat(f64, text) catch return error.SqlTypeMismatch;
                if (!std.math.isFinite(value)) return error.SqlTypeMismatch;
                break :blk .{ .float = value };
            },
            else => error.SqlTypeMismatch,
        },
        .boolean => if (raw == .bool) raw else error.SqlTypeMismatch,
        .string, .datetime => if (raw == .string) raw else error.SqlTypeMismatch,
        .uuid => blk: {
            if (raw != .string) return error.SqlTypeMismatch;
            _ = @import("../common/uuid.zig").parse(raw.string) catch return error.SqlTypeMismatch;
            break :blk raw;
        },
        .json => raw,
    };
}

const FakeBackend = struct {
    resolutions: usize = 0,
    retained_allocator: ?std.mem.Allocator = null,
    action: ?catalog.Action = null,
    forbidden: bool = false,
    cancelled: bool = false,

    fn backend(self: *FakeBackend) catalog.Backend {
        return .{ .ptr = self, .vtable = &.{ .resolve = resolve, .scan = scan, .mutate = mutate, .checkpoint = checkpoint } };
    }
    fn resolve(ptr: *anyopaque, allocator: std.mem.Allocator, name: ast.Name, action: catalog.Action) !catalog.Table {
        const self: *FakeBackend = @ptrCast(@alignCast(ptr));
        self.resolutions += 1;
        self.retained_allocator = allocator;
        self.action = action;
        if (self.forbidden) return error.Forbidden;
        try std.testing.expectEqualStrings("things", name.table);
        return .{ .id = 7, .physical_name = try allocator.dupe(u8, "table:immutable"), .schema_version = 9, .columns = &.{
            .{ .name = "name", .path = "name", .type = .string },
            .{ .name = "age", .path = "age", .type = .integer, .nullable = false },
            .{ .name = "enabled", .path = "enabled", .type = .boolean },
            .{ .name = "score", .path = "score", .type = .number },
            .{ .name = "payload", .path = "payload", .type = .json },
            .{ .name = "derived", .path = "derived", .type = .integer, .generated = true },
        } };
    }
    fn scan(_: *anyopaque, _: std.mem.Allocator, _: catalog.Table, _: catalog.Scan) !catalog.Page {
        return error.DescriptionMustNotReadRows;
    }
    fn mutate(_: *anyopaque, _: std.mem.Allocator, _: std.mem.Allocator, _: catalog.Table, _: []const catalog.Mutation) !catalog.MutationOutcome {
        return error.DescriptionMustNotMutate;
    }
    fn checkpoint(ptr: *anyopaque) !void {
        const self: *FakeBackend = @ptrCast(@alignCast(ptr));
        if (self.cancelled) return error.Cancelled;
    }
};

test "SQL describe owns ordered aliases and complete sparse parameter metadata without execution" {
    var fake: FakeBackend = .{};
    var compiled = try compiler.compile(std.testing.allocator, "SELECT _id AS key,age AS years,name,age FROM things WHERE age >= $2 AND name = $3 LIMIT $4 OFFSET $5", .{});
    var result = try describe(std.testing.allocator, fake.backend(), &compiled, &.{});
    compiled.deinit();
    defer result.deinit();
    try std.testing.expectEqual(@as(usize, 1), fake.resolutions);
    try std.testing.expectEqual(catalog.Action.read, fake.action.?);
    try std.testing.expectEqual(@as(usize, 4), result.binding.columns.len);
    try std.testing.expectEqualStrings("key", result.binding.columns[0].name);
    try std.testing.expectEqualStrings("years", result.binding.columns[1].name);
    try std.testing.expectEqual(ast.ColumnType.integer, result.binding.columns[1].type);
    try std.testing.expectEqualSlices(?ast.ColumnType, &.{ null, .integer, .string, .integer, .integer }, result.binding.parameter_types);
    try std.testing.expectEqual(@as(u64, 7), result.binding.table.?.id);
    try std.testing.expectEqual(@as(u32, 9), result.binding.table.?.schema_version);
    try std.testing.expectEqualStrings("table:immutable", result.binding.table.?.physical_name);
}

test "SQL conflict scope rejects ambiguous references before physical admission and preserves qualified targets" {
    const a = std.testing.allocator;
    var fake: FakeBackend = .{};
    for ([_][]const u8{
        "INSERT INTO things (_id,age) VALUES ('new',2) ON CONFLICT (_id) DO UPDATE SET age=age+excluded.age",
        "INSERT INTO things (_id,age) VALUES ('new',2) ON CONFLICT (_id) DO UPDATE SET age=CASE WHEN age>0 THEN excluded.age ELSE 1 END",
        "INSERT INTO things (_id,age) VALUES ('new',2) ON CONFLICT (_id) DO UPDATE SET age=excluded.age WHERE age>0",
        "INSERT INTO things AS t (_id,age) VALUES ('new',2) ON CONFLICT (_id) DO UPDATE SET age=coalesce(age,excluded.age)",
        "INSERT INTO things (_id,age) VALUES ('new',2) ON CONFLICT (_id) DO UPDATE SET (name,age)=ROW(DEFAULT,age+excluded.age)",
    }) |sql| {
        var compiled = try compiler.compile(a, sql, .{});
        defer compiled.deinit();
        try std.testing.expectError(error.AmbiguousSqlColumn, describe(a, fake.backend(), &compiled, &.{}));
    }
    for ([_][]const u8{
        "INSERT INTO things (_id,age) VALUES ('new',2) ON CONFLICT (_id) DO UPDATE SET age=things.age+excluded.age RETURNING age",
        "INSERT INTO things AS t (_id,age) VALUES ('new',2) ON CONFLICT (_id) DO UPDATE SET age=t.age+excluded.age WHERE t.age>0 RETURNING age",
        "INSERT INTO public.things (_id,age) VALUES ('new',2) ON CONFLICT (_id) DO UPDATE SET age=public.things.age+excluded.age RETURNING age",
        "INSERT INTO things (_id,age) VALUES ('new',2) ON CONFLICT (_id) DO UPDATE SET age=excluded.age RETURNING age",
        "INSERT INTO things (_id,age) VALUES ('new',2) ON CONFLICT (_id) DO UPDATE SET age=DEFAULT RETURNING age",
        "INSERT INTO things (_id,age) VALUES ('new',2) ON CONFLICT (_id) DO NOTHING RETURNING age",
        "INSERT INTO things AS t (_id,age) VALUES ('new',2) ON CONFLICT (_id) DO UPDATE SET (name,age)=ROW(DEFAULT,t.age+excluded.age) RETURNING age",
    }) |sql| {
        var compiled = try compiler.compile(a, sql, .{});
        defer compiled.deinit();
        var result = try describe(a, fake.backend(), &compiled, &.{});
        defer result.deinit();
    }
}

test "SQL NUMERIC result modifiers survive derived CTE VALUES and set binding" {
    const a = std.testing.allocator;
    const Entry = struct { sql: []const u8, oid: u32, modifier: i32 };
    const fixture = try std.json.parseFromSlice(struct { queries: []const Entry }, a, @embedFile("fixtures/sql_numeric_typmod_reference.json"), .{ .ignore_unknown_fields = true });
    defer fixture.deinit();
    for (fixture.value.queries) |case| {
        errdefer std.debug.print("NUMERIC descriptor: {s}\n", .{case.sql});
        var fake: FakeBackend = .{};
        var compiled = try compiler.compile(a, case.sql, .{});
        defer compiled.deinit();
        var result = try describe(a, fake.backend(), &compiled, &.{});
        defer result.deinit();
        try std.testing.expectEqual(@as(usize, 1), result.binding.columns.len);
        const column = result.binding.columns[0];
        try std.testing.expectEqual(case.oid, column.element_type.?.oid());
        try std.testing.expectEqual(@as(i32, case.modifier), if (column.numeric_modifier) |modifier| try modifier.postgres() else @as(i32, -1));
        const json = try std.json.Stringify.valueAlloc(a, column, .{});
        defer a.free(json);
        const public = try std.json.parseFromSlice(Json, a, json, .{});
        defer public.deinit();
        if (column.numeric_modifier) |modifier| {
            const encoded = public.value.object.get("numeric_modifier").?.object;
            try std.testing.expectEqual(@as(i64, modifier.precision), encoded.get("precision").?.integer);
            try std.testing.expectEqual(@as(i64, modifier.scale), encoded.get("scale").?.integer);
        } else try std.testing.expect(public.value.object.get("numeric_modifier") == null);
    }
}

test "SQL describe INSERT and UPDATE authorize and infer without writes or reads" {
    const cases = [_]struct { sql: []const u8, action: catalog.Action, types: []const ?ast.ColumnType }{
        .{ .sql = "INSERT INTO things (_id,age,name) VALUES ($1,$2,$3)", .action = .write, .types = &.{ .string, .integer, .string } },
        .{ .sql = "UPDATE things SET age=$2 WHERE name=$1", .action = .read_write, .types = &.{ .string, .integer } },
        .{ .sql = "DELETE FROM things WHERE _id=$1", .action = .read_write, .types = &.{.string} },
    };
    for (cases) |case| {
        var fake: FakeBackend = .{};
        var compiled = try compiler.compile(std.testing.allocator, case.sql, .{});
        defer compiled.deinit();
        var result = try describe(std.testing.allocator, fake.backend(), &compiled, &.{});
        defer result.deinit();
        try std.testing.expectEqual(case.action, fake.action.?);
        try std.testing.expectEqual(@as(usize, 0), result.binding.columns.len);
        try std.testing.expectEqualSlices(?ast.ColumnType, case.types, result.binding.parameter_types);
    }
}

test "SQL describe rejects conflicting parameter contexts and incompatible explicit types" {
    var fake: FakeBackend = .{};
    var conflicting = try compiler.compile(std.testing.allocator, "SELECT * FROM things WHERE age=$1 AND name=$1", .{});
    defer conflicting.deinit();
    try std.testing.expectError(error.ConflictingSqlParameterTypes, describe(std.testing.allocator, fake.backend(), &conflicting, &.{}));
    var constrained = try compiler.compile(std.testing.allocator, "SELECT age FROM things WHERE age=$1", .{});
    defer constrained.deinit();
    try std.testing.expectError(error.ConflictingSqlParameterTypes, describe(std.testing.allocator, fake.backend(), &constrained, &.{.string}));
    try std.testing.expectError(error.InvalidSqlParameters, describe(std.testing.allocator, fake.backend(), &constrained, &.{ .integer, .integer }));
    var widened = try compiler.compile(std.testing.allocator, "SELECT score FROM things WHERE score=$2", .{});
    defer widened.deinit();
    var result = try describe(std.testing.allocator, fake.backend(), &widened, &.{ .boolean, .integer });
    defer result.deinit();
    try std.testing.expectEqualSlices(?ast.ColumnType, &.{ .boolean, .integer }, result.binding.parameter_types);
}

test "SQL whole shape infers nested derived CTE set and assignment parameters before emission" {
    const cases = [_][]const u8{
        "SELECT d.x FROM (SELECT $1::bigint AS x) d UNION SELECT 1",
        "SELECT d.x FROM (SELECT e.x FROM (SELECT $1::bigint AS x) e) d UNION SELECT 1",
        "WITH a AS (SELECT $1::bigint AS x), b AS (SELECT x FROM a) SELECT x FROM b UNION SELECT 1",
        "WITH a(x) AS (SELECT $1::bigint) SELECT l.x FROM a l JOIN a r ON l.x=r.x UNION SELECT 1",
        "SELECT d.x FROM (SELECT $1::bigint AS x) d WHERE d.x=1",
        "SELECT d.x FROM (SELECT $1::bigint AS x) d ORDER BY d.x+1",
        "SELECT d.x FROM (SELECT $1::bigint AS x) d LIMIT $1",
        "SELECT d.x FROM (SELECT $1::bigint AS x) d JOIN things t ON d.x=t.age",
        "SELECT d.x FROM (SELECT $1::bigint AS x UNION SELECT $2) d UNION SELECT 1",
        "INSERT INTO things (_id,age) SELECT 'a',d.x FROM (SELECT $1::bigint AS x) d",
        "INSERT INTO things (_id,age) WITH a AS (SELECT $1::bigint AS x), b AS (SELECT x FROM a) SELECT 'a',x FROM b",
    };
    for (cases) |sql| {
        errdefer std.debug.print("shape inference query: {s}\n", .{sql});
        var fake: FakeBackend = .{};
        var compiled = try compiler.compile(std.testing.allocator, sql, .{});
        defer compiled.deinit();
        var result = try describe(std.testing.allocator, fake.backend(), &compiled, &.{});
        defer result.deinit();
        for (result.binding.parameter_types) |kind| try std.testing.expectEqual(ast.ColumnType.integer, kind.?);
        // Describe must not consume rows and each physical read identity is
        // resolved once across the symbolic and executable binding passes.
        if (std.mem.indexOf(u8, sql, "JOIN things") != null) try std.testing.expectEqual(@as(usize, 1), fake.resolutions);
    }
}

test "SQL set description cannot infer through resolved text boundaries" {
    for ([_][]const u8{
        "SELECT d.x FROM (SELECT $1 AS x) d UNION SELECT 1",
        "WITH a AS (SELECT $1 AS x) SELECT d.x FROM (SELECT x FROM a) d UNION SELECT 1",
        "SELECT NULL AS x UNION SELECT NULL UNION SELECT $1 UNION SELECT 1",
        "SELECT $1 AS x UNION SELECT NULL UNION SELECT 1",
        "SELECT COALESCE($1,NULL) AS x UNION SELECT 1",
        "WITH n AS (SELECT NULL AS x) SELECT COALESCE(n.x,$1) AS x FROM n UNION SELECT 1",
    }) |sql| {
        var fake: FakeBackend = .{};
        var compiled = try compiler.compile(std.testing.allocator, sql, .{});
        defer compiled.deinit();
        try std.testing.expectError(error.SqlSetTypeMismatch, describe(std.testing.allocator, fake.backend(), &compiled, &.{}));
    }
    for ([_][]const u8{ "SELECT $1 AS x UNION SELECT 1 UNION SELECT 1.5", "SELECT 1.5 AS x UNION SELECT 1 UNION SELECT $1" }, 0..) |sql, index| {
        var fake: FakeBackend = .{};
        var compiled = try compiler.compile(std.testing.allocator, sql, .{});
        defer compiled.deinit();
        var result = try describe(std.testing.allocator, fake.backend(), &compiled, &.{});
        defer result.deinit();
        try std.testing.expectEqual(if (index == 0) ast.ColumnType.integer else ast.ColumnType.number, result.binding.parameter_types[0].?);
    }
}

test "SQL shape binding releases partial allocations" {
    const Check = struct {
        fn run(alloc: std.mem.Allocator, compiled: *const compiler.Compiled) !void {
            var fake: FakeBackend = .{};
            var result = try describe(alloc, fake.backend(), compiled, &.{});
            defer result.deinit();
        }
    };
    var compiled = try compiler.compile(std.testing.allocator, "WITH a AS (SELECT $1::bigint AS x) SELECT d.x FROM (SELECT x FROM a) d UNION SELECT 1", .{});
    defer compiled.deinit();
    // Force deterministic growth rather than depending on whether the backing
    // allocator happens to resize an arena chunk at a particular address.
    try @import("antfly_platform").allocator.checkAllAllocationFailures(std.testing.allocator, Check.run, .{&compiled});
}

test "SQL RETURNING Describe uses authorized target and output parameter context" {
    const cases = [_][]const u8{
        "INSERT INTO things (_id,age) VALUES ('a',1) RETURNING age+1 AS next_age,$1+age AS adjusted",
        "UPDATE things SET age=age+1 RETURNING age,$1+age AS adjusted",
        "DELETE FROM things WHERE age=1 RETURNING age,$1+age AS adjusted",
        "DELETE FROM things WHERE age=1 RETURNING things.age,$1+things.age AS adjusted",
    };
    for (cases) |sql| {
        var fake: FakeBackend = .{};
        var compiled = try compiler.compile(std.testing.allocator, sql, .{});
        defer compiled.deinit();
        var result = try describe(std.testing.allocator, fake.backend(), &compiled, &.{});
        defer result.deinit();
        try std.testing.expectEqual(@as(usize, 1), fake.resolutions);
        try std.testing.expectEqual(catalog.Action.read_write, result.binding.action);
        try std.testing.expect(result.binding.returning != null);
        try std.testing.expectEqual(@as(usize, 2), result.binding.columns.len);
        try std.testing.expectEqualStrings("adjusted", result.binding.columns[1].name);
        try std.testing.expectEqualSlices(?ast.ColumnType, &.{.integer}, result.binding.parameter_types);
    }
    var fake: FakeBackend = .{};
    var invalid = try compiler.compile(std.testing.allocator, "DELETE FROM things RETURNING count(*)", .{});
    defer invalid.deinit();
    try std.testing.expectError(error.UnsupportedSqlShape, describe(std.testing.allocator, fake.backend(), &invalid, &.{}));
}

test "SQL describe binds NULL without guessing values and rejects missing columns" {
    var fake: FakeBackend = .{};
    var compiled = try compiler.compile(std.testing.allocator, "SELECT name FROM things WHERE name=NULL AND enabled IS NOT NULL AND age=$1", .{});
    defer compiled.deinit();
    var result = try describe(std.testing.allocator, fake.backend(), &compiled, &.{});
    defer result.deinit();
    try std.testing.expectEqualSlices(?ast.ColumnType, &.{.integer}, result.binding.parameter_types);
    var invalid = try compiler.compile(std.testing.allocator, "SELECT missing FROM things", .{});
    defer invalid.deinit();
    try std.testing.expectError(error.UndefinedColumn, describe(std.testing.allocator, fake.backend(), &invalid, &.{}));
    var null_write = try compiler.compile(std.testing.allocator, "UPDATE things SET age=NULL", .{});
    defer null_write.deinit();
    var null_bound = try describe(std.testing.allocator, fake.backend(), &null_write, &.{});
    defer null_bound.deinit();
}

test "SQL describe ORDER BY shares execution alias rules and unsupported gates" {
    const cases = [_]struct { sql: []const u8, failure: ?anyerror }{
        .{ .sql = "SELECT _id AS key FROM things ORDER BY key", .failure = null },
        .{ .sql = "SELECT count(*) AS total FROM things ORDER BY total DESC", .failure = null },
        .{ .sql = "SELECT age AS _id FROM things ORDER BY _id", .failure = null },
        .{ .sql = "SELECT _id AS key,age AS key FROM things ORDER BY key", .failure = error.AmbiguousSqlColumn },
        .{ .sql = "SELECT count(*) FROM things ORDER BY _id", .failure = error.SqlGroupingError },
        .{ .sql = "DELETE FROM things WHERE age=1 OR age=2", .failure = null },
        .{ .sql = "UPDATE things SET _id='x'", .failure = error.SqlSystemColumnWrite },
        .{ .sql = "INSERT INTO things (age) VALUES(1)", .failure = error.SqlRowIdentityRequired },
        .{ .sql = "SELECT * FROM things WHERE _id > 'a'", .failure = null },
    };
    for (cases) |case| {
        var fake: FakeBackend = .{};
        var compiled = try compiler.compile(std.testing.allocator, case.sql, .{});
        defer compiled.deinit();
        if (case.failure) |failure| {
            try std.testing.expectError(failure, describe(std.testing.allocator, fake.backend(), &compiled, &.{}));
        } else {
            var result = try describe(std.testing.allocator, fake.backend(), &compiled, &.{});
            result.deinit();
        }
    }
}

test "SQL describe propagates authorization and cancellation before any row work" {
    var compiled = try compiler.compile(std.testing.allocator, "DELETE FROM things", .{});
    defer compiled.deinit();
    var fake: FakeBackend = .{ .forbidden = true };
    try std.testing.expectError(error.Forbidden, describe(std.testing.allocator, fake.backend(), &compiled, &.{}));
    fake.cancelled = true;
    const resolved = fake.resolutions;
    try std.testing.expectError(error.Cancelled, describe(std.testing.allocator, fake.backend(), &compiled, &.{}));
    try std.testing.expectEqual(resolved, fake.resolutions);
}

test "SQL describe releases every partial allocation on failure" {
    const Check = struct {
        fn run(alloc: std.mem.Allocator, compiled: *const compiler.Compiled) !void {
            var fake: FakeBackend = .{};
            var result = try describe(alloc, fake.backend(), compiled, &.{});
            defer result.deinit();
        }
    };
    var compiled = try compiler.compile(std.testing.allocator, "INSERT INTO things (_id,age,name,payload) VALUES ($1,$2,$3,'{\"n\":1}'),('next',42,'Ada','{\"n\":1}')", .{});
    defer compiled.deinit();
    try @import("antfly_platform").allocator.checkAllAllocationFailures(std.testing.allocator, Check.run, .{&compiled});
}

test "SQL describe bounds native projection but preserves repeated SQL outputs and wide replacements" {
    const Wide = struct {
        fn resolve(_: *anyopaque, allocator: std.mem.Allocator, _: ast.Name, _: catalog.Action) !catalog.Table {
            const columns = try allocator.alloc(catalog.Column, 257);
            for (columns, 0..) |*column, i| {
                const name = try std.fmt.allocPrint(allocator, "c{d}", .{i});
                column.* = .{ .name = name, .path = name, .type = .integer };
            }
            return .{ .id = 8, .physical_name = "wide", .schema_version = 3, .columns = columns };
        }
        fn checkpoint(_: *anyopaque) !void {}
    };
    var dummy: u8 = 0;
    const backend: catalog.Backend = .{ .ptr = &dummy, .vtable = &.{ .resolve = Wide.resolve, .scan = FakeBackend.scan, .mutate = FakeBackend.mutate, .checkpoint = Wide.checkpoint } };
    var star = try compiler.compile(std.testing.allocator, "SELECT * FROM wide", .{});
    defer star.deinit();
    try std.testing.expectError(error.SqlProgramLimitExceeded, describe(std.testing.allocator, backend, &star, &.{}));
    var source = std.ArrayList(u8).empty;
    defer source.deinit(std.testing.allocator);
    try source.appendSlice(std.testing.allocator, "SELECT c0");
    for (0..299) |_| try source.appendSlice(std.testing.allocator, ",c0");
    try source.appendSlice(std.testing.allocator, " FROM wide");
    var repeated = try compiler.compile(std.testing.allocator, source.items, .{});
    defer repeated.deinit();
    var described = try describe(std.testing.allocator, backend, &repeated, &.{});
    defer described.deinit();
    try std.testing.expectEqual(@as(usize, 300), described.binding.columns.len);
    var replacement = try compiler.compile(std.testing.allocator, "UPDATE wide SET c0=$1", .{});
    defer replacement.deinit();
    var update = try describe(std.testing.allocator, backend, &replacement, &.{});
    defer update.deinit();
    try std.testing.expectEqualSlices(?ast.ColumnType, &.{.integer}, update.binding.parameter_types);
}

test "SQL describe validates identity predicates without inventing execution values" {
    var fake: FakeBackend = .{};
    for ([_][]const u8{
        "SELECT _id FROM things WHERE _id IS NULL",
        "SELECT _id FROM things WHERE _id IS NOT NULL",
        "SELECT _id FROM things WHERE _id=NULL",
        "SELECT _id FROM things WHERE _id=''",
        "SELECT _id FROM things WHERE _id=$1",
    }) |source| {
        var compiled = try compiler.compile(std.testing.allocator, source, .{});
        defer compiled.deinit();
        var result = try describe(std.testing.allocator, fake.backend(), &compiled, &.{});
        defer result.deinit();
        try std.testing.expectEqual(ast.ColumnType.string, result.binding.columns[0].type);
    }
    var duplicate = try compiler.compile(std.testing.allocator, "INSERT INTO things (_id,age) VALUES ('x',1),('x',2)", .{});
    defer duplicate.deinit();
    // Duplicate values are a runtime constraint failure. Describe must not
    // bypass preceding sequence/default effects by enforcing data constraints.
    var described_duplicate = try describe(std.testing.allocator, fake.backend(), &duplicate, &.{});
    defer described_duplicate.deinit();
}

test "SQL JSON literal coercion preserves exact number text and typed parameters remain values" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const literal = try bindLiteral(arena.allocator(), .{ .string = "{\"n\":9007199254740993,\"max\":18446744073709551615}" }, .json);
    try std.testing.expect(literal == .object);
    try std.testing.expectEqualStrings("9007199254740993", literal.object.get("n").?.number_string);
    try std.testing.expectEqualStrings("18446744073709551615", literal.object.get("max").?.number_string);
    const scalar = try bindLiteral(arena.allocator(), .{ .string = "\"plain text\"" }, .json);
    try std.testing.expectEqualStrings("plain text", scalar.string);
    const typed_parameter = try coerce(.{ .string = "{}" }, .json);
    try std.testing.expect(typed_parameter == .string);
    try std.testing.expectError(error.SqlInvalidTextRepresentation, bindLiteral(arena.allocator(), .{ .string = "not JSON" }, .json));
    try std.testing.expect((try bindLiteral(arena.allocator(), .{ .string = "null" }, .json)) == .null);
    try std.testing.expect((try bindLiteral(arena.allocator(), .null, .json)) == .null);
    const nested_null = try bindLiteral(arena.allocator(), .{ .string = "{\"n\":null}" }, .json);
    try std.testing.expect(nested_null.object.get("n").? == .null);
    try std.testing.expectError(error.SqlProgramLimitExceeded, bindLiteral(arena.allocator(), .{ .string = z17RepeatString("[", 65) ++ "0" ++ z17RepeatString("]", 65) }, .json));
}

test "SQL JSON literal coercion propagates allocation failure without rewriting errors" {
    const Check = struct {
        fn run(alloc: std.mem.Allocator) !void {
            var arena = std.heap.ArenaAllocator.init(alloc);
            defer arena.deinit();
            _ = try bindLiteral(arena.allocator(), .{ .string = "{\"a\":[1,2,3],\"s\":\"preserved\"}" }, .json);
        }
    };
    try @import("antfly_platform").allocator.checkAllAllocationFailures(std.testing.allocator, Check.run, .{});
}

test "SQL binding parses identical JSON literals once and owns them after compiled SQL is released" {
    var fake: FakeBackend = .{};
    var compiled = try compiler.compile(
        std.testing.allocator,
        "INSERT INTO things (_id,payload) VALUES ('a','{\"n\":9007199254740993}'),('b','{\"n\":9007199254740993}')",
        .{},
    );
    var result = try describe(std.testing.allocator, fake.backend(), &compiled, &.{});
    compiled.deinit();
    defer result.deinit();
    try std.testing.expectEqual(@as(u32, 1), result.binding.json_literals.count());
    const tree = result.binding.json_literals.get("{\"n\":9007199254740993}").?;
    try std.testing.expectEqualStrings("9007199254740993", tree.object.get("n").?.number_string);
    var keys = result.binding.json_literals.keyIterator();
    try std.testing.expectEqualStrings("{\"n\":9007199254740993}", keys.next().?.*);
}

test "SQL binding rejects generated column writes even when a predicate is provably empty" {
    const cases = [_][]const u8{
        "INSERT INTO things (_id,derived) VALUES ('x',1)",
        "INSERT INTO things (_id,derived) VALUES ($1,$2)",
        "UPDATE things SET derived=1",
        "UPDATE things SET derived=$1 WHERE _id IS NULL",
    };
    for (cases) |source| {
        var fake: FakeBackend = .{};
        var compiled = try compiler.compile(std.testing.allocator, source, .{});
        defer compiled.deinit();
        try std.testing.expectError(error.SqlGeneratedColumnWrite, describe(std.testing.allocator, fake.backend(), &compiled, &.{}));
    }
    var fake: FakeBackend = .{};
    var read = try compiler.compile(std.testing.allocator, "SELECT * FROM things", .{});
    defer read.deinit();
    var result = try describe(std.testing.allocator, fake.backend(), &read, &.{});
    defer result.deinit();
    try std.testing.expectEqualStrings("derived", result.binding.columns[result.binding.columns.len - 1].name);
}

test "SQL timestamp coercion preserves signed epoch precision and canonical offsets" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const expected = "2026-01-01T00:00:00.123456789Z";
    const ns = @import("../datetime.zig").parseDateTimeToNs(expected).?;
    for ([_]Json{ .{ .integer = @intCast(ns) }, .{ .number_string = try std.fmt.allocPrint(a, "{d}", .{ns}) }, .{ .string = "2026-01-01T01:00:00.123456789+01:00" } }) |raw| {
        try std.testing.expectEqualStrings(expected, (try coerceAlloc(a, raw, .datetime)).string);
        const cell = try coerceDatumTyped(a, .{ .value = raw, .sql_null = false }, .{ .kind = .datetime });
        try std.testing.expectEqualStrings(expected, cell.value.string);
    }
    try std.testing.expect((try coerceAlloc(a, .null, .datetime)) == .null);
    for ([_]Json{ .{ .integer = -1 }, .{ .number_string = "-1" }, .{ .string = "1969-12-31T23:59:59.999999999Z" } }) |raw| {
        try std.testing.expectEqualStrings("1969-12-31T23:59:59.999999999Z", (try coerceAlloc(a, raw, .datetime)).string);
    }
    try std.testing.expectError(error.InvalidSqlDateTime, coerceAlloc(a, .{ .number_string = "170141183460469231731687303715884105727" }, .datetime));
}

fn z17RepeatString(comptime bytes: []const u8, comptime repetitions: usize) *const [bytes.len * repetitions:0]u8 {
    const result = comptime blk: {
        @setEvalBranchQuota(@intCast(@min(std.math.maxInt(u32), 100000 +| (repetitions *| 16))));
        var repeated: [bytes.len * repetitions:0]u8 = undefined;
        for (0..repetitions) |i| @memcpy(repeated[i * bytes.len ..][0..bytes.len], bytes);
        repeated[bytes.len * repetitions] = 0;
        break :blk repeated;
    };
    return &result;
}

test "SQL implicit INSERT pins declaration order source arity and assignment domains without mutating cached syntax" {
    const Provider = struct {
        columns: [2]catalog.Column = .{ .{ .name = "z", .path = "z", .type = .integer }, .{ .name = "a", .path = "a", .type = .integer } },
        fn resolve(raw: *anyopaque, _: std.mem.Allocator, _: ast.Name, _: catalog.Action) !catalog.Table {
            const self: *@This() = @ptrCast(@alignCast(raw));
            return .{ .id = 7, .physical_name = "table:7", .schema_version = 0, .storage_mode = .relational, .columns = &self.columns };
        }
        fn scan(_: *anyopaque, _: std.mem.Allocator, _: catalog.Table, _: catalog.Scan) !catalog.Page {
            return error.UnexpectedRead;
        }
        fn mutate(_: *anyopaque, _: std.mem.Allocator, _: std.mem.Allocator, _: catalog.Table, _: []const catalog.Mutation) !catalog.MutationOutcome {
            return error.UnexpectedMutation;
        }
        fn checkpoint(_: *anyopaque) !void {}
        fn id(_: *anyopaque, _: std.mem.Allocator) ![]const u8 {
            return error.UnexpectedEvaluation;
        }
    };
    const a = std.testing.allocator;
    var provider: Provider = .{};
    const backend: catalog.Backend = .{ .ptr = &provider, .vtable = &.{ .resolve = Provider.resolve, .scan = Provider.scan, .mutate = Provider.mutate, .checkpoint = Provider.checkpoint, .generate_row_id = Provider.id } };
    var compiled = try compiler.compile(a, "INSERT INTO t VALUES (42)", .{});
    defer compiled.deinit();
    for (0..2) |index| {
        var arena: std.heap.ArenaAllocator = .init(a);
        defer arena.deinit();
        const bound = try bindInternal(arena.allocator(), backend, &compiled, &.{});
        try std.testing.expectEqualStrings(if (index == 0) "z" else "a", bound.normalized_insert_columns.?[0]);
        try std.testing.expect(compiled.statement.insert.implicit_columns);
        try std.testing.expectEqualStrings("$insert_value_0", compiled.statement.insert.columns[0]);
        std.mem.swap(catalog.Column, &provider.columns[0], &provider.columns[1]);
    }
    for ([_][]const u8{ "INSERT INTO t VALUES($1,$2)", "INSERT INTO t SELECT $1,$2", "INSERT INTO t VALUES ((SELECT $1::bigint),$2)", "INSERT INTO t SELECT * FROM (VALUES($1::bigint,$2::bigint)) AS v(x,y)", "INSERT INTO t VALUES((SELECT $1::bigint),DEFAULT)" }) |sql| {
        var query = try compiler.compile(a, sql, .{});
        defer query.deinit();
        var arena: std.heap.ArenaAllocator = .init(a);
        defer arena.deinit();
        const bound = bindInternal(arena.allocator(), backend, &query, &.{}) catch |err| {
            std.debug.print("implicit INSERT binding sql={s} err={s}\n", .{ sql, @errorName(err) });
            return err;
        };
        try std.testing.expectEqual(@as(usize, 2), bound.normalized_insert_columns.?.len);
        for (bound.parameter_types) |kind| try std.testing.expectEqual(@as(?ast.ColumnType, .integer), kind);
    }
    // PostgreSQL resolves untyped parameters to text at these subquery
    // boundaries. Target inference must not leak backwards through them.
    for ([_][]const u8{ "INSERT INTO t VALUES ((SELECT $1),$2)", "INSERT INTO t SELECT * FROM (VALUES($1,$2)) AS v(x,y)" }) |sql| {
        var query = try compiler.compile(a, sql, .{});
        defer query.deinit();
        var region: std.heap.ArenaAllocator = .init(a);
        defer region.deinit();
        try std.testing.expectError(error.SqlAssignmentTypeMismatch, bindInternal(region.allocator(), backend, &query, &.{}));
    }
    var excess = try compiler.compile(a, "INSERT INTO t VALUES (1,2,3)", .{});
    defer excess.deinit();
    var arena: std.heap.ArenaAllocator = .init(a);
    defer arena.deinit();
    try std.testing.expectError(error.InvalidSqlSyntax, bindInternal(arena.allocator(), backend, &excess, &.{}));
}

test "SQL COPY input pins write-only description without granting reads or mutation authority" {
    const Probe = struct {
        calls: usize = 0,
        fn resolve(raw: *anyopaque, _: std.mem.Allocator, _: ast.Name, action: catalog.Action) !catalog.Table {
            const self: *@This() = @ptrCast(@alignCast(raw));
            try std.testing.expectEqual(catalog.Action.write, action);
            self.calls += 1;
            return .{ .id = 17, .physical_name = "physical", .schema_version = 2, .columns = &.{
                .{ .name = "id", .path = "id", .type = .integer, .element_type = .int64 },
                .{ .name = "status", .path = "status", .type = .string },
                .{ .name = "generated", .path = "generated", .type = .string, .generated = true },
            } };
        }
        fn checkpoint(_: *anyopaque) !void {}
        fn generate(_: *anyopaque, _: std.mem.Allocator) ![]const u8 {
            return error.UnexpectedDescribeIdentityAllocation;
        }
    };
    for ([_][]const u8{ "COPY t(id,status) FROM STDIN (FORMAT text)", "COPY t FROM STDIN (FORMAT csv)", "COPY t FROM STDIN (FORMAT binary)" }) |sql| {
        var arena: std.heap.ArenaAllocator = .init(std.testing.allocator);
        defer arena.deinit();
        const a = arena.allocator();
        var compiled = try compiler.compile(a, sql, .{});
        defer compiled.deinit();
        try std.testing.expect(compiled.statement == .copy_from);
        var probe: Probe = .{};
        const backend: catalog.Backend = .{ .ptr = &probe, .vtable = &.{ .resolve = Probe.resolve, .checkpoint = Probe.checkpoint, .scan = undefined, .mutate = undefined, .generate_row_id = Probe.generate } };
        const input = try copyWrite(a, backend, &compiled);
        var description = try describe(a, input.binding_backend, &input.compiled, &.{});
        defer description.deinit();
        try std.testing.expectEqual(@as(usize, 1), probe.calls);
        try std.testing.expectEqual(@as(usize, 0), description.binding.columns.len);
        try std.testing.expectEqual(@as(usize, 2), description.binding.parameter_types.len);
        try std.testing.expectEqual(@as(?ast.ColumnType, .integer), description.binding.parameter_types[0]);
        try std.testing.expectEqual(@as(?ast.ColumnType, .string), description.binding.parameter_types[1]);
        try std.testing.expectEqual(@as(u64, 17), description.binding.table.?.id);
        try std.testing.expectEqual(@as(usize, 2), input.compiled.statement.insert.columns.len);
        try std.testing.expectEqual(.system, input.compiled.statement.insert.overriding);
        try std.testing.expectError(error.UnsupportedSqlExecution, input.binding_backend.vtable.resolve(input.binding_backend.ptr, a, .{ .table = "t" }, .read));
        try std.testing.expectError(error.UnsupportedSqlExecution, input.binding_backend.vtable.resolve(input.binding_backend.ptr, a, .{ .table = "different" }, .write));
    }
}

test "SQL COPY predicate binding separates input row parameters from filter parameters and rejects generated references" {
    const a = std.testing.allocator;
    const Fixture = struct {
        fn resolve(_: *anyopaque, _: std.mem.Allocator, _: ast.Name, action: catalog.Action) !catalog.Table {
            try std.testing.expectEqual(catalog.Action.write, action);
            return .{ .id = 1, .physical_name = "t", .schema_version = 1, .columns = &.{
                .{ .name = "id", .path = "id", .type = .integer, .element_type = .int64 },
                .{ .name = "n", .path = "n", .type = .integer, .element_type = .int64, .defaulted = true },
                .{ .name = "g", .path = "g", .type = .integer, .element_type = .int64, .generated = true },
            } };
        }
        fn checkpoint(_: *anyopaque) !void {}
        fn generate(_: *anyopaque, _: std.mem.Allocator) ![]const u8 {
            return error.UnexpectedIdentityEffect;
        }
    };
    const backend: catalog.Backend = .{ .ptr = undefined, .vtable = &.{ .resolve = Fixture.resolve, .checkpoint = Fixture.checkpoint, .scan = undefined, .mutate = undefined, .generate_row_id = Fixture.generate } };
    {
        var arena: std.heap.ArenaAllocator = .init(a);
        defer arena.deinit();
        var compiled = try compiler.compile(a, "COPY t(id) FROM STDIN WHERE n > $1", .{});
        defer compiled.deinit();
        const input = try copyWrite(arena.allocator(), backend, &compiled);
        var description = try describe(a, input.binding_backend, &input.compiled, &.{});
        defer description.deinit();
        try std.testing.expectEqual(@as(usize, 1), description.binding.parameter_descriptors.len);
        const filter = description.binding.copy_filter.?;
        try std.testing.expectEqual(@as(usize, 1), filter.parameter_descriptors.len);
        try std.testing.expectEqual(@as(?ast.ColumnType, .integer), filter.parameter_descriptors[0].kind);
        try std.testing.expectEqual(@as(?@import("array/value.zig").ElementType, .int64), filter.parameter_descriptors[0].element_type);
    }
    for ([_]struct { sql: []const u8, failure: anyerror }{
        .{ .sql = "COPY t(id) FROM STDIN WHERE g > 0", .failure = error.SqlCopyGeneratedReference },
        .{ .sql = "COPY t(id) FROM STDIN WHERE count(*) > 0", .failure = error.SqlGroupingError },
        .{ .sql = "COPY t(id) FROM STDIN WHERE (SELECT true)", .failure = error.UnsupportedSqlShape },
    }) |entry| {
        var arena: std.heap.ArenaAllocator = .init(a);
        defer arena.deinit();
        var compiled = try compiler.compile(a, entry.sql, .{});
        defer compiled.deinit();
        const input = try copyWrite(arena.allocator(), backend, &compiled);
        try std.testing.expectError(entry.failure, describe(a, input.binding_backend, &input.compiled, &.{}));
    }
}

test "SQL domain query graph carries immutable logical identity across projection set and window boundaries" {
    const a = std.testing.allocator;
    const domain_values = @import("../schema/domain_value.zig");
    const named_types = @import("../system_catalog/named_types.zig");
    const Resolver = struct {
        view: *const domain_values.View,
        fn resolve(raw: *anyopaque, _: std.mem.Allocator, _: ast.Name) !@import("scalar.zig").Type {
            const self: *@This() = @ptrCast(@alignCast(raw));
            return @import("scalar.zig").domainType(self.view);
        }
    };
    const cases = [_]struct { sql: []const u8, domain: bool }{
        .{ .sql = "SELECT 'q'::status AS value", .domain = true },
        .{ .sql = "SELECT d.value FROM (SELECT 'q'::status AS value) d", .domain = true },
        .{ .sql = "WITH d AS (SELECT 'q'::status AS value) SELECT value FROM d", .domain = true },
        .{ .sql = "SELECT 'q'::status UNION ALL SELECT 'r'::status", .domain = true },
        .{ .sql = "SELECT 'q'::status UNION ALL SELECT NULL", .domain = false },
        .{ .sql = "SELECT NULL UNION ALL SELECT 'q'::status", .domain = false },
        .{ .sql = "SELECT 'q'::status UNION ALL SELECT 'r'::text", .domain = false },
        .{ .sql = "SELECT first_value('q'::status) OVER ()", .domain = true },
        .{ .sql = "SELECT lag('q'::status) OVER ()", .domain = true },
        .{ .sql = "SELECT lag('q'::status,1,NULL) OVER ()", .domain = true },
        .{ .sql = "SELECT lag('q'::status,1,'r') OVER ()", .domain = true },
        .{ .sql = "SELECT lag('q'::status,1,'r'::text) OVER ()", .domain = false },
        .{ .sql = "SELECT min('q'::status)", .domain = false },
        .{ .sql = "SELECT max('q'::status) OVER ()", .domain = false },
    };
    for (cases) |case| {
        errdefer std.debug.print("domain graph case: {s}\n", .{case.sql});
        var registry = try domain_values.Registry.init(a, &.{.{ .identity = try named_types.Identity.init(7, 2, 1, @splat(8)), .owner = .auth_disabled, .definition = .{ .domain = .{ .base = .{ .builtin = .text } } } }});
        var live = true;
        defer if (live) registry.deinit();
        var resolver: Resolver = .{ .view = &registry.byId(7).?.executable.?.domain };
        var fake: FakeBackend = .{};
        var backend = fake.backend();
        backend.named_type_resolver = .{ .ptr = &resolver, .resolve = Resolver.resolve };
        var compiled = try compiler.compile(a, case.sql, .{});
        defer compiled.deinit();
        var result = try describe(a, backend, &compiled, &.{});
        defer result.deinit();
        registry.deinit();
        live = false;
        const output = result.binding.columns[0];
        try std.testing.expectEqual(case.domain, output.domain_view != null);
        if (output.domain_view) |view| {
            try std.testing.expectEqual(@as(u64, 7), view.identity.?.id);
            const json = try std.json.Stringify.valueAlloc(a, output, .{});
            defer a.free(json);
            var parsed = try std.json.parseFromSlice(std.json.Value, a, json, .{});
            defer parsed.deinit();
            try std.testing.expectEqual(@as(i64, 7), parsed.value.object.get("named_type").?.object.get("id").?.integer);
        }
    }
}

test "SQL domain window defaults enforce only selected fresh coercions in the production executor" {
    const a = std.testing.allocator;
    const Domains = @import("../schema/domain_value.zig");
    const Named = @import("../system_catalog/named_types.zig");
    const Resolver = struct {
        view: *const Domains.View,
        fn resolve(raw: *anyopaque, _: std.mem.Allocator, _: ast.Name) !@import("scalar.zig").Type {
            const self: *@This() = @ptrCast(@alignCast(raw));
            return @import("scalar.zig").domainType(self.view);
        }
    };
    var registry = try Domains.Registry.init(a, &.{.{ .identity = try Named.Identity.init(7, 2, 1, @splat(8)), .owner = .auth_disabled, .definition = .{ .domain = .{ .base = .{ .builtin = .text }, .not_null = true, .checks = &.{.{ .name = "unblocked", .expression =
        \\{"op":"ne","args":[{"op":"column","column":"value"},{"op":"literal","type":"string","value":"blocked"}]}
    }} } } }});
    defer registry.deinit();
    var resolver: Resolver = .{ .view = &registry.byId(7).?.executable.?.domain };
    var fake: FakeBackend = .{};
    var backend = fake.backend();
    backend.named_type_resolver = .{ .ptr = &resolver, .resolve = Resolver.resolve };
    for ([_]struct { sql: []const u8, failure: ?anyerror = null, value: []const u8 = "q" }{
        .{ .sql = "SELECT lag('q'::status,0,NULL) OVER ()" },
        .{ .sql = "SELECT lag('q'::status,0,'blocked') OVER ()" },
        .{ .sql = "SELECT lag('q'::status,1,NULL) OVER ()", .failure = error.SqlNotNullViolation },
        .{ .sql = "SELECT lag('q'::status,1,'blocked') OVER ()", .failure = error.RelationalCheckViolation },
        .{ .sql = "SELECT lag('q'::status,1,'r') OVER ()", .value = "r" },
        .{ .sql = "SELECT lag('q'::status,1,'blocked'::text) OVER ()", .value = "blocked" },
        .{ .sql = "SELECT lead('q'::status,1,'r') OVER ()", .value = "r" },
    }) |case| {
        errdefer std.debug.print("domain window case: {s}\n", .{case.sql});
        var compiled = try compiler.compile(a, case.sql, .{});
        defer compiled.deinit();
        if (case.failure) |failure| {
            try std.testing.expectError(failure, @import("runtime.zig").execute(a, backend, &compiled, &.{}, .{}));
        } else {
            var result = try @import("runtime.zig").execute(a, backend, &compiled, &.{}, .{});
            defer result.deinit();
            try std.testing.expectEqualStrings(case.value, result.output.rows[0][0].string);
        }
    }
}

test "SQL binding retains provider allocators across ownership moves and every allocation failure" {
    const Fixture = struct {
        noinline fn prepare(a: std.mem.Allocator, backend: catalog.Backend, compiled: *const compiler.Compiled) !Description {
            return describe(a, backend, compiled, &.{});
        }
        fn exercise(a: std.mem.Allocator, compiled: *const compiler.Compiled) !void {
            var fake: FakeBackend = .{};
            var original = try prepare(a, fake.backend(), compiled);
            var transferred = false;
            defer if (!transferred) original.deinit();
            const moved = try a.create(Description);
            defer a.destroy(moved);
            moved.* = original;
            transferred = true;
            original = undefined;
            defer moved.deinit();
            const retained = fake.retained_allocator orelse return error.TestUnexpectedResult;
            try std.testing.expectEqual(@intFromPtr(moved.arena), @intFromPtr(retained.ptr));
            // Providers may allocate after the builder and original owner have
            // disappeared. Force new arena storage rather than borrowing a
            // previously allocated cell which would hide a stale allocator.
            const bytes = try retained.alloc(u8, 64 * 1024);
            @memset(bytes, 0x5a);
            try std.testing.expectEqualStrings("name", moved.binding.columns[0].name);
            try std.testing.expectEqual(@as(u8, 0x5a), bytes[bytes.len - 1]);
        }
    };
    var compiled = try compiler.compile(std.testing.allocator, "SELECT name FROM things", .{});
    defer compiled.deinit();
    try Fixture.exercise(std.testing.allocator, &compiled);
    try @import("antfly_platform").allocator.checkAllAllocationFailures(std.testing.allocator, Fixture.exercise, .{&compiled});
}

test "SQL protected mutation admission resolves actual source before session selection" {
    const Probe = struct {
        table: catalog.Table,
        calls: usize = 0,
        deny: bool = false,
        fn resolve(raw: *anyopaque, _: std.mem.Allocator, _: ast.Name, _: catalog.Action) !catalog.Table {
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.calls += 1;
            if (self.deny) return error.Forbidden;
            return self.table;
        }
        fn checkpoint(_: *anyopaque) !void {
            return error.TestUnexpectedEffect;
        }
    };
    const a = std.testing.allocator;
    for ([_]struct { sql: []const u8, changes_parent_rows: bool }{
        .{ .sql = "INSERT INTO things(id) VALUES(1)", .changes_parent_rows = false },
        .{ .sql = "INSERT INTO things(id) VALUES(1) ON CONFLICT (id) DO NOTHING", .changes_parent_rows = false },
        .{ .sql = "INSERT INTO things(id) VALUES(1) ON CONFLICT (id) DO UPDATE SET id=2", .changes_parent_rows = true },
        .{ .sql = "UPDATE things SET id=id+1", .changes_parent_rows = true },
        .{ .sql = "DELETE FROM things", .changes_parent_rows = true },
    }) |scenario| {
        var compiled = try compiler.compile(a, scenario.sql, .{});
        defer compiled.deinit();
        for (0..5) |mode| {
            var probe: Probe = .{ .table = .{ .id = 19, .physical_name = "things", .schema_version = 7, .columns = &.{}, .has_triggers = mode == 1, .has_incoming_foreign_keys = mode == 2, .trigger_functions_active = mode >= 3, .incoming_foreign_keys = if (mode == 4) .{ .coverage_revision = 1, .stamp = .{ .revision = 1, .count = 0, .active_count = 0 } } else null } };
            const backend: catalog.Backend = .{ .ptr = &probe, .vtable = &.{ .resolve = Probe.resolve, .scan = undefined, .mutate = undefined, .checkpoint = Probe.checkpoint } };
            try std.testing.expectEqual(mode != 0 and mode != 4, try requiresMutationCoordination(a, backend, compiled.statement));
            try std.testing.expectEqual(@as(usize, 1), probe.calls);
            probe.deny = true;
            try std.testing.expectError(error.Forbidden, requiresMutationCoordination(a, backend, compiled.statement));
        }
        const base: catalog.Table = .{ .id = 19, .physical_name = "things", .schema_version = 7, .columns = &.{} };
        var probe: Probe = .{ .table = base };
        const backend: catalog.Backend = .{ .ptr = &probe, .vtable = &.{ .resolve = Probe.resolve, .scan = undefined, .mutate = undefined, .checkpoint = Probe.checkpoint } };
        try std.testing.expectEqual(MutationAdmission{}, try mutationAdmission(a, backend, compiled.statement, true));
        probe.table.publication_capture = true;
        try std.testing.expectEqual(MutationAdmission{ .guarded = true, .command_scope = true }, try mutationAdmission(a, backend, compiled.statement, true));
        probe.table = base;

        probe.table.has_incoming_foreign_keys = true;
        try std.testing.expectEqual(MutationAdmission{ .required = true, .guarded = true, .command_scope = scenario.changes_parent_rows }, try mutationAdmission(a, backend, compiled.statement, true));

        probe.table = base;
        probe.table.sql_persistence = .{ .kind = .unlogged, .owner_node_id = 1, .owner_store_id = 1, .generation_instance = @splat(1), .data_generation = 1 };
        try std.testing.expectEqual(MutationAdmission{ .native = true, .command_scope = true }, try mutationAdmission(a, backend, compiled.statement, true));
        probe.table.constraints = &.{.{ .name = "fk", .kind = .foreign_key }};
        try std.testing.expectEqual(MutationAdmission{ .native = true, .outgoing_fk = true, .guarded = true, .command_scope = true }, try mutationAdmission(a, backend, compiled.statement, true));
        // Disabling scope discovery preserves source facts for session selection.
        try std.testing.expectEqual(MutationAdmission{ .native = true, .outgoing_fk = true }, try mutationAdmission(a, backend, compiled.statement, false));
    }
}

test "SQL temporal price literals bind UUID exact NUMERIC and NUMRANGE without parameters or effects" {
    const Provider = struct {
        fn resolve(_: *anyopaque, _: std.mem.Allocator, _: ast.Name, _: catalog.Action) !catalog.Table {
            return .{ .id = 7, .physical_name = "table:7", .schema_version = 0, .storage_mode = .relational, .columns = &.{
                .{ .name = "id", .path = "id", .type = .uuid, .element_type = .uuid, .nullable = false },
                .{ .name = "sku", .path = "sku", .type = .string, .element_type = .text, .nullable = false },
                .{ .name = "valid_from", .path = "valid_from", .type = .number, .element_type = .numeric, .nullable = false },
                .{ .name = "valid_to", .path = "valid_to", .type = .number, .element_type = .numeric, .nullable = false },
                .{ .name = "price", .path = "price", .type = .number, .element_type = .numeric },
                .{ .name = "valid_time", .path = "valid_time", .type = .numrange, .nullable = false, .defaulted = true },
            } };
        }
        fn scan(_: *anyopaque, _: std.mem.Allocator, _: catalog.Table, _: catalog.Scan) !catalog.Page {
            return error.UnexpectedRead;
        }
        fn mutate(_: *anyopaque, _: std.mem.Allocator, _: std.mem.Allocator, _: catalog.Table, _: []const catalog.Mutation) !catalog.MutationOutcome {
            return error.UnexpectedMutation;
        }
        fn checkpoint(_: *anyopaque) !void {}
        fn id(_: *anyopaque, _: std.mem.Allocator) ![]const u8 {
            return error.UnexpectedEvaluation;
        }
    };
    const a = std.testing.allocator;
    var dummy: u8 = 0;
    for ([_][]const u8{
        "INSERT INTO prices(id,sku,valid_from,valid_to,price,valid_time) VALUES('00000000-0000-0000-0000-000000000001','sku:a',0,10,10,'[0,10)')",
        "INSERT INTO prices(id,sku,valid_from,valid_to,price) VALUES('00000000-0000-0000-0000-000000000001','sku:a',0,10,10)",
    }) |sql| {
        var compiled = try compiler.compile(a, sql, .{});
        defer compiled.deinit();
        try std.testing.expectEqual(@as(u32, 0), compiled.parameter_count);
        for ([_]bool{ false, true }) |has_invocation| {
            var arena = std.heap.ArenaAllocator.init(a);
            defer arena.deinit();
            const scratch = arena.allocator();
            var backend: catalog.Backend = .{ .ptr = &dummy, .vtable = &.{ .resolve = Provider.resolve, .scan = Provider.scan, .mutate = Provider.mutate, .checkpoint = Provider.checkpoint, .generate_row_id = Provider.id } };
            if (has_invocation) backend.parameter_invocation = try @import("parameter_binding.zig").Invocation.initLeaky(scratch, 0);
            const bound = try bindInternal(scratch, backend, &compiled, &.{});
            try std.testing.expectEqual(@as(usize, 0), bound.parameter_types.len);
            try std.testing.expectEqual(@as(usize, 0), bound.parameter_descriptors.len);
            if (has_invocation) {
                var frame = try bound.scalars.prepareParameters(a, &.{}, .{});
                defer frame.deinit();
                try frame.validateDecisions(scratch, null);
            }
        }
    }
}

test "SQL COPY FREEZE original parses and requires native generation admission" {
    const a = std.testing.allocator;
    const fixtures = @import("parity_fixtures.zig");
    var corpus = try fixtures.Corpus.init(a);
    defer corpus.deinit();
    var compiled = try compiler.compile(a, (try corpus.get("sql-0372")).sql, .{});
    defer compiled.deinit();
    try std.testing.expect(compiled.statement.copy_from.options.freeze);
    const Probe = struct {
        fn resolve(_: *anyopaque, _: std.mem.Allocator, name: ast.Name, action: catalog.Action) !catalog.Table {
            try std.testing.expectEqual(.write, action);
            try std.testing.expectEqualStrings("usage_records", name.table);
            return .{ .id = 17, .physical_name = "physical", .schema_version = 0, .columns = &.{
                .{ .name = "id", .path = "id", .type = .integer, .element_type = .int64 },
                .{ .name = "status", .path = "status", .type = .string },
            } };
        }
        fn checkpoint(_: *anyopaque) !void {}
        fn generate(_: *anyopaque, _: std.mem.Allocator) ![]const u8 {
            return error.UnexpectedDescribeIdentityAllocation;
        }
    };
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const backend: catalog.Backend = .{ .ptr = &arena, .vtable = &.{
        .resolve = Probe.resolve,
        .checkpoint = Probe.checkpoint,
        .scan = undefined,
        .mutate = undefined,
        .generate_row_id = Probe.generate,
    } };
    const input = try copyWrite(arena.allocator(), backend, &compiled);
    var description = try describe(a, input.binding_backend, &input.compiled, &.{});
    defer description.deinit();
    try std.testing.expectEqualSlices(?ast.ColumnType, &.{ .integer, .string }, description.binding.parameter_types);
    try std.testing.expect(compiled.statement.copy_from.options.freeze);

    var disabled = try compiler.compile(a, "COPY t FROM STDIN (FREEZE false)", .{});
    defer disabled.deinit();
    try std.testing.expect(!disabled.statement.copy_from.options.freeze);
    try std.testing.expectError(error.SqlInvalidParameterValue, compiler.compile(a, "COPY t TO STDOUT (FREEZE true)", .{}));
}
