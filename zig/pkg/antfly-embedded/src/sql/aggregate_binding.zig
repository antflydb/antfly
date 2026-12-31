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

//! Lower grouping to row-input programs and a separate grouped-output program
//! domain. No ungrouped row identity can accidentally escape aggregation.
const std = @import("std");
const ast = @import("ast.zig");
const scalar = @import("scalar.zig");
const catalog = @import("catalog.zig");
const bound_scalars = @import("bound_scalars.zig");
const operators = @import("operators.zig");
const Allocator = std.mem.Allocator;

pub const Bound = struct {
    input: bound_scalars.Bound,
    group_count: usize,
    specs: []const operators.AggregateSpec,
    /// null denotes COUNT(*); otherwise ordinal in input.projections.
    inputs: []const ?usize,
    filters: []const ?usize,
    outputs: []const scalar.Program,
    names: []const []const u8,
    having: ?scalar.Program,
    orders: []const scalar.Program,
    order_outputs: []const ?usize = &.{},
    constant_count: usize = 0,
    ordered: []const Ordered = &.{},
    ordered_class_count: usize = 0,
    collections: []const Collection = &.{},
    collection_slots: []const ?usize = &.{},
    collection_rowwise: bool = false,

    fn inputProgram(self: *const Bound, ordinal: usize) ?*const scalar.Program {
        if (ordinal >= self.input.projections.len) return null;
        return if (self.input.projections[ordinal]) |*p| p else null;
    }

    // If the condition fails (including UNKNOWN), the CASE yields NULL.
    // Only reducers that ignore NULL may omit that input row. This is a
    // borrowed instruction prefix for access planning, never a replacement
    // for the original projection or its authorization requirements.
    fn conditionalInput(self: *const Bound, i: usize) ?scalar.Program {
        switch (self.specs[i].kind) {
            .count, .sum, .avg, .min, .max, .bool_and, .bool_or => {},
            .array_agg, .pattern_set => return null,
        }
        const input = self.inputProgram(self.inputs[i] orelse return null) orelse return null;
        if (input.root >= input.instructions.len or input.externalEffects()) return null;
        const op = input.instructions[input.root].operation;
        if (op != .case_when or op.case_when.branches.len != 1) return null;
        if (op.case_when.otherwise) |slot| {
            if (slot >= input.root) return null;
            const fallback = input.instructions[slot].operation;
            if (fallback != .literal or fallback.literal != .null) return null;
        }
        const root = op.case_when.branches[0].condition;
        if (root >= input.root or input.instructions[root].type.kind != .boolean) return null;
        var guard = input.*;
        guard.instructions = input.instructions[0 .. root + 1];
        guard.root = root;
        guard.output_type = guard.instructions[root].type;
        return guard;
    }

    /// A global reduction may omit rows that cannot contribute to *any*
    /// reducer. Grouped reductions still need those rows to create groups.
    /// Compare bound programs (including parameter identity). The owner
    /// must independently prove it can evaluate the whole predicate and
    /// can apply it alongside any WHERE condition before opening values.
    /// The returned view borrows the bound statement. Do not deinit it.
    pub fn commonInputFilter(self: *const Bound) ?scalar.Program {
        if (self.group_count != 0 or self.filters.len == 0 or
            self.filters.len != self.specs.len or self.inputs.len != self.specs.len or
            self.ordered.len != 0 or self.collections.len != 0) return null;
        var shared: ?scalar.Program = null;
        for (self.filters, 0..) |slot, i| {
            const guard = if (slot) |index|
                (self.inputProgram(index) orelse return null).*
            else
                self.conditionalInput(i) orelse return null;
            if (shared) |*first| {
                if (first.instructions.ptr != guard.instructions.ptr or first.root != guard.root) {
                    if (!@import("typed_kernel.zig").sameProgram(first, &guard)) return null;
                }
            } else shared = guard;
        }
        return shared;
    }
};

pub fn functionName(name: []const u8) []const u8 {
    return if (std.mem.startsWith(u8, name, "pg_catalog\x00")) name[11..] else name;
}
pub const CollectionOrder = struct { input: usize, order: ast.Scalar.Ordering };
pub const Collection = struct {
    aggregate_index: usize,
    kind: enum { string, array, reduce, user },
    user: ?*const @import("routine_bindings.zig").Aggregate = null,
    arguments: []const usize,
    orders: []const CollectionOrder,
    captures: []const usize,
    constants: []const ?scalar.Datum = &.{},
    distinct: bool,
    element_type: ?@import("array/value.zig").ElementType = null,
    input_array: bool = false,
    reducer: operators.AggregateSpec = .{ .kind = .count },
};
pub fn collection(call: @FieldType(ast.Scalar, "call")) bool {
    return call.aggregate != null or std.mem.eql(u8, functionName(call.name), "string_agg") or std.mem.eql(u8, functionName(call.name), "array_agg") or
        (if (call.within_group) |clause| clause.ordinary else false);
}
pub fn collectionArity(call: @FieldType(ast.Scalar, "call")) !usize {
    const ordered = if (call.within_group) |clause| clause.orders.len else 0;
    const arity: usize = if (call.aggregate) |aggregate| aggregate.arguments.len else if (std.mem.eql(u8, functionName(call.name), "string_agg")) 2 else 1;
    if (call.star or call.args.len < ordered or call.args.len - ordered != arity) return error.UndefinedSqlFunction;
    return arity;
}

fn domainElement(domain: scalar.Type) ?@import("array/value.zig").ElementType {
    return domain.element_type orelse switch (domain.kind orelse return null) {
        .string => .text,
        .integer => .int64,
        .number => .float64,
        .uuid => .uuid,
        .boolean => .boolean,
        .json => .jsonb,
        else => null,
    };
}
fn sameDomain(left: scalar.Type, right: scalar.Type) bool {
    return left.kind == right.kind and domainElement(left) == domainElement(right) and
        (if (left.kind == .datetime) (left.temporal_kind orelse .timestamp_tz) == (right.temporal_kind orelse .timestamp_tz) else left.temporal_kind == right.temporal_kind) and
        @import("../common/sql_builtin_type.zig").NumericModifier.eql(left.numeric_modifier, right.numeric_modifier) and @import("scalar.zig").sameEnumDomain(left.enum_view, right.enum_view);
}
fn identityRoot(program: scalar.Program, root: u32) u32 {
    var result = root;
    var depth: usize = 0;
    while (depth < 64) : (depth += 1) {
        const instruction = program.instructions[result];
        if (instruction.operation != .cast) break;
        const child = instruction.operation.cast.operand;
        var target = instruction.type;
        if (target.numeric_modifier == null) target.numeric_modifier = program.instructions[child].type.numeric_modifier;
        if (!sameDomain(target, program.instructions[child].type)) break;
        result = child;
    }
    return result;
}
fn sameProgram(left: scalar.Program, left_root: u32, right: scalar.Program, right_root: u32, depth: usize) bool {
    if (left.instructions.ptr == right.instructions.ptr and left_root == right_root) return true;
    if (depth >= 64) return false;
    const a = left.instructions[identityRoot(left, left_root)];
    const b = right.instructions[identityRoot(right, right_root)];
    if (!sameDomain(a.type, b.type) or std.meta.activeTag(a.operation) != std.meta.activeTag(b.operation)) return false;
    return switch (a.operation) {
        .column => |value| value == b.operation.column,
        .parameter => |value| value == b.operation.parameter,
        .literal => |value| if (std.meta.activeTag(value) != std.meta.activeTag(b.operation.literal)) false else switch (value) {
            .null => true,
            .string => |text| std.mem.eql(u8, text, b.operation.literal.string),
            .number_string => |text| std.mem.eql(u8, text, b.operation.literal.number_string),
            .integer => |n| n == b.operation.literal.integer,
            .float => |n| @as(u64, @bitCast(n)) == @as(u64, @bitCast(b.operation.literal.float)),
            .bool => |v| v == b.operation.literal.bool,
            else => false,
        },
        .unary => |part| part.op == b.operation.unary.op and sameProgram(left, part.operand, right, b.operation.unary.operand, depth + 1),
        .binary => |part| part.op == b.operation.binary.op and sameProgram(left, part.left, right, b.operation.binary.left, depth + 1) and sameProgram(left, part.right, right, b.operation.binary.right, depth + 1),
        .call => |part| blk: {
            const other = b.operation.call;
            if (part.function != other.function or part.args.len != other.args.len or !std.meta.eql(part.setting_identity, other.setting_identity)) break :blk false;
            for (part.args, other.args) |x, y| if (!sameProgram(left, x, right, y, depth + 1)) break :blk false;
            break :blk true;
        },
        .cast => |part| sameProgram(left, part.operand, right, b.operation.cast.operand, depth + 1),
        .case_when => |part| blk: {
            const other = b.operation.case_when;
            if (part.branches.len != other.branches.len or (part.otherwise == null) != (other.otherwise == null)) break :blk false;
            for (part.branches, other.branches) |x, y| if (!sameProgram(left, x.condition, right, y.condition, depth + 1) or !sameProgram(left, x.value, right, y.value, depth + 1)) break :blk false;
            if (part.otherwise) |x| if (!sameProgram(left, x, right, other.otherwise.?, depth + 1)) break :blk false;
            break :blk true;
        },
        .in_list => |part| blk: {
            const other = b.operation.in_list;
            if (part.negated != other.negated or part.values.len != other.values.len or !sameProgram(left, part.operand, right, other.operand, depth + 1)) break :blk false;
            for (part.values, other.values) |x, y| if (!sameProgram(left, x, right, y, depth + 1)) break :blk false;
            break :blk true;
        },
    };
}

pub const OrderedKind = enum { mode, continuous, discrete };
pub fn orderedKind(spelling: []const u8) ?OrderedKind {
    const name = functionName(spelling);
    if (std.mem.eql(u8, name, "mode")) return .mode;
    if (std.mem.eql(u8, name, "percentile_cont")) return .continuous;
    if (std.mem.eql(u8, name, "percentile_disc")) return .discrete;
    return null;
}
pub fn orderedWithoutClauseError(kind: OrderedKind, arity: usize) anyerror {
    // PostgreSQL first resolves the complete aggregate signature, whose
    // arguments include the ordered input, before requiring WITHIN GROUP.
    return if (arity == (if (kind == .mode) @as(usize, 1) else 2)) error.SqlWrongAggregateKind else error.UndefinedSqlFunction;
}
pub const Ordered = struct {
    aggregate_index: usize,
    input: usize,
    filter: ?usize,
    kind: OrderedKind,
    order: ast.Scalar.Ordering,
    direct: ?scalar.Program,
    sort_class: usize,
};

pub fn arrayExpression(alloc: Allocator, node: *const ast.Scalar, columns: []const scalar.Column, parameters: []const ?ast.ColumnType) !bool {
    return arrayExpressionWithInvocation(alloc, node, columns, parameters, null);
}

pub fn arrayExpressionWithInvocation(alloc: Allocator, node: *const ast.Scalar, columns: []const scalar.Column, parameters: []const ?ast.ColumnType, invocation: ?*@import("parameter_binding.zig").Invocation) !bool {
    if (node.* == .cast and node.cast.type == .array) return true;
    if (node.* == .call and std.mem.eql(u8, functionName(node.call.name), "$array")) return true;
    return (try scalar.inferOutputWithInvocation(alloc, node, columns, parameters, invocation)).kind == .array;
}

pub fn aggregateKind(spelling: []const u8) ?operators.Aggregate.Kind {
    const name = functionName(spelling);
    if (std.mem.eql(u8, name, "$pattern_set")) return .pattern_set;
    inline for (@typeInfo(operators.Aggregate.Kind).@"enum".field_names, @typeInfo(operators.Aggregate.Kind).@"enum".field_values) |reflected_name, field_value| if (std.mem.eql(u8, name, reflected_name)) return @fromBackingInt(field_value);
    return null;
}
pub fn contains(node: *const ast.Scalar) bool {
    return switch (node.*) {
        .call => |call| blk: {
            if (collection(call) or call.within_group != null or orderedKind(call.name) != null or aggregateKind(call.name) != null) break :blk true;
            for (call.args) |arg| if (contains(arg)) break :blk true;
            if (call.filter) |filter| if (contains(filter)) break :blk true;
            break :blk false;
        },
        .unary => |unary| contains(unary.operand),
        .binary => |binary| contains(binary.left) or contains(binary.right),
        .cast => |cast| contains(cast.operand),
        .case_when => |case| blk: {
            for (case.branches) |branch| if (contains(branch.condition) or contains(branch.value)) break :blk true;
            break :blk if (case.otherwise) |other| contains(other) else false;
        },
        .in_list => |list| blk: {
            if (contains(list.operand)) break :blk true;
            for (list.values) |item| if (contains(item)) break :blk true;
            break :blk false;
        },
        else => false,
    };
}
pub fn accepts(statement: ast.Select) bool {
    if (statement.group_by.len != 0 or statement.having != null) return true;
    for (statement.columns) |projection| if (projection.expression) |node| if (contains(node)) return true;
    for (statement.order_by) |order| if (order.expression) |node| if (contains(node)) return true;
    return false;
}

pub fn same(a: *const ast.Scalar, b: *const ast.Scalar) bool {
    if (std.meta.activeTag(a.*) != std.meta.activeTag(b.*)) return false;
    return switch (a.*) {
        .column => |name| std.mem.eql(u8, name, b.column),
        .literal => |literal| if (std.meta.activeTag(literal) != std.meta.activeTag(b.literal)) false else switch (literal) {
            .string => |value| std.mem.eql(u8, value, b.literal.string),
            .numeric => |value| std.mem.eql(u8, value, b.literal.numeric),
            inline else => |value, tag| std.meta.eql(value, @field(b.literal, @tagName(tag))),
        },
        .unary => |unary| unary.op == b.unary.op and same(unary.operand, b.unary.operand),
        .binary => |binary| binary.op == b.binary.op and same(binary.left, b.binary.left) and same(binary.right, b.binary.right),
        .cast => |cast| cast.type == b.cast.type and cast.temporal_kind == b.cast.temporal_kind and cast.element_type == b.cast.element_type and scalar.sameEnumDomain(cast.enum_view, b.cast.enum_view) and @import("../common/sql_builtin_type.zig").NumericModifier.eql(cast.numeric_modifier, b.cast.numeric_modifier) and same(cast.operand, b.cast.operand),
        .call => |call| blk: {
            if (call.aggregate != b.call.aggregate or call.operator != b.call.operator or !std.mem.eql(u8, functionName(call.name), functionName(b.call.name)) or call.star != b.call.star or call.distinct != b.call.distinct or (call.filter == null) != (b.call.filter == null) or call.args.len != b.call.args.len) break :blk false;
            // Query and window domains cannot lose their metadata through
            // ordinary aggregate-expression deduplication.
            if (call.subquery != null or b.call.subquery != null or call.window != null or b.call.window != null) break :blk a == b;
            if ((call.within_group == null) != (b.call.within_group == null)) break :blk false;
            if (call.within_group) |within| {
                if (within.ordinary != b.call.within_group.?.ordinary or within.orders.len != b.call.within_group.?.orders.len) break :blk false;
                for (within.orders, b.call.within_group.?.orders) |left, right| if (!std.meta.eql(left, right)) break :blk false;
            }
            if (call.filter) |filter| if (!same(filter, b.call.filter.?)) break :blk false;
            for (call.args, b.call.args) |left, right| if (!same(left, right)) break :blk false;
            break :blk true;
        },
        .case_when => |case| blk: {
            if (case.branches.len != b.case_when.branches.len or (case.otherwise == null) != (b.case_when.otherwise == null)) break :blk false;
            for (case.branches, b.case_when.branches) |left, right| if (!same(left.condition, right.condition) or !same(left.value, right.value)) break :blk false;
            break :blk if (case.otherwise) |other| same(other, b.case_when.otherwise.?) else true;
        },
        .in_list => |list| blk: {
            if (list.negated != b.in_list.negated or list.values.len != b.in_list.values.len or !same(list.operand, b.in_list.operand)) break :blk false;
            for (list.values, b.in_list.values) |left, right| if (!same(left, right)) break :blk false;
            break :blk true;
        },
    };
}

const Builder = struct {
    alloc: Allocator,
    groups: []const *const ast.Scalar,
    table: ?catalog.Table = null,
    arguments: std.ArrayList(ast.Projection) = .empty,
    aggregates: std.ArrayList(*const ast.Scalar) = .empty,
    inputs: std.ArrayList(?usize) = .empty,
    filters: std.ArrayList(?usize) = .empty,
    inference: bool = false,
    constants: []const []const u8 = &.{},
    collections: std.ArrayList(struct { index: usize, arguments: []const usize, orders: []const CollectionOrder }) = .empty,
    ordered: std.ArrayList(struct { index: usize, direct: ?*const ast.Scalar, original_direct: ?*const ast.Scalar }) = .empty,

    fn appendArgument(self: *Builder, expression: *const ast.Scalar) !usize {
        // Separate argument occurrences retain volatile invocation identity.
        // ORDER BY may explicitly reference an existing argument below.
        const result = self.arguments.items.len;
        try self.arguments.append(self.alloc, .{ .expression = expression });
        return result;
    }
    fn node(self: *Builder, value: ast.Scalar) !*const ast.Scalar {
        const result = try self.alloc.create(ast.Scalar);
        result.* = value;
        return result;
    }
    fn slot(self: *Builder, index: usize) !*const ast.Scalar {
        return self.node(.{ .column = try std.fmt.allocPrint(self.alloc, "$grouped_{d}", .{index}) });
    }
    fn rewrite(self: *Builder, input: *const ast.Scalar) anyerror!*const ast.Scalar {
        if (!self.inference) for (self.groups, 0..) |group, index| if (same(input, group)) return self.slot(index);
        if (!self.inference and input.* == .column) for (self.constants, 0..) |name, index| {
            if (std.mem.eql(u8, input.column, name))
                return self.node(.{ .column = try std.fmt.allocPrint(self.alloc, "$constant_{d}", .{index}) });
        };
        if (input.* == .call and collection(input.call)) {
            const call = input.call;
            if (call.window != null) return error.UnsupportedSqlShape;
            if (call.aggregate == null and !std.mem.eql(u8, functionName(call.name), "string_agg") and aggregateKind(call.name) == null) return error.UndefinedSqlFunction;
            if (call.within_group) |clause| if (!clause.ordinary) return error.SqlWrongAggregateKind;
            const arity = try collectionArity(call);
            for (call.args) |argument| if (contains(argument)) return error.SqlGroupingError;
            if (call.filter) |filter| if (contains(filter)) return error.SqlGroupingError;
            if (self.inference) {
                if (call.aggregate) |aggregate| return self.node(.{ .cast = .{ .operand = try self.node(.{ .literal = .null }), .type = aggregate.output.kind.?, .element_type = aggregate.output.element_type, .temporal_kind = aggregate.output.temporal_kind } });
                if (std.mem.eql(u8, functionName(call.name), "string_agg")) return self.node(.{ .cast = .{ .operand = call.args[0], .type = .string, .coercion = .function } });
                if (std.mem.eql(u8, functionName(call.name), "array_agg")) return self.node(.{ .call = .{ .name = "$array", .args = try self.alloc.dupe(*const ast.Scalar, call.args[0..1]) } });
                var stripped = call;
                stripped.within_group = null;
                stripped.args = call.args[0..arity];
                return self.rewrite(try self.node(.{ .call = stripped }));
            }
            for (self.aggregates.items, 0..) |aggregate, index| if (same(input, aggregate)) return self.slot(self.groups.len + index);
            if (self.aggregates.items.len >= 256) return error.SqlProgramLimitExceeded;
            const index = self.aggregates.items.len;
            try self.aggregates.append(self.alloc, input);
            const argument_slots = try self.alloc.alloc(usize, arity);
            for (call.args[0..arity], argument_slots) |argument, *slot_| slot_.* = try self.appendArgument(argument);
            var ordering: std.ArrayList(CollectionOrder) = .empty;
            for (call.args[arity..], 0..) |argument, k| {
                const slot_ = for (call.args[0..arity], argument_slots) |prior, slot_| {
                    if (same(prior, argument)) break slot_;
                } else try self.appendArgument(argument);
                try ordering.append(self.alloc, .{ .input = slot_, .order = call.within_group.?.orders[k] });
            }
            if (call.distinct) for (argument_slots) |slot_| {
                for (ordering.items) |key| {
                    if (key.input == slot_) break;
                } else try ordering.append(self.alloc, .{ .input = slot_, .order = .{} });
            };
            try self.inputs.append(self.alloc, argument_slots[0]);
            try self.filters.append(self.alloc, if (call.filter) |filter| try self.appendArgument(filter) else null);
            try self.collections.append(self.alloc, .{ .index = index, .arguments = argument_slots, .orders = try ordering.toOwnedSlice(self.alloc) });
            return self.slot(self.groups.len + index);
        }
        if (input.* == .call and input.call.within_group != null) {
            const call = input.call;
            const kind = orderedKind(call.name) orelse return if (aggregateKind(call.name) != null) error.SqlWrongAggregateKind else error.UndefinedSqlFunction;
            if (call.window != null) return error.UnsupportedSqlShape;
            const orders = call.within_group.?.orders;
            if (orders.len != 1 or call.args.len != (if (kind == .mode) @as(usize, 1) else 2)) return error.UndefinedSqlFunction;
            if (call.distinct or call.star) return error.InvalidSqlSyntax;
            for (call.args) |argument| if (contains(argument)) return error.SqlGroupingError;
            if (call.filter) |filter| if (contains(filter)) return error.SqlGroupingError;
            const ordered_input = call.args[call.args.len - 1];
            if (self.inference) {
                var value = if (kind == .continuous) try self.node(.{ .cast = .{ .operand = ordered_input, .type = .number, .element_type = .float64, .coercion = .function } }) else ordered_input;
                // Array fractions preserve an array output shape during the
                // source-domain inference pass too, not only at final bind.
                if (kind != .mode and ((call.args[0].* == .cast and call.args[0].cast.type == .array) or (call.args[0].* == .call and std.mem.eql(u8, call.args[0].call.name, "$array"))))
                    value = try self.node(.{ .call = .{ .name = "$array", .args = try self.alloc.dupe(*const ast.Scalar, &.{value}) } });
                return value;
            }
            for (self.aggregates.items, 0..) |aggregate, index| if (same(input, aggregate)) return self.slot(self.groups.len + index);
            if (self.aggregates.items.len >= 256) return error.SqlProgramLimitExceeded;
            // Direct arguments bind against grouped keys/constants, never an
            // arbitrary input row. Ordered inputs and FILTER stay row-owned.
            const direct = if (kind == .mode) null else try self.rewrite(call.args[0]);
            const index = self.aggregates.items.len;
            try self.aggregates.append(self.alloc, input);
            try self.inputs.append(self.alloc, self.arguments.items.len);
            // PostgreSQL percentile_cont orders double precision (or interval),
            // unlike percentile_disc/mode, which retain the input domain.
            const physical_input = if (kind == .continuous)
                try self.node(.{ .cast = .{ .operand = ordered_input, .type = .number, .element_type = .float64, .coercion = .function } })
            else
                ordered_input;
            try self.arguments.append(self.alloc, .{ .expression = physical_input });
            try self.filters.append(self.alloc, if (call.filter != null) self.arguments.items.len else null);
            if (call.filter) |filter| try self.arguments.append(self.alloc, .{ .expression = filter });
            try self.ordered.append(self.alloc, .{ .index = index, .direct = direct, .original_direct = if (kind == .mode) null else call.args[0] });
            return self.slot(self.groups.len + index);
        }
        if (input.* == .call) if (orderedKind(input.call.name)) |kind| return orderedWithoutClauseError(kind, input.call.args.len);
        if (input.* == .call and aggregateKind(input.call.name) != null) {
            const call = input.call;
            if (call.star and call.distinct) return error.InvalidSqlParameters;
            if ((call.star and (!std.mem.eql(u8, functionName(call.name), "count") or call.args.len != 0)) or (!call.star and call.args.len != 1)) return error.InvalidSqlParameters;
            for (call.args) |arg| if (contains(arg)) return error.SqlGroupingError;
            if (call.filter) |filter| if (contains(filter)) return error.SqlGroupingError;
            if (self.inference) return switch (aggregateKind(call.name).?) {
                .count => self.node(.{ .literal = .{ .integer = 0 } }),
                .avg => self.node(.{ .cast = .{ .operand = call.args[0], .type = .number } }),
                .bool_and, .bool_or => self.node(.{ .cast = .{ .operand = call.args[0], .type = .boolean } }),
                .pattern_set => self.node(.{ .cast = .{ .operand = try self.node(.{ .cast = .{ .operand = call.args[0], .type = .string } }), .type = .json } }),
                .array_agg => self.node(.{ .call = .{ .name = "$array", .args = call.args } }),
                else => call.args[0],
            };
            for (self.aggregates.items, 0..) |aggregate, index| if (same(input, aggregate)) return self.slot(self.groups.len + index);
            if (self.aggregates.items.len >= 256) return error.SqlProgramLimitExceeded;
            const index = self.aggregates.items.len;
            try self.aggregates.append(self.alloc, input);
            try self.inputs.append(self.alloc, if (call.star) null else self.arguments.items.len);
            if (!call.star) try self.arguments.append(self.alloc, .{ .expression = if (aggregateKind(call.name).? == .pattern_set) try self.node(.{ .cast = .{ .operand = call.args[0], .type = .string } }) else call.args[0] });
            try self.filters.append(self.alloc, if (call.filter != null) self.arguments.items.len else null);
            if (call.filter) |filter| try self.arguments.append(self.alloc, .{ .expression = filter });
            return self.slot(self.groups.len + index);
        }
        return self.node(switch (input.*) {
            .column => if (self.inference) input.* else {
                // Resolve the input namespace before enforcing grouping.
                // Output labels are not visible inside HAVING or compound
                // sort/group expressions (42703), while a real, ungrouped
                // input column is a grouping error (42803).
                const definition = self.table orelse return error.UndefinedColumn;
                _ = try definition.column(input.column);
                return error.SqlGroupingError;
            },
            .literal => input.*,
            .unary => |unary| .{ .unary = .{ .op = unary.op, .operand = try self.rewrite(unary.operand) } },
            .binary => |binary| .{ .binary = .{ .op = binary.op, .left = try self.rewrite(binary.left), .right = try self.rewrite(binary.right) } },
            .cast => |cast| .{ .cast = cast.withOperand(try self.rewrite(cast.operand)) },
            .call => |call| blk: {
                const args = try self.alloc.alloc(*const ast.Scalar, call.args.len);
                for (call.args, args) |arg, *out| out.* = try self.rewrite(arg);
                break :blk .{ .call = .{ .name = call.name, .operator = call.operator, .aggregate = call.aggregate, .args = args, .star = call.star, .distinct = call.distinct, .filter = if (call.filter) |filter| try self.rewrite(filter) else null, .within_group = call.within_group } };
            },
            .case_when => |case| blk: {
                const branches = try self.alloc.alloc(ast.Scalar.Branch, case.branches.len);
                for (case.branches, branches) |branch, *out| out.* = .{ .condition = try self.rewrite(branch.condition), .value = try self.rewrite(branch.value) };
                break :blk .{ .case_when = .{ .branches = branches, .otherwise = if (case.otherwise) |other| try self.rewrite(other) else null } };
            },
            .in_list => |list| blk: {
                const values = try self.alloc.alloc(*const ast.Scalar, list.values.len);
                for (list.values, values) |item, *out| out.* = try self.rewrite(item);
                break :blk .{ .in_list = .{ .operand = try self.rewrite(list.operand), .values = values, .negated = list.negated } };
            },
        });
    }
};

pub fn bind(alloc: Allocator, table: ?catalog.Table, statement: ast.Select, parameters: []?ast.ColumnType) !Bound {
    return bindWithSettings(alloc, table, statement, parameters, null);
}

pub fn bindWithSettings(alloc: Allocator, table: ?catalog.Table, statement: ast.Select, parameters: []?ast.ColumnType, settings: ?*const @import("setting_catalog.zig").View) !Bound {
    return bindWithInvocation(alloc, table, statement, parameters, settings, null);
}

/// GROUP BY positions refer to output expressions. An unqualified name
/// prefers an input column and falls back to an unambiguous output alias.
/// Binding and input protection must consume the same expression.
pub fn groupingProjection(group: *const ast.Scalar, columns: []const ast.Projection, table: ?*const catalog.Table) !?usize {
    if (group.* == .literal and group.literal == .integer) {
        const index = std.math.cast(usize, group.literal.integer) orelse return error.SqlGroupingError;
        if (index == 0 or index > columns.len) return error.SqlGroupingError;
        return index - 1;
    }
    if (group.* != .column) return null;
    if (table) |source| {
        if (source.column(group.column)) |_| {
            return null;
        } else |err| {
            if (err != error.UndefinedColumn) return err;
        }
    }
    var match: ?usize = null;
    for (columns, 0..) |projection, index| {
        if (!std.mem.eql(u8, projection.alias orelse projection.field, group.column)) continue;
        if (match) |prior| {
            const previous = columns[prior];
            const left = ast.Scalar{ .column = previous.field };
            const right = ast.Scalar{ .column = projection.field };
            if (!same(previous.expression orelse &left, projection.expression orelse &right)) return error.AmbiguousSqlColumn;
        }
        match = index;
    }
    return match;
}

pub fn bindWithInvocation(alloc: Allocator, table: ?catalog.Table, statement: ast.Select, parameters: []?ast.ColumnType, settings: ?*const @import("setting_catalog.zig").View, invocation: ?*@import("parameter_binding.zig").Invocation) !Bound {
    const bind_limits = scalar.BindLimits{ .invocation = invocation };
    if (statement.columns.len == 0) return error.SqlGroupingError;
    var builder: Builder = .{ .alloc = alloc, .groups = statement.group_by, .table = table, .constants = statement.invocation_constants };
    const projection_nodes = try alloc.alloc(*const ast.Scalar, statement.columns.len);
    for (statement.columns, projection_nodes) |projection, *node| node.* = projection.expression orelse try builder.node(.{ .column = projection.field });
    const groups = try alloc.alloc(*const ast.Scalar, statement.group_by.len);
    for (statement.group_by, groups) |group, *out| {
        const projection = try groupingProjection(group, statement.columns, if (table) |*source| source else null);
        out.* = if (projection) |index| projection_nodes[index] else group;
        if (contains(out.*)) return error.SqlGroupingError;
        try builder.arguments.append(alloc, .{ .expression = out.* });
    }
    builder.groups = groups;
    const outputs = try alloc.alloc(*const ast.Scalar, projection_nodes.len);
    for (projection_nodes, outputs) |node, *out| out.* = try builder.rewrite(node);
    const having = if (statement.having) |node| try builder.rewrite(node) else null;
    const order_nodes = try alloc.alloc(*const ast.Scalar, statement.order_by.len);
    for (statement.order_by, order_nodes) |order, *out| {
        var expression = order.expression;
        if (order.position) |position| {
            if (position == 0 or position > projection_nodes.len) return error.UndefinedColumn;
            expression = projection_nodes[position - 1];
        } else if (expression == null) {
            var found: ?usize = null;
            for (statement.columns, 0..) |projection, index| if (std.mem.eql(u8, projection.alias orelse projection.field, order.field)) {
                if (found) |previous| if (!same(projection_nodes[previous], projection_nodes[index])) return error.AmbiguousSqlColumn;
                found = index;
            };
            expression = if (found) |index| projection_nodes[index] else try builder.node(.{ .column = order.field });
        }
        out.* = try builder.rewrite(expression.?);
    }
    // Infer parameter constraints through aggregate result expressions before
    // binding any row-input program. SELECT $1+1, MAX($1) must not depend on
    // projection order or prematurely freeze MAX's argument as unknown/text.
    builder.inference = true;
    const source_columns = if (table) |definition| blk: {
        const result = try alloc.alloc(scalar.Column, definition.columns.len + 1);
        for (definition.columns, result[0..definition.columns.len]) |column, *out| out.* = .{ .name = column.name, .type = column.type, .element_type = column.element_type, .numeric_modifier = column.numeric_modifier, .enum_view = column.enum_view, .domain_view = scalar.domainViewOf(column), .temporal_kind = column.temporal_kind, .nullable = column.nullable };
        result[definition.columns.len] = .{ .name = "_id", .type = .string, .nullable = false };
        break :blk result;
    } else &.{};
    const inference_nodes = try alloc.alloc(*const ast.Scalar, projection_nodes.len);
    for (projection_nodes, inference_nodes) |node, *out| out.* = try builder.rewrite(node);
    const inference_having = if (statement.having) |node| try builder.rewrite(node) else null;
    var inference_pass: usize = 0;
    while (true) : (inference_pass += 1) {
        if (inference_pass > parameters.len + 1) return error.ConflictingSqlParameterTypes;
        var changed = false;
        for (inference_nodes) |node| changed = try scalar.inferParameters(alloc, node, source_columns, parameters, null, bind_limits) or changed;
        for (builder.collections.items) |pending| {
            const call = builder.aggregates.items[pending.index].call;
            if (std.mem.eql(u8, functionName(call.name), "string_agg")) for (pending.arguments) |slot_| {
                changed = try scalar.inferParameters(alloc, builder.arguments.items[slot_].expression.?, source_columns, parameters, .string, bind_limits) or changed;
            };
        }
        for (builder.arguments.items) |argument| changed = try scalar.inferParameters(alloc, argument.expression.?, source_columns, parameters, null, bind_limits) or changed;
        for (builder.filters.items) |slot| if (slot) |index| {
            changed = try scalar.inferParameters(alloc, builder.arguments.items[index].expression.?, source_columns, parameters, .boolean, bind_limits) or changed;
        };
        for (builder.ordered.items) |ordered| if (ordered.original_direct) |direct| {
            const array = try arrayExpressionWithInvocation(alloc, direct, source_columns, parameters, invocation);
            const coerced = try builder.node(.{ .cast = .{ .operand = direct, .type = if (array) .array else .number, .element_type = if (array) .float64 else null } });
            changed = try scalar.inferParameters(alloc, coerced, source_columns, parameters, null, bind_limits) or changed;
        };
        if (inference_having) |node| changed = try scalar.inferParameters(alloc, node, source_columns, parameters, .boolean, bind_limits) or changed;
        if (!changed) break;
    }
    var predicate: ast.Predicate = if (statement.predicate) |node| .{ .scalar = try bound_scalars.predicateScalar(alloc, table, node) } else undefined;
    const input = try bound_scalars.bindWithInvocation(alloc, table, .{ .select = .{ .table = statement.table, .columns = builder.arguments.items, .predicate = if (statement.predicate != null) &predicate else null, .limit = statement.limit, .offset = statement.offset } }, parameters, settings, &.{}, invocation);
    const grouped_width = groups.len + builder.aggregates.items.len;
    const columns = try alloc.alloc(scalar.Column, grouped_width + builder.constants.len);
    for (columns[0..grouped_width], 0..) |*column, index| column.* = .{ .name = try std.fmt.allocPrint(alloc, "$grouped_{d}", .{index}), .type = .string };
    for (builder.constants, columns[grouped_width..], 0..) |name, *column, index| {
        const definition = try (table orelse return error.InvalidSqlBackendResponse).column(name);
        column.* = .{ .name = try std.fmt.allocPrint(alloc, "$constant_{d}", .{index}), .type = definition.type, .element_type = definition.element_type, .numeric_modifier = definition.numeric_modifier, .enum_view = definition.enum_view, .domain_view = scalar.domainViewOf(definition), .temporal_kind = definition.temporal_kind, .nullable = definition.nullable };
    }
    for (columns[0..groups.len], input.projections[0..groups.len]) |*column, program| {
        if (program.?.output_type.kind == .void) return error.SqlUndefinedFunction;
        column.type = program.?.output_type.kind orelse .string;
        column.element_type = program.?.output_type.element_type;
        column.numeric_modifier = program.?.output_type.numeric_modifier;
        column.enum_view = program.?.output_type.enum_view;
        column.domain_view = scalar.domainViewOf(program.?.output_type);
        column.temporal_kind = program.?.output_type.temporal_kind;
    }
    const specs = try alloc.alloc(operators.AggregateSpec, builder.aggregates.items.len);
    for (builder.aggregates.items, builder.inputs.items, specs, columns[groups.len..grouped_width], 0..) |node, index, *spec, *column, aggregate_index| {
        if (collection(node.call)) {
            spec.* = .{ .kind = .count };
            const domain = input.projections[index.?].?.output_type;
            if (node.call.aggregate) |aggregate| {
                column.type = aggregate.output.kind.?;
                column.element_type = aggregate.output.element_type;
                column.temporal_kind = aggregate.output.temporal_kind;
                column.numeric_modifier = aggregate.output.numeric_modifier;
                column.enum_view = aggregate.output.enum_view;
                column.domain_view = scalar.domainViewOf(aggregate.output);
            } else if (std.mem.eql(u8, functionName(node.call.name), "string_agg")) {
                for (builder.collections.items) |item| if (item.index == aggregate_index) for (item.arguments) |slot_| {
                    const type_ = input.projections[slot_].?.output_type.kind;
                    if (type_ != null and type_ != .string) return error.UndefinedSqlFunction;
                };
                column.type = .string;
                column.element_type = .text;
            } else if (std.mem.eql(u8, functionName(node.call.name), "array_agg")) {
                if (domain.kind == null) return error.SqlAmbiguousFunction;
                column.type = .array;
                column.element_type = if (domain.kind == .array) domain.element_type else try scalar.parameterElementType(domain);
            } else {
                const reducer = aggregateKind(node.call.name).?;
                try operators.Aggregate.validate(reducer, domain.kind);
                const result: scalar.Type = switch (reducer) {
                    .count => .{ .kind = .integer, .element_type = .int64 },
                    .sum => operators.Aggregate.sumType(domain),
                    .avg => operators.Aggregate.averageType(domain),
                    .bool_and, .bool_or => .{ .kind = .boolean },
                    else => domain,
                };
                column.type = result.kind orelse .string;
                column.element_type = result.element_type;
                column.temporal_kind = result.temporal_kind;
                column.enum_view = result.enum_view;
                column.domain_view = null;
                column.numeric_modifier = if (reducer == .min or reducer == .max) null else result.numeric_modifier;
            }
            continue;
        }
        const kind = if (node.call.within_group != null) operators.Aggregate.Kind.count else aggregateKind(node.call.name).?;
        const input_type = if (index) |slot| input.projections[slot].?.output_type.kind else null;
        if (input_type == .void and node.call.distinct) return error.SqlUndefinedFunction;
        if (node.call.within_group != null and orderedKind(node.call.name).? == .continuous) if (input_type) |typed| {
            if (typed != .integer and typed != .number) return error.UndefinedSqlFunction;
        };
        try operators.Aggregate.validate(kind, input_type);
        const input_element = if (index) |slot| input.projections[slot].?.output_type.element_type else null;
        spec.* = .{ .kind = kind, .input_type = input_type, .input_element = if ((kind == .sum or kind == .avg) and input_type == .integer) input_element orelse .int64 else input_element, .distinct = node.call.distinct };
        column.type = switch (kind) {
            .count => .integer,
            .avg => .number,
            .bool_and, .bool_or => .boolean,
            .pattern_set => .json,
            .array_agg => .array,
            else => input_type orelse .string,
        };
        // Extrema preserve SQL type identity, but PostgreSQL aggregate result
        // descriptors do not retain the input NUMERIC precision modifier.
        if (column.type == .array or kind == .min or kind == .max) {
            const domain = if (index) |slot| input.projections[slot].?.output_type else scalar.Type{};
            column.element_type = domain.element_type;
            column.temporal_kind = domain.temporal_kind;
            column.enum_view = domain.enum_view;
            column.domain_view = null;
            column.numeric_modifier = if (kind == .min or kind == .max) null else domain.numeric_modifier;
        }
        if (kind == .array_agg and column.element_type == null) column.element_type = switch (input_type orelse .string) {
            .string => .text,
            .uuid => .uuid,
            .integer => .int64,
            .number => .float64,
            .boolean => .boolean,
            .json => .jsonb,
            else => return error.UnsupportedSqlShape,
        };
        if ((kind == .sum or kind == .avg) and input_element == .numeric) column.element_type = .numeric;
        if (kind == .sum or kind == .avg) {
            const domain: scalar.Type = .{ .kind = input_type, .element_type = input_element };
            const output = if (kind == .sum) operators.Aggregate.sumType(domain) else operators.Aggregate.averageType(domain);
            column.type = output.kind orelse .string;
            column.element_type = output.element_type;
        }
        if (node.call.within_group != null) {
            column.type = if (orderedKind(node.call.name).? == .continuous) .number else input_type orelse .string;
            column.element_type = if (index) |slot| input.projections[slot].?.output_type.element_type else null;
            column.temporal_kind = if (index) |slot| input.projections[slot].?.output_type.temporal_kind else null;
        }
    }
    const collection_slots: []?usize = if (builder.collections.items.len == 0) &.{} else try alloc.alloc(?usize, specs.len);
    @memset(collection_slots, null);
    var planning_steps: usize = 1_048_576;
    var collection_rowwise = false;
    const constants_by_slot: []?scalar.Datum = if (builder.collections.items.len == 0) &.{} else try alloc.alloc(?scalar.Datum, input.projections.len);
    @memset(constants_by_slot, null);
    for (input.projections[0..constants_by_slot.len], constants_by_slot) |optional, *constant| if (optional) |*program| {
        var buffer: [8192]u8 = undefined;
        var scratch: std.heap.BufferFirstAllocator = .init(&buffer, alloc);
        var prepared = try @import("immutable_plan.zig").initWithPolicy(scratch.allocator(), program, .{ .steps = planning_steps }, .defer_row_errors);
        defer prepared.deinit();
        planning_steps -|= prepared.evaluator.usedSteps();
        collection_rowwise = collection_rowwise or prepared.nodes[program.root].volatility == .@"volatile";
        if (prepared.constants[program.root]) |known| constant.* = try operators.cloneDatum(alloc, known);
    };
    if (builder.collections.items.len != 0) if (input.predicate) |*program| {
        var buffer: [8192]u8 = undefined;
        var scratch: std.heap.BufferFirstAllocator = .init(&buffer, alloc);
        var prepared = try @import("immutable_plan.zig").initWithPolicy(scratch.allocator(), program, .{ .steps = planning_steps }, .defer_row_errors);
        defer prepared.deinit();
        collection_rowwise = collection_rowwise or prepared.nodes[program.root].volatility == .@"volatile";
    };
    const collection_plans = try alloc.alloc(Collection, builder.collections.items.len);
    for (builder.collections.items, collection_plans, 0..) |pending, *plan, collection_index| {
        collection_slots[pending.index] = collection_index;
        const call = builder.aggregates.items[pending.index].call;
        var normalized_orders: std.ArrayList(CollectionOrder) = .empty;
        const specified = if (call.within_group) |clause| clause.orders.len else 0;
        for (pending.orders, 0..) |original, k| {
            var key = original;
            if (call.distinct and k < specified) {
                const program = input.projections[key.input].?;
                key.input = for (pending.arguments) |slot_| {
                    const argument = input.projections[slot_].?;
                    if (sameProgram(program, program.root, argument, argument.root, 0)) break slot_;
                } else return error.SqlAggregateDistinctOrderMismatch;
            }
            for (normalized_orders.items) |prior| {
                if (prior.input == key.input) break;
            } else try normalized_orders.append(alloc, key);
        }
        const normalized = try normalized_orders.toOwnedSlice(alloc);
        var captures: std.ArrayList(usize) = .empty;
        try captures.appendSlice(alloc, pending.arguments);
        for (normalized) |key| if (std.mem.indexOfScalar(usize, captures.items, key.input) == null) try captures.append(alloc, key.input);
        const domain = input.projections[pending.arguments[0]].?.output_type;
        plan.* = .{ .aggregate_index = pending.index, .kind = if (call.aggregate != null) .user else if (std.mem.eql(u8, functionName(call.name), "string_agg")) .string else if (std.mem.eql(u8, functionName(call.name), "array_agg")) .array else .reduce, .arguments = pending.arguments, .orders = normalized, .captures = try captures.toOwnedSlice(alloc), .distinct = call.distinct, .element_type = columns[groups.len + pending.index].element_type, .input_array = domain.kind == .array, .user = call.aggregate };
        const constants = try alloc.alloc(?scalar.Datum, plan.captures.len);
        @memset(constants, null);
        plan.constants = constants;
        for (plan.captures, constants) |slot_, *constant| constant.* = constants_by_slot[slot_];
        if (plan.kind == .reduce) plan.reducer = .{ .kind = aggregateKind(call.name).?, .input_type = domain.kind, .input_element = domain.element_type };
    }
    const ordered_plans = try alloc.alloc(Ordered, builder.ordered.items.len);
    var class_count: usize = 0;
    for (builder.ordered.items, ordered_plans, 0..) |pending, *plan, position| {
        const call = builder.aggregates.items[pending.index].call;
        const kind = orderedKind(call.name).?;
        var direct_program: ?scalar.Program = null;
        if (pending.direct) |direct| {
            const array = try arrayExpressionWithInvocation(alloc, direct, columns, parameters, invocation);
            const coerced = try builder.node(.{ .cast = .{ .operand = direct, .type = if (array) .array else .number, .element_type = if (array) .float64 else null } });
            _ = try scalar.inferParameters(alloc, coerced, columns, parameters, null, bind_limits);
            direct_program = try scalar.bindWithSettings(alloc, coerced, columns, parameters, bind_limits, settings);
            if (array) {
                const column = &columns[groups.len + pending.index];
                column.element_type = if (kind == .continuous) .float64 else try scalar.parameterElementType(.{ .kind = column.type });
                column.type = .array;
            }
        }
        const slot = builder.inputs.items[pending.index].?;
        const filter = builder.filters.items[pending.index];
        var class: ?usize = null;
        for (ordered_plans[0..position]) |prior| {
            if (!std.meta.eql(prior.order, call.within_group.?.orders[0])) continue;
            if (!@import("typed_kernel.zig").sameProgram(&input.projections[slot].?, &input.projections[prior.input].?)) continue;
            if ((filter == null) != (prior.filter == null)) continue;
            if (filter) |f| if (!@import("typed_kernel.zig").sameProgram(&input.projections[f].?, &input.projections[prior.filter.?].?)) continue;
            class = prior.sort_class;
            break;
        }
        if (class == null) {
            class = class_count;
            class_count += 1;
        }
        plan.* = .{ .aggregate_index = pending.index, .input = slot, .filter = filter, .kind = kind, .order = call.within_group.?.orders[0], .direct = direct_program, .sort_class = class.? };
    }
    var pass: usize = 0;
    while (true) : (pass += 1) {
        if (pass > parameters.len + 1) return error.ConflictingSqlParameterTypes;
        var changed = false;
        for (outputs) |node| changed = try scalar.inferParameters(alloc, node, columns, parameters, null, bind_limits) or changed;
        for (order_nodes) |node| changed = try scalar.inferParameters(alloc, node, columns, parameters, null, bind_limits) or changed;
        if (having) |node| changed = try scalar.inferParameters(alloc, node, columns, parameters, .boolean, bind_limits) or changed;
        if (!changed) break;
    }
    const programs = try alloc.alloc(scalar.Program, outputs.len);
    const names = try alloc.alloc([]const u8, outputs.len);
    for (outputs, programs, statement.columns, names) |node, *program, projection, *name| {
        program.* = try scalar.bindWithSettings(alloc, node, columns, parameters, bind_limits, settings);
        name.* = try alloc.dupe(u8, projection.alias orelse if (projection.field.len != 0) projection.field else if (projection.expression.?.* == .call) functionName(projection.expression.?.call.name) else "?column?");
    }
    const order_outputs = try alloc.alloc(?usize, order_nodes.len);
    for (order_nodes, order_outputs) |node, *slot_| {
        slot_.* = null;
        for (outputs, 0..) |output, index| if (same(node, output)) {
            slot_.* = index;
            break;
        };
    }
    const orders = try alloc.alloc(scalar.Program, order_nodes.len);
    for (order_nodes, orders) |node, *program| {
        program.* = try scalar.bindWithSettings(alloc, node, columns, parameters, bind_limits, settings);
        if (program.output_type.kind == .void) return error.SqlUndefinedFunction;
    }
    const having_program = if (having) |node| try scalar.bindExpectedWithSettings(alloc, node, columns, parameters, .boolean, bind_limits, settings) else null;
    if (having_program) |program| if (program.output_type.kind != null and program.output_type.kind != .boolean) return error.SqlTypeMismatch;
    for (builder.filters.items) |slot| if (slot) |index| {
        const kind = input.projections[index].?.output_type.kind;
        if (kind != null and kind != .boolean) return error.SqlTypeMismatch;
    };
    return .{ .input = input, .group_count = groups.len, .specs = specs, .inputs = try builder.inputs.toOwnedSlice(alloc), .filters = try builder.filters.toOwnedSlice(alloc), .outputs = programs, .names = names, .having = having_program, .orders = orders, .order_outputs = order_outputs, .constant_count = builder.constants.len, .ordered = ordered_plans, .ordered_class_count = class_count, .collections = collection_plans, .collection_slots = collection_slots, .collection_rowwise = collection_rowwise };
}

/// Specialize an immutable grouped binding for a derived consumer's output
/// demand. Slot identities stay stable; unused reducers become cheap counters
/// and unused sorted streams disappear. GROUP BY/HAVING/order still own rows.
pub fn project(alloc: Allocator, source: *const Bound, needed: []const bool) !Bound {
    if (needed.len != source.outputs.len) return error.InvalidSqlBackendResponse;
    if (std.mem.allEqual(bool, needed, true)) return source.*;
    const visible = try alloc.dupe(bool, needed);
    defer alloc.free(visible);
    return projectDemand(alloc, source, visible);
}

/// Complete the planner's mask in place so replay, costing and execution
/// agree on which values the producer materializes for ORDER BY.
pub fn projectDemand(alloc: Allocator, source: *const Bound, visible: []bool) !Bound {
    if (visible.len != source.outputs.len) return error.InvalidSqlBackendResponse;
    for (source.order_outputs) |slot| if (slot) |index| {
        if (index >= visible.len) return error.InvalidSqlBackendResponse;
        visible[index] = true;
    };
    if (std.mem.allEqual(bool, visible, true)) return source.*;
    var result = source.*;
    const used = try alloc.alloc(bool, source.specs.len);
    @memset(used, false);
    const Mark = struct {
        fn program(flags: []bool, groups: usize, program_: *const scalar.Program) void {
            for (program_.required_columns) |ordinal| if (ordinal >= groups and ordinal - groups < flags.len) {
                flags[ordinal - groups] = true;
            };
        }
        fn column(flags: []bool, program_: *const scalar.Program) !void {
            for (program_.required_columns) |column_| {
                if (column_ >= flags.len) return error.InvalidSqlBackendResponse;
                flags[column_] = true;
            }
        }
    };
    for (source.outputs, visible) |*program, live| if (live) Mark.program(used, source.group_count, program);
    for (source.orders) |*program| Mark.program(used, source.group_count, program);
    if (source.having) |*program| Mark.program(used, source.group_count, program);
    const outputs = try alloc.dupe(scalar.Program, source.outputs);
    for (outputs, visible) |*program, live| if (!live) {
        program.* = try program.nullOutput(alloc);
    };
    result.outputs = outputs;
    const specs = try alloc.dupe(operators.AggregateSpec, source.specs);
    const inputs = try alloc.dupe(?usize, source.inputs);
    const filters = try alloc.dupe(?usize, source.filters);
    const projection_used = try alloc.alloc(bool, source.input.projections.len);
    @memset(projection_used, false);
    @memset(projection_used[0..source.group_count], true);
    for (used, 0..) |live, index| {
        if (!live) {
            specs[index] = .{ .kind = .count };
            inputs[index] = null;
            filters[index] = null;
            continue;
        }
        if (inputs[index]) |slot| projection_used[slot] = true;
        if (filters[index]) |slot| projection_used[slot] = true;
    }
    result.specs = specs;
    result.inputs = inputs;
    result.filters = filters;
    const slots = try alloc.alloc(?usize, specs.len);
    @memset(slots, null);
    var collections: std.ArrayList(Collection) = .empty;
    for (source.collections) |collection_| if (used[collection_.aggregate_index]) {
        slots[collection_.aggregate_index] = collections.items.len;
        try collections.append(alloc, collection_);
        for (collection_.captures) |slot| projection_used[slot] = true;
    };
    result.collections = try collections.toOwnedSlice(alloc);
    result.collection_slots = slots;
    var ordered: std.ArrayList(Ordered) = .empty;
    const classes = try alloc.alloc(?usize, source.ordered_class_count);
    @memset(classes, null);
    var class_count: usize = 0;
    for (source.ordered) |entry| if (used[entry.aggregate_index]) {
        var copy = entry;
        if (classes[entry.sort_class] == null) {
            classes[entry.sort_class] = class_count;
            class_count += 1;
        }
        copy.sort_class = classes[entry.sort_class].?;
        try ordered.append(alloc, copy);
        projection_used[entry.input] = true;
    };
    result.ordered = try ordered.toOwnedSlice(alloc);
    result.ordered_class_count = class_count;
    const projections = try alloc.dupe(?scalar.Program, source.input.projections);
    const required = try alloc.alloc(bool, source.input.columns.len);
    @memset(required, false);
    if (source.input.predicate) |*program| try Mark.column(required, program);
    for (source.input.orders) |optional| if (optional) |*program| try Mark.column(required, program);
    for (projections, projection_used) |*optional, live| {
        if (!live) optional.* = null;
        if (optional.*) |*program| try Mark.column(required, program);
    }
    var ordinals: std.ArrayList(u32) = .empty;
    for (required, 0..) |live, index| if (live) try ordinals.append(alloc, @intCast(index));
    result.input.projections = projections;
    result.input.required = try ordinals.toOwnedSlice(alloc);
    return result;
}

test "aggregate binding separates row input from grouped expressions and deduplicates aggregates" {
    var compiled = try @import("compiler.zig").compile(std.testing.allocator, "SELECT 1 AS k, sum(2) + count(*) AS total GROUP BY k HAVING sum(2) > 0 ORDER BY total DESC", .{});
    defer compiled.deinit();
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const bound = try bind(arena.allocator(), null, compiled.statement.select, &.{});
    try std.testing.expectEqual(@as(usize, 1), bound.group_count);
    try std.testing.expectEqual(@as(usize, 2), bound.specs.len);
    try std.testing.expectEqual(@as(usize, 2), bound.input.projections.len);
    try std.testing.expectEqual(@as(usize, 2), bound.outputs.len);
    try std.testing.expectEqual(ast.ColumnType.integer, bound.outputs[1].output_type.kind.?);
    try std.testing.expectEqual(@as(usize, 1), bound.orders.len);
}

test "aggregate binding rejects nested aggregate and ungrouped row references" {
    for ([_][]const u8{ "SELECT sum(count(*))", "SELECT missing, count(*)", "SELECT count()", "SELECT count(*) GROUP BY count(*)" }) |sql| {
        var compiled = try @import("compiler.zig").compile(std.testing.allocator, sql, .{});
        defer compiled.deinit();
        var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
        defer arena.deinit();
        const expected = if (std.mem.eql(u8, sql, "SELECT count()")) error.InvalidSqlParameters else if (std.mem.eql(u8, sql, "SELECT missing, count(*)")) error.UndefinedColumn else error.SqlGroupingError;
        try std.testing.expectError(expected, bind(arena.allocator(), null, compiled.statement.select, &.{}));
    }
}

test "aggregate HAVING binds input expressions while bare sort and group labels resolve outputs" {
    for ([_][]const u8{
        "SELECT lower('OPEN') AS status_key, count(*) AS row_count GROUP BY lower('OPEN') HAVING lower('OPEN') = 'open' ORDER BY status_key",
        "SELECT 1 AS k, count(*) AS row_count GROUP BY k HAVING count(*) > 0 ORDER BY k",
    }) |sql| {
        var compiled = try @import("compiler.zig").compile(std.testing.allocator, sql, .{});
        defer compiled.deinit();
        var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
        defer arena.deinit();
        const bound = try bind(arena.allocator(), null, compiled.statement.select, &.{});
        try std.testing.expect(bound.having != null);
        try std.testing.expectEqual(@as(usize, 1), bound.orders.len);
    }
}

test "aggregate HAVING cannot see even ambiguous output aliases" {
    var compiled = try @import("compiler.zig").compile(std.testing.allocator, "SELECT 1 AS k, 2 AS k, count(*) AS n GROUP BY 1, 2 HAVING k = 1", .{});
    defer compiled.deinit();
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    try std.testing.expectError(error.UndefinedColumn, bind(arena.allocator(), null, compiled.statement.select, &.{}));
}

test "SQL NUMERIC expression identity shares owned literals without merging scales or cast domains" {
    const a = std.testing.allocator;
    for ([_]struct { left: []const u8, right: []const u8, equal: bool }{
        .{ .left = "SUM(1.20)", .right = "SUM(1.20)", .equal = true },
        .{ .left = "SUM(1.20)", .right = "SUM(1.2)", .equal = false },
        .{ .left = "SUM(1.20::numeric)", .right = "SUM(1.20::double precision)", .equal = false },
        .{ .left = "SUM(1.245::numeric(4,2))", .right = "SUM(1.245::numeric(4,2))", .equal = true },
        .{ .left = "SUM(1.245::numeric(4,2))", .right = "SUM(1.245::numeric(4,1))", .equal = false },
        .{ .left = "SUM(1.245::numeric(4,2))", .right = "SUM(1.245::numeric(5,2))", .equal = false },
    }) |case| {
        var left = try @import("compiler.zig").compileScalar(a, case.left, .{});
        defer left.deinit();
        var right = try @import("compiler.zig").compileScalar(a, case.right, .{});
        defer right.deinit();
        try std.testing.expectEqual(case.equal, same(left.expression, right.expression));
    }
}

test "ordered aggregate binding separates grouped direct arguments and shares only compatible input domains" {
    const table: catalog.Table = .{ .id = 1, .physical_name = "t", .schema_version = 1, .columns = &.{
        .{ .name = "x", .path = "x", .type = .integer },
        .{ .name = "g", .path = "g", .type = .number },
        .{ .name = "flag", .path = "flag", .type = .boolean },
    } };
    var compiled = try @import("compiler.zig").compile(std.testing.allocator, "SELECT percentile_cont($1) WITHIN GROUP (ORDER BY x),percentile_disc(0.5) WITHIN GROUP (ORDER BY x),mode() WITHIN GROUP (ORDER BY x),percentile_cont(0.25) WITHIN GROUP (ORDER BY x) FILTER (WHERE flag),percentile_cont(0.75) WITHIN GROUP (ORDER BY x DESC) FROM t", .{});
    defer compiled.deinit();
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    var parameters = [_]?ast.ColumnType{null};
    const bound = try bind(arena.allocator(), table, compiled.statement.select, &parameters);
    try std.testing.expectEqual(ast.ColumnType.number, parameters[0].?);
    try std.testing.expectEqual(@as(usize, 5), bound.ordered.len);
    try std.testing.expectEqual(@as(usize, 4), bound.ordered_class_count);
    // Continuous percentiles narrow to double; discrete and mode retain exact
    // integers. Their sort streams cannot be shared above 2^53.
    try std.testing.expect(bound.ordered[0].sort_class != bound.ordered[1].sort_class);
    try std.testing.expectEqual(bound.ordered[1].sort_class, bound.ordered[2].sort_class);
    try std.testing.expect(bound.ordered[2].direct == null);
    try std.testing.expect(bound.ordered[3].filter != null);
    try std.testing.expect(bound.ordered[4].order.descending);
    try std.testing.expectEqual(ast.ColumnType.number, bound.outputs[0].output_type.kind.?);
    try std.testing.expectEqual(ast.ColumnType.integer, bound.outputs[1].output_type.kind.?);
    for ([_][]const u8{
        "SELECT percentile_cont(x) WITHIN GROUP (ORDER BY x) FROM t GROUP BY g",
        "SELECT percentile_cont(SUM(x)) WITHIN GROUP (ORDER BY x) FROM t GROUP BY g",
        "SELECT percentile_cont(0.5) WITHIN GROUP (ORDER BY SUM(x)) FROM t GROUP BY g",
    }) |sql| {
        var invalid = try @import("compiler.zig").compile(std.testing.allocator, sql, .{});
        defer invalid.deinit();
        try std.testing.expectError(error.SqlGroupingError, bind(arena.allocator(), table, invalid.statement.select, &.{}));
    }
    var grouped = try @import("compiler.zig").compile(std.testing.allocator, "SELECT g,percentile_cont(g/10.0) WITHIN GROUP (ORDER BY x) FROM t GROUP BY g", .{});
    defer grouped.deinit();
    const grouped_bound = try bind(arena.allocator(), table, grouped.statement.select, &.{});
    try std.testing.expectEqualSlices(u32, &.{0}, grouped_bound.ordered[0].direct.?.required_columns);
    var array = try @import("compiler.zig").compile(std.testing.allocator, "SELECT percentile_cont(ARRAY[0.25,NULL,0.75]) WITHIN GROUP (ORDER BY x) FROM t", .{});
    defer array.deinit();
    const array_bound = try bind(arena.allocator(), table, array.statement.select, &.{});
    try std.testing.expectEqual(ast.ColumnType.array, array_bound.outputs[0].output_type.kind.?);
    try std.testing.expectEqual(@import("array/value.zig").ElementType.float64, array_bound.outputs[0].output_type.element_type.?);
}

test {
    _ = @import("collection_aggregate.zig");
}
