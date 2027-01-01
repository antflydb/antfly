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

//! Optional access preparation over an authorized bound predicate. No reader,
//! readiness proof, filter removal or source-SQL rebinding belongs here.
const std = @import("std");
const scalar = @import("scalar.zig");
const catalog = @import("catalog.zig");
const native = @import("../storage/relational_index.zig");
const Budget = @import("memory_budget.zig");
const Allocator = std.mem.Allocator;
const Comparison = @import("ast.zig").Comparison;
/// A statement-local comparison on a public text column. Its operand came
/// directly from the query or its parameter frame, never from a stored row.
pub const JoinTerm = struct {
    column: []const u8,
    op: Comparison,
    key: []const u8,
    /// An additional necessary restriction, carried with the lower endpoint
    /// so it follows exactly the same public equality edges as the span.
    alternatives: []const []const u8 = &.{},
};
pub const Control = struct {
    include_conditions: bool = false,
    /// Applies to every owner in a managed statement, including native ones.
    public_operands_only: bool = false,
    /// Optional planner scratch owned by the same region as the access facts.
    join_terms: ?*std.ArrayList(JoinTerm) = null,
    null_extended_columns: []const bool = &.{},
    ptr: ?*anyopaque = null,
    checkpoint: ?*const fn (?*anyopaque) anyerror!void = null,
    clock_values: ?*const @import("statement_clock.zig").Frame = null,
};
const State = struct {
    control: Control,
    failure: ?anyerror = null,
    fn poll(raw: ?*anyopaque) !void {
        const self: *@This() = @ptrCast(@alignCast(raw.?));
        if (self.control.checkpoint) |check| check(self.control.ptr) catch |err| {
            self.failure = err;
            return err;
        };
    }
    fn optional(self: State, err: anyerror, budget: *Budget) !void {
        if (self.failure) |failure| return failure;
        if (err == error.OutOfMemory) {
            if (budget.isExhausted()) return;
            return err;
        }
        switch (err) {
            error.SqlMutableIndexExpression, error.RelationalIndexColumnNotFound, error.InvalidRelationalExpression, error.InvalidRelationalExpressionType, error.RelationalExpressionBudgetExceeded => return,
            else => {},
        }
        const code = @import("errors.zig").describe(err).code;
        if (std.mem.startsWith(u8, code, "22") or std.mem.eql(u8, code, "0A000") or std.mem.eql(u8, code, "54000")) return;
        return err;
    }
};

fn child(flags: []const bool, index: u32, before: usize) !bool {
    if (index >= before or index >= flags.len) return error.InvalidSqlProgram;
    return flags[index];
}

fn classify(a: Allocator, program: *const scalar.Program) ![]const bool {
    const flags = try a.alloc(bool, program.instructions.len);
    for (program.instructions, flags, 0..) |instruction, *flag, index| flag.* = switch (instruction.operation) {
        .literal, .parameter => true,
        .column => false,
        .unary => |part| try child(flags, part.operand, index),
        .cast => |part| try child(flags, part.operand, index),
        .binary => |part| (try child(flags, part.left, index)) and (try child(flags, part.right, index)),
        .call => |part| pure: {
            if (part.function.volatility() != .immutable) break :pure false;
            for (part.args) |arg| if (!try child(flags, arg, index)) break :pure false;
            break :pure true;
        },
        .case_when => |part| pure: {
            for (part.branches) |branch| if (!try child(flags, branch.condition, index) or !try child(flags, branch.value, index)) break :pure false;
            break :pure if (part.otherwise) |otherwise| try child(flags, otherwise, index) else true;
        },
        .in_list => |part| pure: {
            if (!try child(flags, part.operand, index)) break :pure false;
            for (part.values) |value| if (!try child(flags, value, index)) break :pure false;
            break :pure true;
        },
    };
    return flags;
}

pub const Prepared = struct {
    /// Every leaf produced either a direct public condition or an
    /// exact primary interval. Only the bind that installed both may
    /// use this result to stop materialization early.
    complete_public_conditions: bool = false,
    primary_interval: bool = false,
    equalities: []const native.ExpressionEqualityHint = &.{},
    conditions: []const catalog.Condition = &.{},
    primary_key: ?[]const u8 = null,
};

pub fn canonicalElement(kind: @import("ast.zig").ColumnType, element: ?@import("array/value.zig").ElementType) ?@import("array/value.zig").ElementType {
    return scalar.columnElementType(kind, element) orelse switch (kind) {
        .string => .text,
        .boolean => .boolean,
        .json => .jsonb,
        .uuid => .uuid,
        else => null,
    };
}

fn nullableDependencies(a: Allocator, program: *const scalar.Program, columns: []const bool) ![]const bool {
    if (columns.len == 0) return &.{};
    const flags = try a.alloc(bool, program.instructions.len);
    for (program.instructions, flags, 0..) |instruction, *flag, index| flag.* = switch (instruction.operation) {
        .literal, .parameter => false,
        .column => |ordinal| if (ordinal < columns.len) columns[ordinal] else return error.InvalidSqlProgram,
        .unary => |part| try child(flags, part.operand, index),
        .cast => |part| try child(flags, part.operand, index),
        .binary => |part| (try child(flags, part.left, index)) or (try child(flags, part.right, index)),
        .call => |part| any: {
            for (part.args) |arg| if (try child(flags, arg, index)) break :any true;
            break :any false;
        },
        .case_when => |part| any: {
            for (part.branches) |branch| if (try child(flags, branch.condition, index) or try child(flags, branch.value, index)) break :any true;
            break :any if (part.otherwise) |otherwise| try child(flags, otherwise, index) else false;
        },
        .in_list => |part| any: {
            if (try child(flags, part.operand, index)) break :any true;
            for (part.values) |value| if (try child(flags, value, index)) break :any true;
            break :any false;
        },
    };
    return flags;
}

const Preparation = struct {
    output: Allocator,
    backing: Allocator,
    table: catalog.Table,
    columns: []const scalar.Column,
    schema: ?@import("../storage/schema.zig").TableSchema,
    program: *const scalar.Program,
    parameters: []const std.json.Value,
    constants: []const bool,
    nullable: []const bool,
    state: State,
    complete_public_conditions: bool = true,
    primary_intervals: usize = 0,
    hints: std.ArrayList(native.ExpressionEqualityHint) = .empty,
    conditions: std.ArrayList(catalog.Condition) = .empty,
    primary_key: ?[]const u8 = null,

    fn limits(self: *@This()) scalar.EvalLimits {
        return .{ .output_bytes = @import("../storage/db/relational/indexes/limits.zig").max_stored_key_bytes, .clock_values = self.state.control.clock_values, .checkpoint = State.poll, .checkpoint_context = &self.state, .regex_checkpoint = State.poll, .regex_context = &self.state };
    }
    fn rejectsNull(self: *@This(), a: Allocator, root: u32, key_root: u32) !bool {
        if (self.nullable.len == 0 or !self.nullable[key_root]) return true;
        const cells = try a.alloc(scalar.Datum, self.columns.len);
        @memset(cells, .{});
        var selected = self.program.*;
        selected.root = root;
        selected.output_type = self.program.instructions[root].type;
        const result = try selected.evaluate(a, cells, self.parameters, self.limits());
        return result.sql_null or (result.value == .bool and !result.value.bool);
    }
    fn directColumn(self: *@This(), root: u32) ?catalog.Column {
        const instruction = self.program.instructions[root];
        if (instruction.operation != .column or instruction.operation.column >= self.columns.len) return null;
        const name = self.columns[instruction.operation.column].name;
        if (name.len == 0) return null;
        const column = self.table.column(name) catch return null;
        // A managed read uses document-shaped rows. Only _id and the owner's
        // public, stored scalar columns can participate in range admission.
        if (self.table.isManagedPrivateColumn(column)) return null;
        if (self.table.managed_relational != null and (std.mem.eql(u8, column.name, "_version") or column.type == .number)) return null;
        if (column.type != instruction.type.kind or canonicalElement(column.type, column.element_type) != canonicalElement(column.type, instruction.type.element_type) or !scalar.NumericModifier.eql(column.numeric_modifier, instruction.type.numeric_modifier)) return null;
        return switch (column.type) {
            .integer, .number, .boolean => column,
            .string => if (column.element_type == null or column.element_type == .text) column else null,
            else => null,
        };
    }

    fn losslessIntegerCast(source: scalar.Type, target: scalar.Type) bool {
        if (source.kind != .integer or target.kind != .integer) return false;
        const from = canonicalElement(.integer, source.element_type) orelse return false;
        const to = canonicalElement(.integer, target.element_type) orelse return false;
        const casts = @import("builtin_cast.zig");
        return casts.integral(from) and casts.integral(to) and (casts.commonNumeric(from, to) catch return false) == to;
    }

    fn explicitOperand(self: *const @This(), root: u32) bool {
        const value = self.program.instructions[root];
        switch (value.operation) {
            .literal, .parameter => return true,
            .cast => |cast| {
                // Only identity text/boolean casts and lossless integer promotion
                // preserve a public input. Never unwrap computed operands.
                if (cast.operand >= root or cast.domain_check or cast.domain_source or
                    cast.enum_view != null or cast.numeric_modifier != null or
                    value.type.kind != cast.type or value.type.domain_binding != null or
                    value.type.enum_view != null or value.type.enum_reference != null or
                    canonicalElement(cast.type, value.type.element_type) != canonicalElement(cast.type, cast.element_type)) return false;
                const source = self.program.instructions[cast.operand];
                if ((source.operation != .parameter and source.operation != .literal) or
                    source.type.domain_binding != null or source.type.enum_view != null or source.type.enum_reference != null) return false;
                return losslessIntegerCast(source.type, value.type) or
                    (cast.type == .boolean and canonicalElement(.boolean, cast.element_type) == .boolean and
                        source.type.kind == .boolean and canonicalElement(.boolean, source.type.element_type) == .boolean) or
                    (cast.type == .string and canonicalElement(.string, cast.element_type) == .text and
                        source.type.kind == .string and canonicalElement(.string, source.type.element_type) == .text);
            },
            else => return false,
        }
    }

    fn joinComparison(op: catalog.Condition.Op) Comparison {
        return switch (op) {
            inline .eq, .lt, .lte, .gt, .gte => |tag| @field(Comparison, @tagName(tag)),
            else => unreachable,
        };
    }

    fn key(self: *@This(), root: u32, key_root: u32, value_root: u32, op: catalog.Condition.Op) !void {
        if (key_root >= self.constants.len or value_root >= self.constants.len) return error.InvalidSqlProgram;
        if (self.constants[key_root] or !self.constants[value_root]) return;
        const direct = if (self.state.control.include_conditions and self.conditions.items.len < 256) self.directColumn(key_root) else null;
        if (direct == null and (self.schema == null or op != .eq or self.hints.items.len == 256)) return;
        // Never export a computed result (e.g. a decryption function) as
        // an operand to any owner in a managed join. Check before evaluating
        // the value, including for expression-index and primary-key hints.
        const explicit = self.explicitOperand(value_root);
        if (!explicit and (self.table.managed_relational != null or self.state.control.public_operands_only)) return;
        if (direct) |column| if (std.mem.eql(u8, column.name, "_id")) {
            if (self.primary_key != null or op == .neq) return;
            if (op != .eq and (!explicit or self.state.control.join_terms == null)) return;
        };
        try State.poll(&self.state);
        var budget: Budget = .{ .backing = self.backing, .limit = temporaryLimit(self.backing) };
        var scratch = std.heap.ArenaAllocator.init(budget.allocator());
        defer scratch.deinit();
        const a = scratch.allocator();
        var identity: ?native.ExpressionKeyIdentity = null;
        if (direct == null) {
            identity = @import("schema_expression.zig").indexInstructionIdentity(a, self.program, key_root, self.columns, self.schema.?, .{ .bytes = budget.limit, .steps = 65_536, .checkpoint = State.poll, .checkpoint_context = &self.state }) catch |err| {
                try self.state.optional(err, &budget);
                return;
            };
            const matches = found: {
                for (self.table.index_definitions) |definition| for (definition.keys) |candidate| {
                    if (candidate.expression != null and try candidate.matchesEquality(identity.?, null)) break :found true;
                };
                break :found false;
            };
            if (!matches) return;
        }
        const type_ = self.program.instructions[key_root].type;
        const source_type = self.program.instructions[value_root].type;
        if (type_.kind != source_type.kind or type_.kind == null or canonicalElement(type_.kind.?, type_.element_type) != canonicalElement(source_type.kind.?, source_type.element_type)) {
            const unknown_text_literal = type_.kind == .string and source_type.kind == .string and source_type.element_type == null and self.program.instructions[value_root].operation == .literal;
            const integral_widening = losslessIntegerCast(source_type, type_);
            if (!unknown_text_literal and !integral_widening and !(type_.kind == .number and type_.element_type == .numeric and source_type.kind == .integer)) return;
        }
        if (!(self.rejectsNull(a, root, key_root) catch |err| {
            try self.state.optional(err, &budget);
            return;
        })) return;
        const value = self.program.evaluateInstructionWithLimits(a, value_root, self.parameters, self.limits()) catch |err| {
            try self.state.optional(err, &budget);
            return;
        };
        if (value.sql_null) return;
        const converted = (if (type_.enum_view != null) @import("describe.zig").coerceDatumTyped(a, value, type_) else @import("describe.zig").assignDatum(a, value, source_type.element_type, type_.kind.?, type_.element_type, self.limits())) catch |err| {
            try self.state.optional(err, &budget);
            return;
        };
        const wire = if (converted.numeric) |number| numeric: {
            var work: @import("numeric/value.zig").Context = .{ .alloc = a, .max_output_bytes = self.limits().output_bytes, .checkpoint = State.poll, .ptr = &self.state };
            break :numeric std.json.Value{ .string = @import("numeric/value.zig").format(&work, number.*) catch |err| {
                try self.state.optional(err, &budget);
                return;
            } };
        } else if (converted.enumeration()) |atom| std.json.Value{ .string = atom.text } else converted.value;
        if (wire == .string and wire.string.len > self.limits().output_bytes) return;
        if (self.table.managed_relational != null and wire == .string) {
            // Use the primary key limit for text hints too. Even 256 fully
            // escaped operands then fit the managed range request budget.
            if (wire.string.len > 1024 or !std.unicode.utf8ValidateSlice(wire.string)) return;
            if (wire.string.len != 0 and wire.string[0] == 0) return;
        }
        if (wire == .float and !std.math.isFinite(wire.float)) return;
        if (converted.temporal() != null or converted.range() != null or converted.array != null or converted.patterns() != null) return;
        try State.poll(&self.state);
        const owned = try @import("../storage/typed_json.zig").clone(self.output, wire);
        if (direct) |column| {
            // A native condition may contain a computed constant. Preserve
            // provenance here, before conditions and primary keys lose it.
            if (self.state.control.join_terms) |terms| {
                if (terms.items.len < 256 and explicit and op != .neq and column.type == .string and
                    owned == .string and validJoinKey(owned.string))
                {
                    try terms.append(self.output, .{ .column = column.name, .op = joinComparison(op), .key = owned.string });
                    if (op != .eq and std.mem.eql(u8, column.name, "_id")) self.primary_intervals += 1;
                }
            }
            if (std.mem.eql(u8, column.name, "_id")) {
                if (op != .eq or owned != .string or owned.string.len == 0 or !std.unicode.utf8ValidateSlice(owned.string)) return;
                self.primary_key = owned.string;
            } else try self.conditions.append(self.output, .{ .column = column.name, .op = op, .value = owned });
        } else {
            try self.hints.append(self.output, .{ .identity = identity.?, .value = owned });
        }
    }

    fn validJoinKey(text: []const u8) bool {
        return text.len != 0 and text.len <= 1024 and
            std.mem.indexOfScalar(u8, text, 0) == null and std.unicode.utf8ValidateSlice(text);
    }

    const max_join_alternatives = catalog.Scan.max_managed_primary_keys;

    fn sortedAlternatives(self: *@This(), keys: [][]const u8) ![]const []const u8 {
        // SQL terms outlive this evaluation's temporary parameter storage.
        const distinct = catalog.Scan.ManagedPrimaryBounds.sortedAlternatives(keys);
        const result = try self.output.alloc([]const u8, distinct.len);
        for (result, distinct) |*slot, item| slot.* = try self.output.dupe(u8, item);
        return result;
    }

    const JoinEquality = struct { operand: u32, value: u32 };

    // A true conjunction requires both operands. Look only through AND
    // nodes for a necessary public equality, never through NOT or another
    // disjunction. Leave all guards (including protected ones) in SQL.
    fn requiredEquality(self: *@This(), branch: u32, operand: ?u32, scratch: []u32, budget: *usize) !?JoinEquality {
        const instructions = self.program.instructions;
        scratch[0] = branch;
        var remaining: usize = 1;
        while (remaining != 0) {
            remaining -= 1;
            const current = scratch[remaining];
            const operation = instructions[current].operation;
            if (operation != .binary) continue;
            const part = operation.binary;
            if (part.left >= current or part.right >= current) return error.InvalidSqlProgram;
            if (part.op == .@"and") {
                if (budget.* == 0 or remaining + 2 > scratch.len) return null;
                budget.* -= 1;
                try State.poll(&self.state);
                scratch[remaining] = part.right;
                scratch[remaining + 1] = part.left;
                remaining += 2;
                continue;
            }
            if (part.op != .eq) continue;
            const key_root = if (instructions[part.left].operation == .column) part.left else part.right;
            if (instructions[key_root].operation != .column) continue;
            const value = if (key_root == part.left) part.right else part.left;
            if (!self.explicitOperand(value)) continue;
            if (operand) |first| {
                if (instructions[first].operation.column != instructions[key_root].operation.column) continue;
            } else {
                const column = self.directColumn(key_root) orelse continue;
                if (column.type != .string or column.domain_view != null or column.enum_view != null) continue;
            }
            return .{ .operand = key_root, .value = value };
        }
        return null;
    }

    // Every OR branch must imply an equality on the same bound ordinal.
    // Equal names on two aliases do not count.
    fn joinDisjunction(self: *@This(), root: u32) !void {
        const terms = self.state.control.join_terms orelse return;
        if (terms.items.len > 254) return;
        const instructions = self.program.instructions;
        var pending: [max_join_alternatives]u32 = undefined;
        var values: [max_join_alternatives]u32 = undefined;
        var operand: ?u32 = null;
        var guard_budget: usize = max_join_alternatives;
        var count: usize = 0;
        var remaining: usize = 1;
        pending[0] = root;
        while (remaining != 0) {
            try State.poll(&self.state);
            remaining -= 1;
            const current = pending[remaining];
            const operation = instructions[current].operation;
            if (operation != .binary) return;
            const part = operation.binary;
            if (part.left >= current or part.right >= current) return error.InvalidSqlProgram;
            if (part.op == .@"or") {
                // Every pending subtree contributes at least one alternative.
                if (count + remaining + 2 > values.len) return;
                pending[remaining] = part.right;
                pending[remaining + 1] = part.left;
                remaining += 2;
                continue;
            }
            // Reuse the just-popped slot and free tail of the pending
            // stack. Exhaustion discards the whole span before publication.
            const term = try self.requiredEquality(current, operand, pending[remaining..], &guard_budget) orelse return;
            operand = term.operand;
            values[count] = term.value;
            count += 1;
        }
        try self.joinSpan(root, operand orelse return, values[0..count], .alternatives);
    }

    // Never evaluate a row-dependent expression for a remote range hint.
    // Keep typed invocation values and checkpoint errors on the same path
    // for pattern text, slice widths and field positions.
    fn joinArgument(self: *@This(), root: u32, item: u32, temporary: Allocator, budget: *Budget, comptime kind: @import("ast.zig").ColumnType) !?scalar.Datum {
        try State.poll(&self.state);
        if (item >= root) return error.InvalidSqlProgram;
        if (!self.explicitOperand(item)) return null;
        const type_ = self.program.instructions[item].type;
        if (type_.domain_binding != null or type_.enum_view != null or type_.enum_reference != null) return null;
        if (type_.kind != null and type_.kind != kind) return null;
        if (kind == .string and type_.kind != null and canonicalElement(.string, type_.element_type) != .text) return null;
        const value = self.program.evaluateInstructionWithLimits(temporary, item, self.parameters, self.limits()) catch |err| {
            try self.state.optional(err, budget);
            return null;
        };
        // A SQL NULL is distinct from an unsupported operand in an IN list.
        if (!value.sql_null) switch (kind) {
            .integer => if (value.value != .integer) return null,
            .string => if (value.value != .string) return null,
            else => @compileError("unsupported join argument"),
        };
        return value;
    }

    fn joinInteger(self: *@This(), root: u32, item: u32, temporary: Allocator, budget: *Budget) !?i64 {
        const value = (try self.joinArgument(root, item, temporary, budget, .integer)) orelse return null;
        if (value.sql_null) return null;
        return value.value.integer;
    }

    const JoinMatch = union(enum) {
        alternatives,
        starts_with,
        like,
        escaped: u32,
        position: u32,
        component: struct { delimiter: u32, field: u32 },
        slice: struct { start: ?u32 = null, width: u32, comparison: Comparison },
    };

    // A comparison on the first part of a public column implies a bound on
    // the original column, even if the joined managed key is on another scan.
    // Never evaluate the function or transfer a computed join key.
    fn joinPrefixComparison(self: *@This(), root: u32, operand: u32, value: u32, comparison: Comparison) !void {
        if (operand >= root or value >= root) return error.InvalidSqlProgram;
        const op = self.program.instructions[operand].operation;
        if (op != .call or op.call.routine != null) return;
        const args = op.call.args;
        const match: JoinMatch = switch (op.call.function) {
            .left => if (args.len == 2) .{ .slice = .{ .width = args[1], .comparison = comparison } } else return,
            .substring => if (args.len == 3) .{ .slice = .{ .start = args[1], .width = args[2], .comparison = comparison } } else return,
            .split_part => if (args.len == 3 and comparison == .eq) .{ .component = .{ .delimiter = args[1], .field = args[2] } } else return,
            .strpos => if (args.len == 2 and comparison == .eq) .{ .position = value } else return,
            else => return,
        };
        for (args) |arg| if (arg >= operand) return error.InvalidSqlProgram;
        const text = if (match == .position) args[1] else value;
        return self.joinSpan(root, args[0], &.{text}, match);
    }

    // All admitted predicates reject NULL, including outer-join padding.
    // Only explicit public text can contribute a point or prefix.
    // Keep gaps, pattern suffixes and SQL three-valued logic in the residual.
    fn joinSpan(self: *@This(), root: u32, operand: u32, values: []const u32, match: JoinMatch) !void {
        const terms = self.state.control.join_terms orelse return;
        if (values.len == 0 or values.len > max_join_alternatives or terms.items.len > 254) return;
        if (match != .alternatives and values.len != 1) return error.InvalidSqlProgram;
        if (operand >= root) return error.InvalidSqlProgram;
        const column = self.directColumn(operand) orelse return;
        if (column.type != .string or column.domain_view != null or column.enum_view != null) return;

        var budget: Budget = .{ .backing = self.backing, .limit = temporaryLimit(self.backing) };
        var scratch = std.heap.ArenaAllocator.init(budget.allocator());
        defer scratch.deinit();
        var span: ?struct { low: []const u8, high: []const u8 } = null;
        var alternatives: [max_join_alternatives][]const u8 = undefined;
        var count: usize = 0;
        for (values) |item| {
            const value = (try self.joinArgument(root, item, scratch.allocator(), &budget, .string)) orelse return;
            if (value.sql_null) continue;
            if (!validJoinKey(value.value.string)) return;
            // Plain text comparison in the scalar executor is bytewise.
            const key_ = value.value.string;
            if (match == .alternatives) {
                alternatives[count] = key_;
                count += 1;
            }
            if (span) |*keys| {
                if (std.mem.order(u8, key_, keys.low) == .lt) keys.low = key_;
                if (std.mem.order(u8, key_, keys.high) == .gt) keys.high = key_;
            } else span = .{ .low = key_, .high = key_ };
        }
        var keys = span orelse return;
        const a = scratch.allocator();
        const prefix = switch (match) {
            .alternatives => false,
            .starts_with, .like, .escaped => true,
            .position => |position| blk: {
                if ((try self.joinInteger(root, position, a, &budget)) != 1) return;
                break :blk true;
            },
            .component => |component| blk: {
                if ((try self.joinInteger(root, component.field, a, &budget)) != 1) return;
                const delimiter = (try self.joinArgument(root, component.delimiter, a, &budget, .string)) orelse return;
                if (delimiter.sql_null) return;
                // split_part(text, '', 1) is the identity.
                break :blk delimiter.value.string.len != 0;
            },
            .slice => |slice| blk: {
                if (slice.start) |start| if ((try self.joinInteger(root, start, a, &budget)) != 1) return;
                const width = (try self.joinInteger(root, slice.width, a, &budget)) orelse return;
                if (width <= 0 or width > std.math.maxInt(i32)) return;
                const characters = std.unicode.utf8CountCodepoints(keys.low) catch return;
                if (characters > width) return;
                // A shorter result means the input ended inside the slice.
                // For < and >= the original key is already the endpoint.
                break :blk characters == width and slice.comparison != .lt and slice.comparison != .gte;
            },
        };
        var inclusive = true;
        if (prefix) {
            const escape: ?[]const u8 = switch (match) {
                .alternatives => unreachable,
                .starts_with, .position, .component, .slice => null,
                .like => "\\",
                .escaped => |index| blk: {
                    const value = (try self.joinArgument(root, index, scratch.allocator(), &budget, .string)) orelse return;
                    if (value.sql_null) return;
                    break :blk value.value.string;
                },
            };
            const bounds = catalog.Scan.ManagedPrimaryBounds.fromPrefix(scratch.allocator(), keys.low, escape) catch |err| {
                try self.state.optional(err, &budget);
                return;
            };
            keys.low = (bounds.lower orelse return).key;
            const upper = bounds.upper orelse return;
            keys.high = upper.key;
            inclusive = upper.inclusive;
        }
        try State.poll(&self.state);
        if (match == .slice and match.slice.comparison != .eq) {
            // A full-width slice includes every extension of its prefix.
            // Shift > and <= to the successor. Shorter comparisons already
            // use the same order as a comparison against the entire key.
            const comparison = match.slice.comparison;
            try terms.append(self.output, .{
                .column = column.name,
                .op = if (!prefix) comparison else if (comparison == .gt) .gte else .lt,
                .key = try self.output.dupe(u8, if (prefix) keys.high else keys.low),
            });
            return;
        }
        const low = try self.output.dupe(u8, keys.low);
        if (inclusive and std.mem.eql(u8, low, keys.high)) {
            try terms.append(self.output, .{ .column = column.name, .op = .eq, .key = low });
        } else {
            const high = try self.output.dupe(u8, keys.high);
            const sparse = if (count > 1) try self.sortedAlternatives(alternatives[0..count]) else &.{};
            try terms.appendSlice(self.output, &.{
                .{ .column = column.name, .op = .gte, .key = low, .alternatives = sparse },
                .{ .column = column.name, .op = if (inclusive) .lte else .lt, .key = high },
            });
        }
    }

    fn walk(self: *@This(), root: u32, depth: usize) !void {
        if (depth >= 128 or root >= self.program.instructions.len) return error.InvalidSqlProgram;
        try State.poll(&self.state);
        const instruction = self.program.instructions[root];
        if (instruction.operation == .binary and instruction.operation.binary.op == .@"and") {
            try self.walk(instruction.operation.binary.left, depth + 1);
            return self.walk(instruction.operation.binary.right, depth + 1);
        }
        const before = self.conditions.items.len;
        const intervals = self.primary_intervals;
        try self.prepareLeaf(root);
        // Only these comparisons can fully discharge a SQL WHERE leaf.
        // Hints from OR, prefix and IN terms may include additional rows.
        const exact_form = switch (instruction.operation) {
            .column => instruction.type.kind == .boolean,
            .unary => |part| switch (part.op) {
                .is_null, .is_not_null, .is_true, .is_false, .not => true,
                else => false,
            },
            .binary => |part| switch (part.op) {
                .eq, .neq, .lt, .lte, .gt, .gte => true,
                else => false,
            },
            else => false,
        };
        const added = self.conditions.items.len - before + (self.primary_intervals - intervals);
        if (!exact_form or added != 1)
            self.complete_public_conditions = false;
    }

    fn prepareLeaf(self: *@This(), root: u32) !void {
        const instruction = self.program.instructions[root];
        if (instruction.operation == .column and instruction.type.kind == .boolean and self.state.control.include_conditions and self.conditions.items.len < 256) {
            if (self.directColumn(root)) |column| try self.conditions.append(self.output, .{ .column = column.name, .op = .eq, .value = .{ .bool = true } });
            return;
        }
        if (instruction.operation == .unary and self.state.control.include_conditions and self.conditions.items.len < 256) {
            const part = instruction.operation.unary;
            if ((part.op == .not or part.op == .is_true or part.op == .is_false) and self.program.instructions[part.operand].type.kind == .boolean) {
                if (self.directColumn(part.operand)) |column| try self.conditions.append(self.output, .{ .column = column.name, .op = .eq, .value = .{ .bool = part.op == .is_true } });
                return;
            }
            if (part.op != .is_null and part.op != .is_not_null) return;
            if (self.directColumn(part.operand)) |column| {
                if (std.mem.eql(u8, column.name, "_id")) return;
                if (part.op == .is_null and self.nullable.len != 0 and self.nullable[part.operand]) return;
                try self.conditions.append(self.output, .{ .column = column.name, .op = if (part.op == .is_null) .is_null else .is_not_null });
            }
            return;
        }
        if (instruction.operation == .in_list) {
            const list = instruction.operation.in_list;
            if (!list.negated) try self.joinSpan(root, list.operand, list.values, .alternatives);
            return;
        }
        if (instruction.operation == .call) {
            const call = instruction.operation.call;
            if (call.routine != null) return;
            if (call.function == .starts_with and call.args.len == 2)
                return self.joinSpan(root, call.args[0], call.args[1..2], .starts_with);
            if (call.function != .@"$like_escape" or call.args.len != 4) return;
            if (call.args[3] >= root) return error.InvalidSqlProgram;
            // The fourth argument distinguishes LIKE from ILIKE.
            const mode = self.program.instructions[call.args[3]].operation;
            if (mode != .literal or mode.literal != .bool or mode.literal.bool) return;
            return self.joinSpan(root, call.args[0], call.args[1..2], .{ .escaped = call.args[2] });
        }
        if (instruction.operation != .binary) return;
        const binary = instruction.operation.binary;
        if (binary.op == .like) return self.joinSpan(root, binary.left, &.{binary.right}, .like);
        if (binary.op == .@"or") return self.joinDisjunction(root);
        const op: catalog.Condition.Op = switch (binary.op) {
            .eq => .eq,
            .neq => .neq,
            .lt => .lt,
            .lte => .lte,
            .gt => .gt,
            .gte => .gte,
            else => return,
        };
        const reverse: catalog.Condition.Op = switch (op) {
            .lt => .gt,
            .lte => .gte,
            .gt => .lt,
            .gte => .lte,
            else => op,
        };
        if (op != .neq and self.state.control.join_terms != null) {
            try self.joinPrefixComparison(root, binary.left, binary.right, joinComparison(op));
            try self.joinPrefixComparison(root, binary.right, binary.left, joinComparison(reverse));
        }
        try self.key(root, binary.left, binary.right, op);
        try self.key(root, binary.right, binary.left, reverse);
    }
};

pub fn supportsConditions(table: catalog.Table) bool {
    return table.external_base_source == null and (table.storage_mode == .relational or table.managed_relational != null);
}

/// Caller supplies an authorized canonical ordinal layout and keeps the entire
/// SQL residual. This prepares access facts, never readiness or range proofs.
pub fn prepareAccess(output: Allocator, temporary: Allocator, table: catalog.Table, program: *const scalar.Program, columns: []const scalar.Column, parameters: []const std.json.Value, control: Control) !Prepared {
    if (!supportsConditions(table)) return .{};
    if (table.managed_relational != null and !control.include_conditions) return .{};
    if (control.null_extended_columns.len != 0 and control.null_extended_columns.len != columns.len) return error.InvalidSqlProgram;
    var has_expression = false;
    for (table.index_definitions) |definition| for (definition.keys) |key_| {
        if (key_.expression != null) has_expression = true;
    };
    if (!has_expression and !control.include_conditions) return .{};
    var state: State = .{ .control = control };
    try State.poll(&state);
    var memory: Budget = .{ .backing = temporary, .limit = temporaryLimit(temporary) };
    var scratch = std.heap.ArenaAllocator.init(memory.allocator());
    defer scratch.deinit();
    // The managed owner accepts primary keys and direct public conditions,
    // never an expression-index schema or native expression equality hints.
    const schema = if (table.managed_relational != null) null else table.expressionSchemaLeaky(scratch.allocator()) catch |err| {
        try state.optional(err, &memory);
        return .{};
    };
    const constants = classify(scratch.allocator(), program) catch |err| {
        try state.optional(err, &memory);
        return .{};
    };
    const nullable = nullableDependencies(scratch.allocator(), program, control.null_extended_columns) catch |err| {
        try state.optional(err, &memory);
        return .{};
    };
    var preparation: Preparation = .{ .output = output, .backing = temporary, .table = table, .columns = columns, .schema = schema, .program = program, .parameters = parameters, .constants = constants, .nullable = nullable, .state = state };
    try preparation.walk(program.root, 0);
    return .{
        .complete_public_conditions = table.managed_relational != null and
            control.public_operands_only and preparation.complete_public_conditions and
            (preparation.conditions.items.len != 0 or preparation.primary_intervals != 0) and preparation.primary_key == null,
        .primary_interval = preparation.primary_intervals != 0,
        .equalities = try preparation.hints.toOwnedSlice(output),
        .conditions = try preparation.conditions.toOwnedSlice(output),
        .primary_key = preparation.primary_key,
    };
}

pub fn prepareEqualities(output: Allocator, temporary: Allocator, table: catalog.Table, program: *const scalar.Program, columns: []const scalar.Column, parameters: []const std.json.Value, control: Control) ![]const native.ExpressionEqualityHint {
    return (try prepareAccess(output, temporary, table, program, columns, parameters, control)).equalities;
}

fn temporaryLimit(backing: Allocator) usize {
    return @min(1024 * 1024, if (Budget.headroom(backing)) |available| available / 4 else 1024 * 1024);
}

test "SQL expression access prepares immutable equalities without evaluating unrelated errors" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const owned = arena.allocator();
    const columns = [_]scalar.Column{.{ .name = "email", .type = .string, .element_type = .text }};
    var table: catalog.Table = .{ .id = 1, .physical_name = "items", .schema_version = 1, .columns = &.{.{ .name = "email", .path = "email", .type = .string, .element_type = .text }} };
    var key_: catalog.IndexDefinition.Key = .{ .column = "", .expression = try std.json.parseFromSliceLeaky(std.json.Value, owned,
        \\{"op":"lower_ascii","args":[{"op":"column","column":"email"}]}
    , .{}), .result_type = .string, .collation = "C", .direction = .desc, .nulls = .first };
    key_.identity = try key_.bindIdentity(owned, try table.expressionSchemaLeaky(owned));
    const keys = [_]catalog.IndexDefinition.Key{key_};
    table.index_definitions = &.{.{ .name = "email_lower", .keys = &keys, .include_columns = &.{}, .where = &.{} }};
    for ([_][]const u8{
        "lower(email) = 'owner' AND 1/0 = 0",
        "'owner' = lower(email)",
        "lower(email) = upper('owner')",
        "upper(email) = 'owner'",
        "lower(email) = CAST(1/0 AS TEXT)",
        "lower(email) = CAST(now() AS TEXT)",
        "lower(email) = 'owner' OR lower(email) = 'other'",
    }, [_]usize{ 1, 1, 1, 0, 0, 0, 0 }, 0..) |sql, count, index| {
        var parsed = try @import("compiler.zig").compileScalar(a, sql, .{});
        defer parsed.deinit();
        var program = try scalar.bindExpected(a, parsed.expression, &columns, &.{}, .boolean, .{});
        defer program.deinit();
        const root = program.root;
        const instructions = program.instructions.len;
        const hints = try prepareEqualities(owned, a, table, &program, &columns, &.{}, .{});
        try std.testing.expectEqual(count, hints.len);
        if (count != 0) {
            try std.testing.expectEqualStrings(if (index == 2) "OWNER" else "owner", hints[0].value.string);
            try std.testing.expectEqualDeep(key_.identity.?, hints[0].identity);
            try std.testing.expect(!hints[0].fold_ascii);
        }
        try std.testing.expectEqual(root, program.root);
        try std.testing.expectEqual(instructions, program.instructions.len);
    }
    var parsed = try @import("compiler.zig").compileScalar(a, "lower(email) = 'owner'", .{});
    defer parsed.deinit();
    var program = try scalar.bindExpected(a, parsed.expression, &columns, &.{}, .boolean, .{});
    defer program.deinit();
    var tiny: Budget = .{ .backing = a, .limit = 256 };
    var no_output = std.heap.FixedBufferAllocator.init(&.{});
    try std.testing.expectEqual(@as(usize, 0), (try prepareEqualities(no_output.allocator(), tiny.allocator(), table, &program, &columns, &.{}, .{})).len);
    try std.testing.expect(!tiny.isExhausted());
    try std.testing.expectEqual(@as(usize, 0), tiny.live);
    const Faults = struct {
        fn run(backing: Allocator, input: catalog.Table, predicate: *const scalar.Program, bound_columns: []const scalar.Column) !void {
            // Force every growth through an allocation cut: in-place resize
            // availability otherwise depends on the debug heap's address.
            var vtable = backing.vtable.*;
            vtable.resize = Allocator.noResize;
            vtable.remap = Allocator.noRemap;
            const deterministic: Allocator = .{ .ptr = backing.ptr, .vtable = &vtable };
            var result = std.heap.ArenaAllocator.init(deterministic);
            defer result.deinit();
            const hints = try prepareEqualities(result.allocator(), deterministic, input, predicate, bound_columns, &.{}, .{});
            try std.testing.expectEqual(@as(usize, 1), hints.len);
        }
        fn cancel(_: ?*anyopaque) !void {
            return error.SqlQueryCanceled;
        }
    };
    try std.testing.expectError(error.SqlQueryCanceled, prepareEqualities(owned, a, table, &program, &columns, &.{}, .{ .checkpoint = Faults.cancel }));
    try std.testing.checkAllAllocationFailures(a, Faults.run, .{ table, &program, @as([]const scalar.Column, &columns) });
}

test "SQL relation access bounds equality alternatives and cancels before publishing a partial span" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const owned = arena.allocator();
    const columns = [_]scalar.Column{
        .{ .name = "item", .type = .string, .element_type = .text },
        .{ .name = "other", .type = .string, .element_type = .text },
    };
    const table: catalog.Table = .{ .id = 1, .physical_name = "items", .schema_version = 1, .columns = &.{
        .{ .name = "item", .path = "item", .type = .string, .element_type = .text },
        .{ .name = "other", .path = "other", .type = .string, .element_type = .text },
    } };
    // Only bytewise text predicates reach this planner. A future predicate
    // collation must be checked explicitly before admitting a bytewise span.
    const compiler = @import("compiler.zig");
    try std.testing.expectError(error.InvalidSqlSyntax, compiler.compileScalar(a, "item='Z' OR item='a' COLLATE \"de_DE\"", .{}));
    var balanced: []const u8 = "item='a'";
    for (0..8) |_| balanced = try std.fmt.allocPrint(owned, "({s} OR {s})", .{ balanced, balanced });
    const oversized = try std.fmt.allocPrint(owned, "{s} OR item='z'", .{balanced});
    var guards: []const u8 = "other>'a'";
    for (0..8) |_| guards = try std.fmt.allocPrint(owned, "({s} AND {s})", .{ guards, guards });
    const over_budget = try std.fmt.allocPrint(owned, "item='a' OR ({s} AND other>'b' AND item='z')", .{guards});
    for ([_][]const u8{ balanced, oversized, over_budget, "item='a' OR other='z'", "item='a' OR item=other" }, 0..) |source, i| {
        var parsed = try compiler.compileScalar(a, source, .{});
        defer parsed.deinit();
        var program = try scalar.bindExpected(a, parsed.expression, &columns, &.{}, .boolean, .{});
        defer program.deinit();
        var terms: std.ArrayList(JoinTerm) = .empty;
        const control: Control = .{ .include_conditions = true, .join_terms = &terms };
        const prepared = try prepareAccess(owned, a, table, &program, &columns, &.{}, control);
        try std.testing.expect(prepared.primary_key == null and prepared.conditions.len == 0);
        if (i != 0) {
            try std.testing.expectEqual(0, terms.items.len);
            continue;
        }
        try std.testing.expectEqual(1, terms.items.len);
        try std.testing.expect(terms.items[0].op == .eq);
        try std.testing.expectEqualStrings("a", terms.items[0].key);
        terms.clearRetainingCapacity();
        var tiny: Budget = .{ .backing = a, .limit = 256 };
        var no_output = std.heap.FixedBufferAllocator.init(&.{});
        _ = try prepareAccess(no_output.allocator(), tiny.allocator(), table, &program, &columns, &.{}, control);
        try std.testing.expect(!tiny.isExhausted() and tiny.live == 0 and terms.items.len == 0);
        const Cancel = struct {
            polls: usize = 0,
            fn check(raw: ?*anyopaque) !void {
                const self: *@This() = @ptrCast(@alignCast(raw.?));
                self.polls += 1;
                if (self.polls == 64) return error.SqlQueryCanceled;
            }
        };
        var cancel: Cancel = .{};
        var canceled = control;
        canceled.ptr = &cancel;
        canceled.checkpoint = Cancel.check;
        try std.testing.expectError(error.SqlQueryCanceled, prepareAccess(owned, a, table, &program, &columns, &.{}, canceled));
        try std.testing.expectEqual(0, terms.items.len);
    }
}

test "SQL relation access cancels public prefix planning before publishing either bound" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const owned = arena.allocator();
    const columns = [_]scalar.Column{.{ .name = "item", .type = .string, .element_type = .text }};
    const table: catalog.Table = .{
        .id = 1,
        .physical_name = "items",
        .schema_version = 1,
        .storage_mode = .document,
        .managed_relational = .{ .policy_id = @splat(1), .generation = 1, .catalog_epoch = 1 },
        .columns = &.{.{ .name = "item", .path = "item", .type = .string, .element_type = .text }},
    };
    var parsed = try @import("compiler.zig").compileScalar(a, "substring(item, 1, 2)='ab'", .{});
    defer parsed.deinit();
    var program = try scalar.bindExpected(a, parsed.expression, &columns, &.{}, .boolean, .{});
    defer program.deinit();
    const Cancel = struct {
        polls: usize = 0,
        stop: usize = 0,

        fn check(raw: ?*anyopaque) !void {
            const self: *@This() = @ptrCast(@alignCast(raw.?));
            self.polls += 1;
            if (self.polls == self.stop) return error.SqlQueryCanceled;
        }
    };
    var terms: std.ArrayList(JoinTerm) = .empty;
    var cancel: Cancel = .{};
    const control: Control = .{ .include_conditions = true, .join_terms = &terms, .ptr = &cancel, .checkpoint = Cancel.check };
    _ = try prepareAccess(owned, a, table, &program, &columns, &.{}, control);
    try std.testing.expectEqual(2, terms.items.len);
    const polls = cancel.polls;
    try std.testing.expect(polls > 0);
    terms.clearRetainingCapacity();
    for (1..polls + 1) |cut| {
        cancel = .{ .stop = cut };
        try std.testing.expectError(error.SqlQueryCanceled, prepareAccess(owned, a, table, &program, &columns, &.{}, control));
        try std.testing.expectEqual(0, terms.items.len);
    }
}
