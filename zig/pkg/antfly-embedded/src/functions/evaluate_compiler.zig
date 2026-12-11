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

//! Compiles the `evaluate` JSON vocabulary (`compute`, `where`, `order_by`,
//! `aggregations`) onto the shared SQL scalar IR (`sql/ast.zig` `Scalar`), the
//! same IR `select`/`computed` already use. Every named `compute` binding,
//! `where`, each `order_by` expression and each aggregation expression become
//! independent `sql.Program`s; `ai_*` calls inside them are ordinary SQL calls,
//! executed batched through `sql/decision_eval.zig` against a `DecisionProvider`.
//! `evaluate.projection` keeps using the existing `select`-grammar SQL program
//! (`api/field_projection.zig`); its outputs are available here as `seed`
//! dependencies, read from the precomputed per-row object instead of a column.
const std = @import("std");
const ast = @import("../sql/ast.zig");
const sql = @import("../sql/scalar.zig");
const d = @import("decisions.zig");
const Json = d.Json;
const A = std.mem.Allocator;

pub const Dependency = union(enum) { field: []const u8, seed: []const u8, binding: usize };
pub const Binding = struct { name: []const u8, program: sql.Program, dependencies: []const Dependency };
pub const Expr = struct { program: sql.Program, dependencies: []const Dependency };
pub const OrderEntry = struct { expr: Expr, descending: bool };
/// `page` aggregates the returned page (`$hits`) instead of every evaluated
/// candidate (`$candidates`).
pub const AggEntry = struct { name: []const u8, kind: []const u8, expr: Expr, page: bool = false };

pub const Compiled = struct {
    bindings: []const Binding = &.{},
    where: ?Expr = null,
    order_by: []const OrderEntry = &.{},
    aggregations: []const AggEntry = &.{},
    required_fields: []const []const u8 = &.{},
    parameters: []const Json = &.{},
};

fn allowedKeys(obj: std.json.ObjectMap, allowed: []const []const u8) !void {
    for (obj.keys()) |key| {
        var found = false;
        for (allowed) |name| if (std.mem.eql(u8, name, key)) {
            found = true;
            break;
        };
        if (!found) return error.InvalidFunctionExpression;
    }
}

/// Translate SQL bind-time failures onto the evaluate interpreter's existing
/// error vocabulary, so callers (and their tests) see the same errors.
fn mapBindError(err: anyerror) anyerror {
    return switch (err) {
        error.SqlTypeMismatch, error.SqlUndefinedOperator, error.SqlCommonTypeMismatch, error.SqlCannotCoerce => error.FunctionTypeMismatch,
        error.SqlProgramLimitExceeded, error.SqlArrayConcatenationDimensions, error.SqlArrayAppendDimensions, error.SqlResultTooLarge => error.DecisionLimitExceeded,
        error.SqlUndefinedFunction => error.UnknownQueryFunction,
        error.OutOfMemory => error.OutOfMemory,
        else => error.InvalidFunctionExpression,
    };
}

const StaticKind = enum { null_kind, boolean, number, string, json };
const ExprResult = struct { node: *const ast.Scalar, kind: StaticKind, literal: ?Json = null };

const State = struct {
    a: A,
    compute: std.json.ObjectMap,
    seed_names: std.StringHashMapUnmanaged(void),
    binding_index: std.StringArrayHashMapUnmanaged(usize) = .empty,
    visiting: std.StringHashMapUnmanaged(void) = .empty,
    bindings: std.ArrayList(Binding) = .empty,
    parameters: std.ArrayList(Json) = .empty,
    hints: std.ArrayList(?ast.ColumnType) = .empty,
    required_fields: std.StringArrayHashMapUnmanaged(void) = .empty,
    steps: usize = 0,

    fn check(self: *State, depth: usize) !void {
        self.steps += 1;
        if (depth > 64 or self.steps > 8192) return error.DecisionLimitExceeded;
    }

    /// Dependency-ordered compilation, mirroring the old interpreter's
    /// DAG validator: visiting/ready states catch cycles; a binding's own
    /// expression starts at depth 0 regardless of who references it.
    fn compileBindingNamed(self: *State, name: []const u8) anyerror!usize {
        if (self.binding_index.get(name)) |i| return i;
        if (self.visiting.contains(name)) return error.CyclicFunctionBinding;
        try self.visiting.put(self.a, name, {});
        const expr_json = self.compute.get(name).?;
        var compiler: ExprCompiler = .{ .state = self };
        const result = try compiler.expression(expr_json, 0);
        _ = self.visiting.remove(name);
        const program = sql.bind(self.a, result.node, compiler.columns.items, self.hints.items, .{}) catch |err| return mapBindError(err);
        const index = self.bindings.items.len;
        try self.bindings.append(self.a, .{ .name = name, .program = program, .dependencies = compiler.dependencies.items });
        try self.binding_index.put(self.a, name, index);
        return index;
    }
};

fn mapKind(kind: ?ast.ColumnType) StaticKind {
    return switch (kind orelse return .json) {
        .boolean => .boolean,
        .integer, .number => .number,
        .string, .uuid => .string,
        else => .json,
    };
}

const ExprCompiler = struct {
    state: *State,
    columns: std.ArrayList(sql.Column) = .empty,
    dependencies: std.ArrayList(Dependency) = .empty,

    fn node(self: *@This(), value: ast.Scalar) !*const ast.Scalar {
        const out = try self.state.a.create(ast.Scalar);
        out.* = value;
        return out;
    }
    fn addColumn(self: *@This(), dep: Dependency, kind: ?ast.ColumnType, nullable: bool) !*const ast.Scalar {
        const name = try std.fmt.allocPrint(self.state.a, "e${d}", .{self.columns.items.len});
        try self.columns.append(self.state.a, .{ .name = name, .type = kind orelse .json, .nullable = nullable });
        try self.dependencies.append(self.state.a, dep);
        return self.node(.{ .column = name });
    }
    fn jsonParameter(self: *@This(), value: Json) !*const ast.Scalar {
        if (self.state.parameters.items.len >= 1024) return error.DecisionLimitExceeded;
        try self.state.parameters.append(self.state.a, value);
        try self.state.hints.append(self.state.a, .json);
        return self.node(.{ .literal = .{ .parameter = @intCast(self.state.parameters.items.len) } });
    }
    /// Upcast any resolved operand onto the dynamic JSON domain, so it can be
    /// compared against a field/ai_decide/dotted-ref value exactly as the
    /// interpreter's untyped `compare()` did. Literals go through a JSON
    /// parameter (SQL's own json-domain literal coercion mis-parses text);
    /// dynamic typed values (a ref, a call) get an explicit cast.
    fn toJsonDynamic(self: *@This(), result: ExprResult) !*const ast.Scalar {
        if (result.kind == .json or result.kind == .null_kind) return result.node;
        if (result.literal) |lit| return self.jsonParameter(lit);
        return self.node(.{ .cast = .{ .operand = result.node, .type = .json } });
    }
    fn compileComparison(self: *@This(), op: ast.Scalar.Binary, left: ExprResult, right: ExprResult) !ExprResult {
        var ln = left.node;
        var rn = right.node;
        if (left.kind == .json and right.kind != .json and right.kind != .null_kind) {
            rn = try self.toJsonDynamic(right);
        } else if (right.kind == .json and left.kind != .json and left.kind != .null_kind) {
            ln = try self.toJsonDynamic(left);
        }
        return .{ .node = try self.node(.{ .binary = .{ .op = op, .left = ln, .right = rn } }), .kind = .boolean };
    }
    fn literalExpr(self: *@This(), lit: Json) !ExprResult {
        return switch (lit) {
            .null => .{ .node = try self.node(.{ .literal = .null }), .kind = .null_kind, .literal = lit },
            .bool => |v| .{ .node = try self.node(.{ .literal = .{ .boolean = v } }), .kind = .boolean, .literal = lit },
            .integer => |v| .{ .node = try self.node(.{ .literal = .{ .integer = v } }), .kind = .number, .literal = lit },
            .float => |v| .{ .node = try self.node(.{ .literal = .{ .number = v } }), .kind = .number, .literal = lit },
            .number_string => |v| .{ .node = try self.node(.{ .literal = .{ .numeric = v } }), .kind = .number, .literal = lit },
            .string => |v| .{ .node = try self.node(.{ .literal = .{ .string = v } }), .kind = .string, .literal = lit },
            .array, .object => .{ .node = try self.jsonParameter(lit), .kind = .json },
        };
    }
    fn fieldExpr(self: *@This(), field: Json) !ExprResult {
        const path = try d.text(field);
        try self.state.required_fields.put(self.state.a, path, {});
        return .{ .node = try self.addColumn(.{ .field = path }, .json, true), .kind = .json };
    }
    fn refExpr(self: *@This(), ref: Json) !ExprResult {
        const full = try d.text(ref);
        const dot = std.mem.indexOfScalar(u8, full, '.') orelse full.len;
        const prefix = full[0..dot];
        const suffix: ?[]const u8 = if (dot < full.len) full[dot + 1 ..] else null;
        var base: ExprResult = undefined;
        if (self.state.compute.contains(prefix)) {
            const index = try self.state.compileBindingNamed(prefix);
            const output = self.state.bindings.items[index].program.output_type;
            base = .{ .node = try self.addColumn(.{ .binding = index }, output.kind, output.nullable), .kind = mapKind(output.kind) };
        } else if (self.state.seed_names.contains(prefix)) {
            base = .{ .node = try self.addColumn(.{ .seed = prefix }, .json, true), .kind = .json };
        } else return error.UnknownFunctionBinding;
        const path = suffix orelse return base;
        var result = base.node;
        var parts = std.mem.splitScalar(u8, path, '.');
        while (parts.next()) |segment| {
            const key = try self.node(.{ .literal = .{ .string = segment } });
            result = try self.node(.{ .binary = .{ .op = .json_get, .left = result, .right = key } });
        }
        return .{ .node = result, .kind = .json };
    }
    fn namedKeysFor(function: d.Function) []const []const u8 {
        return switch (function) {
            .ai_decide => &.{ "call", "input", "questions", "decider" },
            .ai_probability => &.{ "call", "input", "statement", "decider" },
            .ai_choice, .ai_score => &.{ "call", "input", "instructions", "criteria", "decider" },
        };
    }
    fn isSchemaArg(function: d.Function, i: usize) bool {
        return (function == .ai_decide and i == 1) or ((function == .ai_choice or function == .ai_score) and i == 2);
    }
    /// `decider`/`instructions`/`statement` stay plain string literals.
    /// `questions`/`criteria` carry arbitrary JSON; wrap the serialized text
    /// in a `::json` cast so the bound argument keeps SQL's "statement
    /// constant" property (`ast.Value` has no object/array variant) while
    /// still binding at `.json` kind.
    fn literalFromJson(self: *@This(), value: Json, schema: bool) !*const ast.Scalar {
        if (!schema) {
            const text = try d.text(value);
            return self.node(.{ .literal = .{ .string = text } });
        }
        const serialized = try std.json.Stringify.valueAlloc(self.state.a, value, .{});
        const literal = try self.node(.{ .literal = .{ .string = serialized } });
        return self.node(.{ .cast = .{ .operand = literal, .type = .json } });
    }
    fn literalArg(self: *@This(), raw: Json, schema: bool) !*const ast.Scalar {
        if (raw != .object or raw.object.count() != 1) return error.UnsupportedQueryRequest;
        const literal = raw.object.get("literal") orelse return error.UnsupportedQueryRequest;
        return self.literalFromJson(literal, schema);
    }
    /// Input evidence may be text or JSON (or a call result of those kinds);
    /// a number/boolean input (for example a nested `ai_probability` score)
    /// is not valid evidence, matching the old interpreter's restriction.
    fn checkInputKind(kind: StaticKind) !void {
        if (kind == .boolean or kind == .number) return error.FunctionTypeMismatch;
    }
    fn compileCall(self: *@This(), obj: std.json.ObjectMap, depth: usize) anyerror!ExprResult {
        const name = try d.text(obj.get("call").?);
        const desc = d.descriptor(name) orelse return error.UnknownQueryFunction;
        const args = try self.state.a.alloc(*const ast.Scalar, desc.argument_count);
        var input: ExprResult = undefined;
        if (obj.get("args")) |positional| {
            try allowedKeys(obj, &.{ "call", "args" });
            if (positional != .array or positional.array.items.len != desc.argument_count) return error.InvalidFunctionExpression;
            input = try self.expression(positional.array.items[0], depth + 1);
            args[0] = input.node;
            for (positional.array.items[1..], 1..) |raw, i| args[i] = try self.literalArg(raw, isSchemaArg(desc.function, i));
        } else {
            try allowedKeys(obj, namedKeysFor(desc.function));
            input = try self.expression(obj.get("input") orelse return error.InvalidFunctionExpression, depth + 1);
            args[0] = input.node;
            switch (desc.function) {
                .ai_decide => args[1] = try self.literalFromJson(obj.get("questions") orelse return error.InvalidFunctionExpression, true),
                .ai_probability => args[1] = try self.literalFromJson(obj.get("statement") orelse return error.InvalidFunctionExpression, false),
                .ai_choice, .ai_score => {
                    args[1] = try self.literalFromJson(obj.get("instructions") orelse return error.InvalidFunctionExpression, false);
                    args[2] = try self.literalFromJson(obj.get("criteria") orelse return error.InvalidFunctionExpression, true);
                },
            }
            args[args.len - 1] = try self.literalFromJson(obj.get("decider") orelse return error.InvalidFunctionExpression, false);
        }
        try checkInputKind(input.kind);
        return .{ .node = try self.node(.{ .call = .{ .name = name, .args = args } }), .kind = switch (desc.result) {
            .json => .json,
            .string => .string,
            .number => .number,
        } };
    }
    fn expression(self: *@This(), value: Json, depth: usize) anyerror!ExprResult {
        try self.state.check(depth);
        if (value != .object) return error.InvalidFunctionExpression;
        const obj = value.object;
        if (obj.get("literal")) |lit| {
            if (obj.count() != 1) return error.InvalidFunctionExpression;
            return self.literalExpr(lit);
        }
        if (obj.get("field")) |field| {
            if (obj.count() != 1) return error.InvalidFunctionExpression;
            return self.fieldExpr(field);
        }
        if (obj.get("ref")) |ref| {
            if (obj.count() != 1) return error.InvalidFunctionExpression;
            return self.refExpr(ref);
        }
        if (obj.get("call") == null) return error.InvalidFunctionExpression;
        return self.compileCall(obj, depth);
    }
    fn predicate(self: *@This(), value: Json, depth: usize) anyerror!ExprResult {
        try self.state.check(depth);
        if (value != .object or value.object.count() != 1) return error.InvalidFunctionExpression;
        const op = value.object.keys()[0];
        const args = value.object.values()[0];
        if (std.mem.eql(u8, op, "not")) {
            const inner = try self.predicate(args, depth + 1);
            return .{ .node = try self.node(.{ .unary = .{ .op = .not, .operand = inner.node } }), .kind = .boolean };
        }
        if (std.mem.eql(u8, op, "is_null")) {
            const inner = try self.expression(args, depth + 1);
            return .{ .node = try self.node(.{ .unary = .{ .op = .is_null, .operand = inner.node } }), .kind = .boolean };
        }
        if (args != .array) return error.InvalidFunctionExpression;
        if (std.mem.eql(u8, op, "and") or std.mem.eql(u8, op, "or")) {
            const is_and = std.mem.eql(u8, op, "and");
            if (args.array.items.len == 0) return .{ .node = try self.node(.{ .literal = .{ .boolean = is_and } }), .kind = .boolean };
            var acc = try self.predicate(args.array.items[0], depth + 1);
            for (args.array.items[1..]) |item| {
                const next = try self.predicate(item, depth + 1);
                acc = .{ .node = try self.node(.{ .binary = .{ .op = if (is_and) .@"and" else .@"or", .left = acc.node, .right = next.node } }), .kind = .boolean };
            }
            return acc;
        }
        if (args.array.items.len != 2) return error.InvalidFunctionExpression;
        const binop: ast.Scalar.Binary = if (std.mem.eql(u8, op, "eq")) .eq else if (std.mem.eql(u8, op, "neq")) .neq else if (std.mem.eql(u8, op, "lt")) .lt else if (std.mem.eql(u8, op, "lte")) .lte else if (std.mem.eql(u8, op, "gt")) .gt else if (std.mem.eql(u8, op, "gte")) .gte else return error.InvalidFunctionExpression;
        const left = try self.expression(args.array.items[0], depth + 1);
        const right = try self.expression(args.array.items[1], depth + 1);
        return self.compileComparison(binop, left, right);
    }
};

/// `raw` is the already-shape-checked `evaluate` root object (see
/// `expressions.zig` `Plan.parse`, which validates top-level keys, scope and
/// limits before calling here). `projection_names` are `evaluate.projection`'s
/// keys: they bind here as `seed` dependencies, read from the precomputed
/// per-row object field_projection separately evaluates.
pub fn compile(a: A, root: std.json.ObjectMap, projection_names: []const []const u8) !Compiled {
    var seed_names: std.StringHashMapUnmanaged(void) = .empty;
    for (projection_names) |name| try seed_names.put(a, name, {});
    const compute = if (root.get("compute")) |value| try d.object(value) else std.json.ObjectMap.empty;
    var state: State = .{ .a = a, .compute = compute, .seed_names = seed_names };
    for (compute.keys()) |name| _ = try state.compileBindingNamed(name);

    var where: ?Expr = null;
    if (root.get("where")) |value| {
        var compiler: ExprCompiler = .{ .state = &state };
        const result = try compiler.predicate(value, 0);
        const program = sql.bind(a, result.node, compiler.columns.items, state.hints.items, .{}) catch |err| return mapBindError(err);
        where = .{ .program = program, .dependencies = compiler.dependencies.items };
    }

    var order_list: std.ArrayList(OrderEntry) = .empty;
    if (root.get("order_by")) |orders| {
        if (orders != .array or orders.array.items.len > 16) return error.InvalidFunctionExpression;
        for (orders.array.items) |item| {
            const obj = try d.object(item);
            try allowedKeys(obj, &.{ "expression", "descending" });
            var compiler: ExprCompiler = .{ .state = &state };
            const result = try compiler.expression(obj.get("expression") orelse return error.InvalidFunctionExpression, 0);
            const descending = if (obj.get("descending")) |value| (if (value == .bool) value.bool else return error.InvalidFunctionExpression) else false;
            const program = sql.bind(a, result.node, compiler.columns.items, state.hints.items, .{}) catch |err| return mapBindError(err);
            try order_list.append(a, .{ .expr = .{ .program = program, .dependencies = compiler.dependencies.items }, .descending = descending });
        }
    }

    var agg_list: std.ArrayList(AggEntry) = .empty;
    if (root.get("aggregations")) |aggregations| {
        const obj = try d.object(aggregations);
        var it = obj.iterator();
        while (it.next()) |entry| {
            const spec = try d.object(entry.value_ptr.*);
            try allowedKeys(spec, &.{ "type", "expression", "scope" });
            const kind = try d.text(spec.get("type") orelse return error.InvalidFunctionExpression);
            const kinds = [_][]const u8{ "terms", "avg", "sum", "count", "min", "max" };
            for (kinds) |known| {
                if (std.mem.eql(u8, kind, known)) break;
            } else return error.InvalidFunctionExpression;
            const page = if (spec.get("scope")) |scope| blk: {
                const name = try d.text(scope);
                if (std.mem.eql(u8, name, "hits")) break :blk true;
                if (std.mem.eql(u8, name, "candidates")) break :blk false;
                return error.InvalidFunctionExpression;
            } else false;
            var compiler: ExprCompiler = .{ .state = &state };
            const result = try compiler.expression(spec.get("expression") orelse return error.InvalidFunctionExpression, 0);
            const program = sql.bind(a, result.node, compiler.columns.items, state.hints.items, .{}) catch |err| return mapBindError(err);
            try agg_list.append(a, .{ .name = entry.key_ptr.*, .kind = kind, .expr = .{ .program = program, .dependencies = compiler.dependencies.items }, .page = page });
        }
    }

    return .{
        .bindings = state.bindings.items,
        .where = where,
        .order_by = order_list.items,
        .aggregations = agg_list.items,
        .required_fields = state.required_fields.keys(),
        .parameters = state.parameters.items,
    };
}

/// Walk every compiled program's instructions (including untaken AND/OR
/// branches, since this is a flat compile-time pass, not row evaluation) and
/// preflight every `ai_*` call against the provider, exactly as the
/// hand-written interpreter's validator did.
pub fn validateProviders(a: A, compiled: Compiled, provider: d.DecisionProvider) !void {
    const decision_eval = @import("../sql/decision_eval.zig");
    for (compiled.bindings) |binding| try decision_eval.validate(a, provider, &binding.program, compiled.parameters);
    if (compiled.where) |value| try decision_eval.validate(a, provider, &value.program, compiled.parameters);
    for (compiled.order_by) |order| try decision_eval.validate(a, provider, &order.expr.program, compiled.parameters);
    for (compiled.aggregations) |agg| try decision_eval.validate(a, provider, &agg.expr.program, compiled.parameters);
}
