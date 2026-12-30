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

//! SQL binding and reads and writes through the enrolled relational owner.
const std = @import("std");
const local = @import("antfly_local_sources");
const catalog = local.sql_catalog;
const domain = local.system_catalog_domain;
const Adapter = @import("execution.zig").Adapter;
const A = std.mem.Allocator;
const birth = @import("../../../metadata/managed_table_birth.zig");
const PointRouteRequest = birth.PointRouteRequest;
const ManagedOperation = local.storage_managed_operation;
const protected = local.storage_lite_protected_documents;
const row_log = @import("../../../data/managed_row_log.zig");
const range_wire = @import("../../managed_range_operations.zig");

/// The SQL binder inspects the inner read before it replaces the output
/// with QUERY PLAN. Keep write plans outside the managed read path.
pub fn explainsSelect(statement: local.sql_ast.Statement) bool {
    return statement == .explain and statement.explain.statement.* == .select;
}

/// The grant collector borrows one validated SELECT. Keep the lexical
/// source for a single aliased table as well as joins. Only actual joins
/// require cross-owner equality and peer resolution.
pub const ReadRequirements = struct {
    source: ?*const local.sql_ast.Relation = null,
    projections: []const local.sql_ast.Projection = &.{},
    order: []const local.sql_ast.Order = &.{},
    having: ?*const local.sql_ast.Scalar = null,
    group_keys: []const *const local.sql_ast.Scalar = &.{},
    distinct_keys: ?[]const *const local.sql_ast.Scalar = null,
    predicate: ?*const local.sql_ast.Predicate = null,

    pub fn joinSource(self: *const ReadRequirements) ?*const local.sql_ast.Relation {
        const source = self.source orelse return null;
        return if (source.* == .join) source else null;
    }
};

/// Resolve direct, aliased and joined reads through the same bounded
/// grammar. Clear the previous selection even when admission declines.
fn configureRead(root: *Adapter, outer: local.sql_ast.Statement) bool {
    root.managed_read = .{};
    const statement = if (explainsSelect(outer)) outer.explain.statement.* else outer;
    if (!directRead(statement)) return false;
    const select = statement.select;
    root.managed_read = .{
        .source = select.source,
        .projections = select.columns,
        .order = select.order_by,
        .having = select.having,
        .group_keys = select.group_by,
        .distinct_keys = select.distinct,
        .predicate = select.predicate,
    };
    return true;
}

pub fn configurePlaintextRead(root: *Adapter, statement: local.sql_ast.Statement) void {
    _ = configureRead(root, statement);
}

/// Blocking plans and EXPLAIN use the same inputs as the streaming path.
/// A direct point read still needs a cursor which retains its authority.
pub fn configureMaterializedRead(root: *Adapter, statement: local.sql_ast.Statement) void {
    if (explainsSelect(statement) or (statement == .select and
        (statement.select.source != null or statement.select.count_all or statement.select.having != null or
            statement.select.distinct != null or statement.select.group_by.len != 0 or
            hasAggregate(statement.select.columns) or hasExpressionOrder(statement.select.order_by))))
        return configurePlaintextRead(root, statement);
    root.managed_read = .{};
}

// GROUP BY and DISTINCT ON can consume hidden input keys. Admit direct
// references, positions and bounded predicates before aggregate lowering.
fn directKeys(keys: []const *const local.sql_ast.Scalar) bool {
    for (keys) |key| switch (key.*) {
        .column => {},
        .literal => |value| if (value != .integer) return false,
        .binary, .unary, .case_when, .in_list, .call, .cast => ScalarInputs.visit(null, key, false, 32) catch return false,
    };
    return true;
}

// Use the same bounded walk at admission and when collecting private
// inputs. An aggregate FILTER sees the input row, never another aggregate.
const ScalarInputs = struct {
    // Approve row functions here, but let the SQL binder own their
    // arity, including optional slice and trim operands.
    // Resolve a name in its length bucket on each eligibility and grant
    // walk. Keep the allowlist closed when the SQL engine grows new calls.
    const row_functions = std.StaticStringMap(local.sql_scalar.Function).initComptime(.{
        .{ "$array", .@"$array" },
        .{ "$array_pattern_quantified", .@"$array_pattern_quantified" },
        .{ "$array_quantified", .@"$array_quantified" },
        .{ "$array_subscript", .@"$array_subscript" },
        .{ "$like_escape", .@"$like_escape" },
        .{ "abs", .abs },
        .{ "armor", .armor },
        .{ "array_append", .array_append },
        .{ "array_cat", .array_cat },
        .{ "array_length", .array_length },
        .{ "array_lower", .array_lower },
        .{ "array_ndims", .array_ndims },
        .{ "array_position", .array_position },
        .{ "array_positions", .array_positions },
        .{ "array_prepend", .array_prepend },
        .{ "array_remove", .array_remove },
        .{ "array_replace", .array_replace },
        .{ "array_to_string", .array_to_string },
        .{ "array_upper", .array_upper },
        .{ "ascii", .ascii },
        .{ "bit_count", .bit_count },
        .{ "bit_length", .bit_length },
        .{ "btrim", .trim },
        .{ "cardinality", .cardinality },
        .{ "ceil", .ceil },
        .{ "ceiling", .ceil },
        .{ "char_length", .length },
        .{ "character_length", .length },
        .{ "chr", .chr },
        .{ "coalesce", .coalesce },
        .{ "concat", .concat },
        .{ "concat_ws", .concat_ws },
        .{ "convert", .convert },
        .{ "convert_from", .convert_from },
        .{ "convert_to", .convert_to },
        .{ "cosine_similarity", .cosine_similarity },
        .{ "dearmor", .dearmor },
        .{ "decode", .decode },
        .{ "decrypt", .decrypt },
        .{ "decrypt_iv", .decrypt_iv },
        .{ "difference", .difference },
        .{ "digest", .digest },
        .{ "encode", .encode },
        .{ "encrypt", .encrypt },
        .{ "encrypt_iv", .encrypt_iv },
        .{ "floor", .floor },
        .{ "get_bit", .get_bit },
        .{ "get_byte", .get_byte },
        .{ "greatest", .greatest },
        .{ "hmac", .hmac },
        .{ "initcap", .initcap },
        .{ "jsonb_array_length", .jsonb_array_length },
        .{ "jsonb_build_object", .jsonb_build_object },
        .{ "jsonb_exists", .jsonb_exists },
        .{ "jsonb_exists_all", .jsonb_exists_all },
        .{ "jsonb_exists_any", .jsonb_exists_any },
        .{ "jsonb_extract_path", .jsonb_extract_path },
        .{ "jsonb_extract_path_text", .jsonb_extract_path_text },
        .{ "jsonb_set", .jsonb_set },
        .{ "jsonb_typeof", .jsonb_typeof },
        .{ "least", .least },
        .{ "left", .left },
        .{ "length", .length },
        .{ "lower", .lower },
        .{ "lpad", .lpad },
        .{ "ltrim", .ltrim },
        .{ "mod", .mod },
        .{ "nullif", .nullif },
        .{ "octet_length", .octet_length },
        .{ "overlay", .overlay },
        .{ "pg_catalog\x00bit_count", .bit_count },
        .{ "pg_catalog\x00convert", .convert },
        .{ "pg_catalog\x00get_bit", .get_bit },
        .{ "pg_catalog\x00get_byte", .get_byte },
        .{ "pg_catalog\x00set_bit", .set_bit },
        .{ "pg_catalog\x00set_byte", .set_byte },
        .{ "pg_catalog\x00sha224", .sha224 },
        .{ "pg_catalog\x00sha256", .sha256 },
        .{ "pg_catalog\x00sha384", .sha384 },
        .{ "pg_catalog\x00sha512", .sha512 },
        .{ "pgp_key_id", .pgp_key_id },
        .{ "pgp_sym_decrypt", .pgp_sym_decrypt },
        .{ "pgp_sym_decrypt_bytea", .pgp_sym_decrypt_bytea },
        .{ "position", .strpos },
        .{ "power", .power },
        .{ "regexp_count", .regexp_count },
        .{ "regexp_instr", .regexp_instr },
        .{ "regexp_like", .regexp_like },
        .{ "regexp_replace", .regexp_replace },
        .{ "regexp_substr", .regexp_substr },
        .{ "repeat", .repeat },
        .{ "replace", .replace },
        .{ "reverse", .reverse },
        .{ "right", .right },
        .{ "round", .round },
        .{ "rpad", .rpad },
        .{ "rtrim", .rtrim },
        .{ "set_bit", .set_bit },
        .{ "set_byte", .set_byte },
        .{ "sha224", .sha224 },
        .{ "sha256", .sha256 },
        .{ "sha384", .sha384 },
        .{ "sha512", .sha512 },
        .{ "sign", .sign },
        .{ "soundex", .soundex },
        .{ "split_part", .split_part },
        .{ "sqrt", .sqrt },
        .{ "starts_with", .starts_with },
        .{ "string_to_array", .string_to_array },
        .{ "strpos", .strpos },
        .{ "substr", .substring },
        .{ "substring", .substring },
        .{ "term_coverage", .term_coverage },
        .{ "to_jsonb", .to_jsonb },
        .{ "translate", .translate },
        .{ "trim", .trim },
        .{ "trunc", .trunc },
        .{ "upper", .upper },
    });

    fn rowFunction(name: []const u8) ?local.sql_scalar.Function {
        return row_functions.get(name);
    }

    source: ?*const local.sql_ast.Relation,
    target: domain.Target,
    names: []const []const u8,
    selected: *PrivateColumns,
    scope: GrantScope = .all,

    // SQL lowers simple filters to Predicate and keeps column comparisons
    // as Scalar. Validate the same branches that collect decrypt grants,
    // including operands hidden behind short-circuiting and negation.
    fn visitFilter(inputs: ?ScalarInputs, predicate: *const local.sql_ast.Predicate, depth: usize) error{Forbidden}!void {
        if (depth == 0) return error.Forbidden;
        switch (predicate.*) {
            inline .comparison, .is_null => |condition| if (inputs) |binding| {
                selectInputKey(binding, condition.field);
            },
            .conjunction, .disjunction => |pair| {
                try visitFilter(inputs, pair.left, depth - 1);
                try visitFilter(inputs, pair.right, depth - 1);
            },
            .negation => |child| try visitFilter(inputs, child, depth - 1),
            .scalar => |expr| try visit(inputs, expr, false, depth),
        }
    }

    // Randomized value encryption belongs only at the outermost output
    // boundary. Its operands still use the closed, replayable row grammar.
    fn outputCipher(expr: *const local.sql_ast.Scalar) ?local.sql_scalar.Function {
        if (expr.* != .call) return null;
        inline for (.{ .pgp_sym_encrypt, .pgp_sym_encrypt_bytea, .pgp_pub_encrypt, .pgp_pub_encrypt_bytea }) |function| {
            if (std.mem.eql(u8, expr.call.name, @tagName(function))) return function;
        }
        return null;
    }

    fn scalarCall(call: @FieldType(local.sql_ast.Scalar, "call"), function: local.sql_scalar.Function) bool {
        if (call.operator or call.aggregate != null or call.window != null or call.subquery != null or
            call.within_group != null or call.star or call.distinct or call.filter != null) return false;
        local.sql_scalar.validateFunctionArity(function, call.args.len) catch return false;
        return true;
    }

    fn visitOutput(inputs: ?ScalarInputs, expr: *const local.sql_ast.Scalar) error{Forbidden}!void {
        const function = outputCipher(expr) orelse return visitProjection(inputs, expr);
        const call = expr.call;
        if (!scalarCall(call, function)) return error.Forbidden;
        for (call.args) |arg| try visit(inputs, arg, false, 31);
    }

    // Match the aggregate binder's scalar rewrite. An aggregate may sit
    // beneath deterministic expressions in a result, HAVING or ORDER BY.
    // Its input, ordering and FILTER are always evaluated on source rows.
    fn visitProjection(inputs: ?ScalarInputs, expr: *const local.sql_ast.Scalar) error{Forbidden}!void {
        switch (expr.*) {
            .call, .binary, .unary, .case_when, .in_list, .cast => try visit(inputs, expr, true, 32),
            else => return error.Forbidden,
        }
    }

    // Key classification and grant collection walk exactly the same allowed
    // expressions. Only grant collection can populate a private field mask.
    fn visit(inputs: anytype, node: *const local.sql_ast.Scalar, allow_aggregate: bool, depth: usize) error{Forbidden}!void {
        if (depth == 0) return error.Forbidden;
        switch (node.*) {
            // The binder checks the conversion domain. A cast can reveal
            // every input of its operand, including hidden filter and join
            // columns. Named or user-supplied coercions need separate grants.
            .cast => |cast| {
                if (cast.named_type != null or cast.domain_view != null or cast.enum_view != null or cast.temporal_kind != null)
                    return error.Forbidden;
                if (cast.numeric_modifier != null and cast.type != .number) return error.Forbidden;
                if (cast.element_type) |element| {
                    if (cast.type != local.sql_ast.scalarTypeOf(element)) return error.Forbidden;
                }
                switch (cast.type) {
                    .json, .string, .bytea, .integer, .number, .boolean, .uuid => try visit(inputs, cast.operand, allow_aggregate, depth - 1),
                    else => return error.Forbidden,
                }
            },
            .literal => {},
            .column => |field| {
                if (comptime @TypeOf(inputs) == *JoinOperand) {
                    try inputs.observe(field);
                } else if (@as(?ScalarInputs, inputs)) |binding| {
                    selectInputKey(binding, field);
                }
            },
            .binary => |pair| switch (pair.op) {
                // Arithmetic can expose private comparisons through public
                // numbers. Bind both operands before evaluating any row.
                .add,
                .subtract,
                .multiply,
                .divide,
                .modulo,
                .concat,
                .eq,
                .neq,
                .lt,
                .lte,
                .gt,
                .gte,
                .@"and",
                .@"or",
                .is_distinct,
                .is_not_distinct,
                .like,
                .ilike,
                => {
                    try visit(inputs, pair.left, allow_aggregate, depth - 1);
                    try visit(inputs, pair.right, allow_aggregate, depth - 1);
                },
                // A JSON key or array subscript can be computed from a
                // different protected input, even when the result is NULL.
                .json_get, .json_text => {
                    try visit(inputs, pair.left, allow_aggregate, depth - 1);
                    try visit(inputs, pair.right, allow_aggregate, depth - 1);
                },
            },
            .unary => |term| switch (term.op) {
                .positive,
                .negative,
                .not,
                .is_null,
                .is_not_null,
                .is_true,
                .is_not_true,
                .is_false,
                .is_not_false,
                .is_unknown,
                .is_not_unknown,
                => try visit(inputs, term.operand, allow_aggregate, depth - 1),
            },
            // Bind every branch before opening a scan. A public condition
            // or an earlier matching list entry cannot waive a decrypt grant.
            .case_when => |choice| {
                for (choice.branches) |branch| {
                    try visit(inputs, branch.condition, allow_aggregate, depth - 1);
                    try visit(inputs, branch.value, allow_aggregate, depth - 1);
                }
                if (choice.otherwise) |other| try visit(inputs, other, allow_aggregate, depth - 1);
            },
            .in_list => |list| {
                try visit(inputs, list.operand, allow_aggregate, depth - 1);
                for (list.values) |value| try visit(inputs, value, allow_aggregate, depth - 1);
            },
            .call => |call| {
                if (call.operator or call.aggregate != null or call.window != null or
                    call.subquery != null) return error.Forbidden;
                if (rowFunction(call.name)) |function| {
                    if (!scalarCall(call, function)) return error.Forbidden;
                    // Bind all operands, even after a non-null COALESCE input.
                    const aggregate_args = allow_aggregate and !local.sql_scalar.takesKeyMaterial(function);
                    for (call.args) |arg| try visit(inputs, arg, aggregate_args, depth - 1);
                    return;
                }
                if (!allow_aggregate) return error.Forbidden;
                if (call.star) {
                    if (call.distinct or call.within_group != null or call.args.len != 0 or !std.mem.eql(u8, call.name, "count")) return error.Forbidden;
                } else if (call.within_group != null and !call.within_group.?.ordinary) {
                    // Ordered-set arguments end with exactly one row-owned
                    // sort key. The binder evaluates percentile fractions
                    // against grouped keys, but both need the same grant walk.
                    if (call.distinct or call.within_group.?.orders.len != 1) return error.Forbidden;
                    if (std.mem.eql(u8, call.name, "mode")) {
                        if (call.args.len != 1) return error.Forbidden;
                    } else {
                        if (call.args.len != 2 or (!std.mem.eql(u8, call.name, "percentile_cont") and
                            !std.mem.eql(u8, call.name, "percentile_disc"))) return error.Forbidden;
                    }
                } else {
                    // Ordinary aggregate ORDER BY expressions are trailing
                    // arguments in the scalar IR. Count them separately when
                    // checking arity, then bind all of them along with the
                    // value, any delimiter and the independent FILTER.
                    const ordered = if (call.within_group) |clause| blk: {
                        if (clause.orders.len == 0) return error.Forbidden;
                        break :blk clause.orders.len;
                    } else 0;
                    if (ordered >= call.args.len) return error.Forbidden;
                    const arity = call.args.len - ordered;
                    if (std.mem.eql(u8, call.name, "string_agg")) {
                        if (arity != 2) return error.Forbidden;
                    } else {
                        if (arity != 1) return error.Forbidden;
                        for ([_][]const u8{ "count", "bool_and", "bool_or", "sum", "min", "max", "avg", "array_agg" }) |name| {
                            if (std.mem.eql(u8, call.name, name)) break;
                        } else return error.Forbidden;
                    }
                }
                for (call.args) |arg| try visit(inputs, arg, false, depth - 1);
                if (call.filter) |filter| try visit(inputs, filter, false, depth - 1);
            },
        }
    }
};

fn directHaving(having: ?*const local.sql_ast.Scalar) bool {
    if (having) |expr| ScalarInputs.visit(null, expr, true, 32) catch return false;
    return true;
}

fn directAggregate(node: *const local.sql_ast.Scalar) bool {
    // Bound the recursive walk before invoking the common SQL classifier.
    return directHaving(node) and local.sql_aggregate_binding.contains(node);
}

fn hasAggregate(columns: []const local.sql_ast.Projection) bool {
    for (columns) |column| if (column.expression) |expr| {
        if (directAggregate(expr)) return true;
    };
    return false;
}

/// Direct streaming scans do not need disk. Grouping, DISTINCT, ordering and joins
/// may spill through the runtime's authenticated managed-page path.
pub fn requiresInMemoryRead(root: *const Adapter) bool {
    return root.managed_read.projections.len != 0 and root.managed_read.joinSource() == null and
        root.managed_read.order.len == 0 and root.managed_read.distinct_keys == null and
        root.managed_read.having == null and root.managed_read.group_keys.len == 0 and !hasAggregate(root.managed_read.projections);
}

fn hasExpressionOrder(orders: []const local.sql_ast.Order) bool {
    for (orders) |order| if (order.expression != null) return true;
    return false;
}

fn directOrder(orders: []const local.sql_ast.Order) bool {
    for (orders) |order| if (order.expression) |expr| {
        if (order.position != null) return false;
        ScalarInputs.visitProjection(null, expr) catch return false;
    };
    return true;
}

fn directOutput(select: *const local.sql_ast.Select, column: local.sql_ast.Projection, expr: *const local.sql_ast.Scalar, aggregate: *?bool) bool {
    if (ScalarInputs.outputCipher(expr) != null) {
        if (select.distinct != null or select.count_all or select.group_by.len != 0 or select.having != null) return false;
        if (aggregate.* == null) aggregate.* = hasAggregate(select.columns);
        if (aggregate.*.?) return false;
        // ORDER BY can reference a projection indirectly, including through
        // a wildcard-expanded position or the function's default alias.
        for (select.order_by) |order| {
            if (order.expression) |key| if (directAggregate(key)) return false;
            if (order.position != null or std.mem.eql(u8, order.field, column.alias orelse expr.call.name)) return false;
        }
    }
    ScalarInputs.visitOutput(null, expr) catch return false;
    return true;
}

fn directJoin(source: *const local.sql_ast.Relation, depth: usize) bool {
    if (depth == 0) return false;
    switch (source.*) {
        .table => |t| return t.search == null and t.graph == null and t.graph_search == null and !t.prepared_rows and !t.mutation_target,
        .join => |join| {
            if (join.membership != null or join.demand != null or join.single_row) return false;
            if (!directJoin(join.left, depth - 1) or !directJoin(join.right, depth - 1)) return false;
            visitJoinKeys(source, null) catch return false;
            return true;
        },
        else => return false,
    }
}

const GrantScope = enum { all, qualified, unqualified, same_owner };

fn containsTable(source: *const local.sql_ast.Relation, target: domain.Target, qualifier: ?[]const u8, candidates: GrantScope) bool {
    switch (source.*) {
        .table => |t| {
            if (!std.mem.eql(u8, t.name.table, target.table)) return false;
            const qualified = t.name.namespace != null or t.name.database != null;
            if ((candidates == .qualified and !qualified) or (candidates == .unqualified and qualified)) return false;
            if (t.name.namespace) |ns| if (!std.mem.eql(u8, ns, target.namespace)) return false;
            if (t.name.database) |db| if (!std.mem.eql(u8, db, target.database)) return false;
            const requested = qualifier orelse return true;
            if (t.alias) |alias| return std.mem.eql(u8, requested, alias);
            // Match the binder's physical scope, including a schema resolved
            // through the search path. An alias hides that scope entirely.
            const scope: catalog.Table.Scope = .{ .database = target.database, .namespace = target.namespace, .name = target.table, .revision = 0 };
            return scope.matchesQualifier(requested);
        },
        .join => |join| return containsTable(join.left, target, qualifier, candidates) or containsTable(join.right, target, qualifier, candidates),
        else => return false,
    }
}

const PrivateColumns = std.StaticBitSet(protected.definition.max_protected_fields);

// The relational binder extracts a computed hash key only when each
// operand belongs to one input. Establish that property from explicit
// qualifiers before admitting the extra shape. The binder still resolves
// every column and checks the comparison domain.
const JoinOperand = struct {
    const Side = enum { left, right };

    source: *const local.sql_ast.Relation,
    side: ?Side = null,

    // At admission a missing database or namespace in FROM is unresolved.
    // Count possible owners, including repeated names in nested joins.
    // Only the resolved physical scope in containsTable can select grants.
    fn candidates(source: *const local.sql_ast.Relation, qualifier: local.sql_ast.Name) u2 {
        switch (source.*) {
            .table => |t| {
                if (t.alias) |alias| return @intFromBool(qualifier.namespace == null and std.mem.eql(u8, alias, qualifier.table));
                if (t.name.database) |db| if (qualifier.database) |requested| if (!std.mem.eql(u8, db, requested)) return 0;
                if (t.name.namespace) |ns| if (qualifier.namespace) |requested| if (!std.mem.eql(u8, ns, requested)) return 0;
                return @intFromBool(std.mem.eql(u8, t.name.table, qualifier.table));
            },
            .join => |join| return candidates(join.left, qualifier) +| candidates(join.right, qualifier),
            else => return 0,
        }
    }

    fn observe(self: *JoinOperand, field: []const u8) error{Forbidden}!void {
        const end = std.mem.lastIndexOfScalar(u8, field, 0) orelse return error.Forbidden;
        if (end + 1 == field.len) return error.Forbidden;
        const qualifier = catalog.Table.Scope.parseQualifier(field[0..end]) orelse return error.Forbidden;
        const left = candidates(self.source.join.left, qualifier);
        const right = candidates(self.source.join.right, qualifier);
        if (left +| right != 1) return error.Forbidden;
        const owner: Side = if (left == 1) .left else .right;
        if (self.side != null and self.side.? != owner) return error.Forbidden;
        self.side = owner;
    }

    fn ownerOf(source: *const local.sql_ast.Relation, operand: *const local.sql_ast.Scalar, depth: usize) ?Side {
        var input: JoinOperand = .{ .source = source };
        ScalarInputs.visit(&input, operand, false, depth) catch return null;
        return input.side;
    }
};

// A key equality must hold for every match. An equality buried inside OR
// or NOT cannot serve as the join key. Residual predicates still apply to
// every candidate before the executor decides whether a row is unmatched.
fn hasJoinEquality(source: *const local.sql_ast.Relation, node: *const local.sql_ast.Scalar, depth: usize) bool {
    if (depth == 0 or node.* != .binary) return false;
    const term = node.binary;
    return switch (term.op) {
        .@"and" => hasJoinEquality(source, term.left, depth - 1) or hasJoinEquality(source, term.right, depth - 1),
        .eq => blk: {
            // Bare names are resolved by the relation binder. It requires
            // a paired program with dependencies on both join inputs.
            if (term.left.* == .column and term.right.* == .column and
                (std.mem.indexOfScalar(u8, term.left.column, 0) == null or
                    std.mem.indexOfScalar(u8, term.right.column, 0) == null)) break :blk true;
            const left = JoinOperand.ownerOf(source, term.left, depth - 1) orelse return false;
            const right = JoinOperand.ownerOf(source, term.right, depth - 1) orelse return false;
            break :blk left != right;
        },
        else => false,
    };
}

fn visitJoinKeys(source: *const local.sql_ast.Relation, selection: ?ScalarInputs) !void {
    const join = source.join;
    switch (join.keys) {
        .none => {
            const on = join.condition orelse return error.UnsupportedSqlExecution;
            if (!hasJoinEquality(source, on, 32)) return error.UnsupportedSqlExecution;
            // Walk every branch, including hidden inputs in disjunctions.
            // Resolve aliases against this join, not an enclosing USING.
            try ScalarInputs.visit(selection, on, false, 32);
        },
        .natural => {
            if (join.condition != null or join.kind == .cross or join.left.* != .table or join.right.* != .table)
                return error.UnsupportedSqlExecution;
            // Only a root NATURAL join can use the direct peer schema lookup.
            if (selection != null) return error.Forbidden;
        },
        .using => |names| {
            if (names.len == 0 or join.condition != null or join.kind == .cross) return error.UnsupportedSqlExecution;
            const policy = selection orelse return;
            // Resolve each USING name on both inputs before the binder
            // merges them. A sibling join cannot request this table's keys.
            if (!containsTable(source, policy.target, null, policy.scope)) return;
            for (names) |name| {
                const ordinal = columnOrdinal(policy.names, name) orelse continue;
                policy.selected.set(ordinal);
            }
        },
    }
}

fn grantProbe(root: *const Adapter, revision: u64) Adapter {
    var probe = root.*;
    probe.revision = revision;
    // A schema lookup must not append arena-owned objects to the outer
    // collectors or mutate a shallow copy of statement-owned maps.
    probe.collect_prepared_bindings = null;
    probe.collect_view_authorities = null;
    probe.statement_index_catalogs = null;
    probe.policy_proofs = null;
    probe.managed_natural_probe = true;
    probe.managed_read = .{};
    return probe;
}

// One bare table name resolves once on the statement's search path. For
// "FROM docs l JOIN archive.docs r" it may denote archive.docs itself or a
// different table. Exclude l from r's grant only with positive evidence of
// another owner at the same catalog cut. Keep ambiguous sources conservative.
fn peerScope(target: domain.Target, id: u64, revision: u64, peer: catalog.Table) !GrantScope {
    if (peer.private_generation != null or peer.partition_family != null or peer.external_base_source != null) return .all;
    const scope = peer.binding_scope orelse peer.scope orelse return .all;
    if (scope.revision != revision) return error.CatalogGenerationChanged;
    if (peer.id == 0 or !std.mem.eql(u8, scope.name, target.table)) return .all;
    const same = std.mem.eql(u8, scope.database, target.database) and std.mem.eql(u8, scope.namespace, target.namespace);
    if (same != (peer.id == id)) return error.CatalogGenerationChanged;
    return if (same) .same_owner else .qualified;
}

fn grantScope(root: *const Adapter, a: A, source: *const local.sql_ast.Relation, target: domain.Target, id: u64, revision: u64) !GrantScope {
    if (!containsTable(source, target, null, .qualified) or !containsTable(source, target, null, .unqualified)) return .all;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    var probe = grantProbe(root, revision);
    const peer = try probe.backend().resolveRead(arena.allocator(), .{ .table = target.table });
    if (peer != .table) return .all;
    return peerScope(target, id, revision, peer.table);
}

// Resolve the peer under the same prepared identities, search path and
// catalog revision as the actual read. Probe only column names. No scan,
// projection or decrypt grant is inherited from this temporary binding.
fn selectNaturalKeys(root: *Adapter, a: A, inputs: ScalarInputs, id: u64, revision: u64) !u64 {
    const join = inputs.source.?.join;
    const left = containsTable(join.left, inputs.target, null, inputs.scope);
    const right = containsTable(join.right, inputs.target, null, inputs.scope);
    const names = inputs.names;
    const selected = inputs.selected;
    if (!left and !right) return error.Forbidden;
    if (left and right) {
        // A partially qualified name can also match a different schema.
        // Only the pinned resolver may establish a mixed-name self join.
        const l = join.left.table.name;
        const r = join.right.table.name;
        const mixed = (l.database == null) != (r.database == null) or (l.namespace == null) != (r.namespace == null);
        if (mixed and inputs.scope != .same_owner) return error.UnsupportedSqlExecution;
        for (0..names.len) |i| selected.set(i);
        return id;
    }
    const other = if (left) join.right else join.left;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    var probe = grantProbe(root, revision);
    const backend = probe.backend();
    const peer = try backend.vtable.resolve(backend.ptr, arena.allocator(), other.table.name, .read);
    if (peer.private_generation != null or peer.partition_family != null or peer.external_base_source != null)
        return error.UnsupportedSqlExecution;
    for (names, 0..) |name, i| {
        if (columnOrdinal(peer.managed_private_columns, name) != null) selected.set(i);
        for (peer.columns) |column| {
            if (std.mem.eql(u8, column.name, name)) selected.set(i);
        }
    }
    return peer.id;
}

fn selectJoinKeys(inputs: ScalarInputs) !void {
    const source = inputs.source orelse return;
    if (source.* != .join) return;
    try visitJoinKeys(source, inputs);
    var nested = inputs;
    nested.source = source.join.left;
    try selectJoinKeys(nested);
    nested.source = source.join.right;
    try selectJoinKeys(nested);
}

// DISTINCT ON and ORDER BY both resolve a complete output alias before
// looking up an input column. Projections already carry their own grants.
fn selectReadKey(root: *const Adapter, inputs: ScalarInputs, field: []const u8) void {
    for (root.managed_read.projections) |projection| {
        if (projection.wildcard) continue;
        if (std.mem.eql(u8, projection.alias orelse projection.field, field)) return;
    }
    selectInputKey(inputs, field);
}

// GROUP BY and aggregate arguments resolve input names before output
// aliases. A public projection alias must never mask a protected input.
fn selectInputKey(inputs: ScalarInputs, field: []const u8) void {
    const ordinal = columnOrdinal(inputs.names, unqualified(field)) orelse return;
    const selected = inputs.selected;
    // The mask grows monotonically for one target. Repeated references
    // in projections and order keys need no further join-tree search.
    if (selected.isSet(ordinal)) return;
    if (inputs.source) |source| {
        // Include every in-scope candidate for a bare name. Omitting a
        // private candidate could silently bind the name to a public peer.
        // The SQL binder resolves merged keys and rejects ambiguities once
        // each managed input has checked its own grants.
        const qualifier = if (std.mem.lastIndexOfScalar(u8, field, 0)) |end| field[0..end] else null;
        if (!containsTable(source, inputs.target, qualifier, inputs.scope)) return;
    }
    selected.set(ordinal);
}

fn directRead(statement: local.sql_ast.Statement) bool {
    if (statement != .select) return false;
    const select = statement.select;
    if (select.source) |source| {
        if (select.table != null or !directJoin(source, 32)) return false;
    } else if (select.table == null or (!select.count_all and select.columns.len == 0)) return false;
    if (select.ctes.len != 0 or !directKeys(select.distinct orelse &.{}) or
        select.set_operation != null or select.values_arms.len != 0 or select.windows.len != 0 or
        !directKeys(select.group_by) or !directHaving(select.having) or !directOrder(select.order_by) or
        select.locking != null) return false;
    if (select.predicate) |predicate| ScalarInputs.visitFilter(null, predicate, 32) catch return false;
    var aggregate: ?bool = null;
    for (select.columns) |column| {
        // Only the relational binder expands stars over public columns.
        if (column.wildcard) {
            if (select.source == null) return false;
            continue;
        }
        if (column.expression) |expr| {
            if (!directOutput(&select, column, expr, &aggregate)) return false;
        } else if (column.field.len == 0) return false;
    }
    return true;
}

fn unqualified(field: []const u8) []const u8 {
    const at = std.mem.lastIndexOfScalar(u8, field, 0) orelse return field;
    return field[at + 1 ..];
}

pub const PointWrite = ManagedOperation.Ticket.Action;
const api = @import("../../http_server.zig").ApiHttpServer;

pub const TrackedExecution = struct {
    ticket: api.ManagedOperationTicketInput,
    row_key: []const u8,
};

pub const TrackedParameters = union(enum) {
    json: []const std.json.Value,
    prepared: struct {
        values: []const std.json.Value,
        descriptors: []const local.sql_scalar.Type,
    },
    typed: struct {
        values: []const local.sql_scalar.Datum,
        types: []const @import("../../../pgwire/backend.zig").Type,
    },

    fn len(self: TrackedParameters) usize {
        return switch (self) {
            .json => |values| values.len,
            inline .prepared, .typed => |frame| frame.values.len,
        };
    }

    fn key(self: TrackedParameters, ordinal: usize) ![]const u8 {
        switch (self) {
            .typed => |frame| {
                const value = try frame.values[ordinal].demand();
                if (frame.types[ordinal] == .string and !value.sql_null and value.value == .string)
                    return value.value.string;
            },
            else => {
                const values = if (self == .prepared) self.prepared.values else self.json;
                const value = values[ordinal];
                if (value == .string) return value.string;
            },
        }
        return error.InvalidSqlParameters;
    }
};

fn exactKey(predicate: ?*const local.sql_ast.Predicate) bool {
    const comparison = switch ((predicate orelse return false).*) {
        .comparison => |comparison| comparison,
        else => return false,
    };
    return comparison.op == .eq and std.mem.eql(u8, comparison.field, "_id") and
        (comparison.value == .string or comparison.value == .parameter);
}

// A write-only principal never receives private preimages. A tracked
// operation can also be retried, so every input must be statement-local
// and deterministic. Keep randomized encryption at the output boundary.
fn constantAssignment(expression: *const local.sql_ast.Scalar, depth: usize) bool {
    if (depth == 0) return false;
    switch (expression.*) {
        .literal => return true,
        .cast => |cast| return cast.named_type == null and cast.domain_view == null and
            cast.enum_view == null and constantAssignment(cast.operand, depth - 1),
        .call => |call| {
            const function = ScalarInputs.rowFunction(call.name) orelse return false;
            switch (function) {
                .convert, .convert_to, .convert_from, .encode, .decode, .digest, .hmac, .encrypt, .encrypt_iv => {},
                // Import a caller-supplied packet. The password, options
                // and any armor must pass the same check as the payload.
                .dearmor, .pgp_sym_decrypt, .pgp_sym_decrypt_bytea => {},
                else => return false,
            }
            if (!ScalarInputs.scalarCall(call, function)) return false;
            for (call.args) |arg| if (!constantAssignment(arg, depth - 1)) return false;
            return true;
        },
        else => return false,
    }
}

pub fn pointWrite(statement: local.sql_ast.Statement) ?PointWrite {
    switch (statement) {
        .delete => |delete| return if (delete.source == null and delete.returning == null and delete.ctes.len == 0 and exactKey(delete.predicate)) .delete else null,
        .update => |update| {
            if (update.source != null or update.returning != null or update.ctes.len != 0 or !exactKey(update.predicate)) return null;
            for (update.assignments) |assignment| {
                if (assignment.use_default or assignment.capture_ordinal != null or assignment.capture_expression != null or assignment.deferred_scalar) return null;
                if (assignment.expression) |expression| if (!constantAssignment(expression, 32)) return null;
            }
            return .update;
        },
        .insert => {},
        else => return null,
    }
    const insert = statement.insert;
    if (insert.source != null or insert.rows.len != 1 or insert.conflict != null or insert.returning != null or
        insert.overriding != .none or insert.implicit_columns) return null;
    var has_key = false;
    for (insert.columns, 0..) |column, i| {
        if (insert.isDefault(0, i)) return null;
        has_key = has_key or std.mem.eql(u8, column, "_id");
    }
    return if (has_key) .insert else null;
}

/// PREPARE and OBSERVE take a fresh catalog cut and read the receipt. A
/// transient quorum failure says nothing about the original write's outcome.
pub fn receiptReadError(err: anyerror) anyerror {
    // A receipt-only command can finish reading and then lose its session
    // compare before proposal. Preserve the SQL admission witness even at
    // that late boundary. EXECUTE has its own post-effect handling.
    return local.sql_errors.catalogReadError(err);
}

/// The point client distinguishes a failed preimage read from uncertain
/// delivery. For both ordinary DML and ticketed commands, even a no-match
/// receipt can precede a later session or result encoding failure.
pub fn commandError(err: anyerror, state: struct { tracked: bool, applied: bool }) anyerror {
    if (state.applied or err == error.ManagedWriteOutcomeUnknown) return error.SqlMutationOutcomeUnknown;
    return if (state.tracked) receiptReadError(err) else err;
}

test "managed write recovery requires read-specific retry evidence" {
    for ([_]anyerror{ error.QuorumUnavailable, error.MetadataSnapshotUnavailable, error.MetadataSnapshotHeadMismatch, error.ReadUnavailable, error.SessionWriteUnavailableBeforeProposal, error.SessionWriteNotLeaderBeforeProposal }) |err| {
        const diagnostic = local.sql_errors.describe(receiptReadError(err));
        try std.testing.expectEqualStrings("53300", diagnostic.code);
        try std.testing.expectEqual(@as(?bool, true), diagnostic.retryable);
        try std.testing.expectEqual(error.SqlStatementReadUnavailable, commandError(err, .{ .tracked = true, .applied = false }));
        try std.testing.expectEqual(err, commandError(err, .{ .tracked = false, .applied = false }));
        for ([_]bool{ false, true }) |tracked|
            try std.testing.expectEqual(error.SqlMutationOutcomeUnknown, commandError(err, .{ .tracked = tracked, .applied = true }));
    }
    try std.testing.expectEqual(error.SqlMutationOutcomeUnknown, commandError(error.SqlStatementReadUnavailable, .{ .tracked = false, .applied = true }));
    try std.testing.expectEqual(error.SqlMutationOutcomeUnknown, commandError(error.ManagedWriteOutcomeUnknown, .{ .tracked = false, .applied = false }));
    for ([_]anyerror{ error.SessionWriteOutcomeUnknown, error.MetadataMutationOutcomeUnknown, error.ManagedWriteOutcomeUnknown, error.SqlMutationOutcomeUnknown }) |err| {
        const diagnostic = local.sql_errors.describe(commandError(err, .{ .tracked = true, .applied = false }));
        try std.testing.expectEqualStrings("40003", diagnostic.code);
        try std.testing.expectEqual(@as(?bool, false), diagnostic.retryable);
    }
    for ([_]anyerror{ error.Forbidden, error.DeadlineExceeded, error.ManagedWriteOutcomeUnknown, error.ManagedOperationIdExpired, error.InvalidCatalogRecord }) |err|
        try std.testing.expectEqual(err, receiptReadError(err));
}

pub const TrackedWrite = struct {
    binding: catalog.Table,
    lookup: PointRouteRequest,
    row_key: []const u8,
    action: PointWrite,
    intent_digest: [32]u8,

    pub fn prepare(self: TrackedWrite, root: *Adapter, a: A) !ManagedOperation.Ticket.Encoded {
        const identity = if (root.identity.*) |*value| value else return error.Forbidden;
        return root.server.prepareManagedRelationalOperation(a, identity, self.lookup, self.binding.id, self.binding.physical_name, self.binding.managed_relational.?, self.action, self.intent_digest, root.context) catch |err| return receiptReadError(err);
    }

    pub fn observe(self: TrackedWrite, root: *Adapter, a: A, token: []const u8) !ManagedOperation.QualifiedObservation {
        const identity = if (root.identity.*) |*value| value else return error.Forbidden;
        return root.server.readManagedRelationalOperation(a, identity, self.lookup, self.binding.id, self.binding.physical_name, self.binding.managed_relational.?, self.action, .{
            .token = token,
            .intent_digest = self.intent_digest,
        }, root.context) catch |err| return receiptReadError(err);
    }

    /// Recover an earlier result before the executor sees a changed preimage.
    /// Only an operation still inside its retained window can enter execution.
    pub fn admit(self: TrackedWrite, root: *Adapter, a: A, token: []const u8) !?ManagedOperation.Observation {
        root.managed_operation = null;
        root.managed_operation_affected = null;
        const result = try self.observe(root, a, token);
        switch (result.observation) {
            .unknown => root.managed_operation = .{
                .ticket = .{ .token = token, .intent_digest = self.intent_digest },
                .row_key = self.row_key,
            },
            .expired => return error.ManagedOperationIdExpired,
            .intent_conflict => return error.ManagedOperationIdConflict,
            .committed => return result.observation,
        }
        return null;
    }

    pub fn recoverCount(self: TrackedWrite, root: *Adapter, a: A, token: []const u8) !?u64 {
        const receipt = (try self.admit(root, a, token)) orelse return null;
        const written = @import("../../managed_point_operations.zig").WriteReceipt.fromObservation(receipt) catch |err| switch (err) {
            error.ManagedWriteOutcomeUnknown => return error.InvalidManagedReadResult,
            error.ManagedPrivateValueTooLarge => return error.SqlProgramLimitExceeded,
            else => return err,
        };
        root.managed_operation_affected = written.rows_affected;
        return written.rows_affected.?;
    }
};

/// Preparation and receipt lookup resolve the same managed relation and
/// key without fetching a row or evaluating its mutation expressions.
pub fn bindTrackedWrite(root: *Adapter, a: A, compiled: *const local.sql_compiler.Compiled, text: []const u8, parameters: TrackedParameters) !TrackedWrite {
    if (root.session_id != null or root.active_transaction != null or root.staged != null or
        (parameters == .prepared and root.connection_id != null) or
        (parameters == .json and (root.connection_id != null or root.ddl_search_path != null)))
        return error.UnsupportedSqlExecution;
    if (parameters.len() != compiled.parameter_count) return error.InvalidSqlParameters;
    if (parameters == .typed and parameters.typed.types.len != parameters.typed.values.len) return error.InvalidSqlParameters;
    if (parameters == .prepared and parameters.prepared.descriptors.len != parameters.prepared.values.len)
        return error.InvalidSqlParameters;
    const action = pointWrite(compiled.statement) orelse return error.UnsupportedSqlExecution;
    const name, const value = switch (compiled.statement) {
        .insert => |insert| blk: {
            if (insert.expressions.len != 0) for (insert.expressions[0]) |cell| {
                if (cell) |expression| if (!constantAssignment(expression, 32)) return error.UnsupportedSqlExecution;
            };
            for (insert.columns, insert.rows[0], 0..) |column, cell, i| {
                if (!std.mem.eql(u8, column, "_id")) continue;
                if (insert.expressions.len != 0 and insert.expressions[0][i] != null) return error.UnsupportedSqlExecution;
                break :blk .{ insert.table, cell };
            }
            return error.UnsupportedSqlExecution;
        },
        .update => |update| .{ update.table, update.predicate.?.comparison.value },
        .delete => |delete| .{ delete.table, delete.predicate.?.comparison.value },
        else => unreachable,
    };
    const key = switch (value) {
        .string => |key| key,
        .parameter => |position| if (position != 0 and position <= parameters.len())
            try parameters.key(position - 1)
        else
            return error.InvalidSqlParameters,
        else => return error.UnsupportedSqlExecution,
    };
    const intent_digest = switch (parameters) {
        .json => |values| try trackedJsonIntent(text, values, null),
        .prepared => |frame| try trackedJsonIntent(text, frame.values, frame.descriptors),
        .typed => |frame| try trackedTypedIntent(text, frame),
    };
    const key_hex = try PointRouteRequest.keyHexAlloc(a, key);
    const previous = root.managed_point_write;
    root.managed_point_write = action;
    errdefer root.managed_point_write = previous;
    const backend = root.backend();
    const binding = backend.vtable.resolve(backend.ptr, a, name, if (action == .insert) .write else .read_write) catch |err| return receiptReadError(err);
    if (binding.managed_relational == null) return error.UnsupportedSqlExecution;
    const scope = binding.scope orelse return error.InvalidSqlBackendResponse;
    return .{
        .binding = binding,
        .lookup = .{
            .target = .{ .database = scope.database, .namespace = scope.namespace, .table = scope.name },
            .key_hex = key_hex,
        },
        .row_key = key,
        .action = action,
        .intent_digest = intent_digest,
    };
}

fn trackedJsonIntent(text: []const u8, parameters: []const std.json.Value, descriptors: ?[]const local.sql_scalar.Type) ![32]u8 {
    var writer = std.Io.Writer.Hashing(std.crypto.hash.Blake3).initHasher(std.crypto.hash.Blake3.init(.{}), &.{});
    var size: [8]u8 = undefined;
    std.mem.writeInt(u64, &size, text.len, .big);
    try writer.writer.writeAll(if (descriptors != null)
        "antfly/managed-sql-intent/prepared-json/v1\x00"
    else
        "antfly/managed-sql-intent/json/v1\x00");
    try writer.writer.writeAll(&size);
    try writer.writer.writeAll(text);
    var json: std.json.Stringify = .{ .writer = &writer.writer };
    try json.beginArray();
    if (descriptors) |types| try json.write(types);
    for (parameters) |value| {
        switch (value) {
            .array, .object => return error.InvalidSqlParameters,
            else => {},
        }
        try json.beginArray();
        try json.write(@tagName(value));
        try json.write(value);
        try json.endArray();
    }
    try json.endArray();
    var digest: [32]u8 = undefined;
    writer.hasher.final(&digest);
    return digest;
}

/// Use decoded pgwire types and values so text and binary representations of
/// the same parameter have identical identity. BYTEA enters the hash as raw
/// bytes, including empty values and embedded zeros.
fn trackedTypedIntent(text: []const u8, frame: @FieldType(TrackedParameters, "typed")) ![32]u8 {
    if (frame.values.len != frame.types.len) return error.InvalidSqlParameters;
    var writer = std.Io.Writer.Hashing(std.crypto.hash.Blake3).initHasher(std.crypto.hash.Blake3.init(.{}), &.{});
    try writer.writer.writeAll("antfly/managed-sql-intent/pgwire/v1\x00");
    try writer.writer.writeInt(u64, text.len, .big);
    try writer.writer.writeAll(text);
    try writer.writer.writeInt(u64, frame.values.len, .big);
    for (frame.values, frame.types) |param, kind| {
        const value = try param.demand();
        try value.validateCarrier();
        if (value.missing) return error.InvalidSqlParameters;
        try writer.writer.writeAll(@tagName(kind));
        try writer.writer.writeByte(0);
        try writer.writer.writeByte(@intFromBool(value.sql_null));
        if (value.sql_null) continue;
        if (kind != .bytea and (value.extension_kind != .none or value.numeric != null or value.array != null))
            return error.InvalidSqlParameters;
        switch (kind) {
            .bytea, .string, .uuid => {
                const bytes = if (kind == .bytea)
                    value.bytes() orelse return error.InvalidSqlParameters
                else if (value.value == .string)
                    value.value.string
                else
                    return error.InvalidSqlParameters;
                try writer.writer.writeInt(u64, bytes.len, .big);
                try writer.writer.writeAll(bytes);
            },
            .integer => if (value.value == .integer)
                try writer.writer.writeInt(i64, value.value.integer, .big)
            else
                return error.InvalidSqlParameters,
            .boolean => if (value.value == .bool)
                try writer.writer.writeByte(@intFromBool(value.value.bool))
            else
                return error.InvalidSqlParameters,
            else => return error.InvalidSqlParameters,
        }
    }
    var digest: [32]u8 = undefined;
    writer.hasher.final(&digest);
    return digest;
}

pub fn bind(root: *Adapter, a: A, target: domain.Target, table: domain.ResolvedTable, revision: u64, action: catalog.Action) !catalog.Table {
    const definition = table.managed_relational orelse return error.InvalidSqlBackendResponse;
    const authority = root.sql_authority orelse return error.Forbidden;
    const operation = if (action == .read) null else root.managed_point_write orelse return error.UnsupportedSqlExecution;
    const reading = operation != .insert;
    if (reading) {
        for (authority.roles) |role| {
            if (std.mem.eql(u8, &role.instance, &definition.reader)) break;
        } else return error.Forbidden;
    }

    const identity = root.identity.* orelse return error.Forbidden;
    const manager = identity.live_user_manager orelse return error.Forbidden;
    const user = identity.user_instance_id orelse return error.Forbidden;
    if (identity.is_internal_service or identity.row_filter.len != 0 or manager != root.server.cfg.user_manager or
        !authority.principal.eql(.{ .kind = .user, .instance = user })) return error.Forbidden;
    const logical = try target.resourceNameAlloc(a);
    defer a.free(logical);
    const access = local.system_catalog_privileges.Access;
    const required = if (operation) |write| switch (write) {
        .insert => access.bit(.insert),
        .update => access.bit(.update) | access.bit(.select),
        .delete => access.bit(.delete) | access.bit(.select),
    } else access.bit(.select);
    if (!try manager.sqlCredentialPermits(identity.username, user, identity.credential_principal, logical, required))
        return error.Forbidden;

    const legacy_column = [1][]const u8{definition.protected_column};
    const protected_names = definition.protected_columns orelse &legacy_column;
    if (protected_names.len == 0 or protected_names.len > protected.definition.max_protected_fields)
        return error.InvalidSqlBackendResponse;
    const separate_roles = definition.column_decryptors;
    if (separate_roles) |roles| {
        if (definition.protected_columns == null or definition.decryptor != null or roles.len != protected_names.len)
            return error.InvalidSqlBackendResponse;
    }
    var selected: PrivateColumns = .empty;
    const inputs: ScalarInputs = .{
        .source = root.managed_read.source,
        .target = target,
        .names = protected_names,
        .selected = &selected,
        .scope = if (action == .read and root.managed_read.joinSource() != null)
            try grantScope(root, a, root.managed_read.joinSource().?, target, table.table_id, revision)
        else
            .all,
    };
    if (action == .read) if (root.managed_read.having) |having| try ScalarInputs.visit(inputs, having, true, 32);
    if (action == .read) if (root.managed_read.predicate) |predicate|
        try ScalarInputs.visitFilter(inputs, predicate, 32);
    var natural_peer_id: ?u64 = null;
    if (action == .read) if (root.managed_read.joinSource()) |source| {
        if (source.join.keys == .natural) {
            natural_peer_id = try selectNaturalKeys(root, a, inputs, table.table_id, revision);
        } else try selectJoinKeys(inputs);
    };
    if (action == .read) for (root.managed_read.projections) |projection| {
        if (projection.wildcard) continue;
        if (projection.expression) |expr| {
            try ScalarInputs.visitOutput(inputs, expr);
            continue;
        }
        selectInputKey(inputs, projection.field);
    };
    if (action == .read) {
        for (root.managed_read.group_keys) |key| {
            try ScalarInputs.visit(inputs, key, false, 32);
        }
        for (root.managed_read.distinct_keys orelse &.{}) |key| {
            if (key.* == .column) {
                selectReadKey(root, inputs, key.column);
            } else try ScalarInputs.visit(inputs, key, false, 32);
        }
        for (root.managed_read.order) |order| {
            // An expression can disclose private values through rank alone.
            // Only a complete bare key can resolve to an output alias.
            if (order.expression) |expr| {
                try ScalarInputs.visitProjection(inputs, expr);
            } else if (order.position == null) {
                selectReadKey(root, inputs, order.field);
            }
        }
    }
    var required_decryptions = selected.iterator(.{});
    while (required_decryptions.next()) |ordinal| {
        if (root.context.forbid_managed_field_decryption) return error.Forbidden;
        const decryptor = if (separate_roles) |roles| roles[ordinal] else definition.decryptor orelse return error.Forbidden;
        for (authority.roles) |role| {
            if (std.mem.eql(u8, &role.instance, &decryptor)) break;
        } else return error.Forbidden;
    }

    var scratch = std.heap.ArenaAllocator.init(a);
    defer scratch.deinit();
    const schema = try protected.column_schema.parseColumns(scratch.allocator(), definition.schema_json, protected_names);
    const writing = operation == .insert or operation == .update;
    const visible_private = if (writing) schema.private_count else selected.count();
    const columns = try a.alloc(catalog.Column, schema.columns.count() - schema.private_count + visible_private);
    var i: usize = 0;
    for (schema.columns.keys(), schema.columns.values()) |name, kind| {
        const column_type: local.sql_ast.ColumnType = switch (kind) {
            .keyword => .string,
            .integer => .integer,
            .boolean => .boolean,
            .blob => kind: {
                const ordinal = columnOrdinal(protected_names, name) orelse return error.InvalidSqlBackendResponse;
                if (!writing and !selected.isSet(ordinal)) continue;
                break :kind .bytea;
            },
        };
        const field = try a.dupe(u8, name);
        columns[i] = .{ .name = field, .path = field, .type = column_type, .nullable = false };
        i += 1;
    }
    const named_columns: [][]const u8 = if (definition.protected_columns != null or root.managed_natural_probe) try a.alloc([]const u8, protected_names.len) else &.{};
    for (named_columns, protected_names[0..named_columns.len]) |*slot, name| slot.* = try a.dupe(u8, name);
    const projections = try a.alloc([]const u8, selected.count());
    var selected_iter = selected.iterator(.{});
    var projection_index: usize = 0;
    while (selected_iter.next()) |ordinal| : (projection_index += 1) {
        projections[projection_index] = try a.dupe(u8, protected_names[ordinal]);
    }
    const binding: catalog.Table = .{
        .managed_relational = definition.version,
        .managed_frame_bytes = protected.field_overhead,
        .requires_join_equality = root.managed_read.joinSource() != null,
        .managed_private_projections = projections,
        .managed_natural_peer_id = natural_peer_id,
        .managed_private_columns = named_columns,
        .id = table.table_id,
        .physical_name = table.name,
        .schema_version = 1,
        .schema_json = definition.schema_json,
        .storage_mode = if (operation != null) .relational else .document,
        .columns = columns,
        .scope = .{ .database = target.database, .namespace = target.namespace, .name = target.table, .revision = revision },
    };
    try root.recordPreparedBinding(a, binding);
    return binding;
}

fn columnOrdinal(names: []const []const u8, name: []const u8) ?usize {
    for (names, 0..) |candidate, ordinal| {
        if (std.mem.eql(u8, name, candidate)) return ordinal;
    }
    return null;
}

pub fn mutatePoint(root: *Adapter, a: A, table: catalog.Table, input: []const catalog.Mutation) !catalog.MutationOutcome {
    const operation = root.managed_point_write orelse return error.UnsupportedSqlExecution;
    if (root.session_id != null or root.active_transaction != null or root.staged != null or input.len > 1)
        return error.UnsupportedSqlExecution;
    if (input.len == 0) {
        const tracked = root.managed_operation orelse return .committed;
        return commitPoint(root, a, table, tracked.row_key, null, switch (operation) {
            .insert => return error.InvalidSqlBackendResponse,
            .update => .no_match_update,
            .delete => .no_match_delete,
        });
    }
    const mutation = input[0];
    if ((mutation.expected_version == 0) != (operation == .insert) or mutation.unique_absence != (operation == .insert) or
        (mutation.row == null) != (operation == .delete) or mutation.predicate_only or mutation.expected_content_digest != null or
        mutation.expected_mutation_revision != null or mutation.conflict_guard != null or mutation.previous != null)
        return error.UnsupportedSqlExecution;
    var scratch = std.heap.ArenaAllocator.init(a);
    defer scratch.deinit();
    const temp = scratch.allocator();
    var public: std.json.ObjectMap = .empty;
    var legacy_base64: ?[]const u8 = null;
    const private_names = table.managed_private_columns;
    var private_values: [protected.definition.max_protected_fields]?[]const u8 = @splat(null);
    var private_count: usize = 0;
    if (mutation.row) |body| {
        if (body != .object) return error.InvalidManagedRowCommand;
        for (table.columns) |column| {
            if (column.type == .bytea) {
                const value = body.object.get(column.path) orelse continue;
                if (value != .string) return error.InvalidManagedRowCommand;
                if (private_names.len != 0) {
                    const ordinal = columnOrdinal(private_names, column.path) orelse return error.InvalidManagedRowCommand;
                    private_values[ordinal] = value.string;
                } else legacy_base64 = value.string;
                private_count += 1;
            } else try public.put(temp, column.path, body.object.get(column.path) orelse return error.InvalidManagedRowCommand);
        }
        if (body.object.count() != public.count() + private_count) return error.InvalidManagedRowCommand;
    }
    if (operation == .insert and private_count != @max(@as(usize, 1), private_names.len)) return error.InvalidManagedRowCommand;
    const framed_base64 = if (private_names.len != 0 and private_count != 0)
        try encodePrivateColumns(temp, private_names, private_values[0..private_names.len])
    else
        null;
    defer if (framed_base64) |bytes| std.crypto.secureZero(u8, bytes);
    const private = if (framed_base64) |bytes| bytes else legacy_base64 orelse "";
    const private_size = std.base64.standard.Decoder.calcSizeForSlice(private) catch return error.InvalidManagedRowCommand;
    if (private_size > row_log.max_private_value) return error.SqlProgramLimitExceeded;
    const condition: row_log.Condition = switch (operation) {
        .insert => .absent,
        .delete => .{ .version = mutation.expected_version },
        .update => if (private_count == 0)
            .{ .preserve_private = mutation.expected_version }
        else if (private_names.len != 0)
            .{ .replace_private_columns = mutation.expected_version }
        else
            .{ .version = mutation.expected_version },
    };
    return commitPoint(root, temp, table, mutation.key, if (mutation.row != null) .{
        .json = try std.json.Stringify.valueAlloc(temp, std.json.Value{ .object = public }, .{}),
        .private_base64 = @constCast(private),
    } else null, condition);
}

fn encodePrivateColumns(a: A, names: []const []const u8, values: []const ?[]const u8) ![]u8 {
    var selected: [protected.definition.max_protected_fields][]const u8 = undefined;
    var decoded: [protected.definition.max_protected_fields][]const u8 = undefined;
    var count: usize = 0;
    var bytes_left: usize = row_log.max_private_value;
    defer for (decoded[0..count]) |value| {
        std.crypto.secureZero(u8, @constCast(value));
        a.free(value);
    };
    const decoder = std.base64.standard.Decoder;
    for (names, values) |name, maybe_value| {
        const value = maybe_value orelse continue;
        const size = decoder.calcSizeForSlice(value) catch return error.InvalidManagedRowCommand;
        if (size > bytes_left) return error.SqlProgramLimitExceeded;
        bytes_left -= size;
        const buffer = try a.alloc(u8, size);
        selected[count] = name;
        decoded[count] = buffer;
        count += 1;
        decoder.decode(buffer, value) catch return error.InvalidManagedRowCommand;
    }
    const frame = protected.column_values.encode(a, selected[0..count], decoded[0..count]) catch |err|
        return if (err == error.ProtectedFieldTooLarge) error.SqlProgramLimitExceeded else err;
    defer {
        std.crypto.secureZero(u8, frame);
        a.free(frame);
    }
    const encoder = std.base64.standard.Encoder;
    const encoded = try a.alloc(u8, encoder.calcSize(frame.len));
    _ = encoder.encode(encoded, frame);
    return encoded;
}

fn commitPoint(root: *Adapter, a: A, table: catalog.Table, key: []const u8, row: @FieldType(@import("../../managed_point_operations.zig").WriteRequest, "row"), condition: row_log.Condition) !catalog.MutationOutcome {
    const identity = if (root.identity.*) |*value| value else return error.Forbidden;
    const scope = table.scope orelse return error.InvalidSqlBackendResponse;
    const version = table.managed_relational orelse return error.InvalidSqlBackendResponse;
    const key_hex = try PointRouteRequest.keyHexAlloc(a, key);
    defer a.free(key_hex);
    const receipt = root.server.writeManagedRelationalPointWithOperation(a, identity, .{
        .target = .{ .database = scope.database, .namespace = scope.namespace, .table = scope.name },
        .key_hex = key_hex,
    }, table.id, table.physical_name, version, row, condition, if (root.managed_operation) |tracked| tracked.ticket else null, root.context) catch |err| switch (err) {
        error.ManagedWriteOutcomeUnknown => return error.SqlMutationOutcomeUnknown,
        error.ManagedWriteTooLarge, error.ManagedPrivateValueTooLarge => return error.SqlProgramLimitExceeded,
        else => return err,
    };
    root.managed_operation_affected = receipt.rows_affected;
    return .committed;
}

const Point = struct {
    alloc: A,
    result: ?@import("../../managed_point_client.zig").OwnedRow,
    key: []const u8,
    columns: []const catalog.Column,
    private_names: []const []const u8,
    public_preimage: bool,
    condition_arena: std.heap.ArenaAllocator,
    conditions: []const PublicCondition,
    cursor: catalog.Cursor,
    own_work_budget: catalog.ManagedReadBudget = .{},
    meter: catalog.ManagedMeter = undefined,

    /// The direct read establishes visibility at capture. Admit it before
    /// dispatch rather than delaying the RPC until the first cursor page.
    fn admitRead(self: *Point, limits: catalog.ManagedReadBudget) !void {
        self.own_work_budget.constrain(limits);
        _ = try self.own_work_budget.nextRecords();
        self.meter = .{ .remaining = &self.own_work_budget };
        self.cursor.managed_meter = &self.meter;
    }

    fn accountRead(self: *Point) !void {
        const bytes = if (self.result) |hit| hit.row.json.len +| (if (hit.row.private_value) |payload| payload.len else @as(usize, 0)) else 0;
        try self.meter.account(.{
            .records_examined = 1,
            .primary_lookups = 1,
            .projected_bytes = std.math.cast(u32, bytes) orelse return error.InvalidManagedReadResult,
        }, @intFromBool(self.result != null), self.cursor.managed_access.?.private_cells_per_row);
    }

    const PublicCondition = struct {
        column: []const u8,
        op: catalog.Condition.Op,
        operand: local.sql_scalar.Datum,

        fn matches(self: PublicCondition, row: std.json.ObjectMap) !bool {
            const cell = local.sql_scalar.Datum.fromJson(row.get(self.column) orelse return error.InvalidManagedReadResult);
            switch (self.op) {
                .is_null => return cell.sql_null,
                .is_not_null => return !cell.sql_null,
                else => {},
            }
            if (cell.sql_null or self.operand.sql_null) return false;
            const order = try local.sql_scalar.compareDatums(cell, self.operand);
            return switch (self.op) {
                .eq => order == .eq,
                .neq => order != .eq,
                .lt => order == .lt,
                .lte => order != .gt,
                .gt => order == .gt,
                .gte => order != .lt,
                .is_null, .is_not_null => unreachable,
            };
        }
    };

    fn close(raw: *anyopaque) void {
        const self: *@This() = @ptrCast(@alignCast(raw));
        if (self.result) |*result| result.deinit();
        self.condition_arena.deinit();
        self.alloc.free(self.key);
        self.alloc.destroy(self);
    }

    fn closeCursor(_: *anyopaque) void {}

    fn next(raw: *anyopaque, alloc: A, limit: u32) !catalog.Page {
        const self: *@This() = @ptrCast(@alignCast(raw));
        if (limit == 0 or self.result == null) return .{ .rows = &.{} };
        const row = self.result.?.row;
        var owned = std.heap.ArenaAllocator.init(alloc);
        errdefer owned.deinit();
        const a = owned.allocator();
        const value = try decodePublicRow(a, self.columns, row.json, row.private_value != null or self.public_preimage);
        for (self.conditions) |condition| {
            if (!try condition.matches(value.object)) {
                self.result.?.deinit();
                self.result = null;
                owned.deinit();
                return .{ .rows = &.{} };
            }
        }
        const rows = try a.alloc(catalog.Row, 1);
        var private_copies: std.ArrayList([]u8) = .empty;
        errdefer erasePrivateCopies(private_copies.items);
        var projection: PageProjection = .{};
        rows[0] = try projection.materializeRow(a, self.columns, self.private_names, self.key, row.version orelse return error.InvalidManagedReadResult, value, row.private_value, &private_copies);
        self.result.?.deinit();
        self.result = null;
        return .{ .rows = rows, .owned_arena = owned, .sensitive_bytes = private_copies.items };
    }
};

fn decodePublicRow(a: A, columns: []const catalog.Column, json: []const u8, permits_private_columns: bool) !std.json.Value {
    const value = try std.json.parseFromSliceLeaky(std.json.Value, a, json, .{ .allocate = .alloc_always });
    var public_count: usize = 0;
    for (columns) |column| {
        if (column.type != .bytea) public_count += 1;
    }
    if (value != .object or value.object.count() != public_count) return error.InvalidManagedReadResult;
    for (columns) |column| {
        if (column.type == .bytea) {
            if (!permits_private_columns or value.object.contains(column.path)) return error.InvalidManagedReadResult;
            continue;
        }
        const stored = value.object.get(column.path) orelse return error.InvalidManagedReadResult;
        const valid = switch (column.type) {
            .string => stored == .string,
            .integer => stored == .integer,
            .boolean => stored == .bool,
            else => unreachable,
        };
        if (!valid) return error.InvalidManagedReadResult;
    }
    return value;
}

fn erasePrivateCopies(bytes: []const []u8) void {
    for (bytes) |copy| std.crypto.secureZero(u8, copy);
}

/// A page can outlive its cursor. Own the typed column directory once in
/// the page arena, and keep each row's binary storage independently erasable.
const PageProjection = struct {
    layout: ?*const catalog.Row.TypedLayout = null,
    ordinals: [protected.definition.max_protected_fields]u8 = undefined,
    selected: PrivateColumns = .empty,

    fn bindLayout(self: *PageProjection, a: A, columns: []const catalog.Column, private_names: []const []const u8) !*const catalog.Row.TypedLayout {
        if (self.layout) |layout| return layout;
        if (private_names.len > self.ordinals.len) return error.InvalidSqlBackendResponse;
        const names = try a.alloc([]const u8, columns.len);
        var selected: PrivateColumns = .empty;
        for (columns, names) |column, *name| {
            name.* = try a.dupe(u8, column.path);
            if (column.type != .bytea) continue;
            const ordinal = if (private_names.len == 0) 0 else columnOrdinal(private_names, column.path) orelse return error.InvalidSqlBackendResponse;
            if (selected.isSet(ordinal)) return error.InvalidSqlBackendResponse;
            self.ordinals[selected.count()] = @intCast(ordinal);
            selected.set(ordinal);
        }
        if (selected.count() == 0) return error.InvalidManagedReadResult;
        self.selected = selected;
        const layout = try catalog.Row.TypedLayout.init(a, names);
        self.layout = layout;
        return layout;
    }

    fn materializeRow(self: *PageProjection, a: A, columns: []const catalog.Column, private_names: []const []const u8, key: []const u8, version: u64, value: std.json.Value, private: ?[]const u8, copies: *std.ArrayList([]u8)) !catalog.Row {
        var row: catalog.Row = .{ .id = try a.dupe(u8, key), .version = version, .value = value };
        const bytes = private orelse return row;
        const layout = try self.bindLayout(a, columns, private_names);
        var private_cells: [protected.definition.max_protected_fields]?[]const u8 = undefined;
        if (private_names.len != 0) {
            const cells = private_cells[0..private_names.len];
            protected.column_values.decodeSubset(bytes, private_names, cells) catch return error.InvalidManagedReadResult;
            for (cells, 0..) |cell, ordinal| {
                if ((cell != null) != self.selected.isSet(ordinal)) return error.Forbidden;
            }
        } else private_cells[0] = bytes;
        const scalar = local.sql_scalar;
        const values = try a.alloc(catalog.Row.Cell, columns.len);
        const binaries = try a.alloc(scalar.ByteaValue, self.selected.count());
        try copies.ensureUnusedCapacity(a, binaries.len);
        var index: usize = 0;
        for (columns, values) |column, *cell| {
            if (column.type == .bytea) {
                const copy = try a.dupe(u8, private_cells[self.ordinals[index]].?);
                copies.appendAssumeCapacity(copy);
                binaries[index] = .{ .bytes = copy };
                cell.* = scalar.Datum.typedBytes(&binaries[index]);
                index += 1;
            } else cell.* = scalar.Datum.fromJson(value.object.get(column.path).?);
        }
        row.typed_cells = .{ .values = values, .layout = layout };
        row.value = .null;
        return row;
    }
};

/// The bound table is the authority for predicates as well as output.
/// Keep it intact. After the planner resolves aliases, only materialize
/// the public fields the coordinator needs. Conditions can still use
/// unprojected columns inside the snapshot owner.
const RangeProjection = struct {
    const max_columns = protected.column_schema.max_columns;
    names: [max_columns][]const u8 = undefined,
    count: usize = 0,
    narrowed: ?[]catalog.Column = null,

    fn select(entry: catalog.StatementScan, a: A) !RangeProjection {
        const columns = entry.table.columns;
        if (columns.len > max_columns) return error.InvalidSqlBackendResponse;
        var result: RangeProjection = .{};
        var needed: std.StaticBitSet(max_columns) = .empty;
        for (columns, 0..) |column, index| {
            if (column.type != .bytea) {
                const score = if (entry.request.managed_candidates) |order| std.mem.eql(u8, order.column, column.path) else false;
                if (!score and columnOrdinal(entry.request.fields, column.path) == null) continue;
                result.names[result.count] = column.path;
                result.count += 1;
            }
            needed.set(index);
        }
        if (needed.count() == columns.len) return result;
        const projected = try a.alloc(catalog.Column, needed.count());
        var selected = needed.iterator(.{});
        for (projected) |*column| column.* = columns[selected.next().?];
        result.narrowed = projected;
        return result;
    }

    fn publicColumns(self: *const RangeProjection) ?[]const []const u8 {
        return if (self.narrowed == null) null else self.names[0..self.count];
    }
};

const Range = struct {
    const Capture = struct { shard: usize, retained: range_wire.Client.Capture };

    alloc: A,
    admitted: api.ManagedSqlRange,
    context: local.api_operation.RequestContext,
    page_request: ?*const Adapter.PageRequest,
    columns: []const catalog.Column,
    own_columns: bool = false,
    private_names: []const []const u8,
    captures: []Capture,
    initialized: usize = 0,
    slot: usize = 0,
    returned_in_slot: u16 = 0,
    own_work_budget: catalog.ManagedReadBudget = .{},
    meter: catalog.ManagedMeter = undefined,
    public_keys: []const []const u8 = &.{},
    next_key: usize = 0,
    sequence: u64 = 0,
    last_key: [PointRouteRequest.max_key_bytes]u8 = undefined,
    last_len: usize = 0,
    cursor: catalog.Cursor,
    failed: bool = false,

    const PageBuilder = struct {
        owner: *Range,
        alloc: A,
        rows: []catalog.Row,
        count: usize = 0,
        copies: std.ArrayList([]u8) = .empty,
        projection: PageProjection = .{},

        fn append(raw: *anyopaque, row: range_wire.Row) !void {
            const self: *PageBuilder = @ptrCast(@alignCast(raw));
            const owner = self.owner;
            const last = if (self.count != 0) self.rows[self.count - 1].id else owner.last_key[0..owner.last_len];
            if (self.count == self.rows.len or (last.len != 0 and std.mem.order(u8, last, row.key) != .lt))
                return error.InvalidManagedReadResult;
            if (owner.public_keys.len != 0) {
                // The wire decoder checks the span and shard. Also verify
                // membership before exposing a sparse result to the planner.
                while (owner.next_key < owner.public_keys.len and std.mem.order(u8, owner.public_keys[owner.next_key], row.key) == .lt)
                    owner.next_key += 1;
                if (owner.next_key == owner.public_keys.len or !std.mem.eql(u8, owner.public_keys[owner.next_key], row.key))
                    return error.InvalidManagedReadResult;
                owner.next_key += 1;
            }
            const value = try decodePublicRow(self.alloc, owner.columns, row.json, row.private_value != null);
            self.rows[self.count] = try self.projection.materializeRow(self.alloc, owner.columns, owner.private_names, row.key, row.version, value, row.private_value, &self.copies);
            self.count += 1;
        }
    };

    fn close(raw: *anyopaque) void {
        const self: *Range = @ptrCast(@alignCast(raw));
        self.release(cleanupContext());
    }

    fn cleanupContext() local.api_operation.RequestContext {
        // Cleanup is best effort under a shared deadline. The shard lease
        // expires even if the coordinator or network has already stopped.
        const time = @import("antfly_platform").time;
        return .{ .deadline_ns = time.monotonicNs() +| 250 * std.time.ns_per_ms };
    }

    fn release(self: *Range, cleanup: local.api_operation.RequestContext) void {
        for (self.captures[self.slot..self.initialized]) |capture|
            self.admitted.closeShard(capture.shard, capture.retained, cleanup) catch {};
        protected.ColumnTable.RangeOptions.freePublicKeys(self.alloc, self.public_keys);
        if (self.admitted.input.lower) |bound| self.alloc.free(bound.key_hex);
        if (self.admitted.input.upper) |bound| self.alloc.free(bound.key_hex);
        self.admitted.deinit();
        if (self.own_columns) self.alloc.free(self.columns);
        self.alloc.free(self.captures);
        self.alloc.destroy(self);
    }

    fn next(raw: *anyopaque, alloc: A, limit: u32) !catalog.Page {
        const self: *Range = @ptrCast(@alignCast(raw));
        const request = try Adapter.PageRequest.current(self.page_request, self.context);
        try request.ensureActive();
        const page = self.readPage(alloc, limit, &request) catch |err| {
            request.ensureActive() catch |inactive| return switch (err) {
                error.Unauthorized, error.Forbidden, error.RowPolicyDenied, error.RowPolicyAuthenticationRequired => err,
                else => inactive,
            };
            return err;
        };
        errdefer {
            self.failed = true;
            page.deinit();
        }
        try request.ensureActive();
        return page;
    }

    fn readPage(self: *Range, alloc: A, limit: u32, request: *const local.api_operation.RequestContext) !catalog.Page {
        if (self.failed) return error.SqlStatementSnapshotRequired;
        if (limit == 0 or self.slot == self.initialized) return .{ .rows = &.{} };
        errdefer self.failed = true;
        var owned = std.heap.ArenaAllocator.init(alloc);
        errdefer owned.deinit();
        const a = owned.allocator();
        const page_rows = @min(limit, range_wire.page_rows);
        var page: PageBuilder = .{ .owner = self, .alloc = a, .rows = try a.alloc(catalog.Row, page_rows) };
        errdefer erasePrivateCopies(page.copies.items);

        while (self.slot < self.initialized) {
            try request.ensureActive();
            const capture = self.captures[self.slot];
            const reply = self.admitted.readPage(
                capture.shard,
                capture.retained,
                self.sequence,
                page_rows,
                try self.meter.remaining.nextRecords(),
                .{ .ptr = &page, .row = PageBuilder.append },
                request.*,
            ) catch |err| {
                traceManagedReadFailure("page", err);
                return err;
            };
            try request.ensureActive();
            // A scoring or rejected page still consumes owner work even
            // when it has no SQL rows. Meter it before following "more".
            const access = self.cursor.managed_access orelse return error.InvalidManagedReadResult;
            const bound = access.candidate_limit_per_shard;
            if (reply.work.public_scores != 0 and bound == 0) return error.InvalidManagedReadResult;
            try self.meter.account(reply.work, page.count, access.private_cells_per_row);
            const more = reply.more;
            // A hard planner bound is authoritative only while the retained
            // reader honors the requested limit across every page of a shard.
            if (bound != 0) {
                if (page.count > bound - self.returned_in_slot) return error.InvalidManagedReadResult;
                self.returned_in_slot += @intCast(page.count);
            }
            if (more) {
                self.sequence += 1;
            } else {
                self.returned_in_slot = 0;
                self.slot += 1;
                self.sequence = 0;
            }
            if (page.count != 0) {
                const last = page.rows[page.count - 1].id;
                @memcpy(self.last_key[0..last.len], last);
                self.last_len = last.len;
                return .{
                    .rows = page.rows[0..page.count],
                    .owned_arena = owned,
                    .sensitive_bytes = page.copies.items,
                    .after = if (self.slot < self.initialized) last else null,
                };
            }
        }
        owned.deinit();
        return .{ .rows = &.{} };
    }
};

fn projectionAuthority(table: catalog.Table) !api.ManagedSqlDecryption {
    var projected: api.ManagedSqlDecryption.Fields = .empty;
    for (table.managed_private_projections) |name| {
        const ordinal = if (table.managed_private_columns.len == 0) 0 else columnOrdinal(table.managed_private_columns, name) orelse return error.InvalidSqlBackendResponse;
        if (ordinal >= projected.capacity()) return error.InvalidSqlBackendResponse;
        projected.set(ordinal);
    }
    return if (projected.count() == 0) .none else .{ .selected = projected };
}

fn encodePrimaryBound(a: A, maybe: ?catalog.Scan.ManagedPrimaryBounds.Bound) !?birth.RangePlanRequest.Bound {
    const bound = maybe orelse return null;
    // SQL operands can lie outside the managed physical key domain. The
    // executor still evaluates those comparisons against the returned rows.
    const hex = PointRouteRequest.keyHexAlloc(a, bound.key) catch |err| switch (err) {
        error.InvalidCatalogMutation => return null,
        else => return err,
    };
    return .{ .key_hex = hex, .inclusive = bound.inclusive };
}

// Keep stage and error class local. The SQL diagnostic intentionally combines
// multiple consistency errors and must not expose grants, keys or predicates.
fn traceManagedReadFailure(comptime stage: []const u8, err: anyerror) void {
    if (@import("builtin").mode == .debug)
        std.log.warn("managed_read_failure stage={s} class={s}", .{ stage, @errorName(err) });
}

fn setRowBound(cursor: *catalog.Cursor, maximum: u64) void {
    cursor.row_upper_bound = maximum;
    cursor.estimated_rows = maximum;
    cursor.estimated_filtered_rows = maximum;
}

// Always admit the full public interval before pruning, even when different
// predicates imply an empty intersection. Only use bounds actually encoded.
// Null declines the optimization. An empty slice is a proven empty read.
fn sparseKeys(request: catalog.Scan, lower: ?birth.RangePlanRequest.Bound, upper: ?birth.RangePlanRequest.Bound) ?[]const []const u8 {
    var keys = request.managed_primary_bounds.alternatives;
    if (keys.len == 0 or !protected.ColumnTable.RangeOptions.validPublicKeys(keys) or
        !fitsPublicRequest(request.conditions, keys)) return null;
    if (lower != null) {
        const bound = request.managed_primary_bounds.lower orelse return null;
        while (keys.len != 0) : (keys = keys[1..]) {
            const order = std.mem.order(u8, keys[0], bound.key);
            if (order == .gt or (order == .eq and bound.inclusive)) break;
        }
    }
    if (upper != null) {
        const bound = request.managed_primary_bounds.upper orelse return null;
        while (keys.len != 0) : (keys = keys[0 .. keys.len - 1]) {
            const order = std.mem.order(u8, keys[keys.len - 1], bound.key);
            if (order == .lt or (order == .eq and bound.inclusive)) break;
        }
    }
    return keys;
}

// Ranges are half-open in the metadata cut. Missing coverage is a failed
// snapshot, never permission to silently drop an explicit alternative.
fn takeShardKeys(remaining: *[]const []const u8, start: []const u8, end: ?[]const u8) ![]const []const u8 {
    const keys = remaining.*;
    if (keys.len != 0 and std.mem.order(u8, keys[0], start) == .lt) return error.InvalidManagedReadResult;
    var count: usize = 0;
    if (end) |limit| {
        while (count < keys.len and std.mem.order(u8, keys[count], limit) == .lt) count += 1;
    } else count = keys.len;
    remaining.* = keys[count..];
    return keys[0..count];
}

fn captureRange(root: *Adapter, a: A, identity: *const @import("../../http_server.zig").AuthenticatedIdentity, entry: catalog.StatementScan, expected_revision: ?u64) !*Range {
    if (entry.request.include_primary_digest or root.managed_point_write != null) return error.UnsupportedSqlExecution;
    const scope = entry.table.scope orelse return error.InvalidSqlBackendResponse;
    const expected = entry.table.managed_relational orelse return error.InvalidSqlBackendResponse;
    const budget = local.sql_memory_budget;
    const alloc = budget.reclaimingAllocator(a);
    const range = owned: {
        const lower = try encodePrimaryBound(alloc, entry.request.managed_primary_bounds.lower);
        errdefer if (lower) |bound| alloc.free(bound.key_hex);
        const upper = try encodePrimaryBound(alloc, entry.request.managed_primary_bounds.upper);
        errdefer if (upper) |bound| alloc.free(bound.key_hex);
        const value = try alloc.create(Range);
        errdefer alloc.destroy(value);
        const admitted = try root.server.admitManagedSqlRange(alloc, identity, .{
            .lower = lower,
            .upper = upper,
            .target = .{ .database = scope.database, .namespace = scope.namespace, .table = scope.name },
            .table_id = entry.table.id,
            .physical_table = entry.table.physical_name,
            .expected_policy = expected,
            .decrypt = try projectionAuthority(entry.table),
            .private_columns = entry.table.managed_private_projections,
        }, root.context);
        value.* = .{
            .alloc = alloc,
            .admitted = admitted,
            .context = root.context,
            .page_request = root.page_request,
            .columns = entry.table.columns,
            .private_names = entry.table.managed_private_columns,
            .captures = &.{},
            .cursor = .{ .ptr = value, .next = Range.next, .close = Point.closeCursor },
        };
        break :owned value;
    };
    errdefer Range.close(range);
    if (expected_revision) |revision| {
        if (range.admitted.plan().catalog_revision != revision) return error.CatalogGenerationChanged;
    }
    const conditions = try alloc.alloc(range_wire.Request.Condition, entry.request.conditions.len);
    defer alloc.free(conditions);
    for (entry.request.conditions, conditions) |condition, *slot| {
        const column = for (entry.table.columns) |column| {
            if (std.mem.eql(u8, column.path, condition.column)) break column;
        } else return error.InvalidSqlBackendResponse;
        if (entry.table.isManagedPrivateColumn(column)) return error.Forbidden;
        const datum = condition.datum();
        slot.* = .{
            .column = column.path,
            .op = switch (condition.op) {
                .neq => .ne,
                inline else => |op| @field(@FieldType(range_wire.Request.Condition, "op"), @tagName(op)),
            },
            .value = if (datum.sql_null) .null else switch (datum.value) {
                .integer, .bool, .string => datum.value,
                else => return error.UnsupportedSqlExecution,
            },
        };
    }
    const shards = range.admitted.plan().shards;
    const lower = range.admitted.input.lower;
    const upper = range.admitted.input.upper;
    const sparse = sparseKeys(entry.request, lower, upper);
    // Only the SQL planner can prove a finite public selection. Revalidate
    // the projection here before handing the immutable request to storage.
    const candidates = entry.request.managed_candidates;
    if (candidates) |order| {
        const checked = catalog.Scan.ManagedCandidates.planScan(entry.table, &entry.request, entry.request.order, order.count) orelse return error.InvalidSqlBackendResponse;
        if (sparse != null or entry.request.row_goal != order.count or
            (entry.request.managed_primary_bounds.lower != null and lower == null) or
            (entry.request.managed_primary_bounds.upper != null and upper == null) or
            checked.descending != order.descending or !std.mem.eql(u8, checked.column, order.column))
            return error.InvalidSqlBackendResponse;
    }
    const projection = try RangeProjection.select(entry, alloc);
    if (projection.narrowed) |columns| {
        range.columns = columns;
        range.own_columns = true;
    }
    if (sparse) |keys| range.public_keys = try protected.ColumnTable.RangeOptions.copyPublicKeys(alloc, keys);
    var remaining = range.public_keys;
    range.captures = try alloc.alloc(Range.Capture, if (sparse != null) @min(shards.len, remaining.len) else shards.len);
    for (shards, 0..) |shard, i| {
        try root.context.ensureActive();
        const keys = if (sparse != null) try takeShardKeys(&remaining, shard.start, shard.end) else &.{};
        if (sparse != null and keys.len == 0) continue;
        range.captures[range.initialized] = .{
            .shard = i,
            .retained = try range.admitted.captureShard(i, conditions, projection.publicColumns(), keys, candidates, root.context),
        };
        range.initialized += 1;
    }
    if (remaining.len != 0) return error.InvalidManagedReadResult;
    range.own_work_budget.constrain(entry.request.managed_budget);
    range.meter = .{ .remaining = &range.own_work_budget };
    range.cursor.managed_meter = &range.meter;
    range.cursor.managed_access = .{
        .path = if (range.initialized == 0) .empty else if (sparse != null) .sparse else if (lower != null or upper != null) .range else .scan,
        .public_conditions = @intCast(conditions.len),
        .public_columns_per_row = @intCast(projection.count),
        .candidate_limit_per_shard = if (candidates) |order| order.count else 0,
        .private_cells_per_row = @intCast(entry.table.managed_private_projections.len),
    };
    if (range.initialized == 0) {
        setRowBound(&range.cursor, 0);
    } else if (candidates) |order| {
        setRowBound(&range.cursor, @intCast(range.initialized *| @as(usize, order.count)));
    } else if (sparse) |keys| {
        setRowBound(&range.cursor, @intCast(keys.len));
    } else if (lower != null and upper != null and lower.?.inclusive and upper.?.inclusive and
        std.mem.eql(u8, lower.?.key_hex, upper.?.key_hex))
    {
        setRowBound(&range.cursor, 1);
    }
    return range;
}

fn confirmRange(range: *Range) !void {
    for (range.captures[0..range.initialized]) |capture|
        try range.admitted.confirmShard(capture.shard, capture.retained.proof, range.context);
}

const RangeSet = struct {
    alloc: A,
    projections: std.heap.ArenaAllocator,
    cursors: []catalog.Cursor,
    managed: [64]*Range = undefined,
    work_budget: catalog.ManagedReadBudget = .{},
    initialized: usize = 0,
    native: ?catalog.StatementRead = null,

    fn close(raw: *anyopaque) void {
        const self: *RangeSet = @ptrCast(@alignCast(raw));
        if (self.native) |native| native.close(native.ptr);
        const cleanup = Range.cleanupContext();
        for (self.managed[0..self.initialized]) |range| range.release(cleanup);
        self.projections.deinit();
        self.alloc.free(self.cursors);
        self.alloc.destroy(self);
    }
};

// The range encoder may discard an out-of-domain inequality bound. An
// exact key must always bind both ends or fail before acquiring a cursor.
fn asRange(entry: catalog.StatementScan) !catalog.StatementScan {
    const key = entry.request.primary_key orelse return entry;
    if (key.len == 0 or key.len > PointRouteRequest.max_key_bytes or key[0] == 0) return error.UnsupportedSqlExecution;
    const bound: catalog.Scan.ManagedPrimaryBounds.Bound = .{ .key = key, .inclusive = true };
    var scan = entry;
    scan.request.managed_primary_bounds = .{ .lower = bound, .upper = bound };
    scan.request.primary_key = null;
    return scan;
}

// Binding authorizes every use of this table, including other aliases.
// The relation planner then resolves hidden keys, filters and projections
// to individual scans. Narrow only the range's copy so portal rechecks,
// spill protection and dynamic filter restrictions retain the full grant.
fn joinedRange(a: A, entry: catalog.StatementScan) !catalog.StatementScan {
    var scan = try asRange(entry);
    const granted = entry.table.managed_private_projections;
    if (granted.len == 0) return scan;
    var needed: PrivateColumns = .empty;
    if (granted.len > needed.capacity() or granted.len > entry.table.columns.len) return error.InvalidSqlBackendResponse;
    for (entry.request.fields) |field| {
        if (columnOrdinal(granted, field)) |i| needed.set(i);
    }
    if (needed.count() == granted.len) return scan;

    // Preserve policy order on the wire and schema order in the page.
    // RangeProjection uses this full public schema to validate filters
    // before narrowing the rows returned by each retained owner.
    const names = try a.alloc([]const u8, needed.count());
    var selected = needed.iterator(.{});
    for (names) |*name| name.* = granted[selected.next().?];
    const columns = try a.alloc(catalog.Column, entry.table.columns.len - granted.len + names.len);
    var count: usize = 0;
    for (entry.table.columns) |column| {
        if (column.type == .bytea) {
            const ordinal = columnOrdinal(granted, column.path) orelse return error.InvalidSqlBackendResponse;
            if (!needed.isSet(ordinal)) continue;
        }
        if (count == columns.len) return error.InvalidSqlBackendResponse;
        columns[count] = column;
        count += 1;
    }
    if (count != columns.len) return error.InvalidSqlBackendResponse;
    scan.table.columns = columns;
    scan.table.column_index = null;
    scan.table.managed_private_projections = names;
    return scan;
}

// A retained equality range can evaluate the public conjunction on the
// owner's snapshot before opening any protected cells. Keep plain points
// and predicates outside the range wire limits on the point protocol.
fn filterBeforeDecryption(entry: catalog.StatementScan) bool {
    const conditions = entry.request.conditions;
    return entry.table.managed_private_projections.len != 0 and conditions.len != 0 and fitsPublicRequest(conditions, &.{});
}

fn fitsPublicRequest(conditions: []const catalog.Condition, keys: []const []const u8) bool {
    if (conditions.len > 256) return false;
    var bytes: usize = 0;
    for (keys) |key| bytes +|= key.len;
    for (conditions) |condition| {
        const datum = condition.datum();
        bytes +|= condition.column.len;
        if (!datum.sql_null) switch (datum.value) {
            .integer, .bool => {},
            .string => |value| bytes +|= value.len,
            else => return false,
        };
    }
    // Reserve space for JSON escaping, route, grant and typed condition metadata.
    return bytes <= range_wire.max_request_bytes / 12;
}

/// Capture every participating shard before confirming any of them. The
/// shared data cut lies between the last capture and first confirmation.
/// A point lookup must also retain a snapshot until that barrier.
pub fn openStatement(root: *Adapter, a: A, entries: []const catalog.StatementScan) !catalog.StatementRead {
    if (entries.len == 1) return open(root, a, entries[0]);
    if (entries.len == 0 or entries.len > 64) return error.SqlProgramLimitExceeded;
    const identity = if (root.identity.*) |*value| value else return error.Forbidden;
    if (root.managed_point_write != null) return error.UnsupportedSqlExecution;
    const revision = (entries[0].table.scope orelse return error.SqlStatementSnapshotRequired).revision;
    var native_count: usize = 0;
    var private_join = false;
    for (entries) |entry| {
        if (entry.table.managed_relational == null) {
            const t = entry.table;
            if (root.dynamic_snapshot != null or t.scope == null or t.private_generation != null or
                t.graph != null or t.external_base_source != null or t.partition_family != null or
                entry.request.search != null or entry.request.graph != null)
                return error.SqlStatementSnapshotRequired;
            if (t.scope.?.revision != revision) return error.CatalogGenerationChanged;
            native_count += 1;
            continue;
        }
        if (entry.table.managed_private_projections.len != 0) {
            if (root.managed_read.joinSource() == null) return error.UnsupportedSqlExecution;
            private_join = true;
        }
        if ((entry.table.scope orelse return error.InvalidSqlBackendResponse).revision != revision) return error.CatalogGenerationChanged;
        _ = try validateScan(root, entry);
    }
    const alloc = local.sql_memory_budget.reclaimingAllocator(a);
    const set = try alloc.create(RangeSet);
    set.* = .{ .alloc = alloc, .projections = .init(alloc), .cursors = &.{} };
    errdefer RangeSet.close(set);
    set.cursors = try alloc.alloc(catalog.Cursor, entries.len);
    const natives = try alloc.alloc(catalog.StatementScan, native_count);
    defer alloc.free(natives);
    var n: usize = 0;
    for (entries, set.cursors) |entry, *cursor| {
        if (entry.table.managed_relational == null) {
            natives[n] = entry;
            n += 1;
            continue;
        }
        const scan = try joinedRange(set.projections.allocator(), entry);
        const range = captureRange(root, a, identity, scan, revision) catch |err| {
            traceManagedReadFailure("capture", err);
            return err;
        };
        set.work_budget.constrain(range.own_work_budget);
        range.meter.remaining = &set.work_budget;
        cursor.* = range.cursor;
        set.managed[set.initialized] = range;
        set.initialized += 1;
    }
    // The native owner takes a single coordinated snapshot inside the
    // overlap of all managed retention intervals. Keep its cursors borrowed
    // until both confirmation and consumption have finished.
    if (natives.len != 0) {
        set.native = Adapter.openStatement(root, a, natives) catch |err| {
            traceManagedReadFailure("native", err);
            return err;
        };
        const borrowed = set.native.?.cursors;
        if (borrowed.len != natives.len) return error.InvalidSqlBackendResponse;
        n = 0;
        for (entries, set.cursors) |entry, *cursor| {
            if (entry.table.managed_relational != null) continue;
            cursor.* = borrowed[n];
            // A probe filter can carry exact values from the other side
            // of a join. Keep decrypted keys inside the local executor.
            if (private_join) {
                cursor.set_dynamic_filter = null;
                cursor.wants_exact_filter = null;
            }
            n += 1;
        }
    }
    for (set.managed[0..set.initialized]) |range| confirmRange(range) catch |err| {
        traceManagedReadFailure("confirm", err);
        return err;
    };
    return .{ .ptr = set, .cursors = set.cursors, .close = RangeSet.close };
}

fn validateScan(root: *Adapter, entry: catalog.StatementScan) !bool {
    if (root.active_transaction != null or root.staged != null or root.read_requirements.after_write != null or entry.table.read_authority != null)
        return error.SqlStatementSnapshotRequired;
    const request = entry.request;
    const mutation_preimage = request.include_primary_digest and entry.table.storage_mode == .relational and
        (root.managed_point_write == .update or root.managed_point_write == .delete);
    if ((request.conditions.len != 0 and root.managed_point_write != null) or request.index_equality != null or request.index_range != null or
        request.search != null or request.graph != null or request.text_predicate != null or
        (request.include_primary_digest and !mutation_preimage) or request.include_document or request.row_refs != null or
        request.physical_selection != null or request.after != null or request.before != null)
        return error.UnsupportedSqlExecution;
    return mutation_preimage;
}

fn open(root: *Adapter, a: A, entry: catalog.StatementScan) !catalog.StatementRead {
    const mutation_preimage = try validateScan(root, entry);
    const request = entry.request;
    const identity = if (root.identity.*) |*value| value else return error.Forbidden;
    if (request.primary_key == null or (!mutation_preimage and filterBeforeDecryption(entry))) {
        const range = try captureRange(root, a, identity, try asRange(entry), null);
        errdefer Range.close(range);
        try confirmRange(range);
        return .{ .ptr = range, .cursors = @as(*const [1]catalog.Cursor, &range.cursor), .close = Range.close };
    }
    const key = request.primary_key.?;
    const scope = entry.table.scope orelse return error.InvalidSqlBackendResponse;
    const expected = entry.table.managed_relational orelse return error.InvalidSqlBackendResponse;
    var condition_arena = std.heap.ArenaAllocator.init(a);
    errdefer condition_arena.deinit();
    const condition_alloc = condition_arena.allocator();
    const conditions = try condition_alloc.alloc(Point.PublicCondition, request.conditions.len);
    for (request.conditions, conditions) |condition, *bound| {
        const column = for (entry.table.columns) |column| {
            if (std.mem.eql(u8, column.path, condition.column)) break column;
        } else return error.UnsupportedSqlExecution;
        if (entry.table.isManagedPrivateColumn(column)) return error.Forbidden;
        bound.* = .{
            .column = try condition_alloc.dupe(u8, column.path),
            .op = condition.op,
            .operand = try local.sql_operators.cloneDatum(condition_alloc, condition.datum()),
        };
    }
    const wire = @import("../../../metadata/managed_table_birth.zig").PointRouteRequest;
    const key_hex = try wire.keyHexAlloc(a, key);
    defer a.free(key_hex);
    const owned_key = try a.dupe(u8, key);
    errdefer a.free(owned_key);
    const point = try a.create(Point);
    errdefer a.destroy(point);
    const lookup: wire = .{
        .target = .{ .database = scope.database, .namespace = scope.namespace, .table = scope.name },
        .key_hex = key_hex,
    };
    point.* = .{
        .alloc = a,
        .result = null,
        .key = owned_key,
        .columns = entry.table.columns,
        .private_names = entry.table.managed_private_columns,
        .public_preimage = mutation_preimage and root.managed_point_write == .update,
        .condition_arena = condition_arena,
        .conditions = conditions,
        .cursor = .{ .ptr = point, .next = Point.next, .close = Point.closeCursor, .order_satisfied = true },
    };
    point.cursor.managed_access = .{
        .path = .point,
        .public_conditions = @intCast(conditions.len),
        .public_columns_per_row = fields: {
            var count: u32 = 0;
            for (entry.table.columns) |column| {
                if (column.type != .bytea) count += 1;
            }
            break :fields count;
        },
        .private_cells_per_row = @intCast(entry.table.managed_private_projections.len),
    };
    if (mutation_preimage) {
        point.result = try root.server.readManagedRelationalPreimage(a, identity, lookup, entry.table.id, entry.table.physical_name, expected, if (root.managed_point_write == .update) .update else .delete, root.context);
    } else {
        const authority = try projectionAuthority(entry.table);
        try point.admitRead(request.managed_budget);
        point.result = try root.server.readManagedRelationalPoint(
            a,
            identity,
            lookup,
            entry.table.id,
            entry.table.physical_name,
            expected,
            0,
            authority,
            root.context,
        );
        errdefer if (point.result) |*hit| hit.deinit();
        try point.accountRead();
    }
    setRowBound(&point.cursor, @intFromBool(point.result != null));
    return .{ .ptr = point, .cursors = @as(*const [1]catalog.Cursor, &point.cursor), .close = Point.close };
}

test "managed casts bind every operand before grouping, ordering and joins" {
    const t = std.testing;
    const Scalar = local.sql_ast.Scalar;
    const value: Scalar = .{ .column = "secret" };
    var selected: PrivateColumns = .empty;
    const inputs: ScalarInputs = .{ .source = null, .target = .{ .table = "records" }, .names = &.{ "secret", "unused" }, .selected = &selected };
    inline for (.{ .bytea, .string, .integer, .number, .boolean, .uuid, .json }) |kind| {
        selected = .empty;
        const expr: Scalar = .{ .cast = .{ .type = kind, .operand = &value } };
        try t.expect(directKeys(&.{&expr}));
        try ScalarInputs.visitProjection(inputs, &expr);
        try t.expect(selected.count() == 1 and selected.isSet(0));
    }
    const named: Scalar = .{ .cast = .{ .type = .string, .operand = &value, .named_type = .{ .table = "custom" } } };
    const aggregate: Scalar = .{ .call = .{ .name = "sum", .args = &.{&value} } };
    const nested: Scalar = .{ .cast = .{ .type = .integer, .operand = &aggregate } };
    const unsupported: Scalar = .{ .cast = .{ .type = .array, .operand = &value } };
    const mismatched: Scalar = .{ .cast = .{ .type = .json, .element_type = .int64, .operand = &value } };
    try ScalarInputs.visitProjection(inputs, &nested);
    try t.expect(directAggregate(&nested));
    try t.expect(!directKeys(&.{&nested}));
    for ([_]*const Scalar{ &named, &unsupported, &mismatched }) |invalid| {
        try t.expect(!directKeys(&.{invalid}));
        try t.expectError(error.Forbidden, ScalarInputs.visitProjection(inputs, invalid));
    }
    var adapter: Adapter = undefined;
    for ([_][]const u8{
        "SELECT l.secret::text FROM records l JOIN labels r ON l.secret::text = r.tag::text",
        "SELECT l.secret::text, count(*) FROM records l JOIN labels r ON r.tag::text = l.secret::text GROUP BY l.secret::text ORDER BY l.secret::text",
    }) |sql| {
        var compiled = try local.sql_compiler.compile(t.allocator, sql, .{});
        defer compiled.deinit();
        try t.expect(configureRead(&adapter, compiled.statement));
    }
}

test "managed text conversions bind nested input and encoding dependencies" {
    const Scalar = local.sql_ast.Scalar;
    const data: Scalar = .{ .column = "payload" };
    const charset: Scalar = .{ .column = "charset_bytes" };
    const utf8: Scalar = .{ .literal = .{ .string = "UTF8" } };
    const encoding: Scalar = .{ .call = .{ .name = "convert_from", .args = &.{ &charset, &utf8 } } };
    const decoded: Scalar = .{ .call = .{ .name = "convert_from", .args = &.{ &data, &encoding } } };
    const folded: Scalar = .{ .call = .{ .name = "lower", .args = &.{&decoded} } };
    var selected: PrivateColumns = .empty;
    const inputs: ScalarInputs = .{
        .source = null,
        .target = .{ .table = "records" },
        .names = &.{ "payload", "unrelated", "charset_bytes" },
        .selected = &selected,
    };
    try ScalarInputs.visitProjection(inputs, &folded);
    try std.testing.expect(selected.isSet(0) and !selected.isSet(1) and selected.isSet(2));
    const malformed: Scalar = .{ .call = .{ .name = "convert_to", .args = &.{&folded} } };
    try std.testing.expectError(error.Forbidden, ScalarInputs.visitProjection(inputs, &malformed));
}

test "managed pgcrypto convert binds data and both nested encoding grants" {
    const Scalar = local.sql_ast.Scalar;
    const data: Scalar = .{ .column = "payload" };
    const source: Scalar = .{ .column = "input_charset" };
    const dest: Scalar = .{ .column = "output_charset" };
    const utf8: Scalar = .{ .literal = .{ .string = "UTF8" } };
    const from: Scalar = .{ .call = .{ .name = "convert_from", .args = &.{ &source, &utf8 } } };
    const to: Scalar = .{ .call = .{ .name = "convert_from", .args = &.{ &dest, &utf8 } } };
    inline for (.{ "convert", "pg_catalog\x00convert" }) |name| {
        var selected: PrivateColumns = .empty;
        const inputs: ScalarInputs = .{
            .source = null,
            .target = .{ .table = "records" },
            .names = &.{ "payload", "unused", "input_charset", "output_charset" },
            .selected = &selected,
        };
        const expression: Scalar = .{ .call = .{ .name = name, .args = &.{ &data, &from, &to } } };
        try ScalarInputs.visitProjection(inputs, &expression);
        try std.testing.expect(selected.isSet(0) and !selected.isSet(1) and selected.isSet(2) and selected.isSet(3));
        try std.testing.expect(!constantAssignment(&expression, 32));
        const malformed: Scalar = .{ .call = .{ .name = name, .args = &.{ &data, &from } } };
        try std.testing.expectError(error.Forbidden, ScalarInputs.visitProjection(inputs, &malformed));
    }
}

test "managed exact search binds both score operands before ranking" {
    const Scalar = local.sql_ast.Scalar;
    const document: Scalar = .{ .column = "document" };
    const query: Scalar = .{ .column = "query" };
    const aggregate: Scalar = .{ .call = .{ .name = "max", .args = &.{&query} } };
    for ([_][]const u8{ "cosine_similarity", "term_coverage" }) |name| {
        var selected: PrivateColumns = .empty;
        const inputs: ScalarInputs = .{
            .source = null,
            .target = .{ .table = "records" },
            .names = &.{ "document", "unused", "query" },
            .selected = &selected,
        };
        const score: Scalar = .{ .call = .{ .name = name, .args = &.{ &document, &query } } };
        try ScalarInputs.visitProjection(inputs, &score);
        try std.testing.expect(selected.isSet(0) and !selected.isSet(1) and selected.isSet(2));
        try std.testing.expect(!directAggregate(&score));
        try std.testing.expect(!constantAssignment(&score, 32));
        const malformed: Scalar = .{ .call = .{ .name = name, .args = &.{&document} } };
        try std.testing.expectError(error.Forbidden, ScalarInputs.visitProjection(null, &malformed));
        const nested: Scalar = .{ .call = .{ .name = name, .args = &.{ &document, &aggregate } } };
        try ScalarInputs.visitProjection(inputs, &nested);
        try std.testing.expect(directAggregate(&nested));
        try std.testing.expectError(error.Forbidden, ScalarInputs.visit(inputs, &nested, false, 32));
    }
}

test "managed cosine similarity binds JSON conversions and keeps aggregates out of row predicates" {
    const Scalar = local.sql_ast.Scalar;
    const text: Scalar = .{ .column = "embedding" };
    const search: Scalar = .{ .column = "search" };
    const left: Scalar = .{ .cast = .{ .operand = &text, .type = .json, .element_type = .jsonb } };
    const right: Scalar = .{ .cast = .{ .operand = &search, .type = .json } };
    const score: Scalar = .{ .call = .{ .name = "cosine_similarity", .args = &.{ &left, &right } } };
    var selected: PrivateColumns = .empty;
    const inputs: ScalarInputs = .{ .source = null, .target = .{ .table = "records" }, .names = &.{ "embedding", "unused", "search" }, .selected = &selected };
    try ScalarInputs.visitProjection(inputs, &score);
    try std.testing.expect(selected.isSet(0) and selected.isSet(2) and selected.count() == 2);
    const aggregate: Scalar = .{ .call = .{ .name = "max", .args = &.{&text} } };
    const nested: Scalar = .{ .cast = left.cast.withOperand(&aggregate) };
    try ScalarInputs.visitProjection(inputs, &nested);
    try std.testing.expect(directAggregate(&nested));
    try std.testing.expectError(error.Forbidden, ScalarInputs.visit(inputs, &nested, false, 32));
    const invalid: Scalar = .{ .cast = .{ .operand = &text, .type = .json, .element_type = .int32 } };
    try std.testing.expectError(error.Forbidden, ScalarInputs.visitProjection(inputs, &invalid));
    try std.testing.expectError(error.Forbidden, ScalarInputs.visit(inputs, &left, false, 1));
}

test "managed text extraction binds protected delimiters and positions" {
    const Scalar = local.sql_ast.Scalar;
    const text: Scalar = .{ .literal = .{ .string = "one-two" } };
    const delimiter: Scalar = .{ .column = "delimiter" };
    const position: Scalar = .{ .column = "position" };
    const part: Scalar = .{ .call = .{ .name = "split_part", .args = &.{ &text, &delimiter, &position } } };
    var selected: PrivateColumns = .empty;
    const inputs: ScalarInputs = .{
        .source = null,
        .target = .{ .table = "records" },
        .names = &.{ "position", "unrelated", "delimiter" },
        .selected = &selected,
    };
    try ScalarInputs.visitProjection(inputs, &part);
    try std.testing.expect(selected.isSet(0) and !selected.isSet(1) and selected.isSet(2));
    try std.testing.expect(!directAggregate(&part));
    const malformed: Scalar = .{ .call = .{ .name = "split_part", .args = &.{ &text, &delimiter } } };
    try std.testing.expectError(error.Forbidden, ScalarInputs.visitProjection(inputs, &malformed));
}

test "managed pattern matching binds both the text and pattern" {
    const Scalar = local.sql_ast.Scalar;
    const text: Scalar = .{ .column = "source" };
    const pattern: Scalar = .{ .column = "pattern" };
    for ([_]Scalar.Binary{ .like, .ilike }) |op| {
        const expr: Scalar = .{ .binary = .{ .op = op, .left = &text, .right = &pattern } };
        var selected: PrivateColumns = .empty;
        const inputs: ScalarInputs = .{
            .source = null,
            .target = .{ .table = "records" },
            .names = &.{ "source", "unused", "pattern" },
            .selected = &selected,
        };
        try ScalarInputs.visitProjection(inputs, &expr);
        try std.testing.expect(selected.isSet(0) and !selected.isSet(1) and selected.isSet(2));
        const quote: Scalar = .{ .column = "unused" };
        const mode: Scalar = .{ .literal = .{ .boolean = op == .ilike } };
        const args = [_]*const Scalar{ &text, &pattern, &quote, &mode };
        const escaped: Scalar = .{ .call = .{ .name = "$like_escape", .args = &args } };
        selected = .empty;
        try ScalarInputs.visitProjection(inputs, &escaped);
        try std.testing.expectEqual(@as(usize, 3), selected.count());
        const incomplete: Scalar = .{ .call = .{ .name = "$like_escape", .args = args[0..3] } };
        try std.testing.expectError(error.Forbidden, ScalarInputs.visitProjection(inputs, &incomplete));
    }
}

test "managed text slices bind optional width and trim inputs before execution" {
    const Scalar = local.sql_ast.Scalar;
    const text: Scalar = .{ .literal = .{ .string = "abc" } };
    const start: Scalar = .{ .column = "start" };
    const width: Scalar = .{ .column = "width" };
    const chars: Scalar = .{ .column = "chars" };
    var selected: PrivateColumns = .empty;
    const inputs: ScalarInputs = .{
        .source = null,
        .target = .{ .table = "records" },
        .names = &.{ "start", "unused", "width", "chars" },
        .selected = &selected,
    };
    const suffix: Scalar = .{ .call = .{ .name = "substring", .args = &.{ &text, &start } } };
    try ScalarInputs.visitProjection(inputs, &suffix);
    try std.testing.expectEqual(1, selected.count());
    try std.testing.expect(selected.isSet(0));
    const slice: Scalar = .{ .call = .{ .name = "substr", .args = &.{ &text, &start, &width } } };
    const trimmed: Scalar = .{ .call = .{ .name = "btrim", .args = &.{ &slice, &chars } } };
    try ScalarInputs.visitProjection(inputs, &trimmed);
    try std.testing.expect(selected.isSet(0) and !selected.isSet(1) and selected.isSet(2) and selected.isSet(3));
    try std.testing.expect(!directAggregate(&trimmed));
    const malformed: Scalar = .{ .call = .{ .name = "substring", .args = &.{ &text, &start, &width, &chars } } };
    try std.testing.expectError(error.Forbidden, ScalarInputs.visitProjection(inputs, &malformed));
}

test "managed numeric and variadic expressions check hidden arguments before and after aggregation" {
    const Scalar = local.sql_ast.Scalar;
    const separator: Scalar = .{ .column = "separator" };
    const number: Scalar = .{ .column = "number" };
    const divisor: Scalar = .{ .column = "divisor" };
    const label: Scalar = .{ .literal = .{ .string = "result" } };
    const magnitude: Scalar = .{ .call = .{ .name = "abs", .args = &.{&number} } };
    const remainder: Scalar = .{ .call = .{ .name = "mod", .args = &.{ &magnitude, &divisor } } };
    const formatted: Scalar = .{ .call = .{ .name = "concat_ws", .args = &.{ &separator, &label, &remainder } } };
    var selected: PrivateColumns = .empty;
    const inputs: ScalarInputs = .{
        .source = null,
        .target = .{ .table = "records" },
        .names = &.{ "number", "unused", "divisor", "separator" },
        .selected = &selected,
    };
    try ScalarInputs.visitProjection(inputs, &formatted);
    try std.testing.expect(selected.isSet(0) and !selected.isSet(1) and selected.isSet(2) and selected.isSet(3));
    try std.testing.expect(!directAggregate(&formatted));
    const aggregate: Scalar = .{ .call = .{ .name = "sum", .args = &.{&remainder} } };
    try std.testing.expect(directAggregate(&aggregate));
    const nested: Scalar = .{ .call = .{ .name = "round", .args = &.{ &aggregate, &divisor } } };
    try ScalarInputs.visitProjection(inputs, &nested);
    try std.testing.expect(directAggregate(&nested));
    try std.testing.expectError(error.Forbidden, ScalarInputs.visit(inputs, &nested, false, 32));
    const malformed: Scalar = .{ .call = .{ .name = "concat_ws", .args = &.{&separator} } };
    try std.testing.expectError(error.Forbidden, ScalarInputs.visitProjection(inputs, &malformed));
}

test "managed text padding binds private width and fill inputs" {
    const Scalar = local.sql_ast.Scalar;
    const label: Scalar = .{ .literal = .{ .string = "row" } };
    const width: Scalar = .{ .column = "width" };
    const fill: Scalar = .{ .column = "fill" };
    const capitalized: Scalar = .{ .call = .{ .name = "initcap", .args = &.{&fill} } };
    const padded: Scalar = .{ .call = .{ .name = "lpad", .args = &.{ &label, &width, &capitalized } } };
    var selected: PrivateColumns = .empty;
    const inputs: ScalarInputs = .{
        .source = null,
        .target = .{ .table = "records" },
        .names = &.{ "width", "unused", "fill" },
        .selected = &selected,
    };
    try ScalarInputs.visitProjection(inputs, &padded);
    try std.testing.expect(selected.isSet(0) and !selected.isSet(1) and selected.isSet(2));
    const malformed: Scalar = .{ .call = .{ .name = "rpad", .args = &.{&label} } };
    try std.testing.expectError(error.Forbidden, ScalarInputs.visitProjection(inputs, &malformed));
}

test "managed overlay binds private repetition and optional removal count" {
    const Scalar = local.sql_ast.Scalar;
    const text: Scalar = .{ .literal = .{ .string = "abc" } };
    const code: Scalar = .{ .literal = .{ .integer = 88 } };
    const character: Scalar = .{ .call = .{ .name = "chr", .args = &.{&code} } };
    const copies: Scalar = .{ .column = "copies" };
    const replacement: Scalar = .{ .call = .{ .name = "repeat", .args = &.{ &character, &copies } } };
    const start: Scalar = .{ .literal = .{ .integer = 2 } };
    const length: Scalar = .{ .column = "removed" };
    const args = [_]*const Scalar{ &text, &replacement, &start, &length };
    var selected: PrivateColumns = .empty;
    const inputs: ScalarInputs = .{
        .source = null,
        .target = .{ .table = "records" },
        .names = &.{ "copies", "unused", "removed" },
        .selected = &selected,
    };
    const implicit: Scalar = .{ .call = .{ .name = "overlay", .args = args[0..3] } };
    try ScalarInputs.visitProjection(inputs, &implicit);
    try std.testing.expect(selected.isSet(0) and !selected.isSet(1) and !selected.isSet(2));
    const explicit: Scalar = .{ .call = .{ .name = "overlay", .args = &args } };
    try ScalarInputs.visitProjection(inputs, &explicit);
    try std.testing.expect(selected.isSet(0) and !selected.isSet(1) and selected.isSet(2));
    const malformed: Scalar = .{ .call = .{ .name = "overlay", .args = args[0..2] } };
    try std.testing.expectError(error.Forbidden, ScalarInputs.visitProjection(inputs, &malformed));
}

test "managed regex plans bind concatenation, replacement and optional flags" {
    const Scalar = local.sql_ast.Scalar;
    const text: Scalar = .{ .column = "source" };
    const prefix: Scalar = .{ .literal = .{ .string = "^" } };
    const suffix: Scalar = .{ .column = "pattern" };
    const pattern: Scalar = .{ .binary = .{ .op = .concat, .left = &prefix, .right = &suffix } };
    const replacement: Scalar = .{ .column = "replacement" };
    const flags: Scalar = .{ .column = "flags" };
    const args = [_]*const Scalar{ &text, &pattern, &replacement, &flags };
    var selected: PrivateColumns = .empty;
    const inputs: ScalarInputs = .{
        .source = null,
        .target = .{ .table = "records" },
        .names = &.{ "source", "pattern", "replacement", "flags", "unused" },
        .selected = &selected,
    };
    for ([_][]const u8{ "regexp_like", "regexp_count", "regexp_instr", "regexp_substr" }) |name| {
        selected = .empty;
        const expr: Scalar = .{ .call = .{ .name = name, .args = args[0..2] } };
        try ScalarInputs.visitProjection(inputs, &expr);
        try std.testing.expect(selected.count() == 2 and selected.isSet(0) and selected.isSet(1));
        try std.testing.expect(!directAggregate(&expr));
    }
    selected = .empty;
    const replace: Scalar = .{ .call = .{ .name = "regexp_replace", .args = &args } };
    try ScalarInputs.visitProjection(inputs, &replace);
    try std.testing.expect(selected.count() == 4 and !selected.isSet(4));
    const malformed: Scalar = .{ .call = .{ .name = "regexp_replace", .args = args[0..2] } };
    try std.testing.expectError(error.Forbidden, ScalarInputs.visitProjection(inputs, &malformed));
}

test "managed phonetic plans bind both private inputs and preserve the closed function list" {
    const Scalar = local.sql_ast.Scalar;
    const left: Scalar = .{ .column = "first_name" };
    const right: Scalar = .{ .column = "alias" };
    const args = [_]*const Scalar{ &left, &right };
    var selected: PrivateColumns = .empty;
    const inputs: ScalarInputs = .{
        .source = null,
        .target = .{ .table = "records" },
        .names = &.{ "first_name", "alias", "unused" },
        .selected = &selected,
    };
    const code: Scalar = .{ .call = .{ .name = "soundex", .args = args[0..1] } };
    try ScalarInputs.visitProjection(inputs, &code);
    try std.testing.expect(selected.count() == 1 and selected.isSet(0));
    selected = .empty;
    const score: Scalar = .{ .call = .{ .name = "difference", .args = &args } };
    try ScalarInputs.visitProjection(inputs, &score);
    try std.testing.expect(selected.count() == 2 and !selected.isSet(2));
    try std.testing.expect(!directAggregate(&score));
    const malformed: Scalar = .{ .call = .{ .name = "difference", .args = args[0..1] } };
    try std.testing.expectError(error.Forbidden, ScalarInputs.visitProjection(inputs, &malformed));
    const denied: Scalar = .{ .call = .{ .name = "current_setting", .args = args[0..1] } };
    try std.testing.expectError(error.Forbidden, ScalarInputs.visitProjection(inputs, &denied));
}

test "managed array plans bind private delimiters, null markers and lookup arguments" {
    const Scalar = local.sql_ast.Scalar;
    const source: Scalar = .{ .column = "tags" };
    const delimiter: Scalar = .{ .column = "separator" };
    const marker: Scalar = .{ .column = "marker" };
    const needle: Scalar = .{ .column = "needle" };
    const start: Scalar = .{ .column = "offset" };
    const parts = [_]*const Scalar{ &source, &delimiter, &marker };
    const split: Scalar = .{ .call = .{ .name = "string_to_array", .args = &parts } };
    const args = [_]*const Scalar{ &split, &needle, &start };
    var selected: PrivateColumns = .empty;
    const inputs: ScalarInputs = .{
        .source = null,
        .target = .{ .table = "records" },
        .names = &.{ "tags", "separator", "marker", "needle", "offset", "unused" },
        .selected = &selected,
    };
    const size: Scalar = .{ .call = .{ .name = "cardinality", .args = args[0..1] } };
    try ScalarInputs.visitProjection(inputs, &size);
    try std.testing.expect(selected.count() == 3 and selected.isSet(0) and selected.isSet(1) and selected.isSet(2));
    selected = .empty;
    const position: Scalar = .{ .call = .{ .name = "array_position", .args = &args } };
    try ScalarInputs.visitProjection(inputs, &position);
    try std.testing.expect(selected.count() == 5 and !selected.isSet(5));
    try std.testing.expect(!directAggregate(&position));
    selected = .empty;
    const cell: Scalar = .{ .call = .{ .name = "$array_subscript", .args = &.{ &split, &start } } };
    try ScalarInputs.visitProjection(inputs, &cell);
    try std.testing.expect(selected.count() == 4 and selected.isSet(4) and !selected.isSet(3));
    const mode: Scalar = .{ .literal = .{ .boolean = false } };
    const comparison: Scalar = .{ .literal = .{ .integer = 0 } };
    const any: Scalar = .{ .call = .{ .name = "$array_quantified", .args = &.{ &needle, &split, &comparison, &mode } } };
    const like: Scalar = .{ .call = .{ .name = "$array_pattern_quantified", .args = &.{ &needle, &split, &mode, &mode, &mode } } };
    for ([_]*const Scalar{ &any, &like }) |expr| {
        selected = .empty;
        try ScalarInputs.visitProjection(inputs, expr);
        try std.testing.expect(selected.count() == 4 and selected.isSet(3) and !selected.isSet(4));
    }
    selected = .empty;
    const append: Scalar = .{ .call = .{ .name = "array_append", .args = &.{ &split, &needle } } };
    const prepend: Scalar = .{ .call = .{ .name = "array_prepend", .args = &.{ &start, &split } } };
    const cat: Scalar = .{ .call = .{ .name = "array_cat", .args = &.{ &prepend, &append } } };
    try ScalarInputs.visitProjection(inputs, &cat);
    try std.testing.expect(selected.count() == 5 and !selected.isSet(5));
    const invalid: Scalar = .{ .call = .{ .name = "array_cat", .args = &.{&append} } };
    try std.testing.expectError(error.Forbidden, ScalarInputs.visitProjection(inputs, &invalid));
    const malformed: Scalar = .{ .call = .{ .name = "string_to_array", .args = parts[0..1] } };
    const nested: Scalar = .{ .call = .{ .name = "cardinality", .args = &.{&malformed} } };
    try std.testing.expectError(error.Forbidden, ScalarInputs.visitProjection(inputs, &nested));
}

test "managed JSONB binds object keys, unselected values and dynamic paths" {
    const Scalar = local.sql_ast.Scalar;
    const key: Scalar = .{ .column = "key" };
    const value: Scalar = .{ .column = "value" };
    const hidden: Scalar = .{ .column = "fallback" };
    const path: Scalar = .{ .column = "path" };
    const child: Scalar = .{ .column = "child" };
    const second_key: Scalar = .{ .column = "other_key" };
    const fields = [_]*const Scalar{ &key, &value, &second_key, &hidden };
    const object: Scalar = .{ .call = .{ .name = "jsonb_build_object", .args = &fields } };
    const extract: Scalar = .{ .call = .{ .name = "jsonb_extract_path_text", .args = &.{ &object, &path, &child } } };
    var selected: PrivateColumns = .empty;
    const inputs: ScalarInputs = .{
        .source = null,
        .target = .{ .table = "records" },
        .names = &.{ "key", "value", "fallback", "path", "child", "other_key", "unused" },
        .selected = &selected,
    };
    try ScalarInputs.visitProjection(inputs, &extract);
    try std.testing.expect(selected.count() == 6 and !selected.isSet(6));
    try std.testing.expect(!directAggregate(&extract));
    selected = .empty;
    const lookup: Scalar = .{ .binary = .{ .op = .json_get, .left = &object, .right = &path } };
    const text: Scalar = .{ .binary = .{ .op = .json_text, .left = &lookup, .right = &child } };
    try ScalarInputs.visitProjection(inputs, &text);
    try std.testing.expect(selected.count() == 6 and !selected.isSet(6));
    const odd: Scalar = .{ .call = .{ .name = "jsonb_build_object", .args = fields[0..3] } };
    const nested: Scalar = .{ .call = .{ .name = "jsonb_typeof", .args = &.{&odd} } };
    try std.testing.expectError(error.Forbidden, ScalarInputs.visitProjection(inputs, &nested));
    const missing: Scalar = .{ .call = .{ .name = "jsonb_extract_path", .args = &.{&object} } };
    try std.testing.expectError(error.Forbidden, ScalarInputs.visitProjection(inputs, &missing));
}

test "managed pgcrypto OpenPGP decryption binds passphrases and optional settings" {
    const Scalar = local.sql_ast.Scalar;
    const packet: Scalar = .{ .column = "packet" };
    const password: Scalar = .{ .column = "password" };
    const options: Scalar = .{ .column = "options" };
    const args = [_]*const Scalar{ &packet, &password, &options, &packet };
    var selected: PrivateColumns = .empty;
    const inputs: ScalarInputs = .{
        .source = null,
        .target = .{ .table = "records" },
        .names = &.{ "packet", "password", "options", "unused" },
        .selected = &selected,
    };
    for ([_][]const u8{ "pgp_sym_decrypt", "pgp_sym_decrypt_bytea" }) |name| {
        for (1..5) |arity| {
            selected = .empty;
            const expression: Scalar = .{ .call = .{ .name = name, .args = args[0..arity] } };
            if (arity == 2 or arity == 3) {
                try ScalarInputs.visitProjection(inputs, &expression);
                try std.testing.expectEqual(arity, selected.count());
                try std.testing.expect(selected.isSet(0) and selected.isSet(1));
                try std.testing.expectEqual(arity == 3, selected.isSet(2));
                try std.testing.expect(!selected.isSet(3));
            } else {
                try std.testing.expectError(error.Forbidden, ScalarInputs.visitProjection(inputs, &expression));
            }
        }
    }
    // Randomized encryption cannot participate in a replayable row expression.
    const encrypt: Scalar = .{ .call = .{ .name = "pgp_sym_encrypt_bytea", .args = args[0..2] } };
    const nested: Scalar = .{ .call = .{ .name = "pgp_sym_decrypt_bytea", .args = &.{ &encrypt, &password } } };
    try std.testing.expectError(error.Forbidden, ScalarInputs.visitProjection(inputs, &nested));
}

test "managed pgcrypto encryption binds every operand only in final projections" {
    const Scalar = local.sql_ast.Scalar;
    const value: Scalar = .{ .column = "value" };
    const password: Scalar = .{ .column = "password" };
    const options: Scalar = .{ .column = "options" };
    const args = [_]*const Scalar{ &value, &password, &options, &value };
    var selected: PrivateColumns = .empty;
    const inputs: ScalarInputs = .{
        .source = null,
        .target = .{ .table = "records" },
        .names = &.{ "value", "password", "options", "unused" },
        .selected = &selected,
    };
    const parameter: Scalar = .{ .literal = .{ .parameter = 1 } };
    inline for (.{ .string, .bytea }) |kind| {
        const typed: Scalar = .{ .cast = .{ .operand = &parameter, .type = kind } };
        const hidden: Scalar = .{ .cast = .{ .operand = &password, .type = kind } };
        try ScalarInputs.visit(inputs, &typed, false, 32);
        selected = .empty;
        try ScalarInputs.visit(inputs, &hidden, false, 32);
        try std.testing.expect(selected.count() == 1 and selected.isSet(1));
    }
    for ([_][]const u8{ "pgp_sym_encrypt", "pgp_sym_encrypt_bytea", "pgp_pub_encrypt", "pgp_pub_encrypt_bytea" }) |name| {
        for (1..5) |arity| {
            selected = .empty;
            const expr: Scalar = .{ .call = .{ .name = name, .args = args[0..arity] } };
            try std.testing.expectError(error.Forbidden, ScalarInputs.visitProjection(inputs, &expr));
            if (arity != 2 and arity != 3) {
                try std.testing.expectError(error.Forbidden, ScalarInputs.visitOutput(inputs, &expr));
                continue;
            }
            try ScalarInputs.visitOutput(inputs, &expr);
            try std.testing.expectEqual(arity, selected.count());
            try std.testing.expect(selected.isSet(0) and selected.isSet(1) and selected.isSet(2) == (arity == 3));
            const column: local.sql_ast.Projection = .{ .alias = "packet", .expression = &expr };
            var aggregate: ?bool = null;
            var query: local.sql_ast.Select = .{ .columns = &.{column} };
            try std.testing.expect(directOutput(&query, column, &expr, &aggregate));
            query.order_by = &.{.{ .field = "packet" }};
            try std.testing.expect(!directOutput(&query, column, &expr, &aggregate));
            query.order_by = &.{.{ .position = 1 }};
            try std.testing.expect(!directOutput(&query, column, &expr, &aggregate));
            query.order_by = &.{};
            query.distinct = &.{};
            try std.testing.expect(!directOutput(&query, column, &expr, &aggregate));
        }
    }
}

test "managed pgcrypto byte access requires source, both offsets and replacement grants" {
    const Scalar = local.sql_ast.Scalar;
    const data: Scalar = .{ .column = "payload" };
    const write_at: Scalar = .{ .column = "write_at" };
    const replacement: Scalar = .{ .column = "replacement" };
    const read_at: Scalar = .{ .column = "read_at" };
    var selected: PrivateColumns = .empty;
    const inputs: ScalarInputs = .{
        .source = null,
        .target = .{ .table = "records" },
        .names = &.{ "payload", "write_at", "replacement", "read_at", "unrelated" },
        .selected = &selected,
    };
    inline for (.{ "", "pg_catalog\x00" }) |prefix| {
        inline for (.{ "byte", "bit" }) |unit| {
            selected = .empty;
            const write: Scalar = .{ .call = .{ .name = prefix ++ "set_" ++ unit, .args = &.{ &data, &write_at, &replacement } } };
            const read: Scalar = .{ .call = .{ .name = prefix ++ "get_" ++ unit, .args = &.{ &write, &read_at } } };
            try ScalarInputs.visitProjection(inputs, &read);
            try std.testing.expect(selected.count() == 4 and !selected.isSet(4));

            selected = .empty;
            const count: Scalar = .{ .call = .{ .name = prefix ++ "bit_count", .args = &.{&write} } };
            try ScalarInputs.visitProjection(inputs, &count);
            try std.testing.expect(selected.count() == 3 and !selected.isSet(3) and !selected.isSet(4));
            const malformed: Scalar = .{ .call = .{ .name = prefix ++ "set_" ++ unit, .args = &.{ &data, &write_at } } };
            try std.testing.expectError(error.Forbidden, ScalarInputs.visitProjection(inputs, &malformed));
        }
    }
    const misplaced: Scalar = .{ .call = .{ .name = "bit_count", .args = &.{ &data, &read_at } } };
    try std.testing.expectError(error.Forbidden, ScalarInputs.visitProjection(inputs, &misplaced));
}

test "managed pgcrypto armor binds optional header arrays and skips unrelated columns" {
    const Scalar = local.sql_ast.Scalar;
    const data: Scalar = .{ .column = "payload" };
    const name: Scalar = .{ .column = "header" };
    const value: Scalar = .{ .column = "value" };
    const keys: Scalar = .{ .call = .{ .name = "$array", .args = &.{&name} } };
    const values: Scalar = .{ .call = .{ .name = "$array", .args = &.{&value} } };
    const encoded: Scalar = .{ .call = .{ .name = "armor", .args = &.{ &data, &keys, &values } } };
    const decoded: Scalar = .{ .call = .{ .name = "dearmor", .args = &.{&encoded} } };
    const recipient: Scalar = .{ .call = .{ .name = "pgp_key_id", .args = &.{&decoded} } };
    var selected: PrivateColumns = .empty;
    const inputs: ScalarInputs = .{
        .source = null,
        .target = .{ .table = "records" },
        .names = &.{ "payload", "header", "value", "other" },
        .selected = &selected,
    };
    try ScalarInputs.visitProjection(inputs, &recipient);
    try std.testing.expect(selected.count() == 3 and !selected.isSet(3));
    selected = .empty;
    const simple: Scalar = .{ .call = .{ .name = "armor", .args = &.{&data} } };
    try ScalarInputs.visitProjection(inputs, &simple);
    try std.testing.expect(selected.count() == 1 and selected.isSet(0));
    const invalid: Scalar = .{ .call = .{ .name = "armor", .args = &.{ &data, &keys } } };
    try std.testing.expectError(error.Forbidden, ScalarInputs.visitProjection(inputs, &invalid));
    const aggregate: Scalar = .{ .call = .{ .name = "count", .star = true, .args = &.{} } };
    const nested: Scalar = .{ .call = .{ .name = "$array", .args = &.{&aggregate} } };
    try ScalarInputs.visitProjection(inputs, &nested);
    try std.testing.expect(directAggregate(&nested));
    try std.testing.expectError(error.Forbidden, ScalarInputs.visit(inputs, &nested, false, 32));
}

test "managed pgcrypto AES binds data key IV and mode before opening scans" {
    const Scalar = local.sql_ast.Scalar;
    const data: Scalar = .{ .column = "payload" };
    const key: Scalar = .{ .column = "key_material" };
    const iv: Scalar = .{ .column = "initial" };
    const mode: Scalar = .{ .column = "mode" };
    const args = [_]*const Scalar{ &data, &key, &iv, &mode };
    var selected: PrivateColumns = .empty;
    const inputs: ScalarInputs = .{
        .source = null,
        .target = .{ .table = "records" },
        .names = &.{ "payload", "key_material", "initial", "mode", "unrelated" },
        .selected = &selected,
    };
    for ([_][]const u8{ "encrypt_iv", "decrypt_iv", "encrypt", "decrypt" }) |name| {
        selected = .empty;
        const explicit = std.mem.endsWith(u8, name, "_iv");
        const args3 = [_]*const Scalar{ &data, &key, &mode };
        const call: Scalar = .{ .call = .{ .name = name, .args = if (explicit) &args else &args3 } };
        try ScalarInputs.visitProjection(inputs, &call);
        try std.testing.expect(selected.isSet(0) and selected.isSet(1) and selected.isSet(3));
        try std.testing.expectEqual(explicit, selected.isSet(2));
        try std.testing.expect(!selected.isSet(4));
        const wrong: Scalar = .{ .call = .{ .name = name, .args = if (explicit) &args3 else &args } };
        try std.testing.expectError(error.Forbidden, ScalarInputs.visitProjection(inputs, &wrong));
    }
    const nested: Scalar = .{ .call = .{ .name = "count", .star = true, .args = &.{} } };
    const invalid: Scalar = .{ .call = .{ .name = "decrypt_iv", .args = &.{ &data, &key, &nested, &mode } } };
    try std.testing.expectError(error.Forbidden, ScalarInputs.visitProjection(inputs, &invalid));
}

test "managed page delivery keeps narrower scan authority and lifetime across Execute" {
    var stale = std.atomic.Value(bool).init(true);
    const original: local.api_operation.RequestContext = .{
        .deadline_ns = std.math.maxInt(u64) - 1,
        .cancellation = local.api_operation.CancellationToken.fromAtomic(&stale),
        .forbid_managed_field_decryption = true,
    };
    const execute: local.api_operation.RequestContext = .{ .deadline_ns = std.math.maxInt(u64) };
    var slot: Adapter.PageRequest = .{ .active = &execute };
    const page = try Adapter.PageRequest.current(&slot, original);
    try page.ensureActive();
    try std.testing.expect(page.forbid_managed_field_decryption);
    try std.testing.expectEqual(original.deadline_ns, page.deadline_ns);
    slot.active = null;
    const inactive = try Adapter.PageRequest.current(&slot, original);
    try std.testing.expectError(error.Canceled, inactive.ensureActive());
}

test "managed page delivery checks the current Execute even at EOF and releases its borrow" {
    const Check = struct {
        calls: usize = 0,
        fn check(raw: *const anyopaque) !void {
            const self: *@This() = @ptrCast(@alignCast(@constCast(raw)));
            self.calls += 1;
            if (self.calls == 2) return error.DeadlineExceeded;
        }
    };
    var check: Check = .{};
    const active: local.api_operation.RequestContext = .{ .cancellation = .{ .ptr = &check, .check_fn = Check.check } };
    var request: Adapter.PageRequest = .{ .active = &active };
    var range: Range = .{
        .alloc = std.testing.allocator,
        .admitted = undefined,
        .context = .{},
        .page_request = &request,
        .columns = &.{},
        .private_names = &.{},
        .captures = &.{},
        .cursor = undefined,
    };
    try std.testing.expectError(error.DeadlineExceeded, Range.next(&range, std.testing.allocator, 1));
    try std.testing.expectEqual(2, check.calls);
    request.active = null;
    try std.testing.expectError(error.SqlStatementSnapshotRequired, Range.next(&range, std.testing.allocator, 1));
    try std.testing.expectEqual(2, check.calls);
}

test "managed point admits work at capture and charges hits and misses" {
    const t = std.testing;
    const scans = [_]catalog.StatementScan{.{
        .table = .{
            .id = 7,
            .physical_name = "table:7",
            .schema_version = 1,
            .managed_relational = .{ .policy_id = @splat(1), .generation = 1, .catalog_epoch = 1 },
            .columns = &.{.{ .name = "notes", .path = "notes", .type = .bytea }},
        },
        .request = .{ .fields = &.{"notes"}, .limit = 8, .primary_key = "k" },
    }};
    var arena = std.heap.ArenaAllocator.init(t.allocator);
    defer arena.deinit();
    const defaults = try catalog.StatementScan.withManagedBudget(arena.allocator(), &scans, .{});
    try t.expect(defaults.ptr == scans[0..].ptr);
    var point: Point = .{
        .alloc = t.allocator,
        .result = null,
        .key = "k",
        .public_preimage = false,
        .columns = scans[0].table.columns,
        .private_names = &.{"notes"},
        .conditions = &.{},
        .condition_arena = std.heap.ArenaAllocator.init(t.allocator),
        .cursor = .{
            .ptr = &arena,
            .next = Point.next,
            .close = Point.closeCursor,
            .managed_access = .{ .path = .point, .public_conditions = 0, .private_cells_per_row = 1 },
        },
    };
    defer point.condition_arena.deinit();
    for ([_]catalog.ManagedReadBudget{ .{ .owner_pages = 0 }, .{ .records = 0 } }) |limits| {
        const entries = try catalog.StatementScan.withManagedBudget(arena.allocator(), defaults, limits);
        try t.expectError(error.SqlProgramLimitExceeded, point.admitRead(entries[0].request.managed_budget));
        try t.expect(point.cursor.managed_meter == null);
        try t.expectEqual(1024, try defaults[0].request.managed_budget.nextRecords());
        point.own_work_budget = .{};
    }
    for ([_]bool{ false, true }) |found| {
        point.own_work_budget = .{};
        try point.admitRead(scans[0].request.withManagedBudget(.{ .owner_pages = 1, .records = 1 }).managed_budget);
        if (found) {
            const buffer = try t.allocator.dupe(u8, "{}ok");
            point.result = .{ .alloc = t.allocator, .buffer = buffer, .row = .{ .json = buffer[0..2], .private_value = buffer[2..] } };
        }
        defer if (point.result) |*hit| hit.deinit();
        try point.accountRead();
        const meter = point.cursor.managed_meter.?;
        try t.expectEqual(1, meter.work.owner_pages);
        try t.expectEqual(1, meter.work.records_examined);
        try t.expectEqual(1, meter.work.primary_lookups);
        try t.expectEqual(@as(u64, @intFromBool(found)), meter.work.decrypted_cells);
        try t.expectEqual(@as(u64, if (found) 4 else 0), meter.work.projected_bytes);
        try t.expectError(error.SqlProgramLimitExceeded, point.accountRead());
    }
}

test "managed joined readers charge public scoring and empty pages before hydration" {
    const t = std.testing;
    var budget: catalog.ManagedReadBudget = .{ .records = 3001, .owner_pages = 5 };
    var first: catalog.ManagedMeter = .{ .remaining = &budget };
    var second: catalog.ManagedMeter = .{ .remaining = &budget };
    for ([_]u32{ 1024, 1024, 1001 }) |expected| {
        try t.expectEqual(expected, try first.remaining.nextRecords());
        try first.account(.{ .records_examined = 1000, .public_scores = 1000, .projected_bytes = 12000 }, 0, 1);
    }
    try t.expectEqual(3000, first.work.public_scores);
    try t.expectEqual(36000, first.work.projected_bytes);
    try t.expectEqual(0, first.work.decrypted_cells);
    try t.expectEqual(1, try second.remaining.nextRecords());
    try t.expectError(error.InvalidSqlBackendResponse, second.account(.{ .records_examined = 2 }, 1, 2));
    try t.expectError(error.InvalidSqlBackendResponse, second.account(.{ .records_examined = 1, .public_scores = 1 }, 1, 2));
    try t.expectEqual(1, try second.remaining.nextRecords());
    try second.account(.{}, 0, 3);
    try first.account(.{ .records_examined = 1, .primary_lookups = 1, .projected_bytes = 98 }, 1, 1);
    try t.expectEqual(1, first.work.decrypted_cells);
    try t.expectEqual(4, first.work.owner_pages);
    try t.expectEqual(1, second.work.owner_pages);
    try t.expectError(error.SqlProgramLimitExceeded, second.remaining.nextRecords());
    budget = .{ .records = 100, .owner_pages = 1 };
    budget.constrain(.{ .records = 50 });
    try t.expectEqual(50, try first.remaining.nextRecords());
    try second.account(.{}, 0, 0);
    try t.expectError(error.SqlProgramLimitExceeded, first.remaining.nextRecords());
}

test "managed page projection narrows each joined range without changing retained permissions" {
    const t = std.testing;
    var arena = std.heap.ArenaAllocator.init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var scan: catalog.StatementScan = .{
        .table = .{
            .id = 7,
            .physical_name = "table:7",
            .schema_version = 1,
            .managed_private_columns = &.{ "notes", "other", "tags" },
            .managed_private_projections = &.{ "notes", "tags" },
            .columns = &.{
                .{ .name = "tags", .path = "tags", .type = .bytea },
                .{ .name = "visits", .path = "visits", .type = .integer },
                .{ .name = "notes", .path = "notes", .type = .bytea },
            },
        },
        .request = .{ .fields = &.{ "tags", "visits" }, .limit = 4 },
    };
    const left = try joinedRange(a, scan);
    const grant = try projectionAuthority(left.table);
    try t.expect(grant == .selected and grant.selected.count() == 1 and grant.selected.isSet(2));
    try t.expectEqual(1, left.table.managed_private_projections.len);
    try t.expectEqualStrings("tags", left.table.managed_private_projections[0]);
    try t.expectEqual(2, left.table.columns.len);
    try t.expectEqualStrings("tags", left.table.columns[0].name);
    try t.expectEqualStrings("visits", left.table.columns[1].name);
    scan.request.fields = &.{};
    const right = try joinedRange(a, scan);
    try t.expect(try projectionAuthority(right.table) == .none);
    try t.expectEqual(1, right.table.columns.len);
    try t.expectEqualStrings("visits", right.table.columns[0].name);
    try t.expectEqual(2, scan.table.managed_private_projections.len);
    try t.expectEqual(3, scan.table.columns.len);
    try t.expectEqual(2, (try projectionAuthority(scan.table)).selected.count());
    const both = try RangeProjection.select(left, a);
    try t.expect(both.narrowed == null and both.publicColumns() == null);
    const ids = try RangeProjection.select(right, a);
    try t.expectEqual(0, ids.narrowed.?.len);
    try t.expectEqual(0, ids.publicColumns().?.len);
    scan.request.fields = &.{"tags"};
    const private = try joinedRange(a, scan);
    const reduced = try RangeProjection.select(private, a);
    try t.expectEqual(0, reduced.publicColumns().?.len);
    try t.expectEqual(1, reduced.narrowed.?.len);
    try t.expectEqualStrings("tags", reduced.narrowed.?[0].path);
    // An unselected public score remains available for the final order.
    var sorted = private;
    sorted.request.managed_candidates = .{ .column = "visits", .count = 1, .descending = true };
    const ranked = try RangeProjection.select(sorted, a);
    try t.expect(ranked.narrowed == null);
    try t.expectEqual(1, ranked.count);
    try t.expectEqualStrings("visits", ranked.names[0]);
}

test "managed page projection shares the owned layout and enforces exact private cells" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var projection: PageProjection = .{};
    var copies: std.ArrayList([]u8) = .empty;
    defer erasePrivateCopies(copies.items);
    const names = [_][]const u8{ "left", "other", "right" };
    var right = "right".*;
    const columns = [_]catalog.Column{
        .{ .name = &right, .path = &right, .type = .bytea },
        .{ .name = "left", .path = "left", .type = .bytea },
    };
    const frame = try protected.column_values.encode(a, &.{ "left", "right" }, &.{ "", "a" });
    const frame2 = try protected.column_values.encode(a, &.{ "left", "right" }, &.{ "b", "c" });
    const one = try projection.materializeRow(a, &columns, &names, "1", 1, .null, frame, &copies);
    const two = try projection.materializeRow(a, &columns, &names, "2", 2, .null, frame2, &copies);
    const extra = try protected.column_values.encode(a, &names, &.{ "a", "b", "c" });
    const missing = try protected.column_values.encode(a, &.{"right"}, &.{"x"});
    for ([_][]const u8{ extra, missing }) |bad| {
        try std.testing.expectError(error.Forbidden, projection.materializeRow(a, &columns, &names, "3", 3, .null, bad, &copies));
    }
    try std.testing.expectEqual(4, copies.items.len);
    right[0] = 'X';
    @memset(frame2, 0);
    try std.testing.expect(one.typed_cells.?.layout == two.typed_cells.?.layout);
    try std.testing.expectEqualStrings("", (try one.cell("left")).bytes().?);
    try std.testing.expectEqualStrings("a", (try one.cell("right")).bytes().?);
    try std.testing.expectEqualStrings("b", (try two.cell("left")).bytes().?);
    try std.testing.expectEqualStrings("c", (try two.cell("right")).bytes().?);
}

test "managed page projection preserves single-column bytes and rejects an unbound payload" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var copies: std.ArrayList([]u8) = .empty;
    defer erasePrivateCopies(copies.items);
    const columns = [_]catalog.Column{.{ .name = "data", .path = "data", .type = .bytea }};
    var projection: PageProjection = .{};
    try std.testing.expectError(error.InvalidManagedReadResult, projection.materializeRow(a, &.{}, &.{}, "0", 1, .null, "unexpected", &copies));
    const one = try projection.materializeRow(a, &columns, &.{}, "1", 1, .null, "a\x00b", &copies);
    const two = try projection.materializeRow(a, &columns, &.{}, "2", 1, .null, "", &copies);
    try std.testing.expectEqualStrings("a\x00b", (try one.cell("data")).bytes().?);
    try std.testing.expectEqualStrings("", (try two.cell("data")).bytes().?);
    try std.testing.expectEqual(2, copies.items.len);
}

test "managed row functions exclude volatile calls and recognize SQL aliases" {
    for (ScalarInputs.row_functions.values()) |function|
        try std.testing.expect(function.volatility() != .@"volatile");
    try std.testing.expectEqual(local.sql_scalar.Function.ceil, ScalarInputs.rowFunction("ceiling").?);
    try std.testing.expectEqual(local.sql_scalar.Function.strpos, ScalarInputs.rowFunction("position").?);
}

test "managed row functions bind computed join keys to opposite inputs and preserve hidden grants" {
    const t = std.testing;
    const names = [_][]const u8{ "payload", "selector", "fallback", "tag", "residual" };
    var compiled = try local.sql_compiler.compile(t.allocator, "SELECT l._id FROM records l LEFT JOIN labels r ON " ++
        "pg_catalog.sha256(r.tag) = sha256(CASE WHEN l.selector IS NULL THEN l.fallback ELSE l.payload END) " ++
        "AND (r.residual IS NOT NULL OR l._id = r._id)", .{});
    defer compiled.deinit();
    var adapter: Adapter = undefined;
    try t.expect(configureRead(&adapter, compiled.statement));
    for ([_][]const u8{ "records", "labels" }, 0..) |table, i| {
        var selected: PrivateColumns = .empty;
        try selectJoinKeys(.{ .source = adapter.managed_read.joinSource(), .target = .{ .table = table }, .names = &names, .selected = &selected });
        for (0..names.len) |ordinal| try t.expectEqual(if (i == 0) ordinal < 3 else ordinal >= 3, selected.isSet(ordinal));
    }
    for ([_][]const u8{
        "sha256(l.payload) = sha256(l.fallback)",
        "l._id = l.payload",
        "r._id = r.tag",
        "l.payload::bytea = l._id::bytea",
        "sha256(l.payload) = sha256($1::bytea)",
        "sha256(l.payload) = sha256(coalesce(r.tag, l.fallback))",
        "sha256(payload) = sha256(r.tag)",
        "sha256(l.payload) = sha256(r.tag) OR l._id = r._id",
        "pgp_sym_encrypt_bytea(l.payload, 'password') = r.tag",
        "sha256(l.payload) = sha256(r.tag) AND gen_random_bytes(8) = r.tag",
    }) |condition| {
        const sql = try std.mem.concat(t.allocator, u8, &.{ "SELECT l._id FROM records l JOIN labels r ON ", condition });
        defer t.allocator.free(sql);
        var rejected = try local.sql_compiler.compile(t.allocator, sql, .{});
        defer rejected.deinit();
        try t.expect(!configureRead(&adapter, rejected.statement));
    }
}

test "managed row functions resolve same-name aliases before selecting private grants" {
    const t = std.testing;
    const research: domain.Target = .{ .database = "medical", .namespace = "research", .table = "records" };
    const archive: domain.Target = .{ .database = "medical", .namespace = "archive", .table = "records" };
    var peer: catalog.Table = .{
        .id = 7,
        .physical_name = "table:7",
        .schema_version = 1,
        .columns = &.{},
        .scope = .{ .database = "medical", .namespace = "research", .name = "records", .revision = 9 },
    };
    try t.expectError(error.CatalogGenerationChanged, peerScope(archive, 8, 10, peer));
    try t.expectError(error.CatalogGenerationChanged, peerScope(research, 8, 9, peer));
    const different = try peerScope(archive, 8, 9, peer);
    try t.expectEqual(GrantScope.qualified, different);
    peer.scope.?.namespace = "archive";
    const same = try peerScope(archive, 7, 9, peer);
    try t.expectEqual(GrantScope.same_owner, same);
    peer.scope = null;
    try t.expectEqual(GrantScope.all, try peerScope(archive, 8, 9, peer));

    const names = [_][]const u8{ "left_key", "right_key", "notes", "gate", "rank_key" };
    var compiled = try local.sql_compiler.compile(t.allocator, "SELECT octet_length(l.notes) AS visible_bytes " ++
        "FROM records l JOIN archive.records r ON l.left_key = r.right_key " ++
        "WHERE l.gate IS NOT NULL ORDER BY r.rank_key", .{});
    defer compiled.deinit();
    var adapter: Adapter = undefined;
    try t.expect(configureRead(&adapter, compiled.statement));
    const source = adapter.managed_read.joinSource().?;
    try t.expect(containsTable(source, archive, null, .unqualified));
    try t.expect(containsTable(source, archive, null, .qualified));
    try t.expect(!containsTable(source, research, null, .qualified));
    for ([_]struct { target: domain.Target, scope: GrantScope, left: bool, right: bool }{
        .{ .target = research, .scope = .all, .left = true, .right = false },
        .{ .target = archive, .scope = different, .left = false, .right = true },
        .{ .target = archive, .scope = same, .left = true, .right = true },
    }) |case| {
        var selected: PrivateColumns = .empty;
        const inputs: ScalarInputs = .{ .source = source, .target = case.target, .names = &names, .selected = &selected, .scope = case.scope };
        try selectJoinKeys(inputs);
        try ScalarInputs.visitOutput(inputs, adapter.managed_read.projections[0].expression.?);
        try ScalarInputs.visitFilter(inputs, adapter.managed_read.predicate.?, 32);
        const order = adapter.managed_read.order[0];
        if (order.expression) |expr| try ScalarInputs.visitProjection(inputs, expr) else selectReadKey(&adapter, inputs, order.field);
        for ([_]bool{ case.left, case.right, case.left, case.left, case.right }, 0..) |expected, i| {
            try t.expectEqual(expected, selected.isSet(i));
        }
        // A bare reference still covers all possible inputs for the binder.
        selectInputKey(inputs, "notes");
        try t.expect(selected.isSet(2));
    }

    var natural = try local.sql_compiler.compile(t.allocator, "SELECT l.rank_key FROM records l NATURAL JOIN archive.records r", .{});
    defer natural.deinit();
    try t.expect(configureRead(&adapter, natural.statement));
    var keys: PrivateColumns = .empty;
    var inputs: ScalarInputs = .{ .source = adapter.managed_read.joinSource(), .target = archive, .names = &names, .selected = &keys };
    try t.expectError(error.UnsupportedSqlExecution, selectNaturalKeys(&adapter, t.allocator, inputs, 7, 9));
    try t.expectEqual(0, keys.count());
    inputs.scope = same;
    try t.expectEqual(7, try selectNaturalKeys(&adapter, t.allocator, inputs, 7, 9));
    try t.expectEqual(names.len, keys.count());
}

test "managed row functions classify computed joins before resolving physical grants" {
    const t = std.testing;
    const names = [_][]const u8{ "match_bytes", "peer_bytes", "unused" };
    const left: domain.Target = .{ .database = "medical", .namespace = "research", .table = "records" };
    const right: domain.Target = .{ .database = "medical", .namespace = "archive", .table = "records" };
    var adapter: Adapter = undefined;
    for ([_][]const u8{
        "SELECT r._id FROM research.records JOIN archive.records r ON sha256(medical.research.records.match_bytes) = sha256(r.peer_bytes)",
        "SELECT r._id FROM records JOIN archive.records r ON sha256(research.records.match_bytes) = sha256(r.peer_bytes)",
    }) |sql| {
        var compiled = try local.sql_compiler.compile(t.allocator, sql, .{});
        defer compiled.deinit();
        try t.expect(configureRead(&adapter, compiled.statement));
        const source = adapter.managed_read.joinSource().?;
        for ([_]domain.Target{ left, right }, 0..) |target, i| {
            var selected: PrivateColumns = .empty;
            try selectJoinKeys(.{ .source = source, .target = target, .names = &names, .selected = &selected });
            try t.expect(selected.count() == 1 and selected.isSet(i));
        }
        var operand: JoinOperand = .{ .source = source };
        for ([_][]const u8{
            "\x00match_bytes",
            "records\x00",
            "research\x00\x00records\x00match_bytes",
            "extra\x00medical\x00research\x00records\x00match_bytes",
            "archive\x00r\x00peer_bytes",
        }) |invalid| try t.expectError(error.Forbidden, operand.observe(invalid));
        try t.expect(operand.side == null);
    }
    for ([_][]const u8{
        "SELECT r._id FROM research.records JOIN labels r ON sha256(archive.records.match_bytes) = sha256(r.peer_bytes)",
        "SELECT r._id FROM medical.research.records JOIN labels r ON sha256(other.research.records.match_bytes) = sha256(r.peer_bytes)",
        "SELECT r._id FROM records l JOIN labels r ON sha256(research.records.match_bytes) = sha256(r.peer_bytes)",
        "SELECT records._id FROM records JOIN archive.records ON sha256(records.match_bytes) = sha256(archive.records.peer_bytes)",
        "SELECT r._id FROM research.records JOIN archive.records ON research.records._id = archive.records._id " ++
            "JOIN labels r ON sha256(records.match_bytes) = sha256(r.peer_bytes)",
    }) |sql| {
        var rejected = try local.sql_compiler.compile(t.allocator, sql, .{});
        defer rejected.deinit();
        try t.expect(!configureRead(&adapter, rejected.statement));
    }
}

test "managed row functions and join keys share the binder's qualified table scope" {
    const t = std.testing;
    var compiled = try local.sql_compiler.compile(t.allocator, "SELECT octet_length(medical.research.records.notes) " ++
        "FROM research.records JOIN archive.records r ON research.records.match_bytes = r.peer_bytes", .{});
    defer compiled.deinit();
    var adapter: Adapter = undefined;
    try t.expect(configureRead(&adapter, compiled.statement));
    const source = adapter.managed_read.joinSource().?;
    const names = [_][]const u8{ "match_bytes", "peer_bytes", "notes", "unused" };
    const left: domain.Target = .{ .database = "medical", .namespace = "research", .table = "records" };
    const right: domain.Target = .{ .database = "medical", .namespace = "archive", .table = "records" };
    for ([_]domain.Target{ left, right }, 0..) |target, i| {
        var selected: PrivateColumns = .empty;
        try selectJoinKeys(.{ .source = source, .target = target, .names = &names, .selected = &selected });
        try t.expect(selected.count() == 1 and selected.isSet(i));
        try ScalarInputs.visitOutput(.{ .source = source, .target = target, .names = &names, .selected = &selected }, adapter.managed_read.projections[0].expression.?);
        try t.expectEqual(i == 0, selected.isSet(2));
        try t.expect(!selected.isSet(3));
    }
    try t.expect(!containsTable(source, left, "other\x00research\x00records", .all));
    try t.expect(!containsTable(source, right, "archive\x00records", .all));
    try t.expect(!containsTable(source, right, "medical\x00archive\x00records", .all));
}

test "managed pgcrypto compiled recipient expressions bind only their table inputs" {
    const a = std.testing.allocator;
    const sql =
        "SELECT pgp_pub_encrypt_bytea(r.payload, CASE WHEN l.selector = $1 THEN $2::bytea END, " ++
        "convert_from(l.options, 'UTF8')) AS packet " ++
        "FROM records r LEFT JOIN labels l ON r._id = l._id ORDER BY r.visits";
    var compiled = try local.sql_compiler.compile(a, sql, .{});
    defer compiled.deinit();
    // Admission only populates projection and join metadata.
    var adapter: Adapter = undefined;
    try std.testing.expect(configureRead(&adapter, compiled.statement));
    const expr = adapter.managed_read.projections[0].expression.?;
    const names = [_][]const u8{ "payload", "selector", "options", "unused" };
    for ([_][]const u8{ "records", "labels" }, 0..) |table, i| {
        var selected: PrivateColumns = .empty;
        try ScalarInputs.visitOutput(.{
            .source = adapter.managed_read.joinSource(),
            .target = .{ .table = table },
            .names = &names,
            .selected = &selected,
        }, expr);
        try std.testing.expectEqual(i == 0, selected.isSet(0));
        try std.testing.expectEqual(i == 1, selected.isSet(1));
        try std.testing.expectEqual(i == 1, selected.isSet(2));
        try std.testing.expect(!selected.isSet(3));
    }
    for ([_][]const u8{
        "SELECT pgp_pub_encrypt_bytea(payload, $1) AS packet FROM records ORDER BY packet",
        "SELECT DISTINCT pgp_pub_encrypt_bytea(payload, $1) FROM records",
        "SELECT pgp_key_id(pgp_pub_encrypt_bytea(payload, $1)) FROM records",
        "SELECT visits FROM records WHERE pgp_pub_encrypt_bytea(payload, $1) IS NOT NULL",
    }) |replayed| {
        var denied = try local.sql_compiler.compile(a, replayed, .{});
        defer denied.deinit();
        try std.testing.expect(!directRead(denied.statement));
    }
}

test "managed point assignments accept deterministic pgcrypto without row access" {
    const a = std.testing.allocator;
    for ([_][]const u8{
        "UPDATE records SET payload = decode(encode($1::bytea, 'hex'), 'hex') WHERE _id = $2",
        "UPDATE records SET payload = convert($1::bytea, $2::text, $3::text) WHERE _id = $4",
        "UPDATE records SET payload = hmac(convert_to($1::text, 'UTF8'), $2::bytea, 'sha256') WHERE _id = $3",
        "UPDATE records SET payload = digest($1::bytea, 'sha256') WHERE _id = $2",
        "UPDATE records SET payload = encrypt_iv($1::bytea, $2::bytea, $3::bytea, 'aes-cbc') WHERE _id = $4",
        "UPDATE records SET payload = pgp_sym_decrypt_bytea(dearmor($1::text), $2::text, $3::text) WHERE _id = $4",
        "UPDATE records SET payload = convert_to(pgp_sym_decrypt($1::bytea, $2::text), 'UTF8') WHERE _id = $3",
    }) |sql| {
        var compiled = try local.sql_compiler.compile(a, sql, .{});
        defer compiled.deinit();
        try std.testing.expect(pointWrite(compiled.statement) == .update);
    }
    for ([_][]const u8{
        "UPDATE records SET payload = hmac($1, secret, 'sha256') WHERE _id = $2",
        "UPDATE records SET payload = decode(encode(secret, 'hex'), 'hex') WHERE _id = $1",
        "UPDATE records SET payload = convert(secret, 'UTF8', 'LATIN1') WHERE _id = $1",
        "UPDATE records SET payload = convert($1::bytea, convert_from(secret, 'UTF8'), 'UTF8') WHERE _id = $2",
        "UPDATE records SET payload = convert($1::bytea, 'UTF8', convert_from(secret, 'UTF8')) WHERE _id = $2",
        "UPDATE records SET payload = digest(convert_from(secret, 'UTF8'), 'sha256') WHERE _id = $1",
        "UPDATE records SET payload = digest(gen_random_bytes(16), 'sha256') WHERE _id = $1",
        "UPDATE records SET payload = pgp_sym_encrypt($1, $2) WHERE _id = $3",
        "UPDATE records SET payload = pgp_sym_decrypt_bytea(dearmor(secret), $1) WHERE _id = $2",
        "UPDATE records SET payload = pgp_sym_decrypt_bytea($1, convert_from(secret, 'UTF8')) WHERE _id = $2",
        "UPDATE records SET payload = pgp_sym_decrypt_bytea($1, $2, secret) WHERE _id = $3",
        "UPDATE records SET payload = pgp_sym_decrypt_bytea(pgp_sym_encrypt_bytea($1, $2), $2) WHERE _id = $3",
        "UPDATE records SET payload = pgp_sym_decrypt_bytea($1) WHERE _id = $2",
        "UPDATE records SET payload = digest($1) WHERE _id = $2",
        "UPDATE records SET payload = digest($1, 'sha256') WHERE _id <> $2",
    }) |sql| {
        var compiled = try local.sql_compiler.compile(a, sql, .{});
        defer compiled.deinit();
        try std.testing.expect(pointWrite(compiled.statement) == null);
    }
    var insert = try local.sql_compiler.compile(a, "INSERT INTO records (_id, payload) VALUES ($1, digest($2::bytea, 'sha256'))", .{});
    defer insert.deinit();
    const cell = insert.statement.insert.expressions[0][1].?;
    try std.testing.expect(constantAssignment(cell, 32));
    try std.testing.expect(!constantAssignment(cell, 1));
}

test "managed ticketed INSERT imports a supplied OpenPGP packet without replaying encryption" {
    const a = std.testing.allocator;
    for ([_][]const u8{
        "INSERT INTO records (_id, payload) VALUES ($1, pgp_sym_decrypt_bytea(dearmor($2::text), $3::text))",
        "INSERT INTO records (_id, payload) VALUES ($1, pgp_sym_decrypt_bytea(pgp_sym_encrypt_bytea($2::bytea, $3), $3))",
    }, [_]bool{ true, false }) |sql, allowed| {
        var compiled = try local.sql_compiler.compile(a, sql, .{});
        defer compiled.deinit();
        const cell = compiled.statement.insert.expressions[0][1].?;
        try std.testing.expectEqual(allowed, constantAssignment(cell, 32));
    }
}

test "managed single aliases share exact grant requirements on prepared and buffered plans" {
    const t = std.testing;
    const names = [_][]const u8{ "notes", "tags", "unused" };
    for ([_][]const u8{
        "SELECT r.notes FROM records r WHERE r.visits >= $1 AND r.visits <= $2 ORDER BY r.visits DESC LIMIT 1",
        "EXPLAIN (ANALYZE, FORMAT JSON, COSTS OFF) SELECT r.notes FROM records AS r WHERE r.visits >= $1 AND r.tags <> $2 ORDER BY r.visits DESC LIMIT 1",
    }, 0..) |sql, i| {
        var plan = try local.sql_compiler.compile(t.allocator, sql, .{});
        defer plan.deinit();
        for ([_]bool{ false, true }) |buffered| {
            var root: Adapter = undefined;
            if (buffered) configureMaterializedRead(&root, plan.statement) else configurePlaintextRead(&root, plan.statement);
            const read = root.managed_read;
            try t.expect(read.source != null and read.source.?.* == .table and read.joinSource() == null);
            try t.expectEqual(1, read.projections.len);
            try t.expectEqual(1, read.order.len);
            var selected: PrivateColumns = .empty;
            const inputs: ScalarInputs = .{ .source = read.source, .target = .{ .table = "records" }, .names = &names, .selected = &selected };
            selectInputKey(inputs, read.projections[0].field);
            try t.expect(selected.count() == 1 and selected.isSet(0));
            try ScalarInputs.visitFilter(inputs, read.predicate orelse return error.TestUnexpectedResult, 32);
            try t.expectEqual(i == 1, selected.isSet(1));
            selectInputKey(inputs, "records\x00unused");
            selectInputKey(inputs, "other\x00unused");
            try t.expect(!selected.isSet(2));
            configurePlaintextRead(&root, .{ .select = .{} });
            try t.expect(root.managed_read.source == null and root.managed_read.projections.len == 0 and root.managed_read.predicate == null);
        }
    }
}

test "managed EXPLAIN inherits hidden inputs on direct and prepared buffered reads" {
    const t = std.testing;
    const names = [_][]const u8{ "notes", "tags", "unused" };
    for ([_][]const u8{ "EXPLAIN ", "EXPLAIN (ANALYZE, FORMAT JSON) " }) |prefix| {
        const sql = try std.mem.concat(t.allocator, u8, &.{ prefix, "SELECT n.score FROM native_rows n LEFT JOIN records r ON n.code = r.notes ORDER BY r.tags = $1" });
        defer t.allocator.free(sql);
        var plan = try local.sql_compiler.compile(t.allocator, sql, .{});
        defer plan.deinit();
        try t.expect(explainsSelect(plan.statement));
        for ([_]bool{ false, true }) |buffered| {
            var root: Adapter = undefined;
            if (buffered) configureMaterializedRead(&root, plan.statement) else configurePlaintextRead(&root, plan.statement);
            const join = root.managed_read.joinSource() orelse return error.TestUnexpectedResult;
            var selected: PrivateColumns = .empty;
            const target: domain.Target = .{ .table = "records" };
            try selectJoinKeys(.{ .source = join, .target = target, .names = &names, .selected = &selected });
            try t.expect(selected.count() == 1 and selected.isSet(0));
            const order = root.managed_read.order[0].expression.?;
            try ScalarInputs.visitProjection(.{ .source = join, .target = target, .names = &names, .selected = &selected }, order);
            try t.expect(selected.count() == 2 and selected.isSet(1));
        }
    }

    var filter = try local.sql_compiler.compile(t.allocator, "EXPLAIN SELECT visits FROM records WHERE notes = $1", .{});
    defer filter.deinit();
    var adapter: Adapter = undefined;
    configureMaterializedRead(&adapter, filter.statement);
    var selected: PrivateColumns = .empty;
    try ScalarInputs.visitFilter(.{ .source = null, .target = .{ .table = "records" }, .names = &names, .selected = &selected }, adapter.managed_read.predicate orelse return error.TestUnexpectedResult, 32);
    try t.expect(selected.count() == 1 and selected.isSet(0));
    var mutation = try local.sql_compiler.compile(t.allocator, "EXPLAIN ANALYZE DELETE FROM records", .{});
    defer mutation.deinit();
    try t.expect(!explainsSelect(mutation.statement));
}

test "managed ranking binds table-specific projection and hidden sort dependencies after SQL compilation" {
    const a = std.testing.allocator;
    var compiled = try local.sql_compiler.compile(a, "SELECT cosine_similarity((CASE WHEN r.embedding = $1 THEN '[1,0]' ELSE '[0,1]' END)::jsonb, " ++
        "(CASE WHEN l.query_vec = $2 THEN '[1,0]' ELSE '[0,-1]' END)::jsonb) " ++
        "FROM records r LEFT JOIN labels l ON r._id = l._id " ++
        "ORDER BY term_coverage(CASE WHEN r.content = $3 THEN 'alpha beta' ELSE 'gamma' END, " ++
        "CASE WHEN l.term = $4 THEN 'beta' ELSE 'delta' END) DESC, r.visits DESC LIMIT 1", .{});
    defer compiled.deinit();
    var adapter: Adapter = undefined;
    try std.testing.expect(configureRead(&adapter, compiled.statement));
    const score = adapter.managed_read.projections[0].expression.?;
    const rank = adapter.managed_read.order[0].expression.?;
    for ([_][]const u8{ "records", "labels" }, 0..) |table, i| {
        var selected: PrivateColumns = .empty;
        const inputs: ScalarInputs = .{
            .source = adapter.managed_read.joinSource(),
            .target = .{ .table = table },
            .names = &.{ "embedding", "query_vec", "content", "term", "unrelated" },
            .selected = &selected,
        };
        try ScalarInputs.visitOutput(inputs, score);
        try std.testing.expect(selected.count() == 1 and selected.isSet(i));
        try ScalarInputs.visitProjection(inputs, rank);
        try std.testing.expect(selected.count() == 2 and selected.isSet(i + 2));
    }
}

test "managed aggregate wrappers bind hidden filters and cannot enter row-only contexts" {
    const t = std.testing;
    var compiled = try local.sql_compiler.compile(t.allocator, "SELECT COALESCE(SUM(n.visits) FILTER (WHERE l.notes = $1), 0)::bigint + 1 " ++
        "FROM native_rows n JOIN labels l ON n.id = l.id " ++
        "HAVING COALESCE(MAX(l.private_rank), 0) > 0 ORDER BY ABS(SUM(n.visits))", .{});
    defer compiled.deinit();
    var adapter: Adapter = undefined;
    try t.expect(configureRead(&adapter, compiled.statement));
    const projection = adapter.managed_read.projections[0].expression.?;
    try t.expect(directAggregate(projection));
    try t.expect(!directKeys(&.{projection}));
    var selected: PrivateColumns = .empty;
    const inputs: ScalarInputs = .{
        .source = adapter.managed_read.joinSource(),
        .target = .{ .table = "labels" },
        .names = &.{ "notes", "private_rank", "visits" },
        .selected = &selected,
    };
    try ScalarInputs.visitOutput(inputs, projection);
    try t.expect(selected.count() == 1 and selected.isSet(0));
    try ScalarInputs.visit(inputs, adapter.managed_read.having.?, true, 32);
    try t.expect(selected.count() == 2 and selected.isSet(1));
    try t.expect(!requiresInMemoryRead(&adapter));
    var standalone = try local.sql_compiler.compile(t.allocator, "SELECT COALESCE(SUM(score),0) FROM reports", .{});
    defer standalone.deinit();
    configureMaterializedRead(&adapter, standalone.statement);
    try t.expect(hasAggregate(adapter.managed_read.projections));
    try t.expect(!requiresInMemoryRead(&adapter));

    const Scalar = local.sql_ast.Scalar;
    const field: Scalar = .{ .column = "notes" };
    const inner: Scalar = .{ .call = .{ .name = "max", .args = &.{&field} } };
    const wrapper: Scalar = .{ .call = .{ .name = "abs", .args = &.{&inner} } };
    const illegal: Scalar = .{ .call = .{ .name = "sum", .args = &.{&wrapper} } };
    const filter: Scalar = .{ .call = .{ .name = "count", .star = true, .args = &.{}, .filter = &wrapper } };
    try t.expectError(error.Forbidden, ScalarInputs.visitProjection(inputs, &illegal));
    try t.expectError(error.Forbidden, ScalarInputs.visitProjection(inputs, &filter));
    try t.expectError(error.Forbidden, ScalarInputs.visit(inputs, &wrapper, false, 32));
}

test "managed ordered aggregates bind delimiters, order keys and filters on their own join inputs" {
    const a = std.testing.allocator;
    var compiled = try local.sql_compiler.compile(a, "SELECT string_agg(n.id, CASE WHEN l.separator IS NULL THEN ',' ELSE '/' END " ++
        "ORDER BY l.rank_key DESC, n.score) FILTER (WHERE l.visibility IS NOT NULL), " ++
        "array_agg(n.score ORDER BY l.rank_key) FROM native_records n " ++
        "JOIN labels l ON n.id = l.id", .{});
    defer compiled.deinit();
    var adapter: Adapter = undefined;
    try std.testing.expect(configureRead(&adapter, compiled.statement));
    const text = adapter.managed_read.projections[0].expression.?;
    const scores = adapter.managed_read.projections[1].expression.?;
    try std.testing.expect(directAggregate(text) and directAggregate(scores));
    var selected: PrivateColumns = .empty;
    const inputs: ScalarInputs = .{
        .source = adapter.managed_read.joinSource(),
        .target = .{ .table = "labels" },
        .names = &.{ "separator", "rank_key", "visibility", "score", "id" },
        .selected = &selected,
    };
    try ScalarInputs.visitProjection(inputs, scores);
    try std.testing.expect(selected.count() == 1 and selected.isSet(1));
    try ScalarInputs.visitProjection(inputs, text);
    try std.testing.expect(selected.count() == 3 and selected.isSet(0) and selected.isSet(2));
    try std.testing.expectError(error.Forbidden, ScalarInputs.visit(inputs, text, false, 32));
}

test "managed ordered aggregates reject malformed order metadata and nested aggregates" {
    const Scalar = local.sql_ast.Scalar;
    const value: Scalar = .{ .column = "name" };
    const key: Scalar = .{ .column = "private_key" };
    const nested: Scalar = .{ .call = .{ .name = "min", .args = &.{&key} } };
    const ordinary: Scalar.WithinGroup = .{ .ordinary = true, .orders = &.{.{}} };
    var expr: Scalar = .{ .call = .{ .name = "string_agg", .args = &.{ &value, &key }, .within_group = &ordinary } };
    try std.testing.expectError(error.Forbidden, ScalarInputs.visitProjection(null, &expr));
    expr.call.name = "array_agg";
    try ScalarInputs.visitProjection(null, &expr);
    expr.call.args = &.{ &value, &nested };
    try std.testing.expectError(error.Forbidden, ScalarInputs.visitProjection(null, &expr));
    expr.call.args = &.{ &value, &key };
    expr.call.within_group = &.{ .orders = ordinary.orders };
    try std.testing.expectError(error.Forbidden, ScalarInputs.visitProjection(null, &expr));
    expr.call.within_group = &.{ .ordinary = true, .orders = &.{} };
    try std.testing.expectError(error.Forbidden, ScalarInputs.visitProjection(null, &expr));
    expr.call.within_group = &.{ .ordinary = true, .orders = &.{ .{}, .{} } };
    try std.testing.expectError(error.Forbidden, ScalarInputs.visitProjection(null, &expr));
    expr.call.name = "lower";
    expr.call.within_group = &ordinary;
    expr.call.args = &.{&value};
    try std.testing.expectError(error.Forbidden, ScalarInputs.visitProjection(null, &expr));
}

test "managed ordered sets inherit fraction, sort key and filter dependencies" {
    const a = std.testing.allocator;
    var compiled = try local.sql_compiler.compile(a, "SELECT percentile_cont(r.fraction) WITHIN GROUP (ORDER BY l.rank_key DESC) " ++
        "FILTER (WHERE r.visible IS NOT NULL), percentile_disc(0.5) WITHIN GROUP (ORDER BY l.rank_key), " ++
        "mode() WITHIN GROUP (ORDER BY l.rank_key) FROM records r JOIN labels l ON r.id = l.id GROUP BY r.fraction", .{});
    defer compiled.deinit();
    var adapter: Adapter = undefined;
    try std.testing.expect(configureRead(&adapter, compiled.statement));
    for (adapter.managed_read.projections, 0..) |column, i| {
        const expr = column.expression.?;
        try std.testing.expect(directAggregate(expr));
        for ([_][]const u8{ "records", "labels" }, 0..) |table, side| {
            var selected: PrivateColumns = .empty;
            const inputs: ScalarInputs = .{
                .source = adapter.managed_read.joinSource(),
                .target = .{ .table = table },
                .names = &.{ "fraction", "rank_key", "visible", "id" },
                .selected = &selected,
            };
            try ScalarInputs.visitProjection(inputs, expr);
            try std.testing.expectEqual(side == 0 and i == 0, selected.isSet(0));
            try std.testing.expectEqual(side == 1, selected.isSet(1));
            try std.testing.expectEqual(side == 0 and i == 0, selected.isSet(2));
            try std.testing.expect(!selected.isSet(3));
        }
    }
}

test "managed ordered sets reject malformed clauses and nested aggregates" {
    const Scalar = local.sql_ast.Scalar;
    const key: Scalar = .{ .column = "private_key" };
    const fraction: Scalar = .{ .literal = .{ .integer = 1 } };
    const nested: Scalar = .{ .call = .{ .name = "min", .args = &.{&key} } };
    const clause: Scalar.WithinGroup = .{ .orders = &.{.{}} };
    var expr: Scalar = .{ .call = .{ .name = "percentile_disc", .args = &.{ &fraction, &key }, .within_group = &clause } };
    try ScalarInputs.visitProjection(null, &expr);
    try std.testing.expectError(error.Forbidden, ScalarInputs.visit(null, &expr, false, 32));
    expr.call.distinct = true;
    try std.testing.expectError(error.Forbidden, ScalarInputs.visitProjection(null, &expr));
    expr.call.distinct = false;
    expr.call.within_group = &.{ .orders = &.{ .{}, .{} } };
    try std.testing.expectError(error.Forbidden, ScalarInputs.visitProjection(null, &expr));
    expr.call.within_group = &clause;
    expr.call.args = &.{ &nested, &key };
    try std.testing.expectError(error.Forbidden, ScalarInputs.visitProjection(null, &expr));
    expr.call.args = &.{ &fraction, &nested };
    try std.testing.expectError(error.Forbidden, ScalarInputs.visitProjection(null, &expr));
    expr.call.args = &.{&key};
    try std.testing.expectError(error.Forbidden, ScalarInputs.visitProjection(null, &expr));
    expr.call.name = "mode";
    try ScalarInputs.visitProjection(null, &expr);
    expr.call.args = &.{ &fraction, &key };
    try std.testing.expectError(error.Forbidden, ScalarInputs.visitProjection(null, &expr));
}
