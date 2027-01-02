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

//! Lets a statement use predicates that rules derive as if they were stored.
//!
//! A relationship pattern whose type is a derived binary predicate, and a
//! node label that is a derived unary predicate, are removed from the
//! statement's `MATCH` and replaced by a condition on the nodes they joined.
//! The condition is what `rules.lowerCondition` produces: one `EXISTS`
//! subquery per derivation, over stored labels and relationships only. The
//! rewritten statement therefore reads nothing the caller could not have
//! read by writing the same subqueries by hand.
//!
//! A derived fact is a set member: a pair of nodes satisfies the pattern once
//! however many derivations it has.

const std = @import("std");
const ast = @import("ast.zig");
const catalog = @import("catalog.zig");
const compiler = @import("compiler.zig");
const rules = @import("datalog");

/// `InvalidRule` carries a span in the rule text. `InvalidRuleUse` carries a
/// span in the statement.
pub const Error = error{ InvalidRule, InvalidRuleUse } || std.mem.Allocator.Error;

/// Names this module introduces. A statement may not use them.
pub const reserved_prefix = "__rule";

/// A rule program checked against one graph.
pub const Admitted = struct {
    program: rules.ast.Program,
    analysis: rules.Analysis,
    key_property: []const u8,

    /// A predicate the rules define with this many arguments, if any.
    pub fn derived(self: Admitted, name: []const u8, arity: usize) ?*const rules.analysis.Predicate {
        const predicate = self.analysis.find(name) orelse return null;
        return if (predicate.origin == .derived and predicate.arity == arity) predicate else null;
    }
};

/// Parses `text` and checks it against the labels and relationships of
/// `graph`. Everything returned lives in `a`, and `text` must outlive it.
pub fn admit(a: std.mem.Allocator, graph: catalog.Graph, text: []const u8, key_property: []const u8, diagnostic: *compiler.Diagnostic) Error!Admitted {
    var base: std.ArrayList(rules.BasePredicate) = .empty;
    for (graph.labels) |label| try base.append(a, .{ .name = label.name, .arity = 1 });
    for (graph.relationships) |relationship| try base.append(a, .{ .name = relationship.name, .arity = 2 });
    var found: rules.Diagnostic = .{};
    errdefer diagnostic.* = .{ .span = .{ .start = found.span.start, .end = found.span.end }, .message = found.message };
    const program = try rules.parse(a, text, .{}, &found);
    const analysis = try rules.analyze(a, program, base.items, &found);
    return .{ .program = program, .analysis = analysis, .key_property = key_property };
}

/// Returns `query` with every use of a derived predicate replaced. A query
/// that uses none is returned unchanged.
pub fn expand(a: std.mem.Allocator, query: ast.Query, admitted: Admitted, diagnostic: *compiler.Diagnostic) Error!ast.Query {
    var expander: Expander = .{ .a = a, .admitted = admitted, .diagnostic = diagnostic };
    if (std.mem.indexOf(u8, query.source, reserved_prefix) != null)
        return expander.fail(.{}, "names starting with __rule are reserved when rules are in use");
    var result = query;
    result.clauses = try expander.clauses(query.clauses);
    const unions = try a.alloc(ast.UnionArm, query.unions.len);
    for (query.unions, unions) |arm, *out| out.* = .{ .all = arm.all, .clauses = try expander.clauses(arm.clauses) };
    result.unions = unions;
    return result;
}

const Expander = struct {
    a: std.mem.Allocator,
    admitted: Admitted,
    diagnostic: *compiler.Diagnostic,
    next: u32 = 0,

    fn fail(self: *Expander, span: ast.Span, message: []const u8) Error {
        self.diagnostic.* = .{ .span = span, .message = message };
        return error.InvalidRuleUse;
    }

    fn clauses(self: *Expander, input: []const ast.Clause) Error![]const ast.Clause {
        const out = try self.a.alloc(ast.Clause, input.len);
        for (input, out) |clause, *slot| {
            slot.* = clause;
            switch (clause.operation) {
                .match => |match| slot.operation = .{ .match = try self.expandMatch(clause.span, match) },
                .subquery => |inner| slot.operation = .{ .subquery = try self.clauses(inner) },
                .project => |projection| {
                    var value = projection.value;
                    if (value.predicate) |predicate| value.predicate = try self.expression(predicate);
                    slot.operation = .{ .project = .{ .value = value, .final = projection.final } };
                },
                .create => |paths| for (paths) |path| try self.refuse(path, "a derived predicate cannot be written; it is computed from stored facts"),
                .merge => |merge| try self.refuse(merge.path, "a derived predicate cannot be written; it is computed from stored facts"),
                else => {},
            }
        }
        return out;
    }

    fn refuse(self: *Expander, path: ast.Path, message: []const u8) Error!void {
        for (path.nodes) |node| for (node.labels) |label| {
            if (self.admitted.derived(label, 1) != null) return self.fail(node.span, message);
        };
        for (path.edges) |edge| for (edge.types) |name| {
            if (self.admitted.derived(name, 2) != null) return self.fail(edge.span, message);
        };
    }

    /// Follows the boolean structure of a predicate into `EXISTS` subqueries.
    /// Other expressions are left alone: a pattern comprehension that names a
    /// derived type is then rejected by binding as an unknown type.
    fn expression(self: *Expander, input: *const ast.Expr) Error!*const ast.Expr {
        switch (input.value) {
            .exists => |inner| {
                const out = try self.a.create(ast.Expr);
                out.* = input.*;
                out.value = .{ .exists = try self.clauses(inner) };
                return out;
            },
            .unary => |unary| {
                if (unary.op != .not) return input;
                const out = try self.a.create(ast.Expr);
                out.* = input.*;
                out.value = .{ .unary = .{ .op = unary.op, .operand = try self.expression(unary.operand) } };
                return out;
            },
            .binary => |binary| {
                if (binary.op != .@"and" and binary.op != .@"or" and binary.op != .xor) return input;
                const out = try self.a.create(ast.Expr);
                out.* = input.*;
                out.value = .{ .binary = .{ .op = binary.op, .left = try self.expression(binary.left), .right = try self.expression(binary.right) } };
                return out;
            },
            else => return input,
        }
    }

    fn uses(self: *Expander, path: ast.Path) bool {
        for (path.nodes) |node| for (node.labels) |label| {
            if (self.admitted.derived(label, 1) != null) return true;
        };
        for (path.edges) |edge| for (edge.types) |name| {
            if (self.admitted.derived(name, 2) != null) return true;
        };
        return false;
    }

    fn expandMatch(self: *Expander, span: ast.Span, input: ast.Match) Error!ast.Match {
        var result = input;
        if (input.predicate) |predicate| result.predicate = try self.expression(predicate);
        var paths: std.ArrayList(ast.Path) = .empty;
        var condition: std.ArrayList(u8) = .empty;
        for (input.paths) |path| {
            if (!self.uses(path)) {
                try paths.append(self.a, path);
                continue;
            }
            if (input.optional) return self.fail(path.span, "OPTIONAL MATCH cannot use a derived predicate; test it with EXISTS in WHERE instead");
            if (path.alias != null or path.selector != .all) return self.fail(path.span, "a path that uses a derived predicate cannot be named or be a shortest path");
            try self.splitPath(path, &paths, &condition);
        }
        if (condition.items.len == 0) return result;
        result.paths = try paths.toOwnedSlice(self.a);

        // The compiler is the only producer of expressions, so the condition
        // is compiled as the predicate of a throwaway statement.
        const statement = try std.fmt.allocPrint(self.a, "MATCH (n) WHERE {s} RETURN 1 AS found", .{condition.items});
        var ignored: compiler.Diagnostic = .{};
        const parsed = compiler.compileInto(self.a, statement, .{}, &ignored) catch |err| switch (err) {
            error.OutOfMemory => return error.OutOfMemory,
            else => return self.fail(span, "the rules for a predicate used here are too large to run inside a statement"),
        };
        const derived = @constCast(parsed.query.clauses[0].operation.match.predicate.?);
        // Its spans index the throwaway statement. Point them at the clause
        // so nothing downstream slices the caller's text out of range.
        respan(derived, span);
        result.predicate = if (result.predicate) |existing| both: {
            const joined = try self.a.create(ast.Expr);
            joined.* = .{ .span = span, .depth = @max(existing.depth, derived.depth) + 1, .value = .{ .binary = .{ .op = .@"and", .left = existing, .right = derived } } };
            break :both joined;
        } else derived;
        return result;
    }

    /// Splits `input` at each derived relationship and appends the pieces to
    /// `paths` and the derived conditions to `condition`.
    fn splitPath(self: *Expander, input: ast.Path, paths: *std.ArrayList(ast.Path), condition: *std.ArrayList(u8)) Error!void {
        const nodes = try self.a.dupe(ast.Node, input.nodes);
        for (nodes) |*node| {
            var kept: std.ArrayList([]const u8) = .empty;
            for (node.labels) |label| {
                if (self.admitted.derived(label, 1) == null) {
                    try kept.append(self.a, label);
                    continue;
                }
                try self.apply(node.span, label, &.{try self.nodeName(node)}, condition);
            }
            node.labels = try kept.toOwnedSlice(self.a);
        }
        var start: usize = 0;
        for (input.edges, 0..) |edge, at| {
            const derived = for (edge.types) |name| {
                if (self.admitted.derived(name, 2) != null) break true;
            } else false;
            if (!derived) continue;
            if (edge.types.len != 1) return self.fail(edge.span, "a derived predicate cannot be combined with other relationship types");
            if (edge.alias != null or edge.properties.len != 0) return self.fail(edge.span, "a derived relationship has no variable or properties; it only tests that the predicate holds");
            if (edge.variable_length or edge.min_hops != 1 or edge.max_hops == null or edge.max_hops.? != 1) return self.fail(edge.span, "a derived predicate cannot be repeated in a path; declare it transitive in the rules instead");
            const left = try self.nodeName(&nodes[at]);
            const right = try self.nodeName(&nodes[at + 1]);
            switch (edge.direction) {
                .out => try self.apply(edge.span, edge.types[0], &.{ left, right }, condition),
                .in => try self.apply(edge.span, edge.types[0], &.{ right, left }, condition),
                .both => {
                    if (condition.items.len != 0) try condition.appendSlice(self.a, " AND ");
                    try condition.append(self.a, '(');
                    var either: std.ArrayList(u8) = .empty;
                    try self.apply(edge.span, edge.types[0], &.{ left, right }, &either);
                    try either.appendSlice(self.a, " OR ");
                    var other: std.ArrayList(u8) = .empty;
                    try self.apply(edge.span, edge.types[0], &.{ right, left }, &other);
                    try condition.appendSlice(self.a, either.items);
                    try condition.appendSlice(self.a, other.items);
                    try condition.append(self.a, ')');
                },
            }
            try paths.append(self.a, .{ .span = input.span, .alias = null, .nodes = nodes[start .. at + 1], .edges = input.edges[start..at] });
            start = at + 1;
        }
        try paths.append(self.a, .{ .span = input.span, .alias = null, .nodes = nodes[start..], .edges = input.edges[start..] });
    }

    /// The node's variable, giving an anonymous node one.
    fn nodeName(self: *Expander, node: *ast.Node) Error![]const u8 {
        if (node.alias) |alias| return alias;
        const alias = try std.fmt.allocPrint(self.a, reserved_prefix ++ "{d}", .{self.next});
        self.next += 1;
        node.alias = alias;
        return alias;
    }

    fn apply(self: *Expander, span: ast.Span, predicate: []const u8, arguments: []const []const u8, condition: *std.ArrayList(u8)) Error!void {
        const prefix = try std.fmt.allocPrint(self.a, reserved_prefix ++ "{d}_", .{self.next});
        self.next += 1;
        var found: rules.Diagnostic = .{};
        const text = rules.lowerCondition(self.a, self.admitted.program, self.admitted.analysis, predicate, arguments, .{ .key_property = self.admitted.key_property, .variable_prefix = prefix }, &found) catch |err| switch (err) {
            error.OutOfMemory => return error.OutOfMemory,
            error.NotLowerable => return self.fail(span, found.message),
        };
        if (condition.items.len != 0) try condition.appendSlice(self.a, " AND ");
        try condition.appendSlice(self.a, text);
    }
};

/// Sets every span in a compiled condition to `span`. It covers the
/// expression forms `rules.lowerCondition` emits.
fn respan(expr: *ast.Expr, span: ast.Span) void {
    expr.span = span;
    switch (expr.value) {
        .property => |property| respan(@constCast(property.base), span),
        .unary => |unary| respan(@constCast(unary.operand), span),
        .binary => |binary| {
            respan(@constCast(binary.left), span);
            respan(@constCast(binary.right), span);
        },
        .comparison => |comparison| for (comparison.operands) |operand| respan(@constCast(operand), span),
        .exists => |inner| for (@constCast(inner)) |*clause| {
            clause.span = span;
            switch (clause.operation) {
                .match => |*match| {
                    for (@constCast(match.paths)) |*item| {
                        item.span = span;
                        for (@constCast(item.nodes)) |*node| node.span = span;
                        for (@constCast(item.edges)) |*edge| edge.span = span;
                    }
                    if (match.predicate) |predicate| respan(@constCast(predicate), span);
                },
                .project => |*projection| for (projection.value.items) |item| respan(@constCast(item.expression), span),
                else => {},
            }
        },
        else => {},
    }
}

const testing = std.testing;
const binder = @import("binder.zig");

const org: catalog.Graph = .{ .name = "org", .incarnation = 1, .revision = 1, .labels = &.{ .{ .name = "Node", .table = "nodes" }, .{ .name = "Departed", .table = "nodes" } }, .relationships = &.{
    .{ .name = "LEADS", .index = "links", .source_label = "Node", .target_label = "Node", .stored_type = "leads" },
    .{ .name = "PART_OF", .index = "links", .source_label = "Node", .target_label = "Node", .stored_type = "part_of" },
} };

const org_rules =
    \\owner(S, P) :- 'PART_OF'(S, T), 'LEADS'(P, T), not 'Departed'(P).
    \\owner(S, P) :- 'LEADS'(P, S).
    \\lead(P) :- 'LEADS'(P, _).
    \\chain(X, Y) :- 'PART_OF'(X, Y).
    \\chain(X, Z) :- 'PART_OF'(X, Y), chain(Y, Z).
;

fn expandForTest(a: std.mem.Allocator, statement: []const u8, diagnostic: *compiler.Diagnostic) !ast.Query {
    const admitted = try admit(a, org, org_rules, "id", diagnostic);
    const parsed = try compiler.compileInto(a, statement, .{}, diagnostic);
    return expand(a, parsed.query, admitted, diagnostic);
}

test "derived relationships and labels become conditions on stored facts" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var diagnostic: compiler.Diagnostic = .{};

    // Before expansion the statement names a type the graph does not store.
    const raw = try compiler.compileInto(a, "MATCH (s:Node)-[:owner]->(p) RETURN s.id", .{}, &diagnostic);
    try testing.expect(std.meta.isError(binder.validate(a, org, raw.query)));

    const simple = try expandForTest(a, "MATCH (s:Node)-[:owner]->(p) WHERE s.id <> 'x' RETURN s.id, p.id", &diagnostic);
    const match = simple.clauses[0].operation.match;
    try testing.expectEqual(@as(usize, 2), match.paths.len);
    try testing.expectEqual(@as(usize, 0), match.paths[0].edges.len);
    try testing.expectEqualStrings("s", match.paths[0].nodes[0].alias.?);
    try testing.expectEqualStrings("p", match.paths[1].nodes[0].alias.?);
    // The caller's predicate is kept and the derived condition is added.
    try testing.expect(match.predicate.?.value.binary.op == .@"and");
    try testing.expect(match.predicate.?.value.binary.right.value.binary.op == .@"or");
    try binder.validate(a, org, simple);

    // A derived edge in the middle of a path splits it, and anonymous
    // endpoints get a variable so the condition can name them.
    const middle = try expandForTest(a, "MATCH (a)-[:PART_OF]->()<-[:owner]-(:lead)-[:LEADS]->(d) RETURN a.id, d.id", &diagnostic);
    const split = middle.clauses[0].operation.match;
    try testing.expectEqual(@as(usize, 2), split.paths.len);
    try testing.expectEqual(@as(usize, 1), split.paths[0].edges.len);
    try testing.expectEqual(@as(usize, 1), split.paths[1].edges.len);
    try testing.expect(std.mem.startsWith(u8, split.paths[0].nodes[1].alias.?, reserved_prefix));
    try testing.expectEqual(@as(usize, 0), split.paths[1].nodes[0].labels.len);
    try binder.validate(a, org, middle);

    // Uses inside EXISTS and in a union arm are expanded too.
    const nested = try expandForTest(a, "MATCH (s:Node) WHERE NOT EXISTS { MATCH (s)-[:owner]->(p) RETURN 1 AS found } RETURN s.id UNION MATCH (s:lead) RETURN s.id", &diagnostic);
    try binder.validate(a, org, nested);

    // A statement that uses no derived predicate is untouched.
    const plain = try expandForTest(a, "MATCH (s)-[:LEADS]->(t) RETURN s.id", &diagnostic);
    try testing.expect(plain.clauses[0].operation.match.predicate == null);
    try testing.expectEqual(@as(usize, 1), plain.clauses[0].operation.match.paths.len);
}

test "uses of a derived predicate that cannot be expanded are refused" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const cases = [_]struct { statement: []const u8, message: []const u8 }{
        .{ .statement = "OPTIONAL MATCH (s)-[:owner]->(p) RETURN s.id", .message = "OPTIONAL MATCH cannot use a derived predicate; test it with EXISTS in WHERE instead" },
        .{ .statement = "MATCH (s)-[r:owner]->(p) RETURN s.id", .message = "a derived relationship has no variable or properties; it only tests that the predicate holds" },
        .{ .statement = "MATCH (s)-[:owner|LEADS]->(p) RETURN s.id", .message = "a derived predicate cannot be combined with other relationship types" },
        .{ .statement = "MATCH (s)-[:owner*1..3]->(p) RETURN s.id", .message = "a derived predicate cannot be repeated in a path; declare it transitive in the rules instead" },
        .{ .statement = "MATCH q = (s)-[:owner]->(p) RETURN s.id", .message = "a path that uses a derived predicate cannot be named or be a shortest path" },
        .{ .statement = "CREATE (s:Node {id: 'a'})-[:owner]->(p:Node {id: 'b'})", .message = "a derived predicate cannot be written; it is computed from stored facts" },
        .{ .statement = "MATCH (s)-[:chain]->(p) RETURN s.id", .message = "recursive rules need the fixpoint evaluator; declare the predicate transitive if that is what the rule means" },
        .{ .statement = "MATCH (__rule0)-[:owner]->(p) RETURN p.id", .message = "names starting with __rule are reserved when rules are in use" },
    };
    for (cases) |case| {
        var diagnostic: compiler.Diagnostic = .{};
        errdefer std.debug.print("case: {s} -> {s}\n", .{ case.statement, diagnostic.message });
        try testing.expectError(error.InvalidRuleUse, expandForTest(a, case.statement, &diagnostic));
        try testing.expectEqualStrings(case.message, diagnostic.message);
    }
    var diagnostic: compiler.Diagnostic = .{};
    try testing.expectError(error.InvalidRule, admit(a, org, "owner(S, P) :- heads(P, S).", "id", &diagnostic));
    try testing.expectEqualStrings("unknown predicate", diagnostic.message);
    try testing.expectEqual(@as(usize, 15), diagnostic.span.start);
}
