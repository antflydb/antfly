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
//! statement's `MATCH`. What replaces them depends on what the statement has
//! already matched:
//!
//! - both nodes matched: a condition, one `EXISTS` subquery per derivation;
//! - one node matched: a `CALL` subquery that starts from it and produces the
//!   other;
//! - neither: a `CALL` subquery that produces every fact of the predicate.
//!
//! All three read stored labels and relationships only, so the rewritten
//! statement reads nothing the caller could not have read by writing the
//! same subqueries by hand. Producing nodes from the facts, instead of
//! matching every node and testing it, keeps the work proportional to the
//! facts involved.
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

/// Checks the rules a graph definition stores. A definition without rules
/// passes.
pub fn checkStored(a: std.mem.Allocator, graph: catalog.Graph, diagnostic: *compiler.Diagnostic) Error!void {
    const text = graph.rules orelse return;
    _ = try admit(a, graph, text, graph.rules_key_property, diagnostic);
}

/// Expands `query` with the rules in force for one statement: the ones the
/// request brings, or else the ones the graph stores. Without either the
/// query is returned unchanged.
pub fn expandFor(a: std.mem.Allocator, graph: catalog.Graph, request_rules: ?[]const u8, request_key_property: []const u8, query: ast.Query, diagnostic: *compiler.Diagnostic) Error!ast.Query {
    const text = request_rules orelse graph.rules orelse return query;
    const key_property = if (request_rules != null) request_key_property else graph.rules_key_property;
    return expand(a, query, try admit(a, graph, text, key_property, diagnostic), diagnostic);
}

/// Returns `query` with every use of a derived predicate replaced. A query
/// that uses none is returned unchanged.
pub fn expand(a: std.mem.Allocator, query: ast.Query, admitted: Admitted, diagnostic: *compiler.Diagnostic) Error!ast.Query {
    var expander: Expander = .{ .a = a, .admitted = admitted, .diagnostic = diagnostic };
    if (std.mem.indexOf(u8, query.source, reserved_prefix) != null)
        return expander.fail(.{}, "names starting with __rule are reserved when rules are in use");
    var result = query;
    var scope: Names = .empty;
    result.clauses = try expander.clauses(query.clauses, &scope);
    const unions = try a.alloc(ast.UnionArm, query.unions.len);
    for (query.unions, unions) |arm, *out| {
        scope.clearRetainingCapacity();
        out.* = .{ .all = arm.all, .clauses = try expander.clauses(arm.clauses, &scope) };
    }
    result.unions = unions;
    return result;
}

/// A use of a derived predicate taken out of a `MATCH` pattern.
const Atom = struct {
    span: ast.Span,
    name: []const u8,
    arguments: [2][]const u8,
    arity: usize,
    /// An undirected relationship pattern: the predicate in either order.
    either: bool = false,
    done: bool = false,

    fn args(self: *const Atom) []const []const u8 {
        return self.arguments[0..self.arity];
    }
};

const Names = std.ArrayList([]const u8);

fn has(names: []const []const u8, name: []const u8) bool {
    for (names) |item| {
        if (std.mem.eql(u8, item, name)) return true;
    }
    return false;
}

/// True when `expr` reads no variable but `subject.*`, which is set to the
/// first one found. Forms that bind variables of their own are refused, so
/// the result is always safe to evaluate wherever that one variable is bound.
fn only(expr: *const ast.Expr, subject: *?[]const u8) bool {
    switch (expr.value) {
        .literal, .parameter => return true,
        .variable => |name| {
            if (subject.*) |known| return std.mem.eql(u8, known, name);
            subject.* = name;
            return true;
        },
        .property => |property| return only(property.base, subject),
        .index => |index| return only(index.base, subject) and only(index.index, subject),
        .unary => |unary| return only(unary.operand, subject),
        .binary => |binary| return only(binary.left, subject) and only(binary.right, subject),
        .comparison => |comparison| {
            for (comparison.operands) |operand| if (!only(operand, subject)) return false;
            return true;
        },
        .call => |call| {
            if (call.star or call.distinct) return false;
            for (call.args) |argument| if (!only(argument, subject)) return false;
            return true;
        },
        .list => |items| {
            for (items) |item| if (!only(item, subject)) return false;
            return true;
        },
        else => return false,
    }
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

    /// Expands one clause list. `scope` holds the variables bound so far and
    /// is updated as clauses bind more; it decides whether a derived
    /// predicate starts from a node the statement already has.
    fn clauses(self: *Expander, input: []const ast.Clause, scope: *Names) Error![]const ast.Clause {
        var out: std.ArrayList(ast.Clause) = .empty;
        for (input) |clause| {
            switch (clause.operation) {
                .match => |match| {
                    try self.expandMatch(clause.span, match, scope.items, &out);
                    for (match.paths) |path| {
                        if (path.alias) |alias| try scope.append(self.a, alias);
                        for (path.nodes) |node| if (node.alias) |alias| try scope.append(self.a, alias);
                        for (path.edges) |edge| if (edge.alias) |alias| try scope.append(self.a, alias);
                    }
                },
                .subquery => |inner| {
                    // A subquery sees only what its leading WITH imports.
                    var local: Names = .empty;
                    if (inner.len != 0 and inner[0].operation == .project) try local.appendSlice(self.a, scope.items);
                    var copy = clause;
                    copy.operation = .{ .subquery = try self.clauses(inner, &local) };
                    try out.append(self.a, copy);
                    if (inner.len != 0 and inner[inner.len - 1].operation == .project)
                        try self.project(inner[inner.len - 1].operation.project.value, scope, true);
                },
                .project => |projection| {
                    var value = projection.value;
                    if (value.predicate) |predicate| value.predicate = try self.expression(predicate, scope.items);
                    var copy = clause;
                    copy.operation = .{ .project = .{ .value = value, .final = projection.final } };
                    try out.append(self.a, copy);
                    try self.project(projection.value, scope, false);
                },
                .unwind => |unwind| {
                    try out.append(self.a, clause);
                    try scope.append(self.a, unwind.alias);
                },
                .call => |procedure| {
                    try out.append(self.a, clause);
                    for (procedure.yields) |yield| try scope.append(self.a, yield.alias);
                },
                .create => |paths| {
                    for (paths) |path| try self.refuse(path, "a derived predicate cannot be written; it is computed from stored facts");
                    try out.append(self.a, clause);
                },
                .merge => |merge| {
                    try self.refuse(merge.path, "a derived predicate cannot be written; it is computed from stored facts");
                    try out.append(self.a, clause);
                },
                else => try out.append(self.a, clause),
            }
        }
        return out.toOwnedSlice(self.a);
    }

    /// Applies a projection to the scope: without `*` it replaces what was
    /// bound, unless it is the result of a subquery, which adds to it.
    fn project(self: *Expander, projection: ast.Projection, scope: *Names, adds: bool) Error!void {
        if (!projection.wildcard and !adds) scope.clearRetainingCapacity();
        for (projection.items) |item| {
            if (item.alias) |alias| {
                try scope.append(self.a, alias);
            } else if (item.expression.value == .variable) {
                try scope.append(self.a, item.expression.value.variable);
            }
        }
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
    fn expression(self: *Expander, input: *const ast.Expr, scope: []const []const u8) Error!*const ast.Expr {
        switch (input.value) {
            .exists => |inner| {
                var local: Names = .empty;
                try local.appendSlice(self.a, scope);
                const out = try self.a.create(ast.Expr);
                out.* = input.*;
                out.value = .{ .exists = try self.clauses(inner, &local) };
                return out;
            },
            .unary => |unary| {
                if (unary.op != .not) return input;
                const out = try self.a.create(ast.Expr);
                out.* = input.*;
                out.value = .{ .unary = .{ .op = unary.op, .operand = try self.expression(unary.operand, scope) } };
                return out;
            },
            .binary => |binary| {
                if (binary.op != .@"and" and binary.op != .@"or" and binary.op != .xor) return input;
                const out = try self.a.create(ast.Expr);
                out.* = input.*;
                out.value = .{ .binary = .{ .op = binary.op, .left = try self.expression(binary.left, scope), .right = try self.expression(binary.right, scope) } };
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

    /// Appends the clauses that replace one `MATCH`.
    ///
    /// The patterns left after removing derived predicates are the pieces. A
    /// piece is an anchor when it holds a node the statement already has, or
    /// one that inline properties or a selective test in `WHERE` pin down
    /// (an equality, `IN`, or a string match that reads only that node). Anchors
    /// are matched first. Each derived predicate then becomes, in order of
    /// preference: a condition, when all its nodes are matched; a subquery
    /// that starts from the matched node and produces the other; or a
    /// subquery that produces every fact of the predicate. The remaining
    /// pieces and the caller's `WHERE` come last, over the produced nodes.
    fn expandMatch(self: *Expander, span: ast.Span, input: ast.Match, scope: []const []const u8, out: *std.ArrayList(ast.Clause)) Error!void {
        var result = input;
        if (input.predicate) |predicate| {
            // The predicate also sees what this clause itself matches.
            var visible: Names = .empty;
            try visible.appendSlice(self.a, scope);
            for (input.paths) |path| {
                for (path.nodes) |node| if (node.alias) |alias| try visible.append(self.a, alias);
                for (path.edges) |edge| if (edge.alias) |alias| try visible.append(self.a, alias);
            }
            result.predicate = try self.expression(predicate, visible.items);
        }
        var pieces: std.ArrayList(ast.Path) = .empty;
        var atoms: std.ArrayList(Atom) = .empty;
        var found = false;
        for (input.paths) |path| {
            if (!self.uses(path)) {
                try pieces.append(self.a, path);
                continue;
            }
            found = true;
            if (input.optional) return self.fail(path.span, "OPTIONAL MATCH cannot use a derived predicate; test it with EXISTS in WHERE instead");
            if (path.alias != null or path.selector != .all) return self.fail(path.span, "a path that uses a derived predicate cannot be named or be a shortest path");
            try self.splitPath(path, &pieces, &atoms);
        }
        if (!found) return out.append(self.a, .{ .span = span, .operation = .{ .match = result } });

        // Tests in WHERE that pin a node of this clause.
        var pins: std.ArrayList(struct { alias: []const u8, holds: *const ast.Expr }) = .empty;
        if (input.predicate) |predicate| {
            var pending: std.ArrayList(*const ast.Expr) = .empty;
            try pending.append(self.a, predicate);
            while (pending.pop()) |item| switch (item.value) {
                .binary => |binary| switch (binary.op) {
                    .@"and" => {
                        try pending.append(self.a, binary.left);
                        try pending.append(self.a, binary.right);
                    },
                    // A selective test on one node of this clause: an
                    // equality, a membership or a string match.
                    .eq, .in, .starts_with, .ends_with, .contains, .regex => {
                        var subject: ?[]const u8 = null;
                        if (only(item, &subject)) if (subject) |alias| try pins.append(self.a, .{ .alias = alias, .holds = item });
                    },
                    else => {},
                },
                else => {},
            };
        }

        var matched: Names = .empty;
        try matched.appendSlice(self.a, scope);
        const anchor = try self.a.alloc(bool, pieces.items.len);
        for (pieces.items, anchor) |piece, *flag| {
            flag.* = for (piece.nodes) |node| {
                const alias = node.alias orelse continue;
                if (has(scope, alias) or node.properties.len != 0) break true;
                const pinned = for (pins.items) |pin| {
                    if (std.mem.eql(u8, pin.alias, alias)) break true;
                } else false;
                if (pinned) break true;
            } else false;
        }
        // An undirected use, or one from a node to itself, is only ever
        // tested, so its nodes are matched up front.
        for (atoms.items) |atom| {
            if (!atom.either and !(atom.arity == 2 and std.mem.eql(u8, atom.arguments[0], atom.arguments[1]))) continue;
            for (pieces.items, anchor) |piece, *flag| for (piece.nodes) |node| {
                if (node.alias != null and has(atom.args(), node.alias.?)) flag.* = true;
            };
        }
        for (pieces.items, anchor) |piece, flag| {
            if (flag) for (piece.nodes) |node| if (node.alias) |alias| try matched.append(self.a, alias);
        }

        var condition: std.ArrayList(u8) = .empty;
        var generators: std.ArrayList(u8) = .empty;
        var remaining = atoms.items.len;
        while (remaining != 0) : (remaining -= 1) {
            var pick: ?*Atom = null;
            var bound: [2]bool = .{ false, false };
            var best: usize = 0;
            for (atoms.items) |*atom| {
                if (atom.done) continue;
                var count: usize = 0;
                for (atom.args()) |argument| count += @intFromBool(has(matched.items, argument));
                const score = if (count == atom.arity) 3 else if (count != 0) 2 else @as(usize, 1);
                if (score <= best) continue;
                best = score;
                pick = atom;
            }
            const atom = pick.?;
            atom.done = true;
            for (atom.args(), 0..) |argument, at| bound[at] = has(matched.items, argument);
            if (best == 3) {
                if (condition.items.len != 0) try condition.appendSlice(self.a, " AND ");
                if (atom.either) {
                    try condition.append(self.a, '(');
                    try self.tested(atom.span, atom.name, atom.args(), &condition);
                    try condition.appendSlice(self.a, " OR ");
                    try self.tested(atom.span, atom.name, &.{ atom.arguments[1], atom.arguments[0] }, &condition);
                    try condition.append(self.a, ')');
                } else try self.tested(atom.span, atom.name, atom.args(), &condition);
                continue;
            }
            const names = try self.freshPrefix();
            var diagnosed: rules.Diagnostic = .{};
            const text = rules.lowerGenerator(self.a, self.admitted.program, self.admitted.analysis, atom.name, atom.args(), bound[0..atom.arity], .{ .key_property = self.admitted.key_property, .variable_prefix = names }, &diagnosed) catch |err| switch (err) {
                error.OutOfMemory => return error.OutOfMemory,
                error.NotLowerable => return self.fail(atom.span, diagnosed.message),
            };
            try generators.appendSlice(self.a, text);
            try generators.append(self.a, ' ');
            for (atom.args()) |argument| try matched.append(self.a, argument);
        }

        const extra: ?*const ast.Expr = if (condition.items.len == 0) null else compiled: {
            const parsed = try self.compile(span, try std.fmt.allocPrint(self.a, "MATCH (n) WHERE {s} RETURN 1 AS found", .{condition.items}));
            break :compiled parsed[0].operation.match.predicate.?;
        };
        const predicate = try self.both(span, result.predicate, extra);
        if (generators.items.len == 0) {
            result.paths = try pieces.toOwnedSlice(self.a);
            result.predicate = predicate;
            return out.append(self.a, .{ .span = span, .operation = .{ .match = result } });
        }

        var first: std.ArrayList(ast.Path) = .empty;
        var last: std.ArrayList(ast.Path) = .empty;
        var pinned: ?*const ast.Expr = null;
        for (pieces.items, anchor) |piece, flag| {
            try (if (flag) &first else &last).append(self.a, piece);
            if (!flag) continue;
            for (pins.items) |pin| for (piece.nodes) |node| {
                if (node.alias != null and std.mem.eql(u8, node.alias.?, pin.alias)) pinned = try self.both(span, pinned, pin.holds);
            };
        }
        if (first.items.len != 0) {
            var before = result;
            before.paths = try first.toOwnedSlice(self.a);
            before.predicate = pinned;
            try out.append(self.a, .{ .span = span, .operation = .{ .match = before } });
        }
        const produced = try self.compile(span, try std.fmt.allocPrint(self.a, "{s}RETURN 1 AS found", .{generators.items}));
        try out.appendSlice(self.a, produced[0 .. produced.len - 1]);
        result.paths = try last.toOwnedSlice(self.a);
        result.predicate = predicate;
        try out.append(self.a, .{ .span = span, .operation = .{ .match = result } });
    }

    fn both(self: *Expander, span: ast.Span, left: ?*const ast.Expr, right: ?*const ast.Expr) Error!?*const ast.Expr {
        const l = left orelse return right;
        const r = right orelse return left;
        const joined = try self.a.create(ast.Expr);
        joined.* = .{ .span = span, .depth = @max(l.depth, r.depth) + 1, .value = .{ .binary = .{ .op = .@"and", .left = l, .right = r } } };
        return joined;
    }

    /// The compiler is the only producer of statement trees, so generated
    /// text is compiled as a statement of its own. Its spans index that
    /// text; they are pointed at the clause being replaced so that nothing
    /// downstream slices the caller's text out of range.
    fn compile(self: *Expander, span: ast.Span, statement: []const u8) Error![]const ast.Clause {
        var ignored: compiler.Diagnostic = .{};
        const parsed = compiler.compileInto(self.a, statement, .{}, &ignored) catch |err| switch (err) {
            error.OutOfMemory => return error.OutOfMemory,
            else => return self.fail(span, "the rules for a predicate used here are too large to run inside a statement"),
        };
        var copy = try self.a.dupe(ast.Clause, parsed.query.clauses);
        respan([]ast.Clause, &copy, span);
        return copy;
    }

    /// Splits `input` at each derived relationship, appending the pieces to
    /// `pieces` and the derived predicates it used to `atoms`.
    fn splitPath(self: *Expander, input: ast.Path, pieces: *std.ArrayList(ast.Path), atoms: *std.ArrayList(Atom)) Error!void {
        const nodes = try self.a.dupe(ast.Node, input.nodes);
        for (nodes) |*node| {
            var kept: std.ArrayList([]const u8) = .empty;
            for (node.labels) |label| {
                if (self.admitted.derived(label, 1) == null) {
                    try kept.append(self.a, label);
                    continue;
                }
                try atoms.append(self.a, .{ .span = node.span, .name = label, .arguments = .{ try self.nodeName(node), "" }, .arity = 1 });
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
            try atoms.append(self.a, .{
                .span = edge.span,
                .name = edge.types[0],
                .arguments = if (edge.direction == .in) .{ right, left } else .{ left, right },
                .arity = 2,
                .either = edge.direction == .both,
            });
            try pieces.append(self.a, .{ .span = input.span, .alias = null, .nodes = nodes[start .. at + 1], .edges = input.edges[start..at] });
            start = at + 1;
        }
        try pieces.append(self.a, .{ .span = input.span, .alias = null, .nodes = nodes[start..], .edges = input.edges[start..] });
    }

    /// The node's variable, giving an anonymous node one.
    fn nodeName(self: *Expander, node: *ast.Node) Error![]const u8 {
        if (node.alias) |alias| return alias;
        const alias = try std.fmt.allocPrint(self.a, reserved_prefix ++ "{d}", .{self.next});
        self.next += 1;
        node.alias = alias;
        return alias;
    }

    fn freshPrefix(self: *Expander) Error![]const u8 {
        defer self.next += 1;
        return std.fmt.allocPrint(self.a, reserved_prefix ++ "{d}_", .{self.next});
    }

    fn tested(self: *Expander, span: ast.Span, predicate: []const u8, arguments: []const []const u8, condition: *std.ArrayList(u8)) Error!void {
        var found: rules.Diagnostic = .{};
        const text = rules.lowerCondition(self.a, self.admitted.program, self.admitted.analysis, predicate, arguments, .{ .key_property = self.admitted.key_property, .variable_prefix = try self.freshPrefix() }, &found) catch |err| switch (err) {
            error.OutOfMemory => return error.OutOfMemory,
            error.NotLowerable => return self.fail(span, found.message),
        };
        try condition.appendSlice(self.a, text);
    }
};

/// Sets every span reachable from `value` to `span`. The tree must be one the
/// compiler has just built for this module, which it then owns.
fn respan(comptime T: type, value: *T, span: ast.Span) void {
    if (T == ast.Span) {
        value.* = span;
        return;
    }
    switch (@typeInfo(T)) {
        .@"struct" => |info| inline for (info.field_names, info.field_types, info.field_attrs) |name, Field, attrs| {
            if (!attrs.@"comptime") respan(Field, &@field(value, name), span);
        },
        .@"union" => |info| {
            if (info.tag_type == null) return;
            switch (value.*) {
                inline else => |*payload| if (@TypeOf(payload.*) != void) respan(@TypeOf(payload.*), payload, span),
            }
        },
        .optional => |info| if (value.*) |*payload| respan(info.child, payload, span),
        .pointer => |info| {
            if (info.child == u8) return;
            switch (info.size) {
                .slice => for (@constCast(value.*)) |*item| respan(info.child, item, span),
                .one => respan(info.child, @constCast(value.*), span),
                else => {},
            }
        },
        .array => |info| for (value) |*item| respan(info.child, item, span),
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

fn kinds(a: std.mem.Allocator, clauses: []const ast.Clause) ![]const u8 {
    var out: std.ArrayList(u8) = .empty;
    for (clauses) |clause| {
        if (out.items.len != 0) try out.append(a, ' ');
        try out.appendSlice(a, @tagName(clause.operation));
    }
    return out.items;
}

test "derived relationships and labels are produced from stored facts" {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var diagnostic: compiler.Diagnostic = .{};

    // Before expansion the statement names a type the graph does not store.
    const raw = try compiler.compileInto(a, "MATCH (s:Node)-[:owner]->(p) RETURN s.id", .{}, &diagnostic);
    try testing.expect(std.meta.isError(binder.validate(a, org, raw.query)));

    // Nothing pins either node, so the facts are produced first and the
    // caller's pattern and predicate then filter them.
    const free = try expandForTest(a, "MATCH (s:Node)-[:owner]->(p) WHERE s.id <> 'x' RETURN s.id, p.id", &diagnostic);
    try testing.expectEqualStrings("subquery match project", try kinds(a, free.clauses));
    const after = free.clauses[1].operation.match;
    try testing.expectEqual(@as(usize, 2), after.paths.len);
    try testing.expectEqualStrings("s", after.paths[0].nodes[0].alias.?);
    try testing.expectEqualStrings("Node", after.paths[0].nodes[0].labels[0]);
    try testing.expect(after.predicate.?.value != .exists);
    // The unbound subquery imports nothing.
    try testing.expect(free.clauses[0].operation.subquery[0].operation == .subquery);
    try binder.validate(a, org, free);

    // A node pinned by inline properties, by an equality in WHERE, or by an
    // earlier clause is matched first, and the subquery starts from it.
    for ([_][]const u8{
        "MATCH (s:Node {id: 'a'})-[:owner]->(p) RETURN p.id",
        "MATCH (s:Node)-[:owner]->(p) WHERE s.id = $id AND p.id <> 'x' RETURN p.id",
        "MATCH (s:Node)-[:owner]->(p) WHERE toLower(s.id) CONTAINS 'a' RETURN p.id",
        "MATCH (s:Node)-[:owner]->(p) WHERE s.id IN ['a', 'b'] RETURN p.id",
    }) |statement| {
        const pinned = try expandForTest(a, statement, &diagnostic);
        try testing.expectEqualStrings("match subquery match project", try kinds(a, pinned.clauses));
        try testing.expectEqualStrings("s", pinned.clauses[0].operation.match.paths[0].nodes[0].alias.?);
        try testing.expect(pinned.clauses[1].operation.subquery[0].operation == .project);
        try testing.expectEqualStrings("p", pinned.clauses[2].operation.match.paths[0].nodes[0].alias.?);
        try binder.validate(a, org, pinned);
    }
    const earlier = try expandForTest(a, "MATCH (s:Node) WITH s LIMIT 1 MATCH (p)<-[:owner]-(s) RETURN p.id", &diagnostic);
    try testing.expectEqualStrings("match project match subquery match project", try kinds(a, earlier.clauses));
    try binder.validate(a, org, earlier);

    // With both nodes matched the predicate is only tested.
    const tested = try expandForTest(a, "MATCH (s:Node {id: 'a'}), (p:Node {id: 'b'}) MATCH (s)-[:owner]->(p) RETURN p.id", &diagnostic);
    try testing.expectEqualStrings("match match project", try kinds(a, tested.clauses));
    try testing.expect(tested.clauses[1].operation.match.predicate.?.value.binary.op == .@"or");
    try binder.validate(a, org, tested);

    // An undirected use and a use from a node to itself are tested as well.
    const either = try expandForTest(a, "MATCH (s:Node)-[:owner]-(p:Node) RETURN p.id", &diagnostic);
    try testing.expectEqualStrings("match project", try kinds(a, either.clauses));
    try binder.validate(a, org, either);
    const self_loop = try expandForTest(a, "MATCH (s:Node)-[:owner]->(s) RETURN s.id", &diagnostic);
    try testing.expectEqualStrings("match project", try kinds(a, self_loop.clauses));
    try binder.validate(a, org, self_loop);

    // A chain of derived predicates: each subquery starts from a node the one
    // before produced. Anonymous nodes get a variable.
    const middle = try expandForTest(a, "MATCH (a {id: 'x'})-[:PART_OF]->()<-[:owner]-(:lead)-[:LEADS]->(d) RETURN a.id, d.id", &diagnostic);
    try testing.expectEqualStrings("match subquery match project", try kinds(a, middle.clauses));
    try testing.expectEqual(@as(usize, 1), middle.clauses[0].operation.match.paths[0].edges.len);
    try testing.expect(std.mem.startsWith(u8, middle.clauses[0].operation.match.paths[0].nodes[1].alias.?, reserved_prefix));
    try testing.expectEqual(@as(usize, 0), middle.clauses[2].operation.match.paths[0].nodes[0].labels.len);
    try binder.validate(a, org, middle);
    const chain = try expandForTest(a, "MATCH (a:lead)-[:owner]->(b)-[:owner]->(c) RETURN c.id", &diagnostic);
    try testing.expectEqualStrings("subquery subquery subquery match project", try kinds(a, chain.clauses));
    try binder.validate(a, org, chain);

    // Uses inside EXISTS and in a union arm are expanded too. Inside EXISTS
    // the outer node is already matched.
    const nested = try expandForTest(a, "MATCH (s:Node) WHERE NOT EXISTS { MATCH (s)-[:owner]->(p) RETURN 1 AS found } RETURN s.id UNION MATCH (s:lead) RETURN s.id", &diagnostic);
    const inner = nested.clauses[0].operation.match.predicate.?.value.unary.operand.value.exists;
    try testing.expectEqualStrings("match subquery match project", try kinds(a, inner));
    try testing.expect(inner[1].operation.subquery[0].operation == .project);
    try testing.expectEqualStrings("subquery match project", try kinds(a, nested.unions[0].clauses));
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
