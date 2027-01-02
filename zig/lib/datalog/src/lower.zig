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

//! Query-time lowering of a derived predicate to Cypher text.
//!
//! A binary stored predicate is a relationship type and a unary one is a node
//! label. A constant names the node whose key property equals it. Each way of
//! deriving the predicate becomes one `MATCH ... RETURN DISTINCT` arm, and the
//! arms are joined with `UNION`, so the result is a set as Datalog requires.
//!
//! Lowered here: non-recursive rules, negation, comparisons, and the
//! `transitive`, `symmetric`, `inverse` and `sub_predicate` properties. Not
//! lowered: recursion written as rules. Those need the fixpoint evaluator.

const std = @import("std");
const ast = @import("ast.zig");
const parser = @import("parser.zig");
const analysis_mod = @import("analysis.zig");

const Allocator = std.mem.Allocator;
const Diagnostic = parser.Diagnostic;
const Analysis = analysis_mod.Analysis;
const Predicate = analysis_mod.Predicate;

pub const Error = error{NotLowerable} || Allocator.Error;

pub const Options = struct {
    /// Node property that identifies a node. Constants and comparisons use it,
    /// and it is what the query returns for each argument.
    key_property: []const u8 = "id",
    /// Upper bound on `UNION` arms, and on alternatives inside one negation.
    max_branches: usize = 64,
    max_depth: usize = 16,
    /// Prefix of the variables the lowering introduces. A caller that splices
    /// the result into another statement picks one that cannot collide.
    variable_prefix: []const u8 = "v",
};

pub const Plan = struct {
    cypher: []const u8,
    /// One per argument of the predicate.
    columns: []const []const u8,
    branches: usize,
    uses_negation: bool,
};

const Var = u32;

const Term = union(enum) {
    variable: Var,
    constant: ast.Value,
};

const Edge = struct {
    types: []const []const u8,
    from: Var,
    to: Var,
    transitive: bool,
    symmetric: bool,
};

const Label = struct { name: []const u8, node: Var };
const Binding = struct { variable: Var, value: ast.Value };
const Equal = struct { a: Var, b: Var };
const Compare = struct { op: ast.CompareOp, left: Term, right: Term };

/// One conjunctive query. Every list is immutable once built, so conjunctions
/// can share tails when alternatives are multiplied out.
const Conjunction = struct {
    edges: []const Edge = &.{},
    labels: []const Label = &.{},
    bindings: []const Binding = &.{},
    equals: []const Equal = &.{},
    compares: []const Compare = &.{},
    /// Each entry is emitted as `NOT EXISTS { ... }`.
    negations: []const Conjunction = &.{},
};

const Lowering = struct {
    arena: Allocator,
    program: ast.Program,
    analysis: Analysis,
    options: Options,
    diagnostic: *Diagnostic,
    next_variable: Var = 0,
    out: std.ArrayList(u8) = .empty,
    /// Names of the first variables when they are nodes the caller already
    /// matched. Empty when lowering a whole statement.
    given: []const []const u8 = &.{},

    /// The statement variable that stands for a node.
    fn node(self: *Lowering, variable: Var) Allocator.Error![]const u8 {
        if (variable < self.given.len) return self.given[variable];
        return std.fmt.allocPrint(self.arena, "{s}{d}", .{ self.options.variable_prefix, variable });
    }

    fn fail(self: *Lowering, span: ast.Span, message: []const u8) Error {
        self.diagnostic.* = .{ .span = span, .message = message };
        return error.NotLowerable;
    }

    fn fresh(self: *Lowering) Var {
        defer self.next_variable += 1;
        return self.next_variable;
    }

    fn join(self: *Lowering, comptime T: type, a: []const T, b: []const T) Allocator.Error![]const T {
        if (a.len == 0) return b;
        if (b.len == 0) return a;
        return std.mem.concat(self.arena, T, &.{ a, b });
    }

    fn merge(self: *Lowering, a: Conjunction, b: Conjunction) Allocator.Error!Conjunction {
        return .{
            .edges = try self.join(Edge, a.edges, b.edges),
            .labels = try self.join(Label, a.labels, b.labels),
            .bindings = try self.join(Binding, a.bindings, b.bindings),
            .equals = try self.join(Equal, a.equals, b.equals),
            .compares = try self.join(Compare, a.compares, b.compares),
            .negations = try self.join(Conjunction, a.negations, b.negations),
        };
    }

    fn cross(self: *Lowering, span: ast.Span, left: []const Conjunction, right: []const Conjunction) Error![]const Conjunction {
        if (left.len * right.len > self.options.max_branches)
            return self.fail(span, "the rule expands to too many alternatives to run as one query");
        const out = try self.arena.alloc(Conjunction, left.len * right.len);
        for (left, 0..) |a, i| {
            for (right, 0..) |b, j| out[i * right.len + j] = try self.merge(a, b);
        }
        return out;
    }

    fn one(self: *Lowering, conjunction: Conjunction) Allocator.Error![]const Conjunction {
        const out = try self.arena.alloc(Conjunction, 1);
        out[0] = conjunction;
        return out;
    }

    fn plainIdentifier(name: []const u8) bool {
        if (name.len == 0 or std.ascii.isDigit(name[0])) return false;
        for (name) |c| {
            if (!std.ascii.isAlphanumeric(c) and c != '_') return false;
        }
        return true;
    }

    /// The relationship types a transitive predicate closes over, or an error
    /// when its definition is more than stored edges.
    fn closureTypes(self: *Lowering, span: ast.Span, predicate: *const Predicate) Error![]const []const u8 {
        if (predicate.rules.len != 0 or predicate.inverse_of.len != 0)
            return self.fail(span, "a transitive predicate defined by rules or an inverse needs the fixpoint evaluator");
        var types: std.ArrayList([]const u8) = .empty;
        if (predicate.origin == .stored) try types.append(self.arena, predicate.name);
        for (predicate.sub_predicates) |name| {
            const sub = self.analysis.find(name).?;
            const plain = sub.origin == .stored and sub.rules.len == 0 and sub.inverse_of.len == 0 and
                sub.sub_predicates.len == 0 and (!sub.symmetric or predicate.symmetric);
            if (!plain) return self.fail(span, "a transitive predicate over a derived sub-predicate needs the fixpoint evaluator");
            try types.append(self.arena, name);
        }
        if (types.items.len == 0) return self.fail(span, "a transitive predicate needs stored facts to close over");
        return types.toOwnedSlice(self.arena);
    }

    /// Every way to satisfy `name(args)`.
    fn expand(self: *Lowering, span: ast.Span, name: []const u8, args: []const Term, depth: usize) Error![]const Conjunction {
        if (depth > self.options.max_depth) return self.fail(span, "rules are nested too deeply to run as one query");
        const predicate = self.analysis.find(name).?;
        if (!plainIdentifier(name)) return self.fail(span, "predicate names must be plain identifiers to run as a query");

        // Constants become nodes identified by their key.
        var prefix: Conjunction = .{};
        const vars = try self.arena.alloc(Var, args.len);
        var bindings: std.ArrayList(Binding) = .empty;
        for (args, 0..) |arg, i| switch (arg) {
            .variable => |variable| vars[i] = variable,
            .constant => |value| {
                vars[i] = self.fresh();
                try bindings.append(self.arena, .{ .variable = vars[i], .value = value });
            },
        };
        prefix.bindings = try bindings.toOwnedSlice(self.arena);

        var alternatives: std.ArrayList(Conjunction) = .empty;
        if (predicate.transitive) {
            if (predicate.recursion != .linear)
                return self.fail(span, "this predicate is recursive in a way that needs the fixpoint evaluator");
            const edges = try self.arena.alloc(Edge, 1);
            edges[0] = .{
                .types = try self.closureTypes(span, predicate),
                .from = vars[0],
                .to = vars[1],
                .transitive = true,
                .symmetric = predicate.symmetric,
            };
            try alternatives.append(self.arena, .{ .edges = edges });
        } else {
            if (predicate.recursion != .none)
                return self.fail(span, "recursive rules need the fixpoint evaluator; declare the predicate transitive if that is what the rule means");
            if (predicate.origin == .stored) switch (predicate.arity) {
                1 => {
                    const labels = try self.arena.alloc(Label, 1);
                    labels[0] = .{ .name = name, .node = vars[0] };
                    try alternatives.append(self.arena, .{ .labels = labels });
                },
                2 => {
                    const edges = try self.arena.alloc(Edge, 1);
                    const types = try self.arena.alloc([]const u8, 1);
                    types[0] = name;
                    edges[0] = .{ .types = types, .from = vars[0], .to = vars[1], .transitive = false, .symmetric = predicate.symmetric };
                    try alternatives.append(self.arena, .{ .edges = edges });
                },
                else => return self.fail(span, "only unary and binary stored predicates map onto a graph"),
            };
            // A symmetric derived predicate also holds with its arguments
            // swapped. A stored one is matched undirected instead.
            const orientations: usize = if (predicate.symmetric and predicate.arity == 2) 2 else 1;
            for (0..orientations) |orientation| {
                const a: Term = .{ .variable = vars[if (orientation == 0) 0 else 1] };
                const b: Term = if (predicate.arity == 2) .{ .variable = vars[if (orientation == 0) 1 else 0] } else a;
                for (predicate.sub_predicates) |sub| {
                    try alternatives.appendSlice(self.arena, try self.expand(span, sub, &.{ a, b }, depth + 1));
                }
                for (predicate.inverse_of) |inverse| {
                    try alternatives.appendSlice(self.arena, try self.expand(span, inverse, &.{ b, a }, depth + 1));
                }
                for (predicate.rules) |rule_index| {
                    const call = try self.arena.dupe(Var, vars);
                    if (orientation == 1) std.mem.swap(Var, &call[0], &call[1]);
                    try alternatives.appendSlice(self.arena, try self.instantiate(self.program.rules[rule_index], call, depth));
                }
            }
        }
        if (alternatives.items.len > self.options.max_branches)
            return self.fail(span, "the rule expands to too many alternatives to run as one query");
        return self.cross(span, try self.one(prefix), alternatives.items);
    }

    /// Every way to satisfy one rule whose head arguments are `call`.
    fn instantiate(self: *Lowering, rule: ast.Rule, call: []const Var, depth: usize) Error![]const Conjunction {
        var names: std.StringHashMapUnmanaged(Var) = .empty;
        var bindings: std.ArrayList(Binding) = .empty;
        var equals: std.ArrayList(Equal) = .empty;
        for (rule.head.args, call) |arg, variable| switch (arg.value) {
            .variable => |name| {
                const entry = try names.getOrPut(self.arena, name);
                if (entry.found_existing) {
                    try equals.append(self.arena, .{ .a = entry.value_ptr.*, .b = variable });
                } else entry.value_ptr.* = variable;
            },
            .wildcard => unreachable, // Rejected by analysis.
            else => try bindings.append(self.arena, .{ .variable = variable, .value = arg.value }),
        };

        var compares: std.ArrayList(Compare) = .empty;
        var negations: std.ArrayList(Conjunction) = .empty;
        var branches = try self.one(.{});
        for (rule.body) |literal| switch (literal) {
            .positive => |atom| {
                const alternatives = try self.expand(atom.span, atom.predicate, try self.terms(&names, atom.args), depth + 1);
                branches = try self.cross(atom.span, branches, alternatives);
            },
            .negative => |atom| {
                // not (a or b) is (not a) and (not b).
                const alternatives = try self.expand(atom.span, atom.predicate, try self.terms(&names, atom.args), depth + 1);
                try negations.appendSlice(self.arena, alternatives);
            },
            .comparison => |comparison| {
                const sides = try self.terms(&names, &.{ comparison.left, comparison.right });
                try compares.append(self.arena, .{ .op = comparison.op, .left = sides[0], .right = sides[1] });
            },
        };
        const shared: Conjunction = .{
            .bindings = try bindings.toOwnedSlice(self.arena),
            .equals = try equals.toOwnedSlice(self.arena),
            .compares = try compares.toOwnedSlice(self.arena),
            .negations = try negations.toOwnedSlice(self.arena),
        };
        return self.cross(rule.span, branches, try self.one(shared));
    }

    fn terms(self: *Lowering, names: *std.StringHashMapUnmanaged(Var), args: []const ast.Term) Allocator.Error![]const Term {
        const out = try self.arena.alloc(Term, args.len);
        for (args, out) |arg, *term| term.* = switch (arg.value) {
            .variable => |name| blk: {
                const entry = try names.getOrPut(self.arena, name);
                if (!entry.found_existing) entry.value_ptr.* = self.fresh();
                break :blk .{ .variable = entry.value_ptr.* };
            },
            .wildcard => .{ .variable = self.fresh() },
            else => .{ .constant = arg.value },
        };
        return out;
    }

    // Emission.

    const Scope = struct {
        conjunction: Conjunction,
        outer: ?*const Scope,
        /// Nodes matched outside the lowered text.
        nodes: []const Var = &.{},

        /// True when the variable is a node matched in this scope or an
        /// enclosing one.
        fn matched(self: *const Scope, variable: Var) bool {
            for (self.conjunction.edges) |edge| {
                if (edge.from == variable or edge.to == variable) return true;
            }
            for (self.conjunction.labels) |label| {
                if (label.node == variable) return true;
            }
            for (self.nodes) |outside| {
                if (outside == variable) return true;
            }
            return if (self.outer) |outer| outer.matched(variable) else false;
        }

        fn bound(self: *const Scope, variable: Var) ?ast.Value {
            for (self.conjunction.bindings) |binding| {
                if (binding.variable == variable) return binding.value;
            }
            return if (self.outer) |outer| outer.bound(variable) else null;
        }

        /// A matched node that the variable was unified with, if any.
        fn alias(self: *const Scope, variable: Var, steps: usize) ?Var {
            if (steps == 0) return null;
            var scope: ?*const Scope = self;
            while (scope) |current| : (scope = current.outer) {
                for (current.conjunction.equals) |equal| {
                    const other = if (equal.a == variable) equal.b else if (equal.b == variable) equal.a else continue;
                    if (self.matched(other) or self.bound(other) != null) return other;
                    if (self.alias(other, steps - 1)) |found| return found;
                }
            }
            return null;
        }
    };

    fn write(self: *Lowering, text: []const u8) Allocator.Error!void {
        try self.out.appendSlice(self.arena, text);
    }

    fn print(self: *Lowering, comptime format: []const u8, args: anytype) Allocator.Error!void {
        try self.out.print(self.arena, format, args);
    }

    fn writeValue(self: *Lowering, value: ast.Value) Allocator.Error!void {
        switch (value) {
            .string => |text| {
                try self.write("\"");
                for (text) |c| switch (c) {
                    '"' => try self.write("\\\""),
                    '\\' => try self.write("\\\\"),
                    '\n' => try self.write("\\n"),
                    '\t' => try self.write("\\t"),
                    else => try self.out.append(self.arena, c),
                };
                try self.write("\"");
            },
            .integer => |number| try self.print("{d}", .{number}),
            .float => |number| try self.print("{d}", .{number}),
            .boolean => |flag| try self.write(if (flag) "true" else "false"),
            .variable, .wildcard => unreachable,
        }
    }

    /// Writes the value a variable stands for: a node's key, or a constant.
    fn writeVariable(self: *Lowering, scope: *const Scope, variable: Var) Error!void {
        if (scope.matched(variable)) return self.print("{s}.{s}", .{ try self.node(variable), self.options.key_property });
        if (scope.bound(variable)) |value| return self.writeValue(value);
        if (scope.alias(variable, 8)) |other| return self.writeVariable(scope, other);
        return self.fail(.{ .start = 0, .end = 0 }, "a rule argument is not tied to any stored fact");
    }

    fn writeTerm(self: *Lowering, scope: *const Scope, term: Term) Error!void {
        switch (term) {
            .variable => |variable| try self.writeVariable(scope, variable),
            .constant => |value| try self.writeValue(value),
        }
    }

    /// True when a pattern written now could start from this node.
    fn reached(_: *Lowering, scope: *const Scope, known: []const Var, variable: Var) bool {
        for (known) |item| {
            if (item == variable) return true;
        }
        return if (scope.outer) |outer| outer.matched(variable) else false;
    }

    /// Writes one end of a relationship pattern. A node that this pattern
    /// introduces takes its first pending label with it, so the label does
    /// not need a pattern of its own.
    fn endpoint(self: *Lowering, scope: *const Scope, label_done: []bool, known: *std.ArrayList(Var), variable: Var) Error!void {
        try self.print("({s}", .{try self.node(variable)});
        if (!self.reached(scope, known.items, variable)) {
            try known.append(self.arena, variable);
            for (scope.conjunction.labels, label_done) |label, *done| {
                if (done.* or label.node != variable) continue;
                try self.print(":{s}", .{label.name});
                done.* = true;
                break;
            }
        }
        try self.write(")");
    }

    fn writeBody(self: *Lowering, scope: *const Scope) Error!void {
        const conjunction = scope.conjunction;
        if (conjunction.edges.len == 0 and conjunction.labels.len == 0)
            return self.fail(.{ .start = 0, .end = 0 }, "a rule body needs a positive atom over stored facts to run as a query");
        // One MATCH per atom: two atoms may be satisfied by the same stored
        // edge, which a single MATCH pattern would exclude. Atoms are written
        // so that each starts from a node that is already matched wherever
        // one exists: the engine runs them in the order given, and a pattern
        // that starts from nothing is a scan for every row so far.
        const edge_done = try self.arena.alloc(bool, conjunction.edges.len);
        @memset(edge_done, false);
        const label_done = try self.arena.alloc(bool, conjunction.labels.len);
        @memset(label_done, false);
        var known: std.ArrayList(Var) = .empty;
        // Labels on nodes matched outside are filters; write them first.
        for (conjunction.labels, label_done) |label, *done| {
            if (scope.outer == null or !scope.outer.?.matched(label.node)) continue;
            try self.print("MATCH ({s}:{s}) ", .{ try self.node(label.node), label.name });
            done.* = true;
        }
        var remaining = conjunction.edges.len;
        while (remaining != 0) : (remaining -= 1) {
            // Prefer an edge that touches a matched node, then one whose end
            // carries a label, then the first left.
            var pick: ?usize = null;
            for (conjunction.edges, edge_done, 0..) |edge, done, at| {
                if (done) continue;
                if (self.reached(scope, known.items, edge.from) or self.reached(scope, known.items, edge.to)) {
                    pick = at;
                    break;
                }
            }
            if (pick == null) for (conjunction.edges, edge_done, 0..) |edge, done, at| {
                if (done) continue;
                const labelled = for (conjunction.labels, label_done) |label, used| {
                    if (!used and (label.node == edge.from or label.node == edge.to)) break true;
                } else false;
                if (labelled) {
                    pick = at;
                    break;
                }
            };
            if (pick == null) for (edge_done, 0..) |done, at| {
                if (!done) {
                    pick = at;
                    break;
                }
            };
            const edge = conjunction.edges[pick.?];
            edge_done[pick.?] = true;
            try self.write("MATCH ");
            try self.endpoint(scope, label_done, &known, edge.from);
            try self.write("-[:");
            for (edge.types, 0..) |name, i| {
                if (i != 0) try self.write("|");
                try self.write(name);
            }
            if (edge.transitive) try self.write("*1..");
            try self.print("]-{s}", .{if (edge.symmetric) "" else ">"});
            try self.endpoint(scope, label_done, &known, edge.to);
            try self.write(" ");
        }
        for (conjunction.labels, label_done) |label, done| {
            if (!done) try self.print("MATCH ({s}:{s}) ", .{ try self.node(label.node), label.name });
        }

        var first = true;
        for (conjunction.bindings) |binding| {
            // A constant that is not a node only matters if the same
            // variable was given a second, different constant.
            if (!scope.matched(binding.variable)) {
                const defining = scope.bound(binding.variable).?;
                if (std.meta.eql(defining, binding.value) or sameText(defining, binding.value)) continue;
                try self.condition(&first);
                try self.writeValue(defining);
                try self.write(" = ");
                try self.writeValue(binding.value);
                continue;
            }
            try self.condition(&first);
            try self.print("{s}.{s} = ", .{ try self.node(binding.variable), self.options.key_property });
            try self.writeValue(binding.value);
        }
        for (conjunction.equals) |equal| {
            const a_known = scope.matched(equal.a) or scope.bound(equal.a) != null;
            const b_known = scope.matched(equal.b) or scope.bound(equal.b) != null;
            // With one side unknown the pair is only a renaming.
            if (!a_known or !b_known) continue;
            try self.condition(&first);
            try self.writeVariable(scope, equal.a);
            try self.write(" = ");
            try self.writeVariable(scope, equal.b);
        }
        for (conjunction.compares) |compare| {
            try self.condition(&first);
            try self.writeTerm(scope, compare.left);
            try self.print(" {s} ", .{compare.op.symbol()});
            try self.writeTerm(scope, compare.right);
        }
        for (conjunction.negations) |negation| {
            try self.condition(&first);
            try self.write("NOT EXISTS { ");
            const inner: Scope = .{ .conjunction = negation, .outer = scope };
            try self.writeBody(&inner);
            try self.write("RETURN 1 AS found } ");
        }
    }

    fn condition(self: *Lowering, first: *bool) Allocator.Error!void {
        // Every condition but a negation ends without a space.
        if (self.out.items.len != 0 and self.out.items[self.out.items.len - 1] != ' ') try self.write(" ");
        try self.write(if (first.*) "WHERE " else "AND ");
        first.* = false;
    }

    fn sameText(a: ast.Value, b: ast.Value) bool {
        return a == .string and b == .string and std.mem.eql(u8, a.string, b.string);
    }
};

/// Column names come from the first rule's head variables, falling back to
/// `arg0`, `arg1`, ... so that a property-only predicate still has names.
fn columnNames(arena: Allocator, program: ast.Program, predicate: *const Predicate) Allocator.Error![]const []const u8 {
    const columns = try arena.alloc([]const u8, predicate.arity);
    for (columns, 0..) |*column, i| {
        column.* = try std.fmt.allocPrint(arena, "arg{d}", .{i});
        if (predicate.rules.len == 0) continue;
        const arg = program.rules[predicate.rules[0]].head.args[i];
        if (arg.value != .variable) continue;
        const name = arg.value.variable;
        var unique = true;
        for (columns[0..i]) |earlier| unique = unique and !std.mem.eql(u8, earlier, name);
        if (unique) column.* = name;
    }
    return columns;
}

/// Lowers `name` to one Cypher statement that returns its facts.
pub fn lower(
    arena: Allocator,
    program: ast.Program,
    analysis: Analysis,
    name: []const u8,
    options: Options,
    diagnostic: *Diagnostic,
) Error!Plan {
    var lowering: Lowering = .{
        .arena = arena,
        .program = program,
        .analysis = analysis,
        .options = options,
        .diagnostic = diagnostic,
    };
    const none: ast.Span = .{ .start = 0, .end = 0 };
    const predicate = analysis.find(name) orelse return lowering.fail(none, "unknown predicate");
    if (!Lowering.plainIdentifier(options.key_property)) return lowering.fail(none, "the key property must be a plain identifier");

    const head = try arena.alloc(Term, predicate.arity);
    for (head) |*term| term.* = .{ .variable = lowering.fresh() };
    const branches = try lowering.expand(none, name, head, 0);
    const columns = try columnNames(arena, program, predicate);

    for (branches, 0..) |branch, i| {
        if (i != 0) try lowering.write(" UNION ");
        const scope: Lowering.Scope = .{ .conjunction = branch, .outer = null };
        try lowering.writeBody(&scope);
        if (lowering.out.items[lowering.out.items.len - 1] != ' ') try lowering.write(" ");
        try lowering.write("RETURN DISTINCT ");
        for (head, columns, 0..) |term, column, at| {
            if (at != 0) try lowering.write(", ");
            try lowering.writeTerm(&scope, term);
            try lowering.print(" AS {s}", .{column});
        }
    }
    return .{
        .cypher = try lowering.out.toOwnedSlice(arena),
        .columns = columns,
        .branches = branches.len,
        .uses_negation = predicate.uses_negation,
    };
}

fn firstVariables(arena: Allocator, count: usize) Allocator.Error![]const Var {
    const nodes = try arena.alloc(Var, count);
    for (nodes, 0..) |*slot, at| slot.* = @intCast(at);
    return nodes;
}

/// Lowers `name` applied to nodes the caller has already matched into a
/// Cypher boolean expression: true when the predicate holds for them. Each
/// alternative derivation is one `EXISTS` subquery, so a pair of nodes is
/// reported once however many derivations it has.
///
/// `arguments` are the caller's variable names, one per argument, and must be
/// plain identifiers. The result is wrapped in parentheses.
pub fn lowerCondition(
    arena: Allocator,
    program: ast.Program,
    analysis: Analysis,
    name: []const u8,
    arguments: []const []const u8,
    options: Options,
    diagnostic: *Diagnostic,
) Error![]const u8 {
    var lowering: Lowering = .{
        .arena = arena,
        .program = program,
        .analysis = analysis,
        .options = options,
        .diagnostic = diagnostic,
        .given = arguments,
    };
    const none: ast.Span = .{ .start = 0, .end = 0 };
    const predicate = analysis.find(name) orelse return lowering.fail(none, "unknown predicate");
    if (predicate.arity != arguments.len) return lowering.fail(none, "wrong number of arguments for this predicate");
    if (!Lowering.plainIdentifier(options.key_property)) return lowering.fail(none, "the key property must be a plain identifier");
    for (arguments) |argument| {
        if (!Lowering.plainIdentifier(argument)) return lowering.fail(none, "a node used with a derived predicate needs a plain variable name");
    }

    const head = try arena.alloc(Term, predicate.arity);
    for (head) |*term| term.* = .{ .variable = lowering.fresh() };
    const branches = try lowering.expand(none, name, head, 0);
    const outer: Lowering.Scope = .{ .conjunction = .{}, .outer = null, .nodes = try firstVariables(arena, arguments.len) };

    try lowering.write("(");
    for (branches, 0..) |branch, i| {
        if (i != 0) try lowering.write(" OR ");
        try lowering.write("EXISTS { ");
        const scope: Lowering.Scope = .{ .conjunction = branch, .outer = &outer };
        try lowering.writeBody(&scope);
        if (lowering.out.items[lowering.out.items.len - 1] != ' ') try lowering.write(" ");
        try lowering.write("RETURN 1 AS found }");
    }
    try lowering.write(")");
    return lowering.out.toOwnedSlice(arena);
}

/// Lowers `name` into a Cypher `CALL { ... }` subquery that produces the
/// nodes it holds for. `bound[i]` says whether argument `i` is a node the
/// caller has already matched; the subquery imports those and returns the
/// others, under the caller's names, once per distinct combination. At least
/// one argument must be unbound: use `lowerCondition` when all are matched.
///
/// Each derivation starts from the imported nodes, so the work is
/// proportional to the facts around them and not to the size of the graph.
pub fn lowerGenerator(
    arena: Allocator,
    program: ast.Program,
    analysis: Analysis,
    name: []const u8,
    arguments: []const []const u8,
    bound: []const bool,
    options: Options,
    diagnostic: *Diagnostic,
) Error![]const u8 {
    var lowering: Lowering = .{
        .arena = arena,
        .program = program,
        .analysis = analysis,
        .options = options,
        .diagnostic = diagnostic,
    };
    const none: ast.Span = .{ .start = 0, .end = 0 };
    const predicate = analysis.find(name) orelse return lowering.fail(none, "unknown predicate");
    if (predicate.arity != arguments.len or bound.len != arguments.len) return lowering.fail(none, "wrong number of arguments for this predicate");
    if (!Lowering.plainIdentifier(options.key_property)) return lowering.fail(none, "the key property must be a plain identifier");
    for (arguments) |argument| {
        if (!Lowering.plainIdentifier(argument)) return lowering.fail(none, "a node used with a derived predicate needs a plain variable name");
    }

    const head = try arena.alloc(Term, predicate.arity);
    for (head) |*term| term.* = .{ .variable = lowering.fresh() };
    const branches = try lowering.expand(none, name, head, 0);

    var imported: std.ArrayList(Var) = .empty;
    var imports: std.ArrayList(u8) = .empty;
    for (bound, arguments, 0..) |is_bound, argument, at| {
        if (!is_bound) continue;
        try imported.append(arena, @intCast(at));
        try imports.appendSlice(arena, if (imports.items.len == 0) "WITH " else ", ");
        try imports.appendSlice(arena, argument);
    }
    if (imports.items.len != 0) try imports.append(arena, ' ');
    const outer: Lowering.Scope = .{ .conjunction = .{}, .outer = null, .nodes = imported.items };

    // Inside the subquery the produced nodes carry private names, so that
    // several derivations can be combined before the caller's names appear.
    const inner = try arena.dupe([]const u8, arguments);
    for (inner, bound, 0..) |*slot, is_bound, at| {
        if (!is_bound) slot.* = try std.fmt.allocPrint(arena, "{s}h{d}", .{ options.variable_prefix, at });
    }
    lowering.given = inner;

    try lowering.print("CALL {{ {s}", .{imports.items});
    for (branches, 0..) |branch, i| {
        const scope: Lowering.Scope = .{ .conjunction = branch, .outer = &outer };
        for (bound, 0..) |is_bound, at| {
            if (!is_bound and !scope.matched(@intCast(at)))
                return lowering.fail(none, "a derived predicate used in a statement needs every argument tied to a stored fact in each of its rules");
        }
        try lowering.print("CALL {{ {s}", .{imports.items});
        try lowering.writeBody(&scope);
        if (lowering.out.items[lowering.out.items.len - 1] != ' ') try lowering.write(" ");
        try lowering.write("RETURN collect(DISTINCT [");
        var first = true;
        for (inner, bound) |produced, is_bound| {
            if (is_bound) continue;
            if (!first) try lowering.write(", ");
            first = false;
            try lowering.write(produced);
        }
        try lowering.print("]) AS {s}l{d} }} ", .{ options.variable_prefix, i });
    }
    try lowering.write("UNWIND ");
    for (branches, 0..) |_, i| {
        if (i != 0) try lowering.write(" + ");
        try lowering.print("{s}l{d}", .{ options.variable_prefix, i });
    }
    try lowering.print(" AS {s}r RETURN DISTINCT ", .{options.variable_prefix});
    var column: usize = 0;
    for (arguments, bound) |argument, is_bound| {
        if (is_bound) continue;
        if (column != 0) try lowering.write(", ");
        try lowering.print("{s}r[{d}] AS {s}", .{ options.variable_prefix, column, argument });
        column += 1;
    }
    if (column == 0) return lowering.fail(none, "every argument is already matched");
    try lowering.write(" }");
    return lowering.out.toOwnedSlice(arena);
}

const testing = std.testing;

const org = [_]analysis_mod.BasePredicate{
    .{ .name = "part_of" },
    .{ .name = "leads" },
    .{ .name = "member_of" },
    .{ .name = "reports_to" },
    .{ .name = "alternative_to" },
    .{ .name = "born" },
    .{ .name = "died" },
    .{ .name = "Departed", .arity = 1 },
};

fn lowerForTest(arena: Allocator, source: []const u8, name: []const u8, diagnostic: *Diagnostic) !Plan {
    const program = try parser.parse(arena, source, .{}, diagnostic);
    const result = try analysis_mod.analyze(arena, program, &org, diagnostic);
    return lower(arena, program, result, name, .{}, diagnostic);
}

fn expectLowered(source: []const u8, name: []const u8, expected: []const u8) !void {
    var arena_state: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena_state.deinit();
    var diagnostic: Diagnostic = .{};
    const plan = lowerForTest(arena_state.allocator(), source, name, &diagnostic) catch |err| {
        std.debug.print("lowering failed: {s}\n", .{diagnostic.message});
        return err;
    };
    try testing.expectEqualStrings(expected, plan.cypher);
}

test "lowers a rule with negation to one statement" {
    try expectLowered(
        "owner(Svc, P) :- part_of(Svc, Team), leads(P, Team), not 'Departed'(P).",
        "owner",
        "MATCH (v0)-[:part_of]->(v2) MATCH (v1)-[:leads]->(v2) " ++
            "WHERE NOT EXISTS { MATCH (v1:Departed) RETURN 1 AS found } " ++
            "RETURN DISTINCT v0.id AS Svc, v1.id AS P",
    );
}

test "lowers predicate properties" {
    try expectLowered(":- transitive(reports_to).\nboss(P, B) :- reports_to(P, B).", "boss", "MATCH (v0)-[:reports_to*1..]->(v1) RETURN DISTINCT v0.id AS P, v1.id AS B");
    try expectLowered(":- symmetric(alternative_to).\nalt(A, B) :- alternative_to(A, B).", "alt", "MATCH (v0)-[:alternative_to]-(v1) RETURN DISTINCT v0.id AS A, v1.id AS B");
    try expectLowered(":- inverse(part_of, has_part).", "has_part", "MATCH (v1)-[:part_of]->(v0) RETURN DISTINCT v0.id AS arg0, v1.id AS arg1");
    // A stored predicate with a sub-predicate is the union of both.
    try expectLowered(":- sub_predicate(leads, member_of).", "member_of", "MATCH (v0)-[:member_of]->(v1) RETURN DISTINCT v0.id AS arg0, v1.id AS arg1 UNION " ++
        "MATCH (v0)-[:leads]->(v1) RETURN DISTINCT v0.id AS arg0, v1.id AS arg1");
    // Transitive over a predicate with a sub-predicate closes over both types.
    try expectLowered(":- sub_predicate(leads, member_of).\n:- transitive(member_of).", "member_of", "MATCH (v0)-[:member_of|leads*1..]->(v1) RETURN DISTINCT v0.id AS arg0, v1.id AS arg1");
}

test "lowers constants, comparisons and several rules" {
    try expectLowered(
        "violation(born_after_death, P) :- born(P, D1), died(P, D2), D2 < D1.",
        "violation",
        "MATCH (v1)-[:born]->(v2) MATCH (v1)-[:died]->(v3) WHERE v3.id < v2.id " ++
            "RETURN DISTINCT \"born_after_death\" AS arg0, v1.id AS P",
    );
    try expectLowered(
        "payments_lead(P) :- leads(P, payments).",
        "payments_lead",
        "MATCH (v0)-[:leads]->(v1) WHERE v1.id = \"payments\" RETURN DISTINCT v0.id AS P",
    );
    try expectLowered(
        "linked(X, Y) :- part_of(X, Y).\nlinked(X, Y) :- leads(X, Y), X != Y.",
        "linked",
        "MATCH (v0)-[:part_of]->(v1) RETURN DISTINCT v0.id AS X, v1.id AS Y UNION " ++
            "MATCH (v0)-[:leads]->(v1) WHERE v0.id <> v1.id RETURN DISTINCT v0.id AS X, v1.id AS Y",
    );
}

test "unfolds derived predicates, including under negation" {
    try expectLowered(
        \\owner(Svc, P) :- part_of(Svc, Team), leads(P, Team).
        \\owned(Svc) :- owner(Svc, _).
        \\unowned(Svc) :- part_of(Svc, _), not owned(Svc).
    ,
        "unowned",
        "MATCH (v0)-[:part_of]->(v1) WHERE NOT EXISTS { " ++
            "MATCH (v0)-[:part_of]->(v3) MATCH (v2)-[:leads]->(v3) RETURN 1 AS found } " ++
            "RETURN DISTINCT v0.id AS Svc",
    );
    // A repeated head variable constrains the caller's two arguments.
    try expectLowered(
        "self(X, X) :- leads(X, _).\nself_led(A, B) :- self(A, B), part_of(A, B).",
        "self_led",
        "MATCH (v0)-[:leads]->(v2) MATCH (v0)-[:part_of]->(v1) WHERE v0.id = v1.id " ++
            "RETURN DISTINCT v0.id AS A, v1.id AS B",
    );
}

test "refuses what needs the fixpoint evaluator" {
    var arena_state: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena_state.deinit();
    const cases = [_]struct { source: []const u8, name: []const u8, message: []const u8 }{
        .{
            .source = "chain(X, Y) :- reports_to(X, Y).\nchain(X, Z) :- reports_to(X, Y), chain(Y, Z).",
            .name = "chain",
            .message = "recursive rules need the fixpoint evaluator; declare the predicate transitive if that is what the rule means",
        },
        .{
            .source = "up(X, Y) :- reports_to(X, Y).\n:- transitive(up).",
            .name = "up",
            .message = "a transitive predicate defined by rules or an inverse needs the fixpoint evaluator",
        },
        .{
            .source = "flag(X) :- 'Departed'(X), 1 < 2.\nlit(a) :- 1 < 2.",
            .name = "lit",
            .message = "a rule body needs a positive atom over stored facts to run as a query",
        },
    };
    for (cases) |case| {
        var diagnostic: Diagnostic = .{};
        try testing.expectError(error.NotLowerable, lowerForTest(arena_state.allocator(), case.source, case.name, &diagnostic));
        try testing.expectEqualStrings(case.message, diagnostic.message);
    }
}

test "bounds the number of alternatives" {
    var arena_state: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena_state.deinit();
    const arena = arena_state.allocator();
    var diagnostic: Diagnostic = .{};
    const source =
        \\either(X, Y) :- part_of(X, Y).
        \\either(X, Y) :- leads(X, Y).
        \\three(A, D) :- either(A, B), either(B, C), either(C, D).
    ;
    const program = try parser.parse(arena, source, .{}, &diagnostic);
    const result = try analysis_mod.analyze(arena, program, &org, &diagnostic);
    const plan = try lower(arena, program, result, "three", .{}, &diagnostic);
    try testing.expectEqual(@as(usize, 8), plan.branches);
    try testing.expectError(error.NotLowerable, lower(arena, program, result, "three", .{ .max_branches = 4 }, &diagnostic));
    try testing.expectEqualStrings("the rule expands to too many alternatives to run as one query", diagnostic.message);
}

test "lowers a predicate over matched nodes to a condition" {
    var arena_state: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena_state.deinit();
    const arena = arena_state.allocator();
    var diagnostic: Diagnostic = .{};
    const source =
        \\owner(Svc, P) :- part_of(Svc, Team), leads(P, Team), not 'Departed'(P).
        \\owner(Svc, P) :- leads(P, Svc).
        \\lead(P) :- leads(P, payments).
    ;
    const program = try parser.parse(arena, source, .{}, &diagnostic);
    const result = try analysis_mod.analyze(arena, program, &org, &diagnostic);
    try testing.expectEqualStrings(
        "(EXISTS { MATCH (s)-[:part_of]->(r0_2) MATCH (p)-[:leads]->(r0_2) WHERE NOT EXISTS { MATCH (p:Departed) RETURN 1 AS found } RETURN 1 AS found }" ++
            " OR EXISTS { MATCH (p)-[:leads]->(s) RETURN 1 AS found })",
        try lowerCondition(arena, program, result, "owner", &.{ "s", "p" }, .{ .variable_prefix = "r0_" }, &diagnostic),
    );
    try testing.expectEqualStrings(
        "(EXISTS { MATCH (n)-[:leads]->(r1_1) WHERE r1_1.id = \"payments\" RETURN 1 AS found })",
        try lowerCondition(arena, program, result, "lead", &.{"n"}, .{ .variable_prefix = "r1_" }, &diagnostic),
    );
    try testing.expectError(error.NotLowerable, lowerCondition(arena, program, result, "lead", &.{"my node"}, .{}, &diagnostic));
}

test "lowers a predicate to a subquery that produces its unmatched arguments" {
    var arena_state: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena_state.deinit();
    const arena = arena_state.allocator();
    var diagnostic: Diagnostic = .{};
    const source =
        \\owner(Svc, P) :- 'Departed'(X), part_of(Svc, Team), leads(P, Team), member_of(X, Team).
        \\owner(Svc, P) :- leads(P, Svc).
        \\fixed(P, T) :- leads(P, T), T = payments.
    ;
    const program = try parser.parse(arena, source, .{}, &diagnostic);
    const result = try analysis_mod.analyze(arena, program, &org, &diagnostic);
    // With the first argument matched, each derivation starts from it, and a
    // label joins the pattern that introduces its node.
    try testing.expectEqualStrings(
        "CALL { WITH s " ++
            "CALL { WITH s MATCH (s)-[:part_of]->(g_3) MATCH (g_h1)-[:leads]->(g_3) MATCH (g_2:Departed)-[:member_of]->(g_3) RETURN collect(DISTINCT [g_h1]) AS g_l0 } " ++
            "CALL { WITH s MATCH (g_h1)-[:leads]->(s) RETURN collect(DISTINCT [g_h1]) AS g_l1 } " ++
            "UNWIND g_l0 + g_l1 AS g_r RETURN DISTINCT g_r[0] AS p }",
        try lowerGenerator(arena, program, result, "owner", &.{ "s", "p" }, &.{ true, false }, .{ .variable_prefix = "g_" }, &diagnostic),
    );
    // With nothing matched it produces every fact of the predicate.
    try testing.expectEqualStrings(
        "CALL { CALL { MATCH (g_h0)-[:leads]->(g_h1) WHERE g_h1.id = \"payments\" RETURN collect(DISTINCT [g_h0, g_h1]) AS g_l0 } UNWIND g_l0 AS g_r RETURN DISTINCT g_r[0] AS p, g_r[1] AS t }",
        try lowerGenerator(arena, program, result, "fixed", &.{ "p", "t" }, &.{ false, false }, .{ .variable_prefix = "g_" }, &diagnostic),
    );
    // With every argument matched there is nothing to produce.
    try testing.expectError(error.NotLowerable, lowerGenerator(arena, program, result, "owner", &.{ "s", "p" }, &.{ true, true }, .{}, &diagnostic));
}
