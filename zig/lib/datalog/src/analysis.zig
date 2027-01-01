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

//! Admission checks for a rule program.
//!
//! A program is admitted only if every predicate is known and used with one
//! arity, every rule is safe, and negation is stratified. The result also
//! says how each derived predicate can be evaluated: by rewriting a query
//! (`none` and `linear` recursion) or only by a fixpoint evaluator (`general`).

const std = @import("std");
const ast = @import("ast.zig");
const parser = @import("parser.zig");

const Allocator = std.mem.Allocator;
const Diagnostic = parser.Diagnostic;

pub const Error = error{InvalidRule} || Allocator.Error;

/// A stored predicate the program may read, such as a graph relationship.
pub const BasePredicate = struct {
    name: []const u8,
    arity: usize = 2,
};

pub const Recursion = enum {
    /// The predicate does not depend on itself.
    none,
    /// It depends only on itself, through at most one body atom per rule, or
    /// through a `transitive` property.
    linear,
    /// Mutual or nonlinear recursion. Needs the fixpoint evaluator.
    general,
};

pub const Origin = enum { stored, derived };

pub const Predicate = struct {
    name: []const u8,
    arity: usize,
    origin: Origin,
    /// 0 for stored predicates. A predicate is evaluated after every
    /// predicate in a lower stratum.
    stratum: u32 = 0,
    recursion: Recursion = .none,
    /// True when the predicate, or one it depends on, is defined with `not`.
    /// Results that depend on negation hold for the stored fact set only.
    uses_negation: bool = false,
    transitive: bool = false,
    symmetric: bool = false,
    /// Indexes into `Program.rules` of the rules with this head.
    rules: []const usize = &.{},
    /// Predicates `q` declared by `:- inverse(q, this).`
    inverse_of: []const []const u8 = &.{},
    /// Predicates `q` declared by `:- sub_predicate(q, this).`
    sub_predicates: []const []const u8 = &.{},
};

pub const Analysis = struct {
    /// Stored predicates first, then derived ones in evaluation order.
    predicates: []const Predicate,

    pub fn find(self: Analysis, name: []const u8) ?*const Predicate {
        for (self.predicates) |*predicate| {
            if (std.mem.eql(u8, predicate.name, name)) return predicate;
        }
        return null;
    }

    /// True when no derived predicate needs the fixpoint evaluator.
    pub fn lowerable(self: Analysis) bool {
        for (self.predicates) |predicate| {
            if (predicate.recursion == .general) return false;
        }
        return true;
    }
};

const Edge = struct { to: usize, negative: bool };

const Node = struct {
    name: []const u8,
    arity: usize,
    origin: Origin,
    span: ast.Span,
    transitive: bool = false,
    symmetric: bool = false,
    rules: std.ArrayList(usize) = .empty,
    inverse_of: std.ArrayList([]const u8) = .empty,
    sub_predicates: std.ArrayList([]const u8) = .empty,
    edges: std.ArrayList(Edge) = .empty,
    // Tarjan state.
    index: ?u32 = null,
    low: u32 = 0,
    on_stack: bool = false,
    component: u32 = 0,
};

const Checker = struct {
    arena: Allocator,
    diagnostic: *Diagnostic,
    nodes: std.ArrayList(Node) = .empty,
    by_name: std.StringHashMapUnmanaged(usize) = .empty,
    stack: std.ArrayList(usize) = .empty,
    next_index: u32 = 0,
    components: std.ArrayList([]const usize) = .empty,

    fn fail(self: *Checker, span: ast.Span, message: []const u8) Error {
        self.diagnostic.* = .{ .span = span, .message = message };
        return error.InvalidRule;
    }

    fn add(self: *Checker, node: Node) Error!usize {
        const at = self.nodes.items.len;
        try self.nodes.append(self.arena, node);
        try self.by_name.put(self.arena, node.name, at);
        return at;
    }

    /// Returns the node a body atom or property argument refers to.
    fn use(self: *Checker, name: []const u8, arity: usize, span: ast.Span) Error!usize {
        const at = self.by_name.get(name) orelse return self.fail(span, "unknown predicate");
        if (self.nodes.items[at].arity != arity) return self.fail(span, "predicate used with a different number of arguments");
        return at;
    }

    /// Declares a derived predicate, or checks a redeclaration against it.
    fn define(self: *Checker, name: []const u8, arity: usize, span: ast.Span) Error!usize {
        if (self.by_name.get(name)) |at| {
            const node = &self.nodes.items[at];
            if (node.arity != arity) return self.fail(span, "predicate used with a different number of arguments");
            return at;
        }
        return self.add(.{ .name = name, .arity = arity, .origin = .derived, .span = span });
    }

    fn strongConnect(self: *Checker, at: usize) Error!void {
        const node = &self.nodes.items[at];
        node.index = self.next_index;
        node.low = self.next_index;
        self.next_index += 1;
        try self.stack.append(self.arena, at);
        node.on_stack = true;
        for (self.nodes.items[at].edges.items) |edge| {
            const target = &self.nodes.items[edge.to];
            if (target.index == null) {
                try self.strongConnect(edge.to);
                const current = &self.nodes.items[at];
                current.low = @min(current.low, self.nodes.items[edge.to].low);
            } else if (target.on_stack) {
                const current = &self.nodes.items[at];
                current.low = @min(current.low, target.index.?);
            }
        }
        const current = &self.nodes.items[at];
        if (current.low != current.index.?) return;
        var members: std.ArrayList(usize) = .empty;
        while (true) {
            const member = self.stack.pop().?;
            self.nodes.items[member].on_stack = false;
            self.nodes.items[member].component = @intCast(self.components.items.len);
            try members.append(self.arena, member);
            if (member == at) break;
        }
        // Tarjan emits a component only after every component it depends on,
        // so `components` is already in evaluation order.
        try self.components.append(self.arena, try members.toOwnedSlice(self.arena));
    }
};

fn checkSafety(checker: *Checker, rule: ast.Rule) Error!void {
    var bound: std.StringHashMapUnmanaged(void) = .empty;
    for (rule.body) |literal| {
        if (literal != .positive) continue;
        for (literal.positive.args) |arg| {
            if (arg.value == .variable) try bound.put(checker.arena, arg.value.variable, {});
        }
    }
    for (rule.head.args) |arg| switch (arg.value) {
        .wildcard => return checker.fail(arg.span, "'_' cannot appear in a rule head"),
        .variable => |name| if (!bound.contains(name))
            return checker.fail(arg.span, "head variable is not bound by a positive body atom"),
        else => {},
    };
    for (rule.body) |literal| switch (literal) {
        .positive => {},
        .negative => |atom| for (atom.args) |arg| {
            if (arg.value == .variable and !bound.contains(arg.value.variable))
                return checker.fail(arg.span, "variable in a negated atom is not bound by a positive body atom");
        },
        .comparison => |comparison| for ([_]ast.Term{ comparison.left, comparison.right }) |side| switch (side.value) {
            .wildcard => return checker.fail(side.span, "'_' cannot be compared"),
            .variable => |name| if (!bound.contains(name))
                return checker.fail(side.span, "compared variable is not bound by a positive body atom"),
            else => {},
        },
    };
}

/// Checks `program` against the stored predicates in `base`.
pub fn analyze(
    arena: Allocator,
    program: ast.Program,
    base: []const BasePredicate,
    diagnostic: *Diagnostic,
) Error!Analysis {
    var checker: Checker = .{ .arena = arena, .diagnostic = diagnostic };
    const none: ast.Span = .{ .start = 0, .end = 0 };
    for (base) |predicate| {
        if (checker.by_name.contains(predicate.name)) continue;
        _ = try checker.add(.{ .name = predicate.name, .arity = predicate.arity, .origin = .stored, .span = none });
    }

    // Declare every derived name before resolving bodies, so rules may appear
    // in any order.
    for (program.rules) |rule| {
        if (checker.by_name.get(rule.head.predicate)) |at| {
            if (checker.nodes.items[at].origin == .stored)
                return checker.fail(rule.head.span, "a rule cannot define a stored predicate");
        }
        _ = try checker.define(rule.head.predicate, rule.head.args.len, rule.head.span);
    }
    for (program.directives) |directive| switch (directive.property) {
        .transitive, .symmetric => {},
        // The second name is the one the property defines. It may also be
        // stored, in which case the property adds to the stored facts.
        .inverse, .sub_predicate => {
            const target = directive.predicates[1];
            if (!checker.by_name.contains(target.name)) _ = try checker.define(target.name, 2, target.span);
        },
    };

    for (program.directives) |directive| {
        const first = directive.predicates[0];
        const subject = try checker.use(first.name, 2, first.span);
        switch (directive.property) {
            .transitive => {
                checker.nodes.items[subject].transitive = true;
                // A transitive predicate depends on itself.
                try checker.nodes.items[subject].edges.append(arena, .{ .to = subject, .negative = false });
            },
            .symmetric => checker.nodes.items[subject].symmetric = true,
            .inverse, .sub_predicate => {
                const second = directive.predicates[1];
                const target = try checker.use(second.name, 2, second.span);
                if (target == subject) return checker.fail(directive.span, "a predicate cannot be related to itself this way; use symmetric");
                const node = &checker.nodes.items[target];
                const list = if (directive.property == .inverse) &node.inverse_of else &node.sub_predicates;
                try list.append(arena, first.name);
                try node.edges.append(arena, .{ .to = subject, .negative = false });
            },
        }
    }

    for (program.rules, 0..) |rule, rule_index| {
        const head = checker.by_name.get(rule.head.predicate).?;
        try checker.nodes.items[head].rules.append(arena, rule_index);
        try checkSafety(&checker, rule);
        for (rule.body) |literal| switch (literal) {
            .comparison => {},
            .positive, .negative => |atom| {
                const target = try checker.use(atom.predicate, atom.args.len, atom.span);
                try checker.nodes.items[head].edges.append(arena, .{ .to = target, .negative = literal == .negative });
            },
        };
    }

    for (0..checker.nodes.items.len) |at| {
        if (checker.nodes.items[at].index == null) try checker.strongConnect(at);
    }

    // Negation inside a component means a predicate is defined through its
    // own absence, which has no stratified meaning.
    for (program.rules) |rule| {
        const head = checker.by_name.get(rule.head.predicate).?;
        for (rule.body) |literal| {
            if (literal != .negative) continue;
            const target = checker.by_name.get(literal.negative.predicate).?;
            if (checker.nodes.items[target].component == checker.nodes.items[head].component)
                return checker.fail(literal.negative.span, "negation through recursion is not stratifiable");
        }
    }

    const strata = try arena.alloc(u32, checker.nodes.items.len);
    const negation = try arena.alloc(bool, checker.nodes.items.len);
    const recursion = try arena.alloc(Recursion, checker.nodes.items.len);
    @memset(strata, 0);
    @memset(negation, false);
    @memset(recursion, .none);
    for (checker.components.items) |members| {
        var stratum: u32 = 0;
        var uses_negation = false;
        var self_edges: usize = 0;
        for (members) |member| {
            const node = checker.nodes.items[member];
            if (node.origin == .derived) stratum = @max(stratum, 1);
            for (node.edges.items) |edge| {
                if (checker.nodes.items[edge.to].component == node.component) {
                    self_edges += 1;
                    continue;
                }
                stratum = @max(stratum, strata[edge.to] + @intFromBool(edge.negative));
                uses_negation = uses_negation or edge.negative or negation[edge.to];
            }
        }
        var kind: Recursion = if (self_edges == 0) .none else if (members.len == 1) .linear else .general;
        if (kind == .linear) {
            // Linear means one recursive atom per rule. A transitive property
            // counts as the single recursive rule, so it cannot be combined
            // with recursive rules of its own.
            const node = checker.nodes.items[members[0]];
            var recursive_rules: usize = 0;
            for (node.rules.items) |rule_index| {
                var atoms: usize = 0;
                for (program.rules[rule_index].body) |literal| {
                    if (literal == .positive and std.mem.eql(u8, literal.positive.predicate, node.name)) atoms += 1;
                }
                if (atoms > 1) kind = .general;
                if (atoms > 0) recursive_rules += 1;
            }
            if (node.transitive and recursive_rules > 0) kind = .general;
        }
        for (members) |member| {
            strata[member] = stratum;
            negation[member] = uses_negation;
            recursion[member] = kind;
        }
    }

    var predicates: std.ArrayList(Predicate) = .empty;
    for ([_]Origin{ .stored, .derived }) |origin| {
        for (checker.components.items) |members| {
            for (members) |member| {
                const node = &checker.nodes.items[member];
                if (node.origin != origin) continue;
                try predicates.append(arena, .{
                    .name = node.name,
                    .arity = node.arity,
                    .origin = node.origin,
                    .stratum = strata[member],
                    .recursion = recursion[member],
                    .uses_negation = negation[member],
                    .transitive = node.transitive,
                    .symmetric = node.symmetric,
                    .rules = try node.rules.toOwnedSlice(arena),
                    .inverse_of = try node.inverse_of.toOwnedSlice(arena),
                    .sub_predicates = try node.sub_predicates.toOwnedSlice(arena),
                });
            }
        }
    }
    return .{ .predicates = try predicates.toOwnedSlice(arena) };
}

const testing = std.testing;

const org = [_]BasePredicate{
    .{ .name = "part_of" },
    .{ .name = "leads" },
    .{ .name = "reports_to" },
    .{ .name = "departed", .arity = 1 },
    .{ .name = "born" },
    .{ .name = "died" },
};

fn analyzeForTest(arena: Allocator, source: []const u8, diagnostic: *Diagnostic) Error!Analysis {
    const program = try parser.parse(arena, source, .{}, diagnostic);
    return analyze(arena, program, &org, diagnostic);
}

test "classifies strata, negation and recursion" {
    var arena_state: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena_state.deinit();
    var diagnostic: Diagnostic = .{};
    const result = try analyzeForTest(arena_state.allocator(),
        \\:- transitive(reports_to).
        \\:- inverse(part_of, has_part).
        \\owner(Svc, P) :- part_of(Svc, Team), leads(P, Team), not departed(P).
        \\unowned(Svc) :- part_of(Svc, _), not owned(Svc).
        \\owned(Svc) :- owner(Svc, _).
        \\chain(X, Y) :- reports_to(X, Y).
        \\chain(X, Z) :- reports_to(X, Y), chain(Y, Z).
        \\even(X, Y) :- leads(X, Y).
        \\even(X, Z) :- odd(X, Y), leads(Y, Z).
        \\odd(X, Z) :- even(X, Y), leads(Y, Z).
        \\pairs(X, Z) :- pairs(X, Y), pairs(Y, Z).
        \\pairs(X, Y) :- leads(X, Y).
    , &diagnostic);

    const reports_to = result.find("reports_to").?;
    try testing.expectEqual(Origin.stored, reports_to.origin);
    try testing.expect(reports_to.transitive);
    try testing.expectEqual(Recursion.linear, reports_to.recursion);
    try testing.expectEqual(@as(u32, 0), reports_to.stratum);

    const has_part = result.find("has_part").?;
    try testing.expectEqual(Origin.derived, has_part.origin);
    try testing.expectEqualStrings("part_of", has_part.inverse_of[0]);

    const owner = result.find("owner").?;
    try testing.expectEqual(@as(u32, 1), owner.stratum);
    try testing.expect(owner.uses_negation);
    try testing.expectEqual(Recursion.none, owner.recursion);

    try testing.expectEqual(@as(u32, 1), result.find("owned").?.stratum);
    try testing.expect(result.find("owned").?.uses_negation);
    try testing.expectEqual(@as(u32, 2), result.find("unowned").?.stratum);

    try testing.expectEqual(Recursion.linear, result.find("chain").?.recursion);
    try testing.expect(!result.find("chain").?.uses_negation);
    try testing.expectEqual(Recursion.general, result.find("even").?.recursion);
    try testing.expectEqual(Recursion.general, result.find("odd").?.recursion);
    try testing.expectEqual(Recursion.general, result.find("pairs").?.recursion);
    try testing.expect(!result.lowerable());

    // Evaluation order: a predicate follows everything it reads.
    var owned_at: usize = 0;
    var unowned_at: usize = 0;
    for (result.predicates, 0..) |predicate, at| {
        if (std.mem.eql(u8, predicate.name, "owned")) owned_at = at;
        if (std.mem.eql(u8, predicate.name, "unowned")) unowned_at = at;
    }
    try testing.expect(owned_at < unowned_at);
}

test "rejects programs that cannot be admitted" {
    var arena_state: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena_state.deinit();
    const cases = [_]struct { source: []const u8, excerpt: []const u8, message: []const u8 }{
        .{ .source = "owner(S, P) :- part_of(S, T), heads(P, T).", .excerpt = "heads(P, T)", .message = "unknown predicate" },
        .{ .source = "owner(S, P) :- part_of(S, T, P).", .excerpt = "part_of(S, T, P)", .message = "predicate used with a different number of arguments" },
        .{ .source = "owner(S, P) :- part_of(S, T).", .excerpt = "P", .message = "head variable is not bound by a positive body atom" },
        .{ .source = "owner(S, _) :- part_of(S, T).", .excerpt = "_", .message = "'_' cannot appear in a rule head" },
        .{ .source = "free(S) :- part_of(S, T), not leads(P, T).", .excerpt = "P", .message = "variable in a negated atom is not bound by a positive body atom" },
        .{ .source = "late(S) :- part_of(S, T), D > 3.", .excerpt = "D", .message = "compared variable is not bound by a positive body atom" },
        .{ .source = "leads(P, T) :- part_of(P, T).", .excerpt = "leads(P, T)", .message = "a rule cannot define a stored predicate" },
        .{ .source = "a(X) :- part_of(X, _), not b(X).\nb(X) :- part_of(X, _), not a(X).", .excerpt = "not b(X)", .message = "negation through recursion is not stratifiable" },
        .{ .source = ":- transitive(departed).", .excerpt = "departed", .message = "predicate used with a different number of arguments" },
        .{ .source = ":- symmetric(knows).", .excerpt = "knows", .message = "unknown predicate" },
        .{ .source = "a(X) :- part_of(X, _).\na(X, Y) :- part_of(X, Y).", .excerpt = "a(X, Y)", .message = "predicate used with a different number of arguments" },
    };
    for (cases) |case| {
        var diagnostic: Diagnostic = .{};
        try testing.expectError(error.InvalidRule, analyzeForTest(arena_state.allocator(), case.source, &diagnostic));
        try testing.expectEqualStrings(case.message, diagnostic.message);
        try testing.expectEqualStrings(case.excerpt, case.source[diagnostic.span.start..diagnostic.span.end]);
    }
}
