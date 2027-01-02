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

//! Rules over the claims of one space (see `zig/REASONING.md`, "Memory").
//!
//! A claim is the fact `predicate(subject, value)`. The space's predicate
//! definitions contribute properties, its rule pack contributes rules, and a
//! recall pattern is one more rule whose head lists the pattern's variables.
//! This file holds no policy: the service decides which claims the caller may
//! see and passes only those.

const std = @import("std");
const t = @import("types.zig");
const rules = @import("antfly_resolver").rules;

const Allocator = std.mem.Allocator;
const ast = rules.ast;
const eql = std.mem.eql;

pub const Error = error{ InvalidMemoryRules, InvalidMemoryRequest } || Allocator.Error;

/// The head of the rule a recall pattern becomes. Rule packs cannot use it.
pub const pattern_predicate = "__pattern";
pub const max_pattern_atoms = 8;
pub const max_rule_bytes = 64 * 1024;

pub const Claim = struct {
    /// Canonical subject and, for a predicate with a typed object, canonical
    /// value, as the service resolved them.
    subject: []const u8,
    predicate: []const u8,
    value: []const u8,
};

pub const Premise = union(enum) {
    /// Index into the claims given to `evaluate`.
    claim: usize,
    /// Index into `Evaluated.derived`.
    derived: usize,
};

pub const Firing = struct {
    /// Index of the rule in the pack, or null for a predicate property.
    rule: ?usize,
    property: ?ast.Property,
    premises: []const Premise,
};

pub const Derived = struct {
    predicate: []const u8,
    subject: []const u8,
    /// "true" for a one-argument predicate.
    value: []const u8,
    firings: []const Firing,
};

pub const Row = struct {
    values: []const []const u8,
    /// Indexes of the claims that support the row, through any derivation.
    claims: []const usize,
    /// True when a rule or property, not only stored claims, produced it.
    inferred: bool,
};

pub const Evaluated = struct {
    derived: []const Derived,
    /// Text of each rule of the pack, by the index a firing names.
    rule_texts: []const []const u8 = &.{},
    variables: []const []const u8 = &.{},
    rows: []const Row = &.{},
    /// False when the fact budget stopped evaluation early.
    complete: bool,
};

const zero: ast.Span = .{ .start = 0, .end = 0 };

fn reference(name: []const u8) ast.PredicateRef {
    return .{ .span = zero, .name = name };
}

fn program(a: Allocator, predicates: []const t.Predicate, text: ?[]const u8, message: ?*[]const u8) Error!ast.Program {
    var parsed: ast.Program = .{ .source = "", .directives = &.{}, .rules = &.{} };
    if (text) |source| {
        if (source.len == 0 or source.len > max_rule_bytes) return error.InvalidMemoryRules;
        var diagnostic: rules.Diagnostic = .{};
        parsed = rules.parse(a, source, .{}, &diagnostic) catch |err| switch (err) {
            error.OutOfMemory => return error.OutOfMemory,
            error.InvalidRule => {
                if (message) |out| out.* = diagnostic.message;
                return error.InvalidMemoryRules;
            },
        };
        for (parsed.rules) |rule| if (eql(u8, rule.head.predicate, pattern_predicate)) return error.InvalidMemoryRules;
    }
    var directives: std.ArrayList(ast.Directive) = .empty;
    try directives.appendSlice(a, parsed.directives);
    for (predicates) |predicate| {
        for (predicate.properties) |property| try directives.append(a, .{
            .span = zero,
            .property = switch (property) {
                .transitive => .transitive,
                .symmetric => .symmetric,
            },
            .predicates = try a.dupe(ast.PredicateRef, &.{reference(predicate.name)}),
        });
        if (predicate.inverse) |other| try directives.append(a, .{ .span = zero, .property = .inverse, .predicates = try a.dupe(ast.PredicateRef, &.{ reference(predicate.name), reference(other) }) });
        if (predicate.sub_predicate_of) |other| try directives.append(a, .{ .span = zero, .property = .sub_predicate, .predicates = try a.dupe(ast.PredicateRef, &.{ reference(predicate.name), reference(other) }) });
    }
    parsed.directives = directives.items;
    return parsed;
}

/// Stored predicates are whatever the program reads and no rule defines, so
/// a pack may name a predicate before any claim uses it.
fn analyze(a: Allocator, parsed: ast.Program, predicates: []const t.Predicate, claims: []const Claim, message: ?*[]const u8) Error!rules.Analysis {
    var heads: std.StringHashMapUnmanaged(void) = .empty;
    for (parsed.rules) |rule| try heads.put(a, rule.head.predicate, {});
    var base: std.ArrayList(rules.BasePredicate) = .empty;
    var seen: std.StringHashMapUnmanaged(void) = .empty;
    const Add = struct {
        fn one(allocator: Allocator, defined: *const std.StringHashMapUnmanaged(void), known: *std.StringHashMapUnmanaged(void), out: *std.ArrayList(rules.BasePredicate), name: []const u8, arity: usize) Allocator.Error!void {
            if (defined.contains(name) or known.contains(name)) return;
            try known.put(allocator, name, {});
            try out.append(allocator, .{ .name = name, .arity = arity });
        }
    };
    for (parsed.rules) |rule| for (rule.body) |literal| switch (literal) {
        .comparison => {},
        .positive, .negative => |atom| try Add.one(a, &heads, &seen, &base, atom.predicate, atom.args.len),
    };
    for (predicates) |predicate| try Add.one(a, &heads, &seen, &base, predicate.name, 2);
    for (claims) |claim| try Add.one(a, &heads, &seen, &base, claim.predicate, 2);
    for (parsed.directives) |directive| try Add.one(a, &heads, &seen, &base, directive.predicates[0].name, 2);
    var diagnostic: rules.Diagnostic = .{};
    return rules.analyze(a, parsed, base.items, &diagnostic) catch |err| switch (err) {
        error.OutOfMemory => return error.OutOfMemory,
        error.InvalidRule => {
            if (message) |out| out.* = diagnostic.message;
            return error.InvalidMemoryRules;
        },
    };
}

/// Checks a space's predicate properties and rule pack. `message`, when
/// given, receives what is wrong with rejected rules.
pub fn check(a: Allocator, predicates: []const t.Predicate, text: ?[]const u8, message: ?*[]const u8) Error!void {
    for (predicates) |predicate| {
        if (predicate.inverse) |other| if (other.len == 0 or eql(u8, other, predicate.name)) return error.InvalidMemoryRules;
        if (predicate.sub_predicate_of) |other| if (other.len == 0 or eql(u8, other, predicate.name)) return error.InvalidMemoryRules;
        if (predicate.properties.len > 2) return error.InvalidMemoryRules;
    }
    _ = try analyze(a, try program(a, predicates, text, message), predicates, &.{}, message);
}

/// The predicates rules see: the space's own, plus what its ontology pack
/// says about the relations it defines.
pub fn effective(a: Allocator, config: t.Config) Allocator.Error![]const t.Predicate {
    if (config.ontology_pack != .software_team_v1) return config.predicates;
    const Default = struct { name: []const u8, property: t.PredicateProperty };
    const defaults = [_]Default{
        .{ .name = "is_a", .property = .transitive },
        .{ .name = "part_of", .property = .transitive },
        .{ .name = "alternative_to", .property = .symmetric },
    };
    var out: std.ArrayList(t.Predicate) = .empty;
    try out.appendSlice(a, config.predicates);
    for (defaults) |default| {
        const slot = for (out.items) |*existing| {
            if (eql(u8, existing.name, default.name)) break existing;
        } else blk: {
            try out.append(a, .{ .name = default.name });
            break :blk &out.items[out.items.len - 1];
        };
        const present = for (slot.properties) |property| {
            if (property == default.property) break true;
        } else false;
        if (!present) slot.properties = try std.mem.concat(a, t.PredicateProperty, &.{ slot.properties, &.{default.property} });
    }
    return out.items;
}

/// True when the space declares anything a rule evaluation would add.
pub fn configured(predicates: []const t.Predicate, text: ?[]const u8) bool {
    if (text != null) return true;
    for (predicates) |predicate| if (predicate.properties.len != 0 or predicate.inverse != null or predicate.sub_predicate_of != null) return true;
    return false;
}

fn patternRule(a: Allocator, pattern: []const []const []const u8, pack: []const ast.Rule, variables: *std.ArrayList([]const u8)) Error!ast.Rule {
    if (pattern.len == 0 or pattern.len > max_pattern_atoms) return error.InvalidMemoryRequest;
    const body = try a.alloc(ast.Literal, pattern.len);
    for (pattern, body) |triple, *literal| {
        if (triple.len != 3 or triple[1].len == 0 or triple[1][0] == '?') return error.InvalidMemoryRequest;
        const args = try a.alloc(ast.Term, 2);
        for ([_][]const u8{ triple[0], triple[2] }, args) |text, *term| {
            if (text.len == 0 or text.len > t.max_text_bytes) return error.InvalidMemoryRequest;
            if (text[0] != '?') {
                term.* = .{ .span = zero, .value = .{ .string = text } };
                continue;
            }
            const name = text[1..];
            if (name.len == 0 or name.len > 64) return error.InvalidMemoryRequest;
            for (variables.items) |known| {
                if (eql(u8, known, name)) break;
            } else try variables.append(a, name);
            term.* = .{ .span = zero, .value = .{ .variable = name } };
        }
        // A one-place predicate reads as the claim `predicate(subject) = true`.
        const unary = for (pack) |rule| {
            if (eql(u8, rule.head.predicate, triple[1])) break rule.head.args.len == 1;
        } else false;
        literal.* = .{ .positive = .{ .span = zero, .predicate = triple[1], .args = if (unary and eql(u8, triple[2], "true")) args[0..1] else args } };
    }
    if (variables.items.len == 0) return error.InvalidMemoryRequest;
    const head = try a.alloc(ast.Term, variables.items.len);
    for (variables.items, head) |name, *term| term.* = .{ .span = zero, .value = .{ .variable = name } };
    return .{ .span = zero, .head = .{ .span = zero, .predicate = pattern_predicate, .args = head }, .body = body };
}

const Located = struct { relation: usize, tuple: u32 };

/// Evaluates the space's rules, and `pattern` when given, over `claims`.
pub fn evaluate(a: Allocator, predicates: []const t.Predicate, text: ?[]const u8, claims: []const Claim, pattern: ?[]const []const []const u8, max_facts: usize) Error!Evaluated {
    var parsed = try program(a, predicates, text, null);
    var variables: std.ArrayList([]const u8) = .empty;
    const rule_texts = try a.alloc([]const u8, parsed.rules.len);
    for (parsed.rules, rule_texts) |rule, *out| out.* = parsed.source[rule.span.start..rule.span.end];
    if (pattern) |given| {
        var all: std.ArrayList(ast.Rule) = .empty;
        try all.appendSlice(a, parsed.rules);
        try all.append(a, try patternRule(a, given, parsed.rules, &variables));
        parsed.rules = all.items;
    }
    const analysis = try analyze(a, parsed, predicates, claims, null);

    // One stored tuple per distinct (subject, value); the first claim that
    // states it stands for the rest.
    const Group = struct { tuples: std.ArrayList([]const []const u8) = .empty, first: std.ArrayList(usize) = .empty, known: std.StringHashMapUnmanaged(void) = .empty };
    var groups: std.StringArrayHashMapUnmanaged(Group) = .empty;
    for (claims, 0..) |claim, index| {
        const entry = try groups.getOrPut(a, claim.predicate);
        if (!entry.found_existing) entry.value_ptr.* = .{};
        const identity = try std.fmt.allocPrint(a, "{d}:{s}{s}", .{ claim.subject.len, claim.subject, claim.value });
        if (entry.value_ptr.known.contains(identity)) continue;
        try entry.value_ptr.known.put(a, identity, {});
        try entry.value_ptr.tuples.append(a, try a.dupe([]const u8, &.{ claim.subject, claim.value }));
        try entry.value_ptr.first.append(a, index);
    }
    const inputs = try a.alloc(rules.eval.Input, groups.count());
    for (groups.keys(), groups.values(), inputs) |name, group, *input| input.* = .{ .predicate = name, .tuples = group.tuples.items };
    const result = try rules.evaluate(a, parsed, analysis, inputs, .{ .max_facts = max_facts });

    // Number the derived facts first, so a premise can name one that comes
    // later in the listing.
    var numbers: std.AutoHashMapUnmanaged(Located, usize) = .empty;
    var relation_index: std.StringHashMapUnmanaged(usize) = .empty;
    var count: usize = 0;
    for (result.relations, 0..) |relation, at| {
        try relation_index.put(a, relation.name, at);
        if (eql(u8, relation.name, pattern_predicate)) continue;
        for (relation.tuples, 0..) |tuple, index| {
            if (tuple.stored != null or tuple.values.len == 0 or tuple.values.len > 2) continue;
            try numbers.put(a, .{ .relation = at, .tuple = @intCast(index) }, count);
            count += 1;
        }
    }
    const Resolver = struct {
        a: Allocator,
        result: rules.eval.Result,
        relation_index: *const std.StringHashMapUnmanaged(usize),
        numbers: *const std.AutoHashMapUnmanaged(Located, usize),
        groups: *const std.StringArrayHashMapUnmanaged(Group),

        fn premise(self: @This(), ref: rules.eval.FactRef) ?Premise {
            const at = self.relation_index.get(ref.predicate) orelse return null;
            const tuple = self.result.relations[at].tuples[ref.index];
            if (tuple.stored) |stored| {
                const group = self.groups.get(ref.predicate) orelse return null;
                return .{ .claim = group.first.items[stored] };
            }
            return .{ .derived = self.numbers.get(.{ .relation = at, .tuple = ref.index }) orelse return null };
        }

        /// Claims under `ref`, following the first firing of each derived
        /// premise. `seen` stops a derivation that leads back to itself.
        fn support(self: @This(), ref: rules.eval.FactRef, out: *std.ArrayList(usize), seen: *std.AutoHashMapUnmanaged(Located, void), inferred: *bool) Allocator.Error!void {
            const at = self.relation_index.get(ref.predicate) orelse return;
            const tuple = self.result.relations[at].tuples[ref.index];
            if (tuple.stored) |stored| {
                const group = self.groups.get(ref.predicate) orelse return;
                const claim = group.first.items[stored];
                for (out.items) |present| if (present == claim) return;
                return out.append(self.a, claim);
            }
            inferred.* = true;
            const location: Located = .{ .relation = at, .tuple = ref.index };
            if (seen.contains(location) or tuple.derivations.len == 0) return;
            try seen.put(self.a, location, {});
            for (tuple.derivations[0].premises) |next| try self.support(next, out, seen, inferred);
        }
    };
    const resolver: Resolver = .{ .a = a, .result = result, .relation_index = &relation_index, .numbers = &numbers, .groups = &groups };

    const derived = try a.alloc(Derived, count);
    for (result.relations, 0..) |relation, at| {
        if (eql(u8, relation.name, pattern_predicate)) continue;
        for (relation.tuples, 0..) |tuple, index| {
            const number = numbers.get(.{ .relation = at, .tuple = @intCast(index) }) orelse continue;
            var firings: std.ArrayList(Firing) = .empty;
            for (tuple.derivations) |derivation| {
                var premises: std.ArrayList(Premise) = .empty;
                var whole = true;
                for (derivation.premises) |ref| {
                    if (resolver.premise(ref)) |found| try premises.append(a, found) else whole = false;
                }
                // A premise with more than two arguments has no claim form;
                // a firing that needs one cannot be recorded as support.
                if (whole) try firings.append(a, .{ .rule = derivation.rule, .property = derivation.property, .premises = premises.items });
            }
            derived[number] = .{
                .predicate = relation.name,
                .subject = tuple.values[0],
                .value = if (tuple.values.len == 2) tuple.values[1] else "true",
                .firings = firings.items,
            };
        }
    }

    var rows: std.ArrayList(Row) = .empty;
    if (pattern != null) if (result.find(pattern_predicate)) |answers| {
        for (answers.tuples) |tuple| {
            var support: std.ArrayList(usize) = .empty;
            var seen: std.AutoHashMapUnmanaged(Located, void) = .empty;
            var inferred = false;
            if (tuple.derivations.len != 0) for (tuple.derivations[0].premises) |ref| try resolver.support(ref, &support, &seen, &inferred);
            try rows.append(a, .{ .values = tuple.values, .claims = support.items, .inferred = inferred });
        }
    };
    return .{ .derived = derived, .rule_texts = rule_texts, .variables = variables.items, .rows = rows.items, .complete = result.complete };
}

const testing = std.testing;

test "a pattern joins claims and reads through predicate properties" {
    var region: std.heap.ArenaAllocator = .init(testing.allocator);
    defer region.deinit();
    const a = region.allocator();
    const predicates = [_]t.Predicate{
        .{ .name = "part_of", .inverse = "has_part" },
        .{ .name = "reports_to", .properties = &.{.transitive} },
        .{ .name = "leads", .sub_predicate_of = "member_of" },
    };
    const claims = [_]Claim{
        .{ .subject = "billing", .predicate = "part_of", .value = "payments" },
        .{ .subject = "dana", .predicate = "leads", .value = "payments" },
        .{ .subject = "dana", .predicate = "reports_to", .value = "fay" },
        .{ .subject = "fay", .predicate = "reports_to", .value = "gus" },
        .{ .subject = "dana", .predicate = "leads", .value = "payments" },
    };
    const joined = try evaluate(a, &predicates, null, &claims, &.{ &.{ "?svc", "part_of", "?team" }, &.{ "?p", "leads", "?team" } }, 1000);
    try testing.expect(joined.complete);
    try testing.expectEqual(@as(usize, 3), joined.variables.len);
    try testing.expectEqual(@as(usize, 1), joined.rows.len);
    try testing.expectEqualStrings("billing", joined.rows[0].values[0]);
    try testing.expectEqualStrings("dana", joined.rows[0].values[2]);
    try testing.expectEqualSlices(usize, &.{ 0, 1 }, joined.rows[0].claims);
    try testing.expect(!joined.rows[0].inferred);

    const above = try evaluate(a, &predicates, null, &claims, &.{&.{ "dana", "reports_to", "?boss" }}, 1000);
    try testing.expectEqual(@as(usize, 2), above.rows.len);
    var through_chain = false;
    for (above.rows) |row| if (eql(u8, row.values[0], "gus")) {
        through_chain = true;
        try testing.expect(row.inferred);
        try testing.expectEqualSlices(usize, &.{ 2, 3 }, row.claims);
    };
    try testing.expect(through_chain);
    const parts = try evaluate(a, &predicates, null, &claims, &.{&.{ "payments", "has_part", "?svc" }}, 1000);
    try testing.expectEqual(@as(usize, 1), parts.rows.len);
    const members = try evaluate(a, &predicates, null, &claims, &.{&.{ "?who", "member_of", "payments" }}, 1000);
    try testing.expectEqual(@as(usize, 1), members.rows.len);

    try testing.expectError(error.InvalidMemoryRequest, evaluate(a, &predicates, null, &claims, &.{&.{ "dana", "leads", "payments" }}, 1000));
    try testing.expectError(error.InvalidMemoryRequest, evaluate(a, &predicates, null, &claims, &.{&.{ "?x", "?p", "payments" }}, 1000));
}

test "a rule pack derives claims with the claims each firing used" {
    var region: std.heap.ArenaAllocator = .init(testing.allocator);
    defer region.deinit();
    const a = region.allocator();
    const pack =
        \\owner(Svc, P) :- part_of(Svc, Team), leads(P, Team).
        \\escalation(Svc, Boss) :- owner(Svc, P), reports_to(P, Boss).
    ;
    const claims = [_]Claim{
        .{ .subject = "billing", .predicate = "part_of", .value = "payments" },
        .{ .subject = "dana", .predicate = "leads", .value = "payments" },
        .{ .subject = "dana", .predicate = "reports_to", .value = "fay" },
    };
    try check(a, &.{}, pack, null);
    const evaluated = try evaluate(a, &.{}, pack, &claims, null, 1000);
    try testing.expectEqual(@as(usize, 2), evaluated.derived.len);
    const owner = evaluated.derived[0];
    try testing.expectEqualStrings("owner", owner.predicate);
    try testing.expectEqualStrings("dana", owner.value);
    try testing.expectEqual(@as(?usize, 0), owner.firings[0].rule);
    try testing.expectEqual(Premise{ .claim = 0 }, owner.firings[0].premises[0]);
    const escalation = evaluated.derived[1];
    try testing.expectEqualStrings("fay", escalation.value);
    try testing.expectEqual(Premise{ .derived = 0 }, escalation.firings[0].premises[0]);
    try testing.expectEqual(Premise{ .claim = 2 }, escalation.firings[0].premises[1]);

    var message: []const u8 = "";
    try testing.expectError(error.InvalidMemoryRules, check(a, &.{}, "owner(S, P) :- leads(P, _), not owner(S, P).", &message));
    try testing.expect(message.len != 0);
    try testing.expectError(error.InvalidMemoryRules, check(a, &.{}, "__pattern(X) :- leads(X, _).", null));
    try testing.expectEqualStrings("owner(Svc, P) :- part_of(Svc, Team), leads(P, Team).", evaluated.rule_texts[0]);
    const pack_defaults = try effective(a, .{ .ontology_pack = .software_team_v1, .predicates = &.{.{ .name = "part_of", .inverse = "has_part" }} });
    try testing.expectEqual(@as(usize, 3), pack_defaults.len);
    try testing.expectEqualSlices(t.PredicateProperty, &.{.transitive}, pack_defaults[0].properties);
    try testing.expectEqualStrings("has_part", pack_defaults[0].inverse.?);
    try testing.expectError(error.InvalidMemoryRules, check(a, &.{.{ .name = "peer", .inverse = "peer" }}, null, null));
}
