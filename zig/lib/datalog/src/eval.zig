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

//! Bottom-up evaluation of an analyzed program over facts held in memory.
//!
//! Strata are evaluated in order, each to a fixpoint. After the first round
//! of a stratum a rule is only re-run with one of its recursive atoms
//! restricted to the facts the previous round added, so a round costs what
//! its new facts cost. Every derived fact keeps the premises of each firing
//! that produced it, up to a bound, which is what a proof is built from.
//!
//! Values are text. A comparison is numeric when both sides read as numbers
//! and otherwise compares bytes. Recursion of any shape is accepted; the fact
//! budget is what stops a program that grows without end.

const std = @import("std");
const ast = @import("ast.zig");
const analysis_mod = @import("analysis.zig");

const Allocator = std.mem.Allocator;

/// Stored facts of one predicate. A tuple's position in `tuples` is how a
/// derivation names it.
pub const Input = struct {
    predicate: []const u8,
    tuples: []const []const []const u8,
};

pub const Options = struct {
    /// Facts, stored and derived together, after which evaluation stops and
    /// the result is marked incomplete.
    max_facts: usize = 100_000,
    /// Firings kept per derived fact. Later ones are counted, not kept.
    max_derivations: usize = 4,
};

pub const FactRef = struct {
    predicate: []const u8,
    /// Index into the predicate's `Relation.tuples`.
    index: u32,
};

pub const Derivation = struct {
    /// Index into `Program.rules`, or null when a property produced the fact.
    rule: ?usize,
    property: ?ast.Property = null,
    premises: []const FactRef,
};

pub const Tuple = struct {
    values: []const []const u8,
    /// Position in the predicate's `Input.tuples` when the fact is stored.
    stored: ?u32 = null,
    derivations: []const Derivation = &.{},
};

pub const Relation = struct {
    name: []const u8,
    tuples: []const Tuple,
};

pub const Result = struct {
    relations: []const Relation,
    /// False when the fact budget stopped evaluation early.
    complete: bool,

    pub fn find(self: Result, name: []const u8) ?Relation {
        for (self.relations) |relation| if (std.mem.eql(u8, relation.name, name)) return relation;
        return null;
    }
};

const Row = struct {
    values: []const []const u8,
    stored: ?u32 = null,
    derivations: std.ArrayList(Derivation) = .empty,
};

const Table = struct {
    name: []const u8,
    arity: usize,
    stratum: u32,
    rows: std.ArrayList(Row) = .empty,
    by_key: std.StringHashMapUnmanaged(u32) = .empty,
    /// One map per argument position, from a value to the rows holding it.
    by_arg: []std.StringHashMapUnmanaged(std.ArrayList(u32)),
    /// Rows `[delta_start, delta_end)` were added by the previous round.
    delta_start: u32 = 0,
    delta_end: u32 = 0,
};

const Work = struct {
    rule: ast.Rule,
    index: ?usize,
    property: ?ast.Property,
    head: usize,
};

const Binding = struct { name: []const u8, value: []const u8 };

const Evaluator = struct {
    a: Allocator,
    options: Options,
    tables: std.ArrayList(Table) = .empty,
    names: std.StringHashMapUnmanaged(usize) = .empty,
    total: usize = 0,
    complete: bool = true,
    changed: bool = false,

    fn table(self: *Evaluator, name: []const u8, arity: usize, stratum: u32) Allocator.Error!usize {
        if (self.names.get(name)) |at| return at;
        const by_arg = try self.a.alloc(std.StringHashMapUnmanaged(std.ArrayList(u32)), arity);
        for (by_arg) |*map| map.* = .empty;
        try self.tables.append(self.a, .{ .name = name, .arity = arity, .stratum = stratum, .by_arg = by_arg });
        try self.names.put(self.a, name, self.tables.items.len - 1);
        return self.tables.items.len - 1;
    }

    fn key(self: *Evaluator, values: []const []const u8) Allocator.Error![]const u8 {
        var out: std.ArrayList(u8) = .empty;
        for (values) |value| {
            var length: [4]u8 = undefined;
            std.mem.writeInt(u32, &length, @intCast(value.len), .little);
            try out.appendSlice(self.a, &length);
            try out.appendSlice(self.a, value);
        }
        return out.items;
    }

    /// Adds a fact or, when it is already known, one more way to derive it.
    fn add(self: *Evaluator, at: usize, values: []const []const u8, stored: ?u32, derivation: ?Derivation) Allocator.Error!void {
        const target = &self.tables.items[at];
        if (values.len != target.arity) return;
        const encoded = try self.key(values);
        if (target.by_key.get(encoded)) |existing| {
            const row = &target.rows.items[existing];
            if (stored != null and row.stored == null) row.stored = stored;
            const given = derivation orelse return;
            if (row.stored != null or row.derivations.items.len >= self.options.max_derivations) return;
            for (row.derivations.items) |known| if (sameDerivation(known, given)) return;
            try row.derivations.append(self.a, given);
            return;
        }
        if (self.total >= self.options.max_facts) {
            self.complete = false;
            return;
        }
        const owned = try self.a.alloc([]const u8, values.len);
        for (values, owned) |value, *out| out.* = try self.a.dupe(u8, value);
        const index: u32 = @intCast(target.rows.items.len);
        var row: Row = .{ .values = owned, .stored = stored };
        if (derivation) |given| try row.derivations.append(self.a, given);
        try target.rows.append(self.a, row);
        try target.by_key.put(self.a, encoded, index);
        for (owned, target.by_arg) |value, *map| {
            const entry = try map.getOrPut(self.a, value);
            if (!entry.found_existing) entry.value_ptr.* = .empty;
            try entry.value_ptr.append(self.a, index);
        }
        self.total += 1;
        self.changed = true;
    }

    fn lookup(bindings: []const Binding, name: []const u8) ?[]const u8 {
        for (bindings) |binding| if (std.mem.eql(u8, binding.name, name)) return binding.value;
        return null;
    }

    fn constant(self: *Evaluator, value: ast.Value) Allocator.Error!?[]const u8 {
        return switch (value) {
            .variable, .wildcard => null,
            .string => |text| text,
            .integer => |number| try std.fmt.allocPrint(self.a, "{d}", .{number}),
            .float => |number| try std.fmt.allocPrint(self.a, "{d}", .{number}),
            .boolean => |flag| if (flag) "true" else "false",
        };
    }

    fn resolve(self: *Evaluator, term: ast.Term, bindings: []const Binding) Allocator.Error!?[]const u8 {
        return switch (term.value) {
            .variable => |name| lookup(bindings, name),
            else => try self.constant(term.value),
        };
    }

    /// Rows of `target` below `limit` that can match `atom` under `bindings`,
    /// narrowed by the first argument whose value is already known.
    fn candidates(self: *Evaluator, target: *const Table, atom: ast.Atom, bindings: []const Binding) Allocator.Error!?[]const u32 {
        for (atom.args, 0..) |arg, position| {
            if (position >= target.arity) break;
            const value = (try self.resolve(arg, bindings)) orelse continue;
            const found = target.by_arg[position].get(value) orelse return &.{};
            return found.items;
        }
        return null;
    }

    fn unify(self: *Evaluator, atom: ast.Atom, values: []const []const u8, bindings: *std.ArrayList(Binding)) Allocator.Error!bool {
        if (atom.args.len != values.len) return false;
        for (atom.args, values) |arg, value| switch (arg.value) {
            .wildcard => {},
            .variable => |name| {
                if (lookup(bindings.items, name)) |bound| {
                    if (!std.mem.eql(u8, bound, value)) return false;
                } else try bindings.append(self.a, .{ .name = name, .value = value });
            },
            else => if (!std.mem.eql(u8, (try self.constant(arg.value)).?, value)) return false,
        };
        return true;
    }

    fn holds(self: *Evaluator, atom: ast.Atom, bindings: []const Binding) Allocator.Error!bool {
        const at = self.names.get(atom.predicate) orelse return false;
        const target = &self.tables.items[at];
        var scratch: std.ArrayList(Binding) = .empty;
        if (try self.candidates(target, atom, bindings)) |rows| {
            for (rows) |index| {
                scratch.clearRetainingCapacity();
                try scratch.appendSlice(self.a, bindings);
                if (try self.unify(atom, target.rows.items[index].values, &scratch)) return true;
            }
            return false;
        }
        for (target.rows.items) |row| {
            scratch.clearRetainingCapacity();
            try scratch.appendSlice(self.a, bindings);
            if (try self.unify(atom, row.values, &scratch)) return true;
        }
        return false;
    }

    fn compare(self: *Evaluator, comparison: ast.Comparison, bindings: []const Binding) Allocator.Error!bool {
        const left = (try self.resolve(comparison.left, bindings)) orelse return false;
        const right = (try self.resolve(comparison.right, bindings)) orelse return false;
        const order: std.math.Order = blk: {
            const a = std.fmt.parseFloat(f64, left) catch break :blk std.mem.order(u8, left, right);
            const b = std.fmt.parseFloat(f64, right) catch break :blk std.mem.order(u8, left, right);
            break :blk std.math.order(a, b);
        };
        return switch (comparison.op) {
            .eq => order == .eq,
            .ne => order != .eq,
            .lt => order == .lt,
            .le => order != .gt,
            .gt => order == .gt,
            .ge => order != .lt,
        };
    }

    /// Joins the positive atoms of `work` from `position` on. `delta` names
    /// the atom that must match a fact the previous round added.
    fn join(self: *Evaluator, work: Work, position: usize, delta: ?usize, bindings: *std.ArrayList(Binding), premises: *std.ArrayList(FactRef)) Allocator.Error!void {
        if (!self.complete) return;
        var next = position;
        while (next < work.rule.body.len and work.rule.body[next] != .positive) next += 1;
        if (next == work.rule.body.len) return self.fire(work, bindings.items, premises.items);
        const atom = work.rule.body[next].positive;
        const at = self.names.get(atom.predicate) orelse return;
        const narrowed = try self.candidates(&self.tables.items[at], atom, bindings.items);
        const known = bindings.items.len;
        const first: u32 = if (delta == next) self.tables.items[at].delta_start else 0;
        // Facts a round adds are read by the next one, so every round sees
        // the same facts whatever order its rules run in.
        const last: u32 = self.tables.items[at].delta_end;
        var cursor: usize = if (narrowed == null) first else 0;
        while (true) : (cursor += 1) {
            const index: u32 = if (narrowed) |rows| blk: {
                if (cursor >= rows.len) break;
                break :blk rows[cursor];
            } else blk: {
                if (cursor >= last) break;
                break :blk @intCast(cursor);
            };
            if (index < first or index >= last) continue;
            bindings.shrinkRetainingCapacity(known);
            if (!try self.unify(atom, self.tables.items[at].rows.items[index].values, bindings)) continue;
            try premises.append(self.a, .{ .predicate = self.tables.items[at].name, .index = index });
            try self.join(work, next + 1, delta, bindings, premises);
            _ = premises.pop();
        }
        bindings.shrinkRetainingCapacity(known);
    }

    fn fire(self: *Evaluator, work: Work, bindings: []const Binding, premises: []const FactRef) Allocator.Error!void {
        for (work.rule.body) |literal| switch (literal) {
            .positive => {},
            .negative => |atom| if (try self.holds(atom, bindings)) return,
            .comparison => |comparison| if (!try self.compare(comparison, bindings)) return,
        };
        const values = try self.a.alloc([]const u8, work.rule.head.args.len);
        for (work.rule.head.args, values) |arg, *out| out.* = (try self.resolve(arg, bindings)) orelse return;
        try self.add(work.head, values, null, .{ .rule = work.index, .property = work.property, .premises = try self.a.dupe(FactRef, premises) });
    }
};

fn sameDerivation(left: Derivation, right: Derivation) bool {
    if (left.rule != right.rule or left.property != right.property or left.premises.len != right.premises.len) return false;
    for (left.premises, right.premises) |a, b| {
        if (a.index != b.index or !std.mem.eql(u8, a.predicate, b.predicate)) return false;
    }
    return true;
}

fn variable(name: []const u8) ast.Term {
    return .{ .span = .{ .start = 0, .end = 0 }, .value = .{ .variable = name } };
}

fn binary(name: []const u8, first: []const u8, second: []const u8, arena: Allocator) Allocator.Error!ast.Atom {
    return .{ .span = .{ .start = 0, .end = 0 }, .predicate = name, .args = try arena.dupe(ast.Term, &.{ variable(first), variable(second) }) };
}

/// Evaluates `program` over `inputs`. `analysis` must come from `analyze` on
/// the same program, with every input predicate among its stored predicates.
pub fn evaluate(arena: Allocator, program: ast.Program, analysis: analysis_mod.Analysis, inputs: []const Input, options: Options) Allocator.Error!Result {
    var evaluator: Evaluator = .{ .a = arena, .options = options };
    var highest: u32 = 0;
    for (analysis.predicates) |predicate| {
        _ = try evaluator.table(predicate.name, predicate.arity, predicate.stratum);
        highest = @max(highest, predicate.stratum);
    }
    for (inputs) |input| {
        const at = evaluator.names.get(input.predicate) orelse continue;
        for (input.tuples, 0..) |values, index| try evaluator.add(at, values, @intCast(index), null);
    }

    var work: std.ArrayList(Work) = .empty;
    const none: ast.Span = .{ .start = 0, .end = 0 };
    for (analysis.predicates) |predicate| {
        const head = evaluator.names.get(predicate.name).?;
        for (predicate.rules) |index| try work.append(arena, .{ .rule = program.rules[index], .index = index, .property = null, .head = head });
        if (predicate.arity != 2) continue;
        const own = try binary(predicate.name, "X", "Y", arena);
        if (predicate.symmetric) try work.append(arena, .{ .index = null, .property = .symmetric, .head = head, .rule = .{
            .span = none,
            .head = own,
            .body = try arena.dupe(ast.Literal, &.{.{ .positive = try binary(predicate.name, "Y", "X", arena) }}),
        } });
        if (predicate.transitive) try work.append(arena, .{ .index = null, .property = .transitive, .head = head, .rule = .{
            .span = none,
            .head = try binary(predicate.name, "X", "Z", arena),
            .body = try arena.dupe(ast.Literal, &.{ .{ .positive = own }, .{ .positive = try binary(predicate.name, "Y", "Z", arena) } }),
        } });
        for (predicate.inverse_of) |other| try work.append(arena, .{ .index = null, .property = .inverse, .head = head, .rule = .{
            .span = none,
            .head = own,
            .body = try arena.dupe(ast.Literal, &.{.{ .positive = try binary(other, "Y", "X", arena) }}),
        } });
        for (predicate.sub_predicates) |other| try work.append(arena, .{ .index = null, .property = .sub_predicate, .head = head, .rule = .{
            .span = none,
            .head = own,
            .body = try arena.dupe(ast.Literal, &.{.{ .positive = try binary(other, "X", "Y", arena) }}),
        } });
    }

    var stratum: u32 = 0;
    while (stratum <= highest and evaluator.complete) : (stratum += 1) {
        // Lower strata are finished: the whole of each is visible, none of it
        // is new.
        for (evaluator.tables.items) |*table| {
            table.delta_end = @intCast(table.rows.items.len);
            table.delta_start = table.delta_end;
        }
        var round: usize = 0;
        while (evaluator.complete) : (round += 1) {
            evaluator.changed = false;
            for (work.items) |item| {
                if (evaluator.tables.items[item.head].stratum != stratum) continue;
                var bindings: std.ArrayList(Binding) = .empty;
                var premises: std.ArrayList(FactRef) = .empty;
                if (round == 0) {
                    try evaluator.join(item, 0, null, &bindings, &premises);
                    continue;
                }
                for (item.rule.body, 0..) |literal, position| {
                    if (literal != .positive) continue;
                    const at = evaluator.names.get(literal.positive.predicate) orelse continue;
                    const source = evaluator.tables.items[at];
                    if (source.stratum != stratum or source.delta_start == source.delta_end) continue;
                    bindings.clearRetainingCapacity();
                    premises.clearRetainingCapacity();
                    try evaluator.join(item, 0, position, &bindings, &premises);
                }
            }
            if (!evaluator.changed) break;
            for (evaluator.tables.items) |*table| {
                table.delta_start = table.delta_end;
                table.delta_end = @intCast(table.rows.items.len);
            }
        }
    }

    const relations = try arena.alloc(Relation, evaluator.tables.items.len);
    for (evaluator.tables.items, relations) |table, *out| {
        const tuples = try arena.alloc(Tuple, table.rows.items.len);
        for (table.rows.items, tuples) |row, *tuple| tuple.* = .{ .values = row.values, .stored = row.stored, .derivations = row.derivations.items };
        out.* = .{ .name = table.name, .tuples = tuples };
    }
    return .{ .relations = relations, .complete = evaluator.complete };
}

const parser = @import("parser.zig");
const testing = std.testing;

fn run(arena: Allocator, source: []const u8, base: []const analysis_mod.BasePredicate, inputs: []const Input, options: Options) !Result {
    var diagnostic: parser.Diagnostic = .{};
    const program = try parser.parse(arena, source, .{}, &diagnostic);
    const analysis = try analysis_mod.analyze(arena, program, base, &diagnostic);
    return evaluate(arena, program, analysis, inputs, options);
}

fn has(relation: Relation, values: []const []const u8) ?Tuple {
    for (relation.tuples) |tuple| {
        if (tuple.values.len != values.len) continue;
        for (tuple.values, values) |a, b| {
            if (!std.mem.eql(u8, a, b)) break;
        } else return tuple;
    }
    return null;
}

test "rules, negation and comparisons derive facts with their premises" {
    var region: std.heap.ArenaAllocator = .init(testing.allocator);
    defer region.deinit();
    const a = region.allocator();
    const result = try run(a,
        \\owner(Svc, P) :- part_of(Svc, Team), leads(P, Team), not departed(P).
        \\owner(Team, P) :- leads(P, Team), not departed(P).
        \\senior(P) :- level(P, L), L >= 5.
    , &.{ .{ .name = "part_of" }, .{ .name = "leads" }, .{ .name = "level" }, .{ .name = "departed", .arity = 1 } }, &.{
        .{ .predicate = "part_of", .tuples = &.{ &.{ "billing", "payments" }, &.{ "indexer", "search" } } },
        .{ .predicate = "leads", .tuples = &.{ &.{ "dana", "payments" }, &.{ "erin", "search" } } },
        .{ .predicate = "level", .tuples = &.{ &.{ "dana", "6" }, &.{ "erin", "10" }, &.{ "fay", "4" } } },
        .{ .predicate = "departed", .tuples = &.{&.{"erin"}} },
    }, .{});
    try testing.expect(result.complete);
    const owner = result.find("owner").?;
    try testing.expectEqual(@as(usize, 2), owner.tuples.len);
    const billing = has(owner, &.{ "billing", "dana" }).?;
    try testing.expectEqual(@as(?u32, null), billing.stored);
    try testing.expectEqual(@as(usize, 1), billing.derivations.len);
    try testing.expectEqual(@as(?usize, 0), billing.derivations[0].rule);
    try testing.expectEqualStrings("part_of", billing.derivations[0].premises[0].predicate);
    try testing.expectEqualStrings("leads", billing.derivations[0].premises[1].predicate);
    try testing.expect(has(owner, &.{ "payments", "dana" }) != null);
    try testing.expect(has(owner, &.{ "search", "erin" }) == null);
    // 10 >= 5 as numbers, though "10" sorts before "5" as text.
    const senior = result.find("senior").?;
    try testing.expectEqual(@as(usize, 2), senior.tuples.len);
    try testing.expect(has(senior, &.{"erin"}) != null);
}

test "properties and general recursion reach a fixpoint" {
    var region: std.heap.ArenaAllocator = .init(testing.allocator);
    defer region.deinit();
    const a = region.allocator();
    const result = try run(a,
        \\:- transitive(reports_to).
        \\:- symmetric(peer).
        \\:- inverse(part_of, has_part).
        \\:- sub_predicate(leads, member_of).
        \\even(X, Y) :- next(X, M), odd(M, Y).
        \\even(X, X) :- start(X).
        \\odd(X, Y) :- next(X, M), even(M, Y).
    , &.{ .{ .name = "reports_to" }, .{ .name = "peer" }, .{ .name = "part_of" }, .{ .name = "leads" }, .{ .name = "member_of" }, .{ .name = "next" }, .{ .name = "start", .arity = 1 } }, &.{
        .{ .predicate = "reports_to", .tuples = &.{ &.{ "dana", "fay" }, &.{ "fay", "gus" }, &.{ "gus", "hal" } } },
        .{ .predicate = "peer", .tuples = &.{&.{ "dana", "erin" }} },
        .{ .predicate = "part_of", .tuples = &.{&.{ "billing", "payments" }} },
        .{ .predicate = "leads", .tuples = &.{&.{ "dana", "payments" }} },
        .{ .predicate = "member_of", .tuples = &.{&.{ "ivy", "payments" }} },
        .{ .predicate = "next", .tuples = &.{ &.{ "c", "d" }, &.{ "b", "c" }, &.{ "a", "b" } } },
        .{ .predicate = "start", .tuples = &.{&.{"d"}} },
    }, .{});
    try testing.expect(result.complete);
    const reports = result.find("reports_to").?;
    try testing.expectEqual(@as(usize, 6), reports.tuples.len);
    const far = has(reports, &.{ "dana", "hal" }).?;
    try testing.expectEqual(@as(?ast.Property, .transitive), far.derivations[0].property);
    try testing.expectEqual(@as(?u32, 0), has(reports, &.{ "dana", "fay" }).?.stored);
    try testing.expect(has(result.find("peer").?, &.{ "erin", "dana" }) != null);
    try testing.expect(has(result.find("has_part").?, &.{ "payments", "billing" }) != null);
    const members = result.find("member_of").?;
    try testing.expectEqual(@as(usize, 2), members.tuples.len);
    try testing.expect(has(members, &.{ "dana", "payments" }) != null);
    // Mutual recursion: d is 0 steps from d, c is 1, b is 2, a is 3.
    try testing.expect(has(result.find("even").?, &.{ "b", "d" }) != null);
    try testing.expect(has(result.find("odd").?, &.{ "a", "d" }) != null);
    try testing.expect(has(result.find("even").?, &.{ "a", "d" }) == null);
}

test "the fact budget stops a program and says so" {
    var region: std.heap.ArenaAllocator = .init(testing.allocator);
    defer region.deinit();
    const a = region.allocator();
    const result = try run(a, "pair(X, Y) :- item(X), item(Y).", &.{.{ .name = "item", .arity = 1 }}, &.{
        .{ .predicate = "item", .tuples = &.{ &.{"a"}, &.{"b"}, &.{"c"}, &.{"d"} } },
    }, .{ .max_facts = 10 });
    try testing.expect(!result.complete);
    try testing.expectEqual(@as(usize, 6), result.find("pair").?.tuples.len);
}
