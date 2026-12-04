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

//! Load-time policy checker.
//!
//! Proves that a policy keeps its output in range and satisfies every rule for
//! every input the hook schema allows, or returns a concrete counterexample.
//! It runs three layers, cheapest first:
//!
//! 1. Sampling: field bounds, boundary neighbours, and seeded random points.
//!    Finds most counterexamples quickly.
//! 2. Interval analysis with splitting: evaluates the policy and rules over
//!    input boxes. A box whose rules are all definitely true is proven; one
//!    whose rule is definitely false yields a counterexample; otherwise the box
//!    is split on its widest field.
//! 3. Exhaustive enumeration once a box holds few enough points.
//!
//! Sound but conservative: when the evaluation budget runs out the result is
//! `unproven`, and the caller must reject the policy. The checker gives early
//! feedback only. Mechanisms still enforce rules at runtime.
const std = @import("std");
const Allocator = std.mem.Allocator;
const lang = @import("lang.zig");
const Value = lang.Value;
const Abs = lang.Abs;
const Program = lang.Program;
const Schema = lang.Schema;
const max_fields = lang.max_fields;

pub const Options = struct {
    /// Total concrete and abstract evaluations before giving up.
    max_evaluations: u64 = 2_000_000,
    samples: u32 = 4096,
    seed: u64 = 0x5eed_c0de,
    /// Enumerate a box concretely once it holds at most this many points.
    exhaustive_threshold: u64 = 64,
};

pub const Layer = enum { sampling, interval, exhaustive };

/// Rule index `null` means the implicit output-range rule.
pub const Violation = struct {
    rule: ?u16,
    layer: Layer,
    field_count: u8,
    input: [max_fields]Value,
    output: Value,

    pub fn inputs(v: *const Violation) []const Value {
        return v.input[0..v.field_count];
    }
};

pub const Unproven = struct {
    rule: ?u16,
    field_count: u8,
    box: [max_fields]Abs,
};

pub const Stats = struct {
    evaluations: u64 = 0,
    boxes: u64 = 0,
    exhaustive_points: u64 = 0,
};

pub const Result = struct {
    outcome: union(enum) {
        proven,
        violated: Violation,
        unproven: Unproven,
    },
    stats: Stats,

    pub fn ok(r: Result) bool {
        return r.outcome == .proven;
    }
};

const output_rule_bit: u64 = 1 << 63;
pub const max_rules = 63;

const Checker = struct {
    gpa: Allocator,
    policy: *const Program,
    rules: []const Program,
    schema: *const Schema,
    options: Options,
    stats: Stats = .{},
    reads: u64,

    fn budgetLeft(c: *Checker) bool {
        return c.stats.evaluations < c.options.max_evaluations;
    }

    /// Returns the first violated rule bit for a concrete point, if any.
    fn checkPoint(c: *Checker, input: []const Value, pending: u64) ?struct { bit: u64, out: Value } {
        c.stats.evaluations += 1;
        const out = c.policy.eval(input, 0);
        if (pending & output_rule_bit != 0) {
            if (out < c.schema.outputLo() or out > c.schema.outputHi()) return .{ .bit = output_rule_bit, .out = out };
        }
        var bits = pending & ~output_rule_bit;
        while (bits != 0) {
            const i = @ctz(bits);
            bits &= bits - 1;
            if (c.rules[i].eval(input, out) == 0) return .{ .bit = @as(u64, 1) << @intCast(i), .out = out };
        }
        return null;
    }

    fn violation(c: *Checker, bit: u64, layer: Layer, input: []const Value, out: Value) Result {
        var v: Violation = .{
            .rule = if (bit == output_rule_bit) null else @intCast(@ctz(bit)),
            .layer = layer,
            .field_count = @intCast(input.len),
            .input = undefined,
            .output = out,
        };
        @memcpy(v.input[0..input.len], input);
        return .{ .outcome = .{ .violated = v }, .stats = c.stats };
    }

    fn fieldIsRead(c: *Checker, i: usize) bool {
        return (c.reads >> @intCast(i)) & 1 == 1;
    }

    fn sample(c: *Checker, all: u64) ?Result {
        const fields = c.schema.fields;
        var prng = std.Random.DefaultPrng.init(c.options.seed);
        const random = prng.random();
        var input: [max_fields]Value = undefined;
        var i: u32 = 0;
        while (i < c.options.samples and c.budgetLeft()) : (i += 1) {
            for (fields, 0..) |f, fi| {
                const lo = f.lo();
                const hi = f.hi(c.schema);
                if (f.ty.kind == .enumeration) {
                    input[fi] = random.intRangeAtMost(Value, lo, hi);
                    continue;
                }
                input[fi] = switch (if (i < 2) i else random.uintLessThan(u32, 8)) {
                    0 => lo,
                    1 => hi,
                    2 => @min(lo +| 1, hi),
                    3 => @max(hi -| 1, lo),
                    4 => lo + @as(Value, @intCast(@divTrunc(@as(i128, hi) - lo, 2))),
                    5 => std.math.clamp(0, lo, hi),
                    else => random.intRangeAtMost(Value, lo, hi),
                };
            }
            if (c.checkPoint(input[0..fields.len], all)) |bad| return c.violation(bad.bit, .sampling, input[0..fields.len], bad.out);
        }
        return null;
    }

    const Box = struct {
        abs: [max_fields]Abs,
        pending: u64,
    };

    fn fieldCardinality(c: *Checker, box: *const Box, i: usize) u64 {
        const a = box.abs[i];
        if (c.schema.fields[i].ty.kind == .enumeration) return @popCount(a.mask);
        const width = @as(i128, a.hi) - a.lo + 1;
        return if (width > std.math.maxInt(u64)) std.math.maxInt(u64) else @intCast(width);
    }

    fn cardinality(c: *Checker, box: *const Box) u64 {
        var total: u64 = 1;
        for (0..c.schema.fields.len) |i| total = std.math.mul(u64, total, c.fieldCardinality(box, i)) catch return std.math.maxInt(u64);
        return total;
    }

    /// Evaluates the box. Returns the bits still unresolved, or a result.
    fn classify(c: *Checker, box: *const Box) union(enum) { pending: u64, result: Result } {
        c.stats.evaluations += 1;
        c.stats.boxes += 1;
        const n = c.schema.fields.len;
        const input = box.abs[0..n];
        var out = c.policy.evalAbstract(input, Abs.point(0));
        if (c.schema.output.kind == .boolean) out = .{ .lo = @max(out.lo, 0), .hi = @min(out.hi, 1) };
        var pending = box.pending;
        if (pending & output_rule_bit != 0) {
            const lo = c.schema.outputLo();
            const hi = c.schema.outputHi();
            if (c.schema.output.kind == .enumeration or (out.lo >= lo and out.hi <= hi)) {
                pending &= ~output_rule_bit;
            } else if (out.hi < lo or out.lo > hi) {
                return .{ .result = c.violatedAtLow(box, output_rule_bit) };
            }
        }
        var bits = pending & ~output_rule_bit;
        while (bits != 0) {
            const i = @ctz(bits);
            const bit = @as(u64, 1) << @intCast(i);
            bits &= bits - 1;
            const r = c.rules[i].evalAbstract(input, out);
            if (r.isTrue()) {
                pending &= ~bit;
            } else if (r.isFalse()) {
                return .{ .result = c.violatedAtLow(box, bit) };
            }
        }
        return .{ .pending = pending };
    }

    fn violatedAtLow(c: *Checker, box: *const Box, bit: u64) Result {
        var input: [max_fields]Value = undefined;
        const n = c.schema.fields.len;
        for (0..n) |i| input[i] = box.abs[i].lo;
        c.stats.evaluations += 1;
        const out = c.policy.eval(input[0..n], 0);
        return c.violation(bit, .interval, input[0..n], out);
    }

    fn enumerate(c: *Checker, box: *const Box) ?Result {
        const n = c.schema.fields.len;
        var input: [max_fields]Value = undefined;
        for (0..n) |i| input[i] = box.abs[i].lo;
        while (true) {
            c.stats.exhaustive_points += 1;
            if (c.checkPoint(input[0..n], box.pending)) |bad| return c.violation(bad.bit, .exhaustive, input[0..n], bad.out);
            // Odometer increment.
            var i: usize = 0;
            while (i < n) : (i += 1) {
                const a = box.abs[i];
                if (c.schema.fields[i].ty.kind == .enumeration) {
                    const rest = a.mask & ~((@as(u64, 2) << @intCast(input[i])) -% 1);
                    if (rest != 0) {
                        input[i] = @ctz(rest);
                        break;
                    }
                    input[i] = a.lo;
                } else {
                    if (input[i] < a.hi) {
                        input[i] += 1;
                        break;
                    }
                    input[i] = a.lo;
                }
            }
            if (i == n) return null;
        }
    }

    fn splitOn(c: *Checker, box: *const Box, field: usize) [2]Box {
        var left = box.*;
        var right = box.*;
        const a = box.abs[field];
        if (c.schema.fields[field].ty.kind == .enumeration) {
            var low_half: u64 = 0;
            var bits = a.mask;
            var taken: u32 = 0;
            while (taken < @popCount(a.mask) / 2) : (taken += 1) {
                const bit = bits & (~bits +% 1);
                low_half |= bit;
                bits &= ~bit;
            }
            left.abs[field] = Abs.enumMask(low_half);
            right.abs[field] = Abs.enumMask(a.mask & ~low_half);
        } else {
            const mid: Value = @intCast(@divFloor(@as(i128, a.lo) + a.hi, 2));
            left.abs[field] = Abs.range(a.lo, mid);
            right.abs[field] = Abs.range(mid + 1, a.hi);
        }
        return .{ left, right };
    }

    /// Tries a split on every splittable field and keeps the one whose halves
    /// settle the most pending rules, preferring wider fields on ties.
    /// Children carry their already-narrowed pending sets.
    fn split(c: *Checker, box: *const Box) [2]Box {
        var best: ?[2]Box = null;
        var best_score: u64 = 0;
        var best_card: u64 = 0;
        const pending_count = @popCount(box.pending);
        for (0..c.schema.fields.len) |i| {
            const card = c.fieldCardinality(box, i);
            if (card <= 1) continue;
            var halves = c.splitOn(box, i);
            var score: u64 = 0;
            for (&halves) |*half| {
                switch (c.classify(half)) {
                    // A definite violation: search this split first.
                    .result => score += 1 << 32,
                    .pending => |p| {
                        half.pending = p;
                        score += 4 * @as(u64, pending_count - @popCount(p));
                        if (p == 0) score += 8;
                    },
                }
            }
            if (best == null or score > best_score or (score == best_score and card > best_card)) {
                best = halves;
                best_score = score;
                best_card = card;
            }
        }
        return best.?;
    }

    fn prove(c: *Checker, all: u64) Allocator.Error!Result {
        var root: Box = .{ .abs = undefined, .pending = all };
        for (c.schema.fields, 0..) |f, i| {
            if (f.ty.kind == .enumeration) {
                const count: u6 = @intCast(c.schema.enums[f.ty.enum_id].values.len);
                const mask: u64 = if (count == 0) 0 else (@as(u64, 1) << count) -% 1;
                // A 64-value enumeration fills the mask.
                root.abs[i] = Abs.enumMask(if (count == 0 and c.schema.enums[f.ty.enum_id].values.len == 64) std.math.maxInt(u64) else mask);
            } else {
                root.abs[i] = Abs.range(f.lo(), f.hi(c.schema));
            }
            // Fields nothing reads cannot change the outcome; fix them.
            if (!c.fieldIsRead(i)) root.abs[i] = if (f.ty.kind == .enumeration) Abs.enumPoint(root.abs[i].lo) else Abs.point(root.abs[i].lo);
        }
        var stack: std.ArrayList(Box) = .empty;
        defer stack.deinit(c.gpa);
        try stack.append(c.gpa, root);
        while (stack.pop()) |box_value| {
            var box = box_value;
            if (box.pending == 0) continue;
            if (!c.budgetLeft()) {
                var u: Unproven = .{
                    .rule = if (box.pending & ~output_rule_bit != 0) @intCast(@ctz(box.pending & ~output_rule_bit)) else null,
                    .field_count = @intCast(c.schema.fields.len),
                    .box = box.abs,
                };
                _ = &u;
                return .{ .outcome = .{ .unproven = u }, .stats = c.stats };
            }
            switch (c.classify(&box)) {
                .result => |r| return r,
                .pending => |p| box.pending = p,
            }
            if (box.pending == 0) continue;
            if (c.cardinality(&box) <= c.options.exhaustive_threshold) {
                if (c.enumerate(&box)) |r| return r;
                continue;
            }
            const halves = c.split(&box);
            try stack.append(c.gpa, halves[1]);
            try stack.append(c.gpa, halves[0]);
        }
        return .{ .outcome = .proven, .stats = c.stats };
    }
};

/// Checks `policy` against the output range and `rules`.
pub fn check(gpa: Allocator, policy: *const Program, rules: []const Program, options: Options) Allocator.Error!Result {
    std.debug.assert(policy.mode == .policy);
    std.debug.assert(rules.len <= max_rules);
    var reads = policy.reads;
    for (rules) |*r| {
        std.debug.assert(r.mode == .rule and r.schema == policy.schema);
        reads |= r.reads;
    }
    var c: Checker = .{ .gpa = gpa, .policy = policy, .rules = rules, .schema = policy.schema, .options = options, .reads = reads };
    const all: u64 = output_rule_bit | if (rules.len == 0) 0 else (@as(u64, 1) << @intCast(rules.len)) - 1;
    if (c.sample(all)) |r| return r;
    return c.prove(all);
}

/// Formats inputs as `scope.name=value` pairs, with enumeration names.
pub fn formatInputs(schema: *const Schema, values: []const Value, buf: []u8) []const u8 {
    var w: std.Io.Writer = .fixed(buf);
    for (schema.fields, values, 0..) |f, v, i| {
        if (i > 0) w.writeAll(", ") catch break;
        w.print("{s}.{s}=", .{ f.scope, f.name }) catch break;
        formatValue(schema, f.ty, v, &w) catch break;
    }
    return w.buffered();
}

pub fn formatValue(schema: *const Schema, t: lang.Type, v: Value, w: *std.Io.Writer) std.Io.Writer.Error!void {
    switch (t.kind) {
        .int => try w.print("{d}", .{v}),
        .boolean => try w.writeAll(if (v != 0) "true" else "false"),
        .enumeration => {
            const values = schema.enums[t.enum_id].values;
            if (v >= 0 and v < values.len) try w.writeAll(values[@intCast(v)]) else try w.print("<invalid {d}>", .{v});
        },
    }
}

// ---------------------------------------------------------------- tests

const testing = std.testing;

const Fixture = struct {
    policy: Program,
    rules: [8]Program,
    rule_count: usize,

    fn init(schema: *const Schema, policy: []const u8, rules: []const []const u8) !Fixture {
        var diag: lang.Diagnostic = .{};
        var f: Fixture = .{ .policy = undefined, .rules = undefined, .rule_count = rules.len };
        f.policy = lang.compile(testing.allocator, schema, .policy, policy, &diag) catch |err| {
            std.debug.print("policy: {s}\n", .{diag.message()});
            return err;
        };
        for (rules, 0..) |r, i| f.rules[i] = lang.compile(testing.allocator, schema, .rule, r, &diag) catch |err| {
            std.debug.print("rule: {s}\n", .{diag.message()});
            return err;
        };
        return f;
    }

    fn deinit(f: *Fixture) void {
        f.policy.deinit(testing.allocator);
        for (f.rules[0..f.rule_count]) |*r| r.deinit(testing.allocator);
    }

    fn run(f: *Fixture, options: Options) !Result {
        return check(testing.allocator, &f.policy, f.rules[0..f.rule_count], options);
    }
};

const compact_enums = [_]lang.EnumType{
    .{ .name = "Decision", .values = &.{ "defer", "compact" } },
};
const compact_schema: Schema = .{
    .enums = &compact_enums,
    .fields = &.{
        .{ .name = "utilization_pct", .ty = lang.Type.int, .min = 0, .max = 200 },
        .{ .name = "steps_since_compact", .ty = lang.Type.int, .min = 0, .max = 10_000 },
        .{ .name = "growth_pct", .ty = lang.Type.int, .min = 0, .max = 1000 },
        .{ .name = "at_subtask_boundary", .ty = lang.Type.boolean },
    },
    .output = lang.Type.enumeration(0),
};

const compact_rules = [_][]const u8{
    // Over budget always compacts.
    "s.utilization_pct >= 100 => out == compact",
    // Anti-thrashing: below 75%, compact only after a third of growth.
    "s.utilization_pct < 75 and s.growth_pct < 34 => out == defer",
    // At least two steps between policy compactions below the budget.
    "s.utilization_pct < 95 and s.steps_since_compact < 2 => out == defer",
};

test "checker proves a correct compaction policy" {
    var f = try Fixture.init(&compact_schema,
        \\if s.utilization_pct >= 95 then compact
        \\else if s.at_subtask_boundary and s.steps_since_compact >= 2
        \\     and (s.utilization_pct >= 75 or s.growth_pct >= 34) then compact
        \\else defer
    , &compact_rules);
    defer f.deinit();
    const r = try f.run(.{});
    try testing.expect(r.ok());
}

test "checker returns counterexamples for thrashing and early compaction" {
    // Ignores the growth rule at boundaries.
    var thrash = try Fixture.init(&compact_schema,
        \\if s.utilization_pct >= 95 then compact
        \\else if s.at_subtask_boundary and s.steps_since_compact >= 2 then compact
        \\else defer
    , &compact_rules);
    defer thrash.deinit();
    const r = try thrash.run(.{});
    try testing.expect(r.outcome == .violated);
    const v = r.outcome.violated;
    try testing.expectEqual(@as(?u16, 1), v.rule);
    // The counterexample really violates the rule.
    const out = thrash.policy.eval(v.inputs(), 0);
    try testing.expectEqual(@as(Value, 0), thrash.rules[1].eval(v.inputs(), out));

    // Never compacts over budget.
    var lazy = try Fixture.init(&compact_schema, "if s.utilization_pct > 150 then compact else defer", &compact_rules);
    defer lazy.deinit();
    const r2 = try lazy.run(.{});
    try testing.expect(r2.outcome == .violated);
    try testing.expectEqual(@as(?u16, 0), r2.outcome.violated.rule);
}

test "checker finds a needle the sampler misses with interval splitting" {
    var f = try Fixture.init(&compact_schema,
        \\if s.utilization_pct >= 100 then compact
        \\else if s.steps_since_compact == 7_777 and s.growth_pct == 3 then compact
        \\else defer
    , &compact_rules);
    defer f.deinit();
    const r = try f.run(.{ .samples = 64 });
    if (r.outcome != .violated) std.debug.print("{any} {any}\n", .{ r.outcome, r.stats });
    try testing.expect(r.outcome == .violated);
    try testing.expect(r.outcome.violated.layer != .sampling);
    try testing.expectEqual(@as(Value, 7777), r.outcome.violated.input[1]);
}

test "checker enforces integer output bounds" {
    const schema: Schema = .{
        .fields = &.{
            .{ .name = "requested", .ty = lang.Type.int, .min = 0, .max = 1_000_000 },
            .{ .name = "remaining", .ty = lang.Type.int, .min = 0, .max = 1_000_000 },
        },
        .output = lang.Type.int,
        .output_min = 1,
        .output_max = 64,
    };
    var good = try Fixture.init(&schema, "clamp(s.requested / 1000, 1, 64)", &.{"out <= s.remaining or s.remaining == 0 or s.remaining >= 64 or out <= 64"});
    defer good.deinit();
    try testing.expect((try good.run(.{})).ok());

    var bad = try Fixture.init(&schema, "max(s.requested / 1000, 1)", &.{});
    defer bad.deinit();
    const r = try bad.run(.{});
    try testing.expect(r.outcome == .violated);
    try testing.expectEqual(@as(?u16, null), r.outcome.violated.rule);
}

test "checker reports unproven when the budget runs out on a diagonal" {
    const schema: Schema = .{
        .fields = &.{
            .{ .name = "a", .ty = lang.Type.int, .min = 0, .max = 1 << 40 },
            .{ .name = "b", .ty = lang.Type.int, .min = 0, .max = 1 << 40 },
        },
        .output = lang.Type.boolean,
    };
    // True, but every box straddling a == b stays unresolved.
    var f = try Fixture.init(&schema, "s.a <= s.b", &.{"s.a < s.b => out"});
    defer f.deinit();
    const r = try f.run(.{ .max_evaluations = 20_000, .samples = 16 });
    try testing.expect(r.outcome == .unproven);
}

test "checker handles enumeration inputs and formats counterexamples" {
    const enums = [_]lang.EnumType{
        .{ .name = "Action", .values = &.{ "keep", "mask", "summarize", "drop" } },
    };
    const schema: Schema = .{
        .enums = &enums,
        .fields = &.{
            .{ .scope = "item", .name = "age", .ty = lang.Type.int, .min = 0, .max = 100 },
            .{ .scope = "item", .name = "pinned", .ty = lang.Type.boolean },
            .{ .scope = "item", .name = "is_error", .ty = lang.Type.boolean },
        },
        .output = lang.Type.enumeration(0),
    };
    const rules = [_][]const u8{
        "item.pinned => out != drop",
        "item.is_error and item.age <= 2 => out == keep",
    };
    var good = try Fixture.init(&schema,
        \\if item.pinned or item.age <= 2 then keep
        \\else if item.age > 50 then drop
        \\else mask
    , &rules);
    defer good.deinit();
    try testing.expect((try good.run(.{})).ok());

    var bad = try Fixture.init(&schema, "if item.age > 3 then drop else keep", &rules);
    defer bad.deinit();
    const r = try bad.run(.{});
    try testing.expect(r.outcome == .violated);
    var buf: [256]u8 = undefined;
    const text = formatInputs(&schema, r.outcome.violated.inputs(), &buf);
    try testing.expect(std.mem.indexOf(u8, text, "item.pinned=true") != null);
}
