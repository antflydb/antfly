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

//! Property tests for the checker against the real hook catalog.
//!
//! Two generators feed one oracle. Random policies are drawn from each hook's
//! schema; mutants are single-token edits of each hook's default policy (the
//! single-line edits the paper found agents get wrong). For every candidate
//! that compiles, the checker's verdict must agree with concrete evaluation:
//! a proven policy keeps every rule and the output range on thousands of
//! sampled and boundary inputs, and a violation's counterexample really
//! violates. Seeds are fixed so a failure reproduces.
const std = @import("std");
const lang = @import("lang.zig");
const checker = @import("checker.zig");
const runtime = @import("runtime.zig");
const hooks = @import("hooks.zig");

const Value = lang.Value;
const Schema = lang.Schema;
const testing = std.testing;

const samples_per_policy = 2000;

const Tally = struct {
    compiled: usize = 0,
    proven: usize = 0,
    violated: usize = 0,
    unproven: usize = 0,
    /// Candidates whose sampled inputs found a violation.
    sampled_violations: usize = 0,
};

/// Whether `out` keeps the output range and every rule of `hook` at `input`.
fn satisfies(hook: *const runtime.Hook, input: []const Value, out: Value) bool {
    const schema = hook.def.schema;
    if (out < schema.outputLo() or out > schema.outputHi()) return false;
    for (hook.rules) |*rule| if (rule.eval(input, out) == 0) return false;
    return true;
}

fn randomInput(r: std.Random, schema: *const Schema, buf: []Value) []Value {
    const input = buf[0..schema.fields.len];
    for (schema.fields, input) |f, *v| {
        const lo = f.lo();
        const hi = f.hi(schema);
        v.* = switch (r.uintLessThan(u8, 8)) {
            0 => lo,
            1 => hi,
            2 => @min(lo + 1, hi),
            3 => @max(hi - 1, lo),
            // Small values matter for thresholds near the bottom of wide ranges.
            4 => @min(lo + r.intRangeAtMost(Value, 0, 200), hi),
            else => r.intRangeAtMost(Value, lo, hi),
        };
    }
    return input;
}

/// Checks the verdict against concrete evaluation and records it.
fn verify(hook: *const runtime.Hook, policy: *const lang.Program, r: std.Random, tally: *Tally) !void {
    const result = try hook.check(testing.allocator, policy, &.{}, .{});
    var buf: [lang.max_fields]Value = undefined;
    var found: ?[]const Value = null;
    for (0..samples_per_policy) |_| {
        const input = randomInput(r, hook.def.schema, &buf);
        if (!satisfies(hook, input, policy.eval(input, 0))) {
            found = input;
            break;
        }
    }
    if (found != null) tally.sampled_violations += 1;
    switch (result.outcome) {
        .proven => {
            tally.proven += 1;
            if (found) |input| {
                std.debug.print("{s}: proven policy `{s}` violates at {any}\n", .{ hook.def.name, policy.source, input });
                return error.TestUnexpectedResult;
            }
        },
        .violated => |v| {
            tally.violated += 1;
            const input = v.inputs();
            const out = policy.eval(input, 0);
            if (out != v.output or satisfies(hook, input, out)) {
                std.debug.print("{s}: counterexample {any} -> {d} for `{s}` does not violate\n", .{ hook.def.name, input, out, policy.source });
                return error.TestUnexpectedResult;
            }
        },
        .unproven => tally.unproven += 1,
    }
}

// ---------------------------------------------------------------- random policies

const Gen = struct {
    r: std.Random,
    schema: *const Schema,
    out: *std.ArrayList(u8),
    gpa: std.mem.Allocator,

    fn print(g: *Gen, comptime fmt: []const u8, args: anytype) !void {
        try g.out.print(g.gpa, fmt, args);
    }

    fn constant(g: *Gen, lo: Value, hi: Value) Value {
        // Near the ends and just outside them, where off-by-one bugs live.
        const v = switch (g.r.uintLessThan(u8, 4)) {
            0 => lo + g.r.intRangeAtMost(Value, -2, 2),
            1 => hi + g.r.intRangeAtMost(Value, -2, 2),
            else => g.r.intRangeAtMost(Value, lo, hi),
        };
        // The language has no unary minus.
        return @max(v, 0);
    }

    fn condition(g: *Gen, depth: u8) !void {
        if (depth > 0 and g.r.uintLessThan(u8, 3) == 0) {
            try g.print("(", .{});
            try g.condition(depth - 1);
            try g.print("{s}", .{if (g.r.boolean()) " and " else " or "});
            try g.condition(depth - 1);
            try g.print(")", .{});
            return;
        }
        const f = g.schema.fields[g.r.uintLessThan(usize, g.schema.fields.len)];
        switch (f.ty.kind) {
            .int => {
                const ops = [_][]const u8{ "<", "<=", ">", ">=", "==", "!=" };
                try g.print("{s}.{s} {s} {d}", .{ f.scope, f.name, ops[g.r.uintLessThan(usize, ops.len)], g.constant(f.min, f.max) });
            },
            .boolean => try g.print("{s}{s}.{s}", .{ if (g.r.boolean()) "not " else "", f.scope, f.name }),
            .enumeration => {
                const values = g.schema.enums[f.ty.enum_id].values;
                try g.print("{s}.{s} == {s}", .{ f.scope, f.name, values[g.r.uintLessThan(usize, values.len)] });
            },
        }
    }

    fn output(g: *Gen) !void {
        const s = g.schema;
        switch (s.output.kind) {
            .int => {
                if (g.r.uintLessThan(u8, 5) == 0) {
                    for (s.fields) |f| if (f.ty.kind == .int and g.r.boolean()) {
                        return g.print("{s}.{s}", .{ f.scope, f.name });
                    };
                }
                try g.print("{d}", .{g.constant(s.output_min, s.output_max)});
            },
            .boolean => try g.print("{s}", .{if (g.r.boolean()) "true" else "false"}),
            .enumeration => {
                const values = s.enums[s.output.enum_id].values;
                try g.print("{s}", .{values[g.r.uintLessThan(usize, values.len)]});
            },
        }
    }

    fn policy(g: *Gen, depth: u8) !void {
        if (depth == 0 or g.r.uintLessThan(u8, 4) == 0) return g.output();
        try g.print("if ", .{});
        try g.condition(2);
        try g.print(" then ", .{});
        try g.policy(depth - 1);
        try g.print(" else ", .{});
        try g.policy(depth - 1);
    }
};

test "random policies: the checker's verdict agrees with concrete evaluation on every hook" {
    var prng = std.Random.DefaultPrng.init(0x5eed_9017);
    const r = prng.random();
    var total: Tally = .{};
    inline for (comptime std.enums.values(hooks.Id)) |id| {
        var diag: lang.Diagnostic = .{};
        var hook = try runtime.Hook.init(testing.allocator, hooks.definition(id), &diag);
        defer hook.deinit(testing.allocator);
        var source: std.ArrayList(u8) = .empty;
        defer source.deinit(testing.allocator);
        for (0..60) |_| {
            source.clearRetainingCapacity();
            var g: Gen = .{ .r = r, .schema = hook.def.schema, .out = &source, .gpa = testing.allocator };
            try g.policy(3);
            var p = lang.compile(testing.allocator, hook.def.schema, .policy, source.items, &diag) catch |err| switch (err) {
                error.OutOfMemory => return err,
                else => {
                    std.debug.print("{s}: generated `{s}` does not compile: {s}\n", .{ hook.def.name, source.items, diag.message() });
                    return error.TestUnexpectedResult;
                },
            };
            defer p.deinit(testing.allocator);
            total.compiled += 1;
            try verify(&hook, &p, r, &total);
        }
    }
    // The generator exercises both verdicts; a checker that proved nothing
    // or everything would pass the oracle vacuously.
    try testing.expect(total.proven > total.compiled / 20);
    try testing.expect(total.violated > total.compiled / 20);
    try testing.expect(total.unproven < total.compiled / 10);
}

// ---------------------------------------------------------------- mutants

const operator_swaps = [_][2][]const u8{
    .{ " > ", " >= " },  .{ " >= ", " > " },   .{ " < ", " <= " },   .{ " <= ", " < " },
    .{ " == ", " != " }, .{ " and ", " or " }, .{ " or ", " and " },
};

/// Every single-token mutant of `source`: one operator swapped, one integer
/// literal moved by one, or one bare word (an enum value) replaced by another
/// value of the output enum.
fn mutants(gpa: std.mem.Allocator, schema: *const Schema, source: []const u8) !std.ArrayList([]u8) {
    var out: std.ArrayList([]u8) = .empty;
    errdefer {
        for (out.items) |m| gpa.free(m);
        out.deinit(gpa);
    }
    for (operator_swaps) |swap| {
        var at: usize = 0;
        while (std.mem.indexOfPos(u8, source, at, swap[0])) |i| : (at = i + 1) {
            try out.append(gpa, try std.mem.concat(gpa, u8, &.{ source[0..i], swap[1], source[i + swap[0].len ..] }));
        }
    }
    var i: usize = 0;
    while (i < source.len) {
        const start = i;
        if (std.ascii.isDigit(source[i]) and (i == 0 or !(std.ascii.isAlphanumeric(source[i - 1]) or source[i - 1] == '_'))) {
            while (i < source.len and std.ascii.isDigit(source[i])) i += 1;
            const n = try std.fmt.parseInt(Value, source[start..i], 10);
            for ([_]Value{ n + 1, n -| 1 }) |m| if (m >= 0 and m != n) {
                try out.append(gpa, try std.fmt.allocPrint(gpa, "{s}{d}{s}", .{ source[0..start], m, source[i..] }));
            };
            continue;
        }
        if (std.ascii.isAlphabetic(source[i]) and (i == 0 or source[i - 1] == ' ')) {
            while (i < source.len and (std.ascii.isAlphanumeric(source[i]) or source[i] == '_' or source[i] == '.')) i += 1;
            const word = source[start..i];
            if (schema.output.kind == .enumeration) {
                const values = schema.enums[schema.output.enum_id].values;
                for (values) |v| if (std.mem.eql(u8, v, word)) {
                    for (values) |other| if (!std.mem.eql(u8, other, word)) {
                        try out.append(gpa, try std.mem.concat(gpa, u8, &.{ source[0..start], other, source[i..] }));
                    };
                };
            }
            continue;
        }
        i += 1;
    }
    return out;
}

test "mutants of every default policy are caught when they break a rule" {
    var prng = std.Random.DefaultPrng.init(0x0bad_5eed);
    const r = prng.random();
    var total: Tally = .{};
    inline for (comptime std.enums.values(hooks.Id)) |id| {
        var diag: lang.Diagnostic = .{};
        var hook = try runtime.Hook.init(testing.allocator, hooks.definition(id), &diag);
        defer hook.deinit(testing.allocator);
        var list = try mutants(testing.allocator, hook.def.schema, hook.def.default_policy);
        defer {
            for (list.items) |m| testing.allocator.free(m);
            list.deinit(testing.allocator);
        }
        for (list.items) |source| {
            var p = lang.compile(testing.allocator, hook.def.schema, .policy, source, &diag) catch |err| switch (err) {
                error.OutOfMemory => return err,
                else => continue,
            };
            defer p.deinit(testing.allocator);
            total.compiled += 1;
            try verify(&hook, &p, r, &total);
        }
    }
    // Defaults sit on their rules' boundaries, so many single edits break a
    // rule; every one the sampler can see must have been rejected (checked in
    // `verify`), and the checker must find at least those.
    try testing.expect(total.compiled > 40);
    try testing.expect(total.violated >= total.sampled_violations);
    try testing.expect(total.violated > 0);
}

test "mutant generator covers operators, literals and enum values" {
    const schema = hooks.SplitShard.T.schema;
    var list = try mutants(testing.allocator, &schema, "if s.size_pct > 100 and s.shards_left > 0 then split else keep");
    defer {
        for (list.items) |m| testing.allocator.free(m);
        list.deinit(testing.allocator);
    }
    const expected = [_][]const u8{
        "if s.size_pct >= 100 and s.shards_left > 0 then split else keep",
        "if s.size_pct > 100 or s.shards_left > 0 then split else keep",
        "if s.size_pct > 101 and s.shards_left > 0 then split else keep",
        "if s.size_pct > 100 and s.shards_left > 0 then keep else keep",
        "if s.size_pct > 100 and s.shards_left > 0 then split else split",
    };
    for (expected) |e| {
        var seen = false;
        for (list.items) |m| seen = seen or std.mem.eql(u8, m, e);
        if (!seen) std.debug.print("missing mutant: {s}\n", .{e});
        try testing.expect(seen);
    }
}

// ---------------------------------------------------------------- simulation

test "simulation: random installs, promotions and decisions never break a rule" {
    const Registry = @import("registry.zig").Registry;
    var prng = std.Random.DefaultPrng.init(0x51_a1a7e);
    const r = prng.random();
    var reg = try Registry.init(testing.allocator);
    defer reg.deinit();
    var source: std.ArrayList(u8) = .empty;
    defer source.deinit(testing.allocator);
    var buf: [lang.max_fields]Value = undefined;
    var installs: usize = 0;
    var refused: usize = 0;
    for (0..3000) |step| {
        const id: hooks.Id = @fromBackingInt(@intCast(r.uintLessThan(usize, hooks.count)));
        const hook = reg.hook(id);
        switch (r.uintLessThan(u8, 10)) {
            // Install a random policy; the registry checks it first.
            0, 1 => {
                source.clearRetainingCapacity();
                var g: Gen = .{ .r = r, .schema = hook.def.schema, .out = &source, .gpa = testing.allocator };
                try g.policy(3);
                const mode: @import("registry.zig").Mode = if (r.boolean()) .active else .shadow;
                const report = try reg.install(id, mode, "sim", source.items);
                if (report.ok()) installs += 1 else refused += 1;
                // Storage hooks never take an active policy.
                if (mode == .active and hooks.definition(id).shadow_only) try testing.expect(!report.ok());
            },
            2 => _ = reg.promote(id),
            3 => _ = reg.uninstall(id, if (r.boolean()) .active else .shadow),
            else => {
                const input = randomInput(r, hook.def.schema, &buf);
                const decision = reg.decide(id, input, null);
                if (!satisfies(hook, input, decision.value)) {
                    std.debug.print("step {d}: {s} decided {d} at {any}\n", .{ step, hook.def.name, decision.value, input });
                    return error.TestUnexpectedResult;
                }
                if (hooks.definition(id).shadow_only) try testing.expect(decision.source != .policy);
            },
        }
    }
    try testing.expect(installs > 50 and refused > 50);
    // Proven policies never fall back, and defaults always keep their rules.
    inline for (comptime std.enums.values(hooks.Id)) |id| {
        const c = reg.hook(id).counters.snapshot();
        try testing.expectEqual(@as(u64, 0), c.violations);
        try testing.expectEqual(@as(u64, 0), c.default_violations);
        try testing.expectEqual(@as(u64, 0), c.shadow_violations);
    }
}
