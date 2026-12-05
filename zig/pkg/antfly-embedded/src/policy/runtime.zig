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

//! Policy hook runtime.
//!
//! A `Hook` owns its schema, its compiled default policy and rules, and
//! decision counters. `decide` evaluates an installed policy, enforces every
//! rule on its output, and falls back to the default policy on a violation.
//! Callers own installed and shadow programs and their lifetime.
//!
//! `Typed` derives a schema from Zig input and output types, so call sites
//! pass structs and receive enums instead of raw values.
const std = @import("std");
const Allocator = std.mem.Allocator;
const lang = @import("lang.zig");
const checker = @import("checker.zig");
const Value = lang.Value;
const Program = lang.Program;
const Schema = lang.Schema;
const stripe = @import("stripe.zig");

pub const RuleDef = struct {
    name: []const u8,
    source: []const u8,
    description: []const u8 = "",
};

pub const Definition = struct {
    name: []const u8,
    version: u32 = 1,
    description: []const u8 = "",
    schema: *const Schema,
    default_policy: []const u8,
    rules: []const RuleDef = &.{},
    /// Policies for this hook may only be installed in shadow mode: the
    /// mechanism keeps deciding and the shadow policy's disagreements are
    /// counted. For mechanisms whose decision a policy cannot steer.
    shadow_only: bool = false,
    /// The mechanism reports the outcome of each experiment unit (an agent
    /// run, a search), so a shadow policy may decide for a canary share of
    /// units and its outcomes are compared with the rest.
    canary: bool = false,
    /// The promotion gate may promote this hook's shadow policies without
    /// the operator naming the hook. Storage hooks need the operator's
    /// opt-in (`promotion.storage_hooks`).
    automatic_promotion: bool = true,
    /// Narrower scopes a policy may be installed at, besides the cluster.
    /// A scope is offered only where the mechanism knows it at decision time.
    scopes: Scopes = .{},
    /// While nothing can decide for the hook (no active policy, no canary),
    /// one in this many observations is evaluated: shadow evidence needs a
    /// fair sample, not every call. Set above 1 for mechanisms that report
    /// on every query.
    sample_every: u32 = 1,
};

pub const Scopes = struct {
    /// Per table: the mechanism decides for one table.
    table: bool = false,
    /// Per agent kind (retrieval, research, ...): the hook runs inside an agent.
    agent: bool = false,
};

pub const Source = enum(u8) {
    /// The installed policy decided.
    policy,
    /// The shadow policy decided, for a canary unit.
    canary,
    /// No policy is installed.
    default,
    /// The installed policy broke a rule or its output range; the default decided.
    fallback_violation,
};

pub const Decision = struct {
    value: Value,
    source: Source,
    /// Set when the decision belongs to a canary experiment: record the
    /// unit's outcome against it.
    experiment: ?Experiment = null,
};

/// Which side of a canary experiment a unit fell on.
pub const Arm = enum(u8) { control, canary };

/// What one experiment unit cost and how it went. Every field is a total
/// for the unit; lower is better for all of them.
pub const Outcome = struct {
    latency_us: u64 = 0,
    cost_micro_usd: u64 = 0,
    tokens: u64 = 0,
    /// A mechanism-defined loss, for example how far a search's k-th result
    /// is from the query.
    quality_loss: u64 = 0,
    failed: bool = false,
};

/// One unit's place in an experiment. `counters` outlives the registry's
/// installations; `epoch` stops outcomes reaching a policy installed later.
pub const Experiment = struct {
    counters: *Counters,
    epoch: u32,
    arm: Arm,

    pub fn record(e: Experiment, o: Outcome) void {
        e.counters.recordOutcome(e.epoch, e.arm, o);
    }
};

/// Decision counters, striped per thread so hot paths never share a cache
/// line; a snapshot sums the stripes.
pub const Counters = struct {
    stripes: [stripe.count]stripe.Line(field_count) = @splat(.{}),
    /// Bumped whenever the shadow evidence starts over; an experiment from
    /// an earlier epoch records nothing.
    epoch: std.atomic.Value(u32) = .init(1),

    const Field = enum(u5) {
        decisions,
        policy_decisions,
        violations,
        default_violations,
        shadow_evaluations,
        shadow_disagreements,
        shadow_violations,
        /// Calls seen by `sample`; not part of the snapshot.
        ticks,
        control_units,
        control_failures,
        control_latency_us,
        control_cost_micro_usd,
        control_tokens,
        control_quality_loss,
        canary_units,
        canary_failures,
        canary_latency_us,
        canary_cost_micro_usd,
        canary_tokens,
        canary_quality_loss,
    };
    const arm_fields = [_]Field{ .control_units, .control_failures, .control_latency_us, .control_cost_micro_usd, .control_tokens, .control_quality_loss };
    const arm_width = arm_fields.len;
    const field_count = std.enums.values(Field).len;

    pub const Snapshot = struct {
        decisions: u64,
        policy_decisions: u64,
        violations: u64,
        default_violations: u64,
        shadow_evaluations: u64,
        shadow_disagreements: u64,
        shadow_violations: u64,
        control: ArmTotals = .{},
        canary: ArmTotals = .{},
    };

    /// Totals over the units of one arm.
    pub const ArmTotals = struct {
        units: u64 = 0,
        failures: u64 = 0,
        latency_us: u64 = 0,
        cost_micro_usd: u64 = 0,
        tokens: u64 = 0,
        quality_loss: u64 = 0,

        pub fn add(a: *ArmTotals, b: ArmTotals) void {
            a.units +|= b.units;
            a.failures +|= b.failures;
            a.latency_us +|= b.latency_us;
            a.cost_micro_usd +|= b.cost_micro_usd;
            a.tokens +|= b.tokens;
            a.quality_loss +|= b.quality_loss;
        }
    };

    fn armField(arm: Arm, i: usize) Field {
        return @fromBackingInt(@intCast(@backingInt(arm_fields[i]) + @as(usize, @backingInt(arm)) * arm_width));
    }

    fn armTotals(c: *const Counters, arm: Arm) ArmTotals {
        return .{
            .units = c.sum(armField(arm, 0)),
            .failures = c.sum(armField(arm, 1)),
            .latency_us = c.sum(armField(arm, 2)),
            .cost_micro_usd = c.sum(armField(arm, 3)),
            .tokens = c.sum(armField(arm, 4)),
            .quality_loss = c.sum(armField(arm, 5)),
        };
    }

    /// Adds one unit's outcome to its arm, unless the evidence started over
    /// since the unit's decision.
    pub fn recordOutcome(c: *Counters, epoch: u32, arm: Arm, o: Outcome) void {
        if (c.epoch.load(.acquire) != epoch) return;
        const line = &c.stripes[stripe.index()];
        const values = [arm_width]u64{ 1, @intFromBool(o.failed), o.latency_us, o.cost_micro_usd, o.tokens, o.quality_loss };
        for (values, 0..) |v, i| if (v != 0) {
            _ = line.values[@backingInt(armField(arm, i))].fetchAdd(v, .monotonic);
        };
    }

    fn sum(c: *const Counters, f: Field) u64 {
        var n: u64 = 0;
        for (&c.stripes) |*line| n +%= line.values[@backingInt(f)].load(.monotonic);
        return n;
    }

    pub fn snapshot(c: *const Counters) Snapshot {
        return .{
            .decisions = c.sum(.decisions),
            .policy_decisions = c.sum(.policy_decisions),
            .violations = c.sum(.violations),
            .default_violations = c.sum(.default_violations),
            .shadow_evaluations = c.sum(.shadow_evaluations),
            .shadow_disagreements = c.sum(.shadow_disagreements),
            .shadow_violations = c.sum(.shadow_violations),
            .control = c.armTotals(.control),
            .canary = c.armTotals(.canary),
        };
    }

    /// Starts shadow evidence and experiment outcomes over, for a newly
    /// installed or promoted policy.
    pub fn resetShadow(c: *Counters) void {
        _ = c.epoch.fetchAdd(1, .acq_rel);
        for (&c.stripes) |*line| {
            for ([_]Field{ .shadow_evaluations, .shadow_disagreements, .shadow_violations }) |f| line.values[@backingInt(f)].store(0, .monotonic);
            for (@backingInt(Field.control_units)..field_count) |f| line.values[f].store(0, .monotonic);
        }
    }

    /// Whether this call is one of every `every` calls on this thread's
    /// stripe. Each stripe samples evenly, so the sampled calls are a fair
    /// share of every thread's calls.
    pub fn sample(c: *Counters, every: u32) bool {
        if (every <= 1) return true;
        const n = c.stripes[stripe.index()].values[@backingInt(Field.ticks)].fetchAdd(1, .monotonic);
        return n % every == 0;
    }

    fn bump(c: *Counters, f: Field) void {
        _ = c.stripes[stripe.index()].values[@backingInt(f)].fetchAdd(1, .monotonic);
    }
};

pub const Hook = struct {
    def: Definition,
    default: Program,
    rules: []Program,
    counters: Counters = .{},

    pub const InitError = error{InvalidHookDefinition} || Allocator.Error;

    /// Compiles the default policy and rules. A definition whose default does
    /// not compile or fails its own rules is a programming error, reported
    /// through `diag`.
    pub fn init(gpa: Allocator, def: Definition, diag: *lang.Diagnostic) InitError!Hook {
        var default = lang.compile(gpa, def.schema, .policy, def.default_policy, diag) catch |err| switch (err) {
            error.OutOfMemory => return error.OutOfMemory,
            else => return error.InvalidHookDefinition,
        };
        errdefer default.deinit(gpa);
        if (def.rules.len > checker.max_rules) {
            diag.set(0, "hook {s} declares too many rules", .{def.name});
            return error.InvalidHookDefinition;
        }
        const rules = try gpa.alloc(Program, def.rules.len);
        var compiled: usize = 0;
        errdefer {
            for (rules[0..compiled]) |*r| r.deinit(gpa);
            gpa.free(rules);
        }
        for (def.rules, rules) |r, *slot| {
            slot.* = lang.compile(gpa, def.schema, .rule, r.source, diag) catch |err| switch (err) {
                error.OutOfMemory => return error.OutOfMemory,
                else => return error.InvalidHookDefinition,
            };
            compiled += 1;
        }
        return .{ .def = def, .default = default, .rules = rules };
    }

    pub fn deinit(h: *Hook, gpa: Allocator) void {
        h.default.deinit(gpa);
        for (h.rules) |*r| r.deinit(gpa);
        gpa.free(h.rules);
        h.* = undefined;
    }

    pub fn schema(h: *const Hook) *const Schema {
        return h.def.schema;
    }

    pub fn compilePolicy(h: *const Hook, gpa: Allocator, source: []const u8, diag: *lang.Diagnostic) lang.CompileError!Program {
        return lang.compile(gpa, h.def.schema, .policy, source, diag);
    }

    /// Compiles extra project rules against this hook's schema.
    pub fn compileRule(h: *const Hook, gpa: Allocator, source: []const u8, diag: *lang.Diagnostic) lang.CompileError!Program {
        return lang.compile(gpa, h.def.schema, .rule, source, diag);
    }

    /// Checks a policy against the built-in rules plus `extra` project rules.
    pub fn check(h: *const Hook, gpa: Allocator, policy: *const Program, extra: []const Program, options: checker.Options) Allocator.Error!checker.Result {
        if (extra.len == 0) return checker.check(gpa, policy, h.rules, options);
        const all = try gpa.alloc(Program, h.rules.len + extra.len);
        defer gpa.free(all);
        @memcpy(all[0..h.rules.len], h.rules);
        @memcpy(all[h.rules.len..], extra);
        return checker.check(gpa, policy, all, options);
    }

    /// Name of rule `index` in the combined list used by `check`.
    pub fn ruleName(h: *const Hook, index: ?u16, extra_names: []const []const u8) []const u8 {
        const i = index orelse return "output_range";
        if (i < h.def.rules.len) return h.def.rules[i].name;
        const j = i - h.def.rules.len;
        return if (j < extra_names.len) extra_names[j] else "project_rule";
    }

    fn satisfies(h: *const Hook, input: []const Value, out: Value, extra: []const Program) bool {
        const s = h.def.schema;
        if (out < s.outputLo() or out > s.outputHi()) return false;
        for (h.rules) |*r| if (r.eval(input, out) == 0) return false;
        for (extra) |*r| if (r.eval(input, out) == 0) return false;
        return true;
    }

    /// Decides for one input. `active` and `shadow` must be compiled against
    /// this hook's schema. Rules are enforced on every policy output; the
    /// default decides when the policy breaks one. `shadow` is evaluated for
    /// comparison only.
    pub fn decide(h: *Hook, input: []const Value, active: ?*const Program, shadow: ?*const Program, extra: []const Program) Decision {
        return h.decideCounting(&h.counters, input, active, shadow, extra);
    }

    /// Like `decide`, counting into `counters` (a scoped policy's own).
    pub fn decideCounting(h: *Hook, counters: *Counters, input: []const Value, active: ?*const Program, shadow: ?*const Program, extra: []const Program) Decision {
        return h.decideArm(counters, input, active, shadow, extra, .control);
    }

    /// Like `decideCounting`; on the canary arm the shadow policy decides
    /// when it keeps every rule, and the active policy or the default
    /// otherwise. Disagreements compare the shadow policy with what the
    /// control would have decided, on either arm.
    pub fn decideArm(h: *Hook, counters: *Counters, input: []const Value, active: ?*const Program, shadow: ?*const Program, extra: []const Program, arm: Arm) Decision {
        counters.bump(.decisions);
        var decision: Decision = undefined;
        decided: {
            if (active) |p| {
                std.debug.assert(p.schema == h.def.schema);
                const v = p.eval(input, 0);
                if (h.satisfies(input, v, extra)) {
                    counters.bump(.policy_decisions);
                    decision = .{ .value = v, .source = .policy };
                    break :decided;
                }
                counters.bump(.violations);
                decision = .{ .value = h.default.eval(input, 0), .source = .fallback_violation };
            } else {
                decision = .{ .value = h.default.eval(input, 0), .source = .default };
            }
            // The default is checked when the hook is defined; a runtime
            // violation is a checker or definition bug worth counting.
            if (!h.satisfies(input, decision.value, extra)) counters.bump(.default_violations);
        }
        if (shadow) |p| {
            std.debug.assert(p.schema == h.def.schema);
            counters.bump(.shadow_evaluations);
            const v = p.eval(input, 0);
            const keeps = h.satisfies(input, v, extra);
            if (!keeps) counters.bump(.shadow_violations);
            if (v != decision.value) counters.bump(.shadow_disagreements);
            if (arm == .canary and keeps) return .{ .value = v, .source = .canary };
        }
        return decision;
    }
};

// ---------------------------------------------------------------- typed schemas

/// Derives a hook schema from Zig types.
///
/// `Input` is a struct. Its scalar fields are read as `s.<name>`; a nested
/// struct field `item` contributes `item.<name>` fields. Supported field types
/// are integers, `bool`, and enums. Every integer field needs an inclusive
/// range in a `pub const ranges` declaration of the struct that holds it:
/// `pub const ranges = .{ .ctx_tokens = .{ 0, 1_000_000 } };`.
///
/// `Output` is an enum, `bool`, or `i64` with `output_range`.
pub fn Typed(comptime Input: type, comptime Output: type, comptime output_range: [2]Value) type {
    return struct {
        pub const field_count = countFields(Input);
        const enum_types = collectEnums(Input, Output);
        const enum_list = buildEnumTypes(enum_types);
        const field_list = buildFields(Input, enum_types);

        pub const schema: Schema = .{
            .enums = &enum_list,
            .fields = &field_list,
            .output = typeOf(Output, enum_types),
            .output_min = if (Output == i64) output_range[0] else 0,
            .output_max = if (Output == i64) output_range[1] else 0,
        };

        pub fn encode(input: Input) [field_count]Value {
            var out: [field_count]Value = undefined;
            var i: usize = 0;
            inline for (comptime fieldsOf(Input)) |f| {
                const v = @field(input, f.name);
                if (@typeInfo(f.type) == .@"struct") {
                    inline for (comptime fieldsOf(f.type)) |inner| {
                        out[i] = encodeScalar(inner.type, @field(v, inner.name), rangeOf(f.type, inner.name));
                        i += 1;
                    }
                } else {
                    out[i] = encodeScalar(f.type, v, rangeOf(Input, f.name));
                    i += 1;
                }
            }
            return out;
        }

        pub fn decode(v: Value) Output {
            return switch (@typeInfo(Output)) {
                .bool => v != 0,
                .@"enum" => blk: {
                    const fields = comptime fieldsOf(Output);
                    inline for (fields, 0..) |f, idx| {
                        if (v == idx) break :blk @fromBackingInt(@intCast(f.value));
                    }
                    unreachable;
                },
                else => v,
            };
        }

        pub fn encodeOutput(o: Output) Value {
            return encodeScalar(Output, o, .{ std.math.minInt(i64), std.math.maxInt(i64) });
        }
    };
}

fn rangeOf(comptime T: type, comptime name: []const u8) [2]Value {
    if (@hasDecl(T, "ranges") and @hasField(@TypeOf(T.ranges), name)) {
        const r = @field(T.ranges, name);
        return .{ r[0], r[1] };
    }
    return .{ 0, 0 };
}

/// Clamps integers into their declared range, so the policy only ever sees
/// inputs the checker covered.
fn encodeScalar(comptime T: type, v: T, comptime range: [2]Value) Value {
    return switch (@typeInfo(T)) {
        .bool => @intFromBool(v),
        .@"enum" => blk: {
            inline for (comptime fieldsOf(T), 0..) |f, idx| {
                if (@backingInt(v) == f.value) break :blk idx;
            }
            unreachable;
        },
        .int => blk: {
            const wide: i128 = v;
            break :blk @intCast(std.math.clamp(wide, range[0], range[1]));
        },
        else => @compileError("unsupported policy field type " ++ @typeName(T)),
    };
}

fn countFields(comptime Input: type) usize {
    var n: usize = 0;
    for (fieldsOf(Input)) |f| {
        n += if (@typeInfo(f.type) == .@"struct") fieldsOf(f.type).len else 1;
    }
    return n;
}

const EnumSet = struct { types: [16]type, len: usize };

fn collectEnums(comptime Input: type, comptime Output: type) EnumSet {
    comptime {
        var set: EnumSet = .{ .types = undefined, .len = 0 };
        if (@typeInfo(Output) == .@"enum") addEnum(&set, Output);
        for (fieldsOf(Input)) |f| {
            if (@typeInfo(f.type) == .@"struct") {
                for (fieldsOf(f.type)) |inner| if (@typeInfo(inner.type) == .@"enum") addEnum(&set, inner.type);
            } else if (@typeInfo(f.type) == .@"enum") addEnum(&set, f.type);
        }
        return set;
    }
}

fn addEnum(comptime set: *EnumSet, comptime T: type) void {
    for (set.types[0..set.len]) |t| if (t == T) return;
    set.types[set.len] = T;
    set.len += 1;
}

fn enumId(comptime set: EnumSet, comptime T: type) u8 {
    for (set.types[0..set.len], 0..) |t, i| if (t == T) return i;
    unreachable;
}

fn shortName(comptime T: type) []const u8 {
    const full = @typeName(T);
    const dot = std.mem.lastIndexOfScalar(u8, full, '.') orelse return full;
    return full[dot + 1 ..];
}

fn buildEnumTypes(comptime set: EnumSet) [set.len]lang.EnumType {
    comptime {
        var out: [set.len]lang.EnumType = undefined;
        for (set.types[0..set.len], 0..) |T, i| {
            const fields = fieldsOf(T);
            var names: [fields.len][]const u8 = undefined;
            for (fields, 0..) |f, j| names[j] = f.name;
            const final = names;
            out[i] = .{ .name = shortName(T), .values = &final };
        }
        return out;
    }
}

fn typeOf(comptime T: type, comptime set: EnumSet) lang.Type {
    return switch (@typeInfo(T)) {
        .bool => lang.Type.boolean,
        .@"enum" => lang.Type.enumeration(enumId(set, T)),
        .int => lang.Type.int,
        else => @compileError("unsupported policy type " ++ @typeName(T)),
    };
}

fn scalarField(comptime Holder: type, comptime scope: []const u8, comptime f: FieldInfo, comptime set: EnumSet) lang.Field {
    const t = typeOf(f.type, set);
    if (t.kind == .int and !(@hasDecl(Holder, "ranges") and @hasField(@TypeOf(Holder.ranges), f.name)))
        @compileError("integer policy field '" ++ f.name ++ "' needs a range in " ++ @typeName(Holder) ++ ".ranges");
    const r = rangeOf(Holder, f.name);
    return .{ .scope = scope, .name = f.name, .ty = t, .min = r[0], .max = r[1] };
}

fn buildFields(comptime Input: type, comptime set: EnumSet) [countFields(Input)]lang.Field {
    comptime {
        var out: [countFields(Input)]lang.Field = undefined;
        var i: usize = 0;
        for (fieldsOf(Input)) |f| {
            if (@typeInfo(f.type) == .@"struct") {
                for (fieldsOf(f.type)) |inner| {
                    out[i] = scalarField(f.type, f.name, inner, set);
                    i += 1;
                }
            } else {
                out[i] = scalarField(Input, "s", f, set);
                i += 1;
            }
        }
        return out;
    }
}

// ---------------------------------------------------------------- tests

const testing = std.testing;

const Action = enum { keep, summarize, drop };
const Kind = enum { turn, exchange };
const UnitInput = struct {
    utilization_pct: u32,
    mode_strict: bool,
    unit: struct {
        age: u32,
        kind: Kind,
        pinned: bool,

        pub const ranges = .{ .age = .{ 0, 4096 } };
    },

    pub const ranges = .{ .utilization_pct = .{ 0, 1000 } };
};
const UnitHook = Typed(UnitInput, Action, .{ 0, 0 });

test "policy runtime derives schemas from Zig types" {
    const s = &UnitHook.schema;
    try testing.expectEqual(@as(usize, 5), s.fields.len);
    try testing.expectEqualStrings("unit", s.fields[2].scope);
    try testing.expectEqualStrings("age", s.fields[2].name);
    try testing.expectEqual(@as(Value, 4096), s.fields[2].max);
    try testing.expectEqualStrings("Action", s.enums[s.output.enum_id].name);
    const encoded = UnitHook.encode(.{ .utilization_pct = 5000, .mode_strict = true, .unit = .{ .age = 3, .kind = .exchange, .pinned = false } });
    // Out-of-range integers clamp to the declared range.
    try testing.expectEqualSlices(Value, &.{ 1000, 1, 3, 1, 0 }, &encoded);
    try testing.expectEqual(Action.drop, UnitHook.decode(2));
}

test "policy runtime enforces rules and falls back to the default" {
    var diag: lang.Diagnostic = .{};
    var hook = try Hook.init(testing.allocator, .{
        .name = "unit_action",
        .schema = &UnitHook.schema,
        .default_policy = "if unit.pinned then keep else summarize",
        .rules = &.{.{ .name = "pinned_kept", .source = "unit.pinned => out == keep" }},
    }, &diag);
    defer hook.deinit(testing.allocator);

    var bad = try hook.compilePolicy(testing.allocator, "if unit.age > 2 then drop else keep", &diag);
    defer bad.deinit(testing.allocator);
    var good = try hook.compilePolicy(testing.allocator, "if unit.pinned or unit.age < 2 then keep else drop", &diag);
    defer good.deinit(testing.allocator);

    // The checker rejects the bad policy and names the rule.
    const result = try hook.check(testing.allocator, &bad, &.{}, .{});
    try testing.expect(result.outcome == .violated);
    try testing.expectEqualStrings("pinned_kept", hook.ruleName(result.outcome.violated.rule, &.{}));
    try testing.expect((try hook.check(testing.allocator, &good, &.{}, .{})).ok());

    const pinned_old = UnitHook.encode(.{ .utilization_pct = 90, .mode_strict = false, .unit = .{ .age = 9, .kind = .turn, .pinned = true } });
    const plain_old = UnitHook.encode(.{ .utilization_pct = 90, .mode_strict = false, .unit = .{ .age = 9, .kind = .turn, .pinned = false } });

    // Even if installed unchecked, the runtime never lets the bad policy drop a pinned unit.
    const d1 = hook.decide(&pinned_old, &bad, null, &.{});
    try testing.expectEqual(Source.fallback_violation, d1.source);
    try testing.expectEqual(Action.keep, UnitHook.decode(d1.value));
    const d2 = hook.decide(&plain_old, &bad, null, &.{});
    try testing.expectEqual(Source.policy, d2.source);
    try testing.expectEqual(Action.drop, UnitHook.decode(d2.value));

    // Shadow evaluation counts disagreements without acting.
    const d3 = hook.decide(&plain_old, null, &good, &.{});
    try testing.expectEqual(Source.default, d3.source);
    try testing.expectEqual(Action.summarize, UnitHook.decode(d3.value));
    const snap = hook.counters.snapshot();
    try testing.expectEqual(@as(u64, 3), snap.decisions);
    try testing.expectEqual(@as(u64, 1), snap.violations);
    try testing.expectEqual(@as(u64, 1), snap.shadow_disagreements);
    try testing.expectEqual(@as(u64, 0), snap.default_violations);
}

test "policy runtime rejects definitions whose default does not compile" {
    var diag: lang.Diagnostic = .{};
    try testing.expectError(error.InvalidHookDefinition, Hook.init(testing.allocator, .{
        .name = "broken",
        .schema = &UnitHook.schema,
        .default_policy = "unit.age",
    }, &diag));
}

const FieldInfo = struct { name: [:0]const u8, type: type, value: comptime_int };

fn fieldsOf(comptime T: type) []const FieldInfo {
    comptime {
        switch (@typeInfo(T)) {
            .@"struct" => |s| {
                var out: [s.field_names.len]FieldInfo = undefined;
                for (s.field_names, s.field_types, 0..) |n, t, i| out[i] = .{ .name = n, .type = t, .value = 0 };
                const final = out;
                return &final;
            },
            .@"enum" => |e| {
                var out: [e.field_names.len]FieldInfo = undefined;
                for (e.field_names, e.field_values, 0..) |n, v, i| out[i] = .{ .name = n, .type = void, .value = v };
                const final = out;
                return &final;
            },
            else => @compileError("expected a struct or enum"),
        }
    }
}
