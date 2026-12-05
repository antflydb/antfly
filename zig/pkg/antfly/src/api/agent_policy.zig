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

//! Server binding of the policy hook registry to agent mechanisms.
//!
//! One process-wide registry holds installed policies (see
//! `zig/POLICY_HOOKS.md`). Agent requests may also carry request-scoped
//! policies, which are checked once and cached by source.
const std = @import("std");
const api = @import("antfly_metadata_openapi");
const policy = @import("antfly_local_sources").policy;
const preparation = @import("antfly_generating").context_management.preparation;
const agent_usage = @import("agent_usage.zig");

/// What a mechanism knows about a decision, for table and agent policies.
pub const Context = policy.registry.Context;

/// The agent kinds a ledger chain runs under, innermost first, as table
/// and agent policies match them.
pub const Agents = struct {
    names: [max][]const u8 = undefined,
    len: usize = 0,
    /// The root run's experiment unit and the experiments it joined.
    unit: u64 = 0,
    experiments: ?*policy.registry.Experiments = null,

    const max = 8;

    pub fn of(ledger: ?*const agent_usage.Ledger) Agents {
        var out: Agents = .{};
        var next = ledger;
        while (next) |l| : (next = l.parent) {
            if (l.parent == null and l.unit != 0) {
                out.unit = l.unit;
                // The experiments are guarded by their own lock.
                out.experiments = @constCast(&l.experiments);
            }
            if (out.len == max) continue;
            out.names[out.len] = @tagName(l.agent);
            out.len += 1;
        }
        return out;
    }

    pub fn context(self: *const Agents) Context {
        return .{ .agents = self.names[0..self.len], .unit = self.unit, .experiments = self.experiments };
    }
};

pub const Registry = policy.Registry;

/// Extension policies this node refused at its last extension sync, shown
/// per hook in the listing (see `extension_policies.zig`).
pub const Refusals = struct {
    lock: std.atomic.Mutex = .unlocked,
    arena: ?std.heap.ArenaAllocator = null,
    items: []const Refusal = &.{},

    pub const Refusal = struct { hook: []const u8, extension: []const u8, policy: []const u8, message: []const u8 };
    pub const max = 64;

    /// Replaces the list; strings are copied.
    pub fn set(self: *Refusals, refusals: []const Refusal) void {
        var arena = std.heap.ArenaAllocator.init(std.heap.page_allocator);
        const a = arena.allocator();
        const n = @min(refusals.len, max);
        const copy = a.alloc(Refusal, n) catch {
            arena.deinit();
            return;
        };
        for (refusals[0..n], copy) |r, *d| d.* = .{
            .hook = a.dupe(u8, r.hook) catch "",
            .extension = a.dupe(u8, r.extension) catch "",
            .policy = a.dupe(u8, r.policy) catch "",
            .message = a.dupe(u8, r.message) catch "",
        };
        while (!self.lock.tryLock()) std.atomic.spinLoopHint();
        const previous = self.arena;
        self.arena = arena;
        self.items = copy;
        self.lock.unlock();
        if (previous) |p| {
            var old = p;
            old.deinit();
        }
    }

    pub fn forHook(self: *Refusals, arena: std.mem.Allocator, hook: []const u8) ![]const Refusal {
        while (!self.lock.tryLock()) std.atomic.spinLoopHint();
        defer self.lock.unlock();
        var out: std.ArrayList(Refusal) = .empty;
        for (self.items) |r| if (std.mem.eql(u8, r.hook, hook)) try out.append(arena, .{
            .hook = try arena.dupe(u8, r.hook),
            .extension = try arena.dupe(u8, r.extension),
            .policy = try arena.dupe(u8, r.policy),
            .message = try arena.dupe(u8, r.message),
        });
        return out.items;
    }
};

pub var extension_refusals: Refusals = .{};
pub const Report = policy.registry.Report;
pub const hooks = policy.hooks;

var shared_registry: ?*Registry = null;
var shared_lock: std.atomic.Mutex = .unlocked;

/// The process-wide registry, created on first use. Policies live for the
/// process; persistence and replication belong to the metadata layer.
pub fn registry() error{OutOfMemory}!*Registry {
    if (@atomicLoad(?*Registry, &shared_registry, .acquire)) |r| return r;
    while (!shared_lock.tryLock()) std.atomic.spinLoopHint();
    defer shared_lock.unlock();
    if (shared_registry) |r| return r;
    const gpa = std.heap.page_allocator;
    const r = try gpa.create(Registry);
    r.* = Registry.init(gpa) catch |err| {
        gpa.destroy(r);
        return switch (err) {
            error.OutOfMemory => error.OutOfMemory,
            // Catalog defaults are proven by unit tests; this is unreachable
            // in a correct build.
            else => @panic("policy hook catalog failed to initialize"),
        };
    };
    @atomicStore(?*Registry, &shared_registry, r, .release);
    // Storage mechanisms (the algebraic index) report hook inputs through the
    // engine's observer slot; until a registry exists they report nothing.
    installStorageObserver();
    return r;
}

/// Points the storage engine's observer slot at this registry.
fn installStorageObserver() void {
    @import("antfly_local_sources").storage_policy_observer_install.install(&storage_observer);
}

pub const Verdict = policy.observer.Verdict;

/// Shadow-evaluates a mechanism's report for `hook`. Unknown hooks and inputs
/// of the wrong arity are ignored: reports cross archive boundaries.
pub fn observe(hook: u8, inputs: []const i64) void {
    _ = decideLive(hook, inputs, .{});
}

/// Like `observe`, with table and agent policies that match `ctx`.
pub fn observeIn(hook: u8, inputs: []const i64, ctx: Context) void {
    _ = decideLive(hook, inputs, ctx);
}

/// A live decision for a mechanism that keeps its own unless a policy
/// decides (`Registry.decideLive`). Unknown hooks and inputs of the wrong
/// arity decide nothing: requests cross archive boundaries.
pub fn decideLive(hook: u8, inputs: []const i64, ctx: Context) Verdict {
    if (hook >= hooks.count) return .{};
    const id: hooks.Id = @fromBackingInt(@intCast(hook));
    const reg = registry() catch return .{};
    if (inputs.len != reg.hook(id).def.schema.fields.len) return .{};
    const live = reg.decideLive(id, inputs, ctx);
    return policy.observer.toVerdict(live.value, live.experiment);
}

/// Whether the lake maintenance scheduler runs a stage it is about to plan
/// for `table`: the active `storage.lake_maintenance` policy's decision, or
/// null to run as scheduled.
pub fn decideLakeStage(stage: u8, now_ms: u64, scheduled_ms: u64, interval_ms: u64, failures: u32, table: []const u8) ?hooks.LakeAction {
    const H = hooks.LakeMaintenance;
    const v = decideLive(@backingInt(hooks.Id.storage_lake_maintenance), &H.T.encode(H.input(stage, now_ms, scheduled_ms, interval_ms, failures)), .{ .table = table });
    return if (v.policyValue()) |value| H.T.decode(value) else null;
}

const storage_observer: policy.observer.Observer = .{ .configured = configuredForStorage, .decide = decideFromStorage, .outcome = outcomeFromStorage };

/// Cheap probe for storage mechanisms: false until a policy is installed for
/// the hook, so they skip building inputs. Never creates the registry.
fn configuredForStorage(hook: u8) callconv(.c) bool {
    if (hook >= hooks.count) return false;
    const reg = @atomicLoad(?*Registry, &shared_registry, .acquire) orelse return false;
    return reg.configured(@fromBackingInt(@intCast(hook)));
}

fn decideFromStorage(hook: u8, inputs: [*]const i64, len: usize, unit: u64, out: *Verdict) callconv(.c) void {
    out.* = decideLive(hook, inputs[0..len], .{ .unit = unit });
}

fn outcomeFromStorage(verdict: *const Verdict, o: *const policy.observer.OutcomeC) callconv(.c) void {
    recordOutcome(verdict.*, .{ .latency_us = o.latency_us, .cost_micro_usd = o.cost_micro_usd, .tokens = o.tokens, .quality_loss = o.quality_loss, .failed = o.failed });
}

/// Records an experiment unit's outcome for a verdict that joined one.
pub fn recordOutcome(verdict: Verdict, o: policy.registry.Outcome) void {
    const e = policy.observer.experimentOf(&verdict) orelse return;
    e.record(o);
}

fn OutputOf(comptime H: type) type {
    return @typeInfo(@TypeOf(H.T.decode)).@"fn".return_type.?;
}

/// Decides with the installed policy for hook `H` (one of `hooks.*`), or
/// returns null when none is installed so the mechanism keeps its own
/// default path untouched. Table and agent policies that match `ctx` take
/// precedence over cluster ones.
pub fn installed(comptime H: type, id: hooks.Id, input: H.Input, ctx: Context) ?OutputOf(H) {
    const reg = registry() catch return null;
    if (!reg.configured(id)) return null;
    const encoded = H.T.encode(input);
    return H.T.decode(reg.decideIn(id, &encoded, null, ctx).value);
}

/// Clamps a count into a policy input's u32 range.
pub fn clampU32(v: anytype) u32 {
    return @intCast(std.math.clamp(v, 0, std.math.maxInt(u32)));
}

/// `part` as a percentage of `whole`, saturating; 0 for an empty whole.
pub fn pctOf(part: anytype, whole: anytype) u32 {
    const p: u128 = @intCast(@max(part, 0));
    const w: u128 = @intCast(@max(whole, 0));
    if (w == 0) return 0;
    return @intCast(@min(p * 100 / w, std.math.maxInt(u32)));
}

/// Policy hooks for one context preparation. Holds references to the
/// request-scoped policies it decided with; call `deinit` afterwards.
pub const ContextHooks = struct {
    reg: *Registry,
    /// Agent kinds preparing the context, for agent policies. Borrowed.
    ctx: Context = .{},
    target: ?policy.registry.Checked = null,
    unit: ?policy.registry.Checked = null,
    /// The failed check for an invalid request policy.
    report: Report = .{},

    /// Returns null when no request policy is given and no policy is
    /// installed, so the default path is unchanged.
    pub fn init(config: api.AgentContextManagement, ctx: Context, out: *ContextHooks) error{ OutOfMemory, InvalidContextPolicy }!bool {
        const reg = try registry();
        out.* = .{ .reg = reg, .ctx = ctx };
        const requested = config.policies orelse api.AgentContextPolicies{};
        errdefer out.deinit();
        if (requested.compaction_target) |source| {
            out.target = (try reg.checkedPolicy(.agent_compaction_target, source, &out.report)) orelse return error.InvalidContextPolicy;
        }
        if (requested.unit_action) |source| {
            out.unit = (try reg.checkedPolicy(.agent_unit_action, source, &out.report)) orelse return error.InvalidContextPolicy;
        }
        return out.target != null or out.unit != null or
            reg.configured(.agent_compaction_target) or reg.configured(.agent_unit_action);
    }

    pub fn deinit(self: *ContextHooks) void {
        if (self.target) |c| c.release(self.reg);
        if (self.unit) |c| c.release(self.reg);
        self.target = null;
        self.unit = null;
    }

    pub fn hooksValue(self: *ContextHooks) preparation.Hooks {
        return .{ .ptr = self, .target_pct_fn = targetPct, .unit_action_fn = unitAction };
    }

    fn targetPct(raw: *anyopaque, input: preparation.TargetInput) u32 {
        const self: *ContextHooks = @ptrCast(@alignCast(raw));
        const T = hooks.CompactionTarget.T;
        const encoded = T.encode(.{
            .utilization_pct = input.utilization_pct,
            .growth_pct = input.growth_pct,
            .messages_since_compaction = input.messages_since_compaction,
            .compactable_units = input.compactable_units,
        });
        const d = self.reg.decideIn(.agent_compaction_target, &encoded, if (self.target) |c| c.program() else null, self.ctx);
        return @intCast(std.math.clamp(d.value, 25, 100));
    }

    fn unitAction(raw: *anyopaque, input: preparation.UnitInput) preparation.UnitAction {
        const self: *ContextHooks = @ptrCast(@alignCast(raw));
        const T = hooks.ContextUnitAction.T;
        const encoded = T.encode(.{
            .mode = if (input.mode == .window) .window else .compact,
            .utilization_pct = input.utilization_pct,
            .unit = .{
                .age = input.age,
                .messages = input.messages,
                .kbytes = input.kbytes,
                .is_turn = input.is_turn,
                .has_tool_results = input.has_tool_results,
            },
        });
        const d = self.reg.decideIn(.agent_unit_action, &encoded, if (self.unit) |c| c.program() else null, self.ctx);
        return switch (T.decode(d.value)) {
            .reduce => .reduce,
            .skip => .skip,
        };
    }
};

/// Per-hook decision and shadow counters in Prometheus text format. Hooks
/// are listed whether or not a policy is installed, so dashboards see zeros.
pub fn appendMetrics(writer: *std.Io.Writer) !void {
    const prom = @import("../common/health_server.zig");
    const reg = try registry();
    const families = [_]struct { name: []const u8, help: []const u8, field: []const u8 }{
        .{ .name = "antfly_policy_decisions_total", .help = "Hook evaluations", .field = "decisions" },
        .{ .name = "antfly_policy_active_decisions_total", .help = "Decisions made by an installed active policy", .field = "policy_decisions" },
        .{ .name = "antfly_policy_violations_total", .help = "Active policy outputs that broke a rule at run time; the default decided", .field = "violations" },
        .{ .name = "antfly_policy_default_violations_total", .help = "Default policy outputs that broke a rule at run time (a checker or definition bug)", .field = "default_violations" },
        .{ .name = "antfly_policy_shadow_evaluations_total", .help = "Shadow policy evaluations", .field = "shadow_evaluations" },
        .{ .name = "antfly_policy_shadow_disagreements_total", .help = "Shadow policy outputs that differed from the decision", .field = "shadow_disagreements" },
        .{ .name = "antfly_policy_shadow_violations_total", .help = "Shadow policy outputs that broke a rule", .field = "shadow_violations" },
    };
    var snaps: [hooks.count]policy.runtime.Counters.Snapshot = undefined;
    for (std.enums.values(hooks.Id), &snaps) |id, *snap| snap.* = reg.hook(id).counters.snapshot();
    inline for (families) |family| {
        try prom.appendPromMetricHeader(writer, family.name, "counter", family.help);
        for (std.enums.values(hooks.Id), snaps) |id, snap| {
            try prom.appendPromSampleLabeled(writer, family.name, &.{
                .{ .name = "hook", .value = hooks.definition(id).name },
            }, @field(snap, family.field));
        }
    }
    // Table, agent and extension installations count in their own slots.
    var arena_impl = std.heap.ArenaAllocator.init(std.heap.page_allocator);
    defer arena_impl.deinit();
    const arena = arena_impl.allocator();
    const series = try scopedSeries(arena, reg);
    inline for (families) |family| {
        const name = "antfly_policy_scoped_" ++ family.name["antfly_policy_".len..];
        try prom.appendPromMetricHeader(writer, name, "counter", family.help ++ " (table, agent and extension policies)");
        for (series) |entry| {
            try prom.appendPromSampleLabeled(writer, name, &.{
                .{ .name = "hook", .value = hooks.definition(entry.id).name },
                .{ .name = "scope", .value = entry.scope },
                .{ .name = "name", .value = entry.name },
                .{ .name = "origin", .value = @tagName(entry.origin) },
                .{ .name = "extension", .value = entry.extension },
            }, @field(entry.counters, family.field));
        }
    }
}

/// Bound on scoped series per counter family. Operator installations get
/// their own series up to it; an extension's installations of one hook share
/// one series (`scope="any"`); what does not fit folds into one `other`
/// series per hook. The policy API lists every installation.
pub const max_scoped_metric_series = 256;

const Series = struct {
    id: hooks.Id,
    scope: []const u8,
    name: []const u8,
    origin: policy.registry.Origin,
    extension: []const u8,
    counters: policy.runtime.Counters.Snapshot,
};

fn scopedSeries(arena: std.mem.Allocator, reg: *Registry) ![]const Series {
    var out: std.ArrayList(Series) = .empty;
    for (std.enums.values(hooks.Id)) |id| {
        for (try reg.scopedInfo(arena, id)) |entry| {
            const folded_extension = entry.scope.origin == .extension;
            var key: Series = .{
                .id = id,
                .scope = if (folded_extension) "any" else @tagName(entry.scope.kind),
                .name = if (folded_extension) "" else entry.scope.name,
                .origin = entry.scope.origin,
                .extension = entry.scope.extension,
                .counters = entry.counters,
            };
            if (findSeries(out.items, key)) |existing| {
                addCounters(&existing.counters, entry.counters);
                continue;
            }
            if (out.items.len >= max_scoped_metric_series - hooks.count) {
                key = .{ .id = id, .scope = "other", .name = "other", .origin = entry.scope.origin, .extension = "", .counters = entry.counters };
                if (findSeries(out.items, key)) |existing| {
                    addCounters(&existing.counters, entry.counters);
                    continue;
                }
            }
            try out.append(arena, key);
        }
    }
    return out.items;
}

fn findSeries(items: []Series, key: Series) ?*Series {
    for (items) |*s| {
        if (s.id == key.id and s.origin == key.origin and std.mem.eql(u8, s.scope, key.scope) and
            std.mem.eql(u8, s.name, key.name) and std.mem.eql(u8, s.extension, key.extension)) return s;
    }
    return null;
}

fn addCounters(into: *policy.runtime.Counters.Snapshot, from: policy.runtime.Counters.Snapshot) void {
    into.decisions +|= from.decisions;
    into.policy_decisions +|= from.policy_decisions;
    into.violations +|= from.violations;
    into.default_violations +|= from.default_violations;
    into.shadow_evaluations +|= from.shadow_evaluations;
    into.shadow_disagreements +|= from.shadow_disagreements;
    into.shadow_violations +|= from.shadow_violations;
}

test "agent policy scoped metrics fold extension and overflow installations" {
    var reg = try Registry.init(std.testing.allocator);
    defer reg.deinit();
    const id = hooks.Id.agent_stop_check;
    const source = "if s.searches > 0 and s.round >= 5 and s.new_hits == 0 then stop else proceed";
    // Two extension installations of one hook share a series.
    for ([_][]const u8{ "retrieval", "research" }) |agent| {
        try std.testing.expect((try reg.installIn(.{ .kind = .agent, .name = agent, .origin = .extension, .extension = "ext-a" }, id, .shadow, "x", source)).ok());
    }
    // More operator table installations than the series bound.
    var name_buf: [32]u8 = undefined;
    for (0..max_scoped_metric_series + 10) |i| {
        const table = try std.fmt.bufPrint(&name_buf, "t{d}", .{i});
        try std.testing.expect((try reg.installIn(.{ .kind = .table, .name = table }, .storage_split_shard, .shadow, "x", "if s.size_pct > 200 and s.shards_left > 0 then split else keep")).ok());
    }
    var arena_impl = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena_impl.deinit();
    const series = try scopedSeries(arena_impl.allocator(), &reg);
    try std.testing.expect(series.len <= max_scoped_metric_series);
    var extension_series: usize = 0;
    var other: usize = 0;
    for (series) |s| {
        if (s.origin == .extension) extension_series += 1;
        if (std.mem.eql(u8, s.name, "other")) other += 1;
    }
    try std.testing.expectEqual(@as(usize, 1), extension_series);
    try std.testing.expectEqual(@as(usize, 1), other);
}

test "agent policy context hooks are inert without policies" {
    var h: ContextHooks = undefined;
    try std.testing.expect(!try ContextHooks.init(.{ .context_window_tokens = 1000 }, .{}, &h));
    h.deinit();
}

test "agent policy context hooks check request policies once and decide with them" {
    var h: ContextHooks = undefined;
    const config: api.AgentContextManagement = .{ .context_window_tokens = 1000, .policies = .{
        .compaction_target = "if s.utilization_pct >= 85 and s.messages_since_compaction >= 2 then 60 else 100",
        .unit_action = "if unit.age == 0 and unit.has_tool_results then skip else reduce",
    } };
    try std.testing.expect(try ContextHooks.init(config, .{}, &h));
    defer h.deinit();
    const hv = h.hooksValue();
    try std.testing.expectEqual(@as(u32, 60), hv.target_pct_fn.?(hv.ptr, .{ .utilization_pct = 90, .growth_pct = 1000, .messages_since_compaction = 4, .compactable_units = 2 }));
    try std.testing.expectEqual(@as(u32, 100), hv.target_pct_fn.?(hv.ptr, .{ .utilization_pct = 70, .growth_pct = 10, .messages_since_compaction = 4, .compactable_units = 2 }));
    try std.testing.expectEqual(preparation.UnitAction.skip, hv.unit_action_fn.?(hv.ptr, .{ .mode = .compact, .utilization_pct = 120, .age = 0, .messages = 2, .kbytes = 1, .is_turn = false, .has_tool_results = true }));

    var bad: ContextHooks = undefined;
    try std.testing.expectError(error.InvalidContextPolicy, ContextHooks.init(.{ .context_window_tokens = 1000, .policies = .{
        .compaction_target = "if s.messages_since_compaction >= 2 then 30 else 100",
    } }, .{}, &bad));
    try std.testing.expectEqualStrings("no_thrashing", bad.report.rule().?);
}

test "agent policy installed hooks decide only when installed" {
    const reg = try registry();
    const input: hooks.StopCheck.Input = .{ .round = 3, .rounds_left = 2, .searches = 2, .hits = 5, .new_hits = 0, .spend_room_pct = 100 };
    try std.testing.expect(installed(hooks.StopCheck, .agent_stop_check, input, .{}) == null);
    const report = try reg.install(.agent_stop_check, .active, "stall", "if s.searches > 0 and s.new_hits == 0 then stop else proceed");
    try std.testing.expect(report.ok());
    defer _ = reg.uninstall(.agent_stop_check, .active);
    try std.testing.expectEqual(hooks.StopAction.stop, installed(hooks.StopCheck, .agent_stop_check, input, .{}).?);

    // A research policy applies to a retrieval run inside a research run.
    const research: policy.registry.Scope = .{ .kind = .agent, .name = "research" };
    try std.testing.expect((try reg.installIn(research, .agent_stop_check, .active, "patient", "if s.searches > 0 and s.round >= 5 and s.new_hits == 0 then stop else proceed")).ok());
    defer _ = reg.uninstallIn(research, .agent_stop_check, .active);
    var parent: agent_usage.Ledger = .{ .agent = .research };
    var child: agent_usage.Ledger = .{ .agent = .retrieval, .parent = &parent };
    const agents = Agents.of(&child);
    try std.testing.expectEqual(@as(usize, 2), agents.len);
    try std.testing.expectEqualStrings("retrieval", agents.names[0]);
    try std.testing.expectEqual(hooks.StopAction.proceed, installed(hooks.StopCheck, .agent_stop_check, input, agents.context()).?);
    const alone = Agents.of(&.{ .agent = .retrieval });
    try std.testing.expectEqual(hooks.StopAction.stop, installed(hooks.StopCheck, .agent_stop_check, input, alone.context()).?);
    try std.testing.expectEqual(@as(u32, 50), pctOf(@as(usize, 5), @as(i64, 10)));
}

test "agent policy canaries treat each root run as one unit and record its outcome" {
    const reg = try registry();
    const id = hooks.Id.agent_stop_check;
    const eager = "if s.searches > 0 and s.new_hits == 0 then stop else proceed";
    try std.testing.expect((try reg.installWith(.cluster, id, .shadow, "eager", eager, .{ .canary_pct = 50 })).ok());
    defer _ = reg.uninstall(id, .shadow);
    const input: hooks.StopCheck.Input = .{ .round = 3, .rounds_left = 2, .searches = 2, .hits = 5, .new_hits = 0, .spend_room_pct = 100 };
    var stops: u64 = 0;
    for (0..100) |_| {
        var root = agent_usage.Ledger.init(.research, .{}, null);
        var child = agent_usage.Ledger.init(.retrieval, .{}, &root);
        // Every decision of a run, a child agent's included, falls on the
        // same arm.
        const first = installed(hooks.StopCheck, id, input, Agents.of(&root).context()).?;
        const again = installed(hooks.StopCheck, id, input, Agents.of(&child).context()).?;
        try std.testing.expectEqual(first, again);
        if (first == .stop) stops += 1;
        child.finishRun(false); // a child records nothing
        root.finishRun(stops % 7 == 0);
    }
    const c = reg.hook(id).counters.snapshot();
    try std.testing.expectEqual(@as(u64, 100), c.control.units + c.canary.units);
    try std.testing.expectEqual(stops, c.canary.units);
    try std.testing.expect(c.canary.units > 10 and c.control.units > 10);
    // A run without a root ledger is no unit.
    _ = installed(hooks.StopCheck, id, input, .{});
    try std.testing.expectEqual(@as(u64, 100), reg.hook(id).counters.snapshot().control.units + reg.hook(id).counters.snapshot().canary.units);
}

test "agent policy receives storage mechanism reports once a registry exists" {
    const reg = try registry();
    const id: hooks.Id = .storage_materialize;
    const report = try reg.install(id, .shadow, "eager", "if s.progress_pct >= 50 then recommend else observe");
    try std.testing.expect(report.ok());
    defer _ = reg.uninstall(id, .shadow);
    // Count every report here; the hook samples by default.
    reg.setSampleEvery(id, 1);
    defer reg.setSampleEvery(id, hooks.definition(id).sample_every);
    const before = reg.hook(id).counters.snapshot();
    // What the algebraic index reports for a shape seen twice of three.
    const inputs = hooks.Materialize.T.encode(.{ .observations = 2, .progress_pct = 66, .lazy = false });
    try std.testing.expect(policy.observer.wanted(id));
    policy.observer.observe(id, &inputs);
    const after = reg.hook(id).counters.snapshot();
    try std.testing.expectEqual(before.shadow_evaluations + 1, after.shadow_evaluations);
    try std.testing.expectEqual(before.shadow_disagreements + 1, after.shadow_disagreements);
    // Wrong arity from another archive is ignored.
    observe(@backingInt(id), inputs[0..1]);
    try std.testing.expectEqual(after.shadow_evaluations, reg.hook(id).counters.snapshot().shadow_evaluations);

    // An active policy decides for the mechanism; without one it decides
    // nothing and the mechanism keeps its own decision.
    try std.testing.expect(policy.observer.decide(id, &inputs, 0).policyValue() == null);
    try std.testing.expect((try reg.install(id, .active, "eager", "if s.progress_pct >= 50 then recommend else observe")).ok());
    defer _ = reg.uninstall(id, .active);
    const v = policy.observer.decide(id, &inputs, 0);
    try std.testing.expectEqual(@as(?i64, hooks.Materialize.T.encodeOutput(.recommend)), v.policyValue());
    try std.testing.expect(!v.in_experiment);
}

test "agent policy canaries on storage searches record each arm's outcomes" {
    const reg = try registry();
    const id: hooks.Id = .storage_hbc_search_width;
    // Not a canary hook: refused.
    try std.testing.expectEqual(policy.registry.Status.unsupported_canary, (try reg.installWith(.cluster, .storage_materialize, .shadow, "c", "observe", .{ .canary_pct = 10 })).status);
    try std.testing.expectEqual(policy.registry.Status.unsupported_canary, (try reg.installWith(.cluster, id, .shadow, "wide", "200", .{ .canary_pct = 60 })).status);
    try std.testing.expect((try reg.installWith(.cluster, id, .shadow, "wide", "if s.explicit then 100 else 200", .{ .canary_pct = 50 })).ok());
    defer _ = reg.uninstall(id, .shadow);
    const inputs = hooks.HbcSearchWidth.T.encode(hooks.HbcSearchWidth.input(64, false, 10, 5000, false));
    var canary: usize = 0;
    var control: usize = 0;
    for (0..200) |_| {
        const v = policy.observer.decide(id, &inputs, policy.observer.nextUnit());
        try std.testing.expect(v.in_experiment);
        if (v.policyValue()) |pct| {
            try std.testing.expectEqual(@as(i64, 200), pct);
            canary += 1;
            policy.observer.outcome(v, .{ .latency_us = 30, .quality_loss = 10 });
        } else {
            control += 1;
            policy.observer.outcome(v, .{ .latency_us = 10, .quality_loss = 20 });
        }
    }
    try std.testing.expect(canary > 50 and control > 50);
    const c = reg.hook(id).counters.snapshot();
    try std.testing.expectEqual(@as(u64, canary), c.canary.units);
    try std.testing.expectEqual(@as(u64, control), c.control.units);
    try std.testing.expectEqual(@as(u64, 30 * canary), c.canary.latency_us);
    try std.testing.expectEqual(@as(u64, 20 * control), c.control.quality_loss);
    // Searches without a unit stay out of the experiment.
    try std.testing.expect(!policy.observer.decide(id, &inputs, 0).in_experiment);
    // A unit decided before the policy changed records nothing afterwards.
    const stale = policy.observer.decide(id, &inputs, policy.observer.nextUnit());
    try std.testing.expect((try reg.installWith(.cluster, id, .shadow, "wider", "if s.explicit then 100 else 300", .{ .canary_pct = 50 })).ok());
    policy.observer.outcome(stale, .{ .latency_us = 1 });
    try std.testing.expectEqual(@as(u64, 0), reg.hook(id).counters.snapshot().control.units + reg.hook(id).counters.snapshot().canary.units);
}

test "agent policy metrics list every hook" {
    var buf: [64 * 1024]u8 = undefined;
    var writer: std.Io.Writer = .fixed(&buf);
    try appendMetrics(&writer);
    const text = writer.buffered();
    try std.testing.expect(std.mem.indexOf(u8, text, "antfly_policy_shadow_disagreements_total{hook=\"storage.split_shard\"}") != null);
    try std.testing.expect(std.mem.indexOf(u8, text, "antfly_policy_decisions_total{hook=\"agent.stop_check\"}") != null);

    const reg = try registry();
    const research: policy.registry.Scope = .{ .kind = .agent, .name = "research" };
    try std.testing.expect((try reg.installIn(research, .agent_stop_check, .shadow, "late", "if s.searches > 0 and s.round >= 4 and s.new_hits == 0 then stop else proceed")).ok());
    defer _ = reg.uninstallIn(research, .agent_stop_check, .shadow);
    writer = .fixed(&buf);
    try appendMetrics(&writer);
    try std.testing.expect(std.mem.indexOf(u8, writer.buffered(), "antfly_policy_scoped_shadow_evaluations_total{hook=\"agent.stop_check\",scope=\"agent\",name=\"research\",origin=\"operator\",extension=\"\"} 0") != null);
}

test "agent policy counts lake maintenance stages against table and cluster shadows" {
    const reg = try registry();
    const id = hooks.Id.storage_lake_maintenance;
    try std.testing.expect((try reg.install(id, .shadow, "lazy", "if s.overdue_pct < 50 then skip else run")).ok());
    defer _ = reg.uninstall(id, .shadow);
    const events: policy.registry.Scope = .{ .kind = .table, .name = "events" };
    try std.testing.expect((try reg.installIn(events, id, .shadow, "events", "if s.overdue_pct < 10 then skip else run")).ok());
    defer _ = reg.uninstallIn(events, id, .shadow);

    const before = reg.hook(id).counters.snapshot();
    // Due an hour ago on a four-hour interval: 25% overdue.
    const hour = std.time.ms_per_hour;
    try std.testing.expect(decideLakeStage(1, 11 * hour, 10 * hour, 4 * hour, 0, "orders") == null);
    const after = reg.hook(id).counters.snapshot();
    try std.testing.expectEqual(before.shadow_evaluations + 1, after.shadow_evaluations);
    // The cluster shadow skips where the scheduler runs.
    try std.testing.expectEqual(before.shadow_disagreements + 1, after.shadow_disagreements);

    // The events table's own shadow decides for it, and agrees.
    try std.testing.expect(decideLakeStage(1, 11 * hour, 10 * hour, 4 * hour, 0, "events") == null);
    try std.testing.expectEqual(after.shadow_evaluations, reg.hook(id).counters.snapshot().shadow_evaluations);
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const scoped = try reg.scopedInfo(arena.allocator(), id);
    try std.testing.expectEqual(@as(u64, 1), scoped[0].counters.shadow_evaluations);
    try std.testing.expectEqual(@as(u64, 0), scoped[0].counters.shadow_disagreements);

    // Active for the orders table, the policy skips a stage a quarter
    // overdue, and its no_starvation rule runs one a full interval overdue.
    const orders: policy.registry.Scope = .{ .kind = .table, .name = "orders" };
    try std.testing.expect((try reg.installIn(orders, id, .active, "lazy", "if s.overdue_pct < 50 then skip else run")).ok());
    defer _ = reg.uninstallIn(orders, id, .active);
    try std.testing.expectEqual(hooks.LakeAction.skip, decideLakeStage(1, 11 * hour, 10 * hour, 4 * hour, 0, "orders").?);
    try std.testing.expectEqual(hooks.LakeAction.run, decideLakeStage(1, 15 * hour, 10 * hour, 4 * hour, 0, "orders").?);
    try std.testing.expect(decideLakeStage(1, 11 * hour, 10 * hour, 4 * hour, 0, "events") == null);
}
