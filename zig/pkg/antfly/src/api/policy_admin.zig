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

//! Admin operations for policy hooks and query statistics
//! (`/admin/v1/policies/...`, `/admin/v1/stats/queries`). HTTP-free: each
//! operation returns the status and the typed body, so handlers stay thin.
const std = @import("std");
const admin = @import("../admin/mod.zig").openapi;
const agent_policy = @import("agent_policy.zig");
const query_stats = @import("query_stats.zig");
const policy_store = @import("policy_store.zig");
const agent_usage = @import("agent_usage.zig");
const policy = @import("antfly_local_sources").policy;
const hooks = policy.hooks;
const lang = policy.lang;

pub const Result = struct {
    status: u16,
    body: ?admin.PolicyCheckResult = null,
};

pub const max_source_bytes = 16 * 1024;

fn typeName(schema: *const lang.Schema, ty: lang.Type) []const u8 {
    return switch (ty.kind) {
        .int => "int",
        .boolean => "bool",
        .enumeration => schema.enums[ty.enum_id].name,
    };
}

fn field(arena: std.mem.Allocator, schema: *const lang.Schema, name: []const u8, ty: lang.Type, min: i64, max: i64) !admin.PolicyField {
    return .{
        .name = name,
        .type = typeName(schema, ty),
        .min = if (ty.kind == .int) min else null,
        .max = if (ty.kind == .int) max else null,
        .values = if (ty.kind == .enumeration) try arena.dupe([]const u8, schema.enums[ty.enum_id].values) else null,
    };
}

/// Every hook with its schema, rules, installed policies and counters.
pub fn listHooks(arena: std.mem.Allocator) ![]const admin.PolicyHook {
    const reg = try agent_policy.registry();
    const out = try arena.alloc(admin.PolicyHook, hooks.count);
    for (std.enums.values(hooks.Id), out) |id, *hook| {
        const def = hooks.definition(id);
        const schema = def.schema;
        const inputs = try arena.alloc(admin.PolicyField, schema.fields.len);
        for (schema.fields, inputs) |f, *dst| {
            dst.* = try field(arena, schema, try std.fmt.allocPrint(arena, "{s}.{s}", .{ f.scope, f.name }), f.ty, f.min, f.max);
        }
        const info = try reg.info(arena, id);
        var rules: std.ArrayList(admin.PolicyRule) = .empty;
        for (def.rules) |r| try rules.append(arena, .{ .name = r.name, .source = r.source, .description = r.description, .builtin = true });
        for (info.rule_names, info.rule_sources) |name, source| try rules.append(arena, .{ .name = name, .source = source, .builtin = false });
        var scopes: std.ArrayList(admin.PolicyScopeKind) = .empty;
        if (def.scopes.table) try scopes.append(arena, .table);
        if (def.scopes.agent) try scopes.append(arena, .agent);
        var scoped: std.ArrayList(admin.ScopedPolicy) = .empty;
        for (try reg.scopedInfo(arena, id)) |entry| try scoped.append(arena, .{
            .scope = switch (entry.scope.kind) {
                .cluster => .cluster,
                .table => .table,
                .agent => .agent,
            },
            .name = if (entry.scope.name.len > 0) entry.scope.name else null,
            .origin = @tagName(entry.scope.origin),
            .extension = if (entry.scope.extension.len > 0) entry.scope.extension else null,
            .active = installedToApi(entry.active),
            .shadow = installedToApi(entry.shadow),
            .counters = countersToApi(entry.counters),
        });
        hook.* = .{
            .name = def.name,
            .version = def.version,
            .description = def.description,
            .inputs = inputs,
            .output = try field(arena, schema, "out", schema.output, schema.output_min, schema.output_max),
            .default_policy = def.default_policy,
            .shadow_only = def.shadow_only,
            .automatic_promotion = def.automatic_promotion and !def.shadow_only,
            .canary = def.canary and !def.shadow_only,
            .replication_error = try policy_store.shared.replicationError(arena, id),
            .rules = rules.items,
            .active = installedToApi(info.active),
            .shadow = installedToApi(info.shadow),
            .counters = countersToApi(info.counters),
            .scopes = scopes.items,
            .scoped = scoped.items,
            .extension_errors = try extensionErrors(arena, def.name),
        };
    }
    return out;
}

fn extensionErrors(arena: std.mem.Allocator, hook: []const u8) !?[]const admin.ExtensionPolicyError {
    const refused = try agent_policy.extension_refusals.forHook(arena, hook);
    if (refused.len == 0) return null;
    const out = try arena.alloc(admin.ExtensionPolicyError, refused.len);
    for (refused, out) |r, *d| d.* = .{ .extension = r.extension, .policy = r.policy, .message = r.message };
    return out;
}

fn installedToApi(info: ?policy.registry.PolicyInfo) ?admin.InstalledPolicy {
    const p = info orelse return null;
    return .{ .name = p.name, .source = p.source, .canary_pct = if (p.canary_pct > 0) p.canary_pct else null };
}

fn armToApi(t: policy.runtime.Counters.ArmTotals) ?admin.PolicyArmOutcomes {
    if (t.units == 0) return null;
    return .{ .units = t.units, .failures = t.failures, .latency_us = t.latency_us, .cost_micro_usd = t.cost_micro_usd, .tokens = t.tokens, .quality_loss = t.quality_loss };
}

fn countersToApi(c: policy.runtime.Counters.Snapshot) admin.PolicyCounters {
    return .{
        .decisions = c.decisions,
        .policy_decisions = c.policy_decisions,
        .violations = c.violations,
        .default_violations = c.default_violations,
        .shadow_evaluations = c.shadow_evaluations,
        .shadow_disagreements = c.shadow_disagreements,
        .shadow_violations = c.shadow_violations,
        .control = armToApi(c.control),
        .canary = armToApi(c.canary),
    };
}

/// The `table` and `agent` query parameters of a mutation.
pub const ScopeParams = struct {
    table: ?[]const u8 = null,
    agent: ?[]const u8 = null,

    /// The operator scope, or null when both are given or one is empty.
    pub fn scope(p: ScopeParams) ?policy.registry.Scope {
        if (p.table != null and p.agent != null) return null;
        if (p.table) |t| return if (t.len == 0) null else .{ .kind = .table, .name = t };
        if (p.agent) |a| return if (a.len == 0) null else .{ .kind = .agent, .name = a };
        return .cluster;
    }
};

/// Why a policy cannot be installed for `id` at the scope `params` name, or
/// null. Agent names must be agents Antfly runs; table names are checked
/// against `tables` when the caller can list them.
pub fn scopeProblem(id: hooks.Id, params: ScopeParams, tables: ?[]const []const u8) ?[]const u8 {
    const scope = params.scope() orelse return "name a table or an agent, not both, and not empty";
    if (scope.problem(id)) |problem| return problem;
    switch (scope.kind) {
        .cluster => {},
        .agent => if (std.meta.stringToEnum(agent_usage.Agent, scope.name) == null) return "unknown agent: use retrieval, research, query_builder or policy_optimizer",
        .table => if (tables) |names| {
            for (names) |n| if (std.mem.eql(u8, n, scope.name)) break else return "unknown table";
        },
    }
    return null;
}

/// The scope for `id`, or null when malformed or not offered by the hook.
fn scopeFor(id: hooks.Id, params: ScopeParams) ?policy.registry.Scope {
    const scope = params.scope() orelse return null;
    if (scope.problem(id) != null) return null;
    return scope;
}

pub fn reportToApi(arena: std.mem.Allocator, report: *const policy.registry.Report) !admin.PolicyCheckResult {
    return .{
        .status = std.meta.stringToEnum(admin.PolicyCheckStatus, @tagName(report.status)).?,
        .message = if (report.ok()) "proven against every rule" else try arena.dupe(u8, report.message()),
        .offset = if (report.status == .compile_error) report.offset else null,
        .rule = if (report.rule()) |r| try arena.dupe(u8, r) else null,
        .counterexample = if (report.counterexample()) |c| try arena.dupe(u8, c) else null,
        .output = if (report.output()) |o| try arena.dupe(u8, o) else null,
        .layer = if (report.layer) |l| @tagName(l) else null,
        .evaluations = report.stats.evaluations,
    };
}

fn parseSource(arena: std.mem.Allocator, body: []const u8) ?admin.PolicySource {
    const parsed = std.json.parseFromSliceLeaky(admin.PolicySource, arena, body, .{ .ignore_unknown_fields = true }) catch return null;
    if (parsed.source.len == 0 or parsed.source.len > max_source_bytes) return null;
    if (parsed.name) |n| if (n.len > 64) return null;
    if (parsed.canary_pct) |pct| if (pct < 0 or pct > policy.registry.max_canary_pct) return null;
    return parsed;
}

pub fn check(arena: std.mem.Allocator, hook_name: []const u8, body: []const u8) !Result {
    const id = hooks.byName(hook_name) orelse return .{ .status = 404 };
    const source = parseSource(arena, body) orelse return .{ .status = 400 };
    const reg = try agent_policy.registry();
    const report = try reg.check(id, source.source);
    return .{ .status = 200, .body = try reportToApi(arena, &report) };
}

fn modeOf(name: []const u8) ?policy.registry.Mode {
    return std.meta.stringToEnum(policy.registry.Mode, name);
}

/// Status for a mutation sent to a node that does not lead metadata; the
/// handler adds the metadata-not-leader header so clients retry the leader.
pub const not_leader_status: u16 = 503;
/// Another mutation of the same hook committed first. Internal: the handler
/// answers 409 with a retry hint, distinct from promote's shadow-only 409.
pub const conflict_status: u16 = 1409;

/// Runs one registry mutation as a replicated change when policies are
/// replicated (see `policy_store.zig`), or locally otherwise. `op` returns
/// whether it changed the registry and the response for the caller.
/// The registry and store a replicated change applies to: this process's,
/// or a simulated node's.
pub const Target = struct {
    reg: *agent_policy.Registry,
    store: *policy_store.Store,

    pub fn process() !Target {
        return .{ .reg = try agent_policy.registry(), .store = &policy_store.shared };
    }
};

fn mutate(arena: std.mem.Allocator, id: hooks.Id, ctx: anytype, comptime op: fn (@TypeOf(ctx), *agent_policy.Registry) anyerror!MutationOutcome) !Result {
    return mutateOn(try Target.process(), arena, id, ctx, op);
}

fn mutateOn(target: Target, arena: std.mem.Allocator, id: hooks.Id, ctx: anytype, comptime op: fn (@TypeOf(ctx), *agent_policy.Registry) anyerror!MutationOutcome) !Result {
    const reg = target.reg;
    const store = target.store;
    const prepared = switch (try store.prepare(reg, arena, id)) {
        .not_leader => return .{ .status = not_leader_status },
        .local => false,
        .ready => true,
    };
    const outcome = op(ctx, reg) catch |err| {
        if (prepared) store.abort();
        return err;
    };
    if (!prepared) return outcome.result;
    if (!outcome.changed) {
        store.abort();
        return outcome.result;
    }
    const committed = store.commit(reg, arena, id) catch |err| switch (err) {
        error.NotLeader => return .{ .status = not_leader_status },
        else => return err,
    };
    return switch (committed) {
        .committed, .local => outcome.result,
        .conflict => .{ .status = conflict_status },
    };
}

/// Installs a checked policy; replicated to every metadata node when the
/// cluster replicates policies. Used by the HTTP route and the optimizer.
pub fn installPolicy(arena: std.mem.Allocator, id: hooks.Id, mode: policy.registry.Mode, name: []const u8, source: []const u8) !Result {
    return installPolicyIn(arena, .cluster, id, mode, name, source);
}

/// Like `installPolicy`, at an operator table or agent scope.
pub fn installPolicyIn(arena: std.mem.Allocator, scope: policy.registry.Scope, id: hooks.Id, mode: policy.registry.Mode, name: []const u8, source: []const u8) !Result {
    return installPolicyWith(arena, scope, id, mode, name, source, .{});
}

/// Like `installPolicyIn`, with a canary for a shadow policy.
pub fn installPolicyWith(arena: std.mem.Allocator, scope: policy.registry.Scope, id: hooks.Id, mode: policy.registry.Mode, name: []const u8, source: []const u8, options: policy.registry.InstallOptions) !Result {
    const Ctx = struct { arena: std.mem.Allocator, scope: policy.registry.Scope, id: hooks.Id, mode: policy.registry.Mode, name: []const u8, source: []const u8, options: policy.registry.InstallOptions };
    return mutate(arena, id, Ctx{ .arena = arena, .scope = scope, .id = id, .mode = mode, .name = name, .source = source, .options = options }, struct {
        fn op(c: Ctx, reg: *agent_policy.Registry) !MutationOutcome {
            if (!c.scope.isClusterOperator() and !try hasScope(c.arena, reg, c.id, c.scope) and
                try policy_store.scopedCount(c.arena, reg, c.id) >= policy_store.max_scoped_per_hook)
            {
                return .{ .changed = false, .result = .{ .status = 400 } };
            }
            const report = try reg.installWith(c.scope, c.id, c.mode, c.name, c.source, c.options);
            return .{ .changed = report.ok(), .result = .{ .status = if (report.ok()) 200 else 422, .body = try reportToApi(c.arena, &report) } };
        }
    }.op);
}

const MutationOutcome = struct { changed: bool, result: Result };

fn hasScope(arena: std.mem.Allocator, reg: *agent_policy.Registry, id: hooks.Id, scope: policy.registry.Scope) !bool {
    for (try reg.scopedInfo(arena, id)) |entry| {
        if (entry.scope.origin == .operator and entry.scope.kind == scope.kind and std.mem.eql(u8, entry.scope.name, scope.name)) return true;
    }
    return false;
}

pub fn install(arena: std.mem.Allocator, hook_name: []const u8, mode_name: []const u8, body: []const u8, params: ScopeParams, tables: ?[]const []const u8) !Result {
    const id = hooks.byName(hook_name) orelse return .{ .status = 404 };
    const mode = modeOf(mode_name) orelse return .{ .status = 404 };
    const source = parseSource(arena, body) orelse return .{ .status = 400 };
    const scope = params.scope() orelse return .{ .status = 400 };
    if (scope.problem(id) == null) if (scopeProblem(id, params, tables)) |problem| return .{ .status = 400, .body = .{ .status = .unsupported_scope, .message = problem } };
    // A scope the hook does not offer is reported by the registry (422).
    const canary: u8 = @intCast(source.canary_pct orelse 0);
    return installPolicyWith(arena, scope, id, mode, source.name orelse "unnamed", source.source, .{ .canary_pct = canary });
}

pub fn uninstall(arena: std.mem.Allocator, hook_name: []const u8, mode_name: []const u8, params: ScopeParams) !u16 {
    const id = hooks.byName(hook_name) orelse return 404;
    const mode = modeOf(mode_name) orelse return 404;
    const scope = scopeFor(id, params) orelse return 400;
    const Ctx = struct { id: hooks.Id, mode: policy.registry.Mode, scope: policy.registry.Scope };
    const result = try mutate(arena, id, Ctx{ .id = id, .mode = mode, .scope = scope }, struct {
        fn op(c: Ctx, reg: *agent_policy.Registry) !MutationOutcome {
            const removed = reg.uninstallIn(c.scope, c.id, c.mode);
            return .{ .changed = removed, .result = .{ .status = if (removed) 204 else 404 } };
        }
    }.op);
    return result.status;
}

pub fn promote(arena: std.mem.Allocator, hook_name: []const u8, params: ScopeParams) !u16 {
    const id = hooks.byName(hook_name) orelse return 404;
    const scope = scopeFor(id, params) orelse return 400;
    const Ctx = struct { id: hooks.Id, scope: policy.registry.Scope };
    const result = try mutate(arena, id, Ctx{ .id = id, .scope = scope }, struct {
        fn op(c: Ctx, reg: *agent_policy.Registry) !MutationOutcome {
            return switch (reg.promoteIn(c.scope, c.id)) {
                .promoted => .{ .changed = true, .result = .{ .status = 204 } },
                .no_shadow => .{ .changed = false, .result = .{ .status = 404 } },
                .shadow_only => .{ .changed = false, .result = .{ .status = 409 } },
            };
        }
    }.op);
    return result.status;
}

/// What the promotion gate saw: the shadow policy it judged.
pub const Expected = struct { name: []const u8, source: []const u8 };

pub const GateOutcome = enum { done, changed, not_leader, conflict };

/// Promotes, or with `uninstall` removes, the shadow policy at `scope` only
/// if it is still `expected`, through the replicated mutation path.
pub fn gateChange(arena: std.mem.Allocator, id: hooks.Id, scope: policy.registry.Scope, expected: Expected, uninstall_shadow: bool) !GateOutcome {
    return gateChangeOn(try Target.process(), arena, id, scope, expected, uninstall_shadow);
}

pub fn gateChangeOn(target: Target, arena: std.mem.Allocator, id: hooks.Id, scope: policy.registry.Scope, expected: Expected, uninstall_shadow: bool) !GateOutcome {
    const Ctx = struct { arena: std.mem.Allocator, id: hooks.Id, scope: policy.registry.Scope, expected: Expected, uninstall_shadow: bool };
    const result = try mutateOn(target, arena, id, Ctx{ .arena = arena, .id = id, .scope = scope, .expected = expected, .uninstall_shadow = uninstall_shadow }, struct {
        fn op(c: Ctx, reg: *agent_policy.Registry) !MutationOutcome {
            const current = try shadowAt(c.arena, reg, c.id, c.scope);
            const same = if (current) |p| std.mem.eql(u8, p.name, c.expected.name) and std.mem.eql(u8, p.source, c.expected.source) else false;
            if (!same) return .{ .changed = false, .result = .{ .status = 409 } };
            if (c.uninstall_shadow) {
                _ = reg.uninstallIn(c.scope, c.id, .shadow);
                return .{ .changed = true, .result = .{ .status = 204 } };
            }
            return switch (reg.promoteIn(c.scope, c.id)) {
                .promoted => .{ .changed = true, .result = .{ .status = 204 } },
                .no_shadow, .shadow_only => .{ .changed = false, .result = .{ .status = 409 } },
            };
        }
    }.op);
    return switch (result.status) {
        204 => .done,
        not_leader_status => .not_leader,
        conflict_status => .conflict,
        else => .changed,
    };
}

fn shadowAt(arena: std.mem.Allocator, reg: *agent_policy.Registry, id: hooks.Id, scope: policy.registry.Scope) !?policy.registry.PolicyInfo {
    if (scope.isClusterOperator()) return (try reg.info(arena, id)).shadow;
    for (try reg.scopedInfo(arena, id)) |e| {
        if (e.scope.origin == scope.origin and e.scope.kind == scope.kind and std.mem.eql(u8, e.scope.name, scope.name) and
            std.mem.eql(u8, e.scope.extension, scope.extension)) return e.shadow;
    }
    return null;
}

pub fn setRules(arena: std.mem.Allocator, hook_name: []const u8, body: []const u8) !Result {
    const id = hooks.byName(hook_name) orelse return .{ .status = 404 };
    const Body = struct { rules: []const admin.PolicyRule };
    const parsed = std.json.parseFromSliceLeaky(Body, arena, body, .{ .ignore_unknown_fields = true }) catch return .{ .status = 400 };
    if (parsed.rules.len > 32) return .{ .status = 400 };
    const defs = try arena.alloc(policy.runtime.RuleDef, parsed.rules.len);
    for (parsed.rules, defs) |r, *d| {
        if (r.name.len == 0 or r.name.len > 64 or r.source.len == 0 or r.source.len > 4096) return .{ .status = 400 };
        for (hooks.definition(id).rules) |builtin| if (std.mem.eql(u8, builtin.name, r.name)) return .{ .status = 400 };
        d.* = .{ .name = r.name, .source = r.source, .description = r.description orelse "" };
    }
    const Ctx = struct { arena: std.mem.Allocator, id: hooks.Id, defs: []const policy.runtime.RuleDef };
    return mutate(arena, id, Ctx{ .arena = arena, .id = id, .defs = defs }, struct {
        fn op(c: Ctx, reg: *agent_policy.Registry) !MutationOutcome {
            const report = try reg.setRules(c.id, c.defs);
            return .{ .changed = report.ok(), .result = .{ .status = if (report.ok()) 200 else 422, .body = try reportToApi(c.arena, &report) } };
        }
    }.op);
}

pub fn queryStats(arena: std.mem.Allocator, compaction: ?[]const admin.TableCompactionDebt) !admin.QueryStats {
    const snap = try query_stats.shared.snapshot(arena);
    const indexes = try arena.alloc(admin.IndexQueryStats, snap.indexes.len);
    for (snap.indexes, indexes) |x, *o| o.* = .{
        .table = x.table,
        .index = x.index,
        .count = x.count,
        .errors = x.errors,
        .mean_ms = x.mean_ms,
        .p50_ms = x.p50_ms,
        .p95_ms = x.p95_ms,
        .p99_ms = x.p99_ms,
        .recall_samples = x.recall_samples,
        .mean_recall = if (x.mean_recall) |v| .{ .value = v } else .absent,
        .last_recall = if (x.last_recall) |v| .{ .value = v } else .absent,
    };
    const patterns = try arena.alloc(admin.QueryPatternStats, snap.patterns.len);
    for (snap.patterns, patterns) |p, *o| o.* = .{
        .table = p.table,
        .shape = try query_stats.shapeNames(arena, p.shape),
        .count = p.count,
        .errors = p.errors,
        .mean_ms = p.mean_ms,
        .p50_ms = p.p50_ms,
        .p95_ms = p.p95_ms,
        .p99_ms = p.p99_ms,
        .max_ms = p.max_ms,
        .response_bytes = p.response_bytes,
    };
    const slow = try arena.alloc(admin.SlowQuery, snap.slow_queries.len);
    for (snap.slow_queries, slow) |q, *o| o.* = .{
        .table = q.table,
        .shape = try query_stats.shapeNames(arena, q.shape),
        .latency_ms = q.latency_ms,
        .status = q.status,
        .at = q.at_unix_s,
        .request_id = q.request_id,
    };
    return .{
        .patterns = patterns,
        .slow_queries = slow,
        .slow_threshold_ms = snap.slow_threshold_ms,
        .slow_queries_total = snap.slow_queries_total,
        .overflowed = snap.overflowed,
        .indexes = indexes,
        .compaction = compaction,
    };
}

// ---------------------------------------------------------------- tests

const testing = std.testing;

test "policy admin lists hooks with schemas, checks, installs, promotes and sets rules" {
    var arena_impl = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena_impl.deinit();
    const arena = arena_impl.allocator();

    const listed = try listHooks(arena);
    try testing.expectEqual(@as(usize, hooks.count), listed.len);
    try testing.expectEqualStrings("agent.compaction_target", listed[0].name);
    try testing.expectEqualStrings("s.utilization_pct", listed[0].inputs[0].name);
    try testing.expectEqual(@as(?i64, 25), listed[0].output.min);
    try testing.expect(listed[0].rules[0].builtin.?);

    const bad = try check(arena, "agent.compaction_target", "{\"source\":\"if s.messages_since_compaction >= 2 then 30 else 100\"}");
    try testing.expectEqual(@as(u16, 200), bad.status);
    try testing.expectEqual(admin.PolicyCheckStatus.violated, bad.body.?.status);
    try testing.expectEqualStrings("no_thrashing", bad.body.?.rule.?);
    try testing.expect(bad.body.?.counterexample != null);

    try testing.expectEqual(@as(u16, 404), (try check(arena, "nope", "{\"source\":\"1\"}")).status);
    try testing.expectEqual(@as(u16, 400), (try check(arena, "agent.stop_check", "{}")).status);

    const refused = try install(arena, "agent.stop_check", "active", "{\"source\":\"stop\"}", .{}, null);
    try testing.expectEqual(@as(u16, 422), refused.status);

    const shadow = try install(arena, "agent.stop_check", "shadow", "{\"name\":\"stall\",\"source\":\"if s.searches > 0 and s.new_hits == 0 then stop else proceed\"}", .{}, null);
    try testing.expectEqual(@as(u16, 200), shadow.status);
    try testing.expectEqual(@as(u16, 204), try promote(arena, "agent.stop_check", .{}));
    const after = try listHooks(arena);
    const stop_hook = after[@backingInt(hooks.Id.agent_stop_check)];
    try testing.expectEqualStrings("stall", stop_hook.active.?.name);
    try testing.expect(stop_hook.shadow == null);

    // The installed policy stops after two quiet rounds; a project rule that
    // forbids stopping before round 3 conflicts with it.
    const conflict = try setRules(arena, "agent.stop_check", "{\"rules\":[{\"name\":\"min_rounds\",\"source\":\"s.round < 3 => out == proceed\"}]}");
    try testing.expectEqual(@as(u16, 422), conflict.status);
    try testing.expectEqual(admin.PolicyCheckStatus.rule_conflict, conflict.body.?.status);
    try testing.expectEqual(@as(u16, 204), try uninstall(arena, "agent.stop_check", "active", .{}));
    try testing.expectEqual(@as(u16, 404), try uninstall(arena, "agent.stop_check", "active", .{}));
    const accepted = try setRules(arena, "agent.stop_check", "{\"rules\":[{\"name\":\"min_rounds\",\"source\":\"s.round < 3 => out == proceed\"}]}");
    try testing.expectEqual(@as(u16, 200), accepted.status);
    const with_rule = try install(arena, "agent.stop_check", "active", "{\"source\":\"if s.searches > 0 and s.new_hits == 0 then stop else proceed\"}", .{}, null);
    try testing.expectEqual(@as(u16, 422), with_rule.status);
    try testing.expectEqualStrings("min_rounds", with_rule.body.?.rule.?);
    try testing.expectEqual(@as(u16, 200), (try setRules(arena, "agent.stop_check", "{\"rules\":[]}")).status);
    try testing.expectEqual(@as(u16, 400), (try setRules(arena, "agent.stop_check", "{\"rules\":[{\"name\":\"search_first\",\"source\":\"true\"}]}")).status);

    // L0 compaction accepts shadow policies only; other storage hooks run
    // live once promoted by an operator.
    const l0_source = "{\"source\":\"if s.over_soft > 0 or s.over_hard > 0 then compact else wait\"}";
    const active_l0 = try install(arena, "storage.l0_compaction", "active", l0_source, .{}, null);
    try testing.expectEqual(@as(u16, 422), active_l0.status);
    try testing.expectEqual(admin.PolicyCheckStatus.shadow_only, active_l0.body.?.status);
    try testing.expectEqual(@as(u16, 200), (try install(arena, "storage.l0_compaction", "shadow", l0_source, .{}, null)).status);
    try testing.expectEqual(@as(u16, 409), try promote(arena, "storage.l0_compaction", .{}));
    try testing.expect(after[@backingInt(hooks.Id.storage_l0_compaction)].shadow_only.?);
    try testing.expectEqual(@as(u16, 204), try uninstall(arena, "storage.l0_compaction", "shadow", .{}));
    const split_source = "{\"source\":\"if s.size_pct > 80 and s.shards_left > 0 then split else keep\"}";
    try testing.expectEqual(@as(u16, 200), (try install(arena, "storage.split_shard", "shadow", split_source, .{}, null)).status);
    try testing.expectEqual(@as(u16, 204), try promote(arena, "storage.split_shard", .{}));
    try testing.expect(!after[@backingInt(hooks.Id.storage_split_shard)].shadow_only.?);
    try testing.expect(!after[@backingInt(hooks.Id.storage_split_shard)].automatic_promotion.?);
    try testing.expectEqual(@as(u16, 204), try uninstall(arena, "storage.split_shard", "active", .{}));
    // A canary needs a hook that reports outcomes, and shadow mode.
    const canary_split = try install(arena, "storage.split_shard", "shadow", "{\"source\":\"keep\",\"canary_pct\":10}", .{}, null);
    try testing.expectEqual(admin.PolicyCheckStatus.unsupported_canary, canary_split.body.?.status);
    const canary_active = try install(arena, "agent.stop_check", "active", "{\"source\":\"proceed\",\"canary_pct\":10}", .{}, null);
    try testing.expectEqual(admin.PolicyCheckStatus.unsupported_canary, canary_active.body.?.status);
    try testing.expectEqual(@as(u16, 400), (try install(arena, "agent.stop_check", "shadow", "{\"source\":\"proceed\",\"canary_pct\":51}", .{}, null)).status);
    try testing.expectEqual(@as(u16, 200), (try install(arena, "agent.stop_check", "shadow", "{\"name\":\"c\",\"source\":\"proceed\",\"canary_pct\":25}", .{}, null)).status);
    const canaried = try listHooks(arena);
    try testing.expectEqual(@as(?i64, 25), canaried[@backingInt(hooks.Id.agent_stop_check)].shadow.?.canary_pct);
    try testing.expectEqual(@as(u16, 204), try uninstall(arena, "agent.stop_check", "shadow", .{}));
}

test "policy admin renders query statistics" {
    var arena_impl = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena_impl.deinit();
    query_stats.shared.reset();
    defer query_stats.shared.reset();
    const shape = query_stats.shapeOf(testing.allocator, "{\"semantic_search\":\"x\",\"limit\":3}");
    query_stats.shared.record("docs", shape, 2_000_000, 200, 128, "req-9", 42);
    const stats = try queryStats(arena_impl.allocator(), null);
    try testing.expectEqual(@as(usize, 1), stats.patterns.len);
    try testing.expectEqualStrings("semantic_search", stats.patterns[0].shape[0]);
    try testing.expectEqual(@as(usize, 1), stats.slow_queries.len);
    try testing.expectEqualStrings("req-9", stats.slow_queries[0].request_id.?);
}

test "policy admin installs, lists, promotes and removes table and agent policies" {
    var arena_impl = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena_impl.deinit();
    const arena = arena_impl.allocator();
    const split_source = "{\"source\":\"if s.size_pct > 80 and s.shards_left > 0 then split else keep\"}";
    // Scoped installs: agent hooks take agent policies, storage hooks table ones.
    const research = ScopeParams{ .agent = "research" };
    const agent_policy_body = "{\"name\":\"r\",\"source\":\"if s.searches > 0 and s.round >= 3 and s.new_hits == 0 then stop else proceed\"}";
    try testing.expectEqual(@as(u16, 400), (try install(arena, "agent.stop_check", "active", agent_policy_body, .{ .agent = "research", .table = "docs" }, null)).status);
    const wrong_scope = try install(arena, "agent.stop_check", "active", agent_policy_body, .{ .table = "docs" }, null);
    try testing.expectEqual(@as(u16, 422), wrong_scope.status);
    try testing.expectEqual(admin.PolicyCheckStatus.unsupported_scope, wrong_scope.body.?.status);
    try testing.expectEqual(@as(u16, 200), (try install(arena, "agent.stop_check", "shadow", agent_policy_body, research, null)).status);
    try testing.expectEqual(@as(u16, 204), try promote(arena, "agent.stop_check", research));
    try testing.expectEqual(@as(u16, 400), try promote(arena, "agent.stop_check", .{ .table = "docs" }));
    try testing.expectEqual(@as(u16, 200), (try install(arena, "storage.split_shard", "shadow", split_source, .{ .table = "docs" }, null)).status);
    const scoped_list = try listHooks(arena);
    const stop_scoped = scoped_list[@backingInt(hooks.Id.agent_stop_check)];
    try testing.expectEqual(@as(usize, 1), stop_scoped.scoped.?.len);
    try testing.expectEqualStrings("research", stop_scoped.scoped.?[0].name.?);
    try testing.expectEqualStrings("operator", stop_scoped.scoped.?[0].origin);
    try testing.expectEqualStrings("r", stop_scoped.scoped.?[0].active.?.name);
    try testing.expectEqual(admin.PolicyScopeKind.agent, stop_scoped.scopes.?[0]);
    try testing.expectEqual(admin.PolicyScopeKind.table, scoped_list[@backingInt(hooks.Id.storage_split_shard)].scoped.?[0].scope);
    try testing.expectEqual(@as(u16, 204), try uninstall(arena, "agent.stop_check", "active", research));
    try testing.expectEqual(@as(u16, 204), try uninstall(arena, "storage.split_shard", "shadow", .{ .table = "docs" }));

    // Scope names: agents Antfly runs, and tables that exist when known.
    const unknown_agent = try install(arena, "agent.stop_check", "shadow", agent_policy_body, .{ .agent = "researcher" }, null);
    try testing.expectEqual(@as(u16, 400), unknown_agent.status);
    try testing.expect(std.mem.indexOf(u8, unknown_agent.body.?.message, "unknown agent") != null);
    const tables = [_][]const u8{"docs"};
    try testing.expectEqual(@as(u16, 400), (try install(arena, "storage.split_shard", "shadow", split_source, .{ .table = "doc" }, &tables)).status);
    try testing.expectEqual(@as(?[]const u8, null), scopeProblem(.storage_split_shard, .{ .table = "docs" }, &tables));
    try testing.expectEqual(@as(?[]const u8, null), scopeProblem(.agent_stop_check, .{ .agent = "query_builder" }, null));
}

test "policy admin gate changes act only on the shadow policy that was judged" {
    var arena_impl = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena_impl.deinit();
    const arena = arena_impl.allocator();
    const reg = try agent_policy.registry();
    const research: policy.registry.Scope = .{ .kind = .agent, .name = "research" };
    const id = hooks.Id.agent_stop_check;
    const source = "if s.searches > 0 and s.round >= 4 and s.new_hits == 0 then stop else proceed";
    try testing.expect((try reg.installIn(research, id, .shadow, "late", source)).ok());
    defer _ = reg.uninstallIn(research, id, .active);
    defer _ = reg.uninstallIn(research, id, .shadow);
    // Replaced since it was judged: nothing happens.
    try testing.expectEqual(GateOutcome.changed, try gateChange(arena, id, research, .{ .name = "late", .source = "other" }, false));
    try testing.expectEqual(GateOutcome.done, try gateChange(arena, id, research, .{ .name = "late", .source = source }, false));
    const after = (try reg.scopedInfo(arena, id))[0];
    try testing.expectEqualStrings("late", after.active.?.name);
    try testing.expect(after.shadow == null);
    try testing.expectEqual(GateOutcome.changed, try gateChange(arena, id, research, .{ .name = "late", .source = source }, true));
    try testing.expect((try reg.installIn(research, id, .shadow, "bad", source)).ok());
    try testing.expectEqual(GateOutcome.done, try gateChange(arena, id, research, .{ .name = "bad", .source = source }, true));
    try testing.expect((try reg.scopedInfo(arena, id))[0].shadow == null);
}
