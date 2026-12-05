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

//! Leader-only policy automation (`agents.policy_automation`): the
//! promotion gate and the scheduled optimizer. Both are off by default.
//!
//! The caller runs `tick` only while this node holds metadata leadership in
//! the term it was granted (`ApiHttpServer.policyLeadershipTerm`), and every
//! change goes through `policy_admin`'s replicated mutation path, which
//! compare-and-swaps the hook's row in that term: a leader that lost its term
//! mid-tick changes nothing.
//!
//! The gate judges each shadow policy on its cluster-wide evidence
//! (`policy_evidence`). It promotes only on hooks that accept active
//! policies, never an extension's policy, and only the exact policy it
//! judged: if the shadow policy changed meanwhile the gate leaves it. The
//! optimizer installs shadow policies only. Every decision is logged and
//! kept for `GET /admin/v1/policies/automation`.
const std = @import("std");
const admin = @import("../admin/mod.zig").openapi;
const agent_policy = @import("agent_policy.zig");
const policy_admin = @import("policy_admin.zig");
const policy_evidence = @import("policy_evidence.zig");
const policy_optimizer = @import("policy_optimizer.zig");
const retrieval_agent = @import("retrieval_agent.zig");
const platform_sync = @import("antfly_platform").sync;
const policy = @import("antfly_local_sources").policy;
const hooks = policy.hooks;
const registry = policy.registry;

pub const Config = @import("antfly_local_sources").common_config.Config.AgentsConfig.PolicyAutomation;

const log = std.log.scoped(.policy_automation);

pub const Action = enum { promote, uninstall_shadow, optimize };

/// One change the gate wants.
pub const Verdict = struct {
    id: hooks.Id,
    scope: registry.Scope,
    shadow: registry.PolicyInfo,
    action: Action,
    reason: []const u8,
};

/// The gate's judgement of `evidence`; pure, so it is tested directly.
pub fn judge(arena: std.mem.Allocator, evidence: []const policy_evidence.Evidence, cfg: Config.Promotion) ![]const Verdict {
    var out: std.ArrayList(Verdict) = .empty;
    for (evidence) |ev| {
        const def = hooks.definition(ev.id);
        // Shadow-only hooks stay advisory, and an extension's policy changes
        // with its extension.
        if (def.shadow_only or ev.scope.origin != .operator) continue;
        if (ev.violations > 0) {
            if (!cfg.uninstall_violators) continue;
            try out.append(arena, .{ .id = ev.id, .scope = ev.scope, .shadow = ev.shadow, .action = .uninstall_shadow, .reason = try std.fmt.allocPrint(arena, "broke a rule {d} times at run time", .{ev.violations}) });
            continue;
        }
        // Storage hooks change what the cluster does with data: the
        // operator opts each one in.
        if (!def.automatic_promotion and !cfg.allowsStorageHook(def.name)) continue;
        if (ev.evaluations < cfg.min_evaluations or ev.nodes < cfg.min_nodes) continue;
        const pct = ev.disagreements * 100 / ev.evaluations;
        if (pct > cfg.max_disagreement_pct) continue;
        var outcomes: []const u8 = "";
        if (ev.shadow.canary_pct > 0) {
            // A canary is judged on what its decisions did, not only on how
            // often they differ.
            if (ev.control.units < cfg.min_canary_units or ev.canary.units < cfg.min_canary_units) continue;
            if (canaryRegression(ev.control, ev.canary, cfg) != null) continue;
            outcomes = try std.fmt.allocPrint(arena, "; canary {d} units vs control {d}, no regression", .{ ev.canary.units, ev.control.units });
        }
        try out.append(arena, .{ .id = ev.id, .scope = ev.scope, .shadow = ev.shadow, .action = .promote, .reason = try std.fmt.allocPrint(arena, "{d} evaluations on {d} nodes, no violations, {d}% disagreement{s}", .{ ev.evaluations, ev.nodes, pct, outcomes }) });
    }
    return out.items;
}

pub const Regression = enum { failures, latency, cost, tokens, quality };

/// The first outcome on which the canary arm is worse than the control arm
/// by more than the configured share; null when none is. Both arms need
/// units. Means are compared by cross-multiplying totals.
pub fn canaryRegression(control: policy_evidence.Arm, canary: policy_evidence.Arm, cfg: Config.Promotion) ?Regression {
    if (control.units == 0 or canary.units == 0) return null;
    // Failure rate, in percentage points.
    const cf = @as(u128, canary.failures) * control.units * 100;
    const ff = (@as(u128, control.failures) * 100 + @as(u128, cfg.max_failure_regression_pct) * control.units) * canary.units;
    if (cf > ff) return .failures;
    if (worseMean(control.latency_us, control.units, canary.latency_us, canary.units, cfg.max_latency_regression_pct)) return .latency;
    // Cost when both arms were priced, else tokens.
    if (control.cost_micro_usd > 0 and canary.cost_micro_usd > 0) {
        if (worseMean(control.cost_micro_usd, control.units, canary.cost_micro_usd, canary.units, cfg.max_cost_regression_pct)) return .cost;
    } else if (worseMean(control.tokens, control.units, canary.tokens, canary.units, cfg.max_cost_regression_pct)) return .tokens;
    if (worseMean(control.quality_loss, control.units, canary.quality_loss, canary.units, cfg.max_quality_regression_pct)) return .quality;
    return null;
}

/// canary_total / canary_units > control_total / control_units * (100 + pct) / 100.
fn worseMean(control_total: u64, control_units: u64, canary_total: u64, canary_units: u64, pct: u32) bool {
    const lhs = @as(u256, canary_total) * control_units * 100;
    const rhs = @as(u256, control_total) * canary_units * (100 + @as(u256, pct));
    return lhs > rhs;
}

pub const max_decisions = 64;

const Decision = struct {
    at_ms: i64 = 0,
    hook: []const u8 = "",
    scope: registry.ScopeKind = .cluster,
    scope_name: Buf(registry.max_scope_name) = .{},
    policy: Buf(64) = .{},
    action: Action = .promote,
    outcome: Buf(32) = .{},
    reason: Buf(240) = .{},
};

fn Buf(comptime n: usize) type {
    return struct {
        bytes: [n]u8 = undefined,
        len: usize = 0,

        fn set(self: *@This(), s: []const u8) void {
            self.len = @min(s.len, n);
            @memcpy(self.bytes[0..self.len], s[0..self.len]);
        }
        fn get(self: *const @This()) []const u8 {
            return self.bytes[0..self.len];
        }
    };
}

pub const Automation = struct {
    lock: std.atomic.Mutex = .unlocked,
    config: Config = .{},
    configured: bool = false,
    next_gate_ns: u64 = 0,
    next_optimizer_ns: u64 = 0,
    decisions: [max_decisions]Decision = @splat(.{}),
    /// Decisions recorded so far; the newest is at `(count - 1) % max`.
    count: usize = 0,
    last_run_ms: ?i64 = null,
    last_result: ?[]u8 = null,
    last_error: Buf(240) = .{},

    const gpa = std.heap.page_allocator;

    /// Applies the node configuration once; later calls are ignored.
    pub fn configure(self: *Automation, cfg: Config) void {
        platform_sync.lockYielding(&self.lock);
        defer self.lock.unlock();
        if (self.configured) return;
        self.config = cfg;
        self.configured = true;
    }

    pub fn settings(self: *Automation) Config {
        platform_sync.lockYielding(&self.lock);
        defer self.lock.unlock();
        return self.config;
    }

    /// What is due at `now_ns`; marks it as started.
    pub fn due(self: *Automation, now_ns: u64) struct { gate: bool, optimizer: bool } {
        platform_sync.lockYielding(&self.lock);
        defer self.lock.unlock();
        const gate = self.config.promotion.enabled and now_ns >= self.next_gate_ns;
        if (gate) self.next_gate_ns = now_ns +| self.config.promotion.interval_s *| std.time.ns_per_s;
        // The first optimizer run waits one interval, so a restart does not
        // spend a model call straight away.
        if (self.config.optimizer.enabled and self.next_optimizer_ns == 0) {
            self.next_optimizer_ns = now_ns +| self.config.optimizer.interval_s *| std.time.ns_per_s;
            return .{ .gate = gate, .optimizer = false };
        }
        const optimizer = self.config.optimizer.enabled and now_ns >= self.next_optimizer_ns;
        if (optimizer) self.next_optimizer_ns = now_ns +| self.config.optimizer.interval_s *| std.time.ns_per_s;
        return .{ .gate = gate, .optimizer = optimizer };
    }

    fn record(self: *Automation, at_ms: i64, id: hooks.Id, scope: registry.Scope, policy_name: []const u8, action: Action, outcome: []const u8, reason: []const u8) void {
        platform_sync.lockYielding(&self.lock);
        defer self.lock.unlock();
        const d = &self.decisions[self.count % max_decisions];
        d.* = .{ .at_ms = at_ms, .hook = hooks.definition(id).name, .scope = scope.kind, .action = action };
        d.scope_name.set(scope.name);
        d.policy.set(policy_name);
        d.outcome.set(outcome);
        d.reason.set(reason);
        self.count += 1;
    }

    /// Promotes and uninstalls what `judge` decides. Stops when this node
    /// turns out not to lead. Returns the number of changes made.
    pub fn runGate(self: *Automation, arena: std.mem.Allocator, evidence: []const policy_evidence.Evidence, at_ms: i64) !usize {
        return self.runGateOn(try policy_admin.Target.process(), arena, evidence, at_ms);
    }

    /// `runGate` against `target`'s registry and store.
    pub fn runGateOn(self: *Automation, target: policy_admin.Target, arena: std.mem.Allocator, evidence: []const policy_evidence.Evidence, at_ms: i64) !usize {
        const verdicts = try judge(arena, evidence, self.settings().promotion);
        var changed: usize = 0;
        for (verdicts) |v| {
            const outcome = try policy_admin.gateChangeOn(target, arena, v.id, v.scope, .{ .name = v.shadow.name, .source = v.shadow.source }, v.action == .uninstall_shadow);
            const label = switch (outcome) {
                .done => "done",
                .changed => "skipped: the shadow policy changed",
                .not_leader => "not_leader",
                .conflict => "conflict",
            };
            log.info("policy gate {s} {s} policy {s} at {s} {s}: {s} ({s})", .{ @tagName(v.action), hooks.definition(v.id).name, v.shadow.name, @tagName(v.scope.kind), v.scope.name, label, v.reason });
            self.record(at_ms, v.id, v.scope, v.shadow.name, v.action, label, v.reason);
            if (outcome == .done) changed += 1;
            if (outcome == .not_leader) break;
        }
        return changed;
    }

    /// One scheduled optimizer run with the configured request.
    pub fn runOptimizer(self: *Automation, arena: std.mem.Allocator, runner: retrieval_agent.GenerationRunner, workload: policy_optimizer.Workload, at_ms: i64) !void {
        const request = self.settings().optimizer.request;
        const outcome = policy_optimizer.run(arena, runner, request, workload) catch |err| {
            self.finishOptimizer(at_ms, null, @errorName(err));
            return;
        };
        switch (outcome) {
            .bad_request => |message| self.finishOptimizer(at_ms, null, message),
            .ok => |result| {
                var installed: usize = 0;
                for (result.proposals) |p| {
                    if (!p.installed) continue;
                    installed += 1;
                    const scope = (policy_admin.ScopeParams{ .table = p.table, .agent = p.agent }).scope() orelse registry.Scope.cluster;
                    self.record(at_ms, hooks.byName(p.hook).?, scope, p.name, .optimize, "installed in shadow mode", p.rationale orelse "");
                }
                log.info("scheduled policy optimizer: {d} proposals, {d} installed in shadow mode{s}{s}", .{ result.proposals.len, installed, if (result.stopped != null) "; stopped: " else "", result.stopped orelse "" });
                const json = std.json.Stringify.valueAlloc(gpa, result, .{ .emit_null_optional_fields = false }) catch null;
                self.finishOptimizer(at_ms, json, "");
            },
        }
    }

    fn finishOptimizer(self: *Automation, at_ms: i64, result: ?[]u8, err: []const u8) void {
        if (err.len > 0) log.warn("scheduled policy optimizer failed: {s}", .{err});
        platform_sync.lockYielding(&self.lock);
        defer self.lock.unlock();
        if (self.last_result) |old| gpa.free(old);
        self.last_result = result;
        self.last_run_ms = at_ms;
        self.last_error.set(err);
    }

    /// The status the admin endpoint returns.
    pub fn status(self: *Automation, arena: std.mem.Allocator, leader: bool, reporting_nodes: usize) !admin.PolicyAutomationStatus {
        platform_sync.lockYielding(&self.lock);
        defer self.lock.unlock();
        const cfg = self.config;
        const n = @min(self.count, max_decisions);
        const decisions = try arena.alloc(admin.PolicyAutomationDecision, n);
        for (decisions, 0..) |*out, i| {
            const d = &self.decisions[(self.count - 1 - i) % max_decisions];
            out.* = .{
                .at = try rfc3339(arena, d.at_ms),
                .hook = d.hook,
                .scope = policy_optimizer.scopeKindToApi(d.scope),
                .scope_name = if (d.scope_name.len > 0) try arena.dupe(u8, d.scope_name.get()) else null,
                .policy = try arena.dupe(u8, d.policy.get()),
                .action = @tagName(d.action),
                .outcome = try arena.dupe(u8, d.outcome.get()),
                .reason = try arena.dupe(u8, d.reason.get()),
            };
        }
        const last_result: ?admin.PolicyOptimizeResult = if (self.last_result) |json|
            std.json.parseFromSliceLeaky(admin.PolicyOptimizeResult, arena, json, .{ .ignore_unknown_fields = true, .allocate = .alloc_always }) catch null
        else
            null;
        return .{
            .leader = leader,
            .reporting_nodes = @intCast(reporting_nodes),
            .promotion = .{
                .enabled = cfg.promotion.enabled,
                .interval_seconds = @intCast(cfg.promotion.interval_s),
                .min_evaluations = @intCast(@min(cfg.promotion.min_evaluations, std.math.maxInt(i64))),
                .max_disagreement_pct = cfg.promotion.max_disagreement_pct,
                .min_nodes = cfg.promotion.min_nodes,
                .uninstall_violators = cfg.promotion.uninstall_violators,
                .storage_hooks = if (cfg.promotion.storage_hooks.len > 0) cfg.promotion.storage_hooks else null,
                .min_canary_units = @intCast(@min(cfg.promotion.min_canary_units, std.math.maxInt(i64))),
                .max_latency_regression_pct = cfg.promotion.max_latency_regression_pct,
                .max_cost_regression_pct = cfg.promotion.max_cost_regression_pct,
                .max_failure_regression_pct = cfg.promotion.max_failure_regression_pct,
                .max_quality_regression_pct = cfg.promotion.max_quality_regression_pct,
            },
            .optimizer = .{
                .enabled = cfg.optimizer.enabled,
                .interval_seconds = @intCast(cfg.optimizer.interval_s),
                .last_run_at = if (self.last_run_ms) |ms| try rfc3339(arena, ms) else null,
                .last_result = last_result,
                .last_error = if (self.last_error.len > 0) try arena.dupe(u8, self.last_error.get()) else null,
            },
            .decisions = decisions,
        };
    }

    /// Tests only: no other thread may use the automation.
    pub fn reset(self: *Automation) void {
        if (self.last_result) |old| gpa.free(old);
        self.* = .{};
    }
};

pub var shared: Automation = .{};

pub fn rfc3339(arena: std.mem.Allocator, unix_ms: i64) ![]const u8 {
    const es: std.time.epoch.EpochSeconds = .{ .secs = @intCast(@max(0, @divFloor(unix_ms, std.time.ms_per_s))) };
    const yd = es.getEpochDay().calculateYearDay();
    const md = yd.calculateMonthDay();
    const ds = es.getDaySeconds();
    return std.fmt.allocPrint(arena, "{d:0>4}-{d:0>2}-{d:0>2}T{d:0>2}:{d:0>2}:{d:0>2}Z", .{
        yd.year, md.month.numeric(), md.day_index + 1, ds.getHoursIntoDay(), ds.getMinutesIntoHour(), ds.getSecondsIntoMinute(),
    });
}

// ---------------------------------------------------------------- tests

const testing = std.testing;

fn evidenceFor(id: hooks.Id, scope: registry.Scope, evaluations: u64, disagreements: u64, violations: u64, nodes: u32) policy_evidence.Evidence {
    return .{ .id = id, .scope = scope, .shadow = .{ .name = "p", .source = "s" }, .evaluations = evaluations, .disagreements = disagreements, .violations = violations, .nodes = nodes };
}

test "promotion gate promotes only clean, well-evidenced operator policies on hooks that take active policies" {
    var arena_impl = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena_impl.deinit();
    const arena = arena_impl.allocator();
    const research: registry.Scope = .{ .kind = .agent, .name = "research" };
    const cfg: Config.Promotion = .{ .enabled = true, .min_evaluations = 100, .max_disagreement_pct = 30, .min_nodes = 2 };
    const evidence = [_]policy_evidence.Evidence{
        evidenceFor(.agent_stop_check, .cluster, 1000, 100, 0, 3), // promote: 10%
        evidenceFor(.agent_stop_check, research, 1000, 400, 0, 3), // 40% > 30%
        evidenceFor(.agent_model_tier, .cluster, 50, 0, 0, 3), // too few evaluations
        evidenceFor(.agent_model_tier, research, 1000, 0, 0, 1), // too few nodes
        evidenceFor(.agent_tool_output, .cluster, 10, 0, 2, 1), // violator
        evidenceFor(.storage_split_shard, .cluster, 5000, 0, 0, 3), // storage, not opted in
        evidenceFor(.agent_tool_output, .{ .origin = .extension, .extension = "tuning" }, 5000, 0, 0, 3), // extension
    };
    const verdicts = try judge(arena, &evidence, cfg);
    try testing.expectEqual(@as(usize, 2), verdicts.len);
    try testing.expectEqual(Action.promote, verdicts[0].action);
    try testing.expectEqual(hooks.Id.agent_stop_check, verdicts[0].id);
    try testing.expectEqual(Action.uninstall_shadow, verdicts[1].action);
    try testing.expectEqual(@as(usize, 1), (try judge(arena, &evidence, .{ .enabled = true, .min_evaluations = 100, .max_disagreement_pct = 30, .min_nodes = 2, .uninstall_violators = false })).len);

    // An operator opts storage hooks in one by one; L0 compaction stays
    // shadow-only whatever the configuration says.
    var opted = cfg;
    opted.storage_hooks = &.{ "storage.split_shard", "storage.l0_compaction" };
    const storage = [_]policy_evidence.Evidence{
        evidenceFor(.storage_split_shard, .cluster, 5000, 0, 0, 3),
        evidenceFor(.storage_merge_shards, .cluster, 5000, 0, 0, 3),
        evidenceFor(.storage_l0_compaction, .cluster, 5000, 0, 0, 3),
    };
    const promoted = try judge(arena, &storage, opted);
    try testing.expectEqual(@as(usize, 1), promoted.len);
    try testing.expectEqual(hooks.Id.storage_split_shard, promoted[0].id);
}

fn arm(units: u64, failures: u64, latency_us: u64, cost: u64, tokens: u64, quality: u64) policy_evidence.Arm {
    return .{ .units = units, .failures = failures, .latency_us = latency_us, .cost_micro_usd = cost, .tokens = tokens, .quality_loss = quality };
}

test "promotion gate judges canaries on their outcomes" {
    var arena_impl = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena_impl.deinit();
    const arena = arena_impl.allocator();
    const cfg: Config.Promotion = .{ .enabled = true, .min_evaluations = 100, .max_disagreement_pct = 50, .min_canary_units = 50 };
    const control = arm(400, 4, 400 * 1000, 400 * 50, 400 * 900, 0);
    var canary_ev = evidenceFor(.agent_model_tier, .cluster, 1000, 200, 0, 1);
    canary_ev.shadow.canary_pct = 20;
    canary_ev.control = control;

    // Too few canary units: wait.
    canary_ev.canary = arm(10, 0, 10 * 900, 10 * 30, 10 * 600, 0);
    try testing.expectEqual(@as(usize, 0), (try judge(arena, &.{canary_ev}, cfg)).len);
    // Cheaper and no slower: promote.
    canary_ev.canary = arm(100, 1, 100 * 1050, 100 * 30, 100 * 600, 0);
    const verdicts = try judge(arena, &.{canary_ev}, cfg);
    try testing.expectEqual(@as(usize, 1), verdicts.len);
    try testing.expect(std.mem.indexOf(u8, verdicts[0].reason, "no regression") != null);

    try testing.expect(canaryRegression(control, arm(100, 1, 100 * 1050, 100 * 30, 0, 0), cfg) == null);
    try testing.expectEqual(Regression.latency, canaryRegression(control, arm(100, 1, 100 * 1200, 100 * 30, 0, 0), cfg).?);
    try testing.expectEqual(Regression.cost, canaryRegression(control, arm(100, 1, 100 * 1000, 100 * 60, 0, 0), cfg).?);
    try testing.expectEqual(Regression.failures, canaryRegression(control, arm(100, 5, 100 * 1000, 100 * 50, 0, 0), cfg).?);
    // Unpriced: tokens stand in for cost.
    try testing.expectEqual(Regression.tokens, canaryRegression(arm(100, 0, 0, 0, 100 * 900, 0), arm(100, 0, 0, 0, 100 * 1000, 0), cfg).?);
    try testing.expectEqual(Regression.quality, canaryRegression(arm(100, 0, 0, 0, 0, 100 * 100), arm(100, 0, 0, 0, 0, 100 * 106), cfg).?);
    canary_ev.canary = arm(100, 1, 100 * 1200, 100 * 30, 100 * 600, 0);
    try testing.expectEqual(@as(usize, 0), (try judge(arena, &.{canary_ev}, cfg)).len);
}

test "promotion gate applies verdicts through the admin path and records them" {
    var arena_impl = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena_impl.deinit();
    const arena = arena_impl.allocator();
    const reg = try agent_policy.registry();
    const id = hooks.Id.agent_stop_check;
    const research: registry.Scope = .{ .kind = .agent, .name = "research" };
    const late = "if s.searches > 0 and s.round >= 4 and s.new_hits == 0 then stop else proceed";
    try testing.expect((try reg.installIn(research, id, .shadow, "late", late)).ok());
    defer _ = reg.uninstallIn(research, id, .active);
    defer _ = reg.uninstallIn(research, id, .shadow);
    const T = hooks.StopCheck.T;
    const ctx: registry.Context = .{ .agents = &.{"research"} };
    for (0..10) |round| {
        const in = T.encode(.{ .round = @intCast(round % 6), .rounds_left = 2, .searches = 2, .hits = 5, .new_hits = 1, .spend_room_pct = 100 });
        _ = reg.decideIn(id, &in, null, ctx);
    }

    var automation: Automation = .{};
    defer automation.reset();
    automation.configure(.{ .promotion = .{ .enabled = true, .min_evaluations = 10, .max_disagreement_pct = 0 } });
    // Configuration applies once.
    automation.configure(.{});
    try testing.expect(automation.due(1).gate);
    try testing.expect(!automation.due(2).gate);

    const evidence = try policy_evidence.shared.gather(arena, reg, 0, 1);
    try testing.expectEqual(@as(usize, 1), try automation.runGate(arena, evidence, 1_700_000_000_000));
    const after = (try reg.scopedInfo(arena, id))[0];
    try testing.expectEqualStrings("late", after.active.?.name);
    try testing.expect(after.shadow == null);

    const status = try automation.status(arena, true, 0);
    try testing.expectEqual(@as(usize, 1), status.decisions.len);
    try testing.expectEqualStrings("promote", status.decisions[0].action);
    try testing.expectEqualStrings("done", status.decisions[0].outcome);
    try testing.expectEqualStrings("research", status.decisions[0].scope_name.?);
    try testing.expectEqualStrings("2023-11-14T22:13:20Z", status.decisions[0].at);
    try testing.expect(status.promotion.enabled);
    try testing.expect(!status.optimizer.enabled);
}

test "scheduled optimizer waits one interval, then installs shadow policies and records them" {
    var arena_impl = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena_impl.deinit();
    const arena = arena_impl.allocator();
    const reg = try agent_policy.registry();
    defer _ = reg.uninstallIn(.{ .kind = .agent, .name = "research" }, .agent_stop_check, .shadow);

    const Model = struct {
        calls: usize = 0,
        fn iface(self: *@This()) retrieval_agent.GenerationRunner {
            return .{ .ptr = self, .vtable = &.{ .execute_chain = executeChain } };
        }
        fn executeChain(ptr: *anyopaque, alloc: std.mem.Allocator, _: []const @import("antfly_generating").ChainLink, _: []const @import("antfly_generating").ChatMessage) !@import("antfly_generating").GenerateResult {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.calls += 1;
            return .{
                .content = try alloc.dupe(u8, "{\"proposals\":[{\"hook\":\"agent.stop_check\",\"agent\":\"research\",\"name\":\"patient\",\"source\":\"if s.searches > 0 and s.round >= 5 and s.new_hits == 0 then stop else proceed\",\"rationale\":\"research runs find late hits\"}]}"),
                .usage = .{ .input_tokens = 10, .output_tokens = 10 },
                .allocator = alloc,
            };
        }
    };
    var model: Model = .{};
    var automation: Automation = .{};
    defer automation.reset();
    automation.configure(.{ .optimizer = .{ .enabled = true, .interval_s = 300, .request = "{\"chain\":[{\"generator\":{\"provider\":\"antfly\",\"model\":\"m\"}}],\"hooks\":[\"agent.stop_check\"]}" } });
    const minute = std.time.ns_per_min;
    try testing.expect(!automation.due(minute).optimizer);
    try testing.expect(!automation.due(2 * minute).optimizer);
    try testing.expect(automation.due(7 * minute).optimizer);
    try automation.runOptimizer(arena, model.iface(), .{ .evidence = &.{} }, 0);
    try testing.expectEqual(@as(usize, 1), model.calls);
    const installed = (try reg.scopedInfo(arena, .agent_stop_check))[0];
    try testing.expectEqualStrings("optimizer:patient", installed.shadow.?.name);
    try testing.expect(installed.active == null);
    const status = try automation.status(arena, true, 2);
    try testing.expectEqualStrings("optimize", status.decisions[0].action);
    try testing.expectEqualStrings("1970-01-01T00:00:00Z", status.optimizer.last_run_at.?);
    try testing.expectEqual(@as(usize, 1), status.optimizer.last_result.?.proposals.len);
    try testing.expectEqual(@as(i64, 2), status.reporting_nodes);

    // A bad request is recorded, not thrown.
    automation.config.optimizer.request = "{\"max_proposals\":0}";
    try automation.runOptimizer(arena, model.iface(), .{ .evidence = &.{} }, 1000);
    try testing.expect((try automation.status(arena, true, 0)).optimizer.last_error != null);
}
