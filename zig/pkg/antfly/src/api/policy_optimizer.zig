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

//! The policy optimizer agent (see `zig/POLICY_HOOKS.md`).
//!
//! It only writes policies. It reads the hook catalog, hook counters and
//! query statistics; asks a model for policies; runs every proposal through
//! the checker, giving the model one repair round with the checker's
//! counterexample; and installs proven proposals in shadow mode. It never
//! installs or promotes an active policy. Promotion recommendations come from
//! shadow counters alone, so they need no model.
const std = @import("std");
const admin = @import("../admin/mod.zig").openapi;
const generating = @import("antfly_generating");
const generating_api_openapi = @import("antfly_generating_api_openapi");
const agent_policy = @import("agent_policy.zig");
const agent_usage = @import("agent_usage.zig");
const policy_admin = @import("policy_admin.zig");
const policy_evidence = @import("policy_evidence.zig");
const query_stats = @import("query_stats.zig");
const retrieval_agent = @import("retrieval_agent.zig");
const hooks = agent_policy.hooks;
const registry = @import("antfly_local_sources").policy.registry;
const provider_registry = @import("antfly_local_sources").common_provider_registry;

pub const default_min_shadow_evaluations: u64 = 200;
pub const default_max_proposals: usize = 3;
pub const max_proposals_cap: usize = 8;
const max_query_patterns = 20;

const Body = struct {
    chain: ?[]const generating_api_openapi.ChainLink = null,
    chain_name: ?[]const u8 = null,
    generator: ?[]const u8 = null,
    /// Set by the node configuration when it names no model: use the
    /// node's default chain, else its default generator.
    default_model: bool = false,
    canary_pct: ?i64 = null,
    hooks: ?[]const []const u8 = null,
    max_proposals: ?i64 = null,
    install_shadow: ?bool = null,
    min_shadow_evaluations: ?i64 = null,
    max_total_tokens: ?i64 = null,
    max_cost_micro_usd: ?i64 = null,
    explain_analyze: ?[]const Explain = null,
};

const Explain = struct { statement: []const u8, plan: std.json.Value };

pub const max_explains = 4;
const max_explain_statement_bytes = 4096;
const max_explain_plan_bytes = 16 * 1024;

/// Node state the optimizer reads besides the policy registry and query
/// statistics. Missing pieces are left out of the model's context.
pub const Workload = struct {
    compaction: ?[]const admin.TableCompactionDebt = null,
    /// Table names the model may propose table policies for; null when
    /// this node cannot list them, which skips the check.
    tables: ?[]const []const u8 = null,
    /// Shadow evidence; defaults to this node's view (cluster-wide on the
    /// metadata leader).
    evidence: ?[]const policy_evidence.Evidence = null,
    /// The node's named generators and chains, for `chain_name`,
    /// `generator` and the default model.
    providers: ?*const provider_registry.Registry = null,
};

/// The model the request names: an inline chain, else a named chain or
/// generator from the node configuration, else (for `default_model`) the
/// node's default chain or generator. Null when it names none.
fn resolveChain(arena: std.mem.Allocator, req: Body, providers: ?*const provider_registry.Registry) !union(enum) { none, chain: []const generating.ChainLink, bad: []const u8 } {
    if (req.chain) |chain_api| {
        if (chain_api.len == 0) return .{ .bad = "chain must not be empty" };
        const chain = try arena.alloc(generating.ChainLink, chain_api.len);
        for (chain_api, chain) |link, *dst| dst.* = generating.chainLinkFromOpenApi(arena, link) catch |err| switch (err) {
            error.OutOfMemory => return error.OutOfMemory,
            else => return .{ .bad = "invalid chain" },
        };
        return .{ .chain = chain };
    }
    const named = req.chain_name != null or req.generator != null;
    if (!named and !req.default_model) return .none;
    const reg = providers orelse return .{ .bad = "this node has no generators or chains configured" };
    if (req.generator) |name| {
        const cfg = reg.getGeneratorConfig(name) catch return .{ .bad = "unknown generator" };
        const chain = try arena.alloc(generating.ChainLink, 1);
        chain[0] = .{ .generator = cfg };
        return .{ .chain = chain };
    }
    const chain_name = req.chain_name orelse reg.defaultChainName();
    if (chain_name) |name| {
        const links = reg.getChain(name) catch return .{ .bad = "unknown chain" };
        if (links.len == 0) return .{ .bad = "chain must not be empty" };
        const chain = try arena.alloc(generating.ChainLink, links.len);
        for (links, chain) |link, *dst| dst.* = .{
            .generator = link.generator_config orelse (reg.getGeneratorConfig(link.generator_name orelse return .{ .bad = "invalid chain" }) catch return .{ .bad = "the chain names an unknown generator" }),
            .condition = link.condition,
            .retry = link.retry,
        };
        return .{ .chain = chain };
    }
    const cfg = reg.getGeneratorConfig(null) catch return .{ .bad = "this node has no default chain or generator" };
    const chain = try arena.alloc(generating.ChainLink, 1);
    chain[0] = .{ .generator = cfg };
    return .{ .chain = chain };
}

pub const Outcome = union(enum) {
    ok: admin.PolicyOptimizeResult,
    bad_request: []const u8,
};

/// Runs the optimizer. `runner` is required only when the body names a
/// chain. Model and transport errors are returned to the caller.
pub fn run(arena: std.mem.Allocator, runner: ?retrieval_agent.GenerationRunner, body: []const u8, workload: Workload) !Outcome {
    const req = std.json.parseFromSliceLeaky(Body, arena, body, .{ .ignore_unknown_fields = true, .allocate = .alloc_always }) catch
        return .{ .bad_request = "invalid policy optimizer request" };
    const explains = req.explain_analyze orelse &.{};
    if (explains.len > max_explains) return .{ .bad_request = "explain_analyze accepts at most 4 plans" };
    const explain_plans = try arena.alloc([]const u8, explains.len);
    for (explains, explain_plans) |e, *plan| {
        if (e.statement.len > max_explain_statement_bytes) return .{ .bad_request = "explain_analyze statement is over 4096 bytes" };
        plan.* = try std.json.Stringify.valueAlloc(arena, e.plan, .{});
        if (plan.len > max_explain_plan_bytes) return .{ .bad_request = "explain_analyze plan is over 16 KiB" };
    }
    const max_proposals: usize = if (req.max_proposals) |n|
        (if (n < 1 or n > max_proposals_cap) return .{ .bad_request = "max_proposals must be 1-8" } else @intCast(n))
    else
        default_max_proposals;
    const min_evaluations: u64 = if (req.min_shadow_evaluations) |n|
        (if (n < 1) return .{ .bad_request = "min_shadow_evaluations must be positive" } else @intCast(n))
    else
        default_min_shadow_evaluations;
    const budget = agent_usage.budgetFromApi(req.max_total_tokens, req.max_cost_micro_usd) catch
        return .{ .bad_request = "usage budget must not be negative" };
    var targets: [hooks.count]bool = @splat(req.hooks == null);
    if (req.hooks) |names| for (names) |name| {
        const id = hooks.byName(name) orelse return .{ .bad_request = "unknown hook" };
        targets[@backingInt(id)] = true;
    };

    const evidence = workload.evidence orelse try policy_evidence.shared.gatherNow(arena, try agent_policy.registry());
    var result: admin.PolicyOptimizeResult = .{
        .proposals = &.{},
        .recommendations = try recommendations(arena, evidence, min_evaluations),
    };
    const canary_pct: u8 = if (req.canary_pct) |n|
        (if (n < 0 or n > registry.max_canary_pct) return .{ .bad_request = "canary_pct must be 0-50" } else @intCast(n))
    else
        0;
    const chain = switch (try resolveChain(arena, req, workload.providers)) {
        .none => return .{ .ok = result },
        .bad => |message| return .{ .bad_request = message },
        .chain => |c| c,
    };
    const base_runner = runner orelse return .{ .bad_request = "this server cannot run generation" };

    var ledger = agent_usage.Ledger.init(.policy_optimizer, budget, base_runner.ledger);
    var gen = base_runner;
    gen.ledger = &ledger;
    const context: Context = .{ .workload = workload, .explains = explains, .explain_plans = explain_plans, .canary_pct = canary_pct };
    try propose(arena, gen, chain, &targets, max_proposals, req.install_shadow orelse true, context, &result);
    result.usage = usage(&ledger);
    return .{ .ok = result };
}

fn propose(
    arena: std.mem.Allocator,
    gen_in: retrieval_agent.GenerationRunner,
    chain: []const generating.ChainLink,
    targets: *const [hooks.count]bool,
    max_proposals: usize,
    install: bool,
    context: Context,
    result: *admin.PolicyOptimizeResult,
) !void {
    var gen = gen_in;

    // Hooks with a shadow experiment running are left alone.
    const listed = try policy_admin.listHooks(arena);
    var candidates: std.ArrayList(admin.PolicyHook) = .empty;
    for (listed, 0..) |h, i| if (targets[i] and h.shadow == null) try candidates.append(arena, h);
    if (candidates.items.len == 0) {
        result.stopped = "no candidate hooks: every requested hook already has a shadow policy";
        return;
    }

    var messages: std.ArrayList(generating.ChatMessage) = .empty;
    try messages.append(arena, .{ .role = .system, .content = .{ .text = system_prompt } });
    try messages.append(arena, .{ .role = .user, .content = .{ .text = try contextMessage(arena, candidates.items, max_proposals, context) } });

    gen.role = .planner;
    const first = (try ask(arena, gen, chain, &messages, result)) orelse return;
    var proposals: std.ArrayList(admin.PolicyProposal) = .empty;
    var rejected: std.ArrayList(usize) = .empty;
    for (first) |p| {
        if (proposals.items.len == max_proposals) break;
        const entry = try evaluate(arena, p, targets, context.workload.tables, 1);
        if (entry.check.status != .ok) try rejected.append(arena, proposals.items.len);
        try proposals.append(arena, entry);
    }

    // One repair round with the checker's explanation.
    if (rejected.items.len > 0) {
        try messages.append(arena, .{ .role = .user, .content = .{ .text = try repairMessage(arena, proposals.items, rejected.items) } });
        gen.role = .reflection;
        if (try ask(arena, gen, chain, &messages, result)) |repaired| {
            for (repaired) |p| {
                const slot = for (rejected.items) |i| {
                    if (std.mem.eql(u8, proposals.items[i].hook, p.hook) and proposals.items[i].check.status != .ok) break i;
                } else continue;
                proposals.items[slot] = try evaluate(arena, p, targets, context.workload.tables, 2);
            }
        }
    }

    var placed: std.ArrayList(Placement) = .empty;
    for (proposals.items) |*p| {
        if (!install or p.check.status != .ok) continue;
        const id = hooks.byName(p.hook).?;
        const scope = (policy_admin.ScopeParams{ .table = p.table, .agent = p.agent }).scope().?;
        const here: Placement = .{ .id = id, .scope = scope };
        if (here.in(placed.items)) continue;
        // One experiment per scope: an existing shadow policy is kept.
        if (try hasShadow(arena, id, scope)) {
            p.check.message = "a shadow policy is already running at this scope";
            continue;
        }
        // Through the admin path, so the shadow policy replicates like any other.
        // A canary only where the mechanism reports outcomes.
        const def = hooks.definition(id);
        const canary: u8 = if (def.canary and !def.shadow_only) context.canary_pct else 0;
        const installed = try policy_admin.installPolicyWith(arena, scope, id, .shadow, p.name, p.source, .{ .canary_pct = canary });
        p.installed = installed.status == 200;
        if (installed.body) |body| p.check = body;
        if (!p.installed and installed.body == null) {
            result.stopped = if (installed.status == policy_admin.not_leader_status)
                "this node does not lead metadata; run the optimizer on the leader to install"
            else
                "the hook changed concurrently; proposals were not installed";
            break;
        }
        if (p.installed) try placed.append(arena, here);
    }
    result.proposals = proposals.items;
}

const Placement = struct {
    id: hooks.Id,
    scope: registry.Scope,

    fn in(self: Placement, list: []const Placement) bool {
        for (list) |o| if (o.id == self.id and o.scope.kind == self.scope.kind and std.mem.eql(u8, o.scope.name, self.scope.name)) return true;
        return false;
    }
};

fn hasShadow(arena: std.mem.Allocator, id: hooks.Id, scope: registry.Scope) !bool {
    const reg = try agent_policy.registry();
    if (scope.isClusterOperator()) return (try reg.info(arena, id)).shadow != null;
    for (try reg.scopedInfo(arena, id)) |e| {
        if (e.scope.origin == .operator and e.scope.kind == scope.kind and std.mem.eql(u8, e.scope.name, scope.name)) return e.shadow != null;
    }
    return false;
}

pub fn scopeKindToApi(kind: registry.ScopeKind) admin.PolicyScopeKind {
    return switch (kind) {
        .cluster => .cluster,
        .table => .table,
        .agent => .agent,
    };
}

/// Promotion advice for every installed shadow policy, at any scope, from
/// its evidence.
pub fn recommendations(arena: std.mem.Allocator, evidence: []const policy_evidence.Evidence, min_evaluations: u64) ![]const admin.PolicyRecommendation {
    var out: std.ArrayList(admin.PolicyRecommendation) = .empty;
    for (evidence) |ev| {
        const def = hooks.definition(ev.id);
        const evaluations = ev.evaluations;
        const disagreements = ev.disagreements;
        const violations = ev.violations;
        var rec: admin.PolicyRecommendation = .{
            .hook = def.name,
            .shadow_policy = ev.shadow.name,
            .action = "keep_shadow",
            .reason = "",
            .scope = scopeKindToApi(ev.scope.kind),
            .scope_name = if (ev.scope.name.len > 0) ev.scope.name else null,
            .origin = @tagName(ev.scope.origin),
            .extension = if (ev.scope.extension.len > 0) ev.scope.extension else null,
            .nodes = ev.nodes,
            .shadow_evaluations = @intCast(@min(evaluations, std.math.maxInt(i64))),
            .shadow_disagreements = @intCast(@min(disagreements, std.math.maxInt(i64))),
            .shadow_violations = @intCast(@min(violations, std.math.maxInt(i64))),
        };
        if (violations > 0) {
            rec.action = "uninstall_shadow";
            rec.reason = try std.fmt.allocPrint(arena, "the shadow policy broke a rule {d} times at run time", .{violations});
        } else if (def.shadow_only) {
            rec.reason = try std.fmt.allocPrint(arena, "shadow-only hook: the mechanism keeps deciding ({d} evaluations, {d} disagreements)", .{ evaluations, disagreements });
        } else if (evaluations < min_evaluations) {
            rec.reason = try std.fmt.allocPrint(arena, "needs {d} more evaluations before promotion", .{min_evaluations - evaluations});
        } else {
            rec.action = "promote";
            rec.reason = try std.fmt.allocPrint(arena, "{d} evaluations on {d} nodes without a rule violation; it would have changed {d}% of decisions", .{ evaluations, ev.nodes, disagreements * 100 / evaluations });
            if (!def.automatic_promotion) rec.reason = try std.fmt.allocPrint(arena, "{s}; a storage hook: promote it yourself or list it in promotion.storage_hooks", .{rec.reason});
        }
        if (ev.shadow.canary_pct > 0) {
            rec.reason = try std.fmt.allocPrint(arena, "{s}; canary {d}%: {f}", .{ rec.reason, ev.shadow.canary_pct, ArmsSummary{ .control = ev.control, .canary = ev.canary } });
        }
        if (ev.scope.origin == .extension and !std.mem.eql(u8, rec.action, "keep_shadow")) {
            rec.reason = try std.fmt.allocPrint(arena, "{s}; extension {s} ships it, so change the extension rather than the policy", .{ rec.reason, ev.scope.extension });
        }
        try out.append(arena, rec);
    }
    return out.items;
}

/// Per-unit means of a canary's arms, for recommendations and the model.
pub const ArmsSummary = struct {
    control: policy_evidence.Arm,
    canary: policy_evidence.Arm,

    pub fn format(self: ArmsSummary, w: *std.Io.Writer) std.Io.Writer.Error!void {
        if (self.control.units == 0 or self.canary.units == 0) {
            try w.print("{d} canary and {d} control units so far", .{ self.canary.units, self.control.units });
            return;
        }
        inline for (.{ "canary", "control" }) |name| {
            const a = @field(self, name);
            try w.print("{s} {d} units, mean latency {d} us, mean cost {d} micro-USD, mean tokens {d}, failures {d}, mean quality loss {d}", .{
                name, a.units, a.latency_us / a.units, a.cost_micro_usd / a.units, a.tokens / a.units, a.failures, a.quality_loss / a.units,
            });
            if (comptime std.mem.eql(u8, name, "canary")) try w.writeAll("; ");
        }
    }
};

fn usage(ledger: *agent_usage.Ledger) ?admin.PolicyOptimizeUsage {
    const s = ledger.snapshot();
    if (s.llm_calls == 0) return null;
    return .{
        .llm_calls = @intCast(s.llm_calls),
        .input_tokens = @intCast(s.input_tokens),
        .output_tokens = @intCast(s.output_tokens),
        .cost_micro_usd = if (s.cost()) |c| @intCast(c) else null,
    };
}

const Proposed = struct {
    hook: []const u8,
    name: []const u8 = "optimizer",
    source: []const u8,
    rationale: ?[]const u8 = null,
    table: ?[]const u8 = null,
    agent: ?[]const u8 = null,
};

/// One model call; appends the reply to the conversation. Returns null and
/// sets `stopped` when the budget refuses the call or the reply is not JSON.
fn ask(
    arena: std.mem.Allocator,
    gen: retrieval_agent.GenerationRunner,
    chain: []const generating.ChainLink,
    messages: *std.ArrayList(generating.ChatMessage),
    result: *admin.PolicyOptimizeResult,
) !?[]const Proposed {
    var reply = gen.executeChain(arena, chain, messages.items) catch |err| switch (err) {
        error.AgentTokenBudgetExceeded, error.AgentCostBudgetExceeded => {
            result.stopped = @errorName(err);
            return null;
        },
        else => return err,
    };
    defer reply.deinit();
    const text = try arena.dupe(u8, reply.content);
    try messages.append(arena, .{ .role = .assistant, .content = .{ .text = text } });
    return parseProposals(arena, text) orelse {
        result.stopped = "the model reply was not the requested JSON";
        return null;
    };
}

/// Accepts the JSON object alone or wrapped in prose or a code fence.
pub fn parseProposals(arena: std.mem.Allocator, text: []const u8) ?[]const Proposed {
    const start = std.mem.indexOfScalar(u8, text, '{') orelse return null;
    const end = std.mem.lastIndexOfScalar(u8, text, '}') orelse return null;
    if (end < start) return null;
    const Reply = struct { proposals: []const Proposed };
    const parsed = std.json.parseFromSliceLeaky(Reply, arena, text[start .. end + 1], .{ .ignore_unknown_fields = true, .allocate = .alloc_always }) catch return null;
    return parsed.proposals;
}

fn evaluate(arena: std.mem.Allocator, p: Proposed, targets: *const [hooks.count]bool, tables: ?[]const []const u8, attempts: i64) !admin.PolicyProposal {
    var entry: admin.PolicyProposal = .{
        .hook = p.hook,
        .name = try sanitizeName(arena, p.name),
        .source = p.source,
        .rationale = p.rationale,
        .table = p.table,
        .agent = p.agent,
        .installed = false,
        .attempts = attempts,
        .check = .{ .status = .compile_error, .message = "" },
    };
    const id = hooks.byName(p.hook) orelse {
        entry.check.message = "unknown hook";
        return entry;
    };
    if (!targets[@backingInt(id)]) {
        entry.check.message = "hook was not requested";
        return entry;
    }
    if (p.source.len == 0 or p.source.len > policy_admin.max_source_bytes) {
        entry.check.message = "policy source is empty or too long";
        return entry;
    }
    const params: policy_admin.ScopeParams = .{ .table = p.table, .agent = p.agent };
    if (policy_admin.scopeProblem(id, params, tables)) |problem| {
        entry.check.status = .unsupported_scope;
        entry.check.message = problem;
        return entry;
    }
    const report = try (try agent_policy.registry()).check(id, p.source);
    entry.check = try policy_admin.reportToApi(arena, &report);
    return entry;
}

/// Names are shown to operators and in metrics; keep them short and plain.
fn sanitizeName(arena: std.mem.Allocator, name: []const u8) ![]const u8 {
    const prefix = "optimizer:";
    const n = @min(name.len, 64 - prefix.len);
    const out = try arena.alloc(u8, prefix.len + n);
    @memcpy(out[0..prefix.len], prefix);
    for (name[0..n], out[prefix.len..]) |c, *d| d.* = if (std.ascii.isAlphanumeric(c) or c == '-' or c == '_' or c == '.') c else '-';
    return out;
}

const system_prompt =
    \\You tune Antfly's checked policy hooks. A policy is one expression in a
    \\small loop-free language that returns the hook's output:
    \\- inputs are s.<field>, or <group>.<field> for grouped inputs, exactly as
    \\  listed in the hook's inputs, with the listed integer ranges
    \\- integers with + - * /, comparisons == != < <= > >=, and, or, not,
    \\  true, false, and if <cond> then <expr> else <expr> (else-if chains work)
    \\- enum values are written as bare names, e.g. stop or proceed
    \\The checker proves every policy against the hook's rules and output range
    \\for every possible input and rejects what it cannot prove. Proven policies
    \\run in shadow mode first; operators decide on promotion.
    \\Propose a policy only where the statistics suggest the default is wrong
    \\for this workload, keep it a few simple thresholds, and never restate the
    \\default policy.
    \\A hook listed with "scopes" also takes policies for one table or one
    \\agent: add "table" or "agent" (never both) to a proposal when the
    \\evidence is specific to it. Tables and agents must be ones listed.
    \\"scoped" shows what is already installed per scope, with its counters.
    \\Reply with JSON only:
    \\{"proposals":[{"hook":"<hook name>","name":"<short-kebab-name>","source":"<policy>","rationale":"<one sentence citing the statistics>","table":"<optional>","agent":"<optional>"}]}
;

const Context = struct {
    workload: Workload = .{},
    explains: []const Explain = &.{},
    /// Serialized plans, parallel to `explains`.
    explain_plans: []const []const u8 = &.{},
    /// Canary share for proposals on hooks that report outcomes.
    canary_pct: u8 = 0,
};

const max_index_stats = 20;
const max_context_tables = 100;
const agent_names = blk: {
    const values = std.enums.values(agent_usage.Agent);
    var names: [values.len][]const u8 = undefined;
    for (values, &names) |v, *n| n.* = @tagName(v);
    break :blk names;
};
const max_compaction_tables = 20;

fn contextMessage(arena: std.mem.Allocator, candidates: []const admin.PolicyHook, max_proposals: usize, context: Context) ![]const u8 {
    const stats = try policy_admin.queryStats(arena, null);
    const patterns = stats.patterns[0..@min(stats.patterns.len, max_query_patterns)];
    const indexes = stats.indexes orelse &.{};
    const compaction = context.workload.compaction orelse &.{};
    const Plan = struct { statement: []const u8, plan: []const u8 };
    const plans = try arena.alloc(Plan, context.explains.len);
    for (context.explains, context.explain_plans, plans) |e, text, *p| p.* = .{ .statement = e.statement, .plan = text };
    const Payload = struct {
        max_proposals: usize,
        hooks: []const admin.PolicyHook,
        query_patterns: []const admin.QueryPatternStats,
        slow_query_threshold_ms: u64,
        slow_queries_total: u64,
        index_stats: []const admin.IndexQueryStats,
        compaction_debt: []const admin.TableCompactionDebt,
        explain_analyze: []const Plan,
        agents: []const []const u8,
        tables: ?[]const []const u8,
    };
    var out: std.Io.Writer.Allocating = .init(arena);
    try out.writer.writeAll("Current hooks, counters and workload statistics:\n");
    try std.json.Stringify.value(Payload{
        .max_proposals = max_proposals,
        .hooks = candidates,
        .query_patterns = patterns,
        .slow_query_threshold_ms = stats.slow_threshold_ms,
        .slow_queries_total = stats.slow_queries_total,
        .index_stats = indexes[0..@min(indexes.len, max_index_stats)],
        .compaction_debt = compaction[0..@min(compaction.len, max_compaction_tables)],
        .explain_analyze = plans,
        .agents = &agent_names,
        .tables = if (context.workload.tables) |t| t[0..@min(t.len, max_context_tables)] else null,
    }, .{ .emit_null_optional_fields = false }, &out.writer);
    try out.writer.print("\nPropose at most {d} policies.", .{max_proposals});
    return out.written();
}

fn repairMessage(arena: std.mem.Allocator, proposals: []const admin.PolicyProposal, rejected: []const usize) ![]const u8 {
    const Failure = struct { hook: []const u8, source: []const u8, status: []const u8, message: []const u8, rule: ?[]const u8, counterexample: ?[]const u8, output: ?[]const u8 };
    const failures = try arena.alloc(Failure, rejected.len);
    for (rejected, failures) |i, *f| {
        const p = proposals[i];
        f.* = .{ .hook = p.hook, .source = p.source, .status = @tagName(p.check.status), .message = p.check.message, .rule = p.check.rule, .counterexample = p.check.counterexample, .output = p.check.output };
    }
    var out: std.Io.Writer.Allocating = .init(arena);
    try out.writer.writeAll("The checker rejected these proposals. Fix each one so it keeps every rule for every input, or leave it out. Reply with the same JSON shape.\n");
    try std.json.Stringify.value(failures, .{ .emit_null_optional_fields = false }, &out.writer);
    return out.written();
}

// ---------------------------------------------------------------- tests

const testing = std.testing;

const FakeModel = struct {
    replies: []const []const u8,
    calls: usize = 0,
    last_prompt_has_counterexample: bool = false,

    fn iface(self: *FakeModel) retrieval_agent.GenerationRunner {
        return .{ .ptr = self, .vtable = &.{ .execute_chain = executeChain } };
    }

    fn executeChain(ptr: *anyopaque, alloc: std.mem.Allocator, _: []const generating.ChainLink, messages: []const generating.ChatMessage) !generating.GenerateResult {
        const self: *FakeModel = @ptrCast(@alignCast(ptr));
        defer self.calls += 1;
        const last = messages[messages.len - 1].content.?.text;
        self.last_prompt_has_counterexample = std.mem.indexOf(u8, last, "counterexample") != null;
        return .{
            .content = try alloc.dupe(u8, self.replies[self.calls]),
            .usage = .{ .input_tokens = 1000, .output_tokens = 100 },
            .allocator = alloc,
        };
    }
};

test "policy optimizer checks, repairs and shadow-installs proposals but never activates them" {
    var arena_impl = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena_impl.deinit();
    const arena = arena_impl.allocator();
    const reg = try agent_policy.registry();
    defer _ = reg.uninstall(.agent_stop_check, .shadow);
    defer _ = reg.uninstall(.agent_tool_output, .shadow);

    var model: FakeModel = .{
        .replies = &.{
            // The stop_check proposal stops before any search; tool_output is fine.
            \\```json
            \\{"proposals":[
            \\ {"hook":"agent.stop_check","name":"quiet rounds","source":"if s.new_hits == 0 then stop else proceed","rationale":"rounds after the first rarely add hits"},
            \\ {"hook":"agent.tool_output","name":"trim","source":"if s.context_used_pct > 50 then 60 else 100","rationale":"context fills early"}
            \\]}
            \\```
            ,
            \\{"proposals":[{"hook":"agent.stop_check","name":"quiet-rounds","source":"if s.searches > 0 and s.new_hits == 0 then stop else proceed"}]}
        },
    };
    const body =
        \\{"chain":[{"generator":{"provider":"antfly","model":"fixture"}}],"hooks":["agent.stop_check","agent.tool_output"],"max_total_tokens":100000}
    ;
    const outcome = try run(arena, model.iface(), body, .{});
    const result = outcome.ok;
    try testing.expectEqual(@as(usize, 2), model.calls);
    try testing.expect(model.last_prompt_has_counterexample);
    try testing.expectEqual(@as(usize, 2), result.proposals.len);
    const stop = result.proposals[0];
    try testing.expectEqualStrings("agent.stop_check", stop.hook);
    try testing.expectEqual(@as(i64, 2), stop.attempts);
    try testing.expectEqual(admin.PolicyCheckStatus.ok, stop.check.status);
    try testing.expect(stop.installed);
    try testing.expectEqualStrings("optimizer:quiet-rounds", stop.name);
    try testing.expect(result.proposals[1].installed);
    try testing.expectEqual(@as(i64, 2), result.usage.?.llm_calls);

    // Shadow only: nothing became active.
    const info = try reg.info(arena, .agent_stop_check);
    try testing.expect(info.active == null);
    try testing.expectEqualStrings("optimizer:quiet-rounds", info.shadow.?.name);

    // Hooks with a running shadow experiment are not proposed for again.
    var idle: FakeModel = .{ .replies = &.{} };
    const again = (try run(arena, idle.iface(), body, .{})).ok;
    try testing.expectEqual(@as(usize, 0), idle.calls);
    try testing.expect(again.stopped != null);
    try testing.expectEqual(@as(usize, 2), again.recommendations.len);
}

test "policy optimizer recommends promotion from shadow counters" {
    var arena_impl = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena_impl.deinit();
    const arena = arena_impl.allocator();
    const reg = try agent_policy.registry();
    try testing.expect((try reg.install(.agent_model_tier, .shadow, "cheap", "if s.spend_room_pct < 50 then s.chain_links - 1 else 0")).ok());
    defer _ = reg.uninstall(.agent_model_tier, .shadow);
    try testing.expect((try reg.install(.storage_l0_compaction, .shadow, "eager", "if s.over_soft > 0 or s.over_hard > 0 then compact else wait")).ok());
    defer _ = reg.uninstall(.storage_l0_compaction, .shadow);

    const T = hooks.ModelTier.T;
    for (0..4) |i| {
        const in = T.encode(.{ .role = .generation, .chain_links = 2, .calls = 1, .spend_room_pct = if (i == 0) 10 else 90 });
        _ = reg.decide(.agent_model_tier, &in, null);
    }
    var recs = try recommendations(arena, try policy_evidence.shared.gatherNow(arena, reg), 10);
    try testing.expectEqual(@as(usize, 2), recs.len);
    try testing.expectEqualStrings("keep_shadow", recs[0].action);
    try testing.expect(std.mem.indexOf(u8, recs[0].reason, "6 more") != null);
    try testing.expectEqualStrings("keep_shadow", recs[1].action);
    try testing.expect(std.mem.indexOf(u8, recs[1].reason, "shadow-only") != null);

    recs = try recommendations(arena, try policy_evidence.shared.gatherNow(arena, reg), 4);
    try testing.expectEqualStrings("promote", recs[0].action);
    try testing.expect(std.mem.indexOf(u8, recs[0].reason, "25%") != null);

    // Without a chain the optimizer only recommends.
    const outcome = try run(arena, null, "{\"min_shadow_evaluations\":4}", .{});
    try testing.expectEqual(@as(usize, 0), outcome.ok.proposals.len);
    try testing.expectEqualStrings("promote", outcome.ok.recommendations[0].action);
    try testing.expect(run(arena, null, "{\"max_proposals\":0}", .{}) catch unreachable == .bad_request);
    try testing.expect((try run(arena, null, "{\"chain\":[{\"generator\":{\"provider\":\"antfly\",\"model\":\"m\"}}]}", .{})) == .bad_request);
}

test "policy optimizer uses a configured generator or chain and installs canaries" {
    var arena_impl = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena_impl.deinit();
    const arena = arena_impl.allocator();
    const reg = try agent_policy.registry();
    defer _ = reg.uninstall(.agent_stop_check, .shadow);
    var providers = try provider_registry.Registry.parseFromSlice(testing.allocator,
        \\{
        \\  "generators": {
        \\    "fast": { "provider": "antfly", "model": "fast-model" },
        \\    "careful": { "provider": "antfly", "model": "careful-model" }
        \\  },
        \\  "chains": {
        \\    "main": [
        \\      { "generator": "careful" },
        \\      { "generator_config": { "provider": "antfly", "model": "backup" }, "condition": "always" }
        \\    ]
        \\  }
        \\}
    );
    defer providers.deinit();

    const Recorder = struct {
        models: [4][]const u8 = undefined,
        links: usize = 0,
        calls: usize = 0,
        fn iface(self: *@This()) retrieval_agent.GenerationRunner {
            return .{ .ptr = self, .vtable = &.{ .execute_chain = executeChain } };
        }
        fn executeChain(ptr: *anyopaque, alloc: std.mem.Allocator, chain: []const generating.ChainLink, _: []const generating.ChatMessage) !generating.GenerateResult {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.calls += 1;
            self.links = chain.len;
            for (chain[0..@min(chain.len, 4)], 0..) |link, i| self.models[i] = link.generator.model;
            return .{
                .content = try alloc.dupe(u8, "{\"proposals\":[{\"hook\":\"agent.stop_check\",\"name\":\"late\",\"source\":\"if s.searches > 0 and s.round >= 5 and s.new_hits == 0 then stop else proceed\"}]}"),
                .usage = .{ .input_tokens = 10, .output_tokens = 10 },
                .allocator = alloc,
            };
        }
    };
    var model: Recorder = .{};
    const workload: Workload = .{ .evidence = &.{}, .providers = &providers };
    const result = (try run(arena, model.iface(), "{\"generator\":\"fast\",\"hooks\":[\"agent.stop_check\"],\"canary_pct\":15}", workload)).ok;
    try testing.expectEqual(@as(usize, 1), model.links);
    try testing.expectEqualStrings("fast-model", model.models[0]);
    try testing.expect(result.proposals[0].installed);
    try testing.expectEqual(@as(u8, 15), (try reg.info(arena, .agent_stop_check)).shadow.?.canary_pct);

    // A named chain resolves its generator names; the default model is the
    // node's default chain.
    for ([_]Body{ .{ .chain_name = "main" }, .{ .default_model = true } }) |req| {
        const chain = (try resolveChain(arena, req, &providers)).chain;
        try testing.expectEqual(@as(usize, 2), chain.len);
        try testing.expectEqualStrings("careful-model", chain[0].generator.model);
        try testing.expectEqualStrings("backup", chain[1].generator.model);
    }
    try testing.expect(try resolveChain(arena, .{}, &providers) == .none);
    try testing.expect((try run(arena, model.iface(), "{\"generator\":\"missing\"}", workload)) == .bad_request);
    try testing.expect((try run(arena, model.iface(), "{\"chain_name\":\"main\"}", .{ .evidence = &.{} })) == .bad_request);
    try testing.expect((try run(arena, model.iface(), "{\"generator\":\"fast\",\"canary_pct\":60}", workload)) == .bad_request);
}

test "policy optimizer parses fenced and prose-wrapped replies" {
    var arena_impl = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena_impl.deinit();
    const a = arena_impl.allocator();
    try testing.expectEqual(@as(usize, 1), parseProposals(a, "Sure:\n{\"proposals\":[{\"hook\":\"h\",\"source\":\"1\"}]}\nDone.").?.len);
    try testing.expect(parseProposals(a, "no json here") == null);
    try testing.expect(parseProposals(a, "{\"other\":1}") == null);
}

test "policy optimizer context carries index stats, compaction debt and EXPLAIN ANALYZE plans" {
    var arena_impl = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena_impl.deinit();
    const arena = arena_impl.allocator();
    query_stats.shared.reset();
    defer query_stats.shared.reset();
    query_stats.shared.recordIndexes("docs", &.{"emb"}, 4_000, 200);
    query_stats.shared.recordRecall("docs", "emb", 0.5);
    const debt = [_]admin.TableCompactionDebt{.{ .table = "docs", .l0_runs = 9, .runs = 30, .run_bytes = 1 << 20, .maintenance_score = 40_000, .maintenance_debt_hint = 2 }};
    const parsed = try std.json.parseFromSliceLeaky(std.json.Value, arena, "{\"plan\":[{\"op\":\"scan\",\"rows\":1200}]}", .{});
    const explains = [_]Explain{.{ .statement = "SELECT * FROM docs", .plan = parsed }};
    const plan_text = [_][]const u8{try std.json.Stringify.valueAlloc(arena, parsed, .{})};
    const text = try contextMessage(arena, &.{}, 2, .{ .workload = .{ .compaction = &debt }, .explains = &explains, .explain_plans = &plan_text });
    try testing.expect(std.mem.indexOf(u8, text, "\"index\":\"emb\"") != null);
    try testing.expect(std.mem.indexOf(u8, text, "\"mean_recall\":0.5") != null);
    try testing.expect(std.mem.indexOf(u8, text, "\"maintenance_score\":40000") != null);
    try testing.expect(std.mem.indexOf(u8, text, "SELECT * FROM docs") != null);
    try testing.expect(std.mem.indexOf(u8, text, "rows") != null);

    try testing.expect((try run(arena, null, "{\"explain_analyze\":[{\"statement\":\"a\",\"plan\":1},{\"statement\":\"a\",\"plan\":1},{\"statement\":\"a\",\"plan\":1},{\"statement\":\"a\",\"plan\":1},{\"statement\":\"a\",\"plan\":1}]}", .{})) == .bad_request);
}
