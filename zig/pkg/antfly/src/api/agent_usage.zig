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

//! Agent model-call usage accounting.
//!
//! Every agent model call goes through a `Ledger`: the mechanism reserves the
//! call's worst case before sending it (estimated input plus the configured
//! output limit, at the highest rate of any chain link) and settles to the
//! provider's reported usage afterwards. With a token or cost budget, a call
//! whose reservation would exceed it is refused, so `spent + reserved <=
//! budget` holds at every point. Policies read these totals; they never
//! produce them. See `zig/POLICY_HOOKS.md`.
//!
//! Tokens are the record; cost is derived from an operator-owned price table
//! and reported only when every call was priced. Records hold counts only,
//! never prompts or outputs.
const std = @import("std");
const generating = @import("antfly_generating");
const prom = @import("../common/health_server.zig");
const agent_tools = @import("agent_tools.zig");
const policy = @import("antfly_local_sources").policy;

fn monotonicNs() u64 {
    return @import("antfly_platform").time.monotonicNs();
}

/// Price in micro-USD per million tokens (`$3 / 1M tokens` is `3_000_000`),
/// from the node's `agents.model_prices`. `model` "*" matches every model of
/// the provider without an exact entry.
pub const Price = @import("antfly_local_sources").common_config.Config.AgentsConfig.ModelPrice;

pub const PriceTable = struct {
    prices: []const Price = &.{},

    pub fn lookup(t: PriceTable, provider: []const u8, model: []const u8) ?Price {
        var wildcard: ?Price = null;
        for (t.prices) |p| {
            if (!std.mem.eql(u8, p.provider, provider)) continue;
            if (std.mem.eql(u8, p.model, model)) return p;
            if (std.mem.eql(u8, p.model, "*")) wildcard = p;
        }
        return wildcard;
    }
};

var shared_prices: PriceTable = .{};

/// Installs the node's price table. Call once at startup with storage that
/// outlives every request.
pub fn setPriceTable(table: PriceTable) void {
    shared_prices = table;
}

pub fn priceTable() PriceTable {
    return shared_prices;
}

pub const Agent = enum { retrieval, research, query_builder, policy_optimizer };

pub const Role = enum {
    /// Final answer generation.
    generation,
    /// Model-directed tool loop turns.
    tool_loop,
    /// Context compaction summaries.
    summary,
    classification,
    planner,
    reflection,
    writer,
    verifier,
    query_builder,
    other,
};

pub const Counts = struct {
    llm_calls: u64 = 0,
    /// Calls whose usage the provider did not report; tokens are estimates.
    estimated_calls: u64 = 0,
    /// Calls with no configured price.
    unpriced_calls: u64 = 0,
    input_tokens: u64 = 0,
    cached_input_tokens: u64 = 0,
    output_tokens: u64 = 0,
    cost_micro_usd: u64 = 0,

    fn add(c: *Counts, o: Counts) void {
        inline for (@typeInfo(Counts).@"struct".field_names) |f| @field(c, f) +|= @field(o, f);
    }

    pub fn totalTokens(c: Counts) u64 {
        return c.input_tokens +| c.output_tokens;
    }

    /// Cost is meaningful only when every call was priced.
    pub fn cost(c: Counts) ?u64 {
        return if (c.unpriced_calls == 0 and c.llm_calls > 0) c.cost_micro_usd else null;
    }
};

pub const Budget = struct {
    max_total_tokens: ?u64 = null,
    max_cost_micro_usd: ?u64 = null,
};

pub const Error = error{
    AgentTokenBudgetExceeded,
    AgentCostBudgetExceeded,
    /// A cost budget is set but a model in the chain has no price.
    AgentCostUnpriced,
};

/// A call's worst case, held until it is settled or released.
pub const Reservation = struct {
    tokens: u64,
    cost_micro_usd: u64,
    role: Role,
    /// Highest rates of any link in the chain; null when a link is unpriced.
    rate: ?Price,
    estimated_input_tokens: u64,
    provider: []const u8,
    model: []const u8,
};

fn costOf(tokens: u64, micro_usd_per_mtok: u64) u64 {
    // Round up so the ledger never under-charges.
    const product = @as(u128, tokens) * micro_usd_per_mtok;
    const v = (product + 999_999) / 1_000_000;
    return if (v > std.math.maxInt(u64)) std.math.maxInt(u64) else @intCast(v);
}

pub const Ledger = struct {
    lock: std.atomic.Mutex = .unlocked,
    agent: Agent,
    parent: ?*Ledger = null,
    prices: PriceTable = .{},
    budget: Budget = .{},
    totals: Counts = .{},
    by_role: [@typeInfo(Role).@"enum".field_names.len]Counts = @splat(.{}),
    reserved_tokens: u64 = 0,
    reserved_cost_micro_usd: u64 = 0,
    /// A root ledger's run is one experiment unit for canary policies: every
    /// decision under it, child agents' included, falls on the same arm, and
    /// `finishRun` records the run's outcome. 0 on child ledgers.
    unit: u64 = 0,
    experiments: policy.registry.Experiments = .{},
    started_ns: u64 = 0,

    pub fn init(agent: Agent, budget: Budget, parent: ?*Ledger) Ledger {
        return .{
            .agent = agent,
            .parent = parent,
            .prices = if (parent) |p| p.prices else shared_prices,
            .budget = budget,
            .unit = if (parent == null) policy.observer.nextUnit() else 0,
            .started_ns = if (parent == null) monotonicNs() else 0,
        };
    }

    /// The ledger at the root of the chain.
    pub fn root(l: *const Ledger) *const Ledger {
        var n = l;
        while (n.parent) |p| n = p;
        return n;
    }

    /// Records a root run's outcome against the canaries it took part in:
    /// its wall time, priced cost (0 when any call was unpriced) and tokens.
    /// A child ledger records nothing; its root does.
    pub fn finishRun(l: *Ledger, failed: bool) void {
        if (l.parent != null or l.unit == 0) return;
        const totals = l.snapshot();
        l.experiments.finish(.{
            .latency_us = (monotonicNs() -| l.started_ns) / std.time.ns_per_us,
            .cost_micro_usd = totals.cost() orelse 0,
            .tokens = totals.totalTokens(),
            .failed = failed,
        });
    }

    /// Drops the run's experiments without an outcome (a run resumed from a
    /// checkpoint, whose arm could differ between its parts).
    pub fn abandonRun(l: *Ledger) void {
        l.experiments = .{};
    }

    fn acquire(l: *Ledger) void {
        while (!l.lock.tryLock()) std.atomic.spinLoopHint();
    }

    /// Highest rate of any link, or null when any link is unpriced.
    fn chainRate(l: *const Ledger, chain: []const generating.ChainLink) ?Price {
        var rate: ?Price = null;
        for (chain) |link| {
            const p = l.prices.lookup(@tagName(link.generator.provider), link.generator.model) orelse return null;
            if (rate) |*r| {
                r.input = @max(r.input, p.input);
                r.cached_input = @max(r.cached_input orelse r.input, p.cached_input orelse p.input);
                r.output = @max(r.output, p.output);
            } else rate = p;
        }
        return rate;
    }

    pub fn estimateInputTokens(chain: []const generating.ChainLink, messages: []const generating.ChatMessage) u64 {
        var tokens: u64 = 512;
        for (messages) |m| {
            tokens +|= 32;
            if (m.content) |c| switch (c) {
                .text => |t| tokens +|= agent_tools.estimateTokens(t),
                else => tokens +|= 1024,
            };
            if (m.tool_calls) |calls| for (calls) |call| {
                tokens +|= agent_tools.estimateTokens(call.arguments) +| 16;
            };
        }
        var schema: u64 = 0;
        for (chain) |link| {
            if (link.generator.tools_json) |s| schema = @max(schema, agent_tools.estimateTokens(s));
        }
        return tokens +| schema;
    }

    fn admits(l: *const Ledger, tokens: u64, cost: u64, priced: bool) Error!void {
        if (l.budget.max_total_tokens) |max| {
            if (l.totals.totalTokens() +| l.reserved_tokens +| tokens > max) return error.AgentTokenBudgetExceeded;
        }
        if (l.budget.max_cost_micro_usd) |max| {
            if (!priced) return error.AgentCostUnpriced;
            if (l.totals.cost_micro_usd +| l.reserved_cost_micro_usd +| cost > max) return error.AgentCostBudgetExceeded;
        }
    }

    /// Reserves a call's worst case in this ledger and every ancestor, or
    /// refuses it when any budget would be exceeded.
    pub fn reserve(l: *Ledger, role: Role, chain: []const generating.ChainLink, messages: []const generating.ChatMessage) Error!Reservation {
        const estimated = estimateInputTokens(chain, messages);
        var max_output: u64 = 0;
        for (chain) |link| max_output = @max(max_output, @as(u64, @intCast(@max(link.generator.outputTokenBudget(), 0))));
        const rate = l.chainRate(chain);
        const tokens = estimated +| max_output;
        const cost = if (rate) |r| costOf(estimated, r.input) +| costOf(max_output, r.output) else 0;
        var node: ?*Ledger = l;
        var held: usize = 0;
        while (node) |n| : (node = n.parent) {
            n.acquire();
            n.admits(tokens, cost, rate != null) catch |err| {
                n.lock.unlock();
                // Undo the ancestors already holding this reservation.
                var undo: ?*Ledger = l;
                var i: usize = 0;
                while (i < held) : (i += 1) {
                    const u = undo.?;
                    u.acquire();
                    u.reserved_tokens -|= tokens;
                    u.reserved_cost_micro_usd -|= cost;
                    u.lock.unlock();
                    undo = u.parent;
                }
                return err;
            };
            n.reserved_tokens +|= tokens;
            n.reserved_cost_micro_usd +|= cost;
            n.lock.unlock();
            held += 1;
        }
        const first = if (chain.len > 0) chain[0].generator else null;
        return .{
            .tokens = tokens,
            .cost_micro_usd = cost,
            .role = role,
            .rate = rate,
            .estimated_input_tokens = estimated,
            .provider = if (first) |g| @tagName(g.provider) else "unknown",
            .model = if (first) |g| g.model else "unknown",
        };
    }

    /// Releases the reservation and records the call. With no reported
    /// usage, the estimate is recorded and the call is counted as estimated.
    /// A failed call passes `null` and `failed = true`.
    pub fn settle(l: *Ledger, r: Reservation, usage: ?generating.GenerationUsage) void {
        var c: Counts = .{ .llm_calls = 1 };
        if (usage) |u| {
            c.input_tokens = u.input_tokens;
            c.output_tokens = u.output_tokens;
        } else {
            c.estimated_calls = 1;
            c.input_tokens = r.estimated_input_tokens;
        }
        if (r.rate) |rate| {
            c.cost_micro_usd = costOf(c.input_tokens -| c.cached_input_tokens, rate.input) +|
                costOf(c.cached_input_tokens, rate.cached_input orelse rate.input) +|
                costOf(c.output_tokens, rate.output);
        } else c.unpriced_calls = 1;
        var node: ?*Ledger = l;
        while (node) |n| : (node = n.parent) {
            n.acquire();
            n.reserved_tokens -|= r.tokens;
            n.reserved_cost_micro_usd -|= r.cost_micro_usd;
            n.totals.add(c);
            n.by_role[@backingInt(r.role)].add(c);
            n.lock.unlock();
        }
        metrics.record(l.rootAgent(), r.role, r.provider, r.model, c);
    }

    /// Releases a reservation without recording a call (the call was not
    /// sent, or failed before the provider reported usage).
    pub fn release(l: *Ledger, r: Reservation) void {
        var node: ?*Ledger = l;
        while (node) |n| : (node = n.parent) {
            n.acquire();
            n.reserved_tokens -|= r.tokens;
            n.reserved_cost_micro_usd -|= r.cost_micro_usd;
            n.lock.unlock();
        }
    }

    fn rootAgent(l: *const Ledger) Agent {
        var n = l;
        while (n.parent) |p| n = p;
        return n.agent;
    }

    /// Seeds totals carried from an earlier run of the same work (a resumed
    /// research checkpoint) so budgets stay cumulative. Not propagated to
    /// parents or metrics, which already counted those calls.
    pub fn restore(l: *Ledger, totals: Counts, roles: []const struct { Role, Counts }) void {
        l.acquire();
        defer l.lock.unlock();
        l.totals = totals;
        for (roles) |entry| l.by_role[@backingInt(entry[0])] = entry[1];
    }

    pub fn snapshot(l: *Ledger) Counts {
        l.acquire();
        defer l.lock.unlock();
        return l.totals;
    }

    pub fn roleSnapshot(l: *Ledger, role: Role) Counts {
        l.acquire();
        defer l.lock.unlock();
        return l.by_role[@backingInt(role)];
    }

    /// Remaining budget as a percentage (0-100) of the tightest budget in the
    /// chain, counting reservations as spent; 100 without budgets.
    pub fn spendRoomPct(l: *Ledger) u32 {
        var room: u32 = 100;
        var node: ?*Ledger = l;
        while (node) |n| : (node = n.parent) {
            n.acquire();
            defer n.lock.unlock();
            if (n.budget.max_total_tokens) |max| room = @min(room, pctLeft(max, n.totals.totalTokens() +| n.reserved_tokens));
            if (n.budget.max_cost_micro_usd) |max| room = @min(room, pctLeft(max, n.totals.cost_micro_usd +| n.reserved_cost_micro_usd));
        }
        return room;
    }
};

fn toI64(v: u64) i64 {
    return @intCast(@min(v, std.math.maxInt(i64)));
}

/// Converts an API budget, rejecting negative caps.
pub fn budgetFromApi(max_total_tokens: ?i64, max_cost_micro_usd: ?i64) error{InvalidUsageBudget}!Budget {
    if ((max_total_tokens orelse 0) < 0 or (max_cost_micro_usd orelse 0) < 0) return error.InvalidUsageBudget;
    return .{
        .max_total_tokens = if (max_total_tokens) |v| @intCast(v) else null,
        .max_cost_micro_usd = if (max_cost_micro_usd) |v| @intCast(v) else null,
    };
}

fn fromI64(v: ?i64) u64 {
    return @intCast(@max(0, v orelse 0));
}

/// Restores a ledger from API usage (`ResearchUsage`). Calls whose cost was
/// not reported are counted as unpriced so cost stays absent.
pub fn restoreFromApi(l: *Ledger, usage: anytype) void {
    const calls = fromI64(usage.llm_calls);
    const totals: Counts = .{
        .llm_calls = calls,
        .estimated_calls = fromI64(usage.estimated_calls),
        .unpriced_calls = if (usage.cost_micro_usd == null) calls else 0,
        .input_tokens = fromI64(usage.input_tokens),
        .output_tokens = fromI64(usage.output_tokens),
        .cost_micro_usd = fromI64(usage.cost_micro_usd),
    };
    var roles: [@typeInfo(Role).@"enum".field_names.len]struct { Role, Counts } = undefined;
    var n: usize = 0;
    for (usage.roles orelse &.{}) |r| {
        const role = std.meta.stringToEnum(Role, r.role) orelse continue;
        const role_calls = fromI64(r.llm_calls);
        if (n == roles.len) break;
        roles[n] = .{ role, .{
            .llm_calls = role_calls,
            .estimated_calls = fromI64(r.estimated_calls),
            .unpriced_calls = if (r.cost_micro_usd == null) role_calls else 0,
            .input_tokens = fromI64(r.input_tokens),
            .output_tokens = fromI64(r.output_tokens),
            .cost_micro_usd = fromI64(r.cost_micro_usd),
        } };
        n += 1;
    }
    l.restore(totals, roles[0..n]);
}

/// Totals and per-role usage in API form: `T` is `RetrievalAgentUsage` or
/// `ResearchUsage`. Roles without calls are omitted; cost is present only
/// when every call (of the role) was priced.
pub fn toApi(comptime T: type, comptime RoleUsage: type, arena: std.mem.Allocator, l: *Ledger, base: T) error{OutOfMemory}!T {
    const totals = l.snapshot();
    var out = base;
    if (totals.llm_calls == 0) return out;
    out.input_tokens = toI64(totals.input_tokens);
    out.output_tokens = toI64(totals.output_tokens);
    out.total_tokens = toI64(totals.totalTokens());
    out.estimated_calls = toI64(totals.estimated_calls);
    out.cost_micro_usd = if (totals.cost()) |c| toI64(c) else null;
    var roles: std.ArrayList(RoleUsage) = .empty;
    inline for (comptime std.enums.values(Role)) |role| {
        const c = l.roleSnapshot(role);
        if (c.llm_calls > 0) try roles.append(arena, .{
            .role = @tagName(role),
            .llm_calls = toI64(c.llm_calls),
            .estimated_calls = toI64(c.estimated_calls),
            .input_tokens = toI64(c.input_tokens),
            .output_tokens = toI64(c.output_tokens),
            .cost_micro_usd = if (c.cost()) |v| toI64(v) else null,
        });
    }
    out.roles = try roles.toOwnedSlice(arena);
    return out;
}

fn pctLeft(max: u64, used: u64) u32 {
    if (max == 0 or used >= max) return 0;
    return @intCast(@as(u128, max - used) * 100 / max);
}

// ---------------------------------------------------------------- metrics

/// Process-wide counters by (agent, role, provider, model). Series beyond
/// the fixed capacity fold into provider and model "other", keeping label
/// cardinality bounded.
pub const Metrics = struct {
    const capacity = 128;
    const name_cap = 64;
    const Series = struct {
        agent: Agent,
        role: Role,
        provider_buf: [name_cap]u8 = undefined,
        provider_len: u8 = 0,
        model_buf: [name_cap]u8 = undefined,
        model_len: u8 = 0,
        counts: Counts = .{},

        fn provider(s: *const Series) []const u8 {
            return s.provider_buf[0..s.provider_len];
        }
        fn model(s: *const Series) []const u8 {
            return s.model_buf[0..s.model_len];
        }
    };

    lock: std.atomic.Mutex = .unlocked,
    series: [capacity]Series = undefined,
    used: [capacity]bool = @splat(false),
    named: usize = 0,

    fn acquire(m: *Metrics) void {
        while (!m.lock.tryLock()) std.atomic.spinLoopHint();
    }

    const roles = @typeInfo(Role).@"enum".field_names.len;
    /// The last slots hold one overflow series per (agent, role).
    const overflow_slots = @typeInfo(Agent).@"enum".field_names.len * roles;
    const named_capacity = capacity - overflow_slots;

    pub fn record(m: *Metrics, agent: Agent, role: Role, provider: []const u8, model: []const u8, c: Counts) void {
        m.acquire();
        defer m.lock.unlock();
        const fits = provider.len <= name_cap and model.len <= name_cap;
        const s = (if (fits) m.find(agent, role, provider, model) else null) orelse
            (if (fits and m.named < named_capacity) m.add(m.named, agent, role, provider, model) else m.overflow(agent, role));
        s.counts.add(c);
    }

    fn find(m: *Metrics, agent: Agent, role: Role, provider: []const u8, model: []const u8) ?*Series {
        for (m.series[0..m.named]) |*s| {
            if (s.agent == agent and s.role == role and std.mem.eql(u8, s.provider(), provider) and std.mem.eql(u8, s.model(), model)) return s;
        }
        return null;
    }

    fn overflow(m: *Metrics, agent: Agent, role: Role) *Series {
        const i = named_capacity + @as(usize, @backingInt(agent)) * roles + @backingInt(role);
        if (!m.used[i]) {
            m.used[i] = true;
            _ = m.add(i, agent, role, "other", "other");
        }
        return &m.series[i];
    }

    fn add(m: *Metrics, i: usize, agent: Agent, role: Role, provider: []const u8, model: []const u8) *Series {
        const s = &m.series[i];
        s.* = .{ .agent = agent, .role = role };
        @memcpy(s.provider_buf[0..provider.len], provider);
        s.provider_len = @intCast(provider.len);
        @memcpy(s.model_buf[0..model.len], model);
        s.model_len = @intCast(model.len);
        if (i < named_capacity) {
            m.named += 1;
            m.used[i] = true;
        }
        return s;
    }

    pub fn append(m: *Metrics, writer: *std.Io.Writer) !void {
        var copy: [capacity]Series = undefined;
        var n: usize = 0;
        m.acquire();
        for (m.series, m.used) |s, used| if (used) {
            copy[n] = s;
            n += 1;
        };
        m.lock.unlock();
        const families = [_]struct { name: []const u8, help: []const u8, field: []const u8 }{
            .{ .name = "antfly_agent_llm_calls_total", .help = "Agent model calls, including failed calls", .field = "llm_calls" },
            .{ .name = "antfly_agent_estimated_calls_total", .help = "Agent model calls whose usage the provider did not report", .field = "estimated_calls" },
            .{ .name = "antfly_agent_input_tokens_total", .help = "Agent model input tokens (provider-reported or estimated)", .field = "input_tokens" },
            .{ .name = "antfly_agent_output_tokens_total", .help = "Agent model output tokens", .field = "output_tokens" },
            .{ .name = "antfly_agent_cost_micro_usd_total", .help = "Agent model cost in micro-USD from the node price table; unpriced calls add zero", .field = "cost_micro_usd" },
            .{ .name = "antfly_agent_unpriced_calls_total", .help = "Agent model calls with no configured price", .field = "unpriced_calls" },
        };
        inline for (families) |family| {
            try prom.appendPromMetricHeader(writer, family.name, "counter", family.help);
            for (copy[0..n]) |*s| {
                try prom.appendPromSampleLabeled(writer, family.name, &.{
                    .{ .name = "agent", .value = @tagName(s.agent) },
                    .{ .name = "role", .value = @tagName(s.role) },
                    .{ .name = "provider", .value = s.provider() },
                    .{ .name = "model", .value = s.model() },
                }, @field(s.counts, family.field));
            }
        }
    }
};

pub var metrics: Metrics = .{};

pub fn appendMetrics(writer: *std.Io.Writer) !void {
    try metrics.append(writer);
}

// ---------------------------------------------------------------- tests

const testing = std.testing;

fn testChain(provider: generating.Provider, model: []const u8, max_tokens: i64) [1]generating.ChainLink {
    return .{.{ .generator = .{ .provider = provider, .model = model, .url = "", .max_tokens = max_tokens } }};
}

test "agent usage reserves worst case and settles to reported usage" {
    const prices = [_]Price{.{ .provider = "anthropic", .model = "*", .input = 3_000_000, .output = 15_000_000 }};
    var ledger = Ledger.init(.retrieval, .{ .max_cost_micro_usd = 100_000 }, null);
    ledger.prices = .{ .prices = &prices };
    const chain = testChain(.anthropic, "m", 1000);
    const text: [400]u8 = @splat('x');
    const messages = [_]generating.ChatMessage{.{ .role = .user, .content = .{ .text = &text } }};
    const r = try ledger.reserve(.generation, &chain, &messages);
    try testing.expect(r.cost_micro_usd > 0);
    try testing.expectEqual(r.cost_micro_usd, ledger.reserved_cost_micro_usd);
    ledger.settle(r, .{ .input_tokens = 1000, .output_tokens = 100 });
    try testing.expectEqual(@as(u64, 0), ledger.reserved_cost_micro_usd);
    const s = ledger.snapshot();
    // 1000 * $3/M + 100 * $15/M = 3000 + 1500 micro-USD.
    try testing.expectEqual(@as(?u64, 4500), s.cost());
    try testing.expectEqual(@as(u64, 1100), s.totalTokens());
    try testing.expectEqual(@as(u64, 1), ledger.roleSnapshot(.generation).llm_calls);
}

test "agent usage refuses calls that would exceed a budget, counting reservations" {
    var ledger = Ledger.init(.retrieval, .{ .max_total_tokens = 3000 }, null);
    const chain = testChain(.openai, "m", 1000);
    const messages = [_]generating.ChatMessage{.{ .role = .user, .content = .{ .text = "hello" } }};
    // Reservation is ~1546 tokens: 512 framing + 32 + 2 + 1000 output.
    const a = try ledger.reserve(.tool_loop, &chain, &messages);
    try testing.expectError(error.AgentTokenBudgetExceeded, ledger.reserve(.tool_loop, &chain, &messages));
    ledger.settle(a, .{ .input_tokens = 100, .output_tokens = 10 });
    const b = try ledger.reserve(.tool_loop, &chain, &messages);
    ledger.settle(b, null);
    try testing.expectEqual(@as(u64, 1), ledger.snapshot().estimated_calls);
    try testing.expect(ledger.spendRoomPct() < 100);
}

test "agent usage child ledgers charge their parent and parent budgets bind" {
    const prices = [_]Price{.{ .provider = "openai", .model = "small", .input = 1_000_000, .output = 1_000_000 }};
    var parent = Ledger.init(.research, .{ .max_cost_micro_usd = 2_000 }, null);
    parent.prices = .{ .prices = &prices };
    var child = Ledger.init(.retrieval, .{}, &parent);
    const chain = testChain(.openai, "small", 500);
    const messages = [_]generating.ChatMessage{.{ .role = .user, .content = .{ .text = "q" } }};
    const r = try child.reserve(.tool_loop, &chain, &messages);
    try testing.expect(parent.reserved_cost_micro_usd > 0);
    child.settle(r, .{ .input_tokens = 1000, .output_tokens = 200 });
    try testing.expectEqual(@as(?u64, 1200), parent.snapshot().cost());
    try testing.expectEqual(@as(?u64, 1200), child.snapshot().cost());
    // 1200 spent; the next worst case (~1045 micro-USD) exceeds the 2000 cap.
    try testing.expectError(error.AgentCostBudgetExceeded, child.reserve(.tool_loop, &chain, &messages));
    try testing.expectEqual(@as(u64, 0), parent.reserved_cost_micro_usd);
    try testing.expectEqual(@as(u64, 0), child.reserved_cost_micro_usd);

    // A cost budget cannot be enforced for an unpriced model.
    const unpriced = testChain(.anthropic, "big", 500);
    try testing.expectError(error.AgentCostUnpriced, child.reserve(.tool_loop, &unpriced, &messages));
}

test "agent usage metrics fold extra series and render labels" {
    var m: Metrics = .{};
    m.record(.retrieval, .generation, "openai", "gpt", .{ .llm_calls = 1, .input_tokens = 10 });
    m.record(.retrieval, .generation, "openai", "gpt", .{ .llm_calls = 1, .input_tokens = 5 });
    for (0..Metrics.capacity + 10) |i| {
        var buf: [16]u8 = undefined;
        m.record(.research, .writer, "p", std.fmt.bufPrint(&buf, "m{d}", .{i}) catch unreachable, .{ .llm_calls = 1 });
    }
    try testing.expectEqual(Metrics.named_capacity, m.named);
    var out: [256 * 1024]u8 = undefined;
    var w: std.Io.Writer = .fixed(&out);
    try m.append(&w);
    try testing.expect(std.mem.indexOf(u8, w.buffered(), "antfly_agent_input_tokens_total{agent=\"retrieval\",role=\"generation\",provider=\"openai\",model=\"gpt\"} 15") != null);
    // One named slot went to retrieval; every research series past the rest folds.
    var expected_buf: [160]u8 = undefined;
    const expected = try std.fmt.bufPrint(&expected_buf, "antfly_agent_llm_calls_total{{agent=\"research\",role=\"writer\",provider=\"other\",model=\"other\"}} {d}", .{Metrics.capacity + 10 - (Metrics.named_capacity - 1)});
    try testing.expect(std.mem.indexOf(u8, w.buffered(), expected) != null);
}
