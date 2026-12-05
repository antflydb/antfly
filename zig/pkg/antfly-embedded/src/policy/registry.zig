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

//! Installed policies for every catalog hook.
//!
//! Each hook has an optional active policy, an optional shadow policy, and
//! optional project rules. Installing anything runs the checker first; nothing
//! that fails is installed. Decisions read an immutable per-hook view inside
//! a read section (`rcu.zig`) without taking a lock; a change builds a new
//! view, publishes it and waits for readers of the old one before releasing
//! it, so replacing a policy never invalidates one in use. If a view cannot be
//! allocated, decisions on that hook take reference-counted snapshots under
//! the registry lock until the next change succeeds.
//!
//! Policies may also be installed for one table or one agent kind, where the
//! hook's mechanism knows it (`Definition.scopes`), and by extensions as well
//! as operators. A decision resolves its active and its shadow policy each to
//! the most specific installation: agent, then table, then cluster, with an
//! operator's policy ahead of an extension's at the same scope. Project rules
//! stay per hook.
//!
//! A shadow policy may run as a canary experiment (`InstallOptions.canary_pct`)
//! on hooks whose mechanism reports outcomes (`Definition.canary`): for that
//! share of experiment units (`Context.unit`, an agent run or a search) the
//! shadow policy decides, and each unit's outcome is added to its arm's
//! totals in the installation's counters. Mechanisms that keep their own
//! decision unless a policy decides call `decideLive`.
const std = @import("std");
const Allocator = std.mem.Allocator;
const lang = @import("lang.zig");
const checker = @import("checker.zig");
const runtime = @import("runtime.zig");
const hooks = @import("hooks.zig");
const rcu = @import("rcu.zig");
const Value = lang.Value;
const Program = lang.Program;

pub const Mode = enum { active, shadow };

pub const Status = enum {
    ok,
    compile_error,
    violated,
    unproven,
    /// Project rules the default policy or an installed policy breaks.
    rule_conflict,
    /// The hook accepts shadow policies only.
    shadow_only,
    /// The hook does not offer this scope, or the scope is malformed.
    unsupported_scope,
    /// A canary needs a shadow policy on a hook whose mechanism reports
    /// outcomes, and at most `max_canary_pct` percent.
    unsupported_canary,
};

/// Largest share of units a canary may decide for.
pub const max_canary_pct = 50;

pub const InstallOptions = struct {
    /// Percent of experiment units the shadow policy decides for.
    canary_pct: u8 = 0,
};

pub const Experiment = runtime.Experiment;
pub const Outcome = runtime.Outcome;
pub const Arm = runtime.Arm;

/// The experiments one unit took part in, at most one per hook, so the
/// unit's outcome can be recorded once it is known. A decision with
/// `Context.experiments` set adds to it.
pub const Experiments = struct {
    lock: std.atomic.Mutex = .unlocked,
    entries: [hooks.count]?Experiment = @splat(null),

    fn add(self: *Experiments, id: hooks.Id, e: Experiment) void {
        while (!self.lock.tryLock()) std.atomic.spinLoopHint();
        defer self.lock.unlock();
        const slot = &self.entries[@backingInt(id)];
        if (slot.* == null) slot.* = e;
    }

    /// Records the unit's outcome against every experiment it joined, once.
    pub fn finish(self: *Experiments, o: Outcome) void {
        while (!self.lock.tryLock()) std.atomic.spinLoopHint();
        defer self.lock.unlock();
        for (&self.entries) |*slot| if (slot.*) |e| {
            e.record(o);
            slot.* = null;
        };
    }
};

/// The arm a unit falls on for one hook, the same for every decision the
/// unit makes on that hook.
pub fn armFor(unit: u64, id: hooks.Id, canary_pct: u8) Arm {
    const bucket = std.hash.Wyhash.hash(@backingInt(id), std.mem.asBytes(&unit)) % 100;
    return if (bucket < canary_pct) .canary else .control;
}

pub const ScopeKind = enum { cluster, table, agent };
pub const Origin = enum { operator, extension };

pub const max_scope_name = 128;
/// Bound on table, agent and extension installations across all hooks.
pub const max_scoped_slots = 1024;

/// Where a policy is installed.
pub const Scope = struct {
    kind: ScopeKind = .cluster,
    /// Table or agent name; empty for the cluster.
    name: []const u8 = "",
    origin: Origin = .operator,
    /// Installing extension when `origin` is `extension`.
    extension: []const u8 = "",

    pub const cluster: Scope = .{};

    pub fn isClusterOperator(s: Scope) bool {
        return s.kind == .cluster and s.origin == .operator;
    }

    /// Null when `id` offers the scope and its names are well formed.
    pub fn problem(s: Scope, id: hooks.Id) ?[]const u8 {
        const offered = hooks.definition(id).scopes;
        switch (s.kind) {
            .cluster => if (s.name.len != 0) return "a cluster policy has no scope name",
            .table => if (!offered.table) return "this hook does not take table policies",
            .agent => if (!offered.agent) return "this hook does not take agent policies",
        }
        if (s.kind != .cluster and (s.name.len == 0 or s.name.len > max_scope_name)) return "scope name must be 1-128 bytes";
        switch (s.origin) {
            .operator => if (s.extension.len != 0) return "an operator policy names no extension",
            .extension => if (s.extension.len == 0 or s.extension.len > max_scope_name) return "extension name must be 1-128 bytes",
        }
        return null;
    }
};

/// What a mechanism knows about one decision.
pub const Context = struct {
    table: ?[]const u8 = null,
    /// Agent kinds running the hook, innermost first (a retrieval run inside
    /// a research run is `{"retrieval", "research"}`).
    agents: []const []const u8 = &.{},
    /// The experiment unit (an agent run, a search); 0 when the mechanism
    /// reports no outcomes, which keeps the unit out of any canary.
    unit: u64 = 0,
    /// Where the unit's experiments are collected, for agent runs that
    /// record their outcome at the end.
    experiments: ?*Experiments = null,
};

/// Outcome of a check or install, with a human-readable explanation and, for
/// a violation, the counterexample. Fixed buffers keep it allocation-free.
pub const Report = struct {
    status: Status = .ok,
    /// Byte offset of a compile error in the policy or rule source.
    offset: u32 = 0,
    layer: ?checker.Layer = null,
    stats: checker.Stats = .{},
    message_buf: [256]u8 = undefined,
    message_len: u16 = 0,
    rule_buf: [64]u8 = undefined,
    rule_len: u8 = 0,
    counterexample_buf: [768]u8 = undefined,
    counterexample_len: u16 = 0,
    output_buf: [64]u8 = undefined,
    output_len: u8 = 0,

    pub fn ok(r: *const Report) bool {
        return r.status == .ok;
    }
    pub fn message(r: *const Report) []const u8 {
        return r.message_buf[0..r.message_len];
    }
    pub fn rule(r: *const Report) ?[]const u8 {
        return if (r.rule_len == 0) null else r.rule_buf[0..r.rule_len];
    }
    pub fn counterexample(r: *const Report) ?[]const u8 {
        return if (r.counterexample_len == 0) null else r.counterexample_buf[0..r.counterexample_len];
    }
    pub fn output(r: *const Report) ?[]const u8 {
        return if (r.output_len == 0) null else r.output_buf[0..r.output_len];
    }

    fn setMessage(r: *Report, comptime fmt: []const u8, args: anytype) void {
        const s = std.fmt.bufPrint(&r.message_buf, fmt, args) catch r.message_buf[0..];
        r.message_len = @intCast(s.len);
    }
    fn setRule(r: *Report, name: []const u8) void {
        const n = @min(name.len, r.rule_buf.len);
        @memcpy(r.rule_buf[0..n], name[0..n]);
        r.rule_len = @intCast(n);
    }

    fn fromCompile(r: *Report, what: []const u8, diag: *const lang.Diagnostic) void {
        r.status = .compile_error;
        r.offset = diag.offset;
        r.setMessage("{s} does not compile at byte {d}: {s}", .{ what, diag.offset, diag.message() });
    }

    fn fromCheck(r: *Report, hook: *const runtime.Hook, result: checker.Result, extra_names: []const []const u8, what: []const u8) void {
        r.stats = result.stats;
        switch (result.outcome) {
            .proven => r.status = .ok,
            .violated => |v| {
                r.status = .violated;
                r.layer = v.layer;
                const name = hook.ruleName(v.rule, extra_names);
                r.setRule(name);
                const ce = checker.formatInputs(hook.schema(), v.inputs(), &r.counterexample_buf);
                r.counterexample_len = @intCast(ce.len);
                var w: std.Io.Writer = .fixed(&r.output_buf);
                checker.formatValue(hook.schema(), hook.schema().output, v.output, &w) catch {};
                r.output_len = @intCast(w.buffered().len);
                r.setMessage("{s} breaks rule {s}", .{ what, name });
            },
            .unproven => |u| {
                r.status = .unproven;
                const name = hook.ruleName(u.rule, extra_names);
                r.setRule(name);
                r.setMessage("{s} could not be proven to keep rule {s} within the checker budget; simplify it or bucket its inputs", .{ what, name });
            },
        }
    }
};

const Installed = struct {
    refs: std.atomic.Value(u32) = .init(1),
    name: []u8,
    program: Program,
    /// Shadow policies only: percent of units it decides for.
    canary_pct: u8 = 0,

    fn release(self: *Installed, gpa: Allocator) void {
        if (self.refs.fetchSub(1, .acq_rel) != 1) return;
        gpa.free(self.name);
        self.program.deinit(gpa);
        gpa.destroy(self);
    }
};

const RuleSet = struct {
    refs: std.atomic.Value(u32) = .init(1),
    names: [][]u8,
    sources: [][]u8,
    programs: []Program,

    fn release(self: *RuleSet, gpa: Allocator) void {
        if (self.refs.fetchSub(1, .acq_rel) != 1) return;
        for (self.names) |n| gpa.free(n);
        for (self.sources) |s| gpa.free(s);
        for (self.programs) |*p| p.deinit(gpa);
        gpa.free(self.names);
        gpa.free(self.sources);
        gpa.free(self.programs);
        gpa.destroy(self);
    }

    fn nameSlice(self: ?*const RuleSet) []const []const u8 {
        const s = self orelse return &.{};
        return @ptrCast(s.names);
    }

    fn programSlice(self: ?*const RuleSet) []const Program {
        const s = self orelse return &.{};
        return s.programs;
    }
};

const Slot = struct {
    active: ?*Installed = null,
    shadow: ?*Installed = null,
    rules: ?*RuleSet = null,
};

/// A table, agent or extension installation. Allocated once and kept until
/// the registry is destroyed, so its counters outlive any decision using them.
const ScopedSlot = struct {
    id: hooks.Id,
    kind: ScopeKind,
    origin: Origin,
    name_buf: [max_scope_name]u8 = undefined,
    name_len: u8 = 0,
    extension_buf: [max_scope_name]u8 = undefined,
    extension_len: u8 = 0,
    active: ?*Installed = null,
    shadow: ?*Installed = null,
    counters: runtime.Counters = .{},

    fn name(s: *const ScopedSlot) []const u8 {
        return s.name_buf[0..s.name_len];
    }
    fn extension(s: *const ScopedSlot) []const u8 {
        return s.extension_buf[0..s.extension_len];
    }
    fn empty(s: *const ScopedSlot) bool {
        return s.active == null and s.shadow == null;
    }
    fn matches(s: *const ScopedSlot, id: hooks.Id, where: Scope) bool {
        return s.id == id and s.kind == where.kind and s.origin == where.origin and
            std.mem.eql(u8, s.name(), where.name) and std.mem.eql(u8, s.extension(), where.extension);
    }
};

/// What decisions on one hook read: the cluster pair and rules, and the
/// hook's table, agent and extension installations. Immutable once
/// published; holds a reference on each policy and rule set.
const View = struct {
    /// Decisions take the locked path: building the view failed.
    slow: bool = false,
    active: ?*Installed = null,
    shadow: ?*Installed = null,
    /// The cluster counters' epoch when this view was built.
    epoch: u32 = 0,
    rules: ?*RuleSet = null,
    scoped: []Entry = &.{},

    /// Names point into the slot, which is not rewritten while a view
    /// listing it may be read (see `publish`).
    const Entry = struct {
        slot: *ScopedSlot,
        active: ?*Installed,
        shadow: ?*Installed,
        epoch: u32,
    };

    fn destroy(v: *View, gpa: Allocator) void {
        if (v.active) |p| p.release(gpa);
        if (v.shadow) |p| p.release(gpa);
        if (v.rules) |p| p.release(gpa);
        for (v.scoped) |e| {
            if (e.active) |p| p.release(gpa);
            if (e.shadow) |p| p.release(gpa);
        }
        gpa.free(v.scoped);
        gpa.destroy(v);
    }
};

var slow_view: View = .{ .slow = true };

/// One installation at a non-default scope, as `scopedInfo` lists it.
pub const ScopedInfo = struct {
    scope: Scope,
    active: ?PolicyInfo,
    shadow: ?PolicyInfo,
    counters: runtime.Counters.Snapshot,
};

pub const PolicyInfo = struct {
    name: []const u8,
    source: []const u8,
    canary_pct: u8 = 0,
};

pub const HookInfo = struct {
    id: hooks.Id,
    active: ?PolicyInfo,
    shadow: ?PolicyInfo,
    rule_names: []const []const u8,
    rule_sources: []const []const u8,
    counters: runtime.Counters.Snapshot,
};

const cache_size = 32;

/// A checked request-scoped policy shared through the registry cache.
const Cached = struct {
    refs: std.atomic.Value(u32) = .init(1),
    id: hooks.Id,
    hash: u64,
    rules_epoch: u64,
    program: Program,

    fn release(self: *Cached, gpa: Allocator) void {
        if (self.refs.fetchSub(1, .acq_rel) != 1) return;
        self.program.deinit(gpa);
        gpa.destroy(self);
    }
};

/// A reference to a checked policy; release it when done.
pub const Checked = struct {
    cached: *Cached,

    pub fn program(c: Checked) *const Program {
        return &c.cached.program;
    }
    pub fn release(c: Checked, r: *Registry) void {
        c.cached.release(r.gpa);
    }
};

pub const Registry = struct {
    gpa: Allocator,
    hooks: [hooks.count]runtime.Hook,
    slots: [hooks.count]Slot = @splat(.{}),
    /// Bit per hook with an active or shadow policy, kept in step with `slots`
    /// under the lock so `configured` can be read without it.
    configured_mask: std.atomic.Value(u64) = .init(0),
    /// Bit per hook where some decision can be a policy's: an active policy
    /// or a canary at any scope. Those hooks evaluate every observation.
    live_mask: std.atomic.Value(u64) = .init(0),
    lock: std.atomic.Mutex = .unlocked,
    check_options: checker.Options = .{},
    cache: [cache_size]?*Cached = @splat(null),
    cache_next: usize = 0,
    /// Bumped whenever project rules change, invalidating cached checks.
    rules_epoch: u64 = 0,
    scoped: std.ArrayList(*ScopedSlot) = .empty,
    /// Scoped installations holding a policy, per hook.
    scoped_live: [hooks.count]u32 = @splat(0),
    /// Per hook: null when nothing is installed, `&slow_view` when the
    /// last change could not build a view.
    views: [hooks.count]std.atomic.Value(?*View) = @splat(.init(null)),
    reads: rcu.Domain = .{},
    /// Per hook: observations evaluated, one in this many.
    sample_every: [hooks.count]std.atomic.Value(u32) = @splat(.init(1)),

    pub fn init(gpa: Allocator) !Registry {
        var r: Registry = .{ .gpa = gpa, .hooks = undefined };
        var initialized: usize = 0;
        errdefer for (r.hooks[0..initialized]) |*h| h.deinit(gpa);
        for (std.enums.values(hooks.Id), 0..) |id, i| {
            var diag: lang.Diagnostic = .{};
            r.hooks[i] = runtime.Hook.init(gpa, hooks.definition(id), &diag) catch |err| {
                std.log.err("policy hook {s} definition: {s}", .{ hooks.definition(id).name, diag.message() });
                return err;
            };
            initialized += 1;
            r.sample_every[i] = .init(@max(1, hooks.definition(id).sample_every));
        }
        return r;
    }

    pub fn deinit(r: *Registry) void {
        for (&r.views) |*view| if (view.raw) |v| if (v != &slow_view) v.destroy(r.gpa);
        for (&r.cache) |*entry| if (entry.*) |c| c.release(r.gpa);
        for (&r.slots) |*slot| {
            if (slot.active) |p| p.release(r.gpa);
            if (slot.shadow) |p| p.release(r.gpa);
            if (slot.rules) |p| p.release(r.gpa);
        }
        for (r.scoped.items) |slot| {
            if (slot.active) |p| p.release(r.gpa);
            if (slot.shadow) |p| p.release(r.gpa);
            r.gpa.destroy(slot);
        }
        r.scoped.deinit(r.gpa);
        for (&r.hooks) |*h| h.deinit(r.gpa);
        r.* = undefined;
    }

    pub fn hook(r: *Registry, id: hooks.Id) *runtime.Hook {
        return &r.hooks[@backingInt(id)];
    }

    /// Writers and listings only; decisions do not take the lock. A writer
    /// may hold it while waiting for readers, so waiters yield.
    fn acquire(r: *Registry) void {
        var spins: u32 = 0;
        while (!r.lock.tryLock()) {
            spins += 1;
            if (spins < 64 or @import("builtin").single_threaded) {
                std.atomic.spinLoopHint();
            } else std.Thread.yield() catch std.atomic.spinLoopHint();
        }
    }

    /// Replaces `id`'s view with one built from the slots and waits for
    /// readers of the old view. Called with the lock held, after a change;
    /// writers are serialized by the lock, so a slot emptied here is not
    /// reused for another scope until readers of views listing it are gone.
    fn publish(r: *Registry, id: hooks.Id) void {
        const i = @backingInt(id);
        const fresh: ?*View = r.buildView(id) catch &slow_view;
        const old = r.views[i].swap(fresh, .seq_cst);
        r.reads.synchronize();
        if (old) |v| if (v != &slow_view) v.destroy(r.gpa);
    }

    fn buildView(r: *Registry, id: hooks.Id) Allocator.Error!?*View {
        const slot = r.slots[@backingInt(id)];
        const live = r.scoped_live[@backingInt(id)];
        if (slot.active == null and slot.shadow == null and slot.rules == null and live == 0) return null;
        const v = try r.gpa.create(View);
        errdefer r.gpa.destroy(v);
        const entries = try r.gpa.alloc(View.Entry, live);
        var n: usize = 0;
        for (r.scoped.items) |scoped| {
            if (scoped.id != id or scoped.empty()) continue;
            entries[n] = .{ .slot = scoped, .active = retain(scoped.active), .shadow = retain(scoped.shadow), .epoch = scoped.counters.epoch.load(.acquire) };
            n += 1;
        }
        std.debug.assert(n == live);
        v.* = .{ .active = retain(slot.active), .shadow = retain(slot.shadow), .epoch = r.hook(id).counters.epoch.load(.acquire), .rules = if (slot.rules) |p| blk: {
            _ = p.refs.fetchAdd(1, .monotonic);
            break :blk p;
        } else null, .scoped = entries };
        return v;
    }

    fn retain(p: ?*Installed) ?*Installed {
        if (p) |installed| _ = installed.refs.fetchAdd(1, .monotonic);
        return p;
    }

    /// Sets how many observations of `id` produce one evaluation.
    pub fn setSampleEvery(r: *Registry, id: hooks.Id, every: u32) void {
        r.sample_every[@backingInt(id)].store(@max(1, every), .monotonic);
    }

    pub fn sampleEvery(r: *const Registry, id: hooks.Id) u32 {
        return r.sample_every[@backingInt(id)].load(.monotonic);
    }

    const Snapshot = struct {
        active: ?*Installed,
        shadow: ?*Installed,
        rules: ?*RuleSet,
        /// Where decisions are counted: the installation of the shadow
        /// policy if any, else of the active one, else the hook's.
        counters: ?*runtime.Counters = null,
        /// The epoch of those counters, read under the lock.
        epoch: u32 = 0,

        fn release(s: Snapshot, gpa: Allocator) void {
            if (s.active) |p| p.release(gpa);
            if (s.shadow) |p| p.release(gpa);
            if (s.rules) |p| p.release(gpa);
        }
    };

    fn snapshot(r: *Registry, id: hooks.Id) Snapshot {
        r.acquire();
        defer r.lock.unlock();
        const slot = r.slots[@backingInt(id)];
        if (slot.active) |p| _ = p.refs.fetchAdd(1, .monotonic);
        if (slot.shadow) |p| _ = p.refs.fetchAdd(1, .monotonic);
        if (slot.rules) |p| _ = p.refs.fetchAdd(1, .monotonic);
        return .{ .active = slot.active, .shadow = slot.shadow, .rules = slot.rules };
    }

    /// Resolves the active and the shadow policy for `ctx`, each to its most
    /// specific installation. Takes references like `snapshot`.
    fn snapshotIn(r: *Registry, id: hooks.Id, ctx: Context) Snapshot {
        r.acquire();
        defer r.lock.unlock();
        const cluster = r.slots[@backingInt(id)];
        var snap: Snapshot = .{ .active = cluster.active, .shadow = cluster.shadow, .rules = cluster.rules };
        if (r.scoped_live[@backingInt(id)] != 0) {
            var active_from: ?*ScopedSlot = null;
            var shadow_from: ?*ScopedSlot = null;
            var active_rank: u32 = rank_cluster_operator;
            var shadow_rank: u32 = rank_cluster_operator;
            if (cluster.active == null) active_rank = std.math.maxInt(u32);
            if (cluster.shadow == null) shadow_rank = std.math.maxInt(u32);
            for (r.scoped.items) |slot| {
                if (slot.id != id or slot.empty()) continue;
                const rank = rankIn(slot, ctx) orelse continue;
                if (slot.active != null and better(rank, slot, active_rank, active_from)) {
                    active_rank = rank;
                    active_from = slot;
                }
                if (slot.shadow != null and better(rank, slot, shadow_rank, shadow_from)) {
                    shadow_rank = rank;
                    shadow_from = slot;
                }
            }
            if (active_from) |slot| snap.active = slot.active;
            if (shadow_from) |slot| snap.shadow = slot.shadow;
            snap.counters = if (snap.shadow != null)
                (if (shadow_from) |slot| &slot.counters else null)
            else if (active_from) |slot| &slot.counters else null;
        }
        snap.epoch = (snap.counters orelse &r.hook(id).counters).epoch.load(.acquire);
        if (snap.active) |p| _ = p.refs.fetchAdd(1, .monotonic);
        if (snap.shadow) |p| _ = p.refs.fetchAdd(1, .monotonic);
        if (snap.rules) |p| _ = p.refs.fetchAdd(1, .monotonic);
        return snap;
    }

    // Lower is more specific. Agents rank by position in the context.
    const rank_cluster_operator: u32 = 2 * (max_context_agents + 1);
    const max_context_agents = 8;

    fn rankIn(slot: *const ScopedSlot, ctx: Context) ?u32 {
        const origin: u32 = @backingInt(slot.origin);
        switch (slot.kind) {
            .agent => for (ctx.agents[0..@min(ctx.agents.len, max_context_agents)], 0..) |agent, i| {
                if (std.mem.eql(u8, agent, slot.name())) return @as(u32, @intCast(i)) * 2 + origin;
            },
            .table => if (ctx.table) |table| if (std.mem.eql(u8, table, slot.name())) return 2 * max_context_agents + origin,
            .cluster => return rank_cluster_operator + origin,
        }
        return null;
    }

    /// Strictly more specific, or as specific from an extension whose name
    /// sorts first, so the choice among extensions is deterministic.
    fn better(rank: u32, slot: *const ScopedSlot, best_rank: u32, best: ?*const ScopedSlot) bool {
        if (rank != best_rank) return rank < best_rank;
        const current = best orelse return false;
        return std.mem.order(u8, slot.extension(), current.extension()) == .lt;
    }

    /// Decides with the installed policies. `override`, when given, replaces
    /// the active policy for this call (a request-scoped policy that already
    /// passed `compileChecked`).
    pub fn decide(r: *Registry, id: hooks.Id, input: []const Value, override: ?*const Program) runtime.Decision {
        return r.decideIn(id, input, override, .{});
    }

    /// Like `decide`, with table and agent policies that match `ctx`.
    pub fn decideIn(r: *Registry, id: hooks.Id, input: []const Value, override: ?*const Program, ctx: Context) runtime.Decision {
        const h = r.hook(id);
        const guard = r.reads.enter();
        const view = r.views[@backingInt(id)].load(.seq_cst) orelse {
            r.reads.exit(guard);
            return h.decideCounting(&h.counters, input, override, null, &.{});
        };
        if (view.slow) {
            r.reads.exit(guard);
            return r.decideLocked(id, input, override, ctx);
        }
        defer r.reads.exit(guard);
        var active = view.active;
        var shadow = view.shadow;
        var counters: ?*runtime.Counters = null;
        var epoch = view.epoch;
        if (view.scoped.len != 0) {
            var active_from: ?*ScopedSlot = null;
            var shadow_from: ?*ScopedSlot = null;
            var active_rank: u32 = if (view.active == null) std.math.maxInt(u32) else rank_cluster_operator;
            var shadow_rank: u32 = if (view.shadow == null) std.math.maxInt(u32) else rank_cluster_operator;
            for (view.scoped) |e| {
                const rank = rankIn(e.slot, ctx) orelse continue;
                if (e.active != null and better(rank, e.slot, active_rank, active_from)) {
                    active_rank = rank;
                    active_from = e.slot;
                    active = e.active;
                }
                if (e.shadow != null and better(rank, e.slot, shadow_rank, shadow_from)) {
                    shadow_rank = rank;
                    shadow_from = e.slot;
                    shadow = e.shadow;
                    epoch = e.epoch;
                }
            }
            counters = if (shadow != null)
                (if (shadow_from) |slot| &slot.counters else null)
            else if (active_from) |slot| &slot.counters else null;
        }
        const active_program: ?*const Program = override orelse if (active) |p| &p.program else null;
        return r.decideWith(id, counters orelse &h.counters, epoch, input, active_program, shadow, RuleSet.programSlice(view.rules), ctx);
    }

    /// Decides on the control or the canary arm. A unit joins an experiment
    /// when the resolved shadow policy runs a canary and the mechanism names
    /// the unit; `epoch` is the counters' epoch when the policies were read.
    fn decideWith(r: *Registry, id: hooks.Id, counters: *runtime.Counters, epoch: u32, input: []const Value, active: ?*const Program, shadow: ?*Installed, rules: []const Program, ctx: Context) runtime.Decision {
        const h = r.hook(id);
        const shadow_program: ?*const Program = if (shadow) |p| &p.program else null;
        const pct: u8 = if (shadow) |p| p.canary_pct else 0;
        if (pct == 0 or ctx.unit == 0) return h.decideArm(counters, input, active, shadow_program, rules, .control);
        const arm = armFor(ctx.unit, id, pct);
        var d = h.decideArm(counters, input, active, shadow_program, rules, arm);
        const e: Experiment = .{ .counters = counters, .epoch = epoch, .arm = arm };
        d.experiment = e;
        if (ctx.experiments) |set| set.add(id, e);
        return d;
    }

    /// The decision path while a hook has no view: snapshots under the lock.
    fn decideLocked(r: *Registry, id: hooks.Id, input: []const Value, override: ?*const Program, ctx: Context) runtime.Decision {
        const snap = r.snapshotIn(id, ctx);
        defer snap.release(r.gpa);
        const active: ?*const Program = override orelse if (snap.active) |p| &p.program else null;
        return r.decideWith(id, snap.counters orelse &r.hook(id).counters, snap.epoch, input, active, snap.shadow, RuleSet.programSlice(snap.rules), ctx);
    }

    /// Compiles and checks a policy against the built-in and current project
    /// rules. On success the caller owns the program.
    pub fn compileChecked(r: *Registry, gpa: Allocator, id: hooks.Id, source: []const u8, report: *Report) Allocator.Error!?Program {
        const h = r.hook(id);
        var diag: lang.Diagnostic = .{};
        var program = h.compilePolicy(gpa, source, &diag) catch |err| switch (err) {
            error.OutOfMemory => return error.OutOfMemory,
            else => {
                report.fromCompile("policy", &diag);
                return null;
            },
        };
        errdefer program.deinit(gpa);
        const snap = r.snapshot(id);
        defer snap.release(r.gpa);
        const result = try h.check(gpa, &program, RuleSet.programSlice(snap.rules), r.check_options);
        report.fromCheck(h, result, RuleSet.nameSlice(snap.rules), "policy");
        if (!report.ok()) {
            program.deinit(gpa);
            return null;
        }
        return program;
    }

    /// Whether an active or shadow policy is installed for `id`.
    /// Lock-free: mechanisms ask this on hot paths before building inputs.
    pub fn configured(r: *const Registry, id: hooks.Id) bool {
        return r.configured_mask.load(.acquire) & (@as(u64, 1) << @intCast(@backingInt(id))) != 0;
    }

    /// Called with the lock held after a slot changes.
    fn refreshConfigured(r: *Registry, id: hooks.Id) void {
        const slot = r.slots[@backingInt(id)];
        const bit = @as(u64, 1) << @intCast(@backingInt(id));
        var live: u32 = 0;
        var deciding = slot.active != null or canary(slot.shadow);
        for (r.scoped.items) |scoped| if (scoped.id == id and !scoped.empty()) {
            live += 1;
            deciding = deciding or scoped.active != null or canary(scoped.shadow);
        };
        r.scoped_live[@backingInt(id)] = live;
        if (slot.active != null or slot.shadow != null or live != 0)
            _ = r.configured_mask.fetchOr(bit, .release)
        else
            _ = r.configured_mask.fetchAnd(~bit, .release);
        if (deciding)
            _ = r.live_mask.fetchOr(bit, .release)
        else
            _ = r.live_mask.fetchAnd(~bit, .release);
    }

    fn canary(p: ?*Installed) bool {
        return if (p) |installed| installed.canary_pct > 0 else false;
    }

    /// Whether some decision on `id` can be a policy's rather than the
    /// mechanism's. Lock-free.
    pub fn isLive(r: *const Registry, id: hooks.Id) bool {
        return r.live_mask.load(.acquire) & (@as(u64, 1) << @intCast(@backingInt(id))) != 0;
    }

    comptime {
        std.debug.assert(hooks.count <= 64);
    }

    /// Like `compileChecked`, but shares results across calls with the same
    /// source. Request-scoped policies are checked once, not per decision.
    pub fn checkedPolicy(r: *Registry, id: hooks.Id, source: []const u8, report: *Report) Allocator.Error!?Checked {
        const hash = std.hash.Wyhash.hash(@backingInt(id), source);
        r.acquire();
        const epoch = r.rules_epoch;
        for (r.cache) |maybe| if (maybe) |c| {
            if (c.id == id and c.hash == hash and c.rules_epoch == epoch and std.mem.eql(u8, c.program.source, source)) {
                _ = c.refs.fetchAdd(1, .monotonic);
                r.lock.unlock();
                return .{ .cached = c };
            }
        };
        r.lock.unlock();
        const program = (try r.compileChecked(r.gpa, id, source, report)) orelse return null;
        const c = r.gpa.create(Cached) catch |err| {
            var p = program;
            p.deinit(r.gpa);
            return err;
        };
        // One reference for the cache, one for the caller.
        c.* = .{ .refs = .init(2), .id = id, .hash = hash, .rules_epoch = epoch, .program = program };
        r.acquire();
        const evicted = r.cache[r.cache_next];
        r.cache[r.cache_next] = c;
        r.cache_next = (r.cache_next + 1) % cache_size;
        r.lock.unlock();
        if (evicted) |e| e.release(r.gpa);
        return .{ .cached = c };
    }

    /// Checks without installing.
    pub fn check(r: *Registry, id: hooks.Id, source: []const u8) Allocator.Error!Report {
        var report: Report = .{};
        if (try r.compileChecked(r.gpa, id, source, &report)) |p| {
            var program = p;
            program.deinit(r.gpa);
        }
        return report;
    }

    /// Checks and, on success, installs a policy as active or shadow.
    pub fn install(r: *Registry, id: hooks.Id, mode: Mode, name: []const u8, source: []const u8) Allocator.Error!Report {
        return r.installIn(.cluster, id, mode, name, source);
    }

    /// Like `install`, at `scope`.
    pub fn installIn(r: *Registry, scope: Scope, id: hooks.Id, mode: Mode, name: []const u8, source: []const u8) Allocator.Error!Report {
        return r.installWith(scope, id, mode, name, source, .{});
    }

    /// Like `installIn`, with a canary for a shadow policy.
    pub fn installWith(r: *Registry, scope: Scope, id: hooks.Id, mode: Mode, name: []const u8, source: []const u8, options: InstallOptions) Allocator.Error!Report {
        var report: Report = .{};
        if (options.canary_pct > 0) {
            const def = hooks.definition(id);
            const problem: ?[]const u8 = if (mode != .shadow)
                "only a shadow policy runs as a canary"
            else if (!def.canary or def.shadow_only)
                "this hook's mechanism does not report outcomes, so it takes no canary"
            else if (options.canary_pct > max_canary_pct)
                "canary_pct must be at most 50"
            else
                null;
            if (problem) |message| {
                report.status = .unsupported_canary;
                report.setMessage("{s}: {s}", .{ def.name, message });
                return report;
            }
        }
        if (scope.problem(id)) |problem| {
            report.status = .unsupported_scope;
            report.setMessage("{s}: {s}", .{ hooks.definition(id).name, problem });
            return report;
        }
        if (mode == .active and hooks.definition(id).shadow_only) {
            report.status = .shadow_only;
            report.setMessage("{s} accepts shadow policies only", .{hooks.definition(id).name});
            return report;
        }
        const program = (try r.compileChecked(r.gpa, id, source, &report)) orelse return report;
        const installed = try r.gpa.create(Installed);
        installed.* = .{ .name = r.gpa.dupe(u8, name) catch |err| {
            r.gpa.destroy(installed);
            var p = program;
            p.deinit(r.gpa);
            return err;
        }, .program = program, .canary_pct = if (mode == .shadow) options.canary_pct else 0 };
        r.acquire();
        const place = (r.placeFor(scope, id, true) catch |err| {
            r.lock.unlock();
            installed.release(r.gpa);
            switch (err) {
                error.OutOfMemory => return error.OutOfMemory,
                error.TooManyScopedPolicies => {
                    report.status = .unsupported_scope;
                    report.setMessage("at most {d} table, agent and extension policies may be installed", .{max_scoped_slots});
                    return report;
                },
            }
        }).?;
        const previous = switch (mode) {
            .active => place.active.*,
            .shadow => place.shadow.*,
        };
        switch (mode) {
            .active => place.active.* = installed,
            .shadow => {
                place.shadow.* = installed;
                // Counters describe the shadow policy now installed.
                place.counters.resetShadow();
            },
        }
        r.refreshConfigured(id);
        r.publish(id);
        r.lock.unlock();
        if (previous) |p| p.release(r.gpa);
        report.setMessage("installed {s} policy {s} for {s}", .{ @tagName(mode), name, hooks.definition(id).name });
        return report;
    }

    const Place = struct {
        active: *?*Installed,
        shadow: *?*Installed,
        counters: *runtime.Counters,
    };

    /// The slot for `scope`, created when `create`. Called with the lock held.
    fn placeFor(r: *Registry, scope: Scope, id: hooks.Id, create: bool) error{ OutOfMemory, TooManyScopedPolicies }!?Place {
        if (scope.isClusterOperator()) {
            const slot = &r.slots[@backingInt(id)];
            return .{ .active = &slot.active, .shadow = &slot.shadow, .counters = &r.hook(id).counters };
        }
        var reusable: ?*ScopedSlot = null;
        for (r.scoped.items) |slot| {
            if (slot.matches(id, scope)) return .{ .active = &slot.active, .shadow = &slot.shadow, .counters = &slot.counters };
            if (reusable == null and slot.empty()) reusable = slot;
        }
        if (!create) return null;
        const slot = if (r.scoped.items.len < max_scoped_slots) blk: {
            try r.scoped.ensureUnusedCapacity(r.gpa, 1);
            const fresh = try r.gpa.create(ScopedSlot);
            r.scoped.appendAssumeCapacity(fresh);
            break :blk fresh;
        } else reusable orelse return error.TooManyScopedPolicies;
        // A reused slot keeps counting epochs, so an experiment unit of its
        // previous scope cannot record into this one.
        const epoch = slot.counters.epoch.load(.acquire);
        slot.* = .{ .id = id, .kind = scope.kind, .origin = scope.origin };
        slot.counters.epoch.store(epoch +% 1, .release);
        @memcpy(slot.name_buf[0..scope.name.len], scope.name);
        slot.name_len = @intCast(scope.name.len);
        @memcpy(slot.extension_buf[0..scope.extension.len], scope.extension);
        slot.extension_len = @intCast(scope.extension.len);
        return .{ .active = &slot.active, .shadow = &slot.shadow, .counters = &slot.counters };
    }

    /// Removes the active or shadow policy. Returns whether one was installed.
    pub fn uninstall(r: *Registry, id: hooks.Id, mode: Mode) bool {
        return r.uninstallIn(.cluster, id, mode);
    }

    pub fn uninstallIn(r: *Registry, scope: Scope, id: hooks.Id, mode: Mode) bool {
        r.acquire();
        const place = (r.placeFor(scope, id, false) catch unreachable) orelse {
            r.lock.unlock();
            return false;
        };
        const previous = switch (mode) {
            .active => place.active.*,
            .shadow => place.shadow.*,
        };
        switch (mode) {
            .active => place.active.* = null,
            .shadow => place.shadow.* = null,
        }
        r.refreshConfigured(id);
        r.publish(id);
        r.lock.unlock();
        if (previous) |p| {
            p.release(r.gpa);
            return true;
        }
        return false;
    }

    pub const Promotion = enum { promoted, no_shadow, shadow_only };

    /// Makes the shadow policy active.
    pub fn promote(r: *Registry, id: hooks.Id) Promotion {
        return r.promoteIn(.cluster, id);
    }

    pub fn promoteIn(r: *Registry, scope: Scope, id: hooks.Id) Promotion {
        if (hooks.definition(id).shadow_only) return .shadow_only;
        r.acquire();
        const place = (r.placeFor(scope, id, false) catch unreachable) orelse {
            r.lock.unlock();
            return .no_shadow;
        };
        const shadow = place.shadow.* orelse {
            r.lock.unlock();
            return .no_shadow;
        };
        const previous = place.active.*;
        place.active.* = shadow;
        place.shadow.* = null;
        place.counters.resetShadow();
        r.refreshConfigured(id);
        r.publish(id);
        r.lock.unlock();
        if (previous) |p| p.release(r.gpa);
        return .promoted;
    }

    /// For mechanisms that keep their own decision: when a policy is
    /// installed, evaluates the hook so shadow counters record agreement with
    /// the default, which mirrors the mechanism. The result is never used.
    pub fn observe(r: *Registry, id: hooks.Id, input: []const Value) void {
        r.observeIn(id, input, .{});
    }

    pub fn observeIn(r: *Registry, id: hooks.Id, input: []const Value, ctx: Context) void {
        _ = r.decideLive(id, input, ctx);
    }

    /// A live decision for a mechanism that keeps its own unless a policy
    /// decides: `value` is set when the active policy, or a canary, decided
    /// and kept every rule. With nothing that can decide, a sample of calls
    /// is evaluated for shadow evidence only.
    pub const Live = struct {
        value: ?Value = null,
        experiment: ?Experiment = null,
    };

    pub fn decideLive(r: *Registry, id: hooks.Id, input: []const Value, ctx: Context) Live {
        if (!r.configured(id)) return .{};
        if (!r.isLive(id) and !r.hook(id).counters.sample(r.sampleEvery(id))) return .{};
        const d = r.decideIn(id, input, null, ctx);
        return .{
            .value = switch (d.source) {
                .policy, .canary => d.value,
                .default, .fallback_violation => null,
            },
            .experiment = d.experiment,
        };
    }

    /// Replaces the project rules. The default policy and every installed
    /// policy must keep the new rules, so the fallback always does.
    pub fn setRules(r: *Registry, id: hooks.Id, defs: []const runtime.RuleDef) Allocator.Error!Report {
        var report: Report = .{};
        const h = r.hook(id);
        if (defs.len + h.rules.len > checker.max_rules) {
            report.status = .compile_error;
            report.setMessage("a hook accepts at most {d} rules", .{checker.max_rules - h.rules.len});
            return report;
        }
        const set = try r.gpa.create(RuleSet);
        set.* = .{ .names = &.{}, .sources = &.{}, .programs = &.{} };
        var built: usize = 0;
        var owned = false;
        defer if (!owned) {
            for (0..built) |i| {
                r.gpa.free(set.names[i]);
                r.gpa.free(set.sources[i]);
                set.programs[i].deinit(r.gpa);
            }
            r.gpa.free(set.names);
            r.gpa.free(set.sources);
            r.gpa.free(set.programs);
            r.gpa.destroy(set);
        };
        set.names = try r.gpa.alloc([]u8, defs.len);
        set.sources = try r.gpa.alloc([]u8, defs.len);
        set.programs = try r.gpa.alloc(Program, defs.len);
        for (defs, 0..) |d, i| {
            var diag: lang.Diagnostic = .{};
            const program = h.compileRule(r.gpa, d.source, &diag) catch |err| switch (err) {
                error.OutOfMemory => return error.OutOfMemory,
                else => {
                    report.fromCompile(d.name, &diag);
                    return report;
                },
            };
            set.programs[i] = program;
            set.names[i] = r.gpa.dupe(u8, d.name) catch |err| {
                set.programs[i].deinit(r.gpa);
                return err;
            };
            set.sources[i] = r.gpa.dupe(u8, d.source) catch |err| {
                set.programs[i].deinit(r.gpa);
                r.gpa.free(set.names[i]);
                return err;
            };
            built += 1;
        }
        // The default must satisfy the new rules: it is every fallback.
        const default_result = try h.check(r.gpa, &h.default, set.programs, r.check_options);
        if (!default_result.ok()) {
            report.fromCheck(h, default_result, @ptrCast(set.names), "the default policy");
            report.status = .rule_conflict;
            return report;
        }
        var installed: std.ArrayList(*Installed) = .empty;
        defer {
            for (installed.items) |p| p.release(r.gpa);
            installed.deinit(r.gpa);
        }
        try r.collectInstalled(id, &installed);
        for (installed.items) |p| {
            const result = try h.check(r.gpa, &p.program, set.programs, r.check_options);
            if (!result.ok()) {
                var what_buf: [2 * max_scope_name + 128]u8 = undefined;
                report.fromCheck(h, result, @ptrCast(set.names), r.describe(id, p, &what_buf));
                report.status = .rule_conflict;
                return report;
            }
        }
        r.acquire();
        const slot = &r.slots[@backingInt(id)];
        const previous = slot.rules;
        slot.rules = if (defs.len == 0) null else set;
        r.rules_epoch += 1;
        r.publish(id);
        r.lock.unlock();
        owned = defs.len != 0;
        if (previous) |p| p.release(r.gpa);
        report.setMessage("set {d} project rules for {s}", .{ defs.len, hooks.definition(id).name });
        return report;
    }

    /// Names an installed policy and where it is installed, for messages.
    fn describe(r: *Registry, id: hooks.Id, p: *const Installed, buf: []u8) []const u8 {
        r.acquire();
        defer r.lock.unlock();
        for (r.scoped.items) |slot| {
            if (slot.id != id or (slot.active != p and slot.shadow != p)) continue;
            return (if (slot.origin == .extension)
                std.fmt.bufPrint(buf, "installed policy {s} ({s} {s}, from extension {s})", .{ p.name, @tagName(slot.kind), slot.name(), slot.extension() })
            else
                std.fmt.bufPrint(buf, "installed policy {s} ({s} {s})", .{ p.name, @tagName(slot.kind), slot.name() })) catch "installed policy";
        }
        return std.fmt.bufPrint(buf, "installed policy {s}", .{p.name}) catch "installed policy";
    }

    /// References to every policy installed for `id`, at any scope.
    fn collectInstalled(r: *Registry, id: hooks.Id, out: *std.ArrayList(*Installed)) Allocator.Error!void {
        r.acquire();
        defer r.lock.unlock();
        try out.ensureUnusedCapacity(r.gpa, 2 + 2 * r.scoped.items.len);
        const cluster = r.slots[@backingInt(id)];
        for ([_]?*Installed{ cluster.active, cluster.shadow }) |maybe| if (maybe) |p| {
            _ = p.refs.fetchAdd(1, .monotonic);
            out.appendAssumeCapacity(p);
        };
        for (r.scoped.items) |slot| if (slot.id == id) {
            for ([_]?*Installed{ slot.active, slot.shadow }) |maybe| if (maybe) |p| {
                _ = p.refs.fetchAdd(1, .monotonic);
                out.appendAssumeCapacity(p);
            };
        };
    }

    /// Table, agent and extension installations of `id`, operators' first.
    /// Strings are copied into `arena`.
    pub fn scopedInfo(r: *Registry, arena: Allocator, id: hooks.Id) Allocator.Error![]ScopedInfo {
        var out: std.ArrayList(ScopedInfo) = .empty;
        r.acquire();
        defer r.lock.unlock();
        for ([_]Origin{ .operator, .extension }) |origin| for (r.scoped.items) |slot| {
            if (slot.id != id or slot.origin != origin or slot.empty()) continue;
            try out.append(arena, .{
                .scope = .{
                    .kind = slot.kind,
                    .name = try arena.dupe(u8, slot.name()),
                    .origin = slot.origin,
                    .extension = try arena.dupe(u8, slot.extension()),
                },
                .active = try copyActive(arena, slot.active),
                .shadow = try copyInfo(arena, slot.shadow),
                .counters = slot.counters.snapshot(),
            });
        };
        return out.items;
    }

    /// An active policy runs no canary, even one promoted from a canary.
    fn copyActive(a: Allocator, p: ?*Installed) Allocator.Error!?PolicyInfo {
        var out = (try copyInfo(a, p)) orelse return null;
        out.canary_pct = 0;
        return out;
    }

    fn copyInfo(a: Allocator, p: ?*Installed) Allocator.Error!?PolicyInfo {
        const installed = p orelse return null;
        return .{ .name = try a.dupe(u8, installed.name), .source = try a.dupe(u8, installed.program.source), .canary_pct = installed.canary_pct };
    }

    /// Describes one hook. Strings are copied into `arena`.
    pub fn info(r: *Registry, arena: Allocator, id: hooks.Id) Allocator.Error!HookInfo {
        const snap = r.snapshot(id);
        defer snap.release(r.gpa);
        var names: []const []const u8 = &.{};
        var sources: []const []const u8 = &.{};
        if (snap.rules) |set| {
            const n = try arena.alloc([]const u8, set.names.len);
            const s = try arena.alloc([]const u8, set.names.len);
            for (set.names, set.sources, n, s) |name, source, *dn, *ds| {
                dn.* = try arena.dupe(u8, name);
                ds.* = try arena.dupe(u8, source);
            }
            names = n;
            sources = s;
        }
        return .{
            .id = id,
            .active = try copyActive(arena, snap.active),
            .shadow = try copyInfo(arena, snap.shadow),
            .rule_names = names,
            .rule_sources = sources,
            .counters = r.hook(id).counters.snapshot(),
        };
    }
};

// ---------------------------------------------------------------- tests

const testing = std.testing;

test "registry installs only checked policies and enforces them" {
    var r = try Registry.init(testing.allocator);
    defer r.deinit();
    const T = hooks.CompactionTarget.T;
    const id = hooks.Id.agent_compaction_target;

    const bad = try r.install(id, .active, "thrash", "if s.messages_since_compaction >= 2 then 30 else 100");
    try testing.expectEqual(Status.violated, bad.status);
    try testing.expectEqualStrings("no_thrashing", bad.rule().?);
    try testing.expect(std.mem.indexOf(u8, bad.counterexample().?, "s.utilization_pct=") != null);
    try testing.expectEqualStrings("30", bad.output().?);

    const syntax = try r.install(id, .active, "typo", "if s.utilization_pct >= then 60 else 100");
    try testing.expectEqual(Status.compile_error, syntax.status);
    try testing.expect(syntax.offset > 0);

    const in = T.encode(.{ .utilization_pct = 90, .growth_pct = 50, .messages_since_compaction = 5, .compactable_units = 3 });
    try testing.expectEqual(@as(i64, 100), r.decide(id, &in, null).value);

    const good = try r.install(id, .active, "early", "if s.utilization_pct >= 85 and s.messages_since_compaction >= 2 then 60 else 100");
    try testing.expect(good.ok());
    const d = r.decide(id, &in, null);
    try testing.expectEqual(@as(i64, 60), d.value);
    try testing.expectEqual(runtime.Source.policy, d.source);

    // Shadow, then promote.
    try testing.expect((try r.install(id, .shadow, "earlier", "if s.utilization_pct >= 80 and s.messages_since_compaction >= 2 then 50 else 100")).ok());
    _ = r.decide(id, &in, null);
    try testing.expectEqual(@as(u64, 1), r.hook(id).counters.snapshot().shadow_disagreements);
    try testing.expectEqual(Registry.Promotion.promoted, r.promote(id));
    try testing.expectEqual(@as(i64, 50), r.decide(id, &in, null).value);

    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const described = try r.info(arena.allocator(), id);
    try testing.expectEqualStrings("earlier", described.active.?.name);
    try testing.expect(described.shadow == null);
    try testing.expect(r.uninstall(id, .active));
    try testing.expectEqual(@as(i64, 100), r.decide(id, &in, null).value);
}

test "registry project rules must hold for the default and installed policies" {
    var r = try Registry.init(testing.allocator);
    defer r.deinit();
    const id = hooks.Id.agent_compaction_target;
    try testing.expect((try r.install(id, .active, "early", "if s.utilization_pct >= 85 and s.messages_since_compaction >= 2 then 60 else 100")).ok());

    // Conflicts with the installed policy, which compacts to 60.
    const conflict = try r.setRules(id, &.{.{ .name = "never_below_70", .source = "out >= 70" }});
    try testing.expectEqual(Status.rule_conflict, conflict.status);
    try testing.expectEqualStrings("never_below_70", conflict.rule().?);

    // Accepted, then enforced on later installs.
    try testing.expect((try r.setRules(id, &.{.{ .name = "never_below_50", .source = "out >= 50" }})).ok());
    const rejected = try r.install(id, .active, "aggressive", "if s.utilization_pct >= 90 and s.messages_since_compaction >= 2 then 40 else 100");
    try testing.expectEqualStrings("never_below_50", rejected.rule().?);

    // Rules with a syntax error are not installed.
    const broken = try r.setRules(id, &.{.{ .name = "broken", .source = "out >=" }});
    try testing.expectEqual(Status.compile_error, broken.status);
    try testing.expect((try r.setRules(id, &.{})).ok());
}

test "registry caches request-scoped checks until rules change" {
    var r = try Registry.init(testing.allocator);
    defer r.deinit();
    var report: Report = .{};
    const source = "if s.utilization_pct >= 90 and s.messages_since_compaction >= 2 then 40 else 100";
    const a = (try r.checkedPolicy(.agent_compaction_target, source, &report)).?;
    const b = (try r.checkedPolicy(.agent_compaction_target, source, &report)).?;
    try testing.expectEqual(a.cached, b.cached);
    a.release(&r);
    b.release(&r);
    try testing.expect((try r.setRules(.agent_compaction_target, &.{.{ .name = "floor", .source = "out >= 50" }})).ok());
    try testing.expect((try r.checkedPolicy(.agent_compaction_target, source, &report)) == null);
    try testing.expectEqualStrings("floor", report.rule().?);
    for (0..cache_size + 3) |i| {
        var buf: [96]u8 = undefined;
        const s = try std.fmt.bufPrint(&buf, "if s.utilization_pct >= {d} then 100 else 100", .{i});
        const c = (try r.checkedPolicy(.agent_compaction_target, s, &report)).?;
        c.release(&r);
    }
}

test "registry compileChecked returns request-scoped programs" {
    var r = try Registry.init(testing.allocator);
    defer r.deinit();
    var report: Report = .{};
    var p = (try r.compileChecked(testing.allocator, .agent_unit_action, "if unit.age < 2 then skip else reduce", &report)).?;
    defer p.deinit(testing.allocator);
    const T = hooks.ContextUnitAction.T;
    const in = T.encode(.{ .mode = .compact, .utilization_pct = 120, .unit = .{ .age = 0, .messages = 2, .kbytes = 4, .is_turn = false, .has_tool_results = true } });
    try testing.expectEqual(hooks.UnitAction.skip, T.decode(r.decide(.agent_unit_action, &in, &p).value));
    try testing.expect((try r.compileChecked(testing.allocator, .agent_unit_action, "maybe", &report)) == null);
    try testing.expectEqual(Status.compile_error, report.status);
}

test "shadow-only hooks refuse active policies and count shadow disagreements" {
    var r = try Registry.init(testing.allocator);
    defer r.deinit();
    const T = hooks.L0Compaction.T;
    const id = hooks.Id.storage_l0_compaction;
    const eager = "if s.over_soft > 0 or s.over_hard > 0 then compact else wait";
    try testing.expectEqual(Status.shadow_only, (try r.install(id, .active, "eager", eager)).status);
    try testing.expect(!r.configured(id));

    // Not configured: observing evaluates nothing.
    const over = T.encode(hooks.L0Compaction.input(13, 8, 12, null, false));
    r.observe(id, &over);
    try testing.expectEqual(@as(u64, 0), r.hook(id).counters.snapshot().decisions);

    try testing.expect((try r.install(id, .shadow, "eager", eager)).ok());
    try testing.expectEqual(Registry.Promotion.shadow_only, r.promote(id));
    r.observe(id, &over);
    const near = T.encode(hooks.L0Compaction.input(10, 8, 12, null, false));
    r.observe(id, &near);
    const c = r.hook(id).counters.snapshot();
    try testing.expectEqual(@as(u64, 2), c.decisions);
    try testing.expectEqual(@as(u64, 2), c.shadow_evaluations);
    // Only the run over the soft limit alone disagrees with the default.
    try testing.expectEqual(@as(u64, 1), c.shadow_disagreements);
    try testing.expectEqual(@as(u64, 0), c.shadow_violations);
    try testing.expectEqual(@as(u64, 0), c.policy_decisions);
}

test "scoped policies resolve agent before table before cluster, operator before extension" {
    var r = try Registry.init(testing.allocator);
    defer r.deinit();
    const T = hooks.CompactionTarget.T;
    const id = hooks.Id.agent_compaction_target;
    const in = T.encode(.{ .utilization_pct = 95, .growth_pct = 50, .messages_since_compaction = 5, .compactable_units = 3 });
    const at = struct {
        fn src(comptime target: []const u8) []const u8 {
            return "if s.utilization_pct >= 90 and s.messages_since_compaction >= 2 then " ++ target ++ " else 100";
        }
    }.src;

    // Scopes the hook does not offer, and malformed names, are refused.
    try testing.expectEqual(Status.unsupported_scope, (try r.installIn(.{ .kind = .table, .name = "docs" }, id, .active, "t", at("60"))).status);
    try testing.expectEqual(Status.unsupported_scope, (try r.installIn(.{ .kind = .agent }, id, .active, "t", at("60"))).status);
    try testing.expectEqual(Status.unsupported_scope, (try r.installIn(.{ .origin = .extension }, id, .active, "t", at("60"))).status);
    // Scoped installs are checked like cluster ones.
    try testing.expectEqual(Status.violated, (try r.installIn(.{ .kind = .agent, .name = "research" }, id, .active, "t", "if s.messages_since_compaction >= 2 then 30 else 100")).status);

    try testing.expect((try r.installIn(.{ .origin = .extension, .extension = "ext-b" }, id, .active, "ext-b", at("80"))).ok());
    try testing.expect((try r.installIn(.{ .origin = .extension, .extension = "ext-a" }, id, .active, "ext-a", at("75"))).ok());
    try testing.expect(r.configured(id));
    // Among extensions at one scope, the first name wins.
    try testing.expectEqual(@as(i64, 75), r.decide(id, &in, null).value);
    // An operator policy beats extensions at the same scope.
    try testing.expect((try r.install(id, .active, "cluster", at("70"))).ok());
    try testing.expectEqual(@as(i64, 70), r.decide(id, &in, null).value);

    const research = Scope{ .kind = .agent, .name = "research" };
    const retrieval = Scope{ .kind = .agent, .name = "retrieval" };
    try testing.expect((try r.installIn(research, id, .active, "research", at("65"))).ok());
    try testing.expect((try r.installIn(retrieval, id, .active, "retrieval", at("60"))).ok());
    try testing.expect((try r.installIn(.{ .kind = .agent, .name = "retrieval", .origin = .extension, .extension = "ext-a" }, id, .active, "x", at("55"))).ok());

    // The innermost agent wins; operator before extension.
    try testing.expectEqual(@as(i64, 70), r.decideIn(id, &in, null, .{ .agents = &.{"query_builder"} }).value);
    try testing.expectEqual(@as(i64, 65), r.decideIn(id, &in, null, .{ .agents = &.{"research"} }).value);
    try testing.expectEqual(@as(i64, 60), r.decideIn(id, &in, null, .{ .agents = &.{ "retrieval", "research" } }).value);
    try testing.expectEqual(@as(i64, 65), r.decideIn(id, &in, null, .{ .agents = &.{ "query_builder", "research" } }).value);
    try testing.expect(r.uninstallIn(retrieval, id, .active));
    try testing.expect(!r.uninstallIn(retrieval, id, .active));
    try testing.expectEqual(@as(i64, 55), r.decideIn(id, &in, null, .{ .agents = &.{ "retrieval", "research" } }).value);

    // A scoped decision counts against the scoped installation.
    const before = r.hook(id).counters.snapshot().decisions;
    _ = r.decideIn(id, &in, null, .{ .agents = &.{"research"} });
    try testing.expectEqual(before, r.hook(id).counters.snapshot().decisions);

    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const listed = try r.scopedInfo(arena.allocator(), id);
    try testing.expectEqual(@as(usize, 4), listed.len);
    try testing.expectEqual(Origin.operator, listed[0].scope.origin);
    try testing.expectEqualStrings("research", listed[0].scope.name);
    try testing.expect(listed[0].counters.decisions >= 2);
    try testing.expectEqual(Origin.extension, listed[3].scope.origin);

    // Project rules cover scoped installations too.
    const conflict = try r.setRules(id, &.{.{ .name = "floor_62", .source = "out >= 62" }});
    try testing.expectEqual(Status.rule_conflict, conflict.status);
    // The message names the policy, its scope and the extension shipping it.
    try testing.expect(std.mem.indexOf(u8, conflict.message(), "installed policy x (agent retrieval, from extension ext-a)") != null);
}

test "scoped shadow policies resolve independently of the active policy and promote in place" {
    var r = try Registry.init(testing.allocator);
    defer r.deinit();
    const T = hooks.SplitShard.T;
    const id = hooks.Id.storage_split_shard;
    const docs = Scope{ .kind = .table, .name = "docs" };
    const eager = "if s.size_pct > 80 and s.shards_left > 0 then split else keep";
    try testing.expect((try r.installIn(docs, id, .shadow, "eager", eager)).ok());
    try testing.expect(r.configured(id));

    const near = T.encode(.{ .size_pct = 90, .shards = 2, .shards_left = 6, .kdocs = 10 });
    r.observeIn(id, &near, .{ .table = "logs" });
    try testing.expectEqual(@as(u64, 0), r.hook(id).counters.snapshot().shadow_evaluations);
    r.observeIn(id, &near, .{ .table = "docs" });
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const listed = try r.scopedInfo(arena.allocator(), id);
    try testing.expectEqual(@as(usize, 1), listed.len);
    try testing.expectEqual(@as(u64, 1), listed[0].counters.shadow_disagreements);

    // Storage hooks run live once promoted, in their own scope only.
    try testing.expectEqual(Registry.Promotion.promoted, r.promoteIn(docs, id));
    const split = @intFromEnum(hooks.SplitAction.split);
    try testing.expectEqual(@as(i64, split), r.decideLive(id, &near, .{ .table = "docs" }).value.?);
    try testing.expect(r.decideLive(id, &near, .{ .table = "logs" }).value == null);

    // Promotion moves a scoped shadow to the scoped active slot.
    const ct = hooks.Id.agent_compaction_target;
    const research = Scope{ .kind = .agent, .name = "research" };
    try testing.expect((try r.installIn(research, ct, .shadow, "s", "if s.utilization_pct >= 90 and s.messages_since_compaction >= 2 then 60 else 100")).ok());
    const in = hooks.CompactionTarget.T.encode(.{ .utilization_pct = 95, .growth_pct = 50, .messages_since_compaction = 5, .compactable_units = 3 });
    try testing.expectEqual(@as(i64, 100), r.decideIn(ct, &in, null, .{ .agents = &.{"research"} }).value);
    try testing.expectEqual(Registry.Promotion.promoted, r.promoteIn(research, ct));
    try testing.expectEqual(Registry.Promotion.no_shadow, r.promoteIn(research, ct));
    try testing.expectEqual(@as(i64, 60), r.decideIn(ct, &in, null, .{ .agents = &.{"research"} }).value);
    try testing.expectEqual(@as(i64, 100), r.decide(ct, &in, null).value);
    try testing.expect(r.uninstallIn(research, ct, .active));
    try testing.expect(!r.configured(ct));
}

test "decisions read published views while policies change on another thread" {
    if (@import("builtin").single_threaded) return error.SkipZigTest;
    var r = try Registry.init(testing.allocator);
    defer r.deinit();
    const id = hooks.Id.agent_compaction_target;
    const T = hooks.CompactionTarget.T;
    const in = T.encode(.{ .utilization_pct = 90, .growth_pct = 50, .messages_since_compaction = 5, .compactable_units = 3 });
    var stop: std.atomic.Value(bool) = .init(false);
    var bad: std.atomic.Value(bool) = .init(false);
    const Reader = struct {
        fn run(reg: *Registry, input: []const Value, done: *std.atomic.Value(bool), wrong: *std.atomic.Value(bool)) void {
            const agents = [_][]const u8{"research"};
            while (!done.load(.acquire)) {
                // Every policy installed below decides 60 or 100 here.
                const v = reg.decideIn(id, input, null, .{ .agents = &agents }).value;
                if (v != 60 and v != 100) wrong.store(true, .release);
            }
        }
    };
    var threads: [4]std.Thread = undefined;
    for (&threads) |*t| t.* = try std.Thread.spawn(.{}, Reader.run, .{ &r, &in, &stop, &bad });
    const early = "if s.utilization_pct >= 85 and s.messages_since_compaction >= 2 then 60 else 100";
    const agent: Scope = .{ .kind = .agent, .name = "research" };
    for (0..50) |_| {
        try testing.expect((try r.install(id, .active, "early", early)).ok());
        try testing.expect((try r.installIn(agent, id, .shadow, "agent", early)).ok());
        try testing.expectEqual(Registry.Promotion.promoted, r.promoteIn(agent, id));
        try testing.expect((try r.setRules(id, &.{.{ .name = "floor", .source = "out >= 50" }})).ok());
        _ = r.uninstall(id, .active);
        _ = r.uninstallIn(agent, id, .active);
        try testing.expect((try r.setRules(id, &.{})).ok());
    }
    stop.store(true, .release);
    for (threads) |t| t.join();
    try testing.expect(!bad.load(.acquire));
    try testing.expect(r.hook(id).counters.snapshot().decisions > 0);
}

test "observations of a sampled hook evaluate one in every n calls" {
    var r = try Registry.init(testing.allocator);
    defer r.deinit();
    const id = hooks.Id.storage_hbc_search_width;
    try testing.expectEqual(@as(u32, 16), r.sampleEvery(id));
    try testing.expectEqual(@as(u32, 1), r.sampleEvery(.storage_split_shard));
    try testing.expect((try r.install(id, .shadow, "wider", "if s.explicit or s.filtered then 100 else 200")).ok());
    const T = hooks.HbcSearchWidth.T;
    const in = T.encode(hooks.HbcSearchWidth.input(64, false, 10, 50_000, false));
    for (0..64) |_| r.observe(id, &in);
    const sampled = r.hook(id).counters.snapshot();
    try testing.expectEqual(@as(u64, 4), sampled.shadow_evaluations);
    try testing.expectEqual(@as(u64, 4), sampled.shadow_disagreements);
    r.setSampleEvery(id, 1);
    for (0..3) |_| r.observe(id, &in);
    try testing.expectEqual(@as(u64, 7), r.hook(id).counters.snapshot().shadow_evaluations);
}

test "a hook whose view cannot be built decides under the lock" {
    var r = try Registry.init(testing.allocator);
    defer r.deinit();
    const id = hooks.Id.agent_compaction_target;
    const T = hooks.CompactionTarget.T;
    const in = T.encode(.{ .utilization_pct = 90, .growth_pct = 50, .messages_since_compaction = 5, .compactable_units = 3 });
    try testing.expect((try r.install(id, .active, "early", "if s.utilization_pct >= 85 and s.messages_since_compaction >= 2 then 60 else 100")).ok());
    // Simulate a failed view allocation on the last change.
    const built = r.views[@backingInt(id)].swap(&slow_view, .seq_cst).?;
    built.destroy(r.gpa);
    try testing.expectEqual(@as(i64, 60), r.decide(id, &in, null).value);
    // The next change publishes a view again.
    _ = r.uninstall(id, .active);
    try testing.expect(r.views[@backingInt(id)].load(.seq_cst) == null);
    try testing.expectEqual(@as(i64, 100), r.decide(id, &in, null).value);
}
