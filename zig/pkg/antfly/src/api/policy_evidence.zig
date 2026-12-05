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

//! Cluster-wide shadow evidence, and replicated policies for nodes without
//! a metadata replica.
//!
//! Every node counts shadow evaluations in its own registry, so one node's
//! counters say little about a policy that runs everywhere. On its
//! maintenance tick each node that knows the metadata nodes posts its shadow
//! counters to `route`; the metadata leader keeps the latest report per node
//! (in memory: a new leader has every node's report again within one
//! interval) and answers with the committed policy rows, which is how data
//! nodes, which have no metadata replica, receive operator policies.
//!
//! Counters are matched to the shadow policy they describe by a digest of
//! its name and source, and a registry resets a slot's shadow counters when
//! its shadow policy changes, so a report never mixes two policies'
//! evidence. Promotion recommendations and the promotion gate read
//! `gather`, which adds every fresh report to this node's own counters.
//!
//! The exchange sends little when little changes. A report carries only the
//! entries that changed since the last report the leader acknowledged
//! (`base`), and the entries removed since; the leader asks for a full report
//! when its copy is not at that base, as after a leader change or a lost
//! reply. A node holding the committed rows sends their digest and receives
//! rows only when they changed. The leader accepts reports only from nodes it
//! knows (`Collector.record`'s `member`).
const std = @import("std");
const agent_policy = @import("agent_policy.zig");
const policy_store = @import("policy_store.zig");
const platform_sync = @import("antfly_platform").sync;
const platform_time = @import("antfly_platform").time;
const policy = @import("antfly_local_sources").policy;
const hooks = policy.hooks;
const registry = policy.registry;
const Registry = agent_policy.Registry;

pub const route = "/internal/v1/policies/evidence";
pub const exchange_interval_ns: u64 = 15 * std.time.ns_per_s;
/// A node that stopped reporting no longer counts.
pub const stale_ns: u64 = 10 * std.time.ns_per_min;
pub const max_nodes = 512;
pub const max_entries = hooks.count + registry.max_scoped_slots;
pub const max_report_bytes = 1024 * 1024;

pub const Entry = struct {
    hook: []const u8,
    scope: registry.ScopeKind = .cluster,
    name: []const u8 = "",
    origin: registry.Origin = .operator,
    extension: []const u8 = "",
    /// Digest of the shadow policy's name and source.
    policy: []const u8,
    shadow_evaluations: u64 = 0,
    shadow_disagreements: u64 = 0,
    shadow_violations: u64 = 0,
    /// Outcomes of a canary's arms; null when the arm has no units.
    control: ?Arm = null,
    canary: ?Arm = null,
};

pub const Arm = policy.runtime.Counters.ArmTotals;

pub const Report = struct {
    node: u64,
    /// This report's number, increasing per node process.
    seq: u64 = 0,
    /// The acknowledged report `entries` and `removed` are relative to;
    /// 0 for a full report.
    base: u64 = 0,
    entries: []const Entry = &.{},
    /// Entries in the base report that are gone; only `hook` and the scope
    /// fields are meaningful.
    removed: []const Entry = &.{},
    /// Whether the node takes the committed rows, and the digest of the rows
    /// it holds.
    wants_rows: bool = false,
    rows_digest: []const u8 = "",
};

pub const Row = hooks.ReplicatedRow;

pub const Reply = struct {
    /// The report was recorded.
    accepted: bool = true,
    /// The leader has no copy at the report's base: send a full report.
    full_report: bool = false,
    rows_digest: []const u8 = "",
    /// The committed rows, when the node wants them and its digest differs.
    rows: ?[]const Row = null,
};

pub const Digest = [16]u8;

/// A digest of the shadow policy and its canary share, so evidence from a
/// different canary of the same policy is not combined. A policy without a
/// canary has the digest of its name and source alone.
pub fn policyDigest(name: []const u8, source: []const u8) Digest {
    return policyDigestWith(name, source, 0);
}

pub fn policyDigestWith(name: []const u8, source: []const u8, canary_pct: u8) Digest {
    var h = std.crypto.hash.sha2.Sha256.init(.{});
    h.update(name);
    h.update(&.{0});
    h.update(source);
    if (canary_pct > 0) h.update(&.{ 0, canary_pct });
    var full: [32]u8 = undefined;
    h.final(&full);
    return std.fmt.bytesToHex(full[0..8].*, .lower);
}

/// This node's shadow counters, one entry per installed shadow policy.
pub fn localReport(arena: std.mem.Allocator, reg: *Registry, node: u64) !Report {
    var entries: std.ArrayList(Entry) = .empty;
    for (std.enums.values(hooks.Id)) |id| {
        const name = hooks.definition(id).name;
        const info = try reg.info(arena, id);
        if (info.shadow) |p| try entries.append(arena, try entryFor(arena, name, .cluster, p, info.counters));
        for (try reg.scopedInfo(arena, id)) |s| if (s.shadow) |p| {
            try entries.append(arena, try entryFor(arena, name, s.scope, p, s.counters));
        };
    }
    return .{ .node = node, .entries = entries.items };
}

fn entryFor(arena: std.mem.Allocator, hook: []const u8, scope: registry.Scope, p: registry.PolicyInfo, c: policy.runtime.Counters.Snapshot) !Entry {
    return .{
        .hook = hook,
        .scope = scope.kind,
        .name = scope.name,
        .origin = scope.origin,
        .extension = scope.extension,
        .policy = try arena.dupe(u8, &policyDigestWith(p.name, p.source, p.canary_pct)),
        .shadow_evaluations = c.shadow_evaluations,
        .shadow_disagreements = c.shadow_disagreements,
        .shadow_violations = c.shadow_violations,
        .control = if (c.control.units > 0) c.control else null,
        .canary = if (c.canary.units > 0) c.canary else null,
    };
}

/// The evidence for one installed shadow policy.
pub const Evidence = struct {
    id: hooks.Id,
    scope: registry.Scope,
    shadow: registry.PolicyInfo,
    evaluations: u64,
    disagreements: u64,
    violations: u64,
    /// Nodes whose counters are included, this one counted.
    nodes: u32,
    /// Outcomes of a canary's arms, summed over the same nodes.
    control: Arm = .{},
    canary: Arm = .{},
};

/// The latest report of every other node, kept by the metadata leader.
pub const Collector = struct {
    lock: std.atomic.Mutex = .unlocked,
    nodes: std.ArrayList(Node) = .empty,
    /// This node's identity, when known; its own reports are not counted.
    local_node: std.atomic.Value(u64) = .init(0),

    const Node = struct {
        id: u64,
        at_ns: u64,
        seq: u64,
        arena: std.heap.ArenaAllocator,
        entries: []const Entry,
    };

    const gpa = std.heap.page_allocator;

    pub const Outcome = enum {
        recorded,
        /// A delta against a base this collector does not hold.
        needs_full,
        /// Node 0 (the reporter does not know its identity) or not a member.
        ignored,
    };

    /// Whether `node` belongs to the cluster; null accepts every node.
    pub const Membership = struct {
        ptr: *anyopaque,
        member: *const fn (ptr: *anyopaque, node: u64) bool,
    };

    /// Applies `report` to `report.node`'s copy: a full report replaces it,
    /// a delta updates it if it is at the delta's base.
    pub fn record(self: *Collector, report: Report, now_ns: u64, membership: ?Membership) !Outcome {
        if (report.node == 0) return .ignored;
        if (report.entries.len > max_entries or report.removed.len > max_entries) return error.InvalidPolicyEvidence;
        if (membership) |m| if (!m.member(m.ptr, report.node)) return .ignored;
        platform_sync.lockYielding(&self.lock);
        defer self.lock.unlock();
        self.dropStale(now_ns);
        var existing: ?*Node = null;
        for (self.nodes.items) |*n| if (n.id == report.node) {
            existing = n;
        };
        const full = report.base == 0;
        if (!full) {
            const n = existing orelse return .needs_full;
            if (n.seq != report.base) return .needs_full;
        }
        var arena = std.heap.ArenaAllocator.init(gpa);
        errdefer arena.deinit();
        const a = arena.allocator();
        var merged: std.ArrayList(Entry) = .empty;
        if (!full) for (existing.?.entries) |e| {
            if (findKey(report.removed, e) != null or findKey(report.entries, e) != null) continue;
            try merged.append(a, try copyEntry(a, e));
        };
        for (report.entries) |e| try merged.append(a, try copyEntry(a, e));
        if (merged.items.len > max_entries) return error.InvalidPolicyEvidence;
        if (existing) |n| {
            n.arena.deinit();
            n.* = .{ .id = report.node, .at_ns = now_ns, .seq = report.seq, .arena = arena, .entries = merged.items };
            return .recorded;
        }
        if (self.nodes.items.len >= max_nodes) return error.InvalidPolicyEvidence;
        try self.nodes.append(gpa, .{ .id = report.node, .at_ns = now_ns, .seq = report.seq, .arena = arena, .entries = merged.items });
        return .recorded;
    }

    /// The entry in `entries` for the same hook and installation as `e`.
    fn findKey(entries: []const Entry, e: Entry) ?Entry {
        for (entries) |x| if (sameKey(x, e)) return x;
        return null;
    }

    pub fn copyEntry(a: std.mem.Allocator, e: Entry) !Entry {
        var out = e;
        out.hook = try a.dupe(u8, e.hook);
        out.name = try a.dupe(u8, e.name);
        out.extension = try a.dupe(u8, e.extension);
        out.policy = try a.dupe(u8, e.policy);
        return out;
    }

    fn dropStale(self: *Collector, now_ns: u64) void {
        var i: usize = 0;
        while (i < self.nodes.items.len) {
            if (now_ns -| self.nodes.items[i].at_ns > stale_ns) {
                self.nodes.items[i].arena.deinit();
                _ = self.nodes.swapRemove(i);
            } else i += 1;
        }
    }

    pub fn reset(self: *Collector) void {
        platform_sync.lockYielding(&self.lock);
        defer self.lock.unlock();
        for (self.nodes.items) |*n| n.arena.deinit();
        self.nodes.clearAndFree(gpa);
    }

    /// Every shadow policy installed here, with this node's counters plus
    /// those of every fresh report from another node for the same policy at
    /// the same scope.
    pub fn gather(self: *Collector, arena: std.mem.Allocator, reg: *Registry, local_node: u64, now_ns: u64) ![]Evidence {
        const local = try localReport(arena, reg, local_node);
        var out: std.ArrayList(Evidence) = .empty;
        for (std.enums.values(hooks.Id)) |id| {
            const info = try reg.info(arena, id);
            if (info.shadow) |p| try out.append(arena, .{ .id = id, .scope = .cluster, .shadow = p, .evaluations = 0, .disagreements = 0, .violations = 0, .nodes = 0 });
            for (try reg.scopedInfo(arena, id)) |s| if (s.shadow) |p| {
                try out.append(arena, .{ .id = id, .scope = s.scope, .shadow = p, .evaluations = 0, .disagreements = 0, .violations = 0, .nodes = 0 });
            };
        }
        for (out.items) |*ev| if (find(local.entries, ev)) |e| add(ev, e);
        platform_sync.lockYielding(&self.lock);
        defer self.lock.unlock();
        self.dropStale(now_ns);
        for (self.nodes.items) |n| {
            if (n.id == local_node) continue;
            for (out.items) |*ev| if (find(n.entries, ev)) |e| add(ev, e);
        }
        return out.items;
    }

    fn add(ev: *Evidence, e: Entry) void {
        ev.evaluations +|= e.shadow_evaluations;
        ev.disagreements +|= e.shadow_disagreements;
        ev.violations +|= e.shadow_violations;
        if (e.control) |a| ev.control.add(a);
        if (e.canary) |a| ev.canary.add(a);
        ev.nodes += 1;
    }

    fn find(entries: []const Entry, ev: *const Evidence) ?Entry {
        const digest = policyDigestWith(ev.shadow.name, ev.shadow.source, ev.shadow.canary_pct);
        const name = hooks.definition(ev.id).name;
        for (entries) |e| {
            if (e.scope == ev.scope.kind and e.origin == ev.scope.origin and std.mem.eql(u8, e.hook, name) and
                std.mem.eql(u8, e.name, ev.scope.name) and std.mem.eql(u8, e.extension, ev.scope.extension) and
                std.mem.eql(u8, e.policy, &digest)) return e;
        }
        return null;
    }

    /// `gather` for this node, now.
    pub fn gatherNow(self: *Collector, arena: std.mem.Allocator, reg: *Registry) ![]Evidence {
        return self.gather(arena, reg, self.local_node.load(.acquire), platform_time.monotonicNs());
    }

    /// Nodes with a fresh report.
    pub fn reporting(self: *Collector, now_ns: u64) usize {
        platform_sync.lockYielding(&self.lock);
        defer self.lock.unlock();
        self.dropStale(now_ns);
        return self.nodes.items.len;
    }
};

pub var shared: Collector = .{};

/// The client side of the exchange: one POST of this node's report.
pub const Transport = struct {
    ptr: *anyopaque,
    /// Returns the reply body for a 200, null when the node is not the
    /// metadata leader or does not serve the route.
    post: *const fn (ptr: *anyopaque, arena: std.mem.Allocator, uri: []const u8, body: []const u8) anyerror!?[]const u8,
};

fn sameKey(a: Entry, b: Entry) bool {
    return a.scope == b.scope and a.origin == b.origin and std.mem.eql(u8, a.hook, b.hook) and
        std.mem.eql(u8, a.name, b.name) and std.mem.eql(u8, a.extension, b.extension);
}

fn sameEntry(a: Entry, b: Entry) bool {
    return sameKey(a, b) and std.mem.eql(u8, a.policy, b.policy) and a.shadow_evaluations == b.shadow_evaluations and
        a.shadow_disagreements == b.shadow_disagreements and a.shadow_violations == b.shadow_violations and
        sameArm(a.control, b.control) and sameArm(a.canary, b.canary);
}

fn sameArm(a: ?Arm, b: ?Arm) bool {
    const x = a orelse Arm{};
    const y = b orelse Arm{};
    return std.meta.eql(x, y);
}

/// Applies the committed rows a leader sent.
pub const Apply = struct {
    ptr: ?*anyopaque = null,
    apply: *const fn (ptr: ?*anyopaque, reg: *Registry, rows: []const Row) void,
};

/// The metadata leader's side of the exchange: records `report` in
/// `collector` and answers with the committed rows from `store` when the
/// node wants them and holds others. `error.NotLeader` when `store` cannot
/// read through the leader.
pub fn answer(arena: std.mem.Allocator, collector: *Collector, store: *policy_store.Store, report: Report, now_ns: u64, membership: ?Collector.Membership) !Reply {
    const outcome = try collector.record(report, now_ns, membership);
    if (outcome == .ignored) return error.PolicyEvidenceFromUnknownNode;
    var reply: Reply = .{ .accepted = outcome == .recorded, .full_report = outcome == .needs_full };
    if (report.wants_rows) {
        const committed = try store.committedRows(arena, if (report.rows_digest.len > 0) report.rows_digest else null);
        reply.rows_digest = try arena.dupe(u8, &committed.digest);
        reply.rows = committed.rows;
    }
    return reply;
}

pub const Exchanger = struct {
    lock: std.atomic.Mutex = .unlocked,
    last_ns: std.atomic.Value(u64) = .init(0),
    /// The index of the node that answered last; tried first next time.
    leader_hint: usize = 0,
    /// Whether any exchange ever succeeded.
    connected: std.atomic.Value(bool) = .init(false),
    /// The last report a leader acknowledged, which the next one is a delta
    /// against; `acked_seq` 0 means send a full report.
    acked_arena: ?std.heap.ArenaAllocator = null,
    acked: []const Entry = &.{},
    acked_seq: u64 = 0,
    next_seq: u64 = 1,
    rows_digest: [16]u8 = @splat('0'),
    has_rows: bool = false,

    pub fn due(self: *Exchanger, now_ns: u64) bool {
        const previous = self.last_ns.load(.acquire);
        if (previous != 0 and now_ns -| previous < exchange_interval_ns) return false;
        return self.last_ns.cmpxchgStrong(previous, now_ns, .acq_rel, .acquire) == null;
    }

    pub fn deinit(self: *Exchanger) void {
        if (self.acked_arena) |*a| a.deinit();
        self.acked_arena = null;
        self.acked = &.{};
        self.acked_seq = 0;
    }

    /// The report to send: entries changed since the acknowledged report,
    /// or all of them.
    fn reportFor(self: *Exchanger, arena: std.mem.Allocator, current: Report, full: bool, wants_rows: bool) !Report {
        var out = current;
        out.seq = self.next_seq;
        self.next_seq += 1;
        out.wants_rows = wants_rows;
        out.rows_digest = if (wants_rows and self.has_rows) try arena.dupe(u8, &self.rows_digest) else "";
        if (full or self.acked_seq == 0) return out;
        out.base = self.acked_seq;
        var changed: std.ArrayList(Entry) = .empty;
        for (current.entries) |e| {
            const before = findIn(self.acked, e);
            if (before == null or !sameEntry(before.?, e)) try changed.append(arena, e);
        }
        var removed: std.ArrayList(Entry) = .empty;
        for (self.acked) |e| if (findIn(current.entries, e) == null) try removed.append(arena, e);
        out.entries = changed.items;
        out.removed = removed.items;
        return out;
    }

    fn findIn(entries: []const Entry, e: Entry) ?Entry {
        for (entries) |x| if (sameKey(x, e)) return x;
        return null;
    }

    fn acknowledge(self: *Exchanger, current: Report, seq: u64) !void {
        var arena = std.heap.ArenaAllocator.init(std.heap.page_allocator);
        errdefer arena.deinit();
        const entries = try arena.allocator().alloc(Entry, current.entries.len);
        for (current.entries, entries) |e, *d| d.* = try Collector.copyEntry(arena.allocator(), e);
        if (self.acked_arena) |*old| old.deinit();
        self.acked_arena = arena;
        self.acked = entries;
        self.acked_seq = seq;
    }

    /// Posts this node's report to each URI, starting with the last leader,
    /// until one answers; applies the replicated rows it returns when
    /// `wants_rows`. Returns whether a leader answered.
    pub fn exchange(self: *Exchanger, reg: *Registry, node: u64, uris: []const []const u8, transport: Transport, wants_rows: bool, apply: Apply) !bool {
        if (uris.len == 0) return false;
        if (!self.lock.tryLock()) return false;
        defer self.lock.unlock();
        var arena_impl = std.heap.ArenaAllocator.init(std.heap.page_allocator);
        defer arena_impl.deinit();
        const arena = arena_impl.allocator();
        const current = try localReport(arena, reg, node);
        for (0..uris.len) |attempt| {
            const i = (self.leader_hint + attempt) % uris.len;
            const uri = try std.fmt.allocPrint(arena, "{s}{s}", .{ std.mem.trimEnd(u8, uris[i], "/"), route });
            // A delta first; a full report if the leader is not at its base.
            for ([_]bool{ false, true }) |full| {
                const report = try self.reportFor(arena, current, full, wants_rows);
                const body = try std.json.Stringify.valueAlloc(arena, report, .{ .emit_null_optional_fields = false });
                const reply_body = (transport.post(transport.ptr, arena, uri, body) catch break) orelse break;
                const reply = std.json.parseFromSliceLeaky(Reply, arena, reply_body, .{ .ignore_unknown_fields = true, .allocate = .alloc_always }) catch break;
                if (reply.full_report and !full) continue;
                if (reply.accepted) try self.acknowledge(current, report.seq) else self.acked_seq = 0;
                if (wants_rows) if (reply.rows) |rows| {
                    apply.apply(apply.ptr, reg, rows);
                    if (reply.rows_digest.len == self.rows_digest.len) {
                        @memcpy(&self.rows_digest, reply.rows_digest);
                        self.has_rows = true;
                    }
                };
                self.leader_hint = i;
                self.connected.store(true, .release);
                return true;
            }
        }
        // No leader answered; the next report starts from what was last
        // acknowledged, which a leader that recorded a lost report rejects.
        return false;
    }
};

pub var exchanger: Exchanger = .{};

// ---------------------------------------------------------------- tests

const testing = std.testing;

test "policy evidence sums every node's counters for the same shadow policy" {
    var reg = try Registry.init(testing.allocator);
    defer reg.deinit();
    var other = try Registry.init(testing.allocator);
    defer other.deinit();
    const id = hooks.Id.agent_model_tier;
    const cheap = "if s.spend_room_pct < 50 then s.chain_links - 1 else 0";
    const research: registry.Scope = .{ .kind = .agent, .name = "research" };
    for ([_]*Registry{ &reg, &other }) |r| {
        try testing.expect((try r.install(id, .shadow, "cheap", cheap)).ok());
        try testing.expect((try r.installIn(research, id, .shadow, "cheap", cheap)).ok());
    }
    const T = hooks.ModelTier.T;
    const low = T.encode(.{ .role = .generation, .chain_links = 2, .calls = 1, .spend_room_pct = 10 });
    const high = T.encode(.{ .role = .generation, .chain_links = 2, .calls = 1, .spend_room_pct = 90 });
    _ = reg.decide(id, &low, null);
    _ = other.decide(id, &high, null);
    _ = other.decide(id, &high, null);
    _ = other.decideIn(id, &low, null, .{ .agents = &.{"research"} });

    var arena_impl = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena_impl.deinit();
    const arena = arena_impl.allocator();
    var collector: Collector = .{};
    defer collector.reset();
    const now: u64 = 100 * std.time.ns_per_s;
    // The other node's report travels as JSON.
    const wire = try std.json.Stringify.valueAlloc(arena, try localReport(arena, &other, 2), .{});
    _ = try collector.record(try std.json.parseFromSliceLeaky(Report, arena, wire, .{ .allocate = .alloc_always }), now, null);
    // Its own report is not counted twice.
    _ = try collector.record(try localReport(arena, &reg, 1), now, null);

    const evidence = try collector.gather(arena, &reg, 1, now);
    try testing.expectEqual(@as(usize, 2), evidence.len);
    try testing.expectEqual(registry.ScopeKind.cluster, evidence[0].scope.kind);
    try testing.expectEqual(@as(u64, 3), evidence[0].evaluations);
    try testing.expectEqual(@as(u64, 1), evidence[0].disagreements);
    try testing.expectEqual(@as(u32, 2), evidence[0].nodes);
    try testing.expectEqualStrings("research", evidence[1].scope.name);
    try testing.expectEqual(@as(u64, 1), evidence[1].evaluations);

    // A different shadow policy on the other node is not this one's evidence.
    try testing.expect((try other.install(id, .shadow, "cheaper", "if s.spend_room_pct < 60 then s.chain_links - 1 else 0")).ok());
    _ = other.decide(id, &high, null);
    _ = try collector.record(try localReport(arena, &other, 2), now + 1, null);
    try testing.expectEqual(@as(u64, 1), (try collector.gather(arena, &reg, 1, now + 1))[0].evaluations);

    // Stale reports drop out.
    try testing.expectEqual(@as(usize, 2), collector.reporting(now + 1));
    try testing.expectEqual(@as(usize, 0), collector.reporting(now + stale_ns + 2));
    const too_many = try arena.alloc(Entry, max_entries + 1);
    @memset(too_many, .{ .hook = "x", .policy = "" });
    try testing.expectError(error.InvalidPolicyEvidence, collector.record(.{ .node = 3, .entries = too_many }, now, null));
}

test "policy evidence exchange tries each node until the leader answers and applies its rows" {
    var reg = try Registry.init(testing.allocator);
    defer reg.deinit();
    const Fake = struct {
        calls: std.ArrayList([]const u8) = .empty,
        gpa: std.mem.Allocator,
        fn post(ptr: *anyopaque, arena: std.mem.Allocator, uri: []const u8, body: []const u8) anyerror!?[]const u8 {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            try self.calls.append(self.gpa, try self.gpa.dupe(u8, uri));
            _ = try std.json.parseFromSliceLeaky(Report, arena, body, .{ .allocate = .alloc_always });
            if (std.mem.startsWith(u8, uri, "http://down")) return error.ConnectionRefused;
            if (!std.mem.startsWith(u8, uri, "http://leader")) return null;
            return "{\"rows_digest\":\"00112233445566ff\",\"rows\":[{\"key\":\"k\",\"value\":\"v\"}]}";
        }
    };
    var fake: Fake = .{ .gpa = testing.allocator };
    defer {
        for (fake.calls.items) |c| testing.allocator.free(c);
        fake.calls.deinit(testing.allocator);
    }
    const Applied = struct {
        var rows: usize = 0;
        fn apply(_: ?*anyopaque, _: *Registry, r: []const Row) void {
            rows += r.len;
        }
    };
    var ex: Exchanger = .{};
    defer ex.deinit();
    try testing.expect(ex.due(1));
    try testing.expect(!ex.due(2));
    const uris = [_][]const u8{ "http://down:1", "http://follower:1/", "http://leader:1" };
    try testing.expect(try ex.exchange(&reg, 7, &uris, .{ .ptr = &fake, .post = Fake.post }, true, .{ .apply = Applied.apply }));
    try testing.expectEqual(@as(usize, 1), Applied.rows);
    try testing.expectEqualStrings("http://follower:1" ++ route, fake.calls.items[1]);
    // The leader is asked first next time.
    try testing.expect(try ex.exchange(&reg, 7, &uris, .{ .ptr = &fake, .post = Fake.post }, true, .{ .apply = Applied.apply }));
    try testing.expectEqual(@as(usize, 4), fake.calls.items.len);
    try testing.expectEqualStrings("00112233445566ff", &ex.rows_digest);
    try testing.expect(!try ex.exchange(&reg, 7, &.{}, .{ .ptr = &fake, .post = Fake.post }, true, .{ .apply = Applied.apply }));
}

test "policy evidence reports send only changes against the acknowledged report" {
    var reg = try Registry.init(testing.allocator);
    defer reg.deinit();
    const id = hooks.Id.agent_model_tier;
    const research: registry.Scope = .{ .kind = .agent, .name = "research" };
    try testing.expect((try reg.install(id, .shadow, "cheap", "if s.spend_room_pct < 50 then s.chain_links - 1 else 0")).ok());
    try testing.expect((try reg.installIn(research, id, .shadow, "cheap", "if s.spend_room_pct < 50 then s.chain_links - 1 else 0")).ok());
    const T = hooks.ModelTier.T;
    const low = T.encode(.{ .role = .generation, .chain_links = 2, .calls = 1, .spend_room_pct = 10 });

    // The leader side: a collector behind a fake transport, with a
    // membership check and a switch that simulates a leader change.
    const Leader = struct {
        collector: Collector = .{},
        now: u64 = 1,
        bodies: usize = 0,
        last_entries: usize = 0,
        last_removed: usize = 0,
        rows_sent: usize = 0,
        fn member(_: *anyopaque, node: u64) bool {
            return node == 7;
        }
        fn post(ptr: *anyopaque, arena: std.mem.Allocator, _: []const u8, body: []const u8) anyerror!?[]const u8 {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.bodies += 1;
            const report = try std.json.parseFromSliceLeaky(Report, arena, body, .{ .allocate = .alloc_always });
            self.last_entries = report.entries.len;
            self.last_removed = report.removed.len;
            const outcome = try self.collector.record(report, self.now, .{ .ptr = self, .member = member });
            const digest = "aaaaaaaaaaaaaaaa";
            const send_rows = report.wants_rows and !std.mem.eql(u8, report.rows_digest, digest);
            if (send_rows) self.rows_sent += 1;
            const reply: Reply = .{
                .accepted = outcome == .recorded,
                .full_report = outcome == .needs_full,
                .rows_digest = digest,
                .rows = if (send_rows) &.{} else null,
            };
            return try std.json.Stringify.valueAlloc(arena, reply, .{});
        }
    };
    var leader: Leader = .{};
    defer leader.collector.reset();
    const Applied = struct {
        fn apply(_: ?*anyopaque, _: *Registry, _: []const Row) void {}
    };
    var ex: Exchanger = .{};
    defer ex.deinit();
    const uris = [_][]const u8{"http://leader:1"};
    const transport: Transport = .{ .ptr = &leader, .post = Leader.post };

    // First exchange: the node has no acknowledged base, so it is full.
    _ = reg.decide(id, &low, null);
    try testing.expect(try ex.exchange(&reg, 7, &uris, transport, true, .{ .apply = Applied.apply }));
    try testing.expectEqual(@as(usize, 2), leader.last_entries);
    try testing.expectEqual(@as(usize, 1), leader.rows_sent);

    // Nothing changed: an empty delta, and no rows.
    try testing.expect(try ex.exchange(&reg, 7, &uris, transport, true, .{ .apply = Applied.apply }));
    try testing.expectEqual(@as(usize, 0), leader.last_entries);
    try testing.expectEqual(@as(usize, 1), leader.rows_sent);

    // One installation's counters changed; one shadow policy went away.
    _ = reg.decide(id, &low, null);
    _ = reg.uninstallIn(research, id, .shadow);
    try testing.expect(try ex.exchange(&reg, 7, &uris, transport, true, .{ .apply = Applied.apply }));
    try testing.expectEqual(@as(usize, 1), leader.last_entries);
    try testing.expectEqual(@as(usize, 1), leader.last_removed);
    var arena_impl = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena_impl.deinit();
    const evidence = try leader.collector.gather(arena_impl.allocator(), &reg, 1, leader.now);
    try testing.expectEqual(@as(usize, 1), evidence.len);
    // The local registry (node 1) and node 7's report: 2 + 2.
    try testing.expectEqual(@as(u64, 4), evidence[0].evaluations);

    // A new leader holds nothing: the delta is refused and a full report
    // follows in the same exchange.
    leader.collector.reset();
    const before = leader.bodies;
    try testing.expect(try ex.exchange(&reg, 7, &uris, transport, true, .{ .apply = Applied.apply }));
    try testing.expectEqual(before + 2, leader.bodies);
    try testing.expectEqual(@as(usize, 1), leader.last_entries);
    try testing.expectEqual(@as(usize, 1), leader.collector.reporting(leader.now));

    // A report from a node outside the cluster is not recorded.
    try testing.expectEqual(Collector.Outcome.ignored, try leader.collector.record(.{ .node = 9 }, leader.now, .{ .ptr = &leader, .member = Leader.member }));
}
