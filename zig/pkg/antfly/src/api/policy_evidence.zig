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
const std = @import("std");
const agent_policy = @import("agent_policy.zig");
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
};

pub const Report = struct {
    node: u64,
    entries: []const Entry = &.{},
};

pub const Row = hooks.ReplicatedRow;

pub const Reply = struct {
    rows: []const Row = &.{},
};

pub const Digest = [16]u8;

pub fn policyDigest(name: []const u8, source: []const u8) Digest {
    var h = std.crypto.hash.sha2.Sha256.init(.{});
    h.update(name);
    h.update(&.{0});
    h.update(source);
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
        .policy = try arena.dupe(u8, &policyDigest(p.name, p.source)),
        .shadow_evaluations = c.shadow_evaluations,
        .shadow_disagreements = c.shadow_disagreements,
        .shadow_violations = c.shadow_violations,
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
        arena: std.heap.ArenaAllocator,
        entries: []const Entry,
    };

    const gpa = std.heap.page_allocator;

    /// Replaces `report.node`'s previous report. Reports from node 0 are
    /// ignored: the reporter does not know its identity.
    pub fn record(self: *Collector, report: Report, now_ns: u64) !void {
        if (report.node == 0) return;
        if (report.entries.len > max_entries) return error.InvalidPolicyEvidence;
        var arena = std.heap.ArenaAllocator.init(gpa);
        errdefer arena.deinit();
        const entries = try arena.allocator().alloc(Entry, report.entries.len);
        for (report.entries, entries) |e, *d| d.* = try copyEntry(arena.allocator(), e);
        platform_sync.lockYielding(&self.lock);
        defer self.lock.unlock();
        self.dropStale(now_ns);
        for (self.nodes.items) |*n| if (n.id == report.node) {
            n.arena.deinit();
            n.* = .{ .id = report.node, .at_ns = now_ns, .arena = arena, .entries = entries };
            return;
        };
        if (self.nodes.items.len >= max_nodes) return error.InvalidPolicyEvidence;
        try self.nodes.append(gpa, .{ .id = report.node, .at_ns = now_ns, .arena = arena, .entries = entries });
    }

    fn copyEntry(a: std.mem.Allocator, e: Entry) !Entry {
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
        ev.nodes += 1;
    }

    fn find(entries: []const Entry, ev: *const Evidence) ?Entry {
        const digest = policyDigest(ev.shadow.name, ev.shadow.source);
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

pub const Exchanger = struct {
    lock: std.atomic.Mutex = .unlocked,
    last_ns: std.atomic.Value(u64) = .init(0),
    /// The index of the node that answered last; tried first next time.
    leader_hint: usize = 0,
    /// Whether any exchange ever succeeded.
    connected: std.atomic.Value(bool) = .init(false),

    pub fn due(self: *Exchanger, now_ns: u64) bool {
        const previous = self.last_ns.load(.acquire);
        if (previous != 0 and now_ns -| previous < exchange_interval_ns) return false;
        return self.last_ns.cmpxchgStrong(previous, now_ns, .acq_rel, .acquire) == null;
    }

    /// Posts this node's report to each URI, starting with the last leader,
    /// until one answers; applies the replicated rows it returns. Returns
    /// whether a leader answered.
    pub fn exchange(self: *Exchanger, reg: *Registry, node: u64, uris: []const []const u8, transport: Transport, apply: *const fn (*Registry, []const Row) void) !bool {
        if (uris.len == 0) return false;
        if (!self.lock.tryLock()) return false;
        defer self.lock.unlock();
        var arena_impl = std.heap.ArenaAllocator.init(std.heap.page_allocator);
        defer arena_impl.deinit();
        const arena = arena_impl.allocator();
        const body = try std.json.Stringify.valueAlloc(arena, try localReport(arena, reg, node), .{});
        for (0..uris.len) |attempt| {
            const i = (self.leader_hint + attempt) % uris.len;
            const uri = try std.fmt.allocPrint(arena, "{s}{s}", .{ std.mem.trimEnd(u8, uris[i], "/"), route });
            const reply_body = (transport.post(transport.ptr, arena, uri, body) catch continue) orelse continue;
            const reply = std.json.parseFromSliceLeaky(Reply, arena, reply_body, .{ .ignore_unknown_fields = true, .allocate = .alloc_always }) catch continue;
            apply(reg, reply.rows);
            self.leader_hint = i;
            self.connected.store(true, .release);
            return true;
        }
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
    try collector.record(try std.json.parseFromSliceLeaky(Report, arena, wire, .{ .allocate = .alloc_always }), now);
    // Its own report is not counted twice.
    try collector.record(try localReport(arena, &reg, 1), now);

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
    try collector.record(try localReport(arena, &other, 2), now + 1);
    try testing.expectEqual(@as(u64, 1), (try collector.gather(arena, &reg, 1, now + 1))[0].evaluations);

    // Stale reports drop out.
    try testing.expectEqual(@as(usize, 2), collector.reporting(now + 1));
    try testing.expectEqual(@as(usize, 0), collector.reporting(now + stale_ns + 2));
    const too_many = try arena.alloc(Entry, max_entries + 1);
    @memset(too_many, .{ .hook = "x", .policy = "" });
    try testing.expectError(error.InvalidPolicyEvidence, collector.record(.{ .node = 3, .entries = too_many }, now));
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
            return "{\"rows\":[{\"key\":\"k\",\"value\":\"v\"}]}";
        }
    };
    var fake: Fake = .{ .gpa = testing.allocator };
    defer {
        for (fake.calls.items) |c| testing.allocator.free(c);
        fake.calls.deinit(testing.allocator);
    }
    const Applied = struct {
        var rows: usize = 0;
        fn apply(_: *Registry, r: []const Row) void {
            rows += r.len;
        }
    };
    var ex: Exchanger = .{};
    try testing.expect(ex.due(1));
    try testing.expect(!ex.due(2));
    const uris = [_][]const u8{ "http://down:1", "http://follower:1/", "http://leader:1" };
    try testing.expect(try ex.exchange(&reg, 7, &uris, .{ .ptr = &fake, .post = Fake.post }, Applied.apply));
    try testing.expectEqual(@as(usize, 1), Applied.rows);
    try testing.expectEqualStrings("http://follower:1" ++ route, fake.calls.items[1]);
    // The leader is asked first next time.
    try testing.expect(try ex.exchange(&reg, 7, &uris, .{ .ptr = &fake, .post = Fake.post }, Applied.apply));
    try testing.expectEqual(@as(usize, 4), fake.calls.items.len);
    try testing.expect(!try ex.exchange(&reg, 7, &.{}, .{ .ptr = &fake, .post = Fake.post }, Applied.apply));
}
