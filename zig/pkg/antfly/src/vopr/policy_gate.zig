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

//! The leader-only promotion gate across leadership changes. Three metadata
//! nodes and one data-only node each run the production policy registry,
//! replicated store, evidence collector and exchanger, and promotion gate,
//! over a job-state model that fences writes by term the way the metadata
//! Raft group does. VOPR chooses the order of elections, traffic, evidence
//! exchanges (some losing their reply), follower syncs and gate runs; a
//! deposed leader keeps believing it leads until it learns otherwise.
//!
//! Properties: no policy change commits outside the current leader's term;
//! a promotion is made only on cluster evidence meeting the thresholds; a
//! shadow policy is promoted at most once; no node runs a promotion that was
//! not committed; a storage hook the operator did not opt in is never
//! promoted, however clean its evidence. A scripted history checks that a promotion survives a
//! leader change and reaches the data node, which has no replica.
const std = @import("std");
const vopr = @import("vopr");
const job_state = @import("../metadata/job_state.zig");
const agent_policy = @import("../api/agent_policy.zig");
const policy_admin = @import("../api/policy_admin.zig");
const policy_store = @import("../api/policy_store.zig");
const policy_evidence = @import("../api/policy_evidence.zig");
const policy_automation = @import("../api/policy_automation.zig");
const hooks = agent_policy.hooks;
const Registry = agent_policy.Registry;

const hook: hooks.Id = .agent_model_tier;
const candidate = "cheap";
const candidate_source = "if s.spend_room_pct < 50 then s.chain_links - 1 else 0";
/// A storage shadow policy that always agrees with the default; the gate
/// configuration does not list its hook.
const storage_hook: hooks.Id = .storage_split_shard;
const storage_source = "if s.size_pct > 200 and s.shards_left > 0 then split else keep";
const promotion: policy_automation.Config.Promotion = .{
    .enabled = true,
    .min_evaluations = 12,
    .min_nodes = 2,
    .max_disagreement_pct = 50,
};
const metadata_nodes = 3;
const node_count = metadata_nodes + 1;
const data_node = metadata_nodes;
const uris = [_][]const u8{ "sim://node-0", "sim://node-1", "sim://node-2" };

/// Committed rows with the metadata group's fencing: only the current
/// leader reads through the group, and a write carries the writer's term.
const JobState = struct {
    rows: std.StringHashMapUnmanaged([]u8) = .empty,
    term: u64 = 0,
    leader: usize = 0,
    /// A write accepted from a node that was not the leader of the term.
    unfenced_write: bool = false,
    gpa: std.mem.Allocator,

    fn deinit(self: *JobState) void {
        var it = self.rows.iterator();
        while (it.next()) |e| {
            self.gpa.free(e.key_ptr.*);
            self.gpa.free(e.value_ptr.*);
        }
        self.rows.deinit(self.gpa);
    }

    /// The rows as a follower's replica holds them.
    fn list(self: *JobState, a: std.mem.Allocator) ![]const policy_store.Row {
        var out: std.ArrayList(policy_store.Row) = .empty;
        var it = self.rows.iterator();
        while (it.next()) |e| try out.append(a, .{ .key = e.key_ptr.*, .value = e.value_ptr.* });
        return out.items;
    }

    const View = struct {
        state: *JobState,
        node: usize,

        fn get(raw: *anyopaque, a: std.mem.Allocator, key: []const u8) anyerror!?[]u8 {
            const self: *View = @ptrCast(@alignCast(raw));
            if (self.node != self.state.leader) return error.NotLeader;
            return if (self.state.rows.get(key)) |v| try a.dupe(u8, v) else null;
        }
        fn scan(_: *anyopaque, a: std.mem.Allocator, _: ?[]const u8) anyerror![]u8 {
            return a.dupe(u8, "{\"rows\":[]}");
        }
        fn cas(raw: *anyopaque, key: []const u8, expected: ?[]const u8, value: []const u8, term: u64) anyerror!bool {
            const self: *View = @ptrCast(@alignCast(raw));
            const st = self.state;
            if (self.node != st.leader or term != st.term) return error.NotLeader;
            const current = st.rows.get(key);
            if (current) |bytes| {
                const d = job_state.digest(bytes);
                if (expected == null or !std.mem.eql(u8, &d, expected.?)) return false;
            } else if (expected != null) return false;
            const gop = try st.rows.getOrPut(st.gpa, key);
            if (gop.found_existing) st.gpa.free(gop.value_ptr.*) else gop.key_ptr.* = try st.gpa.dupe(u8, key);
            gop.value_ptr.* = try st.gpa.dupe(u8, value);
            return true;
        }
    };
};

const Node = struct {
    reg: Registry,
    store: policy_store.Store = .{},
    collector: policy_evidence.Collector = .{},
    exchanger: policy_evidence.Exchanger = .{},
    automation: policy_automation.Automation = .{},
    view: JobState.View,
};

pub const Scenario = struct {
    pub const name: []const u8 = "policy-gate";
    pub const version: u32 = 2;
    const fenced_id = vopr.id.stable(name, "changes-commit-in-the-leaders-term");
    const evidence_id = vopr.id.stable(name, "promotion-meets-the-thresholds");
    const once_id = vopr.id.stable(name, "promoted-at-most-once");
    const committed_id = vopr.id.stable(name, "nodes-run-only-committed-promotions");
    const storage_id = vopr.id.stable(name, "storage-hooks-promote-only-when-opted-in");
    pub const properties = &[_]vopr.property.Declaration{
        .{ .id = fenced_id, .name = name ++ ".changes-commit-in-the-leaders-term", .kind = .always },
        .{ .id = evidence_id, .name = name ++ ".promotion-meets-the-thresholds", .kind = .always },
        .{ .id = once_id, .name = name ++ ".promoted-at-most-once", .kind = .always },
        .{ .id = committed_id, .name = name ++ ".nodes-run-only-committed-promotions", .kind = .always },
        .{ .id = storage_id, .name = name ++ ".storage-hooks-promote-only-when-opted-in", .kind = .always },
    };

    const Step = enum { elect, traffic, exchange, lossy_exchange, sync, gate };

    const State = struct {
        io: vopr.vopr_io.VoprIo,
        gpa: std.mem.Allocator,
        job: JobState,
        nodes: [node_count]*Node = undefined,
        now_ns: u64 = std.time.ns_per_s,
        progress: u64 = 0,
        elections: u8 = 0,
        promotions: u8 = 0,
        evidence_sound: bool = true,
        /// Set by the transport when a reply should be dropped.
        lose_reply: bool = false,
    };
    pub const World = struct { state: *State };

    pub fn init(alloc: std.mem.Allocator) !World {
        const state = try alloc.create(State);
        errdefer alloc.destroy(state);
        state.* = .{
            .io = try vopr.vopr_io.VoprIo.init(.{ .seed = 0x9a7e, .required = .of(&.{.task_scheduling}) }),
            .gpa = alloc,
            .job = .{ .gpa = alloc },
        };
        var built: usize = 0;
        errdefer for (state.nodes[0..built]) |n| destroyNode(alloc, n);
        for (0..node_count) |i| {
            const n = try alloc.create(Node);
            n.* = .{ .reg = Registry.init(alloc) catch |err| {
                alloc.destroy(n);
                return err;
            }, .view = .{ .state = &state.job, .node = i } };
            n.automation.configure(.{ .promotion = promotion });
            if (i < metadata_nodes) {
                n.store.attach(job_state.Persistence.fromLocal(&n.view, .{ .get = JobState.View.get, .scan = JobState.View.scan, .cas = JobState.View.cas }));
            } else n.store.remote.store(true, .release);
            state.nodes[i] = n;
            built += 1;
        }
        // Node 0 leads term 1 and installs the candidate in shadow mode.
        try elect(state, 0);
        var arena = std.heap.ArenaAllocator.init(alloc);
        defer arena.deinit();
        const leader = state.nodes[0];
        if (try leader.store.prepare(&leader.reg, arena.allocator(), hook) != .ready) return error.TestUnexpectedResult;
        if (!(try leader.reg.install(hook, .shadow, candidate, candidate_source)).ok()) return error.TestUnexpectedResult;
        if (try leader.store.commit(&leader.reg, arena.allocator(), hook) != .committed) return error.TestUnexpectedResult;
        if (try leader.store.prepare(&leader.reg, arena.allocator(), storage_hook) != .ready) return error.TestUnexpectedResult;
        if (!(try leader.reg.install(storage_hook, .shadow, "late", storage_source)).ok()) return error.TestUnexpectedResult;
        if (try leader.store.commit(&leader.reg, arena.allocator(), storage_hook) != .committed) return error.TestUnexpectedResult;
        return .{ .state = state };
    }

    fn destroyNode(alloc: std.mem.Allocator, n: *Node) void {
        n.collector.reset();
        n.exchanger.deinit();
        n.automation.reset();
        n.store.deinit();
        n.reg.deinit();
        alloc.destroy(n);
    }

    pub fn deinit(world: *World, alloc: std.mem.Allocator) void {
        for (world.state.nodes) |n| destroyNode(alloc, n);
        world.state.job.deinit();
        world.state.io.deinit();
        alloc.destroy(world.state);
        world.* = undefined;
    }

    fn elect(state: *State, node: usize) !void {
        state.job.term += 1;
        state.job.leader = node;
        const n = state.nodes[node];
        n.store.setLeadership(state.job.term);
        try n.store.loadAll(&n.reg);
    }

    fn stepName(comptime step: Step, comptime node: usize) []const u8 {
        return std.fmt.comptimePrint("policy-gate.node-{d}.{s}", .{ node, @tagName(step) });
    }

    fn enabled(state: *State, comptime step: Step, comptime node: usize) bool {
        return switch (step) {
            .elect => node < metadata_nodes and state.job.leader != node and state.elections < 3,
            .traffic => true,
            // As in the server: a node that believes it leads answers
            // exchanges instead of sending them.
            .exchange, .lossy_exchange => node == data_node or state.nodes[node].store.term.load(.acquire) == 0,
            .sync => node < metadata_nodes,
            // A node runs the gate while it believes it leads.
            .gate => node < metadata_nodes and state.nodes[node].store.term.load(.acquire) != 0,
        };
    }

    pub fn enumerate(world: *World, list: *vopr.transition.List, alloc: std.mem.Allocator) !void {
        inline for (comptime std.meta.tags(Step)) |step| inline for (0..node_count) |node| {
            if (enabled(world.state, step, node)) {
                const n = comptime stepName(step, node);
                try list.append(alloc, .{ .id = vopr.id.stable(name, n), .name = n, .kind = if (step == .elect or step == .lossy_exchange) .fault else .workload });
            }
        };
    }

    const Transport = struct {
        state: *State,
        fn post(ptr: *anyopaque, arena: std.mem.Allocator, uri: []const u8, body: []const u8) anyerror!?[]const u8 {
            const self: *Transport = @ptrCast(@alignCast(ptr));
            const st = self.state;
            const target = for (uris, 0..) |u, i| {
                if (std.mem.startsWith(u8, uri, u)) break i;
            } else return error.UnknownNode;
            const n = st.nodes[target];
            // Only a node that leads the current term answers.
            if (st.job.leader != target or n.store.term.load(.acquire) != st.job.term) return null;
            const report = try std.json.parseFromSliceLeaky(policy_evidence.Report, arena, body, .{ .ignore_unknown_fields = true, .allocate = .alloc_always });
            const reply = try policy_evidence.answer(arena, &n.collector, &n.store, report, st.now_ns, null);
            if (st.lose_reply) return error.ConnectionResetByPeer;
            return try std.json.Stringify.valueAlloc(arena, reply, .{});
        }
    };

    fn applyRows(ptr: ?*anyopaque, reg: *Registry, rows: []const policy_store.Row) void {
        const n: *Node = @ptrCast(@alignCast(ptr.?));
        n.store.sync(reg, rows);
    }

    fn committedActive(state: *State, a: std.mem.Allocator) !?[]const u8 {
        return committedActiveOf(state, a, hook);
    }

    fn committedActiveOf(state: *State, a: std.mem.Allocator, id: hooks.Id) !?[]const u8 {
        for (try state.job.list(a)) |row| {
            if (!std.mem.endsWith(u8, row.key, hooks.definition(id).name)) continue;
            const record = try std.json.parseFromSliceLeaky(policy_store.Record, a, row.value, .{ .ignore_unknown_fields = true });
            return if (record.active) |p| p.name else null;
        }
        return null;
    }

    fn run(state: *State, comptime step: Step, comptime node: usize, alloc: std.mem.Allocator) !void {
        var arena_impl = std.heap.ArenaAllocator.init(alloc);
        defer arena_impl.deinit();
        const a = arena_impl.allocator();
        const n = state.nodes[node];
        const T = hooks.ModelTier.T;
        switch (step) {
            .elect => {
                try elect(state, node);
                state.elections += 1;
            },
            .traffic => {
                // Three agreeing decisions and one disagreeing: 25%.
                const agree = T.encode(.{ .role = .generation, .chain_links = 2, .calls = 1, .spend_room_pct = 90 });
                const disagree = T.encode(.{ .role = .generation, .chain_links = 2, .calls = 1, .spend_room_pct = 10 });
                for (0..3) |_| _ = n.reg.decide(hook, &agree, null);
                _ = n.reg.decide(hook, &disagree, null);
                // Shards the storage shadow and the default both keep.
                const small = hooks.SplitShard.T.encode(.{ .size_pct = 50, .shards = 2, .shards_left = 6, .kdocs = 10 });
                for (0..4) |_| _ = n.reg.decide(storage_hook, &small, null);
            },
            .exchange, .lossy_exchange => {
                var transport: Transport = .{ .state = state };
                state.lose_reply = step == .lossy_exchange;
                defer state.lose_reply = false;
                _ = try n.exchanger.exchange(&n.reg, node + 1, &uris, .{ .ptr = &transport, .post = Transport.post }, node == data_node, .{ .ptr = n, .apply = applyRows });
            },
            .sync => {
                // Replaying its replica tells a deposed leader of the new term.
                if (state.job.leader != node) n.store.setLeadership(0);
                n.store.sync(&n.reg, try state.job.list(a));
            },
            .gate => {
                const before = try committedActive(state, a);
                const evidence = try n.collector.gather(a, &n.reg, node + 1, state.now_ns);
                _ = try n.automation.runGateOn(.{ .reg = &n.reg, .store = &n.store }, a, evidence, @intCast(state.now_ns / std.time.ns_per_ms));
                const after = try committedActive(state, a);
                const promoted = before == null and after != null and std.mem.eql(u8, after.?, candidate);
                if (promoted) {
                    state.promotions += 1;
                    // The gate that committed it led the current term and
                    // judged evidence meeting the thresholds.
                    if (state.job.leader != node or n.store.term.load(.acquire) != state.job.term) state.job.unfenced_write = true;
                    var met = false;
                    for (evidence) |ev| if (ev.id == hook and ev.scope.isClusterOperator()) {
                        met = ev.evaluations >= promotion.min_evaluations and ev.nodes >= promotion.min_nodes and
                            ev.disagreements * 100 <= promotion.max_disagreement_pct * ev.evaluations and ev.violations == 0;
                    };
                    if (!met) state.evidence_sound = false;
                }
            },
        }
        state.now_ns += std.time.ns_per_s;
        state.progress += 1;
    }

    pub fn execute(world: *World, selected: vopr.transition.Transition, events: *vopr.event.Sink, alloc: std.mem.Allocator) !vopr.outcome.TransitionOutcome {
        inline for (comptime std.meta.tags(Step)) |step| inline for (0..node_count) |node| {
            if (selected.id == vopr.id.stable(name, comptime stepName(step, node))) {
                if (!enabled(world.state, step, node)) return error.InvalidPolicyGateTransition;
                try run(world.state, step, node, alloc);
                try events.emitNamed(alloc, .domain, selected.name, world.state.progress);
                return .applied();
            }
        };
        return error.InvalidPolicyGateTransition;
    }

    fn runs(n: *Node, a: std.mem.Allocator) !bool {
        const info = try n.reg.info(a, hook);
        return if (info.active) |p| std.mem.eql(u8, p.name, candidate) else false;
    }

    pub fn observe(world: *World, builder: *vopr.observation.Builder, alloc: std.mem.Allocator) !void {
        var arena = std.heap.ArenaAllocator.init(alloc);
        defer arena.deinit();
        const st = world.state;
        try builder.addNamed(alloc, name ++ ".progress", @intCast(st.progress));
        try builder.addNamed(alloc, name ++ ".term", @intCast(st.job.term));
        try builder.addNamed(alloc, name ++ ".leader", @intCast(st.job.leader));
        try builder.addNamed(alloc, name ++ ".promotions", st.promotions);
        inline for (0..node_count) |node| {
            try builder.addNamed(alloc, std.fmt.comptimePrint("node-{d}.runs-candidate", .{node}), @intFromBool(try runs(st.nodes[node], arena.allocator())));
            try builder.addNamed(alloc, std.fmt.comptimePrint("node-{d}.shadow-evaluations", .{node}), @intCast(st.nodes[node].reg.hook(hook).counters.snapshot().shadow_evaluations));
        }
    }

    pub fn evaluate(world: *World, sink: *vopr.property.Sink, alloc: std.mem.Allocator) !void {
        var arena = std.heap.ArenaAllocator.init(alloc);
        defer arena.deinit();
        const a = arena.allocator();
        const st = world.state;
        try sink.check(alloc, fenced_id, !st.job.unfenced_write);
        try sink.check(alloc, evidence_id, st.evidence_sound);
        try sink.check(alloc, once_id, st.promotions <= 1);
        const committed = try committedActive(st, a);
        const committed_candidate = if (committed) |c| std.mem.eql(u8, c, candidate) else false;
        var only_committed = true;
        for (st.nodes) |n| if (try runs(n, a) and !committed_candidate) {
            only_committed = false;
        };
        try sink.check(alloc, committed_id, only_committed);
        var storage_promoted = try committedActiveOf(st, a, storage_hook) != null;
        for (st.nodes) |n| if ((try n.reg.info(a, storage_hook)).active != null) {
            storage_promoted = true;
        };
        try sink.check(alloc, storage_id, !storage_promoted);
    }

    pub fn healthSnapshot(world: *World) vopr.health.Snapshot {
        return .{ .progress_expected = true, .progress_units = world.state.progress, .active_tasks = world.state.io.tasks.activeTaskCount(), .cleanup_complete = true };
    }

    pub fn done(world: *World) bool {
        _ = world;
        return false;
    }
};

test "policy gate VOPR exact replays promotions across leadership changes" {
    const backend_ids = vopr.vopr_io.artifactBackendIds();
    for (0..96) |ordinal| {
        var choices = vopr.choice.Seeded.init(0x9a7e + ordinal);
        var artifact = try vopr.runner.run(Scenario, std.testing.allocator, choices.source(), .{
            .system = "antfly",
            .seed = 0x9a7e + ordinal,
            .transition_budget = 96,
            .backend_ids = &backend_ids,
        });
        defer artifact.deinit();
        try std.testing.expectEqual(@as(u64, 0), artifact.summary.?.property_failures);
        var replayed = try vopr.replay.exact(Scenario, std.testing.allocator, &artifact);
        replayed.deinit();
    }
}

test "policy gate VOPR scripted history promotes after a leader change and reaches the data node" {
    const alloc = std.testing.allocator;
    var world = try Scenario.init(alloc);
    defer Scenario.deinit(&world, alloc);
    const st = world.state;
    var arena_impl = std.heap.ArenaAllocator.init(alloc);
    defer arena_impl.deinit();
    const a = arena_impl.allocator();
    // Followers and the data node learn the shadow policy and run traffic.
    try Scenario.run(st, .sync, 1, alloc);
    try Scenario.run(st, .sync, 2, alloc);
    try Scenario.run(st, .exchange, data_node, alloc);
    for (0..2) |_| inline for (.{ 0, 1, 2, data_node }) |node| try Scenario.run(st, .traffic, node, alloc);
    // Node 1 reports to node 0, then node 2 takes over before node 0's gate.
    try Scenario.run(st, .exchange, 1, alloc);
    try Scenario.run(st, .elect, 2, alloc);
    // The deposed leader's gate cannot commit.
    try Scenario.run(st, .gate, 0, alloc);
    try std.testing.expect(try Scenario.committedActive(st, a) == null);
    // The new leader has no reports yet: its own evidence is one node.
    try Scenario.run(st, .gate, 2, alloc);
    try std.testing.expect(try Scenario.committedActive(st, a) == null);
    // A lost reply, then exchanges the new leader records.
    try Scenario.run(st, .lossy_exchange, 1, alloc);
    try Scenario.run(st, .exchange, 1, alloc);
    try Scenario.run(st, .exchange, data_node, alloc);
    try Scenario.run(st, .gate, 2, alloc);
    try std.testing.expectEqualStrings(candidate, (try Scenario.committedActive(st, a)).?);
    try std.testing.expectEqual(@as(u8, 1), st.promotions);
    // The storage shadow had clean evidence too, but its hook is not opted in.
    try std.testing.expect(try Scenario.committedActiveOf(st, a, storage_hook) == null);
    try std.testing.expect(st.evidence_sound and !st.job.unfenced_write);
    // The data node receives the promotion in its next exchange's reply.
    try Scenario.run(st, .exchange, data_node, alloc);
    try std.testing.expect(try Scenario.runs(st.nodes[data_node], a));
    // Node 0 steps down on its next sync and runs it too.
    try Scenario.run(st, .sync, 0, alloc);
    try std.testing.expect(try Scenario.runs(st.nodes[0], a));
    try std.testing.expectEqual(@as(u64, 0), st.nodes[0].store.term.load(.acquire));
}
