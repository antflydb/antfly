// SPDX-License-Identifier: Apache-2.0

const std = @import("std");
const raft = @import("raft_engine");
const vopr = @import("vopr");
const quepaxa = @import("quepaxa");
const qp = quepaxa.Slot(u24, 3);

const count = 96;
const peers = [_]u64{ 1, 2, 3 };
const interval = 120;
const fault_at = 20 * interval;
const hedge = 12;
const Fault = enum { healthy, slow, crash };
const Protocol = enum { raft_default, raft_short, quepaxa };

const Links = struct {
    seed: u64,
    fault: Fault,
    sent: usize = 0,

    fn down(self: Links, now: u64, node: usize) bool {
        return self.fault == .crash and now >= fault_at and node == 0;
    }

    fn arrival(self: *Links, now: u64, from: usize, to: usize) u64 {
        if (from == to) return now;
        self.sent += 1;
        // Key link jitter by endpoints and send time. Extra protocol messages
        // cannot consume random choices belonging to the other protocol.
        const key: u64 = now * 9 + from * 3 + to;
        var bytes: [8]u8 = undefined;
        std.mem.writeInt(u64, &bytes, key, .little);
        const jitter = std.hash.Wyhash.hash(self.seed, &bytes) % 3;
        const slow: u64 = if (self.fault == .slow and now >= fault_at and (from == 0 or to == 0)) 32 else 0;
        return now + 2 + jitter + slow;
    }
};

// One client operation per slot. The payload includes its request ID, and
// publication carries the token captured by the worker before it was paused.
const Token = packed struct(u8) { node: u2, epoch: u6 };
const Op = enum(u8) { write, transfer, publish };
const Command = packed struct(u24) { id: u8, op: Op, token: Token };
const Shard = struct {
    applied: usize = 0,
    owner: Token = .{ .node = 1, .epoch = 1 },
    published: usize = 0,
    published_request: ?u8 = null,
    rejected: usize = 0,

    fn apply(self: *Shard, command: Command) !void {
        if (command.id != self.applied + 1) return error.OutOfOrderApply;
        switch (command.op) {
            .write => {},
            .transfer => {
                if (command.token.epoch != self.owner.epoch + 1) return error.InvalidTransfer;
                self.owner = command.token;
            },
            .publish => if (std.meta.eql(self.owner, command.token)) {
                self.published += 1;
                self.published_request = command.id;
            } else {
                self.rejected += 1;
            },
        }
        self.applied += 1;
    }
};

const Workload = struct {
    commands: [count]Command = undefined,
    opened: usize = 0,
    committed: usize = 0,
    latencies: [count]u64 = undefined,
    last_commit: u64 = 0,
    longest_gap: u64 = 0,
    captured: ?Token = null,
    shards: [3]Shard = @splat(.{}),

    fn open(self: *Workload, now: u64) ?Command {
        if (self.opened != self.committed or self.opened == count or now < self.opened * interval) return null;
        const id: u8 = @intCast(self.opened + 1);
        // Capture on replica 1 after an earlier write has committed. Transfer
        // A -> B -> A and resume the same worker after each transfer.
        if (id == 8) self.captured = self.shards[0].owner;
        const command: Command = switch (id) {
            8 => .{ .id = id, .op = .transfer, .token = .{ .node = 2, .epoch = 2 } },
            9, 11 => .{ .id = id, .op = .publish, .token = self.captured.? },
            10 => .{ .id = id, .op = .transfer, .token = .{ .node = 1, .epoch = 3 } },
            12 => .{ .id = id, .op = .publish, .token = self.shards[0].owner },
            else => .{ .id = id, .op = .write, .token = @bitCast(@as(u8, 0)) },
        };
        self.commands[self.opened] = command;
        self.opened += 1;
        return command;
    }

    fn apply(self: *Workload, node: usize, value: u24, now: u64) !void {
        const command: Command = @bitCast(value);
        if (command.id == 0 or command.id > self.opened or
            !std.meta.eql(command, self.commands[command.id - 1])) return error.UnsubmittedValue;
        // A new Raft leader may receive the same client request on retry.
        if (command.id <= self.shards[node].applied) return;
        try self.shards[node].apply(command);
        if (command.id > self.committed) {
            if (command.id != self.committed + 1) return error.CommitHole;
            self.latencies[self.committed] = now - self.committed * interval;
            if (self.committed > 0) self.longest_gap = @max(self.longest_gap, now - self.last_commit);
            self.last_commit = now;
            self.committed += 1;
        }
    }

    fn verify(self: Workload, fault: Fault) !void {
        if (self.committed != count) return error.WorkloadStalled;
        for (self.shards, 0..) |shard, node| {
            if (fault == .crash and node == 0) continue;
            if (shard.applied != count or shard.rejected != 2 or shard.published != 1 or shard.published_request != 12) return error.ShardMismatch;
        }
    }
};

const Raft = struct {
    cluster: raft.testing.Cluster,
    deadlines: std.ArrayList(u64) = .empty, // same ordering as cluster.network
    applied: [3]usize = @splat(0),
    proposed: ?struct { id: u8, term: u64 } = null,
    tick_ms: u64,

    fn init(a: std.mem.Allocator, seed: u64, short: bool) !Raft {
        var cluster = try raft.testing.Cluster.initWithOptions(a, &peers, .{
            .election_tick = if (short) 10 else 30,
            .heartbeat_tick = 1,
            .random_seed = seed,
        });
        errdefer cluster.deinit();
        try cluster.campaign(1);
        try cluster.deliverAll();
        return .{ .cluster = cluster, .tick_ms = if (short) 20 else 100 };
    }

    fn deinit(self: *Raft) void {
        self.deadlines.deinit(self.cluster.alloc);
        self.cluster.deinit();
    }

    fn step(self: *Raft, work: *Workload, links: *Links, now: u64) !void {
        _ = work.open(now);
        for (peers, 0..) |id, i| {
            if (links.down(now, i)) continue;
            if (now % self.tick_ms == 0) try self.cluster.tick(id, 1);
            const status = self.cluster.node(id).status();
            if (status.soft.role == .leader and work.opened > work.committed) {
                const command = work.commands[work.committed];
                if (self.proposed == null or self.proposed.?.id != command.id or self.proposed.?.term != status.hard.current_term) {
                    var data: [3]u8 = undefined;
                    std.mem.writeInt(u24, &data, @bitCast(command), .little);
                    try self.cluster.propose(id, &data);
                    self.proposed = .{ .id = command.id, .term = status.hard.current_term };
                }
            }
        }
        while (true) {
            for (self.cluster.network.items[self.deadlines.items.len..]) |m|
                try self.deadlines.append(self.cluster.alloc, links.arrival(now, m.from - 1, m.to - 1));
            const index = for (self.deadlines.items, 0..) |due, i| {
                if (due <= now) break i;
            } else break;
            _ = self.deadlines.orderedRemove(index);
            const m = self.cluster.network.items[index];
            if (links.down(now, m.to - 1)) try self.cluster.dropMessageAt(index) else try self.cluster.deliverAt(index);
        }
        for (peers, 0..) |id, i| {
            if (links.down(now, i)) continue;
            const entries = self.cluster.queuedCommittedSlice(id);
            for (entries[self.applied[i]..]) |e| {
                if (e.data.len == 0) continue; // leader's election entry
                try work.apply(i, std.mem.readInt(u24, e.data[0..3], .little), now);
            }
            self.applied[i] = entries.len;
        }
    }
};

const QMessage = union(enum) { record: qp.Request, reply: qp.Reply, learned: u24 };
const Packet = struct { sequence: u64, slot: usize, from: usize, to: usize, due: u64, message: QMessage };
fn slotId(index: usize) quepaxa.SlotId {
    return .{ .group = 1, .configuration = 1, .index = index + 1 };
}

// Each simulated replica owns its own stable image for each slot.
const StableSlot = struct {
    recorder: qp.Recorder = .{},
    initial: ?u24 = null,

    pub fn load(self: *@This(), _: quepaxa.SlotId) !qp.Recorder {
        return self.recorder;
    }

    pub fn save(self: *@This(), _: quepaxa.SlotId, previous: qp.Recorder, req: qp.Request) !void {
        if (!std.meta.eql(self.recorder, previous)) return error.StaleRecorder;
        self.recorder = try previous.after(req);
    }

    pub fn bind(self: *@This(), _: quepaxa.SlotId, value: u24) !u24 {
        if (self.initial == null) self.initial = value;
        return self.initial.?;
    }
};
const Slot = struct {
    stable: StableSlot = .{},
    proposer: ?qp.Proposer = null,
    learned: ?u24 = null,
};
const QuePaxa = struct {
    alloc: std.mem.Allocator,
    entropy: vopr.vopr_io.VoprIo,
    slots: [count][3]Slot = @splat(@splat(.{})),
    pending: std.ArrayList(Packet) = .empty,
    started_at: [count]u64 = undefined,
    sequence: u64 = 0,
    // The agreement probe suppresses learn notifications so that each
    // contender must independently derive its decision from quorum replies.
    independent: bool = false,

    fn init(a: std.mem.Allocator, seed: u64) !QuePaxa {
        return .{ .alloc = a, .entropy = try .init(.{ .required = .of(&.{.deterministic_entropy}), .seed = seed }) };
    }
    fn deinit(self: *QuePaxa) void {
        self.entropy.deinit();
        self.pending.deinit(self.alloc);
    }
    fn send(self: *QuePaxa, links: *Links, now: u64, slot: usize, from: usize, to: usize, message: QMessage) !void {
        self.sequence += 1;
        try self.pending.append(self.alloc, .{ .sequence = self.sequence, .slot = slot, .from = from, .to = to, .due = links.arrival(now, from, to), .message = message });
    }
    fn broadcast(self: *QuePaxa, links: *Links, now: u64, slot: usize, from: usize) !void {
        for (0..3) |to| {
            const req = try self.slots[slot][from].proposer.?.request(to, self.entropy.randomSource());
            try self.send(links, now, slot, from, to, .{ .record = req });
        }
    }

    fn deliver(self: *QuePaxa, links: *Links, now: u64, p: Packet) !void {
        if (links.down(now, p.to)) return;
        const slot = &self.slots[p.slot][p.to];
        switch (p.message) {
            .record => |req| try self.send(links, now, p.slot, p.to, p.from, .{ .reply = try qp.Recorder.record(slotId(p.slot), req, &slot.stable) }),
            .learned => |value| {
                if (slot.learned) |old| if (old != value) return error.ConflictingDecision;
                slot.learned = value;
            },
            .reply => |reply| {
                if (slot.learned != null) return;
                switch (try slot.proposer.?.receive(p.from, reply)) {
                    .wait => {},
                    .broadcast => try self.broadcast(links, now, p.slot, p.to),
                    .decide => |value| {
                        slot.learned = value;
                        if (!self.independent) for (0..3) |peer| {
                            if (peer != p.to) try self.send(links, now, p.slot, p.to, peer, .{ .learned = value });
                        };
                    },
                }
            },
        }
    }

    fn drain(self: *QuePaxa, links: *Links, now: u64) !void {
        while (true) {
            const i = for (self.pending.items, 0..) |p, i| {
                if (p.due <= now) break i;
            } else break;
            try self.deliver(links, now, self.pending.orderedRemove(i));
        }
    }

    fn step(self: *QuePaxa, work: *Workload, links: *Links, now: u64) !void {
        if (work.open(now)) |command| self.started_at[command.id - 1] = now;
        for (&work.shards, 0..) |*shard, node| {
            if (links.down(now, node) or shard.applied >= work.opened) continue;
            const index = shard.applied;
            const slot = &self.slots[index][node];
            if (slot.proposer == null and slot.learned == null and now >= self.started_at[index] + node * hedge) {
                slot.proposer = try .init(slotId(index), @intCast(node), @bitCast(work.commands[index]), &slot.stable);
                try self.broadcast(links, now, index, node);
            }
        }
        try self.drain(links, now);
        for (&work.shards, 0..) |*shard, node| {
            if (links.down(now, node)) continue;
            while (shard.applied < work.opened) {
                const value = self.slots[shard.applied][node].learned orelse break;
                try work.apply(node, value, now);
            }
        }
    }
};

const Sample = struct { latencies: [count]u64, longest_gap: u64, messages: usize };

fn run(a: std.mem.Allocator, comptime protocol: Protocol, fault: Fault, seed: u64) !Sample {
    var clock = try vopr.time.Model.init(a, &peers, 0, 0);
    defer clock.deinit();
    var links = Links{ .fault = fault, .seed = seed };
    var work = Workload{};
    var group = if (protocol == .quepaxa) try QuePaxa.init(a, seed) else try Raft.init(a, seed, protocol == .raft_short);
    defer group.deinit();
    while (clock.globalNow() < 30 * std.time.ns_per_s) {
        const now = clock.globalNow() / std.time.ns_per_ms;
        try group.step(&work, &links, now);
        // Allow the last decision and any in-flight late replies to arrive.
        if (work.committed == count and now >= work.last_commit + interval) break;
        try clock.advanceGlobal(std.time.ns_per_ms);
    }
    try work.verify(fault);
    return .{ .latencies = work.latencies, .longest_gap = work.longest_gap, .messages = links.sent };
}

// Each virtual millisecond is a replayable step. The original seed
// determines proposer start times and endpoint-specific link jitter.
const TimedAgreement = struct {
    pub const name: []const u8 = "quepaxa-timed-proposers";
    pub const version: u32 = 1;
    pub const World = Agreement.World;
    pub const properties = Agreement.properties;
    pub const deinit = Agreement.deinit;
    pub const evaluate = Agreement.evaluate;
    pub const done = Agreement.done;

    pub fn init(a: std.mem.Allocator) !World {
        return initWithSeed(a, 0);
    }

    pub fn initWithSeed(a: std.mem.Allocator, seed: u64) !World {
        var w = World{ .group = try QuePaxa.init(a, seed), .links = .{ .fault = .healthy, .seed = seed } };
        w.group.independent = true;
        return w;
    }

    pub fn enumerate(w: *World, list: *vopr.transition.List, a: std.mem.Allocator) !void {
        try list.append(a, .{
            .id = vopr.id.stable("transition", "quepaxa.tick"),
            .name = "quepaxa.tick",
            .kind = .scheduler,
            .parameter = @intCast(w.now),
        });
    }

    pub fn execute(w: *World, _: vopr.transition.Transition, _: *vopr.event.Sink, _: std.mem.Allocator) !vopr.outcome.TransitionOutcome {
        for (0..3) |node| {
            const start = (w.links.seed >> @intCast(2 * node)) % 6;
            if (w.now != start) continue;
            const slot = &w.group.slots[0][node];
            slot.proposer = try .init(slotId(0), @intCast(node), @intCast(node + 1), &slot.stable);
            try w.group.broadcast(&w.links, w.now, 0, node);
        }
        try w.group.drain(&w.links, w.now);
        w.now += 1;
        return .applied();
    }

    pub fn observe(w: *World, obs: *vopr.observation.Builder, a: std.mem.Allocator) !void {
        try Agreement.observe(w, obs, a);
        try obs.addNamed(a, "sent", @intCast(w.links.sent));
        try obs.addNamed(a, "in_flight", @intCast(w.group.pending.items.len));
    }
};

test "timed independent proposer agreement replays every seed" {
    const single = @import("consensus_vopr_options").seed;
    for (0..if (single != null) @as(usize, 1) else 256) |offset| {
        const seed = single orelse @as(u64, offset);
        errdefer std.debug.print("replay {s} with zig build quepaxa-vopr-test -Dconsensus-vopr-seed={d} -Dstrip=true -Dlocal-inference=false\n", .{ TimedAgreement.name, seed });
        var trace = try vopr.replay.checkedSeed(TimedAgreement, std.testing.allocator, .{ .seed = seed, .transition_budget = 500 });
        defer trace.deinit();
    }
}

test "shard consensus fault schedules" {
    const a = std.testing.allocator;
    const seeds = 16;
    std.debug.print("\nprotocol,fault,writes,p99_ms,max_commit_gap_ms,peer_messages_per_write\n", .{});
    inline for (comptime std.meta.tags(Protocol)) |protocol| {
        for (std.meta.tags(Fault)) |fault| {
            var latencies: [count * seeds]u64 = undefined;
            var messages: usize = 0;
            var longest_gap: u64 = 0;
            for (0..seeds) |seed| {
                const sample = try run(a, protocol, fault, seed);
                @memcpy(latencies[seed * count ..][0..count], &sample.latencies);
                longest_gap = @max(longest_gap, sample.longest_gap);
                messages += sample.messages;
            }
            std.mem.sort(u64, &latencies, {}, std.sort.asc(u64));
            std.debug.print("{s},{s},{d},{d},{d},{d:.2}\n", .{ @tagName(protocol), @tagName(fault), latencies.len, latencies[(99 * latencies.len + 99) / 100 - 1], longest_gap, @as(f64, @floatFromInt(messages)) / latencies.len });
        }
    }
}

// In this scenario VOPR may deliver any pending packet, even when it was
// enqueued after another packet to the same recorder. Each proposer learns
// independently. This explores schedules outside the timed benchmark.
const Agreement = struct {
    pub const name: []const u8 = "quepaxa-competing-proposers";
    pub const version: u32 = 1;
    pub const properties = &[_]vopr.property.Declaration{
        .named(.always, "quepaxa.valid_agreement"),
        .named(.reachable, "quepaxa.all_decided"),
    };
    pub const World = struct { group: QuePaxa, links: Links, now: u64 = 0 };

    pub fn init(a: std.mem.Allocator) !World {
        return initWithSeed(a, 17);
    }

    pub fn initWithSeed(a: std.mem.Allocator, seed: u64) !World {
        var w = World{ .group = try QuePaxa.init(a, seed), .links = .{ .fault = .healthy, .seed = seed } };
        errdefer w.group.deinit();
        w.group.independent = true;
        for (0..3) |node| {
            w.group.slots[0][node].proposer = try .init(slotId(0), @intCast(node), @intCast(node + 1), &w.group.slots[0][node].stable);
            try w.group.broadcast(&w.links, 0, 0, node);
        }
        return w;
    }

    pub fn deinit(w: *World, _: std.mem.Allocator) void {
        w.group.deinit();
    }

    pub fn enumerate(w: *World, choices: *vopr.transition.List, a: std.mem.Allocator) !void {
        for (w.group.pending.items) |p| {
            try choices.append(a, .{
                .id = vopr.id.derive("quepaxa.delivery", p.to + 1, p.sequence),
                .name = @tagName(p.message),
                .kind = .scheduler,
                .actor_id = p.to + 1,
                .parameter = @intCast(p.sequence),
            });
        }
    }

    pub fn execute(w: *World, choice: vopr.transition.Transition, _: *vopr.event.Sink, _: std.mem.Allocator) !vopr.outcome.TransitionOutcome {
        for (w.group.pending.items, 0..) |p, index| {
            if (p.sequence != choice.parameter) continue;
            try w.group.deliver(&w.links, 0, w.group.pending.orderedRemove(index));
            return .applied();
        }
        return error.UnknownPacket;
    }

    pub fn observe(w: *World, obs: *vopr.observation.Builder, a: std.mem.Allocator) !void {
        var decisions: i64 = 0;
        for (w.group.slots[0]) |s| decisions = decisions * 4 + (s.learned orelse 0);
        try obs.addNamed(a, "decisions", decisions);
    }

    pub fn evaluate(w: *World, sink: *vopr.property.Sink, a: std.mem.Allocator) !void {
        var first: ?u24 = null;
        var valid = true;
        for (w.group.slots[0]) |s| {
            if (s.learned) |value| {
                valid = valid and value >= 1 and value <= 3 and (first == null or first.? == value);
                first = value;
            }
        }
        try sink.check(a, properties[0].id, valid);
        try sink.check(a, properties[1].id, done(w));
    }

    pub fn done(w: *World) bool {
        for (w.group.slots[0]) |s| if (s.learned == null) return false;
        return true;
    }
};

test "competing proposals replay exactly under arbitrary VOPR packet order" {
    const a = std.testing.allocator;
    const single = @import("consensus_vopr_options").seed;
    for (0..if (single != null) @as(usize, 1) else 16) |offset| {
        const seed = single orelse @as(u64, offset);
        errdefer std.debug.print("replay {s} with zig build quepaxa-vopr-test -Dconsensus-vopr-seed={d} -Dstrip=true -Dlocal-inference=false\n", .{ Agreement.name, seed });
        var trace = try vopr.replay.checkedSeed(Agreement, a, .{ .seed = seed, .transition_budget = 1024 });
        defer trace.deinit();
        try std.testing.expect(trace.summary.?.transitions < 1024);
    }
}

// A client can receive an acknowledgement before either other voter
// learns the decision. Persist exactly one remote copy, discard queued
// packets and the proposer's volatile state, then require each survivor
// to rediscover the value from records despite proposing a different one.
const Unannounced = struct {
    pub const name: []const u8 = "quepaxa-unannounced-decision";
    pub const version: u32 = 1;
    pub const World = Agreement.World;
    pub const init = TimedAgreement.init;
    pub const initWithSeed = TimedAgreement.initWithSeed;
    pub const deinit = Agreement.deinit;
    pub const properties = &[_]vopr.property.Declaration{
        .named(.always, "quepaxa.acknowledgement_preserved"),
        .named(.reachable, "quepaxa.both_survivors_decided"),
    };
    const acknowledged = 17;

    pub fn enumerate(w: *World, list: *vopr.transition.List, a: std.mem.Allocator) !void {
        if (w.now == 0) {
            for (1..3) |peer| try list.append(a, .{
                .id = vopr.id.derive("quepaxa.recorder", 1, peer),
                .name = "quepaxa.record_and_acknowledge",
                .kind = .scheduler,
                .actor_id = peer + 1,
                .parameter = @intCast(peer),
            });
        } else if (w.links.fault == .healthy) {
            try list.append(a, .{
                .id = vopr.id.stable("transition", "quepaxa.lose_proposer"),
                .name = "quepaxa.lose_proposer",
                .kind = .fault,
                .actor_id = 1,
            });
        } else try TimedAgreement.enumerate(w, list, a);
    }

    pub fn execute(w: *World, choice: vopr.transition.Transition, _: *vopr.event.Sink, _: std.mem.Allocator) !vopr.outcome.TransitionOutcome {
        const slots = &w.group.slots[0];
        if (w.now == 0) {
            const peer: usize = @intCast(choice.parameter);
            slots[0].proposer = try .init(slotId(0), 0, acknowledged, &slots[0].stable);
            try w.group.broadcast(&w.links, 0, 0, 0);
            while (w.now < 20 and slots[0].learned == null) : (w.now += 1) {
                var i: usize = 0;
                while (i < w.group.pending.items.len) {
                    const p = w.group.pending.items[i];
                    if ((p.to != 0 and p.to != peer) or p.due > w.now) {
                        i += 1;
                        continue;
                    }
                    try w.group.deliver(&w.links, w.now, w.group.pending.orderedRemove(i));
                }
            }
            if (slots[0].learned != acknowledged or
                slots[0].stable.recorder.current.value != acknowledged or
                slots[peer].stable.recorder.current.value != acknowledged or
                slots[3 - peer].stable.recorder.step != 0 or
                slots[1].learned != null or slots[2].learned != null) return error.InvalidAcknowledgementCut;
        } else if (w.links.fault == .healthy) {
            w.group.pending.clearRetainingCapacity();
            slots[0].proposer = null;
            slots[0].learned = null;
            w.links.fault = .crash;
            w.now = fault_at;
        } else {
            for (1..3) |peer| {
                const start = fault_at + ((w.links.seed >> @intCast(2 * (peer - 1))) & 3);
                if (w.now != start) continue;
                slots[peer].proposer = try .init(slotId(0), @intCast(peer), @intCast(peer), &slots[peer].stable);
                try w.group.broadcast(&w.links, w.now, 0, peer);
            }
            try w.group.drain(&w.links, w.now);
            w.now += 1;
        }
        return .applied();
    }

    pub fn observe(w: *World, obs: *vopr.observation.Builder, a: std.mem.Allocator) !void {
        try obs.addNamed(a, "time", @intCast(w.now));
        try obs.addNamed(a, "sent", @intCast(w.links.sent));
        try obs.addNamed(a, "in_flight", @intCast(w.group.pending.items.len));
        inline for (w.group.slots[0], 0..) |slot, peer| {
            const prefix = std.fmt.comptimePrint("recorder.{d}.", .{peer});
            try obs.addNamed(a, prefix ++ "step", @intCast(slot.stable.recorder.step));
            try obs.addNamed(a, prefix ++ "value", slot.stable.recorder.current.value);
            try obs.addNamed(a, prefix ++ "learned", slot.learned orelse 0);
        }
    }

    pub fn evaluate(w: *World, sink: *vopr.property.Sink, a: std.mem.Allocator) !void {
        var valid = w.group.independent;
        for (w.group.slots[0]) |slot| {
            if (slot.learned) |v| valid = valid and v == acknowledged;
        }
        try sink.check(a, properties[0].id, valid);
        try sink.check(a, properties[1].id, done(w));
    }

    pub fn done(w: *World) bool {
        const slots = &w.group.slots[0];
        return w.links.fault == .crash and slots[1].learned == acknowledged and slots[2].learned == acknowledged;
    }
};

test "survivors recover a fast decision after the proposer crashes before announcing it" {
    const single = @import("consensus_vopr_options").seed;
    var witnesses = [_]bool{ false, false };
    for (0..if (single != null) @as(usize, 1) else 32) |offset| {
        const seed = single orelse @as(u64, offset);
        errdefer std.debug.print("replay {s} with zig build quepaxa-vopr-test -Dconsensus-vopr-seed={d} -Dstrip=true -Dlocal-inference=false\n", .{ Unannounced.name, seed });
        var trace = try vopr.replay.checkedSeed(Unannounced, std.testing.allocator, .{ .seed = seed, .transition_budget = 502 });
        defer trace.deinit();
        witnesses[@intCast(trace.transitions.items[0].parameter - 1)] = true;
    }
    if (single == null) try std.testing.expect(witnesses[0] and witnesses[1]);
}

test {
    _ = @import("ordered_recovery_vopr.zig");
}
