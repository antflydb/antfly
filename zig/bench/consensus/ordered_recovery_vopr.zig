// SPDX-License-Identifier: Apache-2.0

const std = @import("std");
const qp = @import("quepaxa");
const vopr = @import("vopr");
const Wal = qp.testing.MemoryWal;
fn OrderedRecovery(comptime members: anytype) type {
    return struct {
        const Log = qp.ReplicaLog(members.len, Wal);
        const minority = (members.len - 1) / 2;
        const quorum = members.len / 2 + 1;

        fn request(index: usize) u128 {
            return if (index < 2) 123 else 456;
        }
        fn command(index: usize) []const u8 {
            return if (index < 2) "increment" else "publish";
        }
        fn expected(index: usize) u256 {
            return Log.digest(request(index), command(index));
        }

        const Machine = struct {
            cursor: u64 = 0,
            executions: u8 = 0,
            valid: bool = true,

            pub fn appliedIndex(self: *Machine, _: u64) !u64 {
                return self.cursor;
            }
            pub fn applyEntry(self: *Machine, entry: Log.Entry) !void {
                const i: usize = @intCast(self.cursor);
                self.valid = self.valid and i < 3 and entry.slot.index == self.cursor + 1 and
                    entry.content.request == request(i) and std.mem.eql(u8, entry.content.bytes(), command(i)) and
                    (if (i == 1) entry.disposition == .duplicate and entry.first_index == 1 else entry.disposition == .execute);
                if (entry.disposition == .execute) self.executions += 1;
                self.cursor = entry.slot.index;
            }
        };

        const Proposal = struct {
            p: Log.Proposal,
            responded: [members.len]bool = @splat(false),
        };
        const Node = struct {
            wal: Wal,
            log: ?Log = null,
            proposals: [3]?Proposal = @splat(null),
            machine: Machine = .{},
        };
        const Step = packed struct(u32) {
            kind: enum(u8) { vote, announce, apply, restart, heal, crash_before_reply },
            sender: u8 = 0,
            recipient: u8 = 0,
            position: u8 = 0,
        };

        pub const name: []const u8 = std.fmt.comptimePrint("quepaxa-ordered-recovery-{d}", .{members.len});
        pub const version: u32 = 4;
        pub const properties = &[_]vopr.property.Declaration{
            .named(.always, "quepaxa.acknowledged_content_and_applied_prefix"),
            .named(.reachable, "quepaxa.rejoined_and_applied"),
            .named(.always, "quepaxa.read_quorum_covers_decisions"),
        };

        pub const World = struct {
            nodes: *[members.len]Node, // the logs borrow stable addresses of their WALs
            entropy: vopr.vopr_io.VoprIo,
            restarted: bool = false,
            lost_reply: [members.len]bool = @splat(false),
            healed: bool = false,

            fn open(self: *World, a: std.mem.Allocator, i: usize, fresh: bool) !void {
                const node = &self.nodes[i];
                const config: Log.Config = .{ .node = members[i], .group = 70, .epoch = 1, .members = members };
                node.log = if (fresh) try Log.create(a, &node.wal, config) else try Log.recover(a, &node.wal, config);
            }

            fn close(self: *World, i: usize) void {
                const node = &self.nodes[i];
                if (node.log) |*log| log.deinit();
                node.log = null;
                node.proposals = @splat(null);
            }

            fn restart(self: *World, a: std.mem.Allocator, i: usize) !void {
                self.close(i);
                try self.open(a, i, false);
                try self.beginRecovery(i);
            }

            fn beginRecovery(self: *World, i: usize) !void {
                const node = &self.nodes[i];
                const log = &node.log.?;
                for (&node.proposals, 0..) |*pending, position| {
                    const index = position + 1;
                    if (try log.decision(try log.slot(index)) != null) continue;
                    // Try a competing value in the two slots acknowledged before
                    // the crash. The previously empty third slot receives new work.
                    const value = if (position < 2) Log.digest(999 + i, "other") else expected(position);
                    if (position < 2) try log.retain(value, 999 + i, "other") else try log.retain(value, request(position), command(position));
                    pending.* = .{ .p = try log.propose(index, value) };
                }
            }

            fn fetch(self: *World, a: std.mem.Allocator, dest: usize, value: u256) !void {
                for (self.nodes) |*node| {
                    const log = if (node.log) |*l| l else continue;
                    const content = log.fetch(a, value) catch |err| switch (err) {
                        error.MissingPayload => continue,
                        else => return err,
                    };
                    defer content.deinit(a);
                    return self.nodes[dest].log.?.retain(value, content.request, content.bytes());
                }
                return error.NoSurvivingContent;
            }

            fn vote(self: *World, a: std.mem.Allocator, step: Step) !void {
                const sender = &self.nodes[step.sender];
                const proposer = &sender.proposals[step.position].?;
                const receiver = &self.nodes[step.recipient].log.?;
                const req = try proposer.p.request(step.recipient, self.entropy.randomSource());
                const reply = receiver.record(req) catch |err| switch (err) {
                    error.MissingPayload => blk: {
                        try self.fetch(a, step.recipient, req.proposal.value);
                        break :blk try receiver.record(req);
                    },
                    else => return err,
                };
                if (step.kind == .crash_before_reply) {
                    // Keep the recorded vote but discard the reply and the
                    // recorder's volatile proposals. The remote proposer still
                    // has an outstanding request and may retry or change round.
                    self.lost_reply[step.recipient] = true;
                    return self.restart(a, step.recipient);
                }
                const action = sender.log.?.receive(&proposer.p, members[step.recipient], reply) catch |err| switch (err) {
                    error.MissingPayload => blk: {
                        try self.fetch(a, step.sender, proposer.p.decided.?);
                        break :blk try sender.log.?.receive(&proposer.p, members[step.recipient], reply);
                    },
                    else => return err,
                };
                switch (action) {
                    .wait => proposer.responded[step.recipient] = true,
                    .broadcast => proposer.responded = @splat(false),
                    .decide => sender.proposals[step.position] = null,
                }
            }
        };

        pub fn init(a: std.mem.Allocator) !World {
            return initWithSeed(a, 172);
        }

        pub fn initWithSeed(a: std.mem.Allocator, seed: u64) !World {
            var w = World{
                .entropy = try .init(.{ .required = .of(&.{.deterministic_entropy}), .seed = seed }),
                .nodes = try a.create([members.len]Node),
            };
            w.nodes.* = @splat(.{ .wal = .{ .allocator = a } });
            errdefer deinit(&w, a);
            for (0..members.len) |i| try w.open(a, i, true);
            for (0..2) |i| {
                const value = expected(i);
                const leader = &w.nodes[0].log.?;
                try leader.retain(value, request(i), command(i));
                var p = try leader.propose(i + 1, value);
                for (0..quorum) |peer| {
                    const log = &w.nodes[peer].log.?;
                    try log.retain(value, request(i), command(i));
                    _ = try leader.receive(&p, members[peer], try log.record(try p.request(peer, w.entropy.randomSource())));
                }
                if (p.decided != value) return error.MissingClientReceipt;
            }
            for (0..minority) |i| w.close(i);
            for (minority..members.len) |i| try w.beginRecovery(i);
            return w;
        }

        pub fn deinit(w: *World, a: std.mem.Allocator) void {
            for (0..members.len) |i| {
                w.close(i);
                w.nodes[i].wal.deinit();
            }
            a.destroy(w.nodes);
            w.entropy.deinit();
        }

        fn offer(list: *vopr.transition.List, a: std.mem.Allocator, step: Step) !void {
            const key: u32 = @bitCast(step);
            try list.append(a, .{
                .id = vopr.id.derive("quepaxa.ordered", 1, key),
                .name = @tagName(step.kind),
                .kind = if (step.kind == .restart or step.kind == .heal or step.kind == .crash_before_reply) .fault else .scheduler,
                .parameter = key,
            });
        }

        pub fn enumerate(w: *World, list: *vopr.transition.List, a: std.mem.Allocator) !void {
            if (!w.restarted) try offer(list, a, .{ .kind = .restart });
            if (!w.healed) {
                for (w.nodes[minority..]) |*node| if (node.log.?.committed == 3) {
                    try offer(list, a, .{ .kind = .heal });
                    break;
                };
            }
            for (w.nodes, 0..) |*node, i| {
                const log = if (node.log) |*l| l else continue;
                if (node.machine.cursor < log.committed) try offer(list, a, .{ .kind = .apply, .sender = @intCast(i) });
                for (0..3) |pos| {
                    const slot = try log.slot(pos + 1);
                    for (w.nodes, 0..) |*other, j| {
                        const receiver = if (other.log) |*l| l else continue;
                        if (node.proposals[pos]) |p| {
                            if (p.responded[j]) continue;
                            var step = Step{ .kind = .vote, .sender = @intCast(i), .recipient = @intCast(j), .position = @intCast(pos) };
                            try offer(list, a, step);
                            if (i != j and !w.lost_reply[j]) {
                                step.kind = .crash_before_reply;
                                try offer(list, a, step);
                            }
                        } else if (try log.decision(slot) != null and try receiver.decision(slot) == null) {
                            try offer(list, a, .{ .kind = .announce, .sender = @intCast(i), .recipient = @intCast(j), .position = @intCast(pos) });
                        }
                    }
                }
            }
        }

        pub fn execute(w: *World, choice: vopr.transition.Transition, _: *vopr.event.Sink, a: std.mem.Allocator) !vopr.outcome.TransitionOutcome {
            const step: Step = @bitCast(@as(u32, @intCast(choice.parameter)));
            const sender = &w.nodes[step.sender];
            switch (step.kind) {
                .vote, .crash_before_reply => try w.vote(a, step),
                .announce => {
                    const slot = try sender.log.?.slot(@as(u64, step.position) + 1);
                    const value = (try sender.log.?.decision(slot)).?;
                    const payload = try sender.log.?.fetch(a, value);
                    defer payload.deinit(a);
                    const dest = &w.nodes[step.recipient];
                    try dest.log.?.catchUp(members[step.sender], slot, value, payload.request, payload.bytes());
                    dest.proposals[step.position] = null;
                },
                .apply => if (!try sender.log.?.applyOne(a, &sender.machine)) return error.MissingReadyEntry,
                .restart => {
                    try w.restart(a, minority);
                    w.restarted = true;
                },
                .heal => {
                    for (0..minority) |i| try w.open(a, i, false);
                    w.healed = true;
                },
            }
            return .applied();
        }

        pub fn observe(w: *World, obs: *vopr.observation.Builder, a: std.mem.Allocator) !void {
            var frontiers: i64 = 0;
            for (w.nodes) |node| {
                const prefix = if (node.log) |l| l.committed else 0;
                frontiers = frontiers * 16 + @as(i64, @intCast(prefix * 4 + node.machine.cursor));
            }
            try obs.addNamed(a, "replica_prefixes_and_cursors", frontiers);
            var lost: i64 = 0;
            for (w.lost_reply) |dropped| lost = lost * 2 + @as(i64, @intFromBool(dropped));
            try obs.addNamed(a, "crash_before_reply_mask", lost);
        }

        pub fn evaluate(w: *World, sink: *vopr.property.Sink, a: std.mem.Allocator) !void {
            var valid = true;
            for (w.nodes) |*node| {
                const log = if (node.log) |*l| l else continue;
                valid = valid and node.machine.valid and node.machine.cursor <= log.committed and
                    node.machine.executions == @intFromBool(node.machine.cursor >= 1) + @as(u8, @intFromBool(node.machine.cursor >= 3));
                for (0..3) |i| {
                    if (try log.decision(try log.slot(i + 1))) |value| valid = valid and value == expected(i);
                }
            }
            // The original client saw slots 1 and 2 before its proposer crashed.
            // Any majority of currently responding recorders must cover that prefix, as
            // well as every subsequent decision even when it is out of order.
            var highest_decided: u64 = 2;
            for (w.nodes) |*node| if (node.log) |*log| {
                for (0..3) |i| if (try log.decision(try log.slot(i + 1)) != null) {
                    highest_decided = @max(highest_decided, i + 1);
                };
            };
            // A quorum missing the highest decision exists exactly when a
            // majority of responding voters report an upper bound below it.
            var behind: usize = 0;
            for (w.nodes) |*node| if (node.log) |*log| {
                behind += @intFromBool(try log.readUpperBound() < highest_decided);
            };
            try sink.check(a, properties[2].id, behind < quorum);
            try sink.check(a, properties[0].id, valid);
            try sink.check(a, properties[1].id, done(w));
        }
        pub fn done(w: *World) bool {
            if (!w.healed or !w.restarted) return false;
            for (w.nodes) |node| if (node.machine.cursor != 3) return false;
            return true;
        }
    };
}

test "ordered prefixes and request deduplication replay across minority loss in three- and five-voter groups" {
    try exercise(OrderedRecovery([3]u64{ 10, 20, 30 }));
    try exercise(OrderedRecovery([5]u64{ 10, 20, 30, 40, 50 }));
}

fn exercise(comptime Scenario: type) !void {
    const a = std.testing.allocator;
    var crashed_quorum = false;
    const single = @import("consensus_vopr_options").seed;
    for (0..if (single != null) @as(usize, 1) else 32) |offset| {
        const seed = single orelse @as(u64, offset);
        errdefer std.debug.print("replay {s} with zig build quepaxa-vopr-test -Dconsensus-vopr-seed={d} -Dstrip=true -Dlocal-inference=false\n", .{ Scenario.name, seed });
        var trace = try vopr.replay.checkedSeed(Scenario, a, .{ .seed = seed, .transition_budget = 1024 });
        defer trace.deinit();
        try std.testing.expect(trace.summary.?.transitions < 1024);
        // A pre-heal crash is offered at most once per surviving voter.
        // Require a history that reopens every one of those WALs while the
        // original proposer and the rest of its minority are still offline.
        var crashes: usize = 0;
        for (trace.transitions.items) |transition| {
            const step: Scenario.Step = @bitCast(@as(u32, @intCast(transition.parameter)));
            if (step.kind == .heal) break;
            if (step.kind == .crash_before_reply) crashes += 1;
        }
        crashed_quorum = crashed_quorum or crashes == Scenario.quorum;
    }
    if (single == null) try std.testing.expect(crashed_quorum);
}
