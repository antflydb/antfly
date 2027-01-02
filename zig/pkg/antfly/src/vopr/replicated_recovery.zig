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

//! The same minority, reverse-link and client-reply failures for both protocols.
//! The client only knows a request ID. It must not infer from a timeout
//! whether the first attempt reached a quorum.
const std = @import("std");
const vopr = @import("vopr");
const cluster = @import("replicated_cluster.zig");
const Allocator = std.mem.Allocator;

pub fn Scenario(comptime engine: cluster.Engine) type {
    return struct {
        pub const name: []const u8 = "replicated-recovery";
        pub const version: u32 = 3;
        const safety = vopr.id.stable("property", name ++ ".acknowledged_prefix");
        const once = vopr.id.stable("property", name ++ ".execute_once");
        const repaired = vopr.id.stable("property", name ++ ".repaired");
        pub const properties = &[_]vopr.property.Declaration{
            .{ .id = safety, .name = name ++ ".acknowledged_prefix", .kind = .always },
            .{ .id = once, .name = name ++ ".execute_once", .kind = .always },
            .{ .id = repaired, .name = name ++ ".repaired", .kind = .reachable },
        };

        const Action = enum {
            isolate_second,
            isolate_third,
            lose_majority,
            lose_reply,
            lose_vote_replies,
            recover_uncertain,
            failover,
            retry,
            restart_before_heal,
            heal,
            restart_all,
        };
        pub const World = struct {
            group: *cluster.Group,
            phase: enum { cut, submit, recover, uncertain, reconcile, rejoin, restart, done } = .cut,
            survivor: usize = 0,
            restarted: bool = false,
            acknowledged: u8 = 0,
            unproven_receipt: bool = false,
            failure: enum { pending, minority, lost_reply, lost_votes } = .pending,
        };
        const commands = [_][]const u8{ "create", "write", "increment", "publish" };

        pub fn init(a: Allocator) !World {
            return initWithSeed(a, 0);
        }
        pub fn initWithSeed(a: Allocator, seed: u64) !World {
            const group = try cluster.Group.init(a, engine, 71, seed);
            errdefer group.deinit();
            try group.append(1, commands[0]);
            return .{ .group = group, .acknowledged = 1 };
        }
        pub fn deinit(w: *World, _: Allocator) void {
            w.group.deinit();
        }
        fn offer(list: *vopr.transition.List, a: Allocator, comptime action: Action) !void {
            const label = name ++ "." ++ @tagName(action);
            try list.append(a, .{
                .id = vopr.id.stable("transition", label),
                .name = label,
                .parameter = @backingInt(action),
                .kind = switch (action) {
                    .retry => .workload,
                    .failover, .recover_uncertain => .maintenance,
                    else => .fault,
                },
            });
        }
        pub fn enumerate(w: *World, list: *vopr.transition.List, a: Allocator) !void {
            switch (w.phase) {
                .cut => {
                    try offer(list, a, .isolate_second);
                    try offer(list, a, .isolate_third);
                },
                .submit => {
                    try offer(list, a, .lose_majority);
                    try offer(list, a, .lose_reply);
                    try offer(list, a, .lose_vote_replies);
                },
                .recover => try offer(list, a, .failover),
                .uncertain => try offer(list, a, .recover_uncertain),
                .reconcile => try offer(list, a, .retry),
                .rejoin => {
                    if (!w.restarted) try offer(list, a, .restart_before_heal);
                    try offer(list, a, .heal);
                },
                .restart => try offer(list, a, .restart_all),
                .done => {},
            }
        }
        pub fn execute(w: *World, transition: vopr.transition.Transition, events: *vopr.event.Sink, a: Allocator) !vopr.outcome.TransitionOutcome {
            const evidence = try cluster.ProtocolEvidence.begin(a, events);
            defer evidence.finish(&.{w.group});
            const action: Action = @fromBackingInt(@intCast(transition.parameter));
            const group = w.group;
            switch (action) {
                .isolate_second, .isolate_third => {
                    w.survivor = if (action == .isolate_second) 2 else 1;
                    try group.partition(.{ true, w.survivor == 1, w.survivor == 2 });
                    try group.append(2, commands[1]);
                    w.acknowledged = 2;
                    w.phase = .submit;
                },
                .lose_majority, .lose_reply => {
                    w.failure = if (action == .lose_reply) .lost_reply else .minority;
                    if (action == .lose_reply) {
                        // The client loses the response after durable agreement.
                        try group.append(3, commands[2]);
                    } else {
                        try group.partition(.{ true, false, false });
                        w.unproven_receipt = try group.submit(3, commands[2]);
                    }
                    w.phase = .recover;
                },
                .lose_vote_replies => {
                    w.failure = .lost_votes;
                    w.unproven_receipt = try group.submitLosingReplies(3, commands[2]);
                    w.phase = .uncertain;
                },
                .failover, .recover_uncertain => {
                    // The old proposer cannot take part in replay. One of the
                    // two survivors was partitioned before the second write.
                    try group.partition(.{ false, true, true });
                    try group.restart(w.survivor);
                    if (action == .recover_uncertain) {
                        // Election may already have committed the entry. A
                        // new proposer may still need to resolve the slot.
                        // The first externally comparable point is the
                        // response to the exact same request after restart.
                        try group.append(3, commands[2]);
                        w.acknowledged = 3;
                        w.phase = .rejoin;
                    } else w.phase = .reconcile;
                },
                .retry => {
                    try group.append(3, commands[2]);
                    w.acknowledged = 3;
                    w.phase = .rejoin;
                },
                .restart_before_heal => {
                    try group.restart(3 - w.survivor);
                    w.restarted = true;
                },
                .heal => {
                    try group.heal();
                    try group.append(4, commands[3]);
                    w.acknowledged = 4;
                    w.phase = .restart;
                },
                .restart_all => {
                    try group.coldRestart(0);
                    w.phase = .done;
                },
            }
            try events.emitNamed(a, .domain, transition.name, w.acknowledged);
            return .applied();
        }

        fn executions(w: *World, i: usize) !u8 {
            var count: u8 = 0;
            for (w.group.history(i), 1..) |command, index| {
                if (index != command.first_index) continue;
                if (count >= commands.len or command.request != count + 1 or !std.mem.eql(u8, command.bytes, commands[count]))
                    return error.RecoveryReorderedCommand;
                count += 1;
            }
            return count;
        }
        pub fn observe(w: *World, obs: *vopr.observation.Builder, a: Allocator) !void {
            try obs.addNamed(a, name ++ ".acknowledged", w.acknowledged);
            inline for (0..cluster.voters.len) |i| {
                try obs.addNamed(a, std.fmt.comptimePrint(name ++ ".applied.{d}", .{i}), try executions(w, i));
            }
        }
        pub fn evaluate(w: *World, sink: *vopr.property.Sink, a: Allocator) !void {
            var valid = !w.unproven_receipt;
            var exact = true;
            for (0..cluster.voters.len) |i| {
                const count = try executions(w, i);
                if (w.group.online[i]) valid = valid and count >= w.acknowledged;
                const observed_limit: usize = if (w.failure == .lost_reply) @max(w.acknowledged, 3) else w.acknowledged;
                exact = exact and count <= observed_limit;
                if (w.phase == .done) exact = exact and count == commands.len;
            }
            try sink.check(a, safety, valid);
            try sink.check(a, once, exact);
            try sink.check(a, repaired, w.phase == .done and exact and valid);
        }
        pub fn done(w: *World) bool {
            return w.phase == .done;
        }
        pub fn collect(w: *World, sink: *vopr.collector.Sink) !void {
            try sink.add("recovery", switch (w.failure) {
                .pending => "pending",
                .minority => "minority",
                .lost_reply => "lost-reply",
                .lost_votes => "lost-vote-replies",
            });
        }
    };
}
