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

//! Pause work under A, run B, and return to A with the same node ID.
//! The gate uses the production token decoders and publication checks.
//! Only accepted publications may become replicated application effects.
const std = @import("std");
const vopr = @import("vopr");
const cluster = @import("replicated_cluster.zig");
const raft = @import("../data/raft_work.zig").LocalWork;
const qp = @import("../data/quepaxa_work.zig");
const Allocator = std.mem.Allocator;

pub fn Scenario(comptime engine: cluster.Engine) type {
    return struct {
        pub const name: []const u8 = "replicated-worker";
        pub const version: u32 = 3;
        const stale = vopr.id.stable("property", name ++ ".stale_publication_rejected");
        const once = vopr.id.stable("property", name ++ ".one_effect_per_job");
        const complete = vopr.id.stable("property", name ++ ".current_owner_progress");
        pub const properties = &[_]vopr.property.Declaration{
            .{ .id = stale, .name = name ++ ".stale_publication_rejected", .kind = .always },
            .{ .id = once, .name = name ++ ".one_effect_per_job", .kind = .always },
            .{ .id = complete, .name = name ++ ".current_owner_progress", .kind = .reachable },
        };

        const Action = enum {
            pause,
            transfer_second,
            transfer_third,
            resume_away,
            publish_away,
            return_home,
            resume_original,
            resume_interim,
            wrong_incarnation,
            wrong_group,
            interrupt_publication,
            recover,
            resume_before_retry,
            retry,
            resume_after_retry,
        };
        const Ticket = qp.Token.Encoded;
        const group_id = 73;
        const away_request = 100;
        const home_request = 101;

        pub const World = struct {
            group: *cluster.Group,
            phase: enum { pause, move, away, home, probe, publish, recover, before_retry, retry, after_retry, done } = .pause,
            original: ?Ticket = null,
            interim: ?Ticket = null,
            checked_away: bool = false,
            published_away: bool = false,
            probes: u4 = 0,
            stale_accepted: bool = false,
            attempted: u8 = 0,
            expected: u8 = 0,

            fn assignment(w: *World, voter: usize) !?qp.Assignment {
                const log = w.group.logFor(voter);
                var current: ?qp.Assignment = null;
                for (w.group.history(voter), 1..) |entry, index| {
                    if (entry.first_index != index) continue;
                    const claim = try qp.Claim.entry(entry.bytes) orelse continue;
                    const decision = try log.executedCommand(index, entry.bytes) orelse return error.InvalidShardWorkClaim;
                    current = try qp.Assignment.advance(current, claim.claim, index, decision.epoch);
                }
                return current;
            }

            fn transfer(w: *World, voter: usize) !void {
                const group = w.group;
                if (group.contact != voter) try group.restart(voter);
                if (engine == .quepaxa) {
                    // Rebuild from the selected voter's durable projection.
                    // A transport contact alone confers no work authority.
                    const old = try w.assignment(voter);
                    const claim: qp.Claim = .{
                        .node = cluster.voters[voter],
                        .previous = if (old) |previous| previous.generation else 0,
                    };
                    try group.append(group.history(voter).len + 1, &claim.encode());
                    for (0..cluster.voters.len) |i| {
                        const holder = try w.assignment(i) orelse return error.MissingAssignment;
                        if (!std.meta.eql(claim, holder.claim)) return error.MissingAssignment;
                    }
                }
            }

            fn authority(w: *World) !Ticket {
                const group = w.group;
                switch (engine) {
                    .raft => {
                        const work = try raft.fromProof(.{ .term = group.term(), .local_mount = 1 });
                        return raft.encode(group.id, work);
                    },
                    .quepaxa => {
                        const log = group.logFor(group.contact);
                        const holder = try w.assignment(group.contact) orelse return error.MissingAssignment;
                        const decision = try log.executedCommand(holder.generation, &holder.claim.encode()) orelse return error.InvalidShardWorkClaim;
                        return (try holder.requireLocal(log.config, decision.value)).encode();
                    },
                }
            }

            fn authorized(w: *World, ticket: Ticket) !bool {
                const current = try w.authority();
                switch (engine) {
                    .raft => {
                        const captured = raft.decode(w.group.id, ticket) catch return false;
                        captured.requireCurrent(try raft.decode(w.group.id, current)) catch return false;
                    },
                    .quepaxa => qp.Token.decode(ticket).requireCurrent(qp.Token.decode(current)) catch return false,
                }
                return true;
            }

            fn publish(w: *World, ticket: Ticket, request: u128, result: []const u8) !bool {
                if (!try w.authorized(ticket)) return false;
                try w.group.append(request, result);
                return true;
            }

            fn probe(w: *World, ticket: Ticket) !void {
                const before = w.group.history(w.group.contact).len;
                // Use a new request each time. An earlier rejection must
                // never mask accidentally restored authority after a crash.
                w.attempted += 1;
                const accepted = try w.publish(ticket, home_request + w.attempted, "stale");
                if (accepted or w.group.history(w.group.contact).len != before) w.stale_accepted = true;
            }

            fn wrongScope(w: *World, wrong_group: bool) !Ticket {
                const token = try w.authority();
                switch (engine) {
                    .raft => {
                        var work = try raft.decode(group_id, token);
                        if (!wrong_group) work.replica_epoch += 1;
                        return raft.encode(if (wrong_group) group_id + 1 else group_id, work);
                    },
                    .quepaxa => {
                        var work = qp.Token.decode(token);
                        if (wrong_group) work.group += 1 else work.incarnation[0] ^= 1;
                        return work.encode();
                    },
                }
            }

            fn effects(w: *World, voter: usize) !u8 {
                var count: u8 = 0;
                for (w.group.history(voter), 1..) |entry, index| {
                    if (entry.first_index != index) continue;
                    if (engine == .quepaxa and try qp.Claim.entry(entry.bytes) != null) continue;
                    if (entry.request != away_request + count or !std.mem.eql(u8, entry.bytes, if (count == 0) "away" else "home"))
                        return error.UnexpectedWorkerEffect;
                    count += 1;
                }
                return count;
            }
        };

        pub fn init(a: Allocator) !World {
            return initWithSeed(a, 0);
        }
        pub fn initWithSeed(a: Allocator, seed: u64) !World {
            return .{ .group = try cluster.Group.init(a, engine, group_id, seed) };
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
                    .interrupt_publication, .wrong_group, .wrong_incarnation => .fault,
                    .transfer_second, .transfer_third, .return_home, .recover => .maintenance,
                    else => .scheduler,
                },
            });
        }
        const probes = [_]Action{ .resume_original, .resume_interim, .wrong_incarnation, .wrong_group };
        pub fn enumerate(w: *World, list: *vopr.transition.List, a: Allocator) !void {
            switch (w.phase) {
                .pause => try offer(list, a, .pause),
                .move => {
                    try offer(list, a, .transfer_second);
                    try offer(list, a, .transfer_third);
                },
                .away => {
                    if (!w.checked_away) try offer(list, a, .resume_away);
                    if (!w.published_away) try offer(list, a, .publish_away);
                },
                .home => try offer(list, a, .return_home),
                .probe => inline for (probes, 0..) |probe, i| {
                    if (w.probes & (1 << i) == 0) try offer(list, a, probe);
                },
                .publish => try offer(list, a, .interrupt_publication),
                .recover => try offer(list, a, .recover),
                .before_retry => try offer(list, a, .resume_before_retry),
                .retry => try offer(list, a, .retry),
                .after_retry => try offer(list, a, .resume_after_retry),
                .done => {},
            }
        }

        pub fn execute(w: *World, transition: vopr.transition.Transition, events: *vopr.event.Sink, a: Allocator) !vopr.outcome.TransitionOutcome {
            const evidence = try cluster.ProtocolEvidence.begin(a, events);
            defer evidence.finish(&.{w.group});
            const action: Action = @fromBackingInt(@intCast(transition.parameter));
            switch (action) {
                .pause => {
                    try w.transfer(0);
                    w.original = try w.authority();
                    w.phase = .move;
                },
                .transfer_second, .transfer_third => {
                    try w.transfer(if (action == .transfer_second) 1 else 2);
                    w.interim = try w.authority();
                    w.phase = .away;
                },
                .resume_away => {
                    try w.probe(w.original.?);
                    w.checked_away = true;
                },
                .publish_away => {
                    if (!try w.publish(w.interim.?, away_request, "away")) return error.FreshPublicationRejected;
                    w.published_away = true;
                    w.expected = 1;
                },
                .return_home => {
                    try w.transfer(0);
                    w.phase = .probe;
                },
                .resume_original, .resume_interim, .wrong_incarnation, .wrong_group => {
                    try w.probe(switch (action) {
                        .resume_original => w.original.?,
                        .resume_interim => w.interim.?,
                        else => try w.wrongScope(action == .wrong_group),
                    });
                    inline for (probes, 0..) |probe, i| {
                        if (action == probe) w.probes |= 1 << i;
                    }
                    if (w.probes == 15) w.phase = .publish;
                },
                .interrupt_publication => {
                    if (!try w.publish(try w.authority(), home_request, "home")) return error.FreshPublicationRejected;
                    w.expected = 2;
                    w.phase = .recover;
                },
                .recover => {
                    try w.group.coldRestart(0);
                    w.phase = .before_retry;
                },
                .resume_before_retry, .resume_after_retry => {
                    // A returns with the same node ID. Neither A's first
                    // ticket nor B's intervening ticket can publish while
                    // the reply is unknown or after recovery finds it.
                    try w.probe(w.original.?);
                    try w.probe(w.interim.?);
                    w.phase = if (action == .resume_before_retry) .retry else .done;
                },
                .retry => {
                    if (!try w.publish(try w.authority(), home_request, "home")) return error.FreshPublicationRejected;
                    w.phase = .after_retry;
                },
            }
            if (w.phase == .away and w.checked_away and w.published_away) w.phase = .home;
            try events.emitNamed(a, .domain, transition.name, w.expected);
            return .applied();
        }
        pub fn observe(w: *World, obs: *vopr.observation.Builder, a: Allocator) !void {
            try obs.addNamed(a, name ++ ".node", @intCast(cluster.voters[w.group.contact]));
            try obs.addNamed(a, name ++ ".checked", w.probes);
            try obs.addNamed(a, name ++ ".stale_attempts", w.attempted);
            try obs.addNamed(a, name ++ ".published", try w.effects(w.group.contact));
        }
        pub fn evaluate(w: *World, sink: *vopr.property.Sink, a: Allocator) !void {
            var matches = true;
            for (0..cluster.voters.len) |i| {
                if (try w.effects(i) != w.expected) matches = false;
            }
            // One attempt while away, four on return, then two on each
            // side of the recovered publication retry.
            try sink.check(a, stale, !w.stale_accepted and (w.phase != .done or w.attempted == 9));
            try sink.check(a, once, matches);
            try sink.check(a, complete, w.phase == .done and w.expected == 2 and matches);
        }
        pub fn done(w: *World) bool {
            return w.phase == .done;
        }
        pub fn collect(w: *World, sink: *vopr.collector.Sink) !void {
            try sink.add("worker", if (w.checked_away) "transferred" else "initial");
        }
    };
}
