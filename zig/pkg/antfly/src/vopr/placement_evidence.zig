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

//! Group-status evidence aggregation under divergent store reports.
//!
//! Three healthy stores report one data group. Each transition perturbs one
//! field of one store's report (presence, voter set, voter_set_known,
//! membership index, term, leadership claim, voter flag, joint consensus) and
//! then runs the production aggregation, metadata/state.zig
//! mergeHealthyGroupStatuses, over the current reports. The reports are
//! synthesized by this driver; the evidence resolution is production code.
//! `vopr tla --domain placement` replays a history with
//! metadata/placement_trace.zig enabled for
//! zig/specs/tla/metadata/TraceAntflyPlacementReadiness.tla.

const std = @import("std");
const vopr = @import("vopr");
const metadata_state = @import("../metadata/state.zig");
const table_manager = @import("../metadata/table_manager.zig");
const placement_trace = @import("../metadata/placement_trace.zig");

const Allocator = std.mem.Allocator;

const group_id: u64 = 77;
const store_count = 3;

/// Voter sets a report can carry: none (voter_count 0), {1,2,3}, {1,2,3,4},
/// and {1,2,4} (same count as the first, different members).
const Members = enum(u8) { none, abc, abcd, abd };

const member_ids = [_][]const u64{ &.{}, &.{ 1, 2, 3 }, &.{ 1, 2, 3, 4 }, &.{ 1, 2, 4 } };

const Field = enum { present, members, known, membership, term, leader, voter, joint };

const Report = struct {
    present: bool = true,
    members: Members = .abc,
    known: bool = true,
    membership_index: u64 = 1,
    term: u64 = 1,
    leader: bool = false,
    voter: bool = true,
    joint: bool = false,

    fn status(self: Report) table_manager.GroupStatusReport {
        const ids = member_ids[@intFromEnum(self.members)];
        return .{
            .group_id = group_id,
            .raft_term = self.term,
            .raft_membership_index = self.membership_index,
            .empty = false,
            .local_leader = self.leader,
            .local_voter = self.voter,
            .voter_count = @intCast(ids.len),
            .voter_set_known = self.known,
            .voter_set_fingerprint = if (ids.len == 0)
                @as(table_manager.VoterSetFingerprint, @splat(0))
            else
                table_manager.voterSetFingerprint(ids, null),
            .joint_consensus = self.joint,
        };
    }
};

fn transitionId(store_index: usize, field: Field) u64 {
    var buf: [32]u8 = undefined;
    const label = std.fmt.bufPrint(&buf, "{d}.{s}", .{ store_index, @tagName(field) }) catch unreachable;
    return vopr.id.derive("transition", vopr.id.stable("scenario", Scenario.name), vopr.id.digest(label));
}

pub const Scenario = struct {
    pub const name: []const u8 = "placement-evidence";
    pub const version: u32 = 1;
    const exact_implies_count = vopr.id.stable("property", name ++ ".voter_set_known_implies_count_known");
    const leader_lost = vopr.id.stable("property", name ++ ".leader_unknown");
    pub const properties = &[_]vopr.property.Declaration{
        .{ .id = exact_implies_count, .name = name ++ ".voter_set_known_implies_count_known", .kind = .always },
        .{ .id = leader_lost, .name = name ++ ".leader_unknown", .kind = .reachable },
    };

    const State = struct {
        reports: [store_count]Report = .{ .{ .leader = true }, .{}, .{} },
        merged: table_manager.GroupStatusReport = .{ .group_id = group_id },
        voter_set_known: bool = false,
        voter_count_known: bool = false,
        leader_known: bool = false,
        exact_without_count: bool = false,
    };

    pub const World = struct { state: *State };

    pub fn init(allocator: Allocator) !World {
        const state = try allocator.create(State);
        state.* = .{};
        return .{ .state = state };
    }

    pub fn deinit(world: *World, allocator: Allocator) void {
        allocator.destroy(world.state);
        world.* = undefined;
    }

    pub fn enumerate(world: *World, list: *vopr.transition.List, allocator: Allocator) !void {
        _ = world;
        inline for (0..store_count) |store_index| {
            inline for (comptime std.enums.values(Field)) |field| {
                try list.append(allocator, .{
                    .id = transitionId(store_index, field),
                    .name = std.fmt.comptimePrint("{s}.store{d}.{s}", .{ name, store_index + 1, @tagName(field) }),
                    .kind = .workload,
                });
            }
        }
    }

    fn aggregate(state: *State, allocator: Allocator) !void {
        var statuses: [store_count]table_manager.GroupStatusReport = undefined;
        var stores: [store_count]table_manager.StoreRecord = undefined;
        for (state.reports, 0..) |report, i| {
            statuses[i] = report.status();
            stores[i] = .{
                .store_id = i + 1,
                .node_id = i + 1,
                .group_statuses = if (report.present) statuses[i .. i + 1] else &.{},
            };
        }
        const merged = try metadata_state.mergeHealthyGroupStatuses(allocator, &.{}, &.{}, &.{}, &.{}, &stores, &.{}, &.{}, &.{}, &.{});
        defer metadata_state.freeMergedGroupStatuses(allocator, merged);
        state.voter_set_known = false;
        state.voter_count_known = false;
        state.leader_known = false;
        for (merged) |status| {
            if (status.group_id != group_id) continue;
            state.voter_set_known = status.voter_set_known;
            state.voter_count_known = status.voter_count_known;
            state.leader_known = status.leader_known;
        }
        if (state.voter_set_known and !state.voter_count_known) state.exact_without_count = true;
    }

    pub fn execute(world: *World, selected: vopr.transition.Transition, events: *vopr.event.Sink, allocator: Allocator) !vopr.outcome.TransitionOutcome {
        const state = world.state;
        var store_index: usize = 0;
        var field: ?Field = null;
        search: for (0..store_count) |candidate_store| {
            for (std.enums.values(Field)) |candidate_field| {
                if (selected.id != transitionId(candidate_store, candidate_field)) continue;
                store_index = candidate_store;
                field = candidate_field;
                break :search;
            }
        }
        const report = &state.reports[store_index];
        switch (field orelse return error.InvalidPlacementEvidenceTransition) {
            .present => report.present = !report.present,
            .members => report.members = @enumFromInt((@intFromEnum(report.members) + 1) % member_ids.len),
            .known => report.known = !report.known,
            .membership => report.membership_index = report.membership_index % 3 + 1,
            .term => report.term = report.term % 3 + 1,
            .leader => report.leader = !report.leader,
            .voter => report.voter = !report.voter,
            .joint => report.joint = !report.joint,
        }
        try aggregate(state, allocator);
        try events.emitNamed(allocator, .domain, selected.name, @intFromBool(state.leader_known));
        return .applied();
    }

    pub fn observe(world: *World, builder: *vopr.observation.Builder, allocator: Allocator) !void {
        const state = world.state;
        try builder.addNamed(allocator, name ++ ".voter_set_known", @intFromBool(state.voter_set_known));
        try builder.addNamed(allocator, name ++ ".voter_count_known", @intFromBool(state.voter_count_known));
        try builder.addNamed(allocator, name ++ ".leader_known", @intFromBool(state.leader_known));
    }

    pub fn evaluate(world: *World, sink: *vopr.property.Sink, allocator: Allocator) !void {
        const state = world.state;
        try sink.check(allocator, exact_implies_count, !state.exact_without_count);
        try sink.check(allocator, leader_lost, !state.leader_known);
    }

    pub fn done(world: *World) bool {
        _ = world;
        return false;
    }
};

/// Replays a placement-evidence history with the placement trace sink set.
/// The sink is a process global, so callers must not replay concurrently.
pub fn replayToTrace(allocator: Allocator, artifact: *const vopr.trace.Trace, writer: *std.Io.Writer) !vopr.trace.Trace {
    if (!std.mem.eql(u8, artifact.header.scenario, Scenario.name)) return error.UnsupportedDomainScenario;
    placement_trace.sink = writer;
    defer placement_trace.sink = null;
    return vopr.replay.exact(Scenario, allocator, artifact);
}
