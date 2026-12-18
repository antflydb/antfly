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

//! Optional NDJSON trace of group-status evidence aggregation, validated by
//! zig/specs/tla/metadata/TraceAntflyPlacementReadiness.tla.
//!
//! Only the VOPR TLA exporter (`vopr tla --domain placement`) sets `sink`, and
//! only for the duration of one single-threaded replay. When `sink` is null
//! every function returns after one load, and nothing here feeds back into
//! the aggregation it observes.

const std = @import("std");
const table_manager = @import("table_manager.zig");

pub var sink: ?*std.Io.Writer = null;

pub const Source = enum {
    /// metadata/state.zig mergeHealthyGroupStatuses
    state,
    /// metadata/reconciler.zig mergeHealthyGroupStatusFallback
    reconciler,

    fn suffix(self: Source) []const u8 {
        return switch (self) {
            .state => "State",
            .reconciler => "Reconciler",
        };
    }
};

/// The merged evidence of one group after resolution, plus the report the
/// authoritative leader resolved to (if any).
pub const Resolved = struct {
    group_id: u64,
    voter_count_known: bool,
    voter_count: u16,
    voter_set_known: bool,
    voter_set_fingerprint: table_manager.VoterSetFingerprint,
    leader_known: bool,
    leader_store_id: u64,
    healthy_voter_reports: u16,
    joint_consensus: bool,
    leader: ?table_manager.GroupStatusReport,
};

/// A new aggregation pass starts; evidence from earlier passes is discarded.
pub fn beginAggregation(source: Source) void {
    const w = sink orelse return;
    w.print("{{\"tag\":\"antfly-trace\",\"event\":{{\"name\":\"BeginAggregation{s}\",\"group\":0,\"facts\":{{}}}}}}\n", .{source.suffix()}) catch {};
}

/// One report fed to VoterSetEvidence.observe and GroupLeaderEvidence.observe.
pub fn observeReport(source: Source, store_id: u64, report: table_manager.GroupStatusReport) void {
    const w = sink orelse return;
    w.print("{{\"tag\":\"antfly-trace\",\"event\":{{\"name\":\"ObserveReport{s}\",\"group\":{d},\"facts\":{{" ++
        "\"store\":{d},\"membershipIndex\":{d},\"voterCount\":{d},\"voterSetKnown\":{},\"fingerprint\":\"", .{
        source.suffix(),
        report.group_id,
        store_id,
        report.raft_membership_index,
        report.voter_count,
        report.voter_set_known,
    }) catch return;
    writeFingerprint(w, report.voter_set_fingerprint);
    w.print("\",\"localLeader\":{},\"localVoter\":{},\"raftTerm\":{d},\"jointConsensus\":{}}}}}}}\n", .{
        report.local_leader,
        report.local_voter,
        report.raft_term,
        report.joint_consensus,
    }) catch {};
}

/// The merged status of one group, written where VoterSetEvidence.resolve's
/// result and the leader overlay have been projected into it.
pub fn resolveEvidence(source: Source, resolved: Resolved) void {
    const w = sink orelse return;
    const leader = resolved.leader orelse table_manager.GroupStatusReport{ .group_id = resolved.group_id };
    w.print("{{\"tag\":\"antfly-trace\",\"event\":{{\"name\":\"RecomputeEvidence{s}\",\"group\":{d},\"facts\":{{" ++
        "\"voterCountKnown\":{},\"voterCount\":{d},\"voterSetKnown\":{},\"fingerprint\":\"", .{
        source.suffix(),
        resolved.group_id,
        resolved.voter_count_known,
        resolved.voter_count,
        resolved.voter_set_known,
    }) catch return;
    writeFingerprint(w, resolved.voter_set_fingerprint);
    w.print("\",\"leaderKnown\":{},\"leaderStore\":{d},\"healthyVoterReports\":{d},\"jointConsensus\":{}," ++
        "\"leaderVoterSetKnown\":{},\"leaderVoterCount\":{d},\"leaderMembershipIndex\":{d},\"leaderJoint\":{},\"leaderFingerprint\":\"", .{
        resolved.leader_known,
        resolved.leader_store_id,
        resolved.healthy_voter_reports,
        resolved.joint_consensus,
        leader.voter_set_known,
        leader.voter_count,
        leader.raft_membership_index,
        leader.joint_consensus,
    }) catch return;
    writeFingerprint(w, leader.voter_set_fingerprint);
    w.writeAll("\"}}}\n") catch {};
}

/// The first 8 bytes in hex: enough to tell voter sets apart in a trace.
fn writeFingerprint(w: *std.Io.Writer, fingerprint: table_manager.VoterSetFingerprint) void {
    for (fingerprint[0..8]) |byte| w.print("{x:0>2}", .{byte}) catch return;
}

test "placement trace is silent without a sink" {
    try std.testing.expect(sink == null);
    beginAggregation(.state);
    observeReport(.state, 1, .{ .group_id = 7 });
}

test "placement trace writes one JSON object per event" {
    var out: std.Io.Writer.Allocating = .init(std.testing.allocator);
    defer out.deinit();
    sink = &out.writer;
    defer sink = null;
    beginAggregation(.reconciler);
    observeReport(.state, 3, .{ .group_id = 7, .voter_count = 3, .voter_set_known = true, .raft_membership_index = 1, .local_leader = true });
    resolveEvidence(.state, .{
        .group_id = 7,
        .voter_count_known = true,
        .voter_count = 3,
        .voter_set_known = true,
        .voter_set_fingerprint = @splat(0xab),
        .leader_known = true,
        .leader_store_id = 3,
        .healthy_voter_reports = 1,
        .joint_consensus = false,
        .leader = .{ .group_id = 7, .voter_count = 3, .voter_set_known = true },
    });
    var lines = std.mem.splitScalar(u8, out.written(), '\n');
    var count: usize = 0;
    while (lines.next()) |line| {
        if (line.len == 0) continue;
        var parsed = try std.json.parseFromSlice(std.json.Value, std.testing.allocator, line, .{});
        defer parsed.deinit();
        try std.testing.expect(parsed.value.object.get("event").?.object.get("facts") != null);
        count += 1;
    }
    try std.testing.expectEqual(@as(usize, 3), count);
}
