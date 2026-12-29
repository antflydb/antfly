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

//! Decoder admission before an irreversible configuration seal.
const std = @import("std");

/// The plan was validated against the running predecessor. Count exact roots,
/// including the physical incarnation, even when a node ID is reused.
pub fn requireSupport(
    comptime voters: usize,
    peer: anytype,
    plan: anytype,
    digest: [32]u8,
    minimum: u16,
    destination_probe: anytype,
) !void {
    var retained: [voters]u64 = undefined;
    var count: usize = 0;
    for (plan.predecessor) |prior| {
        for (plan.successor) |next| {
            if (!std.meta.eql(prior, next)) continue;
            retained[count] = prior.node_id;
            count += 1;
            break;
        }
    }
    if (count > voters / 2) {
        // A retained majority can seal even if the spare fails. A known
        // decoder mismatch that prevents this majority must block upgrades.
        switch (try peer.decoderQuorumSupportAmong(minimum, retained[0..count])) {
            .supported => return,
            .incompatible => return error.ApplicationDecoderUnavailable,
            .unavailable => {},
        }
    }

    // A retained voter can be offline through sealing and catch up from
    // the new roster. Require two positive quorums in that case, just as
    // for disjoint rosters. Fresh roots cannot vote in the old group.
    try peer.requireDecoderQuorum(minimum);
    const probe = destination_probe orelse return error.SuccessorPlanQuorumUnavailable;
    var ready: usize = 0;
    for (plan.successor) |next| {
        const observed = (try probe.observe(probe.ptr, next)) orelse continue;
        if (!std.meta.eql(next, observed.member) or
            !std.meta.eql(digest, observed.plan_digest) or observed.decoder_version < minimum) continue;
        ready += 1;
        if (ready > voters / 2) return;
    }
    return error.SuccessorPlanQuorumUnavailable;
}

test "QuePaxa slot admission distinguishes disjoint successor proof from predecessor decoder support" {
    const Member = struct { node_id: u64, root: u64 };
    const Response = struct { member: Member, plan_digest: [32]u8, decoder_version: u16 };
    const Probe = struct {
        ptr: *anyopaque,
        observe: *const fn (*anyopaque, Member) anyerror!?Response,
    };
    const Fixture = struct {
        const Support = enum { supported, incompatible, unavailable };
        old_quorum: bool = true,
        retained: Support = .incompatible,
        old_probes: usize = 0,
        next_probes: usize = 0,
        replies: [5]?Response = @splat(null),

        fn requireDecoderQuorum(self: *@This(), floor: u16) !void {
            self.old_probes += 1;
            if (!self.old_quorum or floor != 123) return error.ApplicationDecoderUnavailable;
        }

        fn decoderQuorumSupportAmong(self: *@This(), floor: u16, eligible: []const u64) !Support {
            try std.testing.expectEqualSlices(u64, &.{ 1, 2 }, eligible);
            try std.testing.expectEqual(123, floor);
            return self.retained;
        }

        fn observe(ptr: *anyopaque, next: Member) !?Response {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.next_probes += 1;
            return self.replies[next.node_id - 1];
        }
    };
    const digest: [32]u8 = @splat(7);
    var f: Fixture = .{};
    const probe: ?Probe = .{ .ptr = &f, .observe = Fixture.observe };
    const old = [_]Member{ .{ .node_id = 1, .root = 11 }, .{ .node_id = 2, .root = 12 }, .{ .node_id = 3, .root = 13 }, .{ .node_id = 4, .root = 14 }, .{ .node_id = 5, .root = 15 } };
    var next = old;
    for (&next, 0..) |*n, i| {
        n.root += 10;
        f.replies[i] = .{ .member = n.*, .plan_digest = digest, .decoder_version = 123 };
    }
    const plan = .{ .predecessor = old[0..3], .successor = next[0..3] };
    f.old_quorum = false;
    try std.testing.expectError(error.ApplicationDecoderUnavailable, requireSupport(3, &f, plan, digest, 123, probe));
    try std.testing.expectEqual(0, f.next_probes);
    f.old_quorum = true;
    try std.testing.expectError(error.SuccessorPlanQuorumUnavailable, requireSupport(3, &f, plan, digest, 123, @as(?Probe, null)));
    try requireSupport(3, &f, plan, digest, 123, probe);
    try std.testing.expectEqual(2, f.next_probes);
    f.replies[0].?.member = old[0];
    f.replies[1].?.plan_digest = @splat(8);
    try std.testing.expectError(error.SuccessorPlanQuorumUnavailable, requireSupport(3, &f, plan, digest, 123, probe));
    f.replies[0] = f.replies[2]; // Two endpoints returning one physical root.
    f.replies[1].?.plan_digest = digest;
    f.replies[1].?.decoder_version -= 1;
    try std.testing.expectError(error.SuccessorPlanQuorumUnavailable, requireSupport(3, &f, plan, digest, 123, probe));
    const five = .{ .predecessor = &old, .successor = &next };
    f.replies[4] = null;
    try std.testing.expectError(error.SuccessorPlanQuorumUnavailable, requireSupport(5, &f, five, digest, 123, probe));
    f.replies[1].?.decoder_version += 1;
    try requireSupport(5, &f, five, digest, 123, probe);
    next[0] = old[0];
    try requireSupport(3, &f, plan, digest, 123, probe);
    next[1] = old[1];
    f.next_probes = 0;
    f.old_probes = 0;
    try std.testing.expectError(error.ApplicationDecoderUnavailable, requireSupport(3, &f, plan, digest, 123, probe));
    f.retained = .supported;
    try requireSupport(3, &f, plan, digest, 123, probe);
    try std.testing.expectEqual(0, f.old_probes);
    try std.testing.expectEqual(0, f.next_probes);

    // The retiring voter may help seal the old configuration. It cannot
    // replace a missing successor vote, even if the retained voter is down.
    f.retained = .unavailable;
    f.replies[0].?.member = old[0];
    f.replies[1] = null;
    const spare = f.replies[2];
    f.replies[2] = null;
    try std.testing.expectError(error.SuccessorPlanQuorumUnavailable, requireSupport(3, &f, plan, digest, 123, probe));
    f.replies[2] = spare;
    try requireSupport(3, &f, plan, digest, 123, probe);
    f.old_quorum = false;
    try std.testing.expectError(error.ApplicationDecoderUnavailable, requireSupport(3, &f, plan, digest, 123, probe));
    try std.testing.expectEqual(3, f.old_probes);
    try std.testing.expectEqual(6, f.next_probes);
}
