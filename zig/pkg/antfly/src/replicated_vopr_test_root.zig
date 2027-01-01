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

const std = @import("std");
const cluster = @import("vopr/replicated_cluster.zig");
const seed = @import("consensus_vopr_options").seed;

test "paired cluster VOPR recovers voter logs and preserves request identities" {
    for (std.enums.values(cluster.Engine)) |engine| {
        errdefer std.debug.print("cluster backend {s}\n", .{@tagName(engine)});
        const group = try cluster.Group.init(std.testing.allocator, engine, 1, seed orelse 10);
        defer group.deinit();
        try group.append(1, "begin");
        try group.partition(.{ true, true, false });
        try group.append(2, "decision");
        try std.testing.expectEqual(1, group.history(2).len);
        try group.restart(1);
        try group.heal();
        try group.append(2, "decision");
        for (0..cluster.voters.len) |i| {
            try std.testing.expectEqual(3, group.history(i).len);
            try std.testing.expectEqual(2, group.history(i)[2].first_index);
        }
    }
}

const vopr = @import("vopr");
const domain = @import("vopr/domain_vopr.zig");
const allocator = std.testing.allocator;

comptime {
    _ = @import("vopr/determinism_audit.zig");
}

fn run(comptime make: anytype, comptime engine: cluster.Engine, value: u64, budget: u64) !vopr.trace.Trace {
    const Scenario = make(engine);
    errdefer std.debug.print("reproduce {s} ({s}) with zig build replicated-cluster-vopr-test -Dconsensus-vopr-seed={d} -Dstrip=true -Dlocal-inference=false\n", .{ Scenario.name, @tagName(engine), value });
    var ids = vopr.vopr_io.artifactBackendIds() ++ [_]u64{vopr.id.stable("backend", @tagName(engine) ++ ".memory")};
    vopr.id.sort(&ids);
    return vopr.replay.checkedSeed(Scenario, allocator, .{
        .system = "antfly",
        .seed = value,
        .transition_budget = budget,
        .backend_ids = &ids,
        .optimize = @tagName(@import("builtin").mode),
    });
}

/// Each backend must first reproduce its own trace exactly, including
/// backend identity. Then compare the entire application-visible record
/// across backends, ignoring only that identity.
fn paired(comptime make: anytype, value: u64, budget: u64) !vopr.trace.Trace {
    var left = try run(make, .raft, value, budget);
    errdefer left.deinit();
    var right = try run(make, .quepaxa, value, budget);
    defer right.deinit();
    var comparable = right;
    comparable.config.backend_ids = left.config.backend_ids;
    if (!try left.canonicalEqual(&comparable, allocator)) {
        std.debug.print("differential failure {s}, replay with -Dconsensus-vopr-seed={d}\n", .{ left.header.scenario, value });
        return error.BackendDivergence;
    }
    return left;
}

fn cover(comptime names: anytype, seen: *[names.len]bool, trace: *const vopr.trace.Trace) void {
    for (trace.transitions.items) |transition| {
        inline for (names, 0..) |suffix, i| {
            if (std.mem.endsWith(u8, transition.name, suffix)) seen[i] = true;
        }
    }
}

fn expectCoverage(comptime names: anytype, seen: [names.len]bool) !void {
    if (seed != null) return; // Single-seed replay need not cover the entire campaign.
    inline for (names, 0..) |name, i| {
        if (!seen[i]) {
            std.debug.print("missing paired campaign transition {s}\n", .{name});
            return error.MissingCampaignCoverage;
        }
    }
}

test "paired cluster VOPR distributed transaction lifecycle" {
    const names = .{ ".durable_commit", ".durable_abort", ".prepare_a", ".prepare_b", ".ambiguous_response", ".coordinator_crash_restart", ".decision_crash_restart", ".lease_expire_adopt", ".stale_owner_attempt", ".idempotent_phase_two_retry", ".recovery_repair" };
    var seen: [names.len]bool = @splat(false);
    for (0..if (seed == null) @as(usize, 64) else 1) |i| {
        var trace = try paired(domain.DistributedTransactionScenario.replicated, seed orelse 0xA17F_5000 + i, 20);
        defer trace.deinit();
        cover(names, &seen, &trace);
    }
    try expectCoverage(names, seen);
}
