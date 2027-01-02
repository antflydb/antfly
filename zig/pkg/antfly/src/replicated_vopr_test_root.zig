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
        if (engine == .quepaxa) {
            try std.testing.expect(group.answered_calls >= 3);
            try group.partition(.{ true, false, false });
            try std.testing.expect(!try group.submit(2, "decision"));
            try std.testing.expectEqual(2, group.blocked_calls);
        }
        try group.partition(.{ true, true, false });
        try group.append(2, "decision");
        try std.testing.expectEqual(1, group.history(2).len);
        try group.restart(1);
        try group.heal();
        try group.append(2, "decision");
        for (0..cluster.voters.len) |i| {
            // The QuePaxa peer recognizes a retained receipt before
            // proposing. Raft delivers the retry for application dedup.
            const entries = group.history(i);
            try std.testing.expectEqual(@as(usize, if (engine == .raft) 3 else 2), entries.len);
            try std.testing.expectEqual(2, entries[entries.len - 1].first_index);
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
    const ids = cluster.backendIds(engine);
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
/// across backends, including where each recorded its own protocol proof.
fn paired(comptime make: anytype, value: u64, budget: u64) !vopr.trace.Trace {
    var left = try run(make, .raft, value, budget);
    errdefer left.deinit();
    var right = try run(make, .quepaxa, value, budget);
    defer right.deinit();
    // Exercise the CLI's backend lookup here too. Missing or mixed proof
    // IDs must not fall back to whichever engine was registered first.
    const name = comptime make(.raft).name;
    errdefer std.debug.print("compare {s} with zig build replicated-cluster-vopr-test -Dconsensus-vopr-seed={d} -Dstrip=true -Dlocal-inference=false\n", .{ name, value });
    try std.testing.expect(domain.artifactMatchesCliName(&left, name ++ "-raft"));
    try std.testing.expect(domain.artifactMatchesCliName(&right, name ++ "-quepaxa"));
    try std.testing.expect(!domain.artifactMatchesCliName(&right, name ++ "-raft"));
    var malformed = left;
    malformed.config.seed = null;
    try std.testing.expect(domain.kindFromArtifact(&malformed) == null);
    malformed = left;
    malformed.header.system = "unexpected-system";
    try std.testing.expect(domain.kindFromArtifact(&malformed) == null);
    malformed = left;
    malformed.config.backend_ids = &.{};
    try std.testing.expect(domain.kindFromArtifact(&malformed) == null);
    const mixed = cluster.backendIds(.raft) ++ cluster.backendIds(.quepaxa);
    malformed.config.backend_ids = &mixed;
    try std.testing.expect(domain.kindFromArtifact(&malformed) == null);
    var comparable = right;
    comparable.config.backend_ids = left.config.backend_ids;
    try domain.compareApplication(allocator, &left, &comparable);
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

// Transaction delivery permits many equivalent interleavings. Require
// every combination of outcome and faults, regardless of their order.
const TransactionHistory = packed struct(u5) {
    durable_commit: bool = false,
    decision_crash_restart: bool = false,
    ambiguous_response: bool = false,
    stale_owner_attempt: bool = false,
    idempotent_phase_two_retry: bool = false,

    const count = 1 << @bitSizeOf(TransactionHistory);

    fn classify(trace: *const vopr.trace.Trace) !TransactionHistory {
        var result: TransactionHistory = .{};
        var aborted = false;
        for (trace.transitions.items) |step| {
            inline for (@typeInfo(TransactionHistory).@"struct".field_names) |field| {
                if (std.mem.endsWith(u8, step.name, "." ++ field)) @field(result, field) = true;
            }
            if (std.mem.endsWith(u8, step.name, ".durable_abort")) aborted = true;
        }
        try std.testing.expect(result.durable_commit != aborted);
        return result;
    }
};

const Coverage = union(enum) { paths: usize, transaction_outcomes };

/// Guard the finite schedule products as well as individual transitions.
/// A change to weights or scheduling must not silently drop a combination.
fn campaign(
    comptime make: anytype,
    comptime names: anytype,
    comptime budget: usize,
    first: u64,
    histories: usize,
    comptime coverage: Coverage,
) !void {
    var seen: [names.len]bool = @splat(false);
    var outcomes = std.StaticBitSet(TransactionHistory.count).empty;
    var schedules: std.AutoHashMapUnmanaged([budget + 1]u64, void) = .empty;
    defer schedules.deinit(allocator);
    for (0..if (seed != null) 1 else histories) |i| {
        const value = seed orelse (first + i);
        var trace = try paired(make, value, budget);
        defer trace.deinit();
        cover(names, &seen, &trace);
        switch (coverage) {
            .transaction_outcomes => {
                const history = try TransactionHistory.classify(&trace);
                outcomes.set(@as(u5, @bitCast(history)));
            },
            .paths => {
                var path: [budget + 1]u64 = @splat(0);
                path[0] = trace.transitions.items.len;
                for (trace.transitions.items, 1..) |step, j| path[j] = step.id;
                try schedules.put(allocator, path, {});
            },
        }
    }
    try expectCoverage(names, seen);
    if (seed != null) return;
    switch (coverage) {
        .paths => |expected| try std.testing.expectEqual(expected, schedules.count()),
        .transaction_outcomes => for (0..TransactionHistory.count) |i| {
            if (outcomes.isSet(i)) continue;
            const missing: TransactionHistory = @bitCast(@as(u5, @intCast(i)));
            std.debug.print("missing transaction history {any}\n", .{missing});
            return error.MissingCampaignCoverage;
        },
    }
}

test "paired cluster VOPR search compares the counterpart without editing the candidate" {
    inline for (.{ "transaction", "recovery", "worker", "topology" }) |workload| {
        inline for (.{ cluster.Engine.raft, cluster.Engine.quepaxa }) |engine| {
            const name = "replicated-" ++ workload ++ "-" ++ @tagName(engine);
            const kind = comptime domain.kindFromCliName(name).?;
            const ids = cluster.backendIds(engine);
            var original = try vopr.replay.recordSeed(kind.scenario(), allocator, .{
                .system = "antfly",
                .seed = 42,
                .transition_budget = kind.transitionBudget(),
                .backend_ids = &ids,
            });
            defer original.deinit();
            const initial = try original.renderAlloc(allocator);
            defer allocator.free(initial);
            try domain.verifyCounterpart(allocator, &original);
            const after = try original.renderAlloc(allocator);
            defer allocator.free(after);
            try std.testing.expectEqualSlices(u8, initial, after);

            // An engine-local mismatch is fatal even if every application
            // event is identical and the recorded choices remain enabled.
            var evidence_count: usize = 0;
            for (original.events.items) |*event| {
                if (!cluster.ProtocolEvidence.valid(event.*)) continue;
                evidence_count += 1;
                if (evidence_count > 1) continue;
                event.payload_digest ^= 1;
                defer event.payload_digest ^= 1;
                @import("antfly_test_error_logs").expectErrorLogs(1);
                try std.testing.expectError(error.ReplayArtifactDiverged, vopr.replay.exact(kind.scenario(), allocator, &original));
            }
            try std.testing.expectEqual(if (comptime std.mem.eql(u8, workload, "topology")) @as(usize, 1) else original.transitions.items.len, evidence_count);

            // A disagreement must be observable even when every recorded
            // transition is still enabled on the other engine.
            const before = original.observations.items[0];
            defer original.observations.items[0] = before;
            const alternate = [_]vopr.observation.Feature{.named("test.unexpected_value", 1)};
            original.observations.items[0] = .{
                .index = 0,
                .features = &alternate,
                .digest = vopr.observation.digestFeatures(&alternate),
            };
            @import("antfly_test_error_logs").expectErrorLogs(1);
            try std.testing.expectError(error.BackendDivergence, domain.verifyCounterpart(allocator, &original));
        }
    }
}

test "paired cluster VOPR distributed transaction lifecycle" {
    const names = .{ ".durable_commit", ".durable_abort", ".prepare_a", ".prepare_b", ".ambiguous_response", ".coordinator_crash_restart", ".decision_crash_restart", ".lease_expire_adopt", ".stale_owner_attempt", ".idempotent_phase_two_retry", ".recovery_repair" };
    try campaign(domain.DistributedTransactionScenario.replicated, names, 20, 0xA17F_5000, 1024, .transaction_outcomes);
}

test "paired cluster VOPR quorum loss and replay of ambiguous writes" {
    const names = .{ ".isolate_second", ".isolate_third", ".lose_majority", ".lose_reply", ".lose_vote_replies", ".recover_uncertain", ".restart_before_heal", ".heal", ".restart_all" };
    // Isolated voter, failure boundary, and whether the successor restarts before healing.
    try campaign(@import("vopr/replicated_recovery.zig").Scenario, names, 12, 0xA17F_5100, 64, .{ .paths = 2 * 3 * 2 });
}

test "paired cluster VOPR fenced publication after ownership returns" {
    const names = .{ ".transfer_second", ".transfer_third", ".resume_original", ".resume_interim", ".wrong_group", ".wrong_incarnation", ".interrupt_publication", ".recover", ".resume_before_retry", ".retry", ".resume_after_retry" };
    // Interim owner, away publication order, and all permutations of the four probes.
    try campaign(@import("vopr/replicated_worker.zig").Scenario, names, 18, 0xA17F_5200, 1024, .{ .paths = 2 * 2 * 24 });
}

test "paired cluster VOPR distributed data split and merge" {
    const names = .{ ".transport.immediate", ".transport.delayed", ".split.restart_metadata_leader", ".split.restart_source_leader", ".split.partition_metadata_leader", ".merge.no_additional_fault", ".merge.restart_metadata_leader", ".merge.restart_donor_leader", ".merge.partition_metadata_leader", ".execute_split_merge_history" };
    // Transport delay, split fault, and merge fault.
    try campaign(@import("vopr/replicated_topology.zig").Scenario, names, 4, 0xA17F_5300, 512, .{ .paths = 2 * 3 * 4 });
}
