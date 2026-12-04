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
const cli = @import("mod.zig");
const antfly_client = @import("antfly-client");

// Readiness is advisory for a query: keep its control-plane lookup bounded so
// an unhealthy status endpoint cannot hold the data-plane request hostage.
const semantic_readiness_timeout_ms: u64 = 1_500;
// Retrieval agents have their own server-side index selection and readiness
// checks. Keep the optional CLI advisory on a strict interactive latency bound
// and only run it when the caller explicitly selected indexes.
const retrieval_advisory_timeout_ms: u64 = 250;

/// `CreatedIndex` is a discriminated response union. Keep common CLI fields
/// behind total accessors so adding or reshaping one variant cannot silently
/// reintroduce flat-struct assumptions in release-only code paths.
pub fn createdIndexName(config: antfly_client.types.CreatedIndex) []const u8 {
    return switch (config) {
        inline else => |value| value.name,
    };
}

pub fn createdIndexType(config: antfly_client.types.CreatedIndex) antfly_client.types.IndexType {
    return switch (config) {
        .created_full_text_index => .full_text,
        .created_embeddings_index => .embeddings,
        .created_graph_index => .graph,
        .created_algebraic_index => .algebraic,
        .created_relational_index => .relational,
    };
}

/// Coverage is an integrity signal, but its completion semantics are policy
/// specific. External indexes are query-ready once replay is current even when
/// callers intentionally supplied vectors for only part of the source table.
pub fn coverageReady(status: antfly_client.types.DerivedCoverageStatus) bool {
    if (!status.observation_complete or status.config_mismatch_group_count != 0) return false;
    return status.policy == .external or status.complete;
}

pub fn embeddingIndexReady(stats: antfly_client.types.EmbeddingsIndexStats) bool {
    if (stats.milestones) |milestones| return milestones.complete.reached;
    if (stats.@"error" != null) return false;
    if (stats.backfill_state) |state| {
        if (!std.mem.eql(u8, state, "ready")) return false;
    } else if (stats.rebuilding orelse true) {
        return false;
    }
    const status = stats.coverage orelse return false;
    return coverageReady(status);
}

fn printEmbeddingReadinessWarning(
    table_name: []const u8,
    index: antfly_client.types.IndexStatus,
) void {
    const index_name = createdIndexName(index.config);
    const stats = switch (index.status) {
        .embeddings_index_stats => |value| value,
        else => {
            cli.output.notice(
                "warning: semantic index {s} has no embeddings readiness status; results may be incomplete. Run `antfly index wait --table {s} --index {s} --until complete`.\n",
                .{ index_name, table_name, index_name },
            );
            return;
        },
    };
    if (embeddingIndexReady(stats)) return;

    const state = if (stats.readiness_state) |observed|
        @tagName(observed)
    else if (stats.coverage) |coverage|
        if (coverage.config_mismatch_group_count > 0) "config_mismatch" else stats.backfill_state orelse "not_ready"
    else if (stats.backfill_state != null and std.mem.eql(u8, stats.backfill_state.?, "ready"))
        "coverage_unavailable"
    else
        stats.backfill_state orelse if (stats.rebuilding orelse true) "running" else "not_ready";
    if (stats.coverage) |coverage| {
        cli.output.notice(
            "warning: semantic index {s} is {s} (coverage {d}/{d}, complete={any}); results may be incomplete. Run `antfly index wait --table {s} --index {s} --until complete`.\n",
            .{ index_name, state, coverage.produced, coverage.source_total, coverage.complete, table_name, index_name },
        );
    } else if (stats.backfill_progress) |progress| {
        cli.output.notice(
            "warning: semantic index {s} is {s} ({d:.1}%); results may be incomplete. Run `antfly index wait --table {s} --index {s} --until complete`.\n",
            .{ index_name, state, @max(0.0, @min(1.0, progress)) * 100.0, table_name, index_name },
        );
    } else {
        cli.output.notice(
            "warning: semantic index {s} is {s}; results may be incomplete. Run `antfly index wait --table {s} --index {s} --until complete`.\n",
            .{ index_name, state, table_name, index_name },
        );
    }
}

fn selectedEarlier(selected: []const []const u8, index: usize) bool {
    for (selected[0..index]) |earlier| {
        if (std.mem.eql(u8, earlier, selected[index])) return true;
    }
    return false;
}

/// Best-effort semantic readiness advisory shared by direct queries and
/// retrieval-agent queries. It performs exactly one bounded list request and
/// accounts for every explicitly selected index without allocating or issuing
/// per-index requests.
pub fn warnIfSemanticIndexesAreNotReady(
    client: *antfly_client.AntflyClient,
    table_name: []const u8,
    selected_indexes: ?[]const []const u8,
) void {
    warnIfSemanticIndexesAreNotReadyWithTimeout(client, table_name, selected_indexes, semantic_readiness_timeout_ms);
}

pub fn warnIfSelectedSemanticIndexesAreNotReadyForRetrieval(
    client: *antfly_client.AntflyClient,
    table_name: []const u8,
    selected_indexes: ?[]const []const u8,
) void {
    if (selected_indexes == null) return;
    warnIfSemanticIndexesAreNotReadyWithTimeout(client, table_name, selected_indexes, retrieval_advisory_timeout_ms);
}

fn warnIfSemanticIndexesAreNotReadyWithTimeout(
    client: *antfly_client.AntflyClient,
    table_name: []const u8,
    selected_indexes: ?[]const []const u8,
    timeout_ms: u64,
) void {
    var resp = client.listIndexesResponseWithTimeout(table_name, timeout_ms) catch |err| {
        // Direct queries cancel their advisory as soon as the data-plane
        // response arrives. Cancellation is the healthy fast path, not a
        // user-facing readiness failure.
        if (err == error.Canceled or err == error.Cancelled) return;
        cli.output.notice("warning: unable to verify semantic index readiness: {s}\n", .{@errorName(err)});
        return;
    };
    defer resp.deinit();
    const parsed = resp.data orelse {
        cli.output.notice("warning: unable to verify semantic index readiness (HTTP {d})\n", .{resp.status_code});
        return;
    };

    if (selected_indexes) |selected| {
        for (selected, 0..) |name, selected_index| {
            if (selectedEarlier(selected, selected_index)) continue;
            var found: ?antfly_client.types.IndexStatus = null;
            for (parsed.value) |index| {
                if (std.mem.eql(u8, name, createdIndexName(index.config))) {
                    found = index;
                    break;
                }
            }
            const index = found orelse {
                cli.output.notice(
                    "warning: selected semantic index {s} was not found on table {s}; the query may fail.\n",
                    .{ name, table_name },
                );
                continue;
            };
            const index_type = createdIndexType(index.config);
            if (index_type != .embeddings) {
                cli.output.notice(
                    "warning: selected semantic index {s} is type {s}, not embeddings; the query may fail.\n",
                    .{ name, @tagName(index_type) },
                );
                continue;
            }
            printEmbeddingReadinessWarning(table_name, index);
        }
        return;
    }

    var embedding_count: usize = 0;
    for (parsed.value) |index| {
        if (createdIndexType(index.config) != .embeddings) continue;
        embedding_count += 1;
        printEmbeddingReadinessWarning(table_name, index);
    }
    if (embedding_count == 0) {
        cli.output.notice(
            "warning: table {s} has no embeddings indexes available for semantic search; the query may fail.\n",
            .{table_name},
        );
    }
}

fn makeCoverage(policy: antfly_client.types.DerivedCoverageStatusPolicy) antfly_client.types.DerivedCoverageStatus {
    return .{
        .policy = policy,
        .observation_complete = true,
        .observation_incomplete_reasons = &.{},
        .config_fingerprint = "0123456789abcdef",
        .summary_ready = true,
        .config_mismatch_group_count = 0,
        .source_total = 10,
        .produced = 5,
        .skipped = 0,
        .terminal_failed = 0,
        .covered = 5,
        .settled = 5,
        .uncovered = 5,
        .pending = 5,
        .complete = false,
        .healthy = false,
        .degraded = false,
    };
}

test "external readiness permits intentional partial coverage" {
    var external = makeCoverage(.external);
    try std.testing.expect(coverageReady(external));
    try std.testing.expect(embeddingIndexReady(.{
        .index_type = .embeddings,
        .backfill_state = "ready",
        .rebuilding = false,
        .coverage = external,
    }));

    var strict = makeCoverage(.strict);
    try std.testing.expect(!coverageReady(strict));
    strict.complete = true;
    strict.healthy = true;
    try std.testing.expect(coverageReady(strict));

    external.observation_complete = false;
    try std.testing.expect(!coverageReady(external));
    external.observation_complete = true;
    external.config_mismatch_group_count = 1;
    try std.testing.expect(!coverageReady(external));
}

test "semantic readiness selection deduplicates without allocation" {
    const selected = [_][]const u8{ "dense", "sparse", "dense" };
    try std.testing.expect(!selectedEarlier(&selected, 0));
    try std.testing.expect(!selectedEarlier(&selected, 1));
    try std.testing.expect(selectedEarlier(&selected, 2));
}

test "created index accessors cover every response variant" {
    const cases = [_]struct {
        config: antfly_client.types.CreatedIndex,
        name: []const u8,
        index_type: antfly_client.types.IndexType,
    }{
        .{ .config = .{ .created_full_text_index = .{ .name = "text", .type = "full_text" } }, .name = "text", .index_type = .full_text },
        .{ .config = .{ .created_embeddings_index = .{ .name = "dense", .type = "embeddings" } }, .name = "dense", .index_type = .embeddings },
        .{ .config = .{ .created_graph_index = .{ .name = "links", .type = "graph" } }, .name = "links", .index_type = .graph },
        .{ .config = .{ .created_algebraic_index = .{ .name = "rows", .type = "algebraic" } }, .name = "rows", .index_type = .algebraic },
    };
    for (cases) |case| {
        try std.testing.expectEqualStrings(case.name, createdIndexName(case.config));
        try std.testing.expectEqual(case.index_type, createdIndexType(case.config));
    }
}
