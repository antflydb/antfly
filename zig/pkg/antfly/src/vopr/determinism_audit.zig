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

//! Checked manifest of replayable Antfly VOPR adapters. Search-policy and CLI
//! implementation files are intentionally outside this manifest: their seeded
//! exploration PRNG and native worker threads choose complete histories but do
//! not execute inside, or contribute state to, a replayable world.

const std = @import("std");
const vopr = @import("vopr");

const Source = struct {
    path: []const u8,
    bytes: []const u8,
    bounds: ?struct { begin: []const u8, end: []const u8 } = null,

    // Search embedded source at test time. Evaluating several megabytes of
    // production code at comptime dominates every edit/replay iteration.
    fn selected(self: Source) ![]const u8 {
        const bounds = self.bounds orelse return self.bytes;
        const start = std.mem.indexOf(u8, self.bytes, bounds.begin) orelse return error.AuditStartNotFound;
        const tail = self.bytes[start..];
        const end = std.mem.indexOf(u8, tail, bounds.end) orelse return error.AuditEndNotFound;
        return tail[0..end];
    }
};

const metadata_vopr_source = @embedFile("../metadata/vopr_harness.zig");
const raft_reconciler_source = @embedFile("../raft/reconciler.zig");

const replayable_sources = [_]Source{
    .{ .path = "vopr/index_maintenance.zig", .bytes = @embedFile("index_maintenance.zig") },
    .{ .path = "vopr/admission.zig", .bytes = @embedFile("admission.zig") },
    .{ .path = "vopr/auth_lifecycle.zig", .bytes = @embedFile("auth_lifecycle.zig") },
    .{ .path = "vopr/backfill_marker_discovery.zig", .bytes = @embedFile("backfill_marker_discovery.zig") },
    .{ .path = "vopr/capi_lite_lifecycle.zig", .bytes = @embedFile("capi_lite_lifecycle.zig") },
    .{ .path = "vopr/composed_query.zig", .bytes = @embedFile("composed_query.zig") },
    .{ .path = "vopr/config_extension_lifecycle.zig", .bytes = @embedFile("config_extension_lifecycle.zig") },
    .{ .path = "vopr/secrets.zig", .bytes = @embedFile("secrets.zig") },
    .{ .path = "vopr/data_server.zig", .bytes = @embedFile("data_server.zig") },
    .{ .path = "vopr/db_index_races.zig", .bytes = @embedFile("db_index_races.zig") },
    .{ .path = "vopr/distributed_query.zig", .bytes = @embedFile("distributed_query.zig") },
    .{ .path = "vopr/distributed_data.zig", .bytes = @embedFile("distributed_data.zig") },
    .{ .path = "vopr/domain_vopr.zig", .bytes = @embedFile("domain_vopr.zig") },
    .{ .path = "vopr/embedded_lite_lifecycle.zig", .bytes = @embedFile("embedded_lite_lifecycle.zig") },
    .{ .path = "vopr/external_lake.zig", .bytes = @embedFile("external_lake.zig") },
    .{ .path = "vopr/full_cluster.zig", .bytes = @embedFile("full_cluster.zig") },
    .{ .path = "vopr/generation_reranking.zig", .bytes = @embedFile("generation_reranking.zig") },
    .{ .path = "vopr/generation_lifecycle.zig", .bytes = @embedFile("generation_lifecycle.zig") },
    .{ .path = "vopr/http_disconnect.zig", .bytes = @embedFile("http_disconnect.zig") },
    .{ .path = "vopr/http_lifecycle.zig", .bytes = @embedFile("http_lifecycle.zig") },
    .{ .path = "vopr/media_runtime.zig", .bytes = @embedFile("media_runtime.zig") },
    .{ .path = "vopr/object_store.zig", .bytes = @embedFile("object_store.zig") },
    .{ .path = "vopr/parquet_cache.zig", .bytes = @embedFile("parquet_cache.zig") },
    .{ .path = "vopr/provider_boundaries.zig", .bytes = @embedFile("provider_boundaries.zig") },
    .{ .path = "vopr/provisioning_startup.zig", .bytes = @embedFile("provisioning_startup.zig") },
    .{ .path = "vopr/restore_admission.zig", .bytes = @embedFile("restore_admission.zig") },
    .{ .path = "vopr/production_cluster.zig", .bytes = @embedFile("production_cluster.zig") },
    .{ .path = "vopr/production_standby.zig", .bytes = @embedFile("production_standby.zig") },
    .{ .path = "vopr/query_embedding_cache.zig", .bytes = @embedFile("query_embedding_cache.zig") },
    .{ .path = "vopr/replicated_cluster.zig", .bytes = @embedFile("replicated_cluster.zig") },
    .{ .path = "vopr/replicated_recovery.zig", .bytes = @embedFile("replicated_recovery.zig") },
    .{ .path = "vopr/replicated_worker.zig", .bytes = @embedFile("replicated_worker.zig") },
    .{ .path = "vopr/replicated_topology.zig", .bytes = @embedFile("replicated_topology.zig") },
    .{ .path = "vopr/replication_backfill.zig", .bytes = @embedFile("replication_backfill.zig") },
    .{ .path = "vopr/request_lifecycle.zig", .bytes = @embedFile("request_lifecycle.zig") },
    .{ .path = "vopr/resource_pressure.zig", .bytes = @embedFile("resource_pressure.zig") },
    .{ .path = "vopr/serverless_workflow.zig", .bytes = @embedFile("serverless_workflow.zig") },
    .{ .path = "vopr/supervision.zig", .bytes = @embedFile("supervision.zig") },
    .{ .path = "vopr/upgrade_compatibility.zig", .bytes = @embedFile("upgrade_compatibility.zig") },
    .{ .path = "raft/vopr.zig", .bytes = @embedFile("../raft/vopr.zig") },
    .{
        .path = "data/runtime.zig#maintenance-worker",
        .bytes = @embedFile("../data/runtime.zig"),
        .bounds = .{ .begin = "    fn lsmMaintenanceWorkerMain(", .end = "    pub fn baseUri(" },
    },
    .{
        .path = "raft/host.zig#monotonic-clock",
        .bytes = @embedFile("../raft/host.zig"),
        .bounds = .{ .begin = "    pub fn monotonicNs(", .end = "    pub fn listGroupIds(" },
    },
    .{
        .path = "raft/reconciler.zig#live-retry-clock",
        .bytes = raft_reconciler_source,
        .bounds = .{ .begin = "    fn buildLiveConvergence(", .end = "        var scanned:" },
    },
    .{
        .path = "raft/reconciler.zig#admission-retry-clock",
        .bytes = raft_reconciler_source,
        .bounds = .{ .begin = "    pub fn prepare(self: *Reconciler)", .end = "        for (intents, 0..) |intent, intent_index|" },
    },
    .{
        .path = "raft/reconciler.zig#failure-retry-clock",
        .bytes = raft_reconciler_source,
        .bounds = .{ .begin = "    fn recordGroupFailureImpl(", .end = "        self.failure_retries.putAssumeCapacity(" },
    },
    .{
        .path = "raft/reconciler.zig#route-retry-clock",
        .bytes = raft_reconciler_source,
        .bounds = .{ .begin = "    fn recordRouteRefreshResult(", .end = "    fn deferRouteRefresh(" },
    },
    .{
        .path = "raft/reconciler.zig#policy-retry-clock",
        .bytes = raft_reconciler_source,
        .bounds = .{ .begin = "    fn recordPolicyValidationResult(", .end = "    fn countRouteRetrying(" },
    },
    // These production retry/deadline consumers must use the same borrowed
    // clock as their sleeps; host time can change an exact replay's timers.
    .{
        // Failed sends return to Raft for retry. Audit the sender and its
        // completion/queue paths rather than the removed HTTP retry timer.
        .path = "raft/transport/http_driver.zig#sender-completion-queue",
        .bytes = @embedFile("../raft/transport/http_driver.zig"),
        .bounds = .{ .begin = "    fn asyncSenderMain(", .end = "test \"http driver module compiles\"" },
    },
    .{
        .path = "raft/transport/http_snapshot.zig#transfer-deadline",
        .bytes = @embedFile("../raft/transport/http_snapshot.zig"),
        .bounds = .{ .begin = "    fn transferDeadlineNs(", .end = "    /// Completion-barrier transport" },
    },
    .{
        .path = "raft/transport/http_snapshot.zig#retry-clock",
        .bytes = @embedFile("../raft/transport/http_snapshot.zig"),
        .bounds = .{ .begin = "    fn nextSnapshotSendSleepMs(", .end = "    fn snapshotRetryDelayMs(" },
    },
    .{ .path = "storage/lsm_vopr.zig", .bytes = @embedFile("../storage/lsm_vopr.zig") },
    .{ .path = "storage/hot_standby/vopr.zig", .bytes = @embedFile("../storage/hot_standby/vopr.zig") },
    .{ .path = "storage/wal_vopr.zig", .bytes = @embedFile("../storage/wal_vopr.zig") },
    .{ .path = "storage/persistent_vopr.zig", .bytes = @embedFile("../storage/persistent_vopr.zig") },
    .{ .path = "storage/transaction_vopr.zig", .bytes = @embedFile("../storage/transaction_vopr.zig") },
    .{ .path = "storage/index_manager_vopr.zig", .bytes = @embedFile("../storage/index_manager_vopr.zig") },
    .{ .path = "storage/db_split_vopr.zig", .bytes = @embedFile("../storage/db_split_vopr.zig") },
    .{
        .path = "metadata/vopr_harness.zig#DistributedDataVoprScenario",
        .bytes = metadata_vopr_source,
        .bounds = .{ .begin = "pub const DistributedDataVoprCampaignConfig", .end = "fn runAutomaticMergePublicTrafficScenario" },
    },
    .{
        .path = "metadata/vopr_harness.zig#MetadataVoprScenario",
        .bytes = metadata_vopr_source,
        .bounds = .{ .begin = "const metadata_vopr_scenario_version", .end = "test \"metadata VOPR" },
    },
};

test "replayable Antfly VOPR sources pass the fail-closed determinism audit" {
    for (replayable_sources) |source| {
        const bytes = source.selected() catch |err| {
            std.debug.print("determinism audit boundary missing in {s}: {s}\n", .{ source.path, @errorName(err) });
            return err;
        };
        if (vopr.determinism.firstFinding(bytes)) |finding| {
            std.debug.print("determinism violation {s}:{d}:{d} category={s} token={s}\n", .{
                source.path,
                finding.line,
                finding.column,
                @tagName(finding.category),
                finding.token,
            });
            return error.UncontrolledDeterminismSource;
        }
    }
}

test "determinism manifest covers every exported Antfly VOPR source" {
    const root_source = @embedFile("../root.zig");
    var lines = std.mem.splitScalar(u8, root_source, '\n');
    while (lines.next()) |line| {
        if (std.mem.indexOf(u8, line, "_vopr = @import(\"") == null) continue;
        const import_start = std.mem.indexOf(u8, line, "@import(\"").? + "@import(\"".len;
        const suffix = line[import_start..];
        const import_end = std.mem.indexOfScalar(u8, suffix, '"') orelse return error.InvalidVoprRootImport;
        const path = suffix[0..import_end];
        if (!std.mem.endsWith(u8, path, ".zig")) continue;
        if (std.mem.eql(u8, path, "vopr/determinism_audit.zig")) continue;
        var found = false;
        for (replayable_sources) |source| {
            if (std.mem.eql(u8, source.path, path)) {
                found = true;
                break;
            }
        }
        if (!found) {
            std.debug.print("exported VOPR source missing from determinism manifest: {s}\n", .{path});
            return error.VoprDeterminismManifestIncomplete;
        }
    }
}
