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

/// One observation per completed operation, including failed work. These
/// are process totals. Identities and per-shard details belong in traces.
pub const Operation = enum { query, ranked_execution, write, recovery, replay, flush, compaction, statement_admission, temporal_scan, scheduler_wait, shard_execution, retained_rpc, retained_rpc_client, consensus_apply, consensus_projection, consensus_queue, transaction_commit, statement_close, statement_close_queue, index_repair };

const names = @typeInfo(Operation).@"enum".field_names;
const bounds_ms = [_]u64{ 1, 5, 10, 20, 50, 100, 200, 250, 500, 1000, 2500, 5000, 10000, 30000 };
const seconds = [_][]const u8{ "0.001", "0.005", "0.01", "0.02", "0.05", "0.1", "0.2", "0.25", "0.5", "1", "2.5", "5", "10", "30", "+Inf" };
const Counter = std.atomic.Value(u64);

const Histogram = struct {
    // Disjoint buckets keep the write path to one atomic bucket increment.
    buckets: [bounds_ms.len + 1]Counter = @splat(.init(0)),
    wall_ns: Counter = .init(0),
    failures: Counter = .init(0),
    cpu_ns: Counter = .init(0),
    cpu_samples: Counter = .init(0),

    fn observeCpu(self: *Histogram, cpu: ?u64) void {
        const ns = cpu orelse return;
        _ = self.cpu_ns.fetchAdd(ns, .monotonic);
        _ = self.cpu_samples.fetchAdd(1, .monotonic);
    }

    fn observe(self: *Histogram, ns: u64, failed: bool) void {
        const index = for (bounds_ms, 0..) |ms, i| {
            if (ns <= ms * std.time.ns_per_ms) break i;
        } else bounds_ms.len;
        _ = self.wall_ns.fetchAdd(ns, .monotonic);
        if (failed) _ = self.failures.fetchAdd(1, .monotonic);
        _ = self.buckets[index].fetchAdd(1, .monotonic);
    }
};

const Collection = [names.len]Histogram;
const Operations = @import("operation_state.zig").shared("antfly_operation_metrics_v5", Collection, @splat(.{}), false);

pub fn record(op: Operation, wall_ns: u64, failed: bool) void {
    Operations.get()[@backingInt(op)].observe(wall_ns, failed);
}

pub fn recordCpu(op: Operation, cpu: ?u64) void {
    Operations.get()[@backingInt(op)].observeCpu(cpu);
}

const Scanned = @import("operation_state.zig").shared("antfly_operation_scanned_v1", Counter, .init(0), false);

pub fn scanned(rows: u64) void {
    _ = Scanned.get().fetchAdd(rows, .monotonic);
}

pub const Route = enum {
    scan,
    materialized_temporal,
    scan_missing_temporal_index,
    scan_stale_temporal_index,
    scan_temporal_index_not_ready,
    scan_temporal_schema_changed,
    scan_temporal_materialization_declined,
    scan_temporal_budget,
    scan_temporal_owner_unavailable,
    scan_unproven_temporal_predicate,
    scan_unsupported_temporal_shape,
    other,
};

const routes = @typeInfo(Route).@"enum".field_names;
const RouteCounts = @import("operation_state.zig").shared("antfly_aggregation_routes_v1", [routes.len]Counter, @splat(.init(0)), false);
const Repins = @import("operation_state.zig").shared("antfly_statement_repins_v1", [2]Counter, @splat(.init(0)), false);

pub fn recordRoute(route: Route) void {
    _ = RouteCounts.get()[@backingInt(route)].fetchAdd(1, .monotonic);
}

// Count at the point of failure, before internal failures are mapped to
// public retry classes. Sample gate state only after a failed try-lock.
// The holder may have released between observations.
pub const CaptureConflict = enum {
    owner_registry,
    owner_transition,
    owner_cold_slot,
    owner_unavailable,
    pin_native,
    pin_prefix,
    primary_mutation,
    primary_capture,
    primary_other,
    replay_mutation,
    replay_capture,
    replay_other,
    transaction,

    pub fn sample(comptime gate: enum { primary, replay }, admission: anytype) CaptureConflict {
        const prefix = @tagName(gate);
        // Atomic projections count as mutations for optimistic readers
        // but cannot block logical capture. Sample the conflicting lock.
        if (admission.lock.sharedHoldersPresent()) return @field(CaptureConflict, prefix ++ "_mutation");
        if (admission.lock.exclusiveAdmissionClosed() or
            (gate == .primary and admission.physical_lock.exclusiveAdmissionClosed()))
            return @field(CaptureConflict, prefix ++ "_capture");
        return @field(CaptureConflict, prefix ++ "_other");
    }

    // Capture runs synchronously on one worker, including through the
    // kernel boundary. Only a single observed conflict can label the
    // subsequent pause. Multiple observations stay unattributed.
    pub fn cursor() u64 {
        return WorkerCapture.get().sequence;
    }

    pub fn observedSince(sequence: u64) ?CaptureConflict {
        const recent = WorkerCapture.get();
        return if (recent.sequence == sequence +% 1) recent.reason else null;
    }

    pub fn record(reason: CaptureConflict) void {
        const recent = WorkerCapture.get();
        recent.* = .{ .sequence = recent.sequence +% 1, .reason = reason };
        _ = CaptureCounters.get()[@backingInt(reason)].fetchAdd(1, .monotonic);
    }
};
const WorkerCapture = @import("operation_state.zig").shared("antfly_worker_capture_v1", struct {
    sequence: u64 = 0,
    reason: CaptureConflict = .owner_registry,
}, .{}, true);
const conflict_names = @typeInfo(CaptureConflict).@"enum".field_names;
const CaptureCounters = @import("operation_state.zig").shared("antfly_capture_conflicts_v2", [conflict_names.len]Counter, @splat(.init(0)), false);

const AlignmentReasons = enum { empty, replay_lag, floor, disjoint };
const reasons = @typeInfo(AlignmentReasons).@"enum".field_names;
const AlignmentRepins = @import("operation_state.zig").shared("antfly_alignment_repins_v1", [reasons.len]Counter, @splat(.init(0)), false);

pub fn recordRetries(admission: anytype) void {
    const alignment = admission.alignment_repins;
    const interval = admission.interval_repins;
    if (alignment != 0) {
        inline for (reasons, 0..) |reason, i| {
            const count = @field(admission, "alignment_" ++ reason);
            if (count != 0) _ = AlignmentRepins.get()[i].fetchAdd(count, .monotonic);
        }
    }
    if (alignment != 0) _ = Repins.get()[0].fetchAdd(alignment, .monotonic);
    if (interval != 0) _ = Repins.get()[1].fetchAdd(interval, .monotonic);
}

const HttpFailures = @import("operation_state.zig").shared("antfly_http_failures_v1", [2]Counter, @splat(.init(0)), false);
pub fn httpFailure(status: u16) void {
    const i: usize = switch (status) {
        503 => 0,
        504 => 1,
        else => return,
    };
    _ = HttpFailures.get()[i].fetchAdd(1, .monotonic);
}

pub fn writePrometheus(writer: *std.Io.Writer) !void {
    try writeCollection(writer, Operations.get());
    try writer.writeAll("# HELP antfly_statement_capture_conflicts_total Statement capture misses by owner, storage gate state or pin stage.\n# TYPE antfly_statement_capture_conflicts_total counter\n");
    for (CaptureCounters.get(), conflict_names) |*counter, reason| {
        try writer.print("antfly_statement_capture_conflicts_total{{observed=\"{s}\"}} {d}\n", .{ reason, counter.load(.monotonic) });
    }
    try writer.writeAll("# HELP antfly_aggregation_executions_total Ranked aggregations by execution path.\n# TYPE antfly_aggregation_executions_total counter\n");
    for (RouteCounts.get(), routes) |*counter, route| {
        try writer.print("antfly_aggregation_executions_total{{route=\"{s}\"}} {d}\n", .{ route, counter.load(.monotonic) });
    }
    try writer.writeAll("# HELP antfly_statement_repins_total Reader reacquisitions during statement admission including failed attempts.\n# TYPE antfly_statement_repins_total counter\n");
    for (Repins.get(), [_][]const u8{ "alignment", "interval" }) |*counter, reason| {
        try writer.print("antfly_statement_repins_total{{reason=\"{s}\"}} {d}\n", .{ reason, counter.load(.monotonic) });
    }
    try writer.writeAll("# HELP antfly_statement_alignment_repins_total Reader reacquisition attempts by limiting visibility condition.\n# TYPE antfly_statement_alignment_repins_total counter\n");
    for (AlignmentRepins.get(), reasons) |*counter, reason| {
        try writer.print("antfly_statement_alignment_repins_total{{reason=\"{s}\"}} {d}\n", .{ reason, counter.load(.monotonic) });
    }
    try writer.writeAll("# HELP antfly_http_availability_failures_total Completed API responses with status 503 or 504.\n# TYPE antfly_http_availability_failures_total counter\n");
    for (HttpFailures.get(), 503..) |*counter, status| {
        try writer.print("antfly_http_availability_failures_total{{status=\"{d}\"}} {d}\n", .{ status, counter.load(.monotonic) });
    }
    try writer.print("# HELP antfly_temporal_rows_scanned_total Physical document rows visited by exact histogram scans including failed scans.\n# TYPE antfly_temporal_rows_scanned_total counter\nantfly_temporal_rows_scanned_total {d}\n", .{Scanned.get().load(.monotonic)});
    try writer.print("# HELP antfly_flight_dropped_total Recorder events discarded under contention.\n# TYPE antfly_flight_dropped_total counter\nantfly_flight_dropped_total {d}\n", .{@import("flight.zig").recorder().dropped.load(.monotonic)});
}

fn writeCollection(writer: *std.Io.Writer, collection: *const Collection) !void {
    try writer.writeAll(
        "# HELP antfly_operation_duration_seconds Wall time of completed operations including failures.\n" ++
            "# TYPE antfly_operation_duration_seconds histogram\n",
    );
    for (collection, names) |*hist, name| {
        // Derive _count from the same samples as +Inf even if a writer
        // races the scrape. Sum and failures are independent observations.
        var count: u64 = 0;
        for (&hist.buckets, seconds) |*bucket, le| {
            count +%= bucket.load(.monotonic);
            try writer.print("antfly_operation_duration_seconds_bucket{{operation=\"{s}\",le=\"{s}\"}} {d}\n", .{ name, le, count });
        }
        const ns = hist.wall_ns.load(.monotonic);
        try writer.print("antfly_operation_duration_seconds_sum{{operation=\"{s}\"}} {d}.{d:0>9}\n", .{ name, ns / std.time.ns_per_s, ns % std.time.ns_per_s });
        try writer.print("antfly_operation_duration_seconds_count{{operation=\"{s}\"}} {d}\n", .{ name, count });
    }
    try writer.writeAll("# HELP antfly_operation_thread_cpu_seconds_total Calling thread CPU time including nested operations. Do not sum across operation kinds.\n# TYPE antfly_operation_thread_cpu_seconds_total counter\n");
    for (collection, names) |*hist, name| {
        const ns = hist.cpu_ns.load(.monotonic);
        try writer.print("antfly_operation_thread_cpu_seconds_total{{operation=\"{s}\"}} {d}.{d:0>9}\n", .{ name, ns / std.time.ns_per_s, ns % std.time.ns_per_s });
    }
    try writer.writeAll("# HELP antfly_operation_thread_cpu_samples_total Completed operations with a usable calling thread CPU clock.\n# TYPE antfly_operation_thread_cpu_samples_total counter\n");
    for (collection, names) |*hist, name| {
        try writer.print("antfly_operation_thread_cpu_samples_total{{operation=\"{s}\"}} {d}\n", .{ name, hist.cpu_samples.load(.monotonic) });
    }
    try writer.writeAll(
        "# HELP antfly_operation_failures_total Operations ending in failure.\n" ++
            "# TYPE antfly_operation_failures_total counter\n",
    );
    for (collection, names) |*hist, name| {
        try writer.print("antfly_operation_failures_total{{operation=\"{s}\"}} {d}\n", .{ name, hist.failures.load(.monotonic) });
    }
}

test "operation metrics bound series and export cumulative durations including failures" {
    var collection: Collection = @splat(.{});
    const query = &collection[@backingInt(Operation.query)];
    query.observe(20 * std.time.ns_per_ms, false);
    query.observe(20 * std.time.ns_per_ms + 1, true);
    query.observe(31 * std.time.ns_per_s, false);
    query.observeCpu(null);
    query.observeCpu(0);
    query.observeCpu(1500000000);
    var output: std.Io.Writer.Allocating = .init(std.testing.allocator);
    defer output.deinit();
    try writeCollection(&output.writer, &collection);
    const text = output.written();
    try std.testing.expectEqual(names.len * seconds.len, std.mem.count(u8, text, "antfly_operation_duration_seconds_bucket{"));
    for ([_][]const u8{
        "antfly_operation_thread_cpu_seconds_total{operation=\"query\"} 1.500000000\n",
        "antfly_operation_thread_cpu_samples_total{operation=\"query\"} 2\n",
        "antfly_operation_duration_seconds_bucket{operation=\"query\",le=\"0.01\"} 0\n",
        "antfly_operation_duration_seconds_bucket{operation=\"query\",le=\"0.02\"} 1\n",
        "antfly_operation_duration_seconds_bucket{operation=\"query\",le=\"0.05\"} 2\n",
        "antfly_operation_duration_seconds_bucket{operation=\"query\",le=\"30\"} 2\n",
        "antfly_operation_duration_seconds_bucket{operation=\"query\",le=\"+Inf\"} 3\n",
        "antfly_operation_duration_seconds_count{operation=\"query\"} 3\n",
        "antfly_operation_duration_seconds_sum{operation=\"query\"} 31.040000001\n",
        "antfly_operation_failures_total{operation=\"query\"} 1\n",
        "antfly_operation_failures_total{operation=\"compaction\"} 0\n",
    }) |line| try std.testing.expect(std.mem.indexOf(u8, text, line) != null);
}

pub fn provideState() void {
    inline for (.{ Operations, Scanned, RouteCounts, Repins, AlignmentRepins, HttpFailures, CaptureCounters, WorkerCapture }) |State| State.provide();
}
