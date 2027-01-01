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
const builtin = @import("builtin");
const platform = @import("antfly_platform");
const time = platform.time;
const metrics = @import("operation_metrics.zig");
pub const CaptureConflict = metrics.CaptureConflict;
pub const flight = @import("flight.zig");

inline fn currentThreadId() std.Thread.Id {
    // The serialized freestanding host has one worker and no OS thread ID.
    if (comptime builtin.os.tag == .freestanding and builtin.single_threaded) return 0;
    return std.Thread.getCurrentId();
}

// Counter differences are sampled on the same worker only. No request
// pointers survive a yield or migrate between executors.
// Inclusive elapsed times on the calling worker. WAL append includes any
// synchronous local file sync. Other append callers may also sync files.
const IoCounters = struct {
    wal_lock_ns: u64 = 0,
    wal_append_ns: u64 = 0,
    // Append syscall phases are inclusive across files on this worker.
    // WAL preparation, retention and index publication run outside them.
    append_open_ns: u64 = 0,
    append_position_ns: u64 = 0,
    append_write_ns: u64 = 0,
    append_end_ns: u64 = 0,
    append_fsync_ns: u64 = 0,
    append_close_ns: u64 = 0,
    reader_route_ns: u64 = 0,
    reader_prefix_ns: u64 = 0,
    reader_validation_ns: u64 = 0,
    reader_release_ns: u64 = 0,
    capture_yield_ns: u64 = 0,
    consensus_apply_wait_ns: u64 = 0,
    statement_admission_ns: u64 = 0,
    admission_probe_ns: u64 = 0,
    decision_collect_ns: u64 = 0,
    admission_refresh_ns: u64 = 0,
    terminal_confirmation_ns: u64 = 0,
    proposal_wait_ns: u64 = 0,
    proposal_hold_ns: u64 = 0,
    route_lookup_ns: u64 = 0,
    decision_route_ns: u64 = 0,
    decision_validate_ns: u64 = 0,
    index_wait_ns: u64 = 0,
    // Nested in index_wait_ns. Preserve the inclusive visibility barrier.
    index_owner_ns: u64 = 0,
    index_status_ns: u64 = 0,
    index_report_ns: u64 = 0,
};
const WorkerIo = @import("operation_state.zig").shared("antfly_operation_worker_io_v10", IoCounters, .{}, true);
/// Per-visit clocks, sampled on the worker that captures the shard.
/// Return values only, never a pointer into another worker's TLS.
/// Wave diagnostics describe one critical shard, independently of the
/// coordinator's thread totals (which may include an inline lane).
pub const ReaderIo = struct {
    reader_route_ns: u64 = 0,
    reader_prefix_ns: u64 = 0,
    reader_validation_ns: u64 = 0,
    reader_release_ns: u64 = 0,

    pub fn sample() ReaderIo {
        const io = WorkerIo.get();
        var result: ReaderIo = undefined;
        inline for (@typeInfo(ReaderIo).@"struct".field_names) |field|
            @field(result, field) = @field(io.*, field);
        return result;
    }

    pub fn elapsed(start: ReaderIo) ReaderIo {
        var result = sample();
        inline for (@typeInfo(ReaderIo).@"struct".field_names) |field|
            @field(result, field) -%= @field(start, field);
        return result;
    }

    pub fn add(self: *ReaderIo, other: ReaderIo) void {
        inline for (@typeInfo(ReaderIo).@"struct".field_names) |field|
            @field(self.*, field) +|= @field(other, field);
    }
};

pub const IoTimer = struct {
    start: u64,
    pub fn begin() IoTimer {
        return .{ .start = time.monotonicNs() };
    }
    pub fn end(self: IoTimer, comptime field: std.meta.FieldEnum(IoCounters)) void {
        var last = self;
        last.advance(field);
    }
    pub fn advance(self: *IoTimer, comptime field: std.meta.FieldEnum(IoCounters)) void {
        const now = time.monotonicNs();
        @field(WorkerIo.get().*, @tagName(field)) +%= now -| self.start;
        self.start = now;
    }
};
test "worker IO counters measure span deltas across wrap" {
    const io = WorkerIo.get();
    const prior = io.*;
    defer io.* = prior;
    io.wal_append_ns = std.math.maxInt(u64) - 2;
    const span = Span.begin(.consensus_apply);
    io.wal_append_ns +%= 7;
    io.statement_admission_ns +%= 31;
    io.admission_probe_ns +%= 6;
    io.decision_collect_ns +%= 7;
    io.admission_refresh_ns +%= 8;
    io.capture_yield_ns +%= 21;
    io.terminal_confirmation_ns +%= 3;
    io.consensus_apply_wait_ns +%= 2;
    io.index_wait_ns +%= 11;
    io.index_owner_ns +%= 5;
    io.index_status_ns +%= 3;
    io.index_report_ns +%= 2;
    const receipt = span.delivery(17, span.start_ns, span.start_ns + 10);
    try std.testing.expectEqual(31, receipt.statement_admission_ns.?);
    try std.testing.expectEqual(6, receipt.admission_probe_ns.?);
    try std.testing.expectEqual(7, receipt.decision_collect_ns.?);
    try std.testing.expectEqual(8, receipt.admission_refresh_ns.?);
    try std.testing.expectEqual(3, receipt.terminal_confirmation_ns.?);
    try std.testing.expectEqual(2, receipt.local_apply_ns.?);
    try std.testing.expectEqual(11, receipt.index_wait_ns.?);
    try std.testing.expectEqual(5, receipt.index_owner_ns.?);
    try std.testing.expectEqual(3, receipt.index_status_ns.?);
    try std.testing.expectEqual(2, receipt.index_report_ns.?);
    try std.testing.expectEqual(21, span.ioElapsed(io, .capture_yield_ns).?);
    try std.testing.expectEqual(7, span.ioElapsed(io, .wal_append_ns).?);
    try std.testing.expectEqual(0, span.ioElapsed(io, .wal_lock_ns).?);
    var moved = span;
    moved.thread +%= 1;
    const missing = moved.delivery(17, span.start_ns, span.start_ns + 10);
    try std.testing.expectEqualDeep(Delivery{ .shard = 17, .queued_ns = 0, .wall_ns = 10, .cpu_ns = null, .local_apply_ns = null, .sync_ns = null, .backend_ns = null }, missing);
}

const BackendWait = @import("operation_state.zig").shared("antfly_operation_wait_v1", u64, 0, true);
pub fn provideState() void {
    WorkerIo.provide();
    HistoryPreflight.Worker.provide();
    BackendWait.provide();
    flight.provideState();
    metrics.provideState();
}

pub fn lockWaitTotal() u64 {
    return BackendWait.get().*;
}
pub fn lockWait(ns: u64) void {
    BackendWait.get().* +%= ns;
    if (ns >= std.time.ns_per_ms) {
        _ = flight.recorder().record(.{ .op = .lock_wait, .end_ns = time.monotonicNs(), .wall_ns = ns }, ns >= 5 * std.time.ns_per_s);
    }
}

// Called under a storage mutex. Never allocate, wait or write logs here.
pub fn maintenance(comptime op: metrics.Operation, elapsed_ns: u64) void {
    metrics.record(op, elapsed_ns, null, false);
    _ = flight.recorder().record(.{
        .op = switch (op) {
            .flush => .flush,
            .compaction => .compaction,
            else => @compileError("unexpected maintenance operation"),
        },
        .end_ns = time.monotonicNs(),
        .wall_ns = elapsed_ns,
    }, elapsed_ns >= 5 * std.time.ns_per_s);
}

/// Passed by value. Retained readers can outlive the request.
pub const Context = struct {
    statement_id: u128 = 0,
    shard: u64 = 0,
};

pub fn newStatementId(io: ?std.Io, local: u64) u128 {
    const source = io orelse return local;
    var id: u128 = undefined;
    source.random(std.mem.asBytes(&id));
    return id | (@as(u128, 1) << 127);
}

pub const Admission = struct {
    elapsed_ns: u64 = 0,
    attempts: usize = 0,
    route_ns: u64 = 0,
    // Disjoint subsets of route_ns across all attempts. Group resolution
    // includes peer selection. Descriptors cover the local batch load.
    route_lookup_ns: u64 = 0,
    route_descriptors_ns: u64 = 0,
    // The joined side is prepared before the ranked admission wave.
    route_join_catalog_ns: u64 = 0,
    route_join_local_ns: u64 = 0,
    route_join_remote_ns: u64 = 0,
    // The policy interval is nested in route_descriptors_ns.
    descriptor_policy_ns: u64 = 0,
    descriptor_policy_checks: usize = 0,
    inline_capture_lanes: usize = 0,
    descriptor_batches: usize = 0,
    reused_descriptor_batches: usize = 0,
    admit_ns: u64 = 0,
    fence_ns: u64 = 0,
    pin_ns: u64 = 0,
    validate_ns: u64 = 0,
    visibility_ns: u64 = 0,
    replay_ns: u64 = 0,
    capture_backoff_ns: u64 = 0,
    // Non-overlapping subsets of capture_backoff_ns on critical lanes.
    // Each counts time parked after a specific observed conflict, never
    // an estimate of the lock holder's execution time.
    registry_backoff_ns: u64 = 0,
    primary_backoff_ns: u64 = 0,
    replay_backoff_ns: u64 = 0,
    pin_backoff_ns: u64 = 0,
    alignment_backoff_ns: u64 = 0,
    // Requested is the offered delay, overrun sums positive overruns per
    // attempt. Paced and watch timings are subsets of backoff, not extra
    // phases to add to admission. A fallback may sleep without a watch.
    alignment_requested_ns: u64 = 0,
    alignment_overrun_ns: u64 = 0,
    alignment_paced_ns: u64 = 0,
    alignment_register_ns: u64 = 0,
    alignment_park_ns: u64 = 0,
    alignment_release_ns: u64 = 0,
    alignment_repins: usize = 0,
    alignment_rounds: usize = 0,
    alignment_unchanged: usize = 0,
    alignment_yields: usize = 0,
    alignment_yield_owners: usize = 0,
    alignment_parks: usize = 0,
    alignment_wakes: usize = 0,
    capture_parks: usize = 0,
    capture_wakes: usize = 0,
    alignment_empty: usize = 0,
    alignment_replay_lag: usize = 0,
    alignment_floor: usize = 0,
    alignment_disjoint: usize = 0,
    interval_repins: usize = 0,
    fence_misses: usize = 0,
    prefix_misses: usize = 0,
    last_alignment_shard: ?u64 = null,
    last_alignment_lag: ?u64 = null,
    retry_sleep_ns: u64 = 0,
    slowest_wave_shard: ?u64 = null,
    slowest_wave_ns: u64 = 0,
    slowest_wave_queue_ns: u64 = 0,
    slowest_wave_cpu_ns: ?u64 = null,
    slowest_wave_lock_ns: u64 = 0,
    slowest_wave_backoff_ns: u64 = 0,
    slowest_wave_route_ns: u64 = 0,
    slowest_wave_prefix_ns: u64 = 0,
    slowest_wave_validation_ns: u64 = 0,
    slowest_wave_release_ns: u64 = 0,
    capture_admit_failures: usize = 0,
    capture_fence_failures: usize = 0,
    capture_pin_failures: usize = 0,
    capture_validate_failures: usize = 0,
    capture_replay_failures: usize = 0,
    capture_visibility_failures: usize = 0,
    capture_route_failures: usize = 0,
};

pub const Route = metrics.Route;

/// Count only owners contributing to the returned histograms. Discarded
/// probes and abandoned folds must never make a full scan look incremental.
pub const TemporalCoverage = struct {
    materialized_shards: usize = 0,
    exact_shards: usize = 0,
    pending_shards: usize = 0,
    pending_keys: u64 = 0,
    pending_cells: u64 = 0,
};

/// Detailed RPC attribution is opt-in with full slow-operation recording.
/// Ordinary bindings still report their aggregate catalog duration.
pub fn measureCatalogReads() bool {
    return builtin.is_test or threshold() == 0;
}

/// Coordinator-local durations before statement acquisition. The sums
/// describe the selected routing attempt, including policy at ingress.
/// A missing stage was not measured. No absolute clocks cross an RPC.
pub const Preparation = struct {
    // One HTTP table request, frozen before native dispatch and its retry
    // loop. Catalog resolution is nested inside public binding. The physical
    // permission and row-filter check follows binding, before dispatch.
    before_dispatch_ns: ?u64 = null,
    public_binding_ns: ?u64 = null,
    catalog_resolve_ns: ?u64 = null,
    catalog: ?@import("../../api/catalog_timing.zig") = null,
    authorization_ns: ?u64 = null,
    ingress_policy_ns: ?u64 = null,
    routing_session_ns: ?u64 = null,
    routed_span_ns: ?u64 = null,
    preflight_ns: ?u64 = null,
    // Subset of preflight_ns, absent for a single range.
    identity_ns: ?u64 = null,

    pub fn withIngress(self: Preparation, ns: u64) Preparation {
        // A nested source call starts a new ingress. Do not carry a parent
        // routing attempt or attribute a shared dispatch to another reader.
        if (self.before_dispatch_ns == null or self.ingress_policy_ns != null) return .{ .ingress_policy_ns = ns };
        return .{
            .before_dispatch_ns = self.before_dispatch_ns,
            .public_binding_ns = self.public_binding_ns,
            .catalog_resolve_ns = self.catalog_resolve_ns,
            .catalog = self.catalog,
            .authorization_ns = self.authorization_ns,
            .ingress_policy_ns = ns,
        };
    }

    pub fn elapsed(self: Preparation) u64 {
        return (self.before_dispatch_ns orelse 0) +| (self.ingress_policy_ns orelse 0) +| (self.routing_session_ns orelse 0) +| (self.routed_span_ns orelse 0) +| (self.preflight_ns orelse 0);
    }
};

/// Validation runs after response encoding. Only the terminal event can
/// describe the handoff, including failed and partially completed checks.
pub const Handoff = struct {
    readers_ns: ?u64 = null,
    authority_ns: ?u64 = null,
    policy_ns: ?u64 = null,
    release_ns: ?u64 = null,
};

pub const Execution = struct {
    preparation: ?Preparation = null,
    handoff: ?Handoff = null,
    aggregation_route: ?Route = null,
    temporal: ?TemporalCoverage = null,
    merge_ns: u64 = 0,
    waves: usize = 0,
    wave_wall_ns: u64 = 0,
    wave_tail_worker_ns: u64 = 0,
    wave_tail_cpu_ns: u64 = 0,
    wave_tail_measured: usize = 0,
    wave_tail_lock_wait_ns: u64 = 0,
    longest_wave_ns: u64 = 0,
    longest_wave_last_shard: ?u64 = null,
    statement_id: u128 = 0,
    admission: ?Admission = null,
    worker_backend_lock_wait_ns: u64 = 0,
    slowest_backend_lock_wait_ns: u64 = 0,
    shards: usize = 0,
    before_execution_ns: u64 = 0,
    execution_ns: u64 = 0,
    worker_calls: usize = 0,
    measured_calls: usize = 0,
    worker_cpu_ns: u64 = 0,
    inline_cpu_ns: u64 = 0,
    max_submit_to_start_ns: u64 = 0,
    slowest_shard: ?u64 = null,
    slowest_worker_ns: u64 = 0,
    slowest_cpu_ns: ?u64 = null,
    slowest_submit_to_start_ns: u64 = 0,

    // A declined temporal plan can still contribute decode and reduction
    // work before the exact or ranked fallback merges the final rows.
    pub fn observeMerge(self: *Execution, elapsed_ns: u64, nested_ns: u64) void {
        self.merge_ns +|= elapsed_ns -| nested_ns;
    }

    // Each wave joins before the next wave can start. Attribute only the
    // worker finishing last in each wave, not marginal maxima from different
    // workers. Dispatch and join overhead are included in wave wall time.
    pub fn observeWave(self: *Execution, wall: u64, shard: u64, worker_ns: u64, cpu: ?u64, lock_ns: u64) void {
        self.waves +|= 1;
        self.wave_wall_ns +|= wall;
        self.wave_tail_worker_ns +|= worker_ns;
        self.wave_tail_lock_wait_ns +|= lock_ns;
        if (cpu) |sample| {
            self.wave_tail_measured +|= 1;
            self.wave_tail_cpu_ns +|= sample;
        }
        if (self.longest_wave_last_shard == null or wall > self.longest_wave_ns) {
            self.longest_wave_ns = wall;
            self.longest_wave_last_shard = shard;
        }
    }

    // Reduce after joining the workers. Remote calls include transport
    // in their wall time. Their CPU samples cover only local threads.
    pub fn observe(self: *Execution, shard: u64, queued: u64, wall: u64, cpu: ?u64, is_inline: bool, backend_ns: u64) void {
        self.worker_backend_lock_wait_ns +|= backend_ns;
        self.worker_calls +|= 1;
        self.max_submit_to_start_ns = @max(self.max_submit_to_start_ns, queued);
        if (cpu) |ns| {
            self.measured_calls +|= 1;
            self.worker_cpu_ns +|= ns;
            if (is_inline) self.inline_cpu_ns +|= ns;
        }
        if (self.slowest_shard == null or wall +| queued > self.slowest_worker_ns +| self.slowest_submit_to_start_ns) {
            self.slowest_backend_lock_wait_ns = backend_ns;
            self.slowest_shard = shard;
            self.slowest_worker_ns = wall;
            self.slowest_cpu_ns = cpu;
            self.slowest_submit_to_start_ns = queued;
        }
    }
};

// Cache this process setting without serializing concurrent first callers.
var log_threshold: platform.atomic.Value(u64) = .init(std.math.maxInt(u64));
fn threshold() u64 {
    const known = log_threshold.load(.monotonic);
    if (known != std.math.maxInt(u64)) return known;
    const configured = configuredThreshold();
    log_threshold.store(configured, .monotonic);
    return configured;
}

fn configuredThreshold() u64 {
    if (comptime builtin.link_libc) {
        if (std.c.getenv("ANTFLY_SLOW_OPERATION_MS")) |raw| {
            const ms = std.fmt.parseInt(u64, std.mem.span(raw), 10) catch return std.time.ns_per_s;
            return ms *| std.time.ns_per_ms;
        }
    }
    return std.time.ns_per_s;
}

// Durations are measured at dispatch and on the worker. Keep phase
// samples separate from the top-level duration to avoid double counting.
pub fn worker(statement: u128, shard: u64, start: u64, queued: u64, wall: u64, cpu: ?u64, failed: bool) void {
    metrics.record(.scheduler_wait, queued, null, false);
    metrics.record(.shard_execution, wall, cpu, failed);
    const recorder = flight.recorder();
    _ = recorder.record(.{ .op = .scheduler_wait, .trace_id = statement, .shard = shard, .end_ns = start, .wall_ns = queued }, queued >= 5 * std.time.ns_per_s);
    _ = recorder.record(.{ .op = .shard_execution, .trace_id = statement, .shard = shard, .end_ns = start +| wall, .wall_ns = wall, .cpu_ns = cpu, .outcome = if (failed) .failed else .ok }, wall >= 5 * std.time.ns_per_s);
}

// The recovery driver executes these operations serially. Measure the
// original calls including admission, retries and failed completions.
pub const Recovery = struct {
    pub const Phase = enum { coordinator, participant, resolve, seal, retire, purge };
    coordinator_ns: u64 = 0,
    participant_ns: u64 = 0,
    resolve_ns: u64 = 0,
    seal_ns: u64 = 0,
    retire_ns: u64 = 0,
    purge_ns: u64 = 0,
    calls: usize = 0,
    slowest_ns: u64 = 0,
    slowest_phase: ?Phase = null,
    slowest_group: u64 = 0,

    pub fn observe(self: *Recovery, phase: Phase, group: u64, ns: u64) void {
        self.calls += 1;
        switch (phase) {
            inline else => |kind| @field(self, @tagName(kind) ++ "_ns") +|= ns,
        }
        if (self.slowest_phase == null or ns > self.slowest_ns) {
            self.slowest_ns = ns;
            self.slowest_phase = phase;
            self.slowest_group = group;
        }
    }
};

fn cpuElapsed(same: bool, start: ?u64) ?u64 {
    if (!same or start == null) return null;
    return (time.threadCpuNs() orelse return null) -| start.?;
}

// For synchronous pinned calls only. Inline CPU overlaps the caller.
// These operations have no executor dispatch and must not contribute
// synthetic zero samples to the scheduler histogram.
pub const Inline = struct {
    start: u64,
    backend: u64,
    cpu: ?u64,
    thread: std.Thread.Id,

    pub fn begin() Inline {
        return .{ .start = time.monotonicNs(), .backend = lockWaitTotal(), .cpu = time.threadCpuNs(), .thread = currentThreadId() };
    }
    pub fn finish(self: Inline, stats: *Execution, shard: u64, failed: bool) void {
        const end = time.monotonicNs();
        const wall = end -| self.start;
        const same = self.thread == currentThreadId();
        const cpu = cpuElapsed(same, self.cpu);
        stats.observe(shard, 0, wall, cpu, true, if (same) lockWaitTotal() -% self.backend else 0);
        metrics.record(.shard_execution, wall, cpu, failed);
        _ = flight.recorder().record(.{ .op = .shard_execution, .trace_id = stats.statement_id, .shard = shard, .end_ns = end, .wall_ns = wall, .cpu_ns = cpu, .outcome = if (failed) .failed else .ok }, wall >= 5 * std.time.ns_per_s);
    }
};

/// Durations are exclusive laps on one coordinator. A missing lap means
/// its boundary was never reached. The tail includes early returns and
/// cleanup, even after a decision has been made durable.
// One worker observation. Never add these nested costs to the outer
// phase or combine the CPU time of one worker with another's wall time.
pub const Delivery = struct {
    shard: u64,
    queued_ns: u64,
    wall_ns: u64,
    cpu_ns: ?u64,
    local_apply_ns: ?u64,
    statement_admission_ns: ?u64 = null,
    admission_probe_ns: ?u64 = null,
    decision_collect_ns: ?u64 = null,
    admission_refresh_ns: ?u64 = null,
    // Included in statement_admission_ns when a replay needs a fresh proof.
    terminal_confirmation_ns: ?u64 = null,
    proposal_wait_ns: ?u64 = null,
    proposal_hold_ns: ?u64 = null,
    route_lookup_ns: ?u64 = null,
    decision_route_ns: ?u64 = null,
    decision_validate_ns: ?u64 = null,
    index_wait_ns: ?u64 = null,
    // Nested in index_wait_ns. Preserve the inclusive visibility barrier.
    index_owner_ns: ?u64 = null,
    index_status_ns: ?u64 = null,
    index_report_ns: ?u64 = null,
    sync_ns: ?u64,
    backend_ns: ?u64,
};

// Trace one latest-finishing worker from the slowest owner wave. The
// interval includes failed attempts. No work counter is a success receipt.
pub const HistoryPreflight = struct {
    session_ns: ?u64 = null,
    waves: usize = 0,
    wave_ns: u64 = 0,
    tail: ?Sample = null,

    pub const Local = struct {
        attempts: u64 = 0,
        resident_borrows: u64 = 0,
        catalog_ns: u64 = 0,
        read_index_ns: u64 = 0,
        proof_ns: u64 = 0,
        owner_ns: u64 = 0,
        storage_ns: u64 = 0,
        retry_wait_ns: u64 = 0,
    };
    const Worker = @import("operation_state.zig").shared("antfly_operation_history_io_v2", Local, .{}, true);

    pub const Sample = struct {
        shard: u64,
        start_delay_ns: u64,
        wall_ns: u64,
        local: ?Local = null,

        fn elapsed(self: Sample) u64 {
            return self.start_delay_ns +| self.wall_ns;
        }
    };
    pub const Watch = struct {
        start: u64,
        thread: std.Thread.Id,
        before: Local,

        pub fn begin() Watch {
            return .{ .start = time.monotonicNs(), .thread = currentThreadId(), .before = Worker.get().* };
        }

        pub fn finish(self: Watch, wave_start: u64, group: u64) Sample {
            return self.finishAt(wave_start, group, time.monotonicNs());
        }

        fn finishAt(self: Watch, wave_start: u64, group: u64, end: u64) Sample {
            var sample = Sample{ .shard = group, .start_delay_ns = self.start -| wave_start, .wall_ns = end -| self.start };
            if (self.thread != currentThreadId()) return sample;
            const after = Worker.get().*;
            var delta: Local = .{};
            inline for (@typeInfo(Local).@"struct".field_names) |field|
                @field(delta, field) = @field(after, field) -% @field(self.before, field);
            // Remote and custom callbacks have no local clock. Exclude
            // partial observations instead of attributing remote work to us.
            const attributed = delta.catalog_ns +| delta.read_index_ns +| delta.proof_ns +|
                delta.owner_ns +| delta.storage_ns +| delta.retry_wait_ns;
            if (delta.attempts != 0 and attributed <= sample.wall_ns) sample.local = delta;
            return sample;
        }
    };

    pub fn observe(self: *HistoryPreflight, duration: u64, checks: anytype) void {
        self.waves += 1;
        if (self.waves > 1 and self.wave_ns >= duration) return;
        self.wave_ns = duration;
        self.tail = null;
        for (checks) |check| {
            const sample = check.sample orelse continue;
            if (self.tail == null or sample.elapsed() > self.tail.?.elapsed()) self.tail = sample;
        }
    }

    // Monotonic, disjoint phase laps. Charge failures through the failing
    // phase, including every ReadIndex and fresh owner validation on retry.
    pub const Timer = struct {
        phase: ?std.meta.FieldEnum(Local) = null,
        start: u64 = 0,

        pub fn residentBorrow() void {
            Worker.get().resident_borrows +%= 1;
        }

        pub fn beginAttempt() Timer {
            Worker.get().attempts +%= 1;
            return .{ .phase = .catalog_ns, .start = time.monotonicNs() };
        }
        pub fn enter(self: *Timer, phase: ?std.meta.FieldEnum(Local)) void {
            const now = time.monotonicNs();
            if (self.phase) |last| switch (last) {
                inline else => |key| @field(Worker.get().*, @tagName(key)) +%= now -| self.start,
            };
            self.phase = phase;
            self.start = now;
        }
        pub fn finish(self: *Timer) void {
            if (self.phase != null) self.enter(null);
        }
    };
};

test "history preflight pairs the latest completion with its own attempts" {
    const Profile = HistoryPreflight;
    const Check = struct { sample: ?Profile.Sample };
    var stats = Profile{};
    const sample_io = Profile.Worker.get();
    const saved = sample_io.*;
    defer sample_io.* = saved;
    sample_io.catalog_ns = std.math.maxInt(u64) - 2;
    const watch = Profile.Watch.begin();
    sample_io.catalog_ns +%= 11;
    sample_io.attempts +%= 2;
    Profile.Timer.residentBorrow();
    sample_io.retry_wait_ns +%= 7;
    var sample = watch.finishAt(watch.start, 4, watch.start + 25);
    try std.testing.expectEqual(11, sample.local.?.catalog_ns);
    sample.start_delay_ns = 40;
    try std.testing.expect(watch.finishAt(watch.start, 4, watch.start + 5).local == null);
    try std.testing.expectEqual(25, sample.wall_ns);
    stats.observe(70, &[_]Check{
        .{ .sample = .{ .shard = 3, .start_delay_ns = 0, .wall_ns = 60 } },
        .{ .sample = sample },
    });
    stats.observe(8, &[_]Check{.{ .sample = .{ .shard = 5, .start_delay_ns = 0, .wall_ns = 7 } }});
    try std.testing.expectEqual(2, stats.waves);
    try std.testing.expectEqual(4, stats.tail.?.shard);
    try std.testing.expectEqual(2, stats.tail.?.local.?.attempts);
    try std.testing.expectEqual(1, stats.tail.?.local.?.resident_borrows);
    try std.testing.expectEqual(7, stats.tail.?.local.?.retry_wait_ns);
    const remote = Profile.Watch.begin();
    try std.testing.expect(remote.finish(remote.start, 9).local == null);
}

pub const Commit = struct {
    history_preflight: ?HistoryPreflight = null,
    delivery_tail: ?Delivery = null,
    delivery_window_ns: u64 = 0,
    delivery_rediscovery_ns: u64 = 0,
    // Only the separate post-delivery barrier contributes here. Its
    // critical worker can also appear in delivery_tail.
    delivery_projection_ns: ?u64 = null,
    delivery_tail_is_projection: bool = false,

    participants: usize = 0,
    // The completion coordinator can finish the operation itself. Its
    // work then lives in tail_ns and never reaches the normal route.
    delegated_completion_ns: ?u64 = null,
    // Disjoint parts of route_ns. Missing denotes a path that did not
    // complete that stage. Do not add these to the outer phase total.
    placement_ns: ?u64 = null,
    participant_ids_ns: ?u64 = null,
    completion_preflight_ns: ?u64 = null,
    protocol_preflight_ns: ?u64 = null,
    route_ns: ?u64 = null,
    begin_coordinator_ns: ?u64 = null,
    begin_followers_ns: ?u64 = null,
    prepare_ns: ?u64 = null,
    revalidate_ns: ?u64 = null,
    decision_ns: ?u64 = null,
    delivery_ns: ?u64 = null,
    // Subset of delivery_ns. Includes sealing and any inline retirement.
    delivery_ack_ns: ?u64 = null,
    tail_ns: u64 = 0,
};

/// Disjoint elapsed intervals on a single pinned scan. The remainder
/// includes cursor advancement, key decoding, and page copies. Keep this
/// internal since page counts can include rows outside the output policy.
pub const ScanPhases = struct {
    pages: u64 = 0,
    directory_opens: u64 = 0,
    directory_seeks: u64 = 0,
    projection_reused_rows: u64 = 0,
    projection_saturated_pages: u64 = 0,
    directory_ns: u64 = 0,
    visibility_and_load_ns: u64 = 0,
    filter_and_fold_ns: u64 = 0,
    cursor_and_other_ns: u64 = 0,

    cpu: ?Cpu = null,

    const Clock = struct {
        wall: u64,
        cpu: ?u64,
    };

    const Cpu = struct {
        directory_ns: u64 = 0,
        visibility_and_load_ns: u64 = 0,
        filter_and_fold_ns: u64 = 0,
        cursor_and_other_ns: u64 = 0,

        fn observe(self: *@This(), a: Clock, b: Clock, c: Clock, d: Clock) bool {
            const start = a.cpu orelse return false;
            const mapped = b.cpu orelse return false;
            const loaded = c.cpu orelse return false;
            const finished = d.cpu orelse return false;
            if (start > mapped or mapped > loaded or loaded > finished) return false;
            self.directory_ns +|= mapped - start;
            self.visibility_and_load_ns +|= loaded - mapped;
            self.filter_and_fold_ns +|= finished - loaded;
            return true;
        }
    };

    /// Page-level thread clocks are diagnostic work. Limit them to runs
    /// explicitly configured to capture every operation.
    pub fn init() @This() {
        return .{ .cpu = if (threshold() == 0) .{} else null };
    }

    pub fn mark(self: *const @This()) Clock {
        return .{ .wall = time.monotonicNs(), .cpu = if (self.cpu != null) time.threadCpuNs() else null };
    }

    pub fn page(self: *@This(), a: Clock, b: Clock, c: Clock, d: Clock) void {
        self.directory_ns +|= b.wall -| a.wall;
        self.visibility_and_load_ns +|= c.wall -| b.wall;
        self.filter_and_fold_ns +|= d.wall -| c.wall;
        if (self.cpu) |*cpu| if (!cpu.observe(a, b, c, d)) {
            self.cpu = null;
        };
    }

    fn report(self: @This(), elapsed: u64, thread_ns: ?u64) @This() {
        var sample = self;
        sample.cursor_and_other_ns = elapsed -| self.directory_ns -| self.visibility_and_load_ns -| self.filter_and_fold_ns;
        if (sample.cpu) |*cpu| {
            const accounted = cpu.directory_ns +| cpu.visibility_and_load_ns +| cpu.filter_and_fold_ns;
            if (thread_ns == null or thread_ns.? < accounted) {
                sample.cpu = null;
            } else cpu.cursor_and_other_ns = thread_ns.? - accounted;
        }
        return sample;
    }
};

test "scan profiling separates elapsed and same thread CPU" {
    var measurements = ScanPhases{ .cpu = .{} };
    measurements.page(.{ .wall = 2, .cpu = 50 }, .{ .wall = 300, .cpu = 70 }, .{ .wall = 350, .cpu = 80 }, .{ .wall = 600, .cpu = 100 });
    measurements.page(.{ .wall = 700, .cpu = 110 }, .{ .wall = 900, .cpu = 120 }, .{ .wall = 940, .cpu = 122 }, .{ .wall = 960, .cpu = 126 });
    const sample = measurements.report(1000, 100);
    try std.testing.expectEqual(498, sample.directory_ns);
    try std.testing.expectEqual(90, sample.visibility_and_load_ns);
    try std.testing.expectEqual(270, sample.filter_and_fold_ns);
    try std.testing.expectEqual(142, sample.cursor_and_other_ns);
    try std.testing.expectEqualDeep(ScanPhases.Cpu{ .directory_ns = 30, .visibility_and_load_ns = 12, .filter_and_fold_ns = 24, .cursor_and_other_ns = 34 }, sample.cpu.?);
    try std.testing.expectEqual(0, measurements.report(858, null).cursor_and_other_ns);
    try std.testing.expect(measurements.report(1000, null).cpu == null);
    try std.testing.expect(measurements.report(1000, 65).cpu == null);
    measurements.page(.{ .wall = 970, .cpu = 128 }, .{ .wall = 980, .cpu = null }, .{ .wall = 990, .cpu = 131 }, .{ .wall = 999, .cpu = 134 });
    try std.testing.expect(measurements.report(1000, 100).cpu == null);
}

/// Non-overlapping time spent rebuilding one generation during one turn.
/// Count setup and teardown even for a yielded page. No row or index name
/// is retained. The same span supplies the recorder, counters and slow log.
pub const Repair = struct {
    const Totals = struct {
        prepare_ns: u64 = 0,
        open_ns: u64 = 0,
        snapshot_ns: u64 = 0,
        scan_ns: u64 = 0,
        capacity_ns: u64 = 0,
        apply_ns: u64 = 0,
        checkpoint_ns: u64 = 0,
        catch_up_ns: u64 = 0,
        drain_ns: u64 = 0,
        publish_ns: u64 = 0,
        cleanup_ns: u64 = 0,
    };
    const Phase = std.meta.FieldEnum(Totals);

    span: Span,
    totals: Totals = .{},
    phase: Phase = .prepare_ns,
    since: u64,

    pub fn begin(shard: u64) Repair {
        var span = Span.begin(.index_repair);
        span.shard = shard;
        return .{ .span = span, .since = span.start_ns };
    }

    fn advance(self: *Repair, next: Phase, now: u64) void {
        const ns = now -| self.since;
        switch (self.phase) {
            inline else => |field| @field(self.totals, @tagName(field)) +|= ns,
        }
        self.phase = next;
        self.since = @max(now, self.since);
    }

    pub fn enter(self: *Repair, next: Phase) void {
        self.advance(next, time.monotonicNs());
    }

    pub fn finish(self: *Repair) void {
        self.enter(.cleanup_ns);
        self.span.repair = &self.totals;
        self.span.finish(null);
    }
};

test "execution separates queue and coordinator policy from worker and fold time" {
    const dispatch = Preparation{ .before_dispatch_ns = 30, .public_binding_ns = 21, .catalog_resolve_ns = 15, .catalog = .{ .attempts = 2, .rpc_ns = 10 }, .authorization_ns = 6 };
    var stages = dispatch.withIngress(11);
    stages.routing_session_ns = 13;
    stages.routed_span_ns = 17;
    stages.preflight_ns = 19;
    stages.identity_ns = 7;
    try std.testing.expectEqual(90, stages.elapsed());
    try std.testing.expectEqualDeep(dispatch.catalog, stages.catalog);
    try std.testing.expectEqualDeep(Preparation{ .ingress_policy_ns = 0 }, stages.withIngress(0));
    const stats = Execution{ .preparation = stages, .admission = .{ .elapsed_ns = 41 }, .before_execution_ns = 131, .execution_ns = 29, .merge_ns = 5 };
    var finished = stats;
    finished.observeMerge(13, 7);
    finished.observeMerge(4, 9);
    finished.observeMerge(3, 0);
    try std.testing.expectEqual(14, finished.merge_ns);
    finished.handoff = .{ .readers_ns = 2, .policy_ns = 3, .release_ns = 4 };
    try std.testing.expect(stats.handoff == null);
    var buf: [4096]u8 = undefined;
    const line = encodeOperation(&buf, .{
        .event = "slow_operation",
        .operation = "ranked_execution",
        .statement_id = @as(u128, std.math.maxInt(u128)),
        .shard = 17,
        .clock_offset_ns = 45,
        .start_ns = 2,
        .wall_ns = 38,
        .inclusive_wall_ns = 169,
        .thread_cpu_ns = 21,
        .cause = null,
        .execution = finished,
    });
    try std.testing.expect(std.mem.indexOf(u8, line, "\"before_dispatch_ns\":30") != null);
    try std.testing.expect(std.mem.indexOf(u8, line, "\"catalog_resolve_ns\":15") != null);
    try std.testing.expect(std.mem.indexOf(u8, line, "\"ingress_policy_ns\":11") != null);
    try std.testing.expect(std.mem.indexOf(u8, line, "\"release_ns\":4") != null);
    try std.testing.expect(std.mem.indexOf(u8, line, "detail_truncated") == null);
}

test "execution separates queue and disjoint page costs across repair yields" {
    var pass: Repair = .{ .span = undefined, .since = 5 };
    pass.advance(.scan_ns, 12);
    pass.advance(.apply_ns, 22);
    pass.advance(.scan_ns, 29);
    pass.advance(.apply_ns, 32);
    pass.advance(.cleanup_ns, 34);
    pass.advance(.cleanup_ns, 37);
    try std.testing.expectEqualDeep(Repair.Totals{ .prepare_ns = 7, .scan_ns = 13, .apply_ns = 9, .cleanup_ns = 3 }, pass.totals);
}

pub const Span = struct {
    repair: ?*const Repair.Totals = null,
    commit: ?*const Commit = null,
    scan: ?*const ScanPhases = null,
    op: metrics.Operation,
    start_ns: u64,
    thread: std.Thread.Id,
    cpu: ?u64,
    backend_start: u64,
    io_start: IoCounters,

    recovery: ?*const Recovery = null,
    failure: ?anyerror = null,
    rows: ?u64 = null,
    apply_index: ?u64 = null,
    queued_ns: ?u64 = null,
    statement_id: u128 = 0,
    shard: u64 = 0,

    fn ioElapsed(self: *const Span, current: ?*const IoCounters, comptime field: std.meta.FieldEnum(IoCounters)) ?u64 {
        const io = current orelse return null;
        return @field(io.*, @tagName(field)) -% @field(self.io_start, @tagName(field));
    }

    pub fn begin(op: metrics.Operation) Span {
        return .{ .op = op, .start_ns = time.monotonicNs(), .thread = currentThreadId(), .cpu = time.threadCpuNs(), .io_start = WorkerIo.get().*, .backend_start = lockWaitTotal() };
    }

    pub fn delivery(self: Span, group: u64, submitted: u64, end: u64) Delivery {
        const same = self.thread == currentThreadId();
        const cpu = cpuElapsed(same, self.cpu);
        const io = if (same) WorkerIo.get() else null;
        var sample: Delivery = .{
            .shard = group,
            .queued_ns = self.start_ns -| submitted,
            .wall_ns = end -| self.start_ns,
            .cpu_ns = cpu,
            .local_apply_ns = self.ioElapsed(io, .consensus_apply_wait_ns),
            .sync_ns = self.ioElapsed(io, .append_fsync_ns),
            .backend_ns = if (same) lockWaitTotal() -% self.backend_start else null,
        };
        // Delivery defines the reported phases. Only apply and sync have different counter names.
        inline for (@typeInfo(Delivery).@"struct".field_names) |field| {
            if (comptime @hasField(IoCounters, field))
                @field(sample, field) = self.ioElapsed(io, @field(std.meta.FieldEnum(IoCounters), field));
        }
        return sample;
    }

    pub fn finish(self: Span, execution: ?Execution) void {
        self.emit(execution, null, true);
    }

    pub fn finishAdmission(self: Span, admission: ?Admission) void {
        if (admission) |stats| metrics.recordRetries(stats);
        self.emit(null, admission, true);
    }

    /// Checkpointed consensus holds the peer lock during durable application.
    /// Only update counters and the try-only recorder in this critical section.
    pub fn finishLockedApply(self: Span) void {
        std.debug.assert(self.op == .consensus_apply and self.apply_index != null);
        self.emit(null, null, false);
    }

    fn emit(self: Span, execution: ?Execution, admission: ?Admission, comptime allow_log: bool) void {
        const end = time.monotonicNs();
        const elapsed = end -| self.start_ns;
        const same = self.thread == currentThreadId();
        const cpu = cpuElapsed(same, self.cpu);
        metrics.record(self.op, elapsed, cpu, self.failure != null);
        if (self.rows) |n| metrics.scanned(n);
        if (execution) |stats| {
            if (stats.aggregation_route) |route| metrics.recordRoute(route);
        }
        if (self.queued_ns) |queued| metrics.record(switch (self.op) {
            .consensus_apply, .consensus_projection => .consensus_queue,
            .statement_close => .statement_close_queue,
            else => .scheduler_wait,
        }, queued, null, false);
        const inclusive = if (execution) |stats| elapsed +| stats.before_execution_ns else elapsed +| (self.queued_ns orelse 0);
        const statement = if (execution) |stats| stats.statement_id else self.statement_id;

        _ = flight.recorder().record(.{
            .op = switch (self.op) {
                .statement_admission => .statement_admission,
                .temporal_scan => .temporal_scan,
                .scheduler_wait => .scheduler_wait,
                .consensus_apply => .consensus_apply,
                .consensus_projection => .consensus_projection,
                .consensus_queue, .statement_close_queue => .scheduler_wait,
                .statement_close => .statement_close,
                .retained_rpc => .retained_rpc,
                .retained_rpc_client => .retained_rpc_client,
                .shard_execution => .shard_execution,
                .query => .query,
                .ranked_execution => .ranked_execution,
                .write => .write,
                .transaction_commit => .transaction_commit,
                .recovery => .transaction_resolution,
                .replay => .index_replay,
                .index_repair => .index_repair,
                .flush => .flush,
                .compaction => .compaction,
            },
            .end_ns = end,
            .wall_ns = elapsed,
            .trace_id = statement,
            .shard = self.shard,
            .rows_or_index = self.apply_index orelse self.rows orelse 0,
            .cpu_ns = cpu,
            .outcome = if (self.failure != null) .failed else .ok,
        }, inclusive >= 5 * std.time.ns_per_s);
        if (!allow_log) return;
        const slow = inclusive >= threshold();
        if (!slow and self.failure == null) return;
        const io = if (same) WorkerIo.get() else null;
        var buf: [4096]u8 = undefined;
        const line = encodeOperation(&buf, .{
            .event = if (slow) @as([]const u8, "slow_operation") else "operation_error",
            .operation = @tagName(self.op),
            .statement_id = statement,
            .shard = self.shard,
            // Calibrate only when logging. Duration stays monotonic even
            // if the system clock changed during the operation.
            .clock_offset_ns = flight.clockOffset(),
            .start_ns = self.start_ns,
            .wall_ns = elapsed,
            .inclusive_wall_ns = inclusive,
            .rows_scanned = self.rows,
            .apply_index = self.apply_index,
            .queued_ns = self.queued_ns,
            .thread_cpu_ns = cpu,
            // The public write can yield before the transaction ID and
            // inner commit span exist. Count each offer on its own worker.
            .capture_yield_ns = if (self.op == .write) self.ioElapsed(io, .capture_yield_ns) else null,
            .wal_lock_ns = self.ioElapsed(io, .wal_lock_ns),
            .wal_append_ns = self.ioElapsed(io, .wal_append_ns),
            .append_open_ns = self.ioElapsed(io, .append_open_ns),
            .append_position_ns = self.ioElapsed(io, .append_position_ns),
            .append_write_ns = self.ioElapsed(io, .append_write_ns),
            .append_end_ns = self.ioElapsed(io, .append_end_ns),
            .append_fsync_ns = self.ioElapsed(io, .append_fsync_ns),
            .append_close_ns = self.ioElapsed(io, .append_close_ns),
            .reader_route_ns = self.ioElapsed(io, .reader_route_ns),
            .reader_prefix_ns = self.ioElapsed(io, .reader_prefix_ns),
            .reader_validation_ns = self.ioElapsed(io, .reader_validation_ns),
            .reader_release_ns = self.ioElapsed(io, .reader_release_ns),
            .backend_lock_wait_ns = if (same) lockWaitTotal() -% self.backend_start else null,
            .cause = if (self.failure) |err| @errorName(err) else null,
            .execution = execution,
            .admission = admission,
            .recovery = self.recovery,
            .repair = self.repair,
            .commit = self.commit,
            .scan = if (self.scan) |scan| scan.report(elapsed, cpu) else null,
        });
        flight.logEvent("{s}", .{line});
    }
};

// A future, larger profile must not suppress the only record of a stall.
// Restart at byte zero so the log always contains one complete JSON object.
fn encodeOperation(buf: *[4096]u8, record: anytype) []const u8 {
    var out = std.Io.Writer.fixed(buf);
    std.json.Stringify.value(record, .{}, &out) catch {
        // Retain phase detail on a wide distributed span without enlarging
        // the worker stack or exceeding the atomic log record limit.
        out = std.Io.Writer.fixed(buf);
        if (std.json.Stringify.value(record, .{ .emit_null_optional_fields = false }, &out)) |_| return out.buffered() else |_| {}
        out = std.Io.Writer.fixed(buf);
        std.json.Stringify.value(.{
            .event = record.event,
            .operation = record.operation,
            .statement_id = record.statement_id,
            .shard = record.shard,
            .clock_offset_ns = record.clock_offset_ns,
            .start_ns = record.start_ns,
            .wall_ns = record.wall_ns,
            .inclusive_wall_ns = record.inclusive_wall_ns,
            .thread_cpu_ns = record.thread_cpu_ns,
            .cause = record.cause,
            .detail_truncated = true,
        }, .{}, &out) catch return "{\"event\":\"operation_error\",\"cause\":\"diagnostic_overflow\"}";
    };
    return out.buffered();
}

test "execution separates queue and retains correlatable slow events on profile overflow" {
    var buf: [4096]u8 = undefined;
    const extra: [4200]u8 = @splat('x');
    const line = encodeOperation(&buf, .{
        .event = "slow_operation",
        .operation = "query",
        .statement_id = @as(u128, std.math.maxInt(u128)),
        .shard = 17,
        .clock_offset_ns = 45,
        .start_ns = 2,
        .wall_ns = 99,
        .inclusive_wall_ns = 100,
        .thread_cpu_ns = null,
        .cause = "Timeout",
        .execution = @as([]const u8, &extra),
    });
    const parsed = try std.json.parseFromSlice(struct {
        statement_id: u128,
        detail_truncated: bool,
        cause: []const u8,
    }, std.testing.allocator, line, .{ .ignore_unknown_fields = true });
    defer parsed.deinit();
    try std.testing.expect(parsed.value.detail_truncated);
    try std.testing.expectEqual(std.math.maxInt(u128), parsed.value.statement_id);
    try std.testing.expectEqualStrings("Timeout", parsed.value.cause);
}

test "execution separates queue and CPU and preserves missing clocks" {
    var stats = Execution{};
    stats.observe(7, 100, 20, null, false, 10);
    stats.observe(3, 10, 50, 45, true, 2);
    try std.testing.expectEqual(12, stats.worker_backend_lock_wait_ns);
    try std.testing.expectEqual(10, stats.slowest_backend_lock_wait_ns);
    try std.testing.expectEqual(7, stats.slowest_shard.?);
    try std.testing.expect(stats.slowest_cpu_ns == null);
    try std.testing.expectEqual(45, stats.worker_cpu_ns);
    try std.testing.expectEqual(45, stats.inline_cpu_ns);
    try std.testing.expectEqual(1, stats.measured_calls);
}

test {
    _ = @import("flight.zig");
    _ = @import("operation_metrics.zig");
}

test "execution separates queue and recovery phase totals from longest call" {
    var stats: Recovery = .{};
    stats.observe(.resolve, 1, 80);
    stats.observe(.participant, 2, 100);
    stats.observe(.resolve, 3, 80);
    try std.testing.expectEqual(3, stats.calls);
    try std.testing.expectEqual(160, stats.resolve_ns);
    try std.testing.expectEqual(100, stats.slowest_ns);
    try std.testing.expectEqual(2, stats.slowest_group);
    try std.testing.expectEqual(Recovery.Phase.participant, stats.slowest_phase.?);
}

test "execution separates queue and serial waves including missing tail CPU" {
    var stats = Execution{};
    stats.observeWave(100, 2, 80, 40, 25);
    stats.observeWave(150, 7, 60, null, 10);
    try std.testing.expectEqual(250, stats.wave_wall_ns);
    try std.testing.expectEqual(140, stats.wave_tail_worker_ns);
    try std.testing.expectEqual(40, stats.wave_tail_cpu_ns);
    try std.testing.expectEqual(35, stats.wave_tail_lock_wait_ns);
    try std.testing.expectEqual(1, stats.wave_tail_measured);
    try std.testing.expectEqual(7, stats.longest_wave_last_shard.?);
}

const availability_messages = std.StaticStringMap([]const u8).initComptime(.{
    .{ "group leader unavailable", "group_leader_unavailable" },
    .{ "TransitionOperationBusy", "transition_operation_busy" },
    .{ "TransactionTopologyBusy", "transaction_topology_busy" },
    .{ "SplitSourceProjectionNotReady", "split_source_projection_not_ready" },
    .{ "SplitSourceProjectionAdvanced", "split_source_projection_advanced" },
    .{ "DurableRootIncarnationUnavailable", "durable_root_incarnation_unavailable" },
    .{ "retained read source unavailable", "retained_source_unavailable" },
    .{ "retained read owner unavailable", "retained_owner_unavailable" },
    .{ "request body capacity exhausted", "request_capacity_exhausted" },
    .{ "request deadline exceeded", "deadline_exceeded" },
    .{ "metadata leader unavailable", "metadata_leader_unavailable" },
    .{ "metadata leader unavailable; retry later", "metadata_leader_unavailable" },
    .{ "assignment unavailable", "statement_assignment_unavailable" },
    .{ "installation unavailable", "statement_installation_unavailable" },
    .{ "decision delivery unavailable", "decision_delivery_unavailable" },
    .{ "statement participant busy", "statement_participant_busy" },
    .{ "statement participant unavailable", "statement_participant_unavailable" },
    .{ "storage read temporarily unavailable", "storage_read_unavailable" },
    .{ "storage maintenance unavailable", "storage_maintenance_unavailable" },
    .{ "catalog validation unavailable", "catalog_validation_unavailable" },
    .{ "transaction coordinator is temporarily unavailable", "transaction_coordinator_unavailable" },
    .{ "transaction unavailable", "transaction_unavailable" },
    .{ "transaction owner unavailable before dispatch", "transaction_owner_unavailable" },
    .{ "transaction ownership changed; retry this transaction id", "transaction_owner_changed" },
    .{ "transaction ownership or execution changed; reconcile this transaction id", "transaction_execution_changed" },
    .{ "transaction preflight changed; retry this transaction id", "transaction_preflight_changed" },
    .{ "transaction preparation temporarily unavailable", "transaction_prepare_unavailable" },
    .{ "transaction authority unavailable; reconcile this transaction id", "transaction_authority_unavailable" },
    .{ "transaction capability unavailable", "transaction_capability_unavailable" },
    .{ "transaction capability unavailable; retry this transaction id", "transaction_capability_unavailable" },
    .{ "transaction status unavailable; retry this transaction id", "transaction_status_unavailable" },
    .{ "transaction changed; reconcile this transaction id", "transaction_changed" },
    .{ "transaction admission requires reconciliation; retry this transaction id", "transaction_reconciliation_required" },
    .{ "transaction rejection persistence unavailable; reconcile this transaction id", "transaction_rejection_unavailable" },
    .{ "transaction rejection persistence unavailable; reconcile this transaction id before retrying", "transaction_rejection_unavailable" },
    .{ "transaction outcome is unknown; reconcile this transaction id before retrying", "transaction_outcome_unknown" },
    .{ "transaction outcome unknown", "transaction_outcome_unknown" },
    .{ "transaction preparation deadline exceeded before commit", "transaction_prepare_timeout" },
    .{ "transaction request deadline exceeded", "transaction_request_timeout" },
    .{ "request deadline exceeded before commit", "precommit_deadline_exceeded" },
    .{ "query embedding temporarily unavailable", "query_embedding_unavailable" },
    .{ "query embedding timed out", "query_embedding_timeout" },
});

// Match the fixed wire format produced by the public error constructors.
// Never serialize a path, a message, a header or an untrusted JSON field.
pub fn availabilityCause(comptime UnavailableReason: type, status: u16, body: []const u8) []const u8 {
    inline for (@typeInfo(UnavailableReason).@"enum".field_names) |name| {
        if (std.mem.startsWith(u8, body, "{\"code\":\"" ++ name ++ "\",")) return name;
    }
    inline for (.{ "query_timeout", "committed_repair_unavailable", "changefeed_unavailable" }) |name| {
        if (std.mem.startsWith(u8, body, "{\"code\":\"" ++ name ++ "\",") or
            std.mem.eql(u8, body, "{\"error\":\"" ++ name ++ "\"}")) return name;
    }
    // Keep the response classification independent of replay policy. An
    // unqualified write failure and a committed, unsynced write are both
    // distinct from a refusal before admission. Only emit fixed labels.
    if (status == 503) {
        if (std.mem.eql(u8, body, "write unavailable")) return "write_unavailable";
        if (std.mem.eql(u8, body, "write committed locally; standby durability acknowledgment pending")) return "standby_durability_pending";
        if (std.mem.startsWith(u8, body, "{\"error\":\"storage_descriptor_pressure\",")) return "storage_descriptor_pressure";
        inline for (.{ "transaction_precommit_read_unavailable", "constraint_activation_pending" }) |name| {
            if (std.mem.startsWith(u8, body, "{\"code\":\"" ++ name ++ "\",")) return name;
        }
    }
    // Single-table writes return a short code and retry flag. Stateless
    // batches put the abort status before the two matching error fields.
    inline for (.{ "transaction_precommit_aborted", "graph_constraint_capacity", "graph_constraint_not_ready" }) |name| {
        if (std.mem.eql(u8, body, "{\"code\":\"" ++ name ++ "\",\"retryable\":true}")) return name;
        if (std.mem.startsWith(u8, body, "{\"status\":\"aborted\",\"error\":\"" ++ name ++ "\",\"code\":\"" ++ name ++ "\",")) return name;
    }
    if (availability_messages.get(body)) |cause| return cause;
    return if (status == 504) "unclassified_timeout" else "unclassified_unavailable";
}

pub fn observeResponse(comptime UnavailableReason: type, surface: enum { direct, linked, hosted, host_auth }, status: u16, body: []const u8) void {
    if (status != 503 and status != 504) return;
    metrics.httpFailure(status);
    flight.logEvent("{{\"event\":\"availability_failure\",\"surface\":\"{s}\",\"status\":{d},\"cause\":\"{s}\"}}", .{ @tagName(surface), status, availabilityCause(UnavailableReason, status, body) });
}

test "execution separates queue diagnostics from redacted availability causes" {
    try std.testing.expectEqualStrings("graph_constraint_not_ready", availabilityCause(enum { index_rebuilding }, 503, "{\"code\":\"graph_constraint_not_ready\",\"retryable\":true}"));
    try std.testing.expectEqualStrings("graph_constraint_capacity", availabilityCause(enum { index_rebuilding }, 503, "{\"code\":\"graph_constraint_capacity\",\"retryable\":true}"));
    try std.testing.expectEqualStrings("unclassified_unavailable", availabilityCause(enum { index_rebuilding }, 503, "{\"code\":\"graph_constraint_not_ready_private\",\"retryable\":true}"));
    try std.testing.expectEqualStrings("transaction_precommit_aborted", availabilityCause(enum { index_rebuilding }, 503, "{\"status\":\"aborted\",\"error\":\"transaction_precommit_aborted\",\"code\":\"transaction_precommit_aborted\",\"message\":\"private\"}"));
    try std.testing.expectEqualStrings("unclassified_unavailable", availabilityCause(enum { index_rebuilding }, 503, "{\"status\":\"aborted\",\"error\":\"transaction_precommit_aborted\",\"code\":\"private\",\"message\":\"private\"}"));
    try std.testing.expectEqualStrings("catalog_validation_unavailable", availabilityCause(enum { index_rebuilding }, 503, "catalog validation unavailable"));
    try std.testing.expectEqualStrings("index_rebuilding", availabilityCause(enum { index_rebuilding }, 503, "{\"code\":\"index_rebuilding\",\"message\":\"untrusted\"}"));
    try std.testing.expectEqualStrings("query_timeout", availabilityCause(enum { index_rebuilding }, 504, "{\"code\":\"query_timeout\",\"retryable\":true}"));
    try std.testing.expectEqualStrings("unclassified_unavailable", availabilityCause(enum { index_rebuilding }, 503, "{\"code\":\"index_rebuilding_private\",\"query\":\"secret\"}"));
    try std.testing.expectEqualStrings("transition_operation_busy", availabilityCause(enum { index_rebuilding }, 503, "TransitionOperationBusy"));
    try std.testing.expectEqualStrings("unclassified_unavailable", availabilityCause(enum { index_rebuilding }, 503, "TransitionOperationBusy: private"));
    try std.testing.expectEqualStrings("unclassified_timeout", availabilityCause(enum { index_rebuilding }, 504, "secret"));
    try std.testing.expectEqualStrings("statement_participant_busy", availabilityCause(enum { index_rebuilding }, 503, "statement participant busy"));
    try std.testing.expectEqualStrings("storage_read_unavailable", availabilityCause(enum { index_rebuilding }, 503, "storage read temporarily unavailable"));
    try std.testing.expectEqualStrings("transaction_outcome_unknown", availabilityCause(enum { index_rebuilding }, 504, "transaction outcome unknown"));
    try std.testing.expectEqualStrings("unclassified_timeout", availabilityCause(enum { index_rebuilding }, 504, "transaction outcome unknown: private"));
    try std.testing.expectEqualStrings("unclassified_unavailable", availabilityCause(enum { index_rebuilding }, 503, "statement participant busy secret"));
}

pub fn writePrometheus(writer: *std.Io.Writer) !void {
    flight.logReadyIncident();
    try metrics.writePrometheus(writer);
}
