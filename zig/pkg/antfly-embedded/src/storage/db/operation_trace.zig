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
const time = @import("antfly_platform").time;
const metrics = @import("operation_metrics.zig");
pub const flight = @import("flight.zig");

// Counter differences are sampled on the same worker only. No request
// pointers survive a yield or migrate between executors.
const BackendWait = @import("operation_state.zig").shared("antfly_operation_wait_v1", u64, 0, true);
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
    metrics.record(op, elapsed_ns, false);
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

pub const Admission = struct {
    elapsed_ns: u64 = 0,
    attempts: usize = 0,
    route_ns: u64 = 0,
    admit_ns: u64 = 0,
    fence_ns: u64 = 0,
    pin_ns: u64 = 0,
    validate_ns: u64 = 0,
    visibility_ns: u64 = 0,
    replay_ns: u64 = 0,
    capture_backoff_ns: u64 = 0,
    alignment_backoff_ns: u64 = 0,
    retry_sleep_ns: u64 = 0,
    slowest_wave_shard: ?u64 = null,
    slowest_wave_ns: u64 = 0,
};

pub const Execution = struct {
    statement_id: u64 = 0,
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

fn threshold() u64 {
    if (comptime @import("builtin").link_libc) {
        if (std.c.getenv("ANTFLY_SLOW_OPERATION_MS")) |raw| {
            const ms = std.fmt.parseInt(u64, std.mem.span(raw), 10) catch return std.time.ns_per_s;
            return ms *| std.time.ns_per_ms;
        }
    }
    return std.time.ns_per_s;
}

// Durations are measured at dispatch and on the worker. Keep phase
// samples separate from the top-level duration to avoid double counting.
pub fn worker(statement: u64, shard: u64, start: u64, queued: u64, wall: u64, cpu: ?u64, failed: bool) void {
    metrics.record(.scheduler_wait, queued, false);
    metrics.record(.shard_execution, wall, failed);
    _ = flight.recorder().record(.{ .op = .scheduler_wait, .trace_id = statement, .shard = shard, .end_ns = start, .wall_ns = queued }, queued >= 5 * std.time.ns_per_s);
    _ = flight.recorder().record(.{ .op = .shard_execution, .trace_id = statement, .shard = shard, .end_ns = start +| wall, .wall_ns = wall, .cpu_ns = cpu, .outcome = if (failed) .failed else .ok }, wall >= 5 * std.time.ns_per_s);
}

pub const Span = struct {
    op: metrics.Operation,
    start_ns: u64,
    thread: std.Thread.Id,
    cpu: ?u64,
    failure: ?anyerror = null,
    rows: ?u64 = null,
    statement_id: u64 = 0,
    shard: u64 = 0,

    pub fn begin(op: metrics.Operation) Span {
        return .{ .op = op, .start_ns = time.monotonicNs(), .thread = std.Thread.getCurrentId(), .cpu = time.threadCpuNs() };
    }

    pub fn finish(self: Span, execution: ?Execution) void {
        const end = time.monotonicNs();
        const elapsed = end -| self.start_ns;
        metrics.record(self.op, elapsed, self.failure != null);
        if (self.rows) |n| metrics.scanned(n);
        const inclusive = if (execution) |stats| elapsed +| stats.before_execution_ns else elapsed;
        const statement = if (execution) |stats| stats.statement_id else self.statement_id;
        const slow = inclusive >= threshold();
        const cpu: ?u64 = if (self.thread == std.Thread.getCurrentId() and self.cpu != null)
            if (time.threadCpuNs()) |last| last -| self.cpu.? else null
        else
            null;
        _ = flight.recorder().record(.{
            .op = switch (self.op) {
                .statement_admission => .statement_admission,
                .temporal_scan => .temporal_scan,
                .scheduler_wait => .scheduler_wait,
                .shard_execution, .retained_rpc => .shard_execution,
                .query => .query,
                .ranked_execution => .shard_execution,
                .write => .write,
                .recovery => .transaction_resolution,
                .replay => .index_replay,
                .flush => .flush,
                .compaction => .compaction,
            },
            .end_ns = end,
            .wall_ns = elapsed,
            .trace_id = statement,
            .shard = self.shard,
            .rows = self.rows orelse 0,
            .cpu_ns = cpu,
            .outcome = if (self.failure != null) .failed else .ok,
        }, inclusive >= 5 * std.time.ns_per_s);
        if (!slow and self.failure == null) return;
        var buf: [2048]u8 = undefined;
        var out = std.Io.Writer.fixed(&buf);
        std.json.Stringify.value(.{
            .event = if (slow) @as([]const u8, "slow_operation") else "operation_error",
            .operation = @tagName(self.op),
            .statement_id = statement,
            .shard = self.shard,
            .start_ns = self.start_ns,
            .wall_ns = elapsed,
            .inclusive_wall_ns = inclusive,
            .rows_scanned = self.rows,
            .thread_cpu_ns = cpu,
            .cause = if (self.failure) |err| @errorName(err) else null,
            .execution = execution,
        }, .{}, &out) catch return;
        std.log.scoped(.execution).warn("{s}", .{out.buffered()});
    }
};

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
