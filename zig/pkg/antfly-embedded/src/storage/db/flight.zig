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

//! Bounded process-local operation history. Record one event per span,
//! never one per row. Only pass internally generated numeric identifiers.
//! No query data, pointers to a request, strings or heap ownership escape.
//!
//! Call recorder().record(event, severe) on completion. The caller decides
//! severity from its threshold/error policy. Records are in acceptance
//! order, since different workers may report end times out of order.
//! Use a caller-owned Snapshot, check snapshot() before reading items(),
//! and releaseIncident(snapshot.trigger_id) after preserving the incident.
//! A consumer may release early if there are no more operations.

const std = @import("std");

pub const capacity = 128;
pub const post_trigger = 32;

pub const Operation = enum {
    query,
    write,
    statement_admission,
    lock_wait,
    lock_hold,
    scheduler_wait,
    storage_admission,
    storage_publish,
    wal_sync,
    flush,
    compaction,
    consensus_apply,
    transaction_resolution,
    index_replay,
    generation_retirement,
    temporal_scan,
    temporal_materialized,
    ranked_execution,
    retained_rpc,
    retained_rpc_client,
    shard_execution,
    merge,
    consensus_projection,
    transaction_commit,
    statement_close,
    index_repair,
};

pub const Outcome = enum { ok, cancelled, timeout, unavailable, failed };

pub const Event = struct {
    op: Operation,
    end_ns: u64,
    wall_ns: u64,
    /// Thread CPU duration, if measured on the same thread at both ends.
    cpu_ns: ?u64 = null,
    // The recorder guard protects this non-atomic ID. Keep the array
    // stride at 72 bytes on 64-bit hosts to retain the full incident window.
    trace_id: u128 align(8) = 0,
    shard: u64 = 0,
    // The operation discriminates this slot. Sharing it keeps 128 entries
    // in both the rolling and incident windows within the 20 KiB budget.
    rows_or_index: u64 = 0,
    outcome: Outcome = .ok,

    pub fn jsonStringify(self: Event, writer: anytype) !void {
        const applied = self.op == .consensus_apply or self.op == .consensus_projection;
        try writer.write(.{
            .op = self.op,
            .end_ns = self.end_ns,
            .wall_ns = self.wall_ns,
            .cpu_ns = self.cpu_ns,
            .trace_id = self.trace_id,
            .shard = self.shard,
            .rows = if (applied) null else self.rows_or_index,
            .apply_index = if (applied) self.rows_or_index else null,
            .outcome = self.outcome,
        });
    }
};

pub const View = enum { recent, incident };

pub const Snapshot = struct {
    entries: [capacity]Event = undefined,
    count: usize = 0,
    /// Zero for .recent. For .incident, pass this to releaseIncident.
    trigger_id: u64 = 0,
    trigger_index: ?usize = null,
    remaining: usize = 0,
    /// Cumulative dropped writes modulo 2^32. Ring eviction is separate.
    dropped: u32 = 0,

    pub fn items(self: *const Snapshot) []const Event {
        return self.entries[0..self.count];
    }
};

const Ring = struct {
    entries: [capacity]Event = undefined,
    next: usize = 0,
    count: usize = 0,

    fn append(self: *Ring, event: Event) void {
        self.entries[self.next] = event;
        self.next = (self.next + 1) % capacity;
        self.count = @min(capacity, self.count + 1);
    }

    fn copyLatest(self: *const Ring, dest: []Event) void {
        std.debug.assert(dest.len <= self.count);
        const first = (self.next + capacity - dest.len) % capacity;
        const n = @min(dest.len, capacity - first);
        @memcpy(dest[0..n], self.entries[first..][0..n]);
        @memcpy(dest[n..], self.entries[0 .. dest.len - n]);
    }
};

pub const Recorder = struct {
    // A try-only guard avoids torn payloads, even if a writer is preempted.
    // No operation waits for a reader, allocator, logging or export.
    busy: std.atomic.Value(bool) = .init(false),
    dropped: std.atomic.Value(u32) = .init(0),
    current: Ring = .{},
    incident: Snapshot = .{},
    generation: u64 = 0,

    // A timed-out request can fill the first tail before its worker
    // completes. Preserve one more severe event and its neighbors until
    // the consumer drains the first incident. Keep both windows bounded.
    follow: [2 * follow_head]Event = undefined,
    follow_count: usize = 0,

    const follow_head = 8; // Includes the trigger.
    fn nextId(self: *Recorder) u64 {
        self.generation +%= 1;
        if (self.generation == 0) self.generation = 1;
        return self.generation;
    }

    fn enter(self: *Recorder) bool {
        return self.busy.cmpxchgStrong(false, true, .acquire, .monotonic) == null;
    }

    fn leave(self: *Recorder) void {
        self.busy.store(false, .release);
    }

    pub fn record(self: *Recorder, event: Event, severe: bool) bool {
        if (!self.enter()) {
            _ = self.dropped.fetchAdd(1, .monotonic);
            return false;
        }
        defer self.leave();
        self.current.append(event);
        const saved = &self.incident;
        if (saved.trigger_id == 0 and severe) {
            // First severe event wins. Reserve tail space even if the
            // rolling ring already wrapped. Later triggers cannot evict it.
            saved.trigger_id = self.nextId();
            saved.count = @min(self.current.count, capacity - post_trigger);
            self.current.copyLatest(saved.entries[0..saved.count]);
            saved.trigger_index = saved.count - 1;
            saved.remaining = post_trigger;
        } else if (saved.remaining > 0) {
            saved.entries[saved.count] = event;
            saved.count += 1;
            saved.remaining -= 1;
        } else if (self.follow_count != 0) {
            if (self.follow_count < self.follow.len) {
                self.follow[self.follow_count] = event;
                self.follow_count += 1;
            }
        } else if (severe) {
            // The first tail has already supplied at least post_trigger
            // events, so the rolling ring contains a complete short head.
            self.current.copyLatest(self.follow[0..follow_head]);
            self.follow_count = follow_head;
        }
        return true;
    }

    /// False means busy or no incident. Serialize only items(), after
    /// return. Unused array elements are never part of an exported view.
    pub fn snapshot(self: *Recorder, view: View, out: *Snapshot) bool {
        if (!self.enter()) return false;
        defer self.leave();
        switch (view) {
            .recent => {
                out.trigger_id = 0;
                out.trigger_index = null;
                out.remaining = 0;
                out.count = self.current.count;
                self.current.copyLatest(out.entries[0..out.count]);
            },
            .incident => {
                const saved = &self.incident;
                if (saved.trigger_id == 0) return false;
                out.trigger_id = saved.trigger_id;
                out.trigger_index = saved.trigger_index;
                out.remaining = saved.remaining;
                out.count = saved.count;
                @memcpy(out.entries[0..out.count], saved.items());
            },
        }
        out.dropped = self.dropped.load(.monotonic);
        return true;
    }

    // Copy and rearm atomically. A late consumer cannot clear a newer
    // incident. On a quiet server allow a partial tail after 30 seconds.
    fn takeReady(self: *Recorder, now: u64, out: *Snapshot) bool {
        if (!self.enter()) return false;
        defer self.leave();
        const saved = &self.incident;
        const trigger = saved.trigger_index orelse return false;
        if (saved.remaining != 0 and now -| saved.entries[trigger].end_ns < 30 * std.time.ns_per_s) return false;
        out.* = saved.*;
        out.dropped = self.dropped.load(.monotonic);
        self.advanceIncident();
        return true;
    }

    // Caller holds the guard. Never overwrite an incident already handed
    // to a consumer or reuse its id for a queued completion.
    fn advanceIncident(self: *Recorder) void {
        const saved = &self.incident;
        if (self.follow_count == 0) {
            saved.trigger_id = 0;
            saved.trigger_index = null;
            saved.remaining = 0;
            saved.count = 0;
            return;
        }
        saved.trigger_id = self.nextId();
        saved.trigger_index = follow_head - 1;
        saved.count = self.follow_count;
        saved.remaining = self.follow.len - self.follow_count;
        @memcpy(saved.entries[0..saved.count], self.follow[0..saved.count]);
        self.follow_count = 0;
    }

    pub fn releaseIncident(self: *Recorder, trigger_id: u64) bool {
        if (trigger_id == 0 or !self.enter()) return false;
        defer self.leave();
        if (trigger_id != self.incident.trigger_id) return false;
        self.advanceIncident();
        return true;
    }
};

const FlightState = @import("operation_state.zig").shared("antfly_operation_flight_v7", Recorder, .{}, false);

pub fn provideState() void {
    FlightState.provide();
}

pub fn recorder() *Recorder {
    return FlightState.get();
}

test "flight recorder preserves preceding and following operations across wraps" {
    var r = Recorder{};
    var out = Snapshot{};
    try std.testing.expect(@sizeOf(Recorder) <= 20 * 1024);
    try std.testing.expect(!r.snapshot(.incident, &out));
    try std.testing.expect(r.snapshot(.recent, &out));
    try std.testing.expectEqual(0, out.items().len);

    const trigger = capacity + 10;
    for (0..capacity * 3) |i| {
        try std.testing.expect(r.record(.{ .op = .wal_sync, .end_ns = i, .wall_ns = 2 }, i >= trigger));
    }
    try std.testing.expect(r.snapshot(.incident, &out));
    try std.testing.expectEqual(capacity, out.count);
    try std.testing.expectEqual(0, out.remaining);
    try std.testing.expectEqual(trigger, out.items()[out.trigger_index.?].end_ns);
    for (out.items(), 0..) |event, i| {
        try std.testing.expectEqual(trigger + 1 + post_trigger - capacity + i, event.end_ns);
    }
    const first_id = out.trigger_id;
    try std.testing.expect(r.snapshot(.recent, &out));
    try std.testing.expectEqual(capacity * 2, out.items()[0].end_ns);
    try std.testing.expect(out.trigger_index == null);
    try std.testing.expect(r.releaseIncident(first_id));
    try std.testing.expect(r.snapshot(.incident, &out));
    try std.testing.expect(!r.releaseIncident(first_id));
    try std.testing.expectEqual(trigger + post_trigger + 1, out.items()[out.trigger_index.?].end_ns);
    try std.testing.expect(r.releaseIncident(out.trigger_id));
    try std.testing.expect(!r.snapshot(.incident, &out));
    try std.testing.expect(r.record(.{ .op = .query, .end_ns = 900, .wall_ns = 5, .outcome = .timeout }, true));
    try std.testing.expect(!r.releaseIncident(first_id));
    try std.testing.expect(r.snapshot(.incident, &out));
    try std.testing.expectEqual(post_trigger, out.remaining);
    try std.testing.expectEqual(Outcome.timeout, out.items()[out.trigger_index.?].outcome);
}

test "flight recorder preserves ordered apply after the timed-out write tail fills" {
    var r = Recorder{};
    var copy: Snapshot = undefined;
    const second: u64 = std.time.ns_per_s;
    try std.testing.expect(r.record(.{ .op = .write, .end_ns = 5 * second, .wall_ns = 5 * second, .outcome = .failed }, true));
    for (0..post_trigger) |i| {
        try std.testing.expect(r.record(.{ .op = .statement_close, .end_ns = 6 * second + i, .wall_ns = 1 }, false));
    }
    const worker = Event{ .op = .consensus_apply, .shard = 41, .rows_or_index = 7, .end_ns = 10 * second, .wall_ns = 10 * second };
    try std.testing.expect(r.record(worker, true));
    try std.testing.expect(r.takeReady(11 * second, &copy));
    try std.testing.expectEqual(Operation.write, copy.items()[copy.trigger_index.?].op);
    try std.testing.expectEqual(1 + post_trigger, copy.count);
    try std.testing.expect(!r.releaseIncident(copy.trigger_id));
    try std.testing.expect(!r.takeReady(12 * second, &copy));
    // The old tail and the new trigger must both survive a rolling wrap.
    for (0..capacity) |i| {
        try std.testing.expect(r.record(.{ .op = .flush, .end_ns = 13 * second + i, .wall_ns = 1 }, false));
    }
    try std.testing.expect(r.takeReady(14 * second, &copy));
    try std.testing.expectEqual(2, copy.trigger_id);
    const trigger = copy.trigger_index.?;
    try std.testing.expectEqual(Operation.statement_close, copy.items()[trigger - 1].op);
    try std.testing.expectEqualDeep(worker, copy.items()[trigger]);
    try std.testing.expectEqual(Operation.flush, copy.items()[trigger + 1].op);
    try std.testing.expect(!r.takeReady(std.math.maxInt(u64), &copy));
}

test "flight recorder drops contended writes and never waits for snapshots" {
    var r = Recorder{};
    var out = Snapshot{};
    const event = Event{ .op = .index_replay, .end_ns = 10, .wall_ns = 7 };
    try std.testing.expect(r.enter());
    try std.testing.expect(!r.record(event, true));
    try std.testing.expect(!r.snapshot(.recent, &out));
    r.leave();
    try std.testing.expect(!r.snapshot(.incident, &out));
    try std.testing.expect(r.record(event, true));
    try std.testing.expect(r.snapshot(.incident, &out));
    try std.testing.expectEqual(1, out.count);
    try std.testing.expectEqual(1, out.dropped);
    try std.testing.expectEqual(0, out.trigger_index.?);
    try std.testing.expect(out.items()[0].cpu_ns == null);
    try std.testing.expect(r.releaseIncident(out.trigger_id));
}

pub fn clockOffset() ?u64 {
    const clock = @import("antfly_platform").time;
    const real = clock.realtimeNs();
    const mono = clock.monotonicNs();
    if (mono == 0 or real <= mono) return null;
    return real - mono;
}

/// Independently linked Zig modules can have distinct stderr locks.
/// Buffer the prefix, payload and newline together. With the default
/// 64-byte buffer the newline could follow another module's entire log.
pub fn logEvent(comptime format: []const u8, args: anytype) void {
    if (comptime !std.log.logEnabled(.warn, .execution)) return;
    if (comptime std.options.logFn != std.log.defaultLog) {
        std.log.scoped(.execution).warn(format, args);
        return;
    }
    const io = std.Options.debug_io;
    const prev = io.swapCancelProtection(.blocked);
    defer _ = io.swapCancelProtection(prev);
    var buf: [4096 + 128]u8 = undefined;
    const terminal = std.debug.lockStderr(&buf).terminal();
    defer std.debug.unlockStderr();
    std.log.defaultLogFileTerminal(.warn, .execution, format, args, terminal) catch {};
}

// Called by the metrics refresh task, never the storage worker. Keep
// records out of the public metrics response. Chunk at event boundaries.
pub fn logReadyIncident() void {
    if (comptime !@import("builtin").link_libc) return;
    const enabled = std.c.getenv("ANTFLY_LOG_FLIGHT_RECORDER") orelse return;
    if (!std.mem.eql(u8, std.mem.span(enabled), "1")) return;
    var copy: Snapshot = undefined;
    const clock = @import("antfly_platform").time;
    if (!recorder().takeReady(clock.monotonicNs(), &copy)) return;
    const offset = clockOffset();
    var first: usize = 0;
    while (first < copy.count) : (first += 8) {
        var buf: [4096]u8 = undefined;
        var out = std.Io.Writer.fixed(&buf);
        std.json.Stringify.value(.{
            .event = "flight_recorder",
            .clock_offset_ns = offset,
            .incident = copy.trigger_id,
            .trigger_index = copy.trigger_index,
            .first = first,
            .total = copy.count,
            .dropped_total = copy.dropped,
            .events = copy.items()[first..@min(first + 8, copy.count)],
        }, .{}, &out) catch return;
        logEvent("{s}", .{out.buffered()});
    }
}

test "flight recorder drains a quiet incident once and rearms for the next stall" {
    var r = Recorder{};
    var copy: Snapshot = undefined;
    const e = Event{ .op = .lock_wait, .end_ns = 11, .wall_ns = 9 };
    try std.testing.expect(r.record(e, true));
    try std.testing.expect(!r.takeReady(10, &copy));
    try std.testing.expect(!r.takeReady(11 + 29 * std.time.ns_per_s, &copy));
    try std.testing.expect(r.takeReady(11 + 30 * std.time.ns_per_s, &copy));
    try std.testing.expectEqual(1, copy.items().len);
    try std.testing.expect(!r.takeReady(std.math.maxInt(u64), &copy));
    try std.testing.expect(r.record(e, true));
    for (0..post_trigger) |_| try std.testing.expect(r.record(e, false));
    try std.testing.expect(r.takeReady(12, &copy));
    try std.testing.expectEqual(2, copy.trigger_id);
    // Draining an incident does not clear the rolling pre-trigger history.
    try std.testing.expectEqual(1, copy.trigger_index.?);
    try std.testing.expectEqual(2 + post_trigger, copy.count);
}

test "flight recorder exports the durable position separately from row counts" {
    var buf: [512]u8 = undefined;
    for ([_]Operation{ .consensus_apply, .consensus_projection, .temporal_scan }) |op| {
        var out = std.Io.Writer.fixed(&buf);
        try std.json.Stringify.value(Event{ .op = op, .wall_ns = 10, .end_ns = 20, .rows_or_index = std.math.maxInt(u64) }, .{}, &out);
        const decoded = try std.json.parseFromSlice(struct {
            rows: ?u64,
            apply_index: ?u64,
        }, std.testing.allocator, out.buffered(), .{ .ignore_unknown_fields = true });
        defer decoded.deinit();
        const scan = op == .temporal_scan;
        try std.testing.expectEqual(if (scan) @as(?u64, std.math.maxInt(u64)) else null, decoded.value.rows);
        try std.testing.expectEqual(if (!scan) @as(?u64, std.math.maxInt(u64)) else null, decoded.value.apply_index);
    }
}
