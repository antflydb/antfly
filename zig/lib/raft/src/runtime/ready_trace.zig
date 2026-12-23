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

//! Optional observation hook for the MultiRaft Ready pipeline.
//!
//! A simulator installs a `ReadyTrace` in `RuntimeHooks.ready_trace` to record
//! the host's scheduling and Ready-processing decisions for trace validation
//! against zig/specs/tla/raft/AntflyRaftReadyPipeline.tla. With no hook
//! installed every emit site is a single null check. Emitting only reads host
//! state; it never changes scheduling, Raft state, or I/O.

const std = @import("std");
const core = @import("../core/mod.zig");

pub const Lane = enum { cadence, request };
pub const Pass = enum { fair, continuation };

pub const Outcome = enum {
    /// hasReady() was false before prepareReady.
    no_ready,
    /// prepareReady returned an empty Ready.
    empty_ready,
    /// A retained async write had already failed.
    pending_failure,
    /// A completed async write was re-admitted and released.
    completed,
    /// An async write is still pending (or not re-admitted); heartbeats only.
    wait,
    /// A maintenance persistence task started.
    maintenance,
    maintenance_oversized,
    oversized_persist,
    deferred_persist_capacity,
    deferred_backpressure,
    oversized_outbound,
    deferred_outbound,
    oversized_apply,
    deferred_apply,
    deferred_snapshot_throttle,
    /// begin_ready accepted the Ready; persistence is now pending.
    crossed_async,
    /// The Ready crossed admission and was persisted inline (or needed no
    /// persistence), then applied/released in the same step.
    crossed,
};

pub const ActivityKind = enum {
    step,
    quarantined_step,
    campaign,
    transfer_leader,
    forget_leader,
    propose,
    read_index,
    conf_change,
    fetch_snapshot,
};

pub const GroupSnapshot = struct {
    group: u64 = 0,
    present: bool = false,
    term: u64 = 0,
    vote: u64 = 0,
    commit: u64 = 0,
    last: u64 = 0,
    stable: u64 = 0,
    applied: u64 = 0,
    has_ready: bool = false,
    messages: usize = 0,
    read_states: usize = 0,
    quiesced: bool = false,
    quarantined: bool = false,
    pending: bool = false,
};

pub const max_groups = 32;

pub const Event = union(enum) {
    host_init: void,
    /// Registered with the scheduler; the snapshot is the recovered state.
    group_added: GroupSnapshot,
    group_removed: u64,
    group_quiesced: u64,
    group_resumed: u64,
    round_begin: struct {
        lane: Lane,
        max_ready_steps: usize,
        /// Registered groups in scheduler order (the fallback scan order).
        groups: []const GroupSnapshot,
        fair_q: []const u64,
        cont_q: []const u64,
        ready_cursor: usize,
        pending_apply: usize,
        pending_outbox: usize,
    },
    /// Emitted when the cadence lane's ticks are done and the drain starts.
    drain_begin: struct {
        lane: Lane,
        fair_q: []const u64,
        cont_q: []const u64,
    },
    tick: struct {
        snap: GroupSnapshot,
        hinted: bool,
        skipped: bool,
    },
    /// Activity on a group (inbound step, proposal, campaign, ...): the
    /// scheduler noted a fair hint. Emitted after the operation returns.
    activity: struct {
        kind: ActivityKind,
        quarantined: bool,
        snap: GroupSnapshot,
    },
    hint: struct { group: u64 },
    ready_pick: struct {
        pass: Pass,
        group: u64,
        fallback: bool,
    },
    ready_outcome: struct {
        group: u64,
        outcome: Outcome,
        has_more: bool = false,
        persist: bool = false,
        messages: usize = 0,
        committed: usize = 0,
        committed_lo: u64 = 0,
        committed_hi: u64 = 0,
        read_states: usize = 0,
        conf_applied: bool = false,
        heartbeats: usize = 0,
        snap: GroupSnapshot = .{},
    },
    pass_end: struct {
        pass: Pass,
        steps: usize,
        attempts: usize,
        progressed: usize,
        next_continuation: bool,
        fair_q: []const u64,
        cont_q: []const u64,
    },
    quarantine: struct {
        group: u64,
        reason: []const u8,
        incident: u64,
        observed_bytes: usize,
    },
    quarantine_resume: struct {
        group: u64,
        incident: u64,
    },
    transport_flush: struct {
        messages: usize,
    },
    apply: struct {
        group: u64,
        entries: usize,
        lo: u64,
        hi: u64,
        read_states: usize,
        snapshot: bool,
    },
};

pub const ReadyTrace = struct {
    ptr: *anyopaque,
    vtable: *const VTable,

    pub const VTable = struct {
        emit: *const fn (ptr: *anyopaque, event: *const Event) void,
    };

    pub fn emit(self: ReadyTrace, event: Event) void {
        self.vtable.emit(self.ptr, &event);
    }
};

/// Read-only summary of one group. `host` is a *MultiRaft.
pub fn snapshot(host: anytype, group_id: u64) GroupSnapshot {
    const grp = host.groups.getPtr(group_id) orelse return .{ .group = group_id };
    const status = grp.status();
    const raft = &grp.raw_node.raft;
    return .{
        .group = group_id,
        .present = true,
        .term = status.hard.current_term,
        .vote = status.hard.voted_for orelse 0,
        .commit = status.hard.commit_index,
        .last = status.last_index,
        .stable = raft.log.stable_index,
        .applied = status.applied_index,
        .has_ready = grp.hasReady(),
        .messages = raft.messages.items.len,
        .read_states = raft.read_states.items.len,
        .quiesced = host.scheduler.isQuiesced(group_id),
        .quarantined = host.scheduler.isHardQuarantined(group_id),
        .pending = host.pending_persistence.contains(group_id),
    };
}

/// Copies one scheduler ready queue (head to tail) into `buf`.
pub fn queue(scheduler: anytype, comptime kind: Pass, buf: []u64) []const u64 {
    const q = if (kind == .fair) scheduler.fair_ready else scheduler.continuation_ready;
    var len: usize = 0;
    var cursor = q.head;
    while (cursor) |group_id| {
        if (len == buf.len) break;
        buf[len] = group_id;
        len += 1;
        const state = scheduler.groups.get(group_id) orelse break;
        cursor = if (kind == .fair) state.fair_ready.next else state.continuation_ready.next;
    }
    return buf[0..len];
}

pub fn emitRoundBegin(host: anytype, trace: ReadyTrace, lane: Lane, max_ready_steps: usize) void {
    var snaps: [max_groups]GroupSnapshot = undefined;
    var count: usize = 0;
    for (host.scheduler.group_ids.items) |group_id| {
        if (count == snaps.len) break;
        snaps[count] = snapshot(host, group_id);
        count += 1;
    }
    var fair_buf: [max_groups]u64 = undefined;
    var cont_buf: [max_groups]u64 = undefined;
    trace.emit(.{ .round_begin = .{
        .lane = lane,
        .max_ready_steps = max_ready_steps,
        .groups = snaps[0..count],
        .fair_q = queue(host.scheduler, .fair, &fair_buf),
        .cont_q = queue(host.scheduler, .continuation, &cont_buf),
        .ready_cursor = host.scheduler.ready_cursor,
        .pending_apply = host.pending_apply.items.len,
        .pending_outbox = host.pending_outbox.items.items.len + host.pending_outbox.snapshot_items.items.len,
    } });
}

pub fn emitDrainBegin(host: anytype, trace: ReadyTrace, lane: Lane) void {
    var fair_buf: [max_groups]u64 = undefined;
    var cont_buf: [max_groups]u64 = undefined;
    trace.emit(.{ .drain_begin = .{
        .lane = lane,
        .fair_q = queue(host.scheduler, .fair, &fair_buf),
        .cont_q = queue(host.scheduler, .continuation, &cont_buf),
    } });
}

pub fn emitPassEnd(
    host: anytype,
    trace: ReadyTrace,
    pass: Pass,
    steps: usize,
    attempts: usize,
    progressed: usize,
    next_continuation: bool,
) void {
    var fair_buf: [max_groups]u64 = undefined;
    var cont_buf: [max_groups]u64 = undefined;
    trace.emit(.{ .pass_end = .{
        .pass = pass,
        .steps = steps,
        .attempts = attempts,
        .progressed = progressed,
        .next_continuation = next_continuation,
        .fair_q = queue(host.scheduler, .fair, &fair_buf),
        .cont_q = queue(host.scheduler, .continuation, &cont_buf),
    } });
}

pub fn emitOutcome(host: anytype, trace: ReadyTrace, group_id: u64, outcome: Outcome) void {
    trace.emit(.{ .ready_outcome = .{
        .group = group_id,
        .outcome = outcome,
        .snap = snapshot(host, group_id),
    } });
}

/// What a prepared Ready carried, captured before processing mutates the
/// buffers it borrows.
pub const ReadySummary = struct {
    persist: bool = false,
    messages: usize = 0,
    committed: usize = 0,
    committed_lo: u64 = 0,
    committed_hi: u64 = 0,
    read_states: usize = 0,
};

pub fn summarize(ready: core.Ready) ReadySummary {
    const committed = ready.committed_entries;
    return .{
        .persist = ready.requiresPersistence(),
        .messages = ready.messages.len,
        .committed = committed.len,
        .committed_lo = if (committed.len > 0) committed[0].index else 0,
        .committed_hi = if (committed.len > 0) committed[committed.len - 1].index else 0,
        .read_states = ready.read_states.len,
    };
}

pub fn emitCrossed(
    host: anytype,
    trace: ReadyTrace,
    group_id: u64,
    outcome: Outcome,
    summary: ReadySummary,
    conf_applied: bool,
    has_more: bool,
    heartbeats: usize,
) void {
    trace.emit(.{ .ready_outcome = .{
        .group = group_id,
        .outcome = outcome,
        .has_more = has_more,
        .persist = summary.persist,
        .messages = summary.messages,
        .committed = summary.committed,
        .committed_lo = summary.committed_lo,
        .committed_hi = summary.committed_hi,
        .read_states = summary.read_states,
        .conf_applied = conf_applied,
        .heartbeats = heartbeats,
        .snap = snapshot(host, group_id),
    } });
}

pub fn emitActivity(host: anytype, trace: ReadyTrace, group_id: u64, kind: ActivityKind, quarantined: bool) void {
    trace.emit(.{ .activity = .{
        .kind = kind,
        .quarantined = quarantined,
        .snap = snapshot(host, group_id),
    } });
}

pub fn emitApply(trace: ReadyTrace, group_id: u64, entries: []const core.Entry, read_states: usize, has_snapshot: bool) void {
    trace.emit(.{ .apply = .{
        .group = group_id,
        .entries = entries.len,
        .lo = if (entries.len > 0) entries[0].index else 0,
        .hi = if (entries.len > 0) entries[entries.len - 1].index else 0,
        .read_states = read_states,
        .snapshot = has_snapshot,
    } });
}
