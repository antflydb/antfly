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
const core = @import("../core/mod.zig");
const clock = @import("clock.zig");
const group_mod = @import("group.zig");
const scheduler_mod = @import("scheduler.zig");
const transport_iface = @import("transport_iface.zig");
const snapshot_transport_iface = @import("snapshot_transport_iface.zig");
const storage_iface = @import("storage_iface.zig");
const snapshot_iface = @import("snapshot_iface.zig");
const backpressure_iface = @import("backpressure_iface.zig");
const replica_mod = @import("replica.zig");
const replica_catalog_iface = @import("replica_catalog_iface.zig");

pub const RuntimeConfig = struct {
    tick_interval_ms: u32 = 100,
    max_groups: u32 = 1024,
    max_tick_batch: usize = 128,
    max_pending_outbound_messages: usize = std.math.maxInt(usize),
    max_pending_outbound_bytes: usize = std.math.maxInt(usize),
    /// Hard ceiling for the one-Ready liveness exception when the outbound
    /// queue is empty. Unlike the backlog limit, this is never exceeded.
    max_single_outbound_ready_bytes: usize = std.math.maxInt(usize),
    max_transport_messages_per_round: usize = std.math.maxInt(usize),
    max_transport_bytes_per_round: usize = std.math.maxInt(usize),
    /// Snapshot admission is a separate work class so capacity backoff can
    /// never consume the latency-sensitive Raft control-message quantum.
    max_snapshot_submissions_per_round: usize = 2,
    max_snapshot_submission_scans_per_round: usize = 32,
    /// Maximum time an asynchronous transport may own a snapshot attempt
    /// without publishing its exact terminal completion.
    // This exceeds the production HTTP transport's five-minute per-transfer
    // deadline while still bounding a wedged queue/worker independently.
    snapshot_transport_completion_timeout_ms: u64 = 10 * 60_000,
    max_pending_apply_tasks: usize = std.math.maxInt(usize),
    max_pending_apply_bytes: usize = std.math.maxInt(usize),
    /// Per-group ceiling on outstanding apply work. While a group holds this
    /// many queued tasks or bytes, its Ready carries no committed entries or
    /// read states; they wait in the Raft log while persistence and messages
    /// continue. The queue holds at most the ceiling plus one Ready, however
    /// slowly it drains and whether the head is blocked or contended.
    max_blocked_group_apply_tasks: usize = 16,
    max_blocked_group_apply_bytes: usize = 16 * 1024 * 1024,
    /// How far a group's log may run ahead of its completed application
    /// while application is paused. Past it, new proposals are refused with
    /// ProposalDropped and inbound appends carrying entries are dropped (the
    /// leader resends), so a follower stuck behind writer contention cannot
    /// keep retaining committed payloads in memory.
    max_paused_apply_lag_entries: u64 = 4096,
    max_paused_apply_lag_bytes: usize = 64 * 1024 * 1024,
    /// Read requests a paused group may hold (count and context bytes). Past
    /// them, readIndex refuses with ReadUnavailable instead of retaining more.
    max_paused_read_states: usize = 1024,
    max_paused_read_state_bytes: usize = 1024 * 1024,
    max_pending_persistence_tasks: usize = 4,
    max_pending_persistence_bytes: usize = 16 * 1024 * 1024,
    max_single_persistence_bytes: usize = 64 * 1024 * 1024,
    /// Hard ceiling for the one-Ready liveness exception when the apply queue
    /// is empty. Operators should size this above the largest accepted entry
    /// or snapshot representation while keeping it below an OOM-scale value.
    max_single_apply_ready_bytes: usize = std.math.maxInt(usize),
    /// Absolute ceiling for an operator-authorized, incident-local Ready
    /// recovery permit. The normal per-Ready limits remain immutable.
    max_quarantine_recovery_bytes: usize = 1 << 30,
    /// Recovery permits are deliberately short lived and single use.
    quarantine_recovery_permit_rounds: u64 = 6_000,
    /// Aggregate snapshot payload ownership retained by fetch, Raft Ready,
    /// persistence, and apply. This is intentionally separate from apply queue
    /// pressure because an accepted snapshot may still be pending in Raft.
    max_pending_snapshot_bytes: usize = 1 << 30,
    max_apply_tasks_per_round: usize = std.math.maxInt(usize),
    applied_log_retained_entries: u64 = 4096,
    applied_log_compaction_min_interval_entries: u64 = 4096,
    applied_log_compaction_single_node_only: bool = true,
};

pub const RuntimeHooks = struct {
    transport: ?transport_iface.Transport = null,
    snapshot_transport: ?snapshot_transport_iface.SnapshotTransport = null,
    group_storage: ?storage_iface.GroupStorage = null,
    disk_batcher: ?storage_iface.DiskBatcher = null,
    state_machine: ?storage_iface.StateMachine = null,
    apply_queue: ?storage_iface.ApplyQueue = null,
    snapshot_throttle: ?snapshot_iface.SnapshotThrottle = null,
    backpressure: ?backpressure_iface.Backpressure = null,
    replica_catalog: ?replica_catalog_iface.ReplicaCatalog = null,
    replica_factory: ?replica_catalog_iface.ReplicaFactory = null,
};

pub const ReadyGroupDiagnostics = struct {
    group_id: core.types.GroupId = 0,
    elapsed_ns: u64 = 0,
    ready_build_elapsed_ns: u64 = 0,
    backpressure_elapsed_ns: u64 = 0,
    capacity_check_elapsed_ns: u64 = 0,
    snapshot_throttle_elapsed_ns: u64 = 0,
    persist_ready_elapsed_ns: u64 = 0,
    persist_ready_detail: storage_iface.ReadyPersistenceDiagnostics = .{},
    async_ready_elapsed_ns: u64 = 0,
    clone_messages_elapsed_ns: u64 = 0,
    enqueue_apply_elapsed_ns: u64 = 0,
    async_message_loop_elapsed_ns: u64 = 0,
    outbox_append_elapsed_ns: u64 = 0,
    raft_advance_elapsed_ns: u64 = 0,
    inline_apply_flush_elapsed_ns: u64 = 0,
    inline_outbox_drain_elapsed_ns: u64 = 0,
    inline_transport_flush_elapsed_ns: u64 = 0,
    message_count: usize = 0,
    message_bytes: usize = 0,
    committed_entries: usize = 0,
    committed_entry_bytes: usize = 0,
    unstable_entries: usize = 0,
    unstable_entry_bytes: usize = 0,
    read_states: usize = 0,
    has_snapshot: bool = false,
    snapshot_bytes: usize = 0,
    async_storage_writes: bool = false,
    processed: bool = false,
    denied_by_backpressure: bool = false,
    denied_by_transport_capacity: bool = false,
    denied_by_apply_capacity: bool = false,
    rejected_oversized_outbound_ready: bool = false,
    rejected_oversized_apply_ready: bool = false,
    denied_by_snapshot_throttle: bool = false,
    has_more_ready: bool = false,
};

pub const HostRound = struct {
    ticked_groups: usize = 0,
    processed_groups: usize = 0,
    processed_ready_steps: usize = 0,
    virtual_round: u64 = 0,
    virtual_time_ms: u64 = 0,
    elapsed_ns: u64 = 0,
    inbound_drain_elapsed_ns: u64 = 0,
    tick_elapsed_ns: u64 = 0,
    drain_ready_elapsed_ns: u64 = 0,
    drain_ready_scan_elapsed_ns: u64 = 0,
    persist_batch_begin_elapsed_ns: u64 = 0,
    persist_batch_finish_elapsed_ns: u64 = 0,
    outbox_drain_elapsed_ns: u64 = 0,
    apply_flush_elapsed_ns: u64 = 0,
    transport_flush_elapsed_ns: u64 = 0,
    transport_advance_elapsed_ns: u64 = 0,
    slowest_ready_group: ReadyGroupDiagnostics = .{},
};

pub const DrainReadyResult = struct {
    processed_groups: usize = 0,
    processed_ready_steps: usize = 0,
};

pub const DrainReadyDiagnostics = struct {
    scan_elapsed_ns: u64 = 0,
    persist_batch_begin_elapsed_ns: u64 = 0,
    persist_batch_finish_elapsed_ns: u64 = 0,
    outbox_drain_elapsed_ns: u64 = 0,
    apply_flush_elapsed_ns: u64 = 0,
    transport_flush_elapsed_ns: u64 = 0,
    slowest_ready_group: ReadyGroupDiagnostics = .{},
};

pub const HostMetrics = struct {
    group_count: usize = 0,
    quiesced_group_count: usize = 0,
    quarantined_group_count: usize = 0,
    quarantined_inbound_messages: usize = 0,
    quarantine_resume_attempts: usize = 0,
    quarantine_resume_successes: usize = 0,
    quarantine_resume_conflicts: usize = 0,
    rounds: usize = 0,
    virtual_round: u64 = 0,
    virtual_time_ms: u64 = 0,
    ticked_groups: usize = 0,
    processed_groups: usize = 0,
    persist_batches: usize = 0,
    apply_queue_drains: usize = 0,
    snapshot_throttle_denials: usize = 0,
    backpressure_denials: usize = 0,
    transport_group_serves: usize = 0,
    transport_group_unserves: usize = 0,
    transport_peer_adds: usize = 0,
    transport_peer_removes: usize = 0,
    transport_message_sends: usize = 0,
    transport_peer_batch_flushes: usize = 0,
    transport_snapshot_sends: usize = 0,
    transport_snapshot_submission_deferrals: usize = 0,
    transport_snapshot_backoff_skips: usize = 0,
    transport_snapshot_completions: usize = 0,
    transport_snapshot_completion_failures: usize = 0,
    transport_snapshot_stale_completions: usize = 0,
    transport_snapshot_completion_timeouts: usize = 0,
    transport_snapshot_cancellations: usize = 0,
    transport_snapshot_owned_attempts: usize = 0,
    restored_replicas: usize = 0,
    pending_outbound_messages: usize = 0,
    pending_outbound_bytes: usize = 0,
    pending_control_messages: usize = 0,
    pending_snapshot_submissions: usize = 0,
    pending_apply_tasks: usize = 0,
    pending_apply_bytes: usize = 0,
    pending_persistence_tasks: usize = 0,
    pending_persistence_bytes: usize = 0,
    pending_persistence_age_ms: u64 = 0,
    pending_snapshot_bytes: usize = 0,
    snapshot_admission_denials: usize = 0,
    transport_queue_denials: usize = 0,
    apply_queue_denials: usize = 0,
    /// Ready batches deferred because their group is blocked and already holds
    /// its per-group share of queued apply work.
    blocked_group_apply_denials: usize = 0,
    /// Inbound appends dropped because a paused group's log ran too far ahead
    /// of its application.
    paused_apply_lag_drops: usize = 0,
    oversized_outbound_ready_rejections: usize = 0,
    oversized_apply_ready_rejections: usize = 0,
    snapshot_compaction_requests: usize = 0,
    snapshot_compaction_completions: usize = 0,
    snapshot_compaction_failures: usize = 0,
    snapshot_compaction_busy_skips: usize = 0,
    snapshot_compaction_stale_drops: usize = 0,
    snapshot_compaction_retries: usize = 0,
    snapshot_compaction_candidates: usize = 0,
    snapshot_compaction_bytes: usize = 0,
    snapshot_compaction_build_ns: u64 = 0,
};

pub const StepDisposition = enum {
    applied,
    quarantined,
};

pub const GroupQuarantineStatus = struct {
    group_id: core.types.GroupId,
    quarantine: scheduler_mod.GroupQuarantine,
    current_limit: usize,
    max_recovery_bytes: usize,
    can_resume: bool,
};

pub const ResumeQuarantineOptions = struct {
    expected_incident_id: u64,
    /// Optional one-shot allowance for this incident's retained Ready. The
    /// process-wide safety limit is never changed.
    new_limit_bytes: ?usize = null,
};

const RecoveryPermitKey = struct {
    group_id: core.types.GroupId,
    reason: QuarantineReason,
};

const RecoveryPermit = struct {
    incident_id: u64,
    observed_bytes: usize,
    allowance_bytes: usize,
    expires_after_round: u64,
};

/// Attempt-scoped capability for crossing an irreversible Ready boundary.
/// Admission and allocation failures leave the underlying incident permits
/// intact; the first state mutation atomically spends every permit involved in
/// this Ready so no later error path can accidentally reuse authorization.
const ReadyRecoveryAttempt = struct {
    host: *MultiRaft,
    group_id: core.types.GroupId,
    outbound: bool,
    apply: bool,
    persistence: bool = false,
    spent: bool = false,

    fn crossIrreversibleBoundary(self: *@This()) void {
        std.debug.assert(!self.spent);
        if (self.outbound)
            self.host.consumeRecoveryPermit(self.group_id, .outbound_ready_too_large);
        if (self.apply)
            self.host.consumeRecoveryPermit(self.group_id, .apply_ready_too_large);
        if (self.persistence)
            self.host.consumeRecoveryPermit(self.group_id, .persistence_ready_too_large);
        self.spent = true;
    }
};

const max_apply_retry_backoff: u8 = 4;

/// Queued apply work of one group, maintained as tasks enter and leave
/// `pending_apply` so admission never rescans the queue.
const ApplyGroupLoad = struct {
    tasks: usize = 0,
    bytes: usize = 0,
    /// Queued tasks that install a snapshot.
    snapshots: usize = 0,
    /// The group's head task failed with a blocked error and has not since
    /// applied or made productive progress.
    blocked: bool = false,
};

const PendingApplyTask = struct {
    // Scratch links rebuilt before each drain; retained task ownership does not
    // depend on these indexes surviving compaction or group retirement.
    next_in_group: ?usize = null,
    completed: bool = false,
    /// Consecutive blocked failures, capped. A task that stays blocked (for
    /// example a group outside committed placement) backs off exponentially
    /// in rounds instead of re-running its apply every round.
    retry_backoff: u8 = 0,
    retry_skip_rounds: u16 = 0,
    async_storage_apply: bool = false,
    group_id: core.types.GroupId,
    snapshot: ?core.types.Snapshot,
    entries: []core.Entry,
    read_states: []core.ReadState,
    conf_state: ?core.types.ConfState,
    approx_bytes: usize,

    pub fn deinit(self: *PendingApplyTask, alloc: std.mem.Allocator) void {
        if (self.snapshot) |*snapshot| snapshot.deinit(alloc);
        core.types.freeEntries(alloc, self.entries);
        for (self.read_states) |*read_state| read_state.deinit(alloc);
        if (self.read_states.len > 0) alloc.free(self.read_states);
        if (self.conf_state) |*conf_state| conf_state.deinit(alloc);
        self.* = undefined;
    }
};

const SnapshotBuildRequest = struct {
    group_id: core.types.GroupId,
    incarnation: u64,
    compact_index: core.types.Index,
    source: storage_iface.SnapshotSource,
    metadata: core.types.SnapshotMetadata,

    pub fn deinit(self: *@This()) void {
        self.source.deinit();
        self.metadata.deinit(std.heap.page_allocator);
        self.* = undefined;
    }
};

const SnapshotBuildResult = union(enum) {
    success: struct {
        group_id: core.types.GroupId,
        incarnation: u64,
        compact_index: core.types.Index,
        metadata: core.types.SnapshotMetadata,
        payload: storage_iface.SnapshotMaterialization,
        build_ns: u64,
    },
    failure: struct {
        group_id: core.types.GroupId,
        incarnation: u64,
        metadata: core.types.SnapshotMetadata,
        cause: anyerror,
    },

    pub fn deinit(self: *@This()) void {
        switch (self.*) {
            .success => |*result| {
                result.metadata.deinit(std.heap.page_allocator);
                result.payload.deinit(std.heap.page_allocator);
            },
            .failure => |*result| result.metadata.deinit(std.heap.page_allocator),
        }
        self.* = undefined;
    }

    fn belongsTo(self: @This(), group_id: core.types.GroupId, incarnation: u64) bool {
        return switch (self) {
            .success => |result| result.group_id == group_id and result.incarnation == incarnation,
            .failure => |result| result.group_id == group_id and result.incarnation == incarnation,
        };
    }
};

const SnapshotBuildWorker = struct {
    io_impl: std.Io.Threaded,
    mutex: std.Io.Mutex = .init,
    ready: std.Io.Condition = .init,
    future: ?std.Io.Future(void) = null,
    stopping: bool = false,
    running: bool = false,
    pending: ?SnapshotBuildRequest = null,
    running_source: ?storage_iface.SnapshotSource = null,
    running_group_id: ?core.types.GroupId = null,
    running_incarnation: u64 = 0,
    result: ?SnapshotBuildResult = null,

    fn start(self: *@This()) !void {
        self.future = try self.io_impl.io().concurrent(run, .{self});
    }

    pub fn deinit(self: *@This()) void {
        const io = self.io_impl.io();
        self.mutex.lockUncancelable(io);
        self.stopping = true;
        if (self.running_source) |source| source.cancel();
        self.ready.broadcast(io);
        self.mutex.unlock(io);
        if (self.future) |*future| future.await(io);
        if (self.pending) |*request| request.deinit();
        if (self.result) |*result| result.deinit();
        self.io_impl.deinit();
        self.* = undefined;
    }

    fn canSubmit(self: *@This()) bool {
        const io = self.io_impl.io();
        self.mutex.lockUncancelable(io);
        defer self.mutex.unlock(io);
        return !self.stopping and !self.running and self.pending == null and self.result == null;
    }

    fn isBuildingGroup(self: *@This(), group_id: core.types.GroupId, incarnation: u64) bool {
        const io = self.io_impl.io();
        self.mutex.lockUncancelable(io);
        defer self.mutex.unlock(io);
        return self.running_group_id == group_id and self.running_incarnation == incarnation;
    }

    fn submit(self: *@This(), request: SnapshotBuildRequest) bool {
        const io = self.io_impl.io();
        self.mutex.lockUncancelable(io);
        defer self.mutex.unlock(io);
        if (self.stopping or self.running or self.pending != null or self.result != null) return false;
        self.pending = request;
        self.ready.signal(io);
        return true;
    }

    fn takeResult(self: *@This()) ?SnapshotBuildResult {
        const io = self.io_impl.io();
        self.mutex.lockUncancelable(io);
        defer self.mutex.unlock(io);
        const result = self.result;
        self.result = null;
        return result;
    }

    fn retireGroup(self: *@This(), group_id: core.types.GroupId, incarnation: u64) void {
        const io = self.io_impl.io();
        var pending: ?SnapshotBuildRequest = null;
        var result: ?SnapshotBuildResult = null;

        self.mutex.lockUncancelable(io);
        if (self.pending) |request| {
            if (request.group_id == group_id and request.incarnation == incarnation) {
                pending = request;
                self.pending = null;
            }
        }
        if (self.running_group_id == group_id and self.running_incarnation == incarnation) {
            if (self.running_source) |source| source.cancel();
        }
        if (self.result) |completed| {
            if (completed.belongsTo(group_id, incarnation)) {
                result = completed;
                self.result = null;
            }
        }
        self.mutex.unlock(io);

        if (pending) |*request| {
            request.source.cancel();
            request.deinit();
        }
        if (result) |*completed| completed.deinit();
    }

    fn run(self: *@This()) void {
        const io = self.io_impl.io();
        while (true) {
            self.mutex.lockUncancelable(io);
            while (!self.stopping and self.pending == null) self.ready.waitUncancelable(io, &self.mutex);
            if (self.stopping) {
                self.mutex.unlock(io);
                return;
            }
            var request = self.pending.?;
            self.pending = null;
            self.running = true;
            self.running_source = request.source;
            self.running_group_id = request.group_id;
            self.running_incarnation = request.incarnation;
            self.mutex.unlock(io);

            const started_ns = clock.monotonicNs();
            const payload = request.source.materialize(std.heap.page_allocator);

            self.mutex.lockUncancelable(io);
            self.running_source = null;
            self.mutex.unlock(io);
            request.source.deinit();
            request.source = undefined;
            const result: SnapshotBuildResult = if (payload) |snapshot_payload|
                .{ .success = .{
                    .group_id = request.group_id,
                    .incarnation = request.incarnation,
                    .compact_index = request.compact_index,
                    .metadata = request.metadata,
                    .payload = snapshot_payload,
                    .build_ns = clock.elapsedSinceNs(started_ns),
                } }
            else |err| blk: {
                break :blk .{ .failure = .{
                    .group_id = request.group_id,
                    .incarnation = request.incarnation,
                    .metadata = request.metadata,
                    .cause = err,
                } };
            };

            self.mutex.lockUncancelable(io);
            self.running = false;
            self.running_group_id = null;
            self.running_incarnation = 0;
            std.debug.assert(self.result == null);
            self.result = result;
            self.mutex.unlock(io);
        }
    }
};

const SnapshotCandidate = struct {
    applied_index: core.types.Index,
    incarnation: u64,
    enqueue_sequence: u64,
    conf_state: core.types.ConfState,
    retry_attempt: u8 = 0,
    retry_after_ns: u64 = 0,

    pub fn deinit(self: *@This(), alloc: std.mem.Allocator) void {
        self.conf_state.deinit(alloc);
        self.* = undefined;
    }
};

const snapshot_retry_base_ns: u64 = 10 * std.time.ns_per_ms;
const snapshot_retry_max_ns: u64 = 5 * std.time.ns_per_s;
const snapshot_publish_inline_retry_limit: u8 = 5;

pub const QuarantineReason = scheduler_mod.QuarantineReason;
pub const GroupQuarantine = scheduler_mod.GroupQuarantine;

const OversizedReadyGroup = struct {
    group_id: core.types.GroupId,
    reason: QuarantineReason,
    observed_bytes: usize,
    configured_limit: usize,
};

fn snapshotRetryDelayNs(attempt: u8) u64 {
    const shift: u6 = @intCast(@min(attempt -| 1, 9));
    return @min(snapshot_retry_base_ns << shift, snapshot_retry_max_ns);
}

const PendingPersistence = struct {
    operation: storage_iface.PendingReadyPersistence,
    ready: core.Ready,
    incarnation: u64,
    bytes: usize,
    started_ns: u64,
    kind: enum { ready, maintenance, snapshot } = .ready,
    failure: ?anyerror = null,

    pub fn deinit(self: *@This(), alloc: std.mem.Allocator) void {
        self.operation.deinit();
        self.ready.deinit(alloc);
    }
};

pub const MultiRaft = struct {
    alloc: std.mem.Allocator,
    cfg: RuntimeConfig,
    hooks: RuntimeHooks,
    scheduler: scheduler_mod.Scheduler,
    groups: std.AutoHashMapUnmanaged(core.types.GroupId, group_mod.Group) = .empty,
    group_incarnations: std.AutoHashMapUnmanaged(core.types.GroupId, u64) = .empty,
    next_group_incarnation: u64 = 1,
    pending_outbox: TransportOutbox = .{},
    pending_snapshot_submissions: std.AutoHashMapUnmanaged(
        snapshot_transport_iface.SnapshotAttemptKey,
        u64,
    ) = .empty,
    expired_snapshot_submissions: std.ArrayListUnmanaged(
        snapshot_transport_iface.SnapshotAttemptKey,
    ) = .empty,
    pending_apply: std.ArrayListUnmanaged(PendingApplyTask) = .empty,
    pending_persistence: std.AutoHashMapUnmanaged(core.types.GroupId, PendingPersistence) = .empty,
    pending_persistence_bytes: usize = 0,
    oldest_pending_persistence_ns: std.atomic.Value(u64) = .init(0),
    persistence_wake: ?storage_iface.PersistenceWake = null,
    apply_group_heads: std.AutoHashMapUnmanaged(core.types.GroupId, usize) = .empty,
    apply_group_loads: std.AutoHashMapUnmanaged(core.types.GroupId, ApplyGroupLoad) = .empty,
    /// Groups whose application is paused. Host-wide capacity freed by any
    /// group's apply wakes every one of them, not just the group that drained.
    apply_paused_groups: std.AutoHashMapUnmanaged(core.types.GroupId, void) = .empty,
    apply_paused_scratch: std.ArrayListUnmanaged(core.types.GroupId) = .empty,
    /// Set when a queued task leaves, so paused groups are re-evaluated only
    /// after capacity actually changed.
    apply_capacity_freed: bool = false,
    /// One snapshot install per group waiting for apply room. A newer
    /// snapshot replaces it; the group stays paused until it is queued.
    deferred_snapshots: std.AutoHashMapUnmanaged(core.types.GroupId, core.types.Snapshot) = .empty,
    pending_apply_bytes: usize = 0,
    apply_cursor: usize = 0,
    pending_snapshot_bytes: std.atomic.Value(usize) = .init(0),
    snapshot_admission_denials: std.atomic.Value(usize) = .init(0),
    // Reused by every bounded Ready drain. Capacity is reserved when groups
    // are admitted so the consensus hot path never allocates merely to record
    // hard-limit quarantines.
    oversized_ready_scratch: std.ArrayListUnmanaged(OversizedReadyGroup) = .empty,
    recovery_permits: std.AutoHashMapUnmanaged(RecoveryPermitKey, RecoveryPermit) = .empty,
    snapshot_candidates: std.AutoHashMapUnmanaged(core.types.GroupId, SnapshotCandidate) = .empty,
    next_snapshot_candidate_sequence: u64 = 1,
    snapshot_worker: ?*SnapshotBuildWorker = null,
    snapshot_publish: ?SnapshotBuildResult = null,
    snapshot_publish_retry_attempt: u8 = 0,
    snapshot_publish_retry_after_ns: u64 = 0,
    metrics: HostMetrics = .{},

    pub fn init(alloc: std.mem.Allocator, cfg: RuntimeConfig, hooks: RuntimeHooks) MultiRaft {
        return .{
            .alloc = alloc,
            .cfg = cfg,
            .hooks = hooks,
            .scheduler = scheduler_mod.Scheduler.init(alloc, .{
                .tick_interval_ms = cfg.tick_interval_ms,
                .max_tick_batch = cfg.max_tick_batch,
            }),
        };
    }

    pub fn deinit(self: *MultiRaft) void {
        var persistence = self.pending_persistence.valueIterator();
        while (persistence.next()) |pending| pending.deinit(self.alloc);
        self.pending_persistence.deinit(self.alloc);
        if (self.snapshot_worker) |worker| {
            worker.deinit();
            self.alloc.destroy(worker);
        }
        if (self.snapshot_publish) |*result| result.deinit();
        var it = self.groups.valueIterator();
        while (it.next()) |grp| grp.deinit();
        self.groups.deinit(self.alloc);
        self.group_incarnations.deinit(self.alloc);
        self.pending_outbox.deinit(self.alloc);
        if (self.hooks.snapshot_transport) |transport| {
            var pending = self.pending_snapshot_submissions.keyIterator();
            while (pending.next()) |key| transport.cancelSubmission(key.*);
        }
        self.pending_snapshot_submissions.deinit(self.alloc);
        self.expired_snapshot_submissions.deinit(self.alloc);
        for (self.pending_apply.items) |*task| task.deinit(self.alloc);
        self.pending_apply.deinit(self.alloc);
        self.apply_group_heads.deinit(self.alloc);
        self.apply_group_loads.deinit(self.alloc);
        self.apply_paused_groups.deinit(self.alloc);
        self.apply_paused_scratch.deinit(self.alloc);
        var deferred = self.deferred_snapshots.valueIterator();
        while (deferred.next()) |snapshot| snapshot.deinit(self.alloc);
        self.deferred_snapshots.deinit(self.alloc);
        self.oversized_ready_scratch.deinit(self.alloc);
        self.recovery_permits.deinit(self.alloc);
        var snapshot_candidates = self.snapshot_candidates.valueIterator();
        while (snapshot_candidates.next()) |candidate| candidate.deinit(self.alloc);
        self.snapshot_candidates.deinit(self.alloc);
        self.scheduler.deinit();
        std.debug.assert(self.pending_snapshot_bytes.load(.acquire) == 0);
        self.* = undefined;
    }

    pub fn addGroup(self: *MultiRaft, cfg: group_mod.GroupConfig) !void {
        if (self.groups.count() >= self.cfg.max_groups) return error.MaxGroupsExceeded;
        if (self.groups.contains(cfg.group_id)) return error.GroupAlreadyExists;
        try self.pending_persistence.ensureTotalCapacity(self.alloc, @intCast(self.groups.count() + 1));

        // A drain can quarantine at most one entry per registered group. Pay
        // this allocation on infrequent topology admission, not once per Raft
        // round, and preserve the old group set if reservation fails.
        try self.oversized_ready_scratch.ensureTotalCapacity(
            self.alloc,
            self.groups.count() + 1,
        );

        var grp = try group_mod.Group.init(self.alloc, cfg);
        var grp_owned = true;
        errdefer if (grp_owned) grp.deinit();

        const incarnation = self.next_group_incarnation;
        self.next_group_incarnation +%= 1;
        if (self.next_group_incarnation == 0) self.next_group_incarnation = 1;
        try self.group_incarnations.put(self.alloc, cfg.group_id, incarnation);
        errdefer _ = self.group_incarnations.remove(cfg.group_id);

        try self.groups.put(self.alloc, cfg.group_id, grp);
        grp_owned = false;
        errdefer if (self.groups.fetchRemove(cfg.group_id)) |removed| {
            var failed_group = removed.value;
            failed_group.deinit();
        };
        try self.scheduler.registerGroup(cfg.group_id);
        errdefer _ = self.scheduler.unregisterGroup(cfg.group_id);
        if (self.hooks.transport) |transport| {
            try transport.serveGroup(cfg.group_id, self.transportReceiver());
            self.metrics.transport_group_serves += 1;
        }
        self.refreshMetricsTopology();
    }

    pub fn ensureReplica(self: *MultiRaft, desc: replica_mod.ReplicaDescriptor) !replica_mod.EnsureReplicaResult {
        try self.validateReplicaAdmission(desc);
        // Reject deterministic conflicts before changing desired state. The
        // runtime is single-owner, so this check and publication cannot race
        // another local admission.
        // The catalog is durable desired state. Validate and publish admission
        // before exposing a live group or fetching bytes. A later runtime
        // failure intentionally leaves retryable admission debt for restart or
        // reconciliation instead of an untracked live replica.
        try self.persistReplicaRecord(desc);
        return try self.installReplicaDescriptor(desc);
    }

    /// Publishes a descriptor whose admission is owned by an outer durable
    /// catalog transaction. This is the production Host/Reconciler boundary;
    /// it deliberately cannot write the runtime's optional standalone catalog.
    pub fn installDurableReplica(self: *MultiRaft, desc: replica_mod.ReplicaDescriptor) !replica_mod.EnsureReplicaResult {
        try self.validateReplicaAdmission(desc);
        return try self.installReplicaDescriptor(desc);
    }

    /// Validates both the descriptor and its idempotence against any live
    /// replica. Durable catalog owners call this before committing admission.
    pub fn validateReplicaAdmission(self: *MultiRaft, desc: replica_mod.ReplicaDescriptor) !void {
        try desc.validateForAdmission();
        if (self.group(desc.group.group_id)) |existing| {
            switch (existing.admissionConflict(desc.group) orelse return) {
                .local_node_id => return error.LocalNodeIdMismatch,
                .runtime_policy => return error.ReplicaRuntimePolicyMismatch,
            }
        }
    }

    pub fn replicaAdmissionConflict(
        self: *MultiRaft,
        desc: replica_mod.ReplicaDescriptor,
    ) ?group_mod.ReplicaAdmissionConflict {
        const existing = self.group(desc.group.group_id) orelse return null;
        return existing.admissionConflict(desc.group);
    }

    /// Reconstructs a replica from an already-durable catalog record. Restore
    /// must never rewrite that record: decoder-first releases may legitimately
    /// read a format that their predecessor-compatible writer cannot emit.
    pub fn restoreReplica(self: *MultiRaft, desc: replica_mod.ReplicaDescriptor) !replica_mod.EnsureReplicaResult {
        return try self.installDurableReplica(desc);
    }

    fn installReplicaDescriptor(self: *MultiRaft, desc: replica_mod.ReplicaDescriptor) !replica_mod.EnsureReplicaResult {
        var result: replica_mod.EnsureReplicaResult = .{};
        errdefer if (result.created) std.debug.assert(self.removeGroup(desc.group.group_id));

        if (self.group(desc.group.group_id)) |existing| {
            if (existing.localNodeId() != desc.group.local_node_id) return error.LocalNodeIdMismatch;
            if (self.isGroupQuiesced(desc.group.group_id)) {
                result.resumed = self.scheduler.resumeGroupOnActivity(desc.group.group_id);
                if (result.resumed) self.refreshMetricsTopology();
            }
        } else {
            try self.addGroup(desc.group);
            result.created = true;
            if (desc.recover_persisted_snapshot) {
                var snapshot = try desc.group.storage.snapshot(self.alloc);
                defer snapshot.deinit(self.alloc);
                // A custom provider may return shared storage ownership. Do
                // not attach this runtime's admission lifetime to that owner.
                if (snapshot.shared_data != null) {
                    const detached = try snapshot.cloneDetached(self.alloc);
                    snapshot.deinit(self.alloc);
                    snapshot = detached;
                }
                if (snapshot.metadata.index == 0 or snapshot.metadata.index <= desc.group.raft_config.applied)
                    return error.InvalidRecoverySnapshot;
                // Same ceiling as a live Ready, which quarantines above it.
                // Host queue room is not a precondition: a durable snapshot
                // must never stop the replica from restarting.
                if (snapshot.data.len > self.cfg.max_single_apply_ready_bytes) return error.SnapshotAdmissionBackpressure;
                const snapshot_bytes = snapshot.data.len;
                try self.reserveSnapshotBytes(snapshot_bytes);
                var admission_owned = true;
                errdefer if (admission_owned) self.releaseSnapshotBytes(snapshot_bytes);
                try snapshot.shareOwnedData(self.alloc, .{ .ptr = self, .release = releaseSnapshotBytesCallback });
                admission_owned = false;
                // RaftLog.init already accounts for the durable snapshot in
                // its log cursor, but native application may have crashed
                // before installation. Put recovery ahead of every later
                // apply/ReadState in this incarnation's ordinary retry queue.
                // Repeated admission of a live group must not enqueue it twice.
                // Like live admission, an empty queue always takes one
                // snapshot however large. Without room the snapshot waits
                // deferred, and the group stays paused so nothing applies
                // ahead of it, until the queue drains (promoteDeferredSnapshot).
                if (self.hasApplyCapacity(1, snapshot.data.len) or self.hostAdmitsOneReady()) {
                    try self.enqueueApply(desc.group.group_id, snapshot, &.{}, &.{}, snapshot.metadata.conf_state);
                } else {
                    // clone keeps the shared admission lifetime.
                    var owned = try snapshot.clone(self.alloc);
                    errdefer owned.deinit(self.alloc);
                    try self.deferred_snapshots.putNoClobber(self.alloc, desc.group.group_id, owned);
                    const grp = self.group(desc.group.group_id).?;
                    grp.raw_node.apply_paused = true;
                    self.apply_paused_groups.put(self.alloc, desc.group.group_id, {}) catch {};
                }
                // The state machine is at its configured applied index, which
                // may be zero for a fresh replica that crashed before its
                // first install. Raft's log already counts the snapshot.
                self.group(desc.group.group_id).?.completed_applied.store(desc.group.raft_config.applied, .release);
                self.refreshQueueMetrics();
            }
        }

        switch (desc.bootstrap) {
            .empty, .persisted => {},
            .fetch_snapshot => |bootstrap| {
                if (bootstrap.fetch_immediately) {
                    try self.fetchSnapshot(.{
                        .group_id = desc.group.group_id,
                        .from = bootstrap.from,
                        .term = bootstrap.term,
                        .locator = bootstrap.locator,
                    });
                    result.fetched_snapshot = true;
                }
            },
        }

        return result;
    }

    pub fn removeReplica(self: *MultiRaft, group_id: core.types.GroupId) !void {
        if (!self.groups.contains(group_id)) return error.UnknownGroup;
        // The catalog is the durable admission record. Remove it before local
        // teardown so a catalog I/O failure leaves the hosted replica intact and
        // visible to the next reconciliation pass.
        if (self.hooks.replica_catalog) |catalog| _ = try catalog.removeReplica(group_id);
        std.debug.assert(self.removeGroup(group_id));
        if (self.hooks.state_machine) |state_machine| state_machine.retireGroup(group_id);
        if (self.hooks.group_storage) |group_storage| group_storage.retireGroup(group_id);
    }

    /// Exact physical-retirement journals remove catalog discovery only after
    /// durable unlink. Stop this replica without changing that catalog proof.
    /// A canceled snapshot worker must finish before its root can be renamed.
    pub fn retireReplicaPreservingCatalog(self: *MultiRaft, group_id: core.types.GroupId) !void {
        const incarnation = self.group_incarnations.get(group_id) orelse return;
        if (self.snapshot_worker) |worker| {
            worker.retireGroup(group_id, incarnation);
            if (worker.isBuildingGroup(group_id, incarnation)) return error.ReplicaRetirementSnapshotBusy;
        }
        std.debug.assert(self.removeGroup(group_id));
        if (self.hooks.state_machine) |state_machine| state_machine.retireGroup(group_id);
        if (self.hooks.group_storage) |group_storage| group_storage.retireGroup(group_id);
    }

    pub fn restoreReplicasFromCatalog(self: *MultiRaft, alloc: std.mem.Allocator) !usize {
        const catalog = self.hooks.replica_catalog orelse return error.MissingReplicaCatalog;
        const factory = self.hooks.replica_factory orelse return error.MissingReplicaFactory;

        const records = try catalog.listReplicas(alloc);
        defer {
            for (records) |*record| record.deinit(alloc);
            alloc.free(records);
        }

        var restored: usize = 0;
        for (records) |*record| {
            if (self.groups.contains(record.group_id)) continue;
            const desc = try factory.instantiateReplica(record);
            const result = try self.restoreReplica(desc);
            if (result.created or result.resumed or result.fetched_snapshot) restored += 1;
        }
        self.metrics.restored_replicas += restored;
        return restored;
    }

    pub fn removeGroup(self: *MultiRaft, group_id: core.types.GroupId) bool {
        const incarnation = self.group_incarnations.get(group_id) orelse return false;
        const removed = self.groups.fetchRemove(group_id) orelse return false;
        if (self.pending_persistence.fetchRemove(group_id)) |entry| {
            var pending = entry.value;
            self.pending_persistence_bytes -= pending.bytes;
            self.refreshPersistenceAge();
            pending.deinit(self.alloc);
        }
        _ = self.group_incarnations.remove(group_id);
        self.removeSnapshotCandidate(group_id);
        if (self.snapshot_worker) |worker| worker.retireGroup(group_id, incarnation);
        if (self.snapshot_publish) |*result| {
            if (result.belongsTo(group_id, incarnation)) {
                result.deinit();
                self.snapshot_publish = null;
                self.snapshot_publish_retry_attempt = 0;
                self.snapshot_publish_retry_after_ns = 0;
            }
        }
        self.metrics.snapshot_compaction_candidates = self.snapshot_candidates.count();
        self.removePendingAppliesForGroup(group_id);
        if (self.deferred_snapshots.fetchRemove(group_id)) |entry| {
            var owned = entry.value;
            owned.deinit(self.alloc);
        }
        _ = self.apply_paused_groups.remove(group_id);
        self.cancelPendingSnapshotSubmissionsForGroup(group_id, incarnation);
        _ = self.recovery_permits.remove(.{ .group_id = group_id, .reason = .outbound_ready_too_large });
        _ = self.recovery_permits.remove(.{ .group_id = group_id, .reason = .apply_ready_too_large });
        _ = self.recovery_permits.remove(.{ .group_id = group_id, .reason = .persistence_ready_too_large });
        var grp = removed.value;
        grp.deinit();
        _ = self.scheduler.unregisterGroup(group_id);
        if (self.hooks.transport) |transport| {
            transport.unserveGroup(group_id) catch unreachable;
            self.metrics.transport_group_unserves += 1;
        }
        self.refreshMetricsTopology();
        self.refreshQueueMetrics();
        return true;
    }

    pub fn quiesceGroup(self: *MultiRaft, group_id: core.types.GroupId) !void {
        if (!self.groups.contains(group_id)) return error.UnknownGroup;
        try self.scheduler.quiesceGroup(group_id);
        self.refreshMetricsTopology();
    }

    pub fn resumeGroup(self: *MultiRaft, group_id: core.types.GroupId) !void {
        if (!self.groups.contains(group_id)) return error.UnknownGroup;
        if (self.scheduler.isHardQuarantined(group_id))
            return error.GroupHardQuarantined;
        _ = self.scheduler.resumeGroup(group_id);
        self.refreshMetricsTopology();
    }

    /// Explicitly acknowledge and retry a quarantined group after an operator
    /// has corrected the configured limit. The incident fence prevents a
    /// delayed retry from clearing a newer quarantine.
    pub fn resumeQuarantinedGroup(
        self: *MultiRaft,
        group_id: core.types.GroupId,
        options: ResumeQuarantineOptions,
    ) !void {
        self.metrics.quarantine_resume_attempts +|= 1;
        if (!self.groups.contains(group_id)) return error.UnknownGroup;
        const quarantine = self.scheduler.groupQuarantine(group_id) orelse return error.GroupNotQuarantined;
        if (quarantine.incident_id != options.expected_incident_id) {
            self.metrics.quarantine_resume_conflicts +|= 1;
            return error.QuarantineIncidentChanged;
        }
        const configured_limit = switch (quarantine.reason) {
            .outbound_ready_too_large => self.cfg.max_single_outbound_ready_bytes,
            .apply_ready_too_large => self.cfg.max_single_apply_ready_bytes,
            .persistence_ready_too_large => self.cfg.max_single_persistence_bytes,
        };
        if (options.new_limit_bytes) |new_limit| {
            if (new_limit < quarantine.observed_bytes or
                new_limit > self.cfg.max_quarantine_recovery_bytes)
                return error.InvalidQuarantineRecoveryLimit;
            try self.recovery_permits.put(self.alloc, .{
                .group_id = group_id,
                .reason = quarantine.reason,
            }, .{
                .incident_id = quarantine.incident_id,
                .observed_bytes = quarantine.observed_bytes,
                .allowance_bytes = new_limit,
                .expires_after_round = self.scheduler.round() +|
                    self.cfg.quarantine_recovery_permit_rounds,
            });
        } else if (configured_limit < quarantine.observed_bytes) {
            return error.QuarantineLimitStillExceeded;
        }
        _ = try self.scheduler.resumeQuarantinedGroup(group_id, options.expected_incident_id);
        self.metrics.quarantine_resume_successes +|= 1;
        self.refreshMetricsTopology();
    }

    fn recoveryPermitAllows(
        self: *MultiRaft,
        group_id: core.types.GroupId,
        reason: QuarantineReason,
        observed_bytes: usize,
    ) bool {
        const key = RecoveryPermitKey{ .group_id = group_id, .reason = reason };
        const permit = self.recovery_permits.get(key) orelse return false;
        if (self.scheduler.round() > permit.expires_after_round or
            permit.observed_bytes != observed_bytes or
            observed_bytes > permit.allowance_bytes)
        {
            _ = self.recovery_permits.remove(key);
            return false;
        }
        return true;
    }

    fn consumeRecoveryPermit(
        self: *MultiRaft,
        group_id: core.types.GroupId,
        reason: QuarantineReason,
    ) void {
        _ = self.recovery_permits.remove(.{ .group_id = group_id, .reason = reason });
    }

    pub fn listQuarantines(self: *const MultiRaft, alloc: std.mem.Allocator) ![]GroupQuarantineStatus {
        const statuses = try alloc.alloc(GroupQuarantineStatus, self.scheduler.quarantinedGroupCount());
        var initialized: usize = 0;
        var it = self.groups.keyIterator();
        while (it.next()) |group_id| {
            const quarantine = self.scheduler.groupQuarantine(group_id.*) orelse continue;
            const configured_limit = switch (quarantine.reason) {
                .outbound_ready_too_large => self.cfg.max_single_outbound_ready_bytes,
                .apply_ready_too_large => self.cfg.max_single_apply_ready_bytes,
                .persistence_ready_too_large => self.cfg.max_single_persistence_bytes,
            };
            statuses[initialized] = .{
                .group_id = group_id.*,
                .quarantine = quarantine,
                .current_limit = configured_limit,
                .max_recovery_bytes = self.cfg.max_quarantine_recovery_bytes,
                .can_resume = configured_limit >= quarantine.observed_bytes,
            };
            initialized += 1;
        }
        std.debug.assert(initialized == statuses.len);
        std.mem.sort(GroupQuarantineStatus, statuses, {}, struct {
            fn lessThan(_: void, lhs: GroupQuarantineStatus, rhs: GroupQuarantineStatus) bool {
                return lhs.group_id < rhs.group_id;
            }
        }.lessThan);
        return statuses;
    }

    pub fn isGroupQuiesced(self: *const MultiRaft, group_id: core.types.GroupId) bool {
        return self.scheduler.isQuiesced(group_id);
    }

    pub fn groupQuarantine(self: *const MultiRaft, group_id: core.types.GroupId) ?GroupQuarantine {
        return self.scheduler.groupQuarantine(group_id);
    }

    pub fn addPeer(self: *MultiRaft, group_id: core.types.GroupId, peer: transport_iface.PeerDescriptor) !void {
        if (!self.groups.contains(group_id)) return error.UnknownGroup;
        if (self.hooks.transport) |transport| {
            try transport.addPeer(group_id, peer);
            self.metrics.transport_peer_adds += 1;
        }
    }

    pub fn upsertPeer(self: *MultiRaft, group_id: core.types.GroupId, peer: transport_iface.PeerDescriptor) !void {
        if (!self.groups.contains(group_id)) return error.UnknownGroup;
        if (self.hooks.transport) |transport| {
            try transport.upsertPeer(group_id, peer);
            self.metrics.transport_peer_adds += 1;
        }
    }

    pub fn removePeer(self: *MultiRaft, group_id: core.types.GroupId, node_id: core.types.NodeId) !void {
        if (!self.groups.contains(group_id)) return error.UnknownGroup;
        if (self.hooks.transport) |transport| {
            try transport.removePeer(group_id, node_id);
            self.metrics.transport_peer_removes += 1;
        }
    }

    pub fn group(self: *MultiRaft, group_id: core.types.GroupId) ?*group_mod.Group {
        return self.groups.getPtr(group_id);
    }

    pub fn listGroupIds(self: *const MultiRaft, alloc: std.mem.Allocator) ![]core.types.GroupId {
        var out = try alloc.alloc(core.types.GroupId, self.groups.count());
        var i: usize = 0;
        var it = self.groups.keyIterator();
        while (it.next()) |group_id| : (i += 1) out[i] = group_id.*;
        std.sort.block(core.types.GroupId, out, {}, std.sort.asc(core.types.GroupId));
        return out;
    }

    pub fn tickGroup(self: *MultiRaft, group_id: core.types.GroupId) !void {
        const grp = self.group(group_id) orelse return error.UnknownGroup;
        if (self.pending_persistence.get(group_id)) |pending| {
            const hard = grp.status().hard;
            // A timeout cannot start another local election before this one
            // has durably recorded its term/vote and sent the retained vote
            // messages. Inbound traffic still progresses; established-term
            // leaders retain their heartbeat and quorum clocks.
            if (hard.current_term != pending.operation.durable_term or
                hard.voted_for != pending.operation.durable_vote) return;
        }
        grp.tick();
        if (grp.hasReady()) self.scheduler.noteReady(group_id);
    }

    pub fn tickBatch(self: *MultiRaft, alloc: std.mem.Allocator) ![]core.types.GroupId {
        return try self.scheduler.tickBatch(alloc);
    }

    pub fn virtualTimeMs(self: *const MultiRaft) u64 {
        return self.scheduler.nowMs();
    }

    pub fn virtualRound(self: *const MultiRaft) u64 {
        return self.scheduler.round();
    }

    pub fn tickAll(self: *MultiRaft) void {
        const count = self.groups.count();
        var i: usize = 0;
        while (i < count) : (i += 1) {
            const group_id = self.scheduler.nextTickGroup() orelse break;
            self.tickGroup(group_id) catch unreachable;
        }
    }

    pub fn runRound(self: *MultiRaft, max_tick_groups: usize, max_ready_steps: usize) !HostRound {
        const round_start_ns = clock.monotonicNs();
        const virtual_time = self.scheduler.advanceVirtualTime();
        var ticked_groups: usize = 0;
        const tick_limit = @min(max_tick_groups, self.scheduler.activeGroupCount());

        const tick_start_ns = clock.monotonicNs();
        while (ticked_groups < tick_limit) : (ticked_groups += 1) {
            const group_id = self.scheduler.nextTickGroup() orelse break;
            try self.tickGroup(group_id);
        }
        const tick_elapsed_ns = clock.elapsedSinceNs(tick_start_ns);

        var drain_diag = DrainReadyDiagnostics{};
        const drain_ready_start_ns = clock.monotonicNs();
        const ready_result = try self.drainReadyWithDiagnostics(max_ready_steps, &drain_diag);
        const drain_ready_elapsed_ns = clock.elapsedSinceNs(drain_ready_start_ns);

        var round: HostRound = .{
            .ticked_groups = ticked_groups,
            .processed_groups = ready_result.processed_groups,
            .processed_ready_steps = ready_result.processed_ready_steps,
            .virtual_round = virtual_time.round,
            .virtual_time_ms = virtual_time.now_ms,
            .tick_elapsed_ns = tick_elapsed_ns,
            .drain_ready_elapsed_ns = drain_ready_elapsed_ns,
            .drain_ready_scan_elapsed_ns = drain_diag.scan_elapsed_ns,
            .persist_batch_begin_elapsed_ns = drain_diag.persist_batch_begin_elapsed_ns,
            .persist_batch_finish_elapsed_ns = drain_diag.persist_batch_finish_elapsed_ns,
            .outbox_drain_elapsed_ns = drain_diag.outbox_drain_elapsed_ns,
            .apply_flush_elapsed_ns = drain_diag.apply_flush_elapsed_ns,
            .transport_flush_elapsed_ns = drain_diag.transport_flush_elapsed_ns,
            .slowest_ready_group = drain_diag.slowest_ready_group,
        };
        self.metrics.rounds += 1;
        self.metrics.virtual_round = virtual_time.round;
        self.metrics.virtual_time_ms = virtual_time.now_ms;
        self.metrics.ticked_groups += round.ticked_groups;
        self.metrics.processed_groups += round.processed_groups;
        const transport_advance_start_ns = clock.monotonicNs();
        if (self.hooks.transport) |transport| try transport.advanceTimeMs(virtual_time.now_ms);
        round.transport_advance_elapsed_ns = clock.elapsedSinceNs(transport_advance_start_ns);
        round.elapsed_ns = clock.elapsedSinceNs(round_start_ns);
        return round;
    }

    /// Drains work already made ready without advancing the Raft clock. This
    /// lets request paths help publish proposals while the runtime's cadence
    /// owner remains solely responsible for elections and heartbeats.
    pub fn runProgressRound(self: *MultiRaft, max_ready_steps: usize) !HostRound {
        const round_start_ns = clock.monotonicNs();
        var drain_diag = DrainReadyDiagnostics{};
        const drain_ready_start_ns = clock.monotonicNs();
        const ready_result = try self.drainReadyWithDiagnostics(max_ready_steps, &drain_diag);

        var round: HostRound = .{
            .processed_groups = ready_result.processed_groups,
            .processed_ready_steps = ready_result.processed_ready_steps,
            .virtual_round = self.scheduler.round(),
            .virtual_time_ms = self.scheduler.nowMs(),
            .drain_ready_elapsed_ns = clock.elapsedSinceNs(drain_ready_start_ns),
            .drain_ready_scan_elapsed_ns = drain_diag.scan_elapsed_ns,
            .persist_batch_begin_elapsed_ns = drain_diag.persist_batch_begin_elapsed_ns,
            .persist_batch_finish_elapsed_ns = drain_diag.persist_batch_finish_elapsed_ns,
            .outbox_drain_elapsed_ns = drain_diag.outbox_drain_elapsed_ns,
            .apply_flush_elapsed_ns = drain_diag.apply_flush_elapsed_ns,
            .transport_flush_elapsed_ns = drain_diag.transport_flush_elapsed_ns,
            .slowest_ready_group = drain_diag.slowest_ready_group,
        };
        self.metrics.processed_groups += round.processed_groups;
        round.elapsed_ns = clock.elapsedSinceNs(round_start_ns);
        return round;
    }

    pub fn metricsSnapshot(self: *const MultiRaft) HostMetrics {
        var snapshot = self.metrics;
        snapshot.pending_persistence_tasks = self.pending_persistence.count();
        snapshot.pending_persistence_bytes = self.pending_persistence_bytes;
        const oldest = self.oldest_pending_persistence_ns.load(.acquire);
        snapshot.pending_persistence_age_ms = if (oldest == 0) 0 else (clock.monotonicNs() -| oldest) / std.time.ns_per_ms;
        snapshot.pending_snapshot_bytes = self.pending_snapshot_bytes.load(.acquire);
        snapshot.snapshot_admission_denials = self.snapshot_admission_denials.load(.acquire);
        return snapshot;
    }

    /// Safe for lock-free health probes; these never inspect the host-owned map.
    pub fn persistenceIsStalled(self: *const MultiRaft, timeout_ns: u64) bool {
        return self.persistenceIsStalledAt(clock.monotonicNs(), timeout_ns);
    }

    pub fn persistenceIsStalledAt(self: *const MultiRaft, now_ns: u64, timeout_ns: u64) bool {
        const oldest = self.oldest_pending_persistence_ns.load(.acquire);
        return oldest != 0 and now_ns -| oldest >= timeout_ns;
    }

    fn refreshPersistenceAge(self: *MultiRaft) void {
        var oldest: u64 = 0;
        var it = self.pending_persistence.valueIterator();
        while (it.next()) |pending| {
            if (oldest == 0 or pending.started_ns < oldest) oldest = pending.started_ns;
        }
        self.oldest_pending_persistence_ns.store(oldest, .release);
    }

    pub fn stepWithDisposition(self: *MultiRaft, group_id: core.types.GroupId, msg: core.Message) !StepDisposition {
        if (try self.activityDisposition(group_id) == .quarantined) {
            self.metrics.quarantined_inbound_messages +|= 1;
            return .quarantined;
        }
        const grp = self.group(group_id) orelse return error.UnknownGroup;
        if ((msg.msg_type == .append_entries and msg.entries.len != 0 or msg.msg_type == .propose) and self.applyLagExceeded(grp)) {
            self.metrics.paused_apply_lag_drops +|= 1;
            return .applied;
        }
        // Forwarded reads (to a leader) and their responses (to a follower)
        // obey the same paused-group read limits as local requests; the
        // sender times out and retries.
        if ((msg.msg_type == .read_index or msg.msg_type == .read_index_response) and self.readBacklogFull(grp, msg.context.len)) {
            self.metrics.paused_apply_lag_drops +|= 1;
            return .applied;
        }
        try grp.step(msg);
        return .applied;
    }

    fn applyLagExceeded(self: *const MultiRaft, grp: *group_mod.Group) bool {
        if (!grp.raw_node.apply_paused) return false;
        const completed = grp.completedApplied();
        if (grp.raw_node.raft.log.lastIndex() -| completed > self.cfg.max_paused_apply_lag_entries) return true;
        // Bytes as well as entries: a few large entries can retain as much as
        // many small ones.
        return applyLagBytes(grp) > self.cfg.max_paused_apply_lag_bytes;
    }

    /// Bytes of every log entry after the completed-apply watermark. New
    /// entries are added incrementally; an apply or a truncation recomputes,
    /// bounded by the lag limits that stop the log from growing further.
    fn applyLagBytes(grp: *group_mod.Group) usize {
        const completed = grp.completedApplied();
        const last = grp.raw_node.raft.log.lastIndex();
        const cache = &grp.lag_cache;
        const log = &grp.raw_node.raft.log;
        // A higher-term leader can replace an uncommitted suffix at the same
        // indexes; the counted last entry then has a different term.
        const replaced = cache.valid and cache.last > completed and (log.term(cache.last) orelse 0) != cache.last_term;
        if (!cache.valid or cache.completed != completed or last < cache.last or replaced) {
            cache.* = .{ .completed = completed, .last = last, .last_term = log.term(last) orelse 0, .valid = true };
            if (last > completed) cache.bytes = core.types.entriesApproxEncodedSize(log.entriesFromMax(completed + 1, std.math.maxInt(usize)));
        } else if (last > cache.last) {
            cache.bytes +|= core.types.entriesApproxEncodedSize(log.entriesFromMax(cache.last + 1, std.math.maxInt(usize)));
            cache.last = last;
            cache.last_term = log.term(last) orelse 0;
        }
        return cache.bytes;
    }

    /// Whether a paused group already holds its limit of read requests.
    /// Requests still awaiting quorum count too: one acknowledgement can
    /// release all of them into read states at once. So does every ReadIndex
    /// request or response sitting in the outbound messages until transport
    /// takes it: our own, ones relayed to the leader for another follower, and
    /// answers owed to followers. Those come from running totals, so admission
    /// stays constant-time however long the stalled queue grows.
    fn readBacklogFull(self: *const MultiRaft, grp: *const group_mod.Group, new_context_len: usize) bool {
        if (!grp.raw_node.apply_paused) return false;
        const raft = &grp.raw_node.raft;
        const retained = raft.read_states.items;
        const awaiting = raft.pending_reads.items;
        var count = retained.len +| awaiting.len +| raft.queued_read_messages;
        var bytes: usize = raft.queued_read_message_bytes;
        for (retained) |read| bytes +|= 16 + read.request_ctx.len;
        for (awaiting) |read| bytes +|= 16 + read.context.len;
        if (count >= self.cfg.max_paused_read_states) return true;
        return bytes +| 16 +| new_context_len > self.cfg.max_paused_read_state_bytes;
    }

    fn admitProposal(self: *const MultiRaft, grp: *group_mod.Group) !void {
        if (self.applyLagExceeded(grp)) return error.ProposalDropped;
    }

    pub fn step(self: *MultiRaft, group_id: core.types.GroupId, msg: core.Message) !void {
        if (try self.stepWithDisposition(group_id, msg) == .quarantined)
            return error.GroupHardQuarantined;
    }

    pub fn campaignGroup(self: *MultiRaft, group_id: core.types.GroupId) !void {
        try self.resumeOnActivity(group_id);
        const grp = self.group(group_id) orelse return error.UnknownGroup;
        try grp.campaign();
    }

    pub fn transferLeader(self: *MultiRaft, group_id: core.types.GroupId, transferee: core.types.NodeId) !void {
        try self.resumeOnActivity(group_id);
        const grp = self.group(group_id) orelse return error.UnknownGroup;
        try grp.transferLeader(transferee);
    }

    pub fn forgetLeader(self: *MultiRaft, group_id: core.types.GroupId) !void {
        try self.resumeOnActivity(group_id);
        const grp = self.group(group_id) orelse return error.UnknownGroup;
        try grp.forgetLeader();
    }

    pub fn propose(self: *MultiRaft, group_id: core.types.GroupId, data: []const u8) !void {
        var accepted_index: ?core.types.Index = null;
        return try self.proposeWithReceipt(group_id, data, &accepted_index);
    }

    pub fn proposeWithReceipt(
        self: *MultiRaft,
        group_id: core.types.GroupId,
        data: []const u8,
        accepted_index: *?core.types.Index,
    ) !void {
        accepted_index.* = null;
        try self.resumeOnActivity(group_id);
        const grp = self.group(group_id) orelse return error.UnknownGroup;
        try self.admitProposal(grp);
        try grp.proposeWithReceipt(data, accepted_index);
    }

    pub fn proposeIdentifiedWithReceipt(self: *MultiRaft, group_id: core.types.GroupId, request_id: u128, data: []const u8, accepted_index: *?core.types.Index) !void {
        accepted_index.* = null;
        try self.resumeOnActivity(group_id);
        const grp = self.group(group_id) orelse return error.UnknownGroup;
        try self.admitProposal(grp);
        try grp.raw_node.proposeIdentifiedWithReceipt(request_id, data, accepted_index);
    }

    pub fn proposeBatchWithReceipt(
        self: *MultiRaft,
        group_id: core.types.GroupId,
        payloads: []const []const u8,
        accepted_first_index: *?core.types.Index,
        accepted_last_index: *?core.types.Index,
    ) !void {
        accepted_first_index.* = null;
        accepted_last_index.* = null;
        try self.resumeOnActivity(group_id);
        const grp = self.group(group_id) orelse return error.UnknownGroup;
        try self.admitProposal(grp);
        try grp.proposeBatchWithReceipt(
            payloads,
            accepted_first_index,
            accepted_last_index,
        );
    }

    pub fn prepareProposalReceiptTracking(self: *MultiRaft, group_id: core.types.GroupId) !void {
        const grp = self.group(group_id) orelse return error.UnknownGroup;
        try grp.prepareProposalReceiptTracking();
    }

    pub fn trackProposalReceipt(
        self: *MultiRaft,
        group_id: core.types.GroupId,
        term: core.types.Term,
        index: core.types.Index,
    ) !void {
        const grp = self.group(group_id) orelse return error.UnknownGroup;
        grp.trackProposalReceipt(term, index);
    }

    pub fn acquireProposalReceipt(
        self: *MultiRaft,
        group_id: core.types.GroupId,
        term: core.types.Term,
        index: core.types.Index,
    ) bool {
        const grp = self.group(group_id) orelse return false;
        return grp.acquireProposalReceipt(term, index);
    }

    pub fn releaseProposalReceipt(
        self: *MultiRaft,
        group_id: core.types.GroupId,
        term: core.types.Term,
        index: core.types.Index,
    ) void {
        const grp = self.group(group_id) orelse return;
        grp.releaseProposalReceipt(term, index);
    }

    pub fn termAtTrackedProposalReceipt(
        self: *MultiRaft,
        group_id: core.types.GroupId,
        term: core.types.Term,
        index: core.types.Index,
    ) !core.types.Term {
        const grp = self.group(group_id) orelse return error.UnknownGroup;
        return try grp.termAtTrackedProposalReceipt(term, index);
    }

    /// Raft status with `applied_index` capped at what the state machine has
    /// completed. Synchronous groups advance their log as soon as committed
    /// entries are queued, and a recovered snapshot advances it before its
    /// install, so retained work would otherwise be reported as applied to
    /// store status and relocation readiness. The watermark is a per-group
    /// atomic: this is constant time and never touches the apply queue.
    pub fn groupStatus(self: *const MultiRaft, group_id: core.types.GroupId) ?core.Status {
        const grp = self.groups.getPtr(group_id) orelse return null;
        var status = grp.status();
        status.applied_index = @min(status.applied_index, grp.completedApplied());
        return status;
    }

    pub fn readIndex(self: *MultiRaft, group_id: core.types.GroupId, request_ctx: []const u8) !void {
        try self.resumeOnActivity(group_id);
        const grp = self.group(group_id) orelse return error.UnknownGroup;
        if (self.readBacklogFull(grp, request_ctx.len)) return error.ReadUnavailable;
        try grp.readIndex(request_ctx);
    }

    pub fn fetchSnapshot(self: *MultiRaft, req: snapshot_transport_iface.SnapshotFetchRequest) !void {
        try self.resumeOnActivity(req.group_id);
        const snapshot_transport = self.hooks.snapshot_transport orelse return error.MissingSnapshotTransport;
        try snapshot_transport.fetchSnapshot(req, self.snapshotReceiver());
    }

    /// Reserves the process-wide snapshot ownership budget before an external
    /// ingress path materializes a live payload.
    pub fn admitInboundSnapshot(
        self: *MultiRaft,
        group_id: core.types.GroupId,
        to: core.types.NodeId,
        data_len: usize,
    ) !void {
        const grp = self.group(group_id) orelse return error.UnknownGroup;
        if (to != grp.localNodeId()) return error.SnapshotUploadTargetMismatch;
        try self.reserveSnapshotBytes(data_len);
    }

    pub fn cancelSnapshotAdmission(self: *MultiRaft, data_len: usize) void {
        self.releaseSnapshotBytes(data_len);
    }

    pub fn attachSnapshotAdmission(self: *MultiRaft, snapshot: *core.types.Snapshot) !void {
        try snapshot.shareOwnedData(self.alloc, .{
            .ptr = self,
            .release = releaseSnapshotBytesCallback,
        });
    }

    pub fn proposeConfChange(self: *MultiRaft, group_id: core.types.GroupId, conf_change: core.ConfChange) !void {
        try self.resumeOnActivity(group_id);
        const grp = self.group(group_id) orelse return error.UnknownGroup;
        try grp.proposeConfChange(conf_change);
    }

    pub fn proposeConfChangeV2(self: *MultiRaft, group_id: core.types.GroupId, conf_change: core.ConfChangeV2) !void {
        try self.resumeOnActivity(group_id);
        const grp = self.group(group_id) orelse return error.UnknownGroup;
        try grp.proposeConfChangeV2(conf_change);
    }

    pub fn readyGroupIds(self: *MultiRaft, alloc: std.mem.Allocator, max_groups: usize) ![]core.types.GroupId {
        var out = std.ArrayListUnmanaged(core.types.GroupId).empty;
        errdefer out.deinit(alloc);

        var it = self.groups.iterator();
        while (it.next()) |entry| {
            if (out.items.len >= max_groups) break;
            if (self.scheduler.isQuiesced(entry.key_ptr.*)) continue;
            if (!entry.value_ptr.hasReady() and !self.pending_persistence.contains(entry.key_ptr.*)) continue;
            try out.append(alloc, entry.key_ptr.*);
        }

        return try out.toOwnedSlice(alloc);
    }

    pub fn processReady(self: *MultiRaft, group_id: core.types.GroupId) !bool {
        var outbox = TransportOutbox{};
        defer outbox.deinit(self.alloc);
        // The single-group path must remain allocation-free until Ready passes
        // admission (backpressure tests deliberately install a failing
        // allocator). Back this one-element quarantine sink with stack memory.
        var oversized_ready_group_buf: [1]OversizedReadyGroup = undefined;
        var oversized_ready_groups = std.ArrayListUnmanaged(OversizedReadyGroup){
            .items = oversized_ready_group_buf[0..0],
            .capacity = oversized_ready_group_buf.len,
            .pointer_stability = .{},
        };
        const batch = if (self.hooks.disk_batcher) |disk_batcher| try disk_batcher.beginBatch() else null;
        if (batch != null) self.metrics.persist_batches += 1;
        defer if (batch) |persist_batch| persist_batch.finish() catch unreachable;
        const processed = try self.processReadyIntoOutbox(
            group_id,
            &outbox,
            batch,
            false,
            false,
            null,
            &oversized_ready_groups,
        );
        var oversized_quarantine_cursor: usize = 0;
        self.quiesceOversizedReadyGroups(
            oversized_ready_groups.items,
            &oversized_quarantine_cursor,
        );
        try outbox.drainInto(self.alloc, &self.pending_outbox);
        try self.flushPendingApply();
        try self.flushPendingTransport();
        self.refreshQueueMetrics();
        return processed;
    }

    pub fn drainReady(self: *MultiRaft, max_ready_steps: usize) !DrainReadyResult {
        return try self.drainReadyWithDiagnostics(max_ready_steps, null);
    }

    fn drainReadyWithDiagnostics(
        self: *MultiRaft,
        max_ready_steps: usize,
        diagnostics: ?*DrainReadyDiagnostics,
    ) !DrainReadyResult {
        var result = DrainReadyResult{};
        var outbox = TransportOutbox{};
        defer outbox.deinit(self.alloc);
        const persist_batch_begin_start_ns = if (diagnostics != null) clock.monotonicNs() else 0;
        const batch = if (self.hooks.disk_batcher) |disk_batcher| try disk_batcher.beginBatch() else null;
        if (diagnostics) |diag| diag.persist_batch_begin_elapsed_ns = clock.elapsedSinceNs(persist_batch_begin_start_ns);
        if (batch != null) self.metrics.persist_batches += 1;
        var batch_finish_attempted = false;
        errdefer if (!batch_finish_attempted) {
            if (batch) |persist_batch| persist_batch.finish() catch unreachable;
        };

        var fair_attempts: usize = 0;
        const scan_limit = self.groups.count();
        self.oversized_ready_scratch.clearRetainingCapacity();
        std.debug.assert(self.oversized_ready_scratch.capacity >= scan_limit);
        const oversized_ready_groups = &self.oversized_ready_scratch;
        var oversized_quarantine_cursor: usize = 0;
        const scan_start_ns = if (diagnostics != null) clock.monotonicNs() else 0;
        {
            var ready_pass = self.scheduler.beginReadyPass(.fair);
            defer self.scheduler.finishReadyPass(&ready_pass);
            while (fair_attempts < scan_limit) : (fair_attempts += 1) {
                if (result.processed_ready_steps >= max_ready_steps) break;
                const group_id = self.scheduler.nextReadyGroup(&ready_pass) orelse break;
                if (try self.processReadyCandidate(group_id, &outbox, batch, diagnostics, oversized_ready_groups)) {
                    result.processed_groups += 1;
                    result.processed_ready_steps += 1;
                }
            }
        }
        self.quiesceOversizedReadyGroups(
            oversized_ready_groups.items,
            &oversized_quarantine_cursor,
        );

        // If budget remains, every group received one fair opportunity above.
        // Spend that budget only on hints produced while useful work advanced.
        // A no-progress pass stops retries so backpressure cannot busy-spin.
        var continuation_attempts: usize = 0;
        const continuation_attempt_limit = max_ready_steps - result.processed_ready_steps;
        while (result.processed_ready_steps > 0 and
            result.processed_ready_steps < max_ready_steps and
            continuation_attempts < continuation_attempt_limit and
            self.scheduler.hasQueuedContinuation())
        {
            var attempted_this_pass: usize = 0;
            var progressed_this_pass: usize = 0;
            {
                var ready_pass = self.scheduler.beginReadyPass(.continuation);
                defer self.scheduler.finishReadyPass(&ready_pass);
                while (result.processed_ready_steps < max_ready_steps and
                    continuation_attempts < continuation_attempt_limit)
                {
                    const group_id = self.scheduler.nextReadyGroup(&ready_pass) orelse break;
                    continuation_attempts += 1;
                    attempted_this_pass += 1;
                    if (try self.processReadyCandidate(group_id, &outbox, batch, diagnostics, oversized_ready_groups)) {
                        result.processed_ready_steps += 1;
                        progressed_this_pass += 1;
                    }
                }
            }
            self.quiesceOversizedReadyGroups(
                oversized_ready_groups.items,
                &oversized_quarantine_cursor,
            );
            if (attempted_this_pass == 0 or progressed_this_pass == 0) break;
        }
        if (diagnostics) |diag| diag.scan_elapsed_ns = clock.elapsedSinceNs(scan_start_ns);

        const outbox_drain_start_ns = if (diagnostics != null) clock.monotonicNs() else 0;
        try outbox.drainInto(self.alloc, &self.pending_outbox);
        if (diagnostics) |diag| diag.outbox_drain_elapsed_ns = clock.elapsedSinceNs(outbox_drain_start_ns);
        const apply_flush_start_ns = if (diagnostics != null) clock.monotonicNs() else 0;
        try self.flushPendingApply();
        if (diagnostics) |diag| diag.apply_flush_elapsed_ns = clock.elapsedSinceNs(apply_flush_start_ns);
        const transport_flush_start_ns = if (diagnostics != null) clock.monotonicNs() else 0;
        try self.flushPendingTransport();
        if (diagnostics) |diag| diag.transport_flush_elapsed_ns = clock.elapsedSinceNs(transport_flush_start_ns);
        if (batch) |persist_batch| {
            const persist_batch_finish_start_ns = if (diagnostics != null) clock.monotonicNs() else 0;
            batch_finish_attempted = true;
            persist_batch.finish() catch |err| {
                if (diagnostics) |diag| diag.persist_batch_finish_elapsed_ns = clock.elapsedSinceNs(persist_batch_finish_start_ns);
                return err;
            };
            if (diagnostics) |diag| diag.persist_batch_finish_elapsed_ns = clock.elapsedSinceNs(persist_batch_finish_start_ns);
        }
        self.refreshQueueMetrics();
        return result;
    }

    fn quiesceOversizedReadyGroups(
        self: *MultiRaft,
        groups: []const OversizedReadyGroup,
        cursor: *usize,
    ) void {
        var changed = false;
        while (cursor.* < groups.len) : (cursor.* += 1) {
            const oversized = groups[cursor.*];
            self.scheduler.quarantineGroup(
                oversized.group_id,
                oversized.reason,
                oversized.observed_bytes,
                oversized.configured_limit,
            ) catch |err| {
                std.log.err(
                    "failed to quarantine oversized Ready group_id={d} err={s}",
                    .{ oversized.group_id, @errorName(err) },
                );
                self.scheduler.deferReady(oversized.group_id);
                continue;
            };
            changed = true;
        }
        if (changed) self.refreshMetricsTopology();
    }

    fn processReadyCandidate(
        self: *MultiRaft,
        group_id: core.types.GroupId,
        outbox: *TransportOutbox,
        persist_batch: ?storage_iface.PersistBatch,
        diagnostics: ?*DrainReadyDiagnostics,
        oversized_ready_groups: *std.ArrayListUnmanaged(OversizedReadyGroup),
    ) !bool {
        if (diagnostics) |diag| {
            var ready_diag = ReadyGroupDiagnostics{ .group_id = group_id };
            const ready_start_ns = clock.monotonicNs();
            const processed = try self.processReadyIntoOutbox(
                group_id,
                outbox,
                persist_batch,
                false,
                false,
                &ready_diag,
                oversized_ready_groups,
            );
            ready_diag.elapsed_ns = clock.elapsedSinceNs(ready_start_ns);
            ready_diag.processed = processed;
            if (ready_diag.elapsed_ns > diag.slowest_ready_group.elapsed_ns) {
                diag.slowest_ready_group = ready_diag;
            }
            return processed;
        }
        return try self.processReadyIntoOutbox(
            group_id,
            outbox,
            persist_batch,
            false,
            false,
            null,
            oversized_ready_groups,
        );
    }

    fn processReadyIntoOutbox(
        self: *MultiRaft,
        group_id: core.types.GroupId,
        outbox: *TransportOutbox,
        persist_batch: ?storage_iface.PersistBatch,
        flush_transport: bool,
        flush_apply_queue: bool,
        diagnostics: ?*ReadyGroupDiagnostics,
        oversized_ready_groups: *std.ArrayListUnmanaged(OversizedReadyGroup),
    ) !bool {
        const grp = self.group(group_id) orelse return error.UnknownGroup;
        if (self.pending_persistence.getPtr(group_id)) |pending| {
            if (pending.failure) |err| return err;
            if (pending.operation.isComplete()) {
                const pressure = summarizeReady(group_id, grp.localNodeId(), pending.ready);
                const outbound_admitted = self.hasOutboundCapacity(outbox.len() +| pressure.message_count, outbox.approxBytes() +| pressure.message_bytes) or
                    (self.pending_outbox.isEmpty() and outbox.isEmpty() and pressure.message_count <= self.cfg.max_pending_outbound_messages);
                // Completed persistence is never held behind application: a
                // new term or vote must publish. Capacity for this Ready's
                // apply work was judged against its largest possible slice
                // when it was prepared (see refreshApplyPause); at most
                // max_pending_persistence_tasks Readies overshoot that way.
                if (outbound_admitted) {
                    pending.operation.complete() catch |err| {
                        pending.failure = err;
                        return err;
                    };
                    if (pending.kind == .ready) self.handleAsyncReady(group_id, grp, pending.ready, pending.ready.messages, outbox, false, diagnostics) catch |err| {
                        pending.failure = err;
                        return err;
                    };
                    if (pending.kind == .snapshot) {
                        const completed = &self.snapshot_publish.?.success;
                        try grp.compactAppliedLogTo(completed.compact_index);
                        self.metrics.snapshot_compaction_completions += 1;
                        self.metrics.snapshot_compaction_bytes += @intCast(completed.payload.len());
                        self.metrics.snapshot_compaction_build_ns += completed.build_ns;
                    }
                    const entry = self.pending_persistence.fetchRemove(group_id).?;
                    var completed = entry.value;
                    const published_snapshot = completed.kind == .snapshot;
                    self.pending_persistence_bytes -= completed.bytes;
                    self.refreshPersistenceAge();
                    completed.deinit(self.alloc);
                    if (published_snapshot) self.clearSnapshotPublish(&self.snapshot_publish.?);
                    self.scheduler.completeReady(group_id, true);
                    return true;
                }
            }
            // Completed I/O can still wait for apply/transport capacity. Keep
            // durability-independent heartbeats live in both waiting states.
            const heartbeat_messages = self.cfg.max_pending_outbound_messages -| self.pending_outbox.len() -| outbox.len();
            const heartbeat_bytes = if (self.pending_outbox.isEmpty() and outbox.isEmpty())
                @max(self.cfg.max_pending_outbound_bytes, self.cfg.max_single_outbound_ready_bytes)
            else
                self.cfg.max_pending_outbound_bytes -| self.pending_outbox.approxBytes() -| outbox.approxBytes();
            const heartbeats = try grp.raw_node.takeDurabilityIndependentControl(self.alloc, pending.operation.durable_term, pending.operation.durable_index, pending.kind != .ready, heartbeat_messages, heartbeat_bytes);
            defer core.message.freeMessages(self.alloc, heartbeats);
            try outbox.appendMessages(self.alloc, group_id, pending.incarnation, heartbeats);
            var reads_progressed = false;
            if (pending.kind != .ready and !grp.raw_node.apply_paused and grp.raw_node.raft.read_states.items.len != 0 and
                self.hasApplyCapacity(1, 0) and self.groupHasApplyCapacity(group_id))
            {
                // No quarantine on this path: size the prefix to the host's
                // remaining apply budget and the hard per-Ready ceiling.
                grp.raw_node.max_ready_apply_bytes = @min(self.cfg.max_single_apply_ready_bytes, self.cfg.max_pending_apply_bytes -| self.pending_apply_bytes);
                const reads = try grp.raw_node.takeDurableReadStates(self.alloc, pending.operation.durable_index);
                defer {
                    for (reads) |*read| read.deinit(self.alloc);
                    self.alloc.free(reads);
                }
                if (reads.len != 0) {
                    try self.enqueueApply(group_id, null, &.{}, reads, grp.status().conf_state);
                    reads_progressed = true;
                }
            }
            self.scheduler.deferReady(group_id);
            return heartbeats.len != 0 or reads_progressed;
        }
        if (grp.asyncStorageWrites() and persist_batch == null and self.pending_persistence.count() < self.cfg.max_pending_persistence_tasks) {
            if (self.hooks.group_storage) |storage| if (storage.vtable.begin_maintenance) |begin| {
                var admission = self.persistenceAdmission(group_id);
                if (try begin(storage.ptr, group_id, &admission, self.persistence_wake)) |operation| {
                    self.consumeRecoveryPermit(group_id, .persistence_ready_too_large);
                    self.retainMaintenance(group_id, operation, .maintenance);
                    return true;
                }
                if (admission.observed_bytes > admission.max_bytes) {
                    if (self.pending_persistence.count() == 0) oversized_ready_groups.appendAssumeCapacity(.{ .group_id = group_id, .reason = .persistence_ready_too_large, .observed_bytes = admission.observed_bytes, .configured_limit = self.cfg.max_single_persistence_bytes });
                    self.scheduler.deferReady(group_id);
                    return false;
                }
            };
        }
        // Decide before hasReady: a stale pause would hide committed work.
        self.promoteDeferredSnapshot(group_id);
        const group_apply_full = self.refreshApplyPause(group_id, grp);
        // Count one denial per visit that leaves application waiting.
        if (grp.raw_node.apply_paused and (grp.raw_node.hasPendingApplication() or self.deferred_snapshots.contains(group_id))) {
            if (group_apply_full) self.metrics.blocked_group_apply_denials += 1 else self.metrics.apply_queue_denials += 1;
            if (diagnostics) |diag| diag.denied_by_apply_capacity = true;
        }
        if (!grp.hasReady()) {
            self.scheduler.completeReady(group_id, false);
            return false;
        }

        const ready_build_start_ns = if (diagnostics != null) clock.monotonicNs() else 0;
        // Superseded responses and probes retained from a deferred Ready must
        // not count against this Ready's admission ceilings.
        grp.raw_node.coalesceRetainedResponses();
        grp.raw_node.max_ready_apply_bytes = self.cfg.max_single_apply_ready_bytes;
        // Carry only as many Raft messages as the outbound queue has room for;
        // the rest drain in later Readies. With no room at all, the ordinary
        // transport denial below applies.
        const outbound_room = self.cfg.max_pending_outbound_messages -| self.pending_outbox.len() -| outbox.len();
        grp.raw_node.max_ready_messages = if (outbound_room == 0) std.math.maxInt(usize) else outbound_room;
        var ready = grp.raw_node.prepareReady();
        if (diagnostics) |diag| diag.ready_build_elapsed_ns = clock.elapsedSinceNs(ready_build_start_ns);
        if (ready.isEmpty()) {
            self.scheduler.completeReady(group_id, false);
            return false;
        }

        const ready_pressure = summarizeReady(group_id, grp.localNodeId(), ready);
        const async_storage_writes = grp.asyncStorageWrites();
        const persistence_bytes = ownedMessageBytes(ready.messages) +| (3 *| ready_pressure.unstable_entry_bytes) +| ready_pressure.committed_entry_bytes +| approxReadStatesSize(ready.read_states) +| (if (ready.snapshot) |snapshot| if (snapshot.shared_data == null) 2 *| snapshot.data.len else 0 else 0) +| 1024;
        const has_async_persistence = async_storage_writes and persist_batch == null and
            self.hooks.group_storage != null and self.hooks.group_storage.?.vtable.begin_ready != null;
        const persistence_recovery_permit = has_async_persistence and
            persistence_bytes > self.cfg.max_single_persistence_bytes and
            self.recoveryPermitAllows(group_id, .persistence_ready_too_large, persistence_bytes);
        if (has_async_persistence and ready.requiresPersistence() and
            persistence_bytes > self.cfg.max_single_persistence_bytes and !persistence_recovery_permit)
        {
            oversized_ready_groups.appendAssumeCapacity(.{
                .group_id = group_id,
                .reason = .persistence_ready_too_large,
                .observed_bytes = persistence_bytes,
                .configured_limit = self.cfg.max_single_persistence_bytes,
            });
            return false;
        }
        if (has_async_persistence and ready.requiresPersistence() and
            (self.pending_persistence.count() >= self.cfg.max_pending_persistence_tasks or
                (self.pending_persistence.count() != 0 and
                    persistence_bytes > self.cfg.max_pending_persistence_bytes -| self.pending_persistence_bytes)))
        {
            self.scheduler.deferReady(group_id);
            return false;
        }
        if (diagnostics) |diag| {
            diag.message_count = ready_pressure.message_count;
            diag.message_bytes = ready_pressure.message_bytes;
            diag.committed_entries = ready_pressure.committed_entries;
            diag.committed_entry_bytes = ready_pressure.committed_entry_bytes;
            diag.unstable_entries = ready_pressure.unstable_entries;
            diag.unstable_entry_bytes = ready_pressure.unstable_entry_bytes;
            diag.read_states = ready.read_states.len;
            diag.has_snapshot = ready_pressure.has_snapshot;
            diag.snapshot_bytes = ready_pressure.snapshot_bytes;
            diag.async_storage_writes = async_storage_writes;
        }

        if (self.hooks.backpressure) |backpressure| {
            const backpressure_start_ns = if (diagnostics != null) clock.monotonicNs() else 0;
            const allowed = backpressure.allowReady(ready_pressure);
            if (diagnostics) |diag| diag.backpressure_elapsed_ns = clock.elapsedSinceNs(backpressure_start_ns);
            if (!allowed) {
                if (diagnostics) |diag| diag.denied_by_backpressure = true;
                self.metrics.backpressure_denials += 1;
                self.scheduler.deferReady(group_id);
                return false;
            }
        }

        const capacity_check_start_ns = if (diagnostics != null) clock.monotonicNs() else 0;
        const apply_ready_bytes = ready_pressure.snapshot_bytes +|
            ready_pressure.committed_entry_bytes +|
            approxReadStatesSize(ready.read_states);
        const outbound_capacity_available = self.hasOutboundCapacity(
            outbox.len() +| ready_pressure.message_count,
            outbox.approxBytes() +| ready_pressure.message_bytes,
        );
        const outbound_recovery_permit = ready_pressure.message_bytes >
            self.cfg.max_single_outbound_ready_bytes and self.recoveryPermitAllows(
            group_id,
            .outbound_ready_too_large,
            ready_pressure.message_bytes,
        );
        // A byte ceiling must bound backlog, not make a single bounded Ready
        // impossible forever. When both queues are empty, admit one oversized
        // Ready so Raft can make progress; subsequent groups remain gated until
        // it drains. Message-count limits stay hard to cap fan-out allocations.
        const outbound_single_ready_progress =
            self.pending_outbox.isEmpty() and
            outbox.isEmpty() and
            ready_pressure.message_count <= self.cfg.max_pending_outbound_messages and
            (ready_pressure.message_bytes <= self.cfg.max_single_outbound_ready_bytes or
                outbound_recovery_permit);
        if (ready_pressure.message_bytes > self.cfg.max_single_outbound_ready_bytes and
            !outbound_recovery_permit)
        {
            if (diagnostics) |diag| {
                diag.capacity_check_elapsed_ns = clock.elapsedSinceNs(capacity_check_start_ns);
                diag.rejected_oversized_outbound_ready = true;
            }
            self.metrics.oversized_outbound_ready_rejections += 1;
            std.log.warn(
                "raft Ready exceeds hard outbound ceiling; quarantining group group_id={d} message_bytes={d} max_bytes={d}",
                .{ group_id, ready_pressure.message_bytes, self.cfg.max_single_outbound_ready_bytes },
            );
            // This is a group-local invariant violation. Returning from the
            // middle of a multi-group drain would discard the local outbox
            // for Ready batches already persisted and advanced earlier in the
            // pass. Quarantine only the offending group and let the batch
            // flush normally; metrics and quiesced status retain the operator
            // signal without starving healthy groups or log-spinning.
            oversized_ready_groups.appendAssumeCapacity(.{
                .group_id = group_id,
                .reason = .outbound_ready_too_large,
                .observed_bytes = ready_pressure.message_bytes,
                .configured_limit = self.cfg.max_single_outbound_ready_bytes,
            });
            return false;
        }
        if (!outbound_capacity_available and !outbound_single_ready_progress) {
            if (diagnostics) |diag| {
                diag.capacity_check_elapsed_ns = clock.elapsedSinceNs(capacity_check_start_ns);
                diag.denied_by_transport_capacity = true;
            }
            self.metrics.transport_queue_denials += 1;
            // A deferred Ready keeps accumulating responses; collapse the
            // superseded ones so it can fit once the outbox drains.
            grp.raw_node.coalesceRetainedResponses();
            self.scheduler.deferReady(group_id);
            return false;
        }
        const apply_recovery_permit = apply_ready_bytes >
            self.cfg.max_single_apply_ready_bytes and self.recoveryPermitAllows(
            group_id,
            .apply_ready_too_large,
            apply_ready_bytes,
        );
        if (apply_ready_bytes > self.cfg.max_single_apply_ready_bytes and
            !apply_recovery_permit)
        {
            if (diagnostics) |diag| {
                diag.capacity_check_elapsed_ns = clock.elapsedSinceNs(capacity_check_start_ns);
                diag.rejected_oversized_apply_ready = true;
            }
            self.metrics.oversized_apply_ready_rejections += 1;
            std.log.warn(
                "raft Ready exceeds hard apply ceiling; quarantining group group_id={d} apply_bytes={d} max_bytes={d} snapshot_bytes={d}",
                .{ group_id, apply_ready_bytes, self.cfg.max_single_apply_ready_bytes, ready_pressure.snapshot_bytes },
            );
            oversized_ready_groups.appendAssumeCapacity(.{
                .group_id = group_id,
                .reason = .apply_ready_too_large,
                .observed_bytes = apply_ready_bytes,
                .configured_limit = self.cfg.max_single_apply_ready_bytes,
            });
            return false;
        }
        if (diagnostics) |diag| diag.capacity_check_elapsed_ns = clock.elapsedSinceNs(capacity_check_start_ns);

        var recovery_attempt = ReadyRecoveryAttempt{
            .host = self,
            .group_id = group_id,
            .outbound = outbound_recovery_permit,
            .apply = apply_recovery_permit,
            .persistence = persistence_recovery_permit,
        };

        const snapshot_throttle_start_ns = if (diagnostics != null) clock.monotonicNs() else 0;
        const snapshot_started = blk: {
            if (ready.snapshot == null) break :blk false;
            if (self.hooks.snapshot_throttle) |throttle| {
                if (!throttle.beginSnapshot(group_id)) {
                    if (diagnostics) |diag| {
                        diag.snapshot_throttle_elapsed_ns = clock.elapsedSinceNs(snapshot_throttle_start_ns);
                        diag.denied_by_snapshot_throttle = true;
                    }
                    self.metrics.snapshot_throttle_denials += 1;
                    self.scheduler.deferReady(group_id);
                    return false;
                }
                break :blk true;
            }
            break :blk false;
        };
        if (diagnostics) |diag| diag.snapshot_throttle_elapsed_ns = clock.elapsedSinceNs(snapshot_throttle_start_ns);
        defer if (snapshot_started) {
            self.hooks.snapshot_throttle.?.endSnapshot(group_id);
        };

        // Applying a committed configuration change mutates Raft progress and
        // can reallocate the node's aliased message buffer. Async handling also
        // steps local messages. Delay the ownership copy until all admission
        // gates accept this Ready so deferred work has zero clone churn.
        const clone_messages_start_ns = if (diagnostics != null) clock.monotonicNs() else 0;
        var owned_ready_messages: ?[]core.Message = null;
        defer if (owned_ready_messages) |messages| core.message.freeMessages(self.alloc, messages);
        var retained_ready: ?core.Ready = if (has_async_persistence) try ready.clone(self.alloc) else null;
        defer if (retained_ready) |*retained| retained.deinit(self.alloc);
        if (retained_ready) |retained| ready = retained;
        const ready_messages = if (!has_async_persistence and (async_storage_writes or containsConfChange(ready.committed_entries))) blk: {
            owned_ready_messages = try core.message.cloneMessages(self.alloc, ready.messages);
            break :blk owned_ready_messages.?;
        } else ready.messages;
        if (diagnostics) |diag| diag.clone_messages_elapsed_ns = clock.elapsedSinceNs(clone_messages_start_ns);

        // A recovery permit authorizes exactly one processing attempt for the
        // retained Ready, not one successful attempt. Everything before this
        // point is allocation/admission preflight and leaves the Ready wholly
        // untouched. Configuration application, persistence, async local
        // responses, and advance below can each cross an irreversible boundary
        // before returning an error, so consume the incident permit before the
        // first of them. A transient failure consequently re-quarantines the
        // still-oversized Ready and requires an explicit, newly fenced retry
        // instead of silently reusing an old operator authorization.
        recovery_attempt.crossIrreversibleBoundary();

        if (try grp.applyCommittedConfChanges(ready.committed_entries)) {
            ready.conf_state = grp.status().conf_state;
            if (retained_ready) |*retained| {
                const conf = try ready.conf_state.?.clone(self.alloc);
                if (retained.conf_state) |*previous| previous.deinit(self.alloc);
                retained.conf_state = conf;
                ready.conf_state = conf;
            }
        }

        const persist_ready_start_ns = if (diagnostics != null) clock.monotonicNs() else 0;
        if (async_storage_writes and ready.requiresPersistence() and persist_batch == null) {
            if (self.hooks.group_storage) |storage| {
                if (storage.vtable.begin_ready) |begin| {
                    if (try begin(storage.ptr, group_id, ready, self.persistence_wake)) |operation| {
                        grp.raw_node.acceptPreparedReady(ready);
                        self.pending_persistence.putAssumeCapacity(group_id, .{
                            .operation = operation,
                            .ready = retained_ready.?,
                            .incarnation = self.group_incarnations.get(group_id).?,
                            .bytes = persistence_bytes,
                            .started_ns = @max(1, clock.monotonicNs()),
                        });
                        self.refreshPersistenceAge();
                        retained_ready = null;
                        self.pending_persistence_bytes += persistence_bytes;
                        self.scheduler.deferReady(group_id);
                        return true;
                    }
                }
            }
        }
        grp.raw_node.acceptPreparedReady(ready);
        if (ready.requiresPersistence()) {
            if (persist_batch) |batch| {
                if (diagnostics) |diag| diag.persist_ready_detail.used_batch = true;
                try batch.persistReadyWithDiagnostics(
                    group_id,
                    ready,
                    if (diagnostics) |diag| &diag.persist_ready_detail else null,
                );
            } else if (self.hooks.group_storage) |storage| {
                if (diagnostics) |diag| diag.persist_ready_detail.used_group_storage = true;
                try storage.persistReadyWithDiagnostics(
                    group_id,
                    ready,
                    if (diagnostics) |diag| &diag.persist_ready_detail else null,
                );
            }
        } else {
            if (diagnostics) |diag| diag.persist_ready_detail.skipped_no_durable_state = true;
        }
        if (diagnostics) |diag| diag.persist_ready_elapsed_ns = clock.elapsedSinceNs(persist_ready_start_ns);

        if (async_storage_writes) {
            const async_ready_start_ns = if (diagnostics != null) clock.monotonicNs() else 0;
            try self.handleAsyncReady(group_id, grp, ready, ready_messages, outbox, flush_apply_queue, diagnostics);
            if (diagnostics) |diag| diag.async_ready_elapsed_ns = clock.elapsedSinceNs(async_ready_start_ns);
        } else {
            const enqueue_apply_start_ns = if (diagnostics != null) clock.monotonicNs() else 0;
            try self.enqueueApply(group_id, try self.routeReadySnapshot(group_id, grp, ready), ready.committed_entries, ready.read_states, grp.status().conf_state);
            if (diagnostics) |diag| diag.enqueue_apply_elapsed_ns = clock.elapsedSinceNs(enqueue_apply_start_ns);
            const outbox_append_start_ns = if (diagnostics != null) clock.monotonicNs() else 0;
            try outbox.appendMessages(
                self.alloc,
                group_id,
                self.group_incarnations.get(group_id) orelse return error.UnknownGroup,
                ready_messages,
            );
            if (diagnostics) |diag| diag.outbox_append_elapsed_ns = clock.elapsedSinceNs(outbox_append_start_ns);
            const advance_start_ns = if (diagnostics != null) clock.monotonicNs() else 0;
            grp.advance(ready);
            if (diagnostics) |diag| diag.raft_advance_elapsed_ns = clock.elapsedSinceNs(advance_start_ns);
        }

        if (flush_apply_queue) {
            const inline_apply_flush_start_ns = if (diagnostics != null) clock.monotonicNs() else 0;
            try self.flushPendingApply();
            if (diagnostics) |diag| diag.inline_apply_flush_elapsed_ns = clock.elapsedSinceNs(inline_apply_flush_start_ns);
        }
        if (flush_transport) {
            const inline_outbox_drain_start_ns = if (diagnostics != null) clock.monotonicNs() else 0;
            try outbox.drainInto(self.alloc, &self.pending_outbox);
            if (diagnostics) |diag| diag.inline_outbox_drain_elapsed_ns = clock.elapsedSinceNs(inline_outbox_drain_start_ns);
            const inline_transport_flush_start_ns = if (diagnostics != null) clock.monotonicNs() else 0;
            try self.flushPendingTransport();
            if (diagnostics) |diag| diag.inline_transport_flush_elapsed_ns = clock.elapsedSinceNs(inline_transport_flush_start_ns);
        }
        const has_more_ready = grp.hasReady();
        if (diagnostics) |diag| diag.has_more_ready = has_more_ready;
        self.scheduler.completeReady(group_id, has_more_ready);
        return true;
    }

    fn containsConfChange(entries: []const core.Entry) bool {
        for (entries) |entry| switch (entry.entry_type) {
            .conf_change, .conf_change_v2 => return true,
            else => {},
        };
        return false;
    }

    fn handleAsyncReady(
        self: *MultiRaft,
        group_id: core.types.GroupId,
        grp: *group_mod.Group,
        ready: core.Ready,
        ready_messages: []const core.Message,
        outbox: *TransportOutbox,
        flush_apply_queue: bool,
        diagnostics: ?*ReadyGroupDiagnostics,
    ) !void {
        const enqueue_apply_start_ns = if (diagnostics != null) clock.monotonicNs() else 0;
        try self.enqueueApply(group_id, try self.routeReadySnapshot(group_id, grp, ready), ready.committed_entries, ready.read_states, grp.status().conf_state);
        if (diagnostics) |diag| diag.enqueue_apply_elapsed_ns = clock.elapsedSinceNs(enqueue_apply_start_ns);
        if (flush_apply_queue) {
            const inline_apply_flush_start_ns = if (diagnostics != null) clock.monotonicNs() else 0;
            try self.flushPendingApply();
            if (diagnostics) |diag| diag.inline_apply_flush_elapsed_ns = clock.elapsedSinceNs(inline_apply_flush_start_ns);
        }

        const async_message_loop_start_ns = if (diagnostics != null) clock.monotonicNs() else 0;
        for (ready_messages) |msg| {
            switch (msg.msg_type) {
                .storage_append => try self.handleLocalStorageAppend(group_id, grp, msg, outbox),
                // Acknowledge application only when the retained task completes.
                .storage_apply => {},
                else => try outbox.appendMessage(
                    self.alloc,
                    group_id,
                    self.group_incarnations.get(group_id) orelse return error.UnknownGroup,
                    msg,
                ),
            }
        }
        if (diagnostics) |diag| diag.async_message_loop_elapsed_ns = clock.elapsedSinceNs(async_message_loop_start_ns);
    }

    fn enqueueApply(
        self: *MultiRaft,
        group_id: core.types.GroupId,
        snapshot: ?core.types.Snapshot,
        committed_entries: []const core.Entry,
        read_states: []const core.ReadState,
        conf_state: core.types.ConfState,
    ) !void {
        if (snapshot == null and committed_entries.len == 0 and read_states.len == 0) return;

        var cloned_read_states = try self.alloc.alloc(core.ReadState, read_states.len);
        var cloned_read_state_count: usize = 0;
        var read_states_owned = true;
        errdefer if (read_states_owned) {
            for (cloned_read_states[0..cloned_read_state_count]) |*read_state| read_state.deinit(self.alloc);
            if (cloned_read_states.len > 0) self.alloc.free(cloned_read_states);
        };
        for (read_states, 0..) |read_state, i| {
            cloned_read_states[i] = try read_state.clone(self.alloc);
            cloned_read_state_count += 1;
        }

        var cloned_snapshot = if (snapshot) |value| try value.clone(self.alloc) else null;
        var snapshot_owned = true;
        errdefer if (snapshot_owned) if (cloned_snapshot) |*value| value.deinit(self.alloc);
        const cloned_entries = try core.types.cloneEntries(self.alloc, committed_entries);
        var entries_owned = true;
        errdefer if (entries_owned) core.types.freeEntries(self.alloc, cloned_entries);
        var cloned_conf_state: ?core.types.ConfState = if (committed_entries.len > 0 and
            self.cfg.applied_log_retained_entries != 0)
            try conf_state.clone(self.alloc)
        else
            null;
        var conf_state_owned = cloned_conf_state != null;
        errdefer if (cloned_conf_state) |*owned| if (conf_state_owned) owned.deinit(self.alloc);
        var task: PendingApplyTask = .{
            .async_storage_apply = committed_entries.len > 0 and self.group(group_id).?.raw_node.async_storage_writes,
            .group_id = group_id,
            .snapshot = cloned_snapshot,
            .entries = cloned_entries,
            .read_states = cloned_read_states,
            .conf_state = cloned_conf_state,
            .approx_bytes = core.types.entriesApproxEncodedSize(committed_entries) +
                approxReadStatesSize(read_states) +
                if (snapshot) |value| value.data.len else 0,
        };
        read_states_owned = false;
        snapshot_owned = false;
        entries_owned = false;
        conf_state_owned = false;
        self.pending_apply.ensureUnusedCapacity(self.alloc, 1) catch |err| {
            task.deinit(self.alloc);
            return err;
        };
        const load = self.apply_group_loads.getOrPut(self.alloc, group_id) catch |err| {
            task.deinit(self.alloc);
            return err;
        };
        if (!load.found_existing) load.value_ptr.* = .{};
        load.value_ptr.tasks += 1;
        load.value_ptr.bytes +|= task.approx_bytes;
        if (task.snapshot != null) load.value_ptr.snapshots += 1;
        self.pending_apply_bytes +|= task.approx_bytes;
        self.pending_apply.appendAssumeCapacity(task);
        if (snapshot != null) {
            self.removeSnapshotCandidate(group_id);
            self.metrics.snapshot_compaction_candidates = self.snapshot_candidates.count();
        }
    }

    fn flushPendingApply(self: *MultiRaft) !void {
        defer self.resumePausedGroups();
        if (self.pending_apply.items.len == 0) {
            self.runSnapshotMaintenance();
            return;
        }

        const drain_count = @min(self.cfg.max_apply_tasks_per_round, self.pending_apply.items.len);
        if (drain_count == 0) return;

        // Legacy queues report only a completed prefix. Explicitly retryable
        // queues and direct state machines use a fair, per-group drain.
        if (self.hooks.apply_queue) |queue| {
            if (queue.vtable.is_apply_retryable != null) return self.flushPendingApplyByGroup();
        } else if (self.hooks.state_machine != null) {
            return self.flushPendingApplyByGroup();
        }

        var completed: usize = 0;
        var apply_failure: ?anyerror = null;
        if (self.hooks.apply_queue) |apply_queue| {
            for (self.pending_apply.items[0..drain_count]) |task| {
                apply_queue.enqueueApply(task.group_id, task.snapshot, task.entries, task.read_states) catch |err| {
                    apply_queue.abort();
                    return err;
                };
            }
            const result = apply_queue.drain();
            completed = result.completed;
            apply_failure = result.failure;
            if (completed > drain_count) {
                apply_queue.abort();
                return error.InvalidApplyProgress;
            }
            if (apply_failure == null and completed != drain_count) {
                apply_failure = error.IncompleteApplyDrain;
            } else if (apply_failure != null and completed == drain_count) {
                apply_failure = error.InvalidApplyProgress;
            }
            apply_queue.abort();
            self.metrics.apply_queue_drains += 1;
        } else if (self.hooks.state_machine) |state_machine| {
            for (self.pending_apply.items[0..drain_count]) |task| {
                state_machine.applyReady(task.group_id, task.snapshot, task.entries, task.read_states) catch |err| {
                    apply_failure = err;
                    break;
                };
                completed += 1;
            }
        } else {
            completed = drain_count;
        }

        for (self.pending_apply.items[0..completed]) |task| self.acknowledgeAppliedTask(task);
        const applied_snapshot = self.scheduleAppliedLogCompaction(self.pending_apply.items[0..completed]);
        self.consumePendingApplyPrefix(completed);
        if (apply_failure) |err| return err;

        // Async Ready advances its RawNode after apply drains. Defer maintenance
        // for a round so an incoming snapshot is visible before stale local
        // compaction results are considered for publication.
        if (!applied_snapshot) self.runSnapshotMaintenance();
    }

    fn applyPendingTask(self: *MultiRaft, task: PendingApplyTask) !void {
        if (self.hooks.apply_queue) |queue| {
            defer queue.abort();
            try queue.enqueueApply(task.group_id, task.snapshot, task.entries, task.read_states);
            const result = queue.drain();
            self.metrics.apply_queue_drains += 1;
            if (result.completed > 1 or (result.completed == 1 and result.failure != null))
                return error.InvalidApplyProgress;
            if (result.failure) |err| return err;
            if (result.completed != 1) return error.IncompleteApplyDrain;
        } else {
            try self.hooks.state_machine.?.applyReady(task.group_id, task.snapshot, task.entries, task.read_states);
        }
    }

    fn applyFailureIsBlocked(self: *MultiRaft, group_id: core.types.GroupId, err: anyerror) bool {
        if (self.hooks.apply_queue) |queue| return queue.isApplyBlocked(group_id, err);
        return self.hooks.state_machine.?.isApplyBlocked(group_id, err);
    }

    fn applyFailureIsRetryable(self: *MultiRaft, group_id: core.types.GroupId, err: anyerror) bool {
        if (self.hooks.apply_queue) |queue| return queue.isApplyRetryable(group_id, err);
        return self.hooks.state_machine.?.isApplyRetryable(group_id, err);
    }

    fn flushPendingApplyByGroup(self: *MultiRaft) !void {
        const tasks = self.pending_apply.items;
        self.apply_group_heads.clearRetainingCapacity();
        // Allocate before the first mutation; an allocation failure cannot lose
        // a completed task or its retry checkpoint.
        try self.apply_group_heads.ensureTotalCapacity(self.alloc, @intCast(tasks.len));
        var reverse = tasks.len;
        while (reverse > 0) {
            reverse -= 1;
            const task = &tasks[reverse];
            task.completed = false;
            task.next_in_group = self.apply_group_heads.get(task.group_id);
            self.apply_group_heads.putAssumeCapacity(task.group_id, reverse);
        }

        const start = self.apply_cursor % tasks.len;
        var next_cursor = start;
        var attempts: usize = 0;
        var applied_snapshot = false;
        var failure: ?anyerror = null;
        for (0..tasks.len) |offset| {
            if (attempts == self.cfg.max_apply_tasks_per_round) break;
            const index = (start + offset) % tasks.len;
            const task = &tasks[index];
            // A retained earlier task fences every later entry, snapshot, and
            // ReadState from the same group, even across a cursor wrap.
            if (self.apply_group_heads.get(task.group_id) != index) continue;
            // A backing-off head still fences its group and costs no attempt.
            if (task.retry_skip_rounds != 0) {
                task.retry_skip_rounds -= 1;
                _ = self.apply_group_heads.remove(task.group_id);
                continue;
            }
            attempts += 1;
            next_cursor = (index + 1) % tasks.len;
            self.applyPendingTask(task.*) catch |err| {
                if (self.applyFailureIsRetryable(task.group_id, err)) {
                    // A blocked task (waiting on placement or admission)
                    // retries next round, then waits 1, 3, 7 and at most 15
                    // rounds while healthy groups proceed. Productive
                    // continuations, such as bounded proof pages, run again
                    // immediately and reset the backoff.
                    const blocked = self.applyFailureIsBlocked(task.group_id, err);
                    if (blocked) {
                        task.retry_skip_rounds = (@as(u16, 1) << @intCast(task.retry_backoff)) - 1;
                        task.retry_backoff = @min(task.retry_backoff + 1, max_apply_retry_backoff);
                    } else task.retry_backoff = 0;
                    if (self.apply_group_loads.getPtr(task.group_id)) |load| load.blocked = blocked;
                    _ = self.apply_group_heads.remove(task.group_id);
                    continue;
                }
                next_cursor = index;
                failure = err;
                break;
            };
            self.acknowledgeAppliedTask(task.*);
            applied_snapshot = self.scheduleAppliedLogCompaction(tasks[index..][0..1]) or applied_snapshot;
            task.completed = true;
            if (self.apply_group_loads.getPtr(task.group_id)) |load| load.blocked = false;
            if (task.next_in_group) |next| {
                self.apply_group_heads.putAssumeCapacity(task.group_id, next);
            } else {
                _ = self.apply_group_heads.remove(task.group_id);
            }
        }

        var retained: usize = 0;
        var retained_before_cursor: usize = 0;
        for (tasks, 0..) |*task, index| {
            if (task.completed) {
                self.releaseApplyTaskLoad(task);
                task.deinit(self.alloc);
                continue;
            }
            if (index < next_cursor) retained_before_cursor += 1;
            if (retained != index) tasks[retained] = task.*;
            retained += 1;
        }
        self.pending_apply.items.len = retained;
        self.apply_cursor = if (retained == 0) 0 else retained_before_cursor % retained;
        if (failure) |err| return err;
        // Expected backpressure is a successful host turn: persisted outbound
        // traffic must be sent and healthy groups must keep their elections.
        if (!applied_snapshot) self.runSnapshotMaintenance();
    }

    fn scheduleAppliedLogCompaction(self: *MultiRaft, tasks: []const PendingApplyTask) bool {
        var applied_snapshot = false;
        if (self.cfg.applied_log_retained_entries == 0) {
            for (tasks) |task| applied_snapshot = applied_snapshot or task.snapshot != null;
            return applied_snapshot;
        }
        for (tasks, 0..) |task, task_index| {
            if (task.snapshot != null) {
                applied_snapshot = true;
                self.removeSnapshotCandidate(task.group_id);
            }
            if (task.entries.len == 0) continue;
            var has_later_group_entries = false;
            for (tasks[task_index + 1 ..]) |later| {
                if (later.group_id == task.group_id and later.entries.len > 0) {
                    has_later_group_entries = true;
                    break;
                }
            }
            if (has_later_group_entries) continue;
            const last_applied = task.entries[task.entries.len - 1].index;
            const incarnation = self.group_incarnations.get(task.group_id) orelse continue;
            self.queueSnapshotCandidate(task.group_id, last_applied, incarnation, task.conf_state.?, false) catch |err| {
                self.metrics.snapshot_compaction_failures += 1;
                std.log.warn("raft snapshot compaction candidate deferred group_id={d} applied_index={d} error={s}", .{
                    task.group_id,
                    last_applied,
                    @errorName(err),
                });
            };
        }
        self.metrics.snapshot_compaction_candidates = self.snapshot_candidates.count();
        return applied_snapshot;
    }

    fn runSnapshotMaintenance(self: *MultiRaft) void {
        self.publishCompletedSnapshotCompaction() catch |err| {
            self.metrics.snapshot_compaction_failures += 1;
            std.log.warn("raft snapshot compaction publication maintenance deferred error={s}", .{@errorName(err)});
            return;
        };
        self.dispatchNextSnapshotCompaction() catch |err| {
            self.metrics.snapshot_compaction_failures += 1;
            std.log.warn("raft snapshot compaction dispatch maintenance deferred error={s}", .{@errorName(err)});
        };
    }

    fn queueSnapshotCandidate(
        self: *MultiRaft,
        group_id: core.types.GroupId,
        applied_index: core.types.Index,
        incarnation: u64,
        conf_state: core.types.ConfState,
        retry: bool,
    ) !void {
        const candidate = try self.snapshot_candidates.getOrPut(self.alloc, group_id);
        if (!candidate.found_existing or candidate.value_ptr.incarnation != incarnation) {
            const cloned_conf_state = conf_state.clone(self.alloc) catch |err| {
                if (!candidate.found_existing) _ = self.snapshot_candidates.remove(group_id);
                return err;
            };
            if (candidate.found_existing) candidate.value_ptr.deinit(self.alloc);
            candidate.value_ptr.* = .{
                .applied_index = applied_index,
                .incarnation = incarnation,
                .enqueue_sequence = self.takeSnapshotCandidateSequence(),
                .conf_state = cloned_conf_state,
            };
        } else if (applied_index > candidate.value_ptr.applied_index) {
            const cloned_conf_state = try conf_state.clone(self.alloc);
            candidate.value_ptr.conf_state.deinit(self.alloc);
            candidate.value_ptr.conf_state = cloned_conf_state;
            candidate.value_ptr.applied_index = applied_index;
        }
        if (retry) {
            candidate.value_ptr.retry_attempt +|= 1;
            candidate.value_ptr.retry_after_ns = clock.monotonicNs() + snapshotRetryDelayNs(candidate.value_ptr.retry_attempt);
            self.metrics.snapshot_compaction_retries += 1;
        }
    }

    fn takeSnapshotCandidateSequence(self: *MultiRaft) u64 {
        const sequence = self.next_snapshot_candidate_sequence;
        self.next_snapshot_candidate_sequence +%= 1;
        if (self.next_snapshot_candidate_sequence == 0) self.next_snapshot_candidate_sequence = 1;
        return sequence;
    }

    fn removeSnapshotCandidate(self: *MultiRaft, group_id: core.types.GroupId) void {
        const removed = self.snapshot_candidates.fetchRemove(group_id) orelse return;
        var candidate = removed.value;
        candidate.deinit(self.alloc);
    }

    fn clearSnapshotCandidates(self: *MultiRaft) void {
        var candidates = self.snapshot_candidates.valueIterator();
        while (candidates.next()) |candidate| candidate.deinit(self.alloc);
        self.snapshot_candidates.clearRetainingCapacity();
    }

    fn dispatchNextSnapshotCompaction(self: *MultiRaft) !void {
        if (self.cfg.applied_log_retained_entries == 0 or self.snapshot_candidates.count() == 0) return;
        defer self.metrics.snapshot_compaction_candidates = self.snapshot_candidates.count();
        if (self.snapshot_publish != null) return;
        const state_machine = self.hooks.state_machine orelse return;
        if (state_machine.vtable.prepare_snapshot == null) {
            self.clearSnapshotCandidates();
            return;
        }
        if (self.hooks.group_storage == null) return;
        const worker = try self.ensureSnapshotWorker();
        if (!worker.canSubmit()) {
            self.metrics.snapshot_compaction_busy_skips += 1;
            return;
        }

        while (self.snapshot_candidates.count() > 0) {
            const now_ns = clock.monotonicNs();
            var selected_group_id: ?core.types.GroupId = null;
            var selected: SnapshotCandidate = undefined;
            var candidates = self.snapshot_candidates.iterator();
            while (candidates.next()) |candidate| {
                if (candidate.value_ptr.retry_after_ns > now_ns) continue;
                if (selected_group_id == null or candidate.value_ptr.enqueue_sequence < selected.enqueue_sequence) {
                    selected_group_id = candidate.key_ptr.*;
                    selected = candidate.value_ptr.*;
                }
            }
            const group_id = selected_group_id orelse return;
            const last_applied = selected.applied_index;
            const incarnation = selected.incarnation;
            if (self.group_incarnations.get(group_id) != incarnation) {
                self.removeSnapshotCandidate(group_id);
                continue;
            }
            const grp = self.groups.getPtr(group_id) orelse {
                self.removeSnapshotCandidate(group_id);
                continue;
            };
            if (last_applied <= self.cfg.applied_log_retained_entries) {
                self.removeSnapshotCandidate(group_id);
                continue;
            }
            const compact_index = last_applied - self.cfg.applied_log_retained_entries;
            if (self.cfg.applied_log_compaction_single_node_only and grp.status().conf_state.voters.len != 1) {
                self.removeSnapshotCandidate(group_id);
                continue;
            }
            const first_index = grp.raw_node.raft.log.firstIndex();
            if (compact_index < first_index) {
                self.removeSnapshotCandidate(group_id);
                continue;
            }
            const compacted_index = first_index - 1;
            if (self.cfg.applied_log_compaction_min_interval_entries > 0 and
                compact_index - compacted_index < self.cfg.applied_log_compaction_min_interval_entries)
            {
                self.removeSnapshotCandidate(group_id);
                continue;
            }
            const source = (state_machine.prepareSnapshot(group_id, last_applied) catch |err| {
                self.metrics.snapshot_compaction_failures += 1;
                try self.queueSnapshotCandidate(group_id, last_applied, incarnation, selected.conf_state, true);
                std.log.warn("raft snapshot compaction preparation deferred group_id={d} applied_index={d} error={s}", .{
                    group_id,
                    last_applied,
                    @errorName(err),
                });
                return;
            }) orelse {
                self.removeSnapshotCandidate(group_id);
                continue;
            };
            var source_owned = true;
            defer if (source_owned) source.deinit();
            const snapshot_term = grp.termAt(last_applied) catch |err| {
                if (err == error.IndexNotFound) {
                    self.removeSnapshotCandidate(group_id);
                    self.metrics.snapshot_compaction_stale_drops += 1;
                    continue;
                }
                self.metrics.snapshot_compaction_failures += 1;
                try self.queueSnapshotCandidate(group_id, last_applied, incarnation, selected.conf_state, true);
                std.log.warn("raft snapshot compaction term lookup deferred group_id={d} applied_index={d} error={s}", .{
                    group_id,
                    last_applied,
                    @errorName(err),
                });
                return;
            };
            var metadata = core.types.SnapshotMetadata{
                .index = last_applied,
                .term = snapshot_term,
                .conf_state = try selected.conf_state.clone(std.heap.page_allocator),
            };
            var metadata_owned = true;
            defer if (metadata_owned) metadata.deinit(std.heap.page_allocator);
            if (!worker.submit(.{
                .group_id = group_id,
                .incarnation = incarnation,
                .compact_index = compact_index,
                .source = source,
                .metadata = metadata,
            })) {
                self.metrics.snapshot_compaction_busy_skips += 1;
                return;
            }
            source_owned = false;
            metadata_owned = false;
            self.removeSnapshotCandidate(group_id);
            self.metrics.snapshot_compaction_requests += 1;
            return;
        }
    }

    fn ensureSnapshotWorker(self: *MultiRaft) !*SnapshotBuildWorker {
        if (self.snapshot_worker) |worker| return worker;
        const worker = try self.alloc.create(SnapshotBuildWorker);
        errdefer self.alloc.destroy(worker);
        worker.* = .{ .io_impl = std.Io.Threaded.init(self.alloc, .{
            .async_limit = .nothing,
            .concurrent_limit = .limited(1),
        }) };
        errdefer worker.io_impl.deinit();
        try worker.start();
        self.snapshot_worker = worker;
        return worker;
    }

    fn publishCompletedSnapshotCompaction(self: *MultiRaft) !void {
        if (self.snapshot_publish == null) {
            const worker = self.snapshot_worker orelse return;
            self.snapshot_publish = worker.takeResult();
        }
        const result = if (self.snapshot_publish) |*value| value else return;
        if (self.snapshot_publish_retry_after_ns > clock.monotonicNs()) return;
        switch (result.*) {
            .failure => |failure| {
                self.metrics.snapshot_compaction_failures += 1;
                std.log.warn("raft snapshot compaction build failed group_id={d} applied_index={d} error={s}", .{
                    failure.group_id,
                    failure.metadata.index,
                    @errorName(failure.cause),
                });
                if (self.group_incarnations.get(failure.group_id) == failure.incarnation) {
                    try self.queueSnapshotCandidate(
                        failure.group_id,
                        failure.metadata.index,
                        failure.incarnation,
                        failure.metadata.conf_state,
                        true,
                    );
                }
                self.clearSnapshotPublish(result);
                self.metrics.snapshot_compaction_candidates = self.snapshot_candidates.count();
            },
            .success => |*completed| {
                if (self.group_incarnations.get(completed.group_id) != completed.incarnation) {
                    self.metrics.snapshot_compaction_stale_drops += 1;
                    self.clearSnapshotPublish(result);
                    return;
                }
                const grp = self.groups.getPtr(completed.group_id) orelse {
                    self.clearSnapshotPublish(result);
                    return;
                };
                const current_compacted_index = grp.raw_node.raft.log.firstIndex() - 1;
                if (completed.metadata.index < current_compacted_index or
                    completed.compact_index < current_compacted_index)
                {
                    self.metrics.snapshot_compaction_stale_drops += 1;
                    self.clearSnapshotPublish(result);
                    return;
                }
                const group_storage = self.hooks.group_storage orelse return;
                if (self.scheduler.isQuiesced(completed.group_id)) return;
                if (self.pending_persistence.contains(completed.group_id)) return;
                if (grp.asyncStorageWrites()) {
                    if (group_storage.vtable.begin_compact_snapshot) |begin| {
                        if (self.pending_persistence.count() >= self.cfg.max_pending_persistence_tasks) return;
                        var admission = self.persistenceAdmission(completed.group_id);
                        const operation = begin(group_storage.ptr, completed.group_id, completed.metadata, completed.payload, completed.compact_index, &admission, self.persistence_wake) catch |err| {
                            try self.deferSnapshotPublication(result, err);
                            return;
                        };
                        if (operation) |pending| {
                            self.consumeRecoveryPermit(completed.group_id, .persistence_ready_too_large);
                            self.retainMaintenance(completed.group_id, pending, .snapshot);
                            return;
                        }
                        if (admission.observed_bytes > admission.max_bytes) {
                            if (self.pending_persistence.count() == 0) try self.scheduler.quarantineGroup(completed.group_id, .persistence_ready_too_large, admission.observed_bytes, self.cfg.max_single_persistence_bytes);
                            return;
                        }
                    }
                }
                const publish_result = switch (completed.payload) {
                    .bytes => |bytes| group_storage.compactSnapshot(completed.group_id, .{
                        .metadata = completed.metadata,
                        .data = bytes,
                    }, completed.compact_index),
                    .artifact => |artifact| group_storage.compactSnapshotArtifact(
                        std.heap.page_allocator,
                        completed.group_id,
                        completed.metadata,
                        artifact,
                        completed.compact_index,
                    ),
                };
                publish_result catch |err| {
                    try self.deferSnapshotPublication(result, err);
                    return;
                };
                try grp.compactAppliedLogTo(completed.compact_index);
                self.metrics.snapshot_compaction_completions += 1;
                self.metrics.snapshot_compaction_bytes += @intCast(completed.payload.len());
                self.metrics.snapshot_compaction_build_ns += completed.build_ns;
                self.clearSnapshotPublish(result);
            },
        }
    }

    fn deferSnapshotPublication(self: *MultiRaft, result: *SnapshotBuildResult, err: anyerror) !void {
        const completed = &result.success;
        self.metrics.snapshot_compaction_failures += 1;
        self.snapshot_publish_retry_attempt +|= 1;
        self.snapshot_publish_retry_after_ns = clock.monotonicNs() + snapshotRetryDelayNs(self.snapshot_publish_retry_attempt);
        self.metrics.snapshot_compaction_retries += 1;
        std.log.warn("raft snapshot compaction publish deferred group_id={d} applied_index={d} attempt={d} error={s}", .{
            completed.group_id,
            completed.metadata.index,
            self.snapshot_publish_retry_attempt,
            @errorName(err),
        });
        if (self.snapshot_publish_retry_attempt >= snapshot_publish_inline_retry_limit) {
            try self.queueSnapshotCandidate(completed.group_id, completed.metadata.index, completed.incarnation, completed.metadata.conf_state, true);
            self.clearSnapshotPublish(result);
            self.metrics.snapshot_compaction_candidates = self.snapshot_candidates.count();
        }
    }

    fn persistenceAdmission(self: *MultiRaft, group_id: core.types.GroupId) storage_iface.PersistenceAdmission {
        var limit = self.cfg.max_single_persistence_bytes;
        if (self.recovery_permits.get(.{ .group_id = group_id, .reason = .persistence_ready_too_large })) |permit| {
            if (self.scheduler.round() <= permit.expires_after_round) limit = @max(limit, permit.allowance_bytes);
        }
        if (self.pending_persistence.count() != 0) limit = @min(limit, self.cfg.max_pending_persistence_bytes -| self.pending_persistence_bytes);
        return .{ .max_bytes = limit };
    }

    fn retainMaintenance(self: *MultiRaft, group_id: core.types.GroupId, operation: storage_iface.PendingReadyPersistence, kind: @FieldType(PendingPersistence, "kind")) void {
        self.pending_persistence.putAssumeCapacity(group_id, .{ .operation = operation, .ready = .{}, .kind = kind, .incarnation = self.group_incarnations.get(group_id).?, .bytes = operation.owned_bytes, .started_ns = @max(1, clock.monotonicNs()) });
        self.pending_persistence_bytes +|= operation.owned_bytes;
        self.refreshPersistenceAge();
        self.scheduler.noteReady(group_id);
    }

    fn clearSnapshotPublish(self: *MultiRaft, result: *SnapshotBuildResult) void {
        result.deinit();
        self.snapshot_publish = null;
        self.snapshot_publish_retry_attempt = 0;
        self.snapshot_publish_retry_after_ns = 0;
    }

    fn refreshMetricsTopology(self: *MultiRaft) void {
        self.metrics.group_count = self.groups.count();
        self.metrics.quiesced_group_count = self.groups.count() - self.scheduler.activeGroupCount();
        self.metrics.quarantined_group_count = self.scheduler.quarantinedGroupCount();
    }

    fn refreshQueueMetrics(self: *MultiRaft) void {
        self.metrics.pending_outbound_messages = self.pending_outbox.len();
        self.metrics.pending_outbound_bytes = self.pending_outbox.approxBytes();
        self.metrics.pending_control_messages = self.pending_outbox.controlLen();
        self.metrics.pending_snapshot_submissions = self.pending_outbox.snapshotLen();
        self.metrics.transport_snapshot_owned_attempts = self.pending_snapshot_submissions.count();

        self.metrics.pending_apply_tasks = self.pending_apply.items.len;
        self.metrics.pending_apply_bytes = self.pending_apply_bytes;
    }

    fn persistReplicaRecord(self: *MultiRaft, desc: replica_mod.ReplicaDescriptor) !void {
        const catalog = self.hooks.replica_catalog orelse return;
        var record = try replica_mod.ReplicaRecord.fromDescriptor(self.alloc, desc);
        defer record.deinit(self.alloc);
        try catalog.upsertReplica(record);
    }

    fn recordTransportFlush(self: *MultiRaft, stats: TransportFlushStats) void {
        self.metrics.transport_message_sends += stats.message_sends;
        self.metrics.transport_peer_batch_flushes += stats.peer_batch_flushes;
        self.metrics.transport_snapshot_sends += stats.snapshot_sends;
        self.metrics.transport_snapshot_submission_deferrals += stats.snapshot_submission_deferrals;
        self.metrics.transport_snapshot_backoff_skips += stats.snapshot_backoff_skips;
    }

    fn hasOutboundCapacity(self: *const MultiRaft, total_messages: usize, total_bytes: usize) bool {
        return self.pending_outbox.len() +| total_messages <= self.cfg.max_pending_outbound_messages and
            self.pending_outbox.approxBytes() +| total_bytes <= self.cfg.max_pending_outbound_bytes;
    }

    fn hasApplyCapacity(self: *const MultiRaft, new_tasks: usize, new_bytes: usize) bool {
        return self.pending_apply.items.len +| new_tasks <= self.cfg.max_pending_apply_tasks and
            self.pending_apply_bytes +| new_bytes <= self.cfg.max_pending_apply_bytes;
    }

    /// An empty queue always admits one Ready so an oversized one can make
    /// progress, unless the operator configured no apply tasks at all.
    fn hostAdmitsOneReady(self: *const MultiRaft) bool {
        return self.pending_apply.items.len == 0 and self.cfg.max_pending_apply_tasks != 0;
    }

    /// Whether this group may take more committed entries into the apply
    /// queue. Its outstanding tasks and bytes, applied or not, are what count:
    /// partial progress frees only what it completed. A group with nothing
    /// queued always may.
    fn groupHasApplyCapacity(self: *const MultiRaft, group_id: core.types.GroupId) bool {
        const load = self.apply_group_loads.get(group_id) orelse return true;
        return load.tasks < self.cfg.max_blocked_group_apply_tasks and
            load.bytes < self.cfg.max_blocked_group_apply_bytes;
    }

    fn releaseApplyTaskLoad(self: *MultiRaft, task: *const PendingApplyTask) void {
        self.pending_apply_bytes -|= task.approx_bytes;
        const load = self.apply_group_loads.getPtr(task.group_id) orelse return;
        load.tasks -|= 1;
        load.bytes -|= task.approx_bytes;
        if (task.snapshot != null) load.snapshots -|= 1;
        if (load.tasks == 0) _ = self.apply_group_loads.remove(task.group_id);
        self.apply_capacity_freed = true;
        // Paused groups are re-evaluated after the flush (resumePausedGroups),
        // never here: this can run inside a drain that is compacting the queue.
    }

    /// Pauses application, not the Ready, while this group's queue or the
    /// host's is full. Persistence and messages still flow, so a new term
    /// becomes durable and peers keep hearing from this replica; committed
    /// entries and read states wait in Raft until the queue drains. The queue
    /// therefore holds at most the ceiling plus one Ready. Returns whether the
    /// group's own ceiling caused the pause.
    fn refreshApplyPause(self: *MultiRaft, group_id: core.types.GroupId, grp: *group_mod.Group) bool {
        const load = self.apply_group_loads.get(group_id);
        const queued_snapshot = if (load) |value| value.snapshots != 0 else false;
        // Judge host capacity against the committed prefix this Ready would
        // actually carry, so asynchronous persistence never completes into a
        // queue without room for it, while a small group is never paused
        // merely because another could carry a large slice.
        grp.raw_node.max_ready_apply_bytes = self.cfg.max_single_apply_ready_bytes;
        const prospective = grp.raw_node.nextApplyBytes();
        const host_full = !(self.hasApplyCapacity(1, prospective) or self.hostAdmitsOneReady());
        // A snapshot about to come out of Raft needs a slot too: one queued
        // snapshot per group, and room in the host queue. Pausing keeps the
        // Ready free of committed entries, so the snapshot can be deferred
        // without reordering anything behind it.
        const incoming_snapshot = grp.raw_node.raft.pending_snapshot != null and !grp.raw_node.raft.snapshot_in_progress;
        const snapshot_blocked = incoming_snapshot and (queued_snapshot or self.deferred_snapshots.contains(group_id) or
            !(self.hasApplyCapacity(1, grp.raw_node.raft.pending_snapshot.?.data.len) or self.hostAdmitsOneReady()));
        const group_full = !self.groupHasApplyCapacity(group_id) or self.deferred_snapshots.contains(group_id) or snapshot_blocked;
        grp.raw_node.apply_paused = group_full or host_full;
        // If the set cannot grow, the fair Ready pass still re-evaluates every
        // group each round; this set only makes the wakeup prompt.
        if (grp.raw_node.apply_paused) self.apply_paused_groups.put(self.alloc, group_id, {}) catch {} else _ = self.apply_paused_groups.remove(group_id);
        return group_full;
    }

    /// The snapshot to queue with this Ready's apply work, or null after
    /// deferring it. Only a Ready without committed entries or read states
    /// (prepared while paused) defers its snapshot, so nothing that follows
    /// the snapshot can be applied before it.
    fn routeReadySnapshot(self: *MultiRaft, group_id: core.types.GroupId, grp: *group_mod.Group, ready: core.Ready) !?core.types.Snapshot {
        const snapshot = ready.snapshot orelse return null;
        if (ready.committed_entries.len != 0 or ready.read_states.len != 0) return snapshot;
        const queued_snapshot = if (self.apply_group_loads.get(group_id)) |load| load.snapshots != 0 else false;
        const host_room = self.hasApplyCapacity(1, snapshot.data.len) or self.hostAdmitsOneReady();
        if (!grp.raw_node.apply_paused and !queued_snapshot and host_room and !self.deferred_snapshots.contains(group_id)) return snapshot;
        // clone keeps the shared admission lifetime, so the deferred copy
        // stays charged to the snapshot byte budget and is never copied.
        var owned = try snapshot.clone(self.alloc);
        errdefer owned.deinit(self.alloc);
        const entry = try self.deferred_snapshots.getOrPut(self.alloc, group_id);
        if (entry.found_existing) entry.value_ptr.deinit(self.alloc);
        entry.value_ptr.* = owned;
        grp.raw_node.apply_paused = true;
        self.apply_paused_groups.put(self.alloc, group_id, {}) catch {};
        return null;
    }

    /// Queues a group's deferred snapshot once the group has no queued
    /// snapshot, room under its ceiling, and the host has room. Best effort:
    /// on allocation failure it stays deferred and is retried later.
    fn promoteDeferredSnapshot(self: *MultiRaft, group_id: core.types.GroupId) void {
        const snapshot = self.deferred_snapshots.getPtr(group_id) orelse return;
        if (self.apply_group_loads.get(group_id)) |load| {
            if (load.snapshots != 0 or !self.groupHasApplyCapacity(group_id)) return;
        }
        if (!(self.hasApplyCapacity(1, snapshot.data.len) or self.hostAdmitsOneReady())) return;
        self.enqueueApply(group_id, snapshot.*, &.{}, &.{}, snapshot.metadata.conf_state) catch return;
        var owned = self.deferred_snapshots.fetchRemove(group_id).?.value;
        owned.deinit(self.alloc);
    }

    /// Re-evaluates every paused group after the apply queue shrank, and
    /// schedules those that may now apply. Without this, a group paused only
    /// by host-wide capacity would wait for its own next event.
    fn resumePausedGroups(self: *MultiRaft) void {
        if (self.apply_paused_groups.count() == 0) return;
        // Only freed capacity can lift a pause; skip rounds where nothing
        // completed (for example during retry backoff).
        if (!self.apply_capacity_freed) return;
        self.apply_capacity_freed = false;
        self.apply_paused_scratch.clearRetainingCapacity();
        self.apply_paused_scratch.ensureTotalCapacity(self.alloc, self.apply_paused_groups.count()) catch return;
        var keys = self.apply_paused_groups.keyIterator();
        while (keys.next()) |key| self.apply_paused_scratch.appendAssumeCapacity(key.*);
        for (self.apply_paused_scratch.items) |group_id| {
            const grp = self.group(group_id) orelse {
                _ = self.apply_paused_groups.remove(group_id);
                continue;
            };
            self.promoteDeferredSnapshot(group_id);
            _ = self.refreshApplyPause(group_id, grp);
            if (!grp.raw_node.apply_paused and grp.hasReady()) self.scheduler.noteReady(group_id);
        }
    }

    fn flushPendingTransport(self: *MultiRaft) !void {
        self.drainSnapshotTransportCompletions();
        self.expireSnapshotTransportSubmissions(clock.monotonicNs());
        if (self.pending_outbox.isEmpty()) return;
        if (self.hooks.transport == null and self.hooks.snapshot_transport == null) return;

        var synchronous_completions = std.ArrayListUnmanaged(snapshot_transport_iface.SnapshotCompletion).empty;
        var accepted_submissions = std.ArrayListUnmanaged(snapshot_transport_iface.SnapshotAttemptKey).empty;
        defer {
            for (synchronous_completions.items) |completion|
                self.processSnapshotTransportCompletion(completion, false);
            synchronous_completions.deinit(self.alloc);
            accepted_submissions.deinit(self.alloc);
        }
        const submission_capacity: u32 = @intCast(@min(
            self.cfg.max_snapshot_submissions_per_round,
            self.pending_outbox.snapshotLen(),
            std.math.maxInt(u32),
        ));
        try accepted_submissions.ensureTotalCapacity(self.alloc, submission_capacity);
        try self.pending_snapshot_submissions.ensureUnusedCapacity(self.alloc, submission_capacity);
        try self.expired_snapshot_submissions.ensureTotalCapacity(
            self.alloc,
            self.pending_snapshot_submissions.count() + submission_capacity,
        );
        const now_ns = clock.monotonicNs();
        const deadline_ns = now_ns +|
            (self.cfg.snapshot_transport_completion_timeout_ms *| std.time.ns_per_ms);
        // Submission can fail after earlier attempts in this bounded batch
        // transferred ownership. Register those attempts on both success and
        // error so partial progress can never escape the liveness registry.
        var submissions_registered = false;
        defer if (!submissions_registered)
            self.registerSnapshotTransportSubmissions(accepted_submissions.items, deadline_ns);
        const stats = try self.pending_outbox.flushBudgeted(
            self.alloc,
            self.hooks,
            self.cfg.max_transport_messages_per_round,
            self.cfg.max_transport_bytes_per_round,
            self.cfg.max_snapshot_submissions_per_round,
            self.cfg.max_snapshot_submission_scans_per_round,
            now_ns,
            &synchronous_completions,
            &accepted_submissions,
        );
        self.registerSnapshotTransportSubmissions(accepted_submissions.items, deadline_ns);
        submissions_registered = true;
        self.recordTransportFlush(stats);
        self.drainSnapshotTransportCompletions();
    }

    fn registerSnapshotTransportSubmissions(
        self: *MultiRaft,
        submissions: []const snapshot_transport_iface.SnapshotAttemptKey,
        deadline_ns: u64,
    ) void {
        for (submissions) |key| {
            const entry = self.pending_snapshot_submissions.getOrPutAssumeCapacity(key);
            if (!entry.found_existing) entry.value_ptr.* = deadline_ns;
        }
        self.refreshQueueMetrics();
    }

    fn drainSnapshotTransportCompletions(self: *MultiRaft) void {
        const snapshot_transport = self.hooks.snapshot_transport orelse return;
        var completions: [32]snapshot_transport_iface.SnapshotCompletion = undefined;
        while (true) {
            const count = snapshot_transport.drainCompletions(&completions);
            if (count == 0) return;
            for (completions[0..count]) |completion|
                self.processSnapshotTransportCompletion(completion, true);
            if (count < completions.len) return;
        }
    }

    fn processSnapshotTransportCompletion(
        self: *MultiRaft,
        completion: snapshot_transport_iface.SnapshotCompletion,
        require_pending: bool,
    ) void {
        if (require_pending and !self.pending_snapshot_submissions.remove(completion.key())) {
            self.metrics.transport_snapshot_stale_completions += 1;
            return;
        }
        self.metrics.transport_snapshot_owned_attempts = self.pending_snapshot_submissions.count();
        if (self.group_incarnations.get(completion.group_id) != completion.incarnation) {
            self.metrics.transport_snapshot_stale_completions += 1;
            return;
        }
        const grp = self.group(completion.group_id) orelse {
            self.metrics.transport_snapshot_stale_completions += 1;
            return;
        };
        if (completion.from != grp.localNodeId()) {
            self.metrics.transport_snapshot_stale_completions += 1;
            return;
        }
        const status = grp.status();
        if (status.soft.role != .leader or status.hard.current_term != completion.term) {
            self.metrics.transport_snapshot_stale_completions += 1;
            return;
        }
        const matched = switch (completion.status) {
            .failed => grp.reportSnapshotFailure(
                completion.to,
                completion.term,
                completion.snapshot_index,
                completion.snapshot_term,
                completion.attempt_generation,
            ),
            .delivered => grp.reportSnapshotDelivered(
                completion.to,
                completion.term,
                completion.snapshot_index,
                completion.snapshot_term,
                completion.attempt_generation,
            ),
        };
        if (!matched) {
            self.metrics.transport_snapshot_stale_completions += 1;
            return;
        }
        if (completion.status == .failed)
            self.metrics.transport_snapshot_completion_failures += 1;
        self.metrics.transport_snapshot_completions += 1;
    }

    fn expireSnapshotTransportSubmissions(self: *MultiRaft, now_ns: u64) void {
        const transport = self.hooks.snapshot_transport orelse return;
        self.expired_snapshot_submissions.clearRetainingCapacity();
        var pending = self.pending_snapshot_submissions.iterator();
        while (pending.next()) |entry| {
            if (entry.value_ptr.* <= now_ns)
                self.expired_snapshot_submissions.appendAssumeCapacity(entry.key_ptr.*);
        }
        for (self.expired_snapshot_submissions.items) |key| {
            if (!self.pending_snapshot_submissions.remove(key)) continue;
            transport.cancelSubmission(key);
            self.metrics.transport_snapshot_completion_timeouts += 1;
            self.metrics.transport_snapshot_cancellations += 1;
            self.reportSnapshotTransportFailure(key);
        }
        self.metrics.transport_snapshot_owned_attempts = self.pending_snapshot_submissions.count();
    }

    fn reportSnapshotTransportFailure(
        self: *MultiRaft,
        key: snapshot_transport_iface.SnapshotAttemptKey,
    ) void {
        if (self.group_incarnations.get(key.group_id) != key.incarnation) return;
        const grp = self.group(key.group_id) orelse return;
        if (key.from != grp.localNodeId()) return;
        const status = grp.status();
        if (status.soft.role != .leader or status.hard.current_term != key.term) return;
        _ = grp.reportSnapshotFailure(
            key.to,
            key.term,
            key.snapshot_index,
            key.snapshot_term,
            key.attempt_generation,
        );
    }

    fn cancelPendingSnapshotSubmissionsForGroup(
        self: *MultiRaft,
        group_id: core.types.GroupId,
        incarnation: u64,
    ) void {
        const transport = self.hooks.snapshot_transport orelse return;
        self.expired_snapshot_submissions.clearRetainingCapacity();
        var pending = self.pending_snapshot_submissions.keyIterator();
        while (pending.next()) |key| {
            if (key.group_id == group_id and key.incarnation == incarnation)
                self.expired_snapshot_submissions.appendAssumeCapacity(key.*);
        }
        for (self.expired_snapshot_submissions.items) |key| {
            if (!self.pending_snapshot_submissions.remove(key)) continue;
            transport.cancelSubmission(key);
            self.metrics.transport_snapshot_cancellations += 1;
        }
        self.metrics.transport_snapshot_owned_attempts = self.pending_snapshot_submissions.count();
    }

    fn consumePendingApplyPrefix(self: *MultiRaft, count: usize) void {
        if (count == 0) return;

        for (self.pending_apply.items[0..count]) |*task| {
            self.releaseApplyTaskLoad(task);
            task.deinit(self.alloc);
        }

        const remaining = self.pending_apply.items.len - count;
        std.mem.copyForwards(PendingApplyTask, self.pending_apply.items[0..remaining], self.pending_apply.items[count..]);
        self.pending_apply.items.len = remaining;
    }

    fn removePendingAppliesForGroup(self: *MultiRaft, group_id: core.types.GroupId) void {
        var retained: usize = 0;
        for (self.pending_apply.items, 0..) |*task, index| {
            if (task.group_id == group_id) {
                self.releaseApplyTaskLoad(task);
                task.deinit(self.alloc);
                continue;
            }
            if (retained != index) self.pending_apply.items[retained] = task.*;
            retained += 1;
        }
        self.pending_apply.items.len = retained;
    }

    fn activityDisposition(self: *MultiRaft, group_id: core.types.GroupId) !StepDisposition {
        if (!self.groups.contains(group_id)) return error.UnknownGroup;
        if (self.scheduler.isHardQuarantined(group_id)) return .quarantined;
        if (self.scheduler.resumeGroupOnActivity(group_id)) self.refreshMetricsTopology();
        self.scheduler.noteActivity(group_id);
        return .applied;
    }

    fn resumeOnActivity(self: *MultiRaft, group_id: core.types.GroupId) !void {
        if (try self.activityDisposition(group_id) == .quarantined)
            return error.GroupHardQuarantined;
    }

    fn transportReceiver(self: *MultiRaft) transport_iface.TransportReceiver {
        return .{
            .ptr = self,
            .vtable = &.{
                .handle_message = transportHandleMessage,
            },
        };
    }

    fn transportHandleMessage(ptr: *anyopaque, group_id: core.types.GroupId, msg: core.Message) !void {
        const self: *MultiRaft = @ptrCast(@alignCast(ptr));
        _ = try self.stepWithDisposition(group_id, msg);
    }

    fn snapshotReceiver(self: *MultiRaft) snapshot_transport_iface.SnapshotReceiver {
        return .{
            .ptr = self,
            .vtable = &.{
                .admit_snapshot = snapshotAdmitReceive,
                .cancel_snapshot_admission = snapshotCancelAdmission,
                .receive_snapshot = snapshotHandleReceive,
            },
        };
    }

    fn snapshotAdmitReceive(
        ptr: *anyopaque,
        req: snapshot_transport_iface.SnapshotFetchRequest,
        data_len: usize,
    ) !void {
        const self: *MultiRaft = @ptrCast(@alignCast(ptr));
        _ = self.group(req.group_id) orelse return error.UnknownGroup;
        try self.reserveSnapshotBytes(data_len);
    }

    fn snapshotCancelAdmission(ptr: *anyopaque, data_len: usize) void {
        const self: *MultiRaft = @ptrCast(@alignCast(ptr));
        self.releaseSnapshotBytes(data_len);
    }

    fn snapshotHandleReceive(
        ptr: *anyopaque,
        req: snapshot_transport_iface.SnapshotFetchRequest,
        snapshot: core.types.Snapshot,
    ) !void {
        const self: *MultiRaft = @ptrCast(@alignCast(ptr));
        var owned_snapshot = snapshot;
        defer owned_snapshot.deinit(self.alloc);
        var admission_reserved = req.admission_reserved;
        var admission_bytes = if (admission_reserved) req.admitted_snapshot_bytes else 0;
        errdefer if (admission_reserved) self.releaseSnapshotBytes(admission_bytes);
        const grp = self.group(req.group_id) orelse return error.UnknownGroup;
        if (admission_reserved and admission_bytes != owned_snapshot.data.len)
            return error.SnapshotAdmissionSizeMismatch;
        if (!admission_reserved) {
            try self.reserveSnapshotBytes(owned_snapshot.data.len);
            admission_reserved = true;
            admission_bytes = owned_snapshot.data.len;
        }
        try owned_snapshot.shareOwnedData(self.alloc, .{
            .ptr = self,
            .release = releaseSnapshotBytesCallback,
        });
        admission_reserved = false;
        var msg: core.Message = .{
            .msg_type = .snapshot,
            .from = req.from,
            .to = grp.localNodeId(),
            .term = req.term,
            .snapshot = owned_snapshot,
        };
        owned_snapshot = .{};
        defer msg.deinit(self.alloc);
        try self.step(req.group_id, msg);
    }

    fn reserveSnapshotBytes(self: *MultiRaft, data_len: usize) !void {
        if (data_len > self.cfg.max_pending_snapshot_bytes) {
            _ = self.snapshot_admission_denials.fetchAdd(1, .monotonic);
            return error.SnapshotAdmissionBackpressure;
        }
        var current = self.pending_snapshot_bytes.load(.acquire);
        while (true) {
            if (current > self.cfg.max_pending_snapshot_bytes - data_len) {
                _ = self.snapshot_admission_denials.fetchAdd(1, .monotonic);
                return error.SnapshotAdmissionBackpressure;
            }
            if (self.pending_snapshot_bytes.cmpxchgWeak(
                current,
                current + data_len,
                .acq_rel,
                .acquire,
            )) |observed| {
                current = observed;
                continue;
            }
            return;
        }
    }

    fn releaseSnapshotBytes(self: *MultiRaft, data_len: usize) void {
        if (data_len == 0) return;
        const previous = self.pending_snapshot_bytes.fetchSub(data_len, .acq_rel);
        std.debug.assert(previous >= data_len);
    }

    fn releaseSnapshotBytesCallback(ptr: *anyopaque, data_len: usize) void {
        const self: *MultiRaft = @ptrCast(@alignCast(ptr));
        self.releaseSnapshotBytes(data_len);
    }

    fn handleLocalStorageAppend(
        self: *MultiRaft,
        group_id: core.types.GroupId,
        grp: *group_mod.Group,
        msg: core.Message,
        outbox: *TransportOutbox,
    ) !void {
        for (msg.responses) |response| {
            if (core.message.isLocalStorageThread(response.to) or response.to == grp.localNodeId()) {
                try grp.step(response);
            } else {
                try outbox.appendMessage(
                    self.alloc,
                    group_id,
                    self.group_incarnations.get(group_id) orelse return error.UnknownGroup,
                    response,
                );
            }
        }
    }

    fn acknowledgeAppliedTask(self: *MultiRaft, task: PendingApplyTask) void {
        // A retired group's tasks have already been removed; only synchronous
        // test tasks can name a group that was never added.
        const grp = self.group(task.group_id) orelse {
            std.debug.assert(!task.async_storage_apply);
            return;
        };
        if (task.snapshot) |snapshot| grp.noteCompletedApplied(snapshot.metadata.index);
        if (task.entries.len != 0) grp.noteCompletedApplied(task.entries[task.entries.len - 1].index);
        if (!task.async_storage_apply) return;
        // RawNode creates this local response from the same committed entries.
        // Borrow their retained bytes rather than duplicating another payload.
        // Its handler only advances appliedTo and releases proposal accounting.
        grp.step(.{
            .msg_type = .storage_apply_response,
            .from = core.message.LocalApplyThread,
            .to = grp.localNodeId(),
            .entries = task.entries,
        }) catch unreachable;
    }
};

const OutboundMessage = struct {
    group_id: core.types.GroupId,
    incarnation: u64,
    message: core.Message,
    accepted: bool = false,
    retry_not_before_ns: u64 = 0,
};

const TransportFlushStats = struct {
    message_sends: usize = 0,
    peer_batch_flushes: usize = 0,
    snapshot_sends: usize = 0,
    snapshot_submission_deferrals: usize = 0,
    snapshot_backoff_skips: usize = 0,

    fn add(self: *TransportFlushStats, other: TransportFlushStats) void {
        self.message_sends += other.message_sends;
        self.peer_batch_flushes += other.peer_batch_flushes;
        self.snapshot_sends += other.snapshot_sends;
        self.snapshot_submission_deferrals += other.snapshot_submission_deferrals;
        self.snapshot_backoff_skips += other.snapshot_backoff_skips;
    }
};

fn summarizeReady(group_id: core.types.GroupId, local_node_id: core.types.NodeId, ready: core.Ready) backpressure_iface.ReadyPressure {
    const transport = transportPressure(local_node_id, ready.messages);
    return .{
        .group_id = group_id,
        .message_count = transport.count,
        .message_bytes = transport.bytes,
        .committed_entries = ready.committed_entries.len,
        .committed_entry_bytes = core.types.entriesApproxEncodedSize(ready.committed_entries),
        .unstable_entries = ready.entries.len,
        .unstable_entry_bytes = core.types.entriesApproxEncodedSize(ready.entries),
        .has_snapshot = ready.snapshot != null,
        .snapshot_bytes = if (ready.snapshot) |snapshot| snapshot.data.len else 0,
    };
}

/// The messages a Ready puts in the transport outbox, as handleAsyncReady and
/// handleLocalStorageAppend publish them: an asynchronous Ready's remote
/// messages travel inside storage_append.responses, so the wrapper itself
/// counts for nothing and each remote response counts for one, with its
/// entries and snapshot. storage_apply and local responses stay on this node.
fn transportPressure(local_node_id: core.types.NodeId, messages: []const core.Message) struct { count: usize, bytes: usize } {
    var count: usize = 0;
    var bytes: usize = 0;
    for (messages) |msg| switch (msg.msg_type) {
        .storage_append => for (msg.responses) |response| {
            if (core.message.isLocalStorageThread(response.to) or response.to == local_node_id) continue;
            count +|= 1;
            bytes +|= approxMessagesSize(&.{response});
        },
        .storage_apply => {},
        else => {
            count +|= 1;
            bytes +|= approxMessagesSize(&.{msg});
        },
    };
    return .{ .count = count, .bytes = bytes };
}

fn approxMessagesSize(messages: []const core.Message) usize {
    var total: usize = 0;
    for (messages) |msg| {
        total += 64;
        total += msg.context.len;
        total += core.types.entriesApproxEncodedSize(msg.entries);
        if (msg.snapshot) |snapshot| total += snapshot.data.len;
    }
    return total;
}

fn approxReadStatesSize(read_states: []const core.ReadState) usize {
    var total: usize = 0;
    for (read_states) |read_state| total += 16 + read_state.request_ctx.len;
    return total;
}

fn ownedMessageBytes(messages: []const core.Message) usize {
    var bytes: usize = 0;
    for (messages) |msg| {
        bytes +|= @sizeOf(core.Message) +| msg.context.len +| core.types.entriesApproxEncodedSize(msg.entries);
        if (msg.snapshot) |snapshot| if (snapshot.shared_data == null) {
            bytes +|= snapshot.data.len;
        };
        bytes +|= ownedMessageBytes(msg.responses);
    }
    return bytes;
}

test "async Ready outbound pressure counts the remote messages inside storage_append" {
    var payload: [256]u8 = @splat('p');
    var entries = [_]core.Entry{.{ .term = 1, .index = 4, .data = &payload }};
    var responses: [9]core.Message = undefined;
    for (responses[0..8], 0..) |*response, peer| response.* = .{
        .msg_type = .append_entries,
        .from = 1,
        .to = 2 + @as(core.types.NodeId, @intCast(peer)),
        .term = 1,
        .entries = &entries,
    };
    // A response this node steps itself never enters the outbox.
    responses[8] = .{ .msg_type = .append_entries_response, .from = 1, .to = 1, .term = 1 };
    var messages = [_]core.Message{
        .{ .msg_type = .storage_append, .from = 1, .to = core.message.LocalAppendThread, .responses = &responses },
        .{ .msg_type = .storage_apply, .from = 1, .to = core.message.LocalApplyThread, .entries = &entries },
    };
    const pressure = summarizeReady(7, 1, .{ .messages = &messages });
    try std.testing.expectEqual(@as(usize, 8), pressure.message_count);
    try std.testing.expectEqual(approxMessagesSize(responses[0..8]), pressure.message_bytes);
    try std.testing.expect(pressure.message_bytes >= 8 * payload.len);
}

test "snapshot candidate coalescing ignores later read-only apply work" {
    var host = MultiRaft.init(std.testing.allocator, .{ .applied_log_retained_entries = 2 }, .{});
    defer host.deinit();
    try host.group_incarnations.put(std.testing.allocator, 7, 1);

    var entries = [_]core.Entry{.{ .term = 1, .index = 5 }};
    var read_states = [_]core.ReadState{.{ .index = 5, .request_ctx = &.{} }};
    const tasks = [_]PendingApplyTask{
        .{ .group_id = 7, .snapshot = null, .entries = &entries, .read_states = &.{}, .conf_state = .{}, .approx_bytes = 0 },
        .{ .group_id = 7, .snapshot = null, .entries = &.{}, .read_states = &read_states, .conf_state = null, .approx_bytes = 0 },
    };

    try std.testing.expect(!host.scheduleAppliedLogCompaction(&tasks));
    const candidate = host.snapshot_candidates.get(7) orelse return error.MissingSnapshotCandidate;
    try std.testing.expectEqual(@as(core.types.Index, 5), candidate.applied_index);
}

test "snapshot candidate keeps configuration at its applied index" {
    var host = MultiRaft.init(std.testing.allocator, .{ .applied_log_retained_entries = 2 }, .{});
    defer host.deinit();
    try host.group_incarnations.put(std.testing.allocator, 8, 1);

    var voters_at_five = [_]core.types.NodeId{1};
    var entries_at_five = [_]core.Entry{.{ .term = 1, .index = 5 }};
    const applied_at_five = [_]PendingApplyTask{.{
        .group_id = 8,
        .snapshot = null,
        .entries = &entries_at_five,
        .read_states = &.{},
        .conf_state = .{ .voters = voters_at_five[0..] },
        .approx_bytes = 0,
    }};

    try std.testing.expect(!host.scheduleAppliedLogCompaction(&applied_at_five));
    voters_at_five[0] = 99;

    const candidate_at_five = host.snapshot_candidates.get(8) orelse return error.MissingSnapshotCandidate;
    try std.testing.expectEqualSlices(core.types.NodeId, &.{1}, candidate_at_five.conf_state.voters);

    var voters_at_six = [_]core.types.NodeId{ 1, 2 };
    var entries_at_six = [_]core.Entry{.{ .term = 1, .index = 6 }};
    const applied_at_six = [_]PendingApplyTask{.{
        .group_id = 8,
        .snapshot = null,
        .entries = &entries_at_six,
        .read_states = &.{},
        .conf_state = .{ .voters = voters_at_six[0..] },
        .approx_bytes = 0,
    }};

    try std.testing.expect(!host.scheduleAppliedLogCompaction(&applied_at_six));
    const candidate_at_six = host.snapshot_candidates.get(8) orelse return error.MissingSnapshotCandidate;
    try std.testing.expectEqual(@as(core.types.Index, 6), candidate_at_six.applied_index);
    try std.testing.expectEqualSlices(core.types.NodeId, &.{ 1, 2 }, candidate_at_six.conf_state.voters);
}

const GroupBatchBuilder = struct {
    group_id: core.types.GroupId,
    messages: std.ArrayListUnmanaged(core.Message) = .empty,

    pub fn deinit(self: *GroupBatchBuilder, alloc: std.mem.Allocator) void {
        self.messages.deinit(alloc);
        self.* = undefined;
    }
};

const PeerBatchBuilder = struct {
    peer_id: core.types.NodeId,
    groups: std.ArrayListUnmanaged(GroupBatchBuilder) = .empty,
    group_indexes: std.AutoHashMapUnmanaged(core.types.GroupId, usize) = .empty,

    pub fn deinit(self: *PeerBatchBuilder, alloc: std.mem.Allocator) void {
        for (self.groups.items) |*group| group.deinit(alloc);
        self.groups.deinit(alloc);
        self.group_indexes.deinit(alloc);
        self.* = undefined;
    }
};

const TransportOutbox = struct {
    /// Latency-sensitive Raft control traffic. Snapshots never enter this FIFO.
    items: std.ArrayListUnmanaged(OutboundMessage) = .empty,
    /// Backoff-aware snapshot lane with an independent fair scan cursor.
    snapshot_items: std.ArrayListUnmanaged(OutboundMessage) = .empty,
    snapshot_cursor: usize = 0,
    approx_bytes: usize = 0,

    pub fn deinit(self: *TransportOutbox, alloc: std.mem.Allocator) void {
        for (self.items.items) |*item| item.message.deinit(alloc);
        for (self.snapshot_items.items) |*item| item.message.deinit(alloc);
        self.items.deinit(alloc);
        self.snapshot_items.deinit(alloc);
        self.* = undefined;
    }

    fn appendMessage(
        self: *TransportOutbox,
        alloc: std.mem.Allocator,
        group_id: core.types.GroupId,
        incarnation: u64,
        msg: core.Message,
    ) !void {
        const msg_bytes = approxMessagesSize(&.{msg});
        const lane = if (msg.msg_type == .snapshot) &self.snapshot_items else &self.items;
        try lane.append(alloc, .{
            .group_id = group_id,
            .incarnation = incarnation,
            .message = try msg.clone(alloc),
        });
        self.approx_bytes += msg_bytes;
    }

    fn appendMessages(
        self: *TransportOutbox,
        alloc: std.mem.Allocator,
        group_id: core.types.GroupId,
        incarnation: u64,
        messages: []const core.Message,
    ) !void {
        var control_count: usize = 0;
        var snapshot_count: usize = 0;
        for (messages) |msg| {
            if (msg.msg_type == .snapshot)
                snapshot_count += 1
            else
                control_count += 1;
        }
        try self.items.ensureUnusedCapacity(alloc, control_count);
        try self.snapshot_items.ensureUnusedCapacity(alloc, snapshot_count);
        for (messages) |msg| {
            const msg_bytes = approxMessagesSize(&.{msg});
            const lane = if (msg.msg_type == .snapshot) &self.snapshot_items else &self.items;
            lane.appendAssumeCapacity(.{
                .group_id = group_id,
                .incarnation = incarnation,
                .message = try msg.clone(alloc),
            });
            self.approx_bytes += msg_bytes;
        }
    }

    fn drainInto(self: *TransportOutbox, alloc: std.mem.Allocator, dst: *TransportOutbox) !void {
        if (self.isEmpty()) return;
        try dst.items.ensureUnusedCapacity(alloc, self.items.items.len);
        try dst.snapshot_items.ensureUnusedCapacity(alloc, self.snapshot_items.items.len);
        for (self.items.items) |item| dst.items.appendAssumeCapacity(item);
        for (self.snapshot_items.items) |item| dst.snapshot_items.appendAssumeCapacity(item);
        dst.approx_bytes += self.approx_bytes;
        self.items.clearRetainingCapacity();
        self.snapshot_items.clearRetainingCapacity();
        self.snapshot_cursor = 0;
        self.approx_bytes = 0;
    }

    fn len(self: *const TransportOutbox) usize {
        return self.items.items.len + self.snapshot_items.items.len;
    }

    fn controlLen(self: *const TransportOutbox) usize {
        return self.items.items.len;
    }

    fn snapshotLen(self: *const TransportOutbox) usize {
        return self.snapshot_items.items.len;
    }

    fn isEmpty(self: *const TransportOutbox) bool {
        return self.len() == 0;
    }

    fn approxBytes(self: *const TransportOutbox) usize {
        return self.approx_bytes;
    }

    fn flush(self: *TransportOutbox, alloc: std.mem.Allocator, hooks: RuntimeHooks) !TransportFlushStats {
        if (self.items.items.len == 0) return .{};
        // Only acknowledged submissions cross the ownership boundary. The
        // caller restores every unaccepted entry to the pending outbox.
        defer self.consumeAccepted(alloc);

        var stats: TransportFlushStats = .{};

        const transport = hooks.transport orelse return stats;

        if (!transport.supportsPeerBatches()) {
            for (self.items.items) |*item| {
                try transport.sendMessages(item.group_id, &.{item.message});
                item.accepted = true;
                stats.message_sends += 1;
            }
            return stats;
        }

        var peer_builders = std.ArrayListUnmanaged(PeerBatchBuilder).empty;
        defer {
            for (peer_builders.items) |*peer| peer.deinit(alloc);
            peer_builders.deinit(alloc);
        }

        var peer_indexes: std.AutoHashMapUnmanaged(core.types.NodeId, usize) = .empty;
        defer peer_indexes.deinit(alloc);
        for (self.items.items) |item| {
            if (item.accepted) continue;
            const peer_entry = try peer_indexes.getOrPut(alloc, item.message.to);
            if (!peer_entry.found_existing) {
                peer_entry.value_ptr.* = peer_builders.items.len;
                try peer_builders.append(alloc, .{ .peer_id = item.message.to });
            }
            const peer = &peer_builders.items[peer_entry.value_ptr.*];
            const group_entry = try peer.group_indexes.getOrPut(alloc, item.group_id);
            if (!group_entry.found_existing) {
                group_entry.value_ptr.* = peer.groups.items.len;
                try peer.groups.append(alloc, .{ .group_id = item.group_id });
            }
            const group_idx = group_entry.value_ptr.*;

            try peer.groups.items[group_idx].messages.append(alloc, item.message);
        }

        if (peer_builders.items.len == 0) return stats;

        var peer_batches = try alloc.alloc(transport_iface.PeerBatch, peer_builders.items.len);
        defer alloc.free(peer_batches);

        var total_group_count: usize = 0;
        var total_message_count: usize = 0;
        for (peer_builders.items) |peer| {
            total_group_count += peer.groups.items.len;
            for (peer.groups.items) |group| total_message_count += group.messages.items.len;
        }

        const group_batches = try alloc.alloc(transport_iface.GroupMessageBatch, total_group_count);
        defer alloc.free(group_batches);
        const message_buffer = try alloc.alloc(core.Message, total_message_count);
        defer alloc.free(message_buffer);

        var next_group_index: usize = 0;
        var next_message_index: usize = 0;
        for (peer_builders.items, 0..) |*peer, i| {
            const peer_group_start = next_group_index;

            for (peer.groups.items, 0..) |*group, j| {
                const message_start = next_message_index;
                const message_end = message_start + group.messages.items.len;
                std.mem.copyForwards(core.Message, message_buffer[message_start..message_end], group.messages.items);
                group_batches[next_group_index] = .{
                    .group_id = group.group_id,
                    .messages = message_buffer[message_start..message_end],
                };
                _ = j;
                next_group_index += 1;
                next_message_index = message_end;
            }

            peer_batches[i] = .{
                .peer_id = peer.peer_id,
                .groups = group_batches[peer_group_start..next_group_index],
            };
        }

        try transport.sendPeerBatches(peer_batches);
        stats.peer_batch_flushes += 1;
        for (peer_batches) |peer_batch| {
            for (peer_batch.groups) |group_batch| {
                stats.message_sends += group_batch.messages.len;
            }
        }
        for (self.items.items) |*item| {
            item.accepted = true;
        }
        return stats;
    }

    fn flushSnapshotsBudgeted(
        self: *TransportOutbox,
        alloc: std.mem.Allocator,
        hooks: RuntimeHooks,
        max_submissions: usize,
        max_scans: usize,
        now_ns: u64,
        synchronous_completions: *std.ArrayListUnmanaged(snapshot_transport_iface.SnapshotCompletion),
        accepted_submissions: *std.ArrayListUnmanaged(snapshot_transport_iface.SnapshotAttemptKey),
    ) !TransportFlushStats {
        var stats: TransportFlushStats = .{};
        if (self.snapshot_items.items.len == 0 or max_submissions == 0 or max_scans == 0)
            return stats;
        const transport = hooks.snapshot_transport orelse return stats;
        try synchronous_completions.ensureUnusedCapacity(
            alloc,
            @min(max_submissions, self.snapshot_items.items.len),
        );
        try accepted_submissions.ensureUnusedCapacity(
            alloc,
            @min(max_submissions, self.snapshot_items.items.len),
        );

        var submissions: usize = 0;
        var scans: usize = 0;
        // Visit each entry at most once per runtime turn. In particular, a
        // zero retry hint means "retry on the next capacity wake-up", not a
        // hot loop that can immediately resubmit the same snapshot.
        const scan_budget = @min(max_scans, self.snapshot_items.items.len);
        while (self.snapshot_items.items.len > 0 and
            submissions < max_submissions and scans < scan_budget)
        {
            if (self.snapshot_cursor >= self.snapshot_items.items.len)
                self.snapshot_cursor = 0;
            const item = &self.snapshot_items.items[self.snapshot_cursor];
            scans += 1;
            if (item.retry_not_before_ns > now_ns) {
                stats.snapshot_backoff_skips += 1;
                self.snapshot_cursor = (self.snapshot_cursor + 1) % self.snapshot_items.items.len;
                continue;
            }

            const snapshot = item.message.snapshot orelse return error.MissingSnapshot;
            const outcome = try transport.submitSnapshot(.{
                .group_id = item.group_id,
                .incarnation = item.incarnation,
                .from = item.message.from,
                .to = item.message.to,
                .term = item.message.term,
                .attempt_generation = item.message.snapshot_attempt_generation,
                .snapshot = snapshot,
            });
            submissions += 1;
            switch (outcome) {
                .delivered, .accepted, .duplicate => {
                    if (outcome == .delivered) {
                        synchronous_completions.appendAssumeCapacity(.{
                            .group_id = item.group_id,
                            .incarnation = item.incarnation,
                            .from = item.message.from,
                            .to = item.message.to,
                            .term = item.message.term,
                            .attempt_generation = item.message.snapshot_attempt_generation,
                            .snapshot_index = snapshot.metadata.index,
                            .snapshot_term = snapshot.metadata.term,
                            .status = .delivered,
                        });
                    }
                    if (outcome == .accepted or outcome == .duplicate) {
                        accepted_submissions.appendAssumeCapacity(.{
                            .group_id = item.group_id,
                            .incarnation = item.incarnation,
                            .from = item.message.from,
                            .to = item.message.to,
                            .term = item.message.term,
                            .attempt_generation = item.message.snapshot_attempt_generation,
                            .snapshot_index = snapshot.metadata.index,
                            .snapshot_term = snapshot.metadata.term,
                        });
                    }
                    const item_bytes = approxMessagesSize(&.{item.message});
                    // Snapshot attempts are independent across groups. Use a
                    // swap removal so accepting one item remains O(1) even
                    // with thousands of lagging groups.
                    var accepted = self.snapshot_items.swapRemove(self.snapshot_cursor);
                    accepted.message.deinit(alloc);
                    self.approx_bytes -= item_bytes;
                    if (outcome != .duplicate) stats.snapshot_sends += 1;
                    if (self.snapshot_items.items.len == 0)
                        self.snapshot_cursor = 0
                    else
                        self.snapshot_cursor %= self.snapshot_items.items.len;
                },
                .retry_later => |retry| {
                    const delay_ns = retry.retry_after_ms *| std.time.ns_per_ms;
                    item.retry_not_before_ns = now_ns +| delay_ns;
                    stats.snapshot_submission_deferrals += 1;
                    self.snapshot_cursor = (self.snapshot_cursor + 1) % self.snapshot_items.items.len;
                },
            }
        }
        return stats;
    }

    fn flushBudgeted(
        self: *TransportOutbox,
        alloc: std.mem.Allocator,
        hooks: RuntimeHooks,
        max_messages: usize,
        max_bytes: usize,
        max_snapshot_submissions: usize,
        max_snapshot_scans: usize,
        now_ns: u64,
        synchronous_completions: *std.ArrayListUnmanaged(snapshot_transport_iface.SnapshotCompletion),
        accepted_submissions: *std.ArrayListUnmanaged(snapshot_transport_iface.SnapshotAttemptKey),
    ) !TransportFlushStats {
        if (self.isEmpty()) return .{};

        var stats: TransportFlushStats = .{};
        const take_count = self.countWithinBudget(max_messages, max_bytes);
        if (take_count > 0) {
            var prefix = try self.takePrefix(alloc, take_count);
            defer {
                self.restorePrefix(&prefix);
                prefix.deinit(alloc);
            }
            stats.add(try prefix.flush(alloc, hooks));
        }

        stats.add(try self.flushSnapshotsBudgeted(
            alloc,
            hooks,
            max_snapshot_submissions,
            max_snapshot_scans,
            now_ns,
            synchronous_completions,
            accepted_submissions,
        ));
        return stats;
    }

    fn countWithinBudget(self: *const TransportOutbox, max_messages: usize, max_bytes: usize) usize {
        var count: usize = 0;
        var used_bytes: usize = 0;

        for (self.items.items) |item| {
            if (count >= max_messages) break;
            const msg_bytes = approxMessagesSize(&.{item.message});
            if (count > 0 and used_bytes + msg_bytes > max_bytes) break;
            used_bytes += msg_bytes;
            count += 1;
        }
        return count;
    }

    fn takePrefix(self: *TransportOutbox, alloc: std.mem.Allocator, count: usize) !TransportOutbox {
        var out = TransportOutbox{};
        errdefer out.deinit(alloc);

        try out.items.ensureTotalCapacity(alloc, count);
        var taken_bytes: usize = 0;
        for (self.items.items[0..count]) |item| {
            out.items.appendAssumeCapacity(item);
            taken_bytes += approxMessagesSize(&.{item.message});
        }
        out.approx_bytes = taken_bytes;

        const remaining = self.items.items.len - count;
        std.mem.copyForwards(OutboundMessage, self.items.items[0..remaining], self.items.items[count..]);
        self.items.items.len = remaining;
        self.approx_bytes -= taken_bytes;

        return out;
    }

    fn restorePrefix(self: *TransportOutbox, prefix: *TransportOutbox) void {
        if (prefix.items.items.len == 0) return;
        std.debug.assert(self.items.capacity - self.items.items.len >= prefix.items.items.len);
        const prefix_len = prefix.items.items.len;
        const old_len = self.items.items.len;
        self.items.items.len += prefix_len;
        std.mem.copyBackwards(
            OutboundMessage,
            self.items.items[prefix_len .. prefix_len + old_len],
            self.items.items[0..old_len],
        );
        @memcpy(self.items.items[0..prefix_len], prefix.items.items);
        self.approx_bytes += prefix.approx_bytes;
        prefix.items.items.len = 0;
        prefix.approx_bytes = 0;
    }

    fn consumeAccepted(self: *TransportOutbox, alloc: std.mem.Allocator) void {
        var retained: usize = 0;
        var retained_bytes: usize = 0;
        for (self.items.items, 0..) |*item, index| {
            if (item.accepted) {
                item.message.deinit(alloc);
                continue;
            }
            item.accepted = false;
            retained_bytes += approxMessagesSize(&.{item.message});
            if (retained != index) self.items.items[retained] = item.*;
            retained += 1;
        }
        self.items.items.len = retained;
        self.approx_bytes = retained_bytes;
    }

    fn clear(self: *TransportOutbox, alloc: std.mem.Allocator) void {
        for (self.items.items) |*item| item.message.deinit(alloc);
        for (self.snapshot_items.items) |*item| item.message.deinit(alloc);
        self.items.clearRetainingCapacity();
        self.snapshot_items.clearRetainingCapacity();
        self.snapshot_cursor = 0;
        self.approx_bytes = 0;
    }
};

test "snapshot submission backpressure cannot starve control traffic and honors retry deadlines" {
    const Recorder = struct {
        control_messages: usize = 0,
        snapshot_submissions: usize = 0,
        deferrals_remaining: usize = std.math.maxInt(usize),
        retry_after_ms: u64 = 1_000,

        fn transport(self: *@This()) transport_iface.Transport {
            return .{ .ptr = self, .vtable = &.{ .send_messages = sendMessages } };
        }

        fn snapshotTransport(self: *@This()) snapshot_transport_iface.SnapshotTransport {
            return .{
                .ptr = self,
                .sender = .{ .asynchronous = .{
                    .submit_snapshot = submitSnapshot,
                    .drain_completions = drainCompletions,
                    .cancel_submission = cancelSubmission,
                } },
                .vtable = &.{},
            };
        }

        fn sendMessages(ptr: *anyopaque, _: core.types.GroupId, messages: []const core.Message) !void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.control_messages += messages.len;
        }

        fn submitSnapshot(
            ptr: *anyopaque,
            _: snapshot_transport_iface.SnapshotSendRequest,
        ) !snapshot_transport_iface.AsyncSnapshotSubmitResult {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.snapshot_submissions += 1;
            if (self.deferrals_remaining > 0) {
                self.deferrals_remaining -= 1;
                return .{ .retry_later = .{ .retry_after_ms = self.retry_after_ms } };
            }
            return .accepted;
        }

        fn drainCompletions(_: *anyopaque, _: []snapshot_transport_iface.SnapshotCompletion) usize {
            return 0;
        }

        fn cancelSubmission(_: *anyopaque, _: snapshot_transport_iface.SnapshotAttemptKey) void {}
    };

    var recorder: Recorder = .{};
    var outbox: TransportOutbox = .{};
    defer outbox.deinit(std.testing.allocator);
    var synchronous_completions = std.ArrayListUnmanaged(snapshot_transport_iface.SnapshotCompletion).empty;
    defer synchronous_completions.deinit(std.testing.allocator);
    var accepted_submissions = std.ArrayListUnmanaged(snapshot_transport_iface.SnapshotAttemptKey).empty;
    defer accepted_submissions.deinit(std.testing.allocator);
    for (0..70) |index| {
        try outbox.appendMessage(std.testing.allocator, @intCast(index + 1), 1, .{
            .msg_type = .snapshot,
            .from = 1,
            .to = @intCast(index + 2),
            .term = 5,
            .snapshot_attempt_generation = @intCast(index + 1),
            .snapshot = .{
                .metadata = .{ .index = @intCast(index + 10), .term = 4 },
                .data = @constCast("x"),
            },
        });
    }
    // This message was appended after a backlog larger than the production
    // control quantum. It must still use the independent control lane now.
    try outbox.appendMessage(std.testing.allocator, 999, 1, .{
        .msg_type = .heartbeat,
        .from = 1,
        .to = 2,
        .term = 5,
    });
    const first = try outbox.flushBudgeted(
        std.testing.allocator,
        .{ .transport = recorder.transport(), .snapshot_transport = recorder.snapshotTransport() },
        64,
        512 * 1024,
        2,
        32,
        1_000,
        &synchronous_completions,
        &accepted_submissions,
    );
    try std.testing.expectEqual(@as(usize, 1), recorder.control_messages);
    try std.testing.expectEqual(@as(usize, 2), recorder.snapshot_submissions);
    try std.testing.expectEqual(@as(usize, 1), first.message_sends);
    try std.testing.expectEqual(@as(usize, 2), first.snapshot_submission_deferrals);
    try std.testing.expectEqual(@as(usize, 0), outbox.controlLen());
    try std.testing.expectEqual(@as(usize, 70), outbox.snapshotLen());

    // A one-item lane proves the hint is an eligibility deadline rather than
    // a spin-loop suggestion.
    var deadline_recorder: Recorder = .{ .deferrals_remaining = 1 };
    var deadline_outbox: TransportOutbox = .{};
    defer deadline_outbox.deinit(std.testing.allocator);
    try deadline_outbox.appendMessage(std.testing.allocator, 7, 1, .{
        .msg_type = .snapshot,
        .from = 1,
        .to = 2,
        .term = 5,
        .snapshot_attempt_generation = 1,
        .snapshot = .{ .metadata = .{ .index = 10, .term = 4 }, .data = @constCast("x") },
    });
    _ = try deadline_outbox.flushBudgeted(
        std.testing.allocator,
        .{ .snapshot_transport = deadline_recorder.snapshotTransport() },
        0,
        0,
        1,
        1,
        5_000,
        &synchronous_completions,
        &accepted_submissions,
    );
    const early = try deadline_outbox.flushBudgeted(
        std.testing.allocator,
        .{ .snapshot_transport = deadline_recorder.snapshotTransport() },
        0,
        0,
        1,
        1,
        5_000 + 999 * std.time.ns_per_ms,
        &synchronous_completions,
        &accepted_submissions,
    );
    try std.testing.expectEqual(@as(usize, 1), deadline_recorder.snapshot_submissions);
    try std.testing.expectEqual(@as(usize, 1), early.snapshot_backoff_skips);
    _ = try deadline_outbox.flushBudgeted(
        std.testing.allocator,
        .{ .snapshot_transport = deadline_recorder.snapshotTransport() },
        0,
        0,
        1,
        1,
        5_000 + std.time.ns_per_s,
        &synchronous_completions,
        &accepted_submissions,
    );
    try std.testing.expectEqual(@as(usize, 2), deadline_recorder.snapshot_submissions);
    try std.testing.expect(deadline_outbox.isEmpty());
}

test "synchronous snapshot submission emits an exact delivery completion" {
    const Recorder = struct {
        sends: usize = 0,

        fn snapshotTransport(self: *@This()) snapshot_transport_iface.SnapshotTransport {
            return .{
                .ptr = self,
                .sender = .{ .synchronous = sendSnapshot },
                .vtable = &.{},
            };
        }

        fn sendSnapshot(
            ptr: *anyopaque,
            _: snapshot_transport_iface.SnapshotSendRequest,
        ) !void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.sends += 1;
        }
    };

    var recorder = Recorder{};
    var outbox = TransportOutbox{};
    defer outbox.deinit(std.testing.allocator);
    try outbox.appendMessage(std.testing.allocator, 41, 9, .{
        .msg_type = .snapshot,
        .from = 1,
        .to = 2,
        .term = 7,
        .snapshot_attempt_generation = 13,
        .snapshot = .{
            .metadata = .{ .index = 101, .term = 6 },
            .data = @constCast("snapshot"),
        },
    });
    var completions = std.ArrayListUnmanaged(snapshot_transport_iface.SnapshotCompletion).empty;
    defer completions.deinit(std.testing.allocator);
    var accepted_submissions = std.ArrayListUnmanaged(snapshot_transport_iface.SnapshotAttemptKey).empty;
    defer accepted_submissions.deinit(std.testing.allocator);

    const stats = try outbox.flushBudgeted(
        std.testing.allocator,
        .{ .snapshot_transport = recorder.snapshotTransport() },
        0,
        0,
        1,
        1,
        0,
        &completions,
        &accepted_submissions,
    );

    try std.testing.expect(outbox.isEmpty());
    try std.testing.expectEqual(@as(usize, 1), recorder.sends);
    try std.testing.expectEqual(@as(usize, 1), stats.snapshot_sends);
    try std.testing.expectEqual(@as(usize, 1), completions.items.len);
    const completion = completions.items[0];
    try std.testing.expectEqual(@as(core.types.GroupId, 41), completion.group_id);
    try std.testing.expectEqual(@as(u64, 9), completion.incarnation);
    try std.testing.expectEqual(@as(core.types.Term, 7), completion.term);
    try std.testing.expectEqual(@as(u64, 13), completion.attempt_generation);
    try std.testing.expectEqual(@as(core.types.Index, 101), completion.snapshot_index);
    try std.testing.expectEqual(snapshot_transport_iface.SnapshotCompletionStatus.delivered, completion.status);
}

test "multi raft queued preparation retry fences its group without stalling healthy reads" {
    const Fixture = struct {
        failure: ?anyerror = error.CatalogPublicationProofPending,
        blocked_attempts: usize = 0,
        applied: [2]u64 = .{ 0, 0 },
        fn apply(ptr: *anyopaque, group: u64, _: ?core.types.Snapshot, _: []const core.Entry, reads: []const core.ReadState) !void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            const index: usize = if (group == 7) 0 else 1;
            if (group == 7) {
                self.blocked_attempts += 1;
                if (self.failure) |err| return err;
            }
            try std.testing.expectEqual(@as(usize, 1), reads.len);
            try std.testing.expect(reads[0].index > self.applied[index]);
            self.applied[index] = reads[0].index;
        }
        fn retry(_: *anyopaque, group: u64, err: anyerror) bool {
            return group == 7 and err == error.CatalogPublicationProofPending;
        }
    };
    var fixture: Fixture = .{};
    var worker = @import("apply_worker.zig").QueuedApplyWorker.init(std.testing.allocator, .{
        .ptr = &fixture,
        .vtable = &.{ .apply_ready = Fixture.apply, .is_apply_retryable = Fixture.retry },
    });
    defer worker.deinit();
    var runtime = MultiRaft.init(std.testing.allocator, .{ .applied_log_retained_entries = 0 }, .{ .apply_queue = worker.queue() });
    defer runtime.deinit();
    // Read-only retained tasks exercise the same per-group queue fence without
    // manufacturing uncommitted log entries or early applied acknowledgments.
    try runtime.enqueueApply(7, null, &.{}, &.{.{ .index = 1, .request_ctx = @constCast("first") }}, .{});
    try runtime.enqueueApply(7, null, &.{}, &.{.{ .index = 2, .request_ctx = @constCast("later") }}, .{});
    try runtime.enqueueApply(8, null, &.{}, &.{.{ .index = 10, .request_ctx = @constCast("healthy") }}, .{});
    try runtime.flushPendingApply();
    try std.testing.expectEqual([2]u64{ 0, 10 }, fixture.applied);
    try std.testing.expectEqual(@as(usize, 1), fixture.blocked_attempts);
    try std.testing.expectEqual(@as(usize, 2), runtime.pending_apply.items.len);
    try std.testing.expectEqual(@as(usize, 0), worker.tasks.items.len);
    fixture.failure = null;
    try runtime.flushPendingApply();
    try std.testing.expectEqual([2]u64{ 2, 10 }, fixture.applied);
    try std.testing.expectEqual(@as(usize, 0), runtime.pending_apply.items.len);
    fixture.failure = error.InvalidCatalogRecord;
    try runtime.enqueueApply(7, null, &.{}, &.{.{ .index = 3, .request_ctx = @constCast("corrupt") }}, .{});
    try runtime.enqueueApply(8, null, &.{}, &.{.{ .index = 11, .request_ctx = @constCast("healthy") }}, .{});
    try std.testing.expectError(error.InvalidCatalogRecord, runtime.flushPendingApply());
    try std.testing.expectEqual([2]u64{ 2, 10 }, fixture.applied);
    try std.testing.expectEqual(@as(usize, 2), runtime.pending_apply.items.len);
    try std.testing.expectEqual(@as(usize, 0), worker.tasks.items.len);
    fixture.failure = null;
    try runtime.flushPendingApply();
    try std.testing.expectEqual([2]u64{ 3, 11 }, fixture.applied);
}

test "multi raft persistently blocked group backs off while healthy groups apply every round" {
    const Fixture = struct {
        blocked: bool = true,
        blocked_attempts: usize = 0,
        blocked_applied: u64 = 0,
        healthy_applied: u64 = 0,
        fn apply(ptr: *anyopaque, group: u64, _: ?core.types.Snapshot, _: []const core.Entry, reads: []const core.ReadState) !void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            if (group == 7) {
                self.blocked_attempts += 1;
                if (self.blocked) return error.ApplyStoreGroupRetired;
                self.blocked_applied = reads[0].index;
            } else self.healthy_applied = reads[0].index;
        }
        fn retry(_: *anyopaque, _: u64, err: anyerror) bool {
            return err == error.ApplyStoreGroupRetired;
        }
        fn isBlocked(_: *anyopaque, _: u64, err: anyerror) bool {
            return err == error.ApplyStoreGroupRetired;
        }
    };
    var fixture: Fixture = .{};
    var runtime = MultiRaft.init(std.testing.allocator, .{ .applied_log_retained_entries = 0 }, .{ .state_machine = .{ .ptr = &fixture, .vtable = &.{ .apply_ready = Fixture.apply, .is_apply_retryable = Fixture.retry, .is_apply_blocked = Fixture.isBlocked } } });
    defer runtime.deinit();
    try runtime.enqueueApply(7, null, &.{}, &.{.{ .index = 1, .request_ctx = @constCast("blocked") }}, .{});
    for (0..40) |round| {
        try runtime.enqueueApply(8, null, &.{}, &.{.{ .index = round + 1, .request_ctx = @constCast("healthy") }}, .{});
        try runtime.flushPendingApply();
        try std.testing.expectEqual(@as(u64, round + 1), fixture.healthy_applied);
    }
    // Attempts at rounds 1, 2, 4, 8, 16 and 32 rather than all forty.
    try std.testing.expectEqual(@as(usize, 6), fixture.blocked_attempts);
    try std.testing.expectEqual(@as(u64, 0), fixture.blocked_applied);
    // Once placement settles, the capped backoff still applies it promptly.
    fixture.blocked = false;
    for (0..16) |_| try runtime.flushPendingApply();
    try std.testing.expectEqual(@as(u64, 1), fixture.blocked_applied);
    try std.testing.expectEqual(@as(usize, 0), runtime.pending_apply.items.len);
}

test "multi raft productive retryable applies continue every round without backoff" {
    const Fixture = struct {
        remaining_pages: usize = 32,
        attempts: usize = 0,
        applied: u64 = 0,
        fn apply(ptr: *anyopaque, _: u64, _: ?core.types.Snapshot, _: []const core.Entry, reads: []const core.ReadState) !void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.attempts += 1;
            // Each attempt verifies one bounded page, then yields.
            if (self.remaining_pages != 0) {
                self.remaining_pages -= 1;
                return error.CatalogPublicationProofPending;
            }
            self.applied = reads[0].index;
        }
        fn retry(_: *anyopaque, _: u64, err: anyerror) bool {
            return err == error.CatalogPublicationProofPending;
        }
        fn blocked(_: *anyopaque, _: u64, _: anyerror) bool {
            return false;
        }
    };
    var fixture: Fixture = .{};
    var runtime = MultiRaft.init(std.testing.allocator, .{ .applied_log_retained_entries = 0 }, .{ .state_machine = .{ .ptr = &fixture, .vtable = &.{ .apply_ready = Fixture.apply, .is_apply_retryable = Fixture.retry, .is_apply_blocked = Fixture.blocked } } });
    defer runtime.deinit();
    try runtime.enqueueApply(7, null, &.{}, &.{.{ .index = 1, .request_ctx = @constCast("proof") }}, .{});
    for (0..33) |_| try runtime.flushPendingApply();
    try std.testing.expectEqual(@as(usize, 33), fixture.attempts);
    try std.testing.expectEqual(@as(u64, 1), fixture.applied);
    try std.testing.expectEqual(@as(usize, 0), runtime.pending_apply.items.len);
}

test "multi raft recovered snapshot precedes log replay and read states under retry" {
    const Fixture = struct {
        blocked: bool = true,
        applied: u64 = 5,
        snapshots: usize = 0,
        reads: usize = 0,
        fn apply(ptr: *anyopaque, _: u64, snapshot: ?core.types.Snapshot, entries: []const core.Entry, read_states: []const core.ReadState) !void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            if (snapshot) |value| {
                if (self.blocked) return error.StorageBusy;
                try std.testing.expectEqualStrings("native-cut-ten", value.data);
                self.applied = value.metadata.index;
                self.snapshots += 1;
            }
            for (entries) |entry| {
                try std.testing.expectEqual(self.applied + 1, entry.index);
                self.applied = entry.index;
            }
            for (read_states) |state| {
                try std.testing.expect(self.applied >= state.index);
                self.reads += 1;
            }
        }
        fn retryable(_: *anyopaque, _: u64, err: anyerror) bool {
            return err == error.StorageBusy;
        }
    };
    const alloc = std.testing.allocator;
    var fixture: Fixture = .{};
    var storage = core.MemoryStorage.init(alloc);
    defer storage.deinit();
    try storage.applySnapshot(.{ .metadata = .{ .index = 10, .term = 2, .conf_state = .{ .voters = @constCast(&[_]u64{1}) } }, .data = @constCast("native-cut-ten") });
    try storage.append(&.{ .{ .index = 11, .term = 2 }, .{ .index = 12, .term = 2 } });
    storage.setHardState(.{ .current_term = 2, .commit_index = 12 });
    var runtime = MultiRaft.init(alloc, .{}, .{ .state_machine = .{ .ptr = &fixture, .vtable = &.{ .apply_ready = Fixture.apply, .is_apply_retryable = Fixture.retryable } } });
    defer runtime.deinit();
    const descriptor: replica_mod.ReplicaDescriptor = .{
        .group = .{ .group_id = 7, .local_node_id = 1, .raft_config = .{ .id = 1, .group_id = 7, .peers = &.{1}, .applied = 5 }, .storage = storage.storage() },
        .recover_persisted_snapshot = true,
    };
    try std.testing.expect((try runtime.ensureReplica(descriptor)).created);
    try std.testing.expect(!(try runtime.ensureReplica(descriptor)).created);
    try std.testing.expectEqual(@as(usize, 1), runtime.pending_apply.items.len);
    _ = try runtime.processReady(7);
    try runtime.enqueueApply(7, null, &.{}, &.{.{ .index = 12, .request_ctx = @constCast("reader") }}, .{});
    try runtime.flushPendingApply();
    try std.testing.expectEqual(@as(u64, 5), fixture.applied);
    try std.testing.expectEqual(@as(usize, 0), fixture.reads);
    // Raft has adopted the recovered snapshot, but the state machine is still
    // at its recovered position; status must not report the snapshot.
    try std.testing.expectEqual(@as(u64, 5), runtime.groupStatus(7).?.applied_index);
    try std.testing.expectEqual(@as(usize, "native-cut-ten".len), runtime.pending_snapshot_bytes.load(.acquire));
    fixture.blocked = false;
    for (0..4) |_| _ = try runtime.processReady(7);
    try std.testing.expectEqual(@as(u64, 12), fixture.applied);
    try std.testing.expectEqual(@as(u64, 12), runtime.groupStatus(7).?.applied_index);
    try std.testing.expectEqual(@as(usize, 1), fixture.snapshots);
    try std.testing.expectEqual(@as(usize, 1), fixture.reads);
    try std.testing.expectEqual(@as(usize, 0), runtime.pending_snapshot_bytes.load(.acquire));
    try std.testing.expectEqual(@as(usize, 0), runtime.pending_apply.items.len);
}

test "multi raft recovered snapshot of an empty state machine reports nothing applied before install" {
    const Fixture = struct {
        blocked: bool = true,
        installed: u64 = 0,
        fn apply(ptr: *anyopaque, _: u64, snapshot: ?core.types.Snapshot, _: []const core.Entry, _: []const core.ReadState) !void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            if (snapshot) |value| {
                if (self.blocked) return error.StorageBusy;
                self.installed = value.metadata.index;
            }
        }
        fn retryable(_: *anyopaque, _: u64, err: anyerror) bool {
            return err == error.StorageBusy;
        }
    };
    const alloc = std.testing.allocator;
    var fixture: Fixture = .{};
    var storage = core.MemoryStorage.init(alloc);
    defer storage.deinit();
    // A fresh replica persisted snapshot 10, then crashed before installing
    // it: the state machine's recovered applied index is zero.
    try storage.applySnapshot(.{ .metadata = .{ .index = 10, .term = 2, .conf_state = .{ .voters = @constCast(&[_]u64{1}) } }, .data = @constCast("fresh-cut") });
    storage.setHardState(.{ .current_term = 2, .commit_index = 10 });
    var runtime = MultiRaft.init(alloc, .{}, .{ .state_machine = .{ .ptr = &fixture, .vtable = &.{ .apply_ready = Fixture.apply, .is_apply_retryable = Fixture.retryable } } });
    defer runtime.deinit();
    try std.testing.expect((try runtime.ensureReplica(.{
        .group = .{ .group_id = 9, .local_node_id = 1, .raft_config = .{ .id = 1, .group_id = 9, .peers = &.{1} }, .storage = storage.storage() },
        .recover_persisted_snapshot = true,
    })).created);
    try runtime.flushPendingApply();
    try std.testing.expectEqual(@as(u64, 0), fixture.installed);
    try std.testing.expectEqual(@as(u64, 0), runtime.groupStatus(9).?.applied_index);
    fixture.blocked = false;
    for (0..4) |_| try runtime.flushPendingApply();
    try std.testing.expectEqual(@as(u64, 10), fixture.installed);
    try std.testing.expectEqual(@as(u64, 10), runtime.groupStatus(9).?.applied_index);
}

test "multi raft deferred snapshots stay charged to the snapshot byte budget" {
    const Blocked = struct {
        fn apply(_: *anyopaque, group: u64, _: ?core.types.Snapshot, _: []const core.Entry, _: []const core.ReadState) !void {
            if (group == 41) return error.ApplyStoreGroupRetired;
        }
        fn blocked(_: *anyopaque, _: u64, err: anyerror) bool {
            return err == error.ApplyStoreGroupRetired;
        }
    };
    const alloc = std.testing.allocator;
    var stores: [4]core.MemoryStorage = undefined;
    for (&stores) |*store| {
        store.* = core.MemoryStorage.init(alloc);
        store.setHardState(.{ .current_term = 1, .voted_for = 2 });
        try store.setConfState(.{ .voters = @constCast(&[_]u64{ 1, 2, 3 }) });
    }
    defer for (&stores) |*store| store.deinit();
    var sink: u8 = 0;
    var runtime = MultiRaft.init(alloc, .{ .max_pending_apply_tasks = 1, .max_pending_snapshot_bytes = 10, .applied_log_retained_entries = 0 }, .{ .state_machine = .{ .ptr = &sink, .vtable = &.{ .apply_ready = Blocked.apply, .is_apply_retryable = Blocked.blocked, .is_apply_blocked = Blocked.blocked } } });
    defer runtime.deinit();
    for (&stores, 0..) |*store, i| try runtime.addGroup(.{ .group_id = 41 + i, .local_node_id = 1, .raft_config = .{ .id = 1, .group_id = 41 + i, .peers = &.{ 1, 2, 3 } }, .storage = store.storage() });
    var voters = [_]u64{ 1, 2, 3 };
    const receiver = runtime.snapshotReceiver();
    // Group 41's snapshot fills the one-task host queue and blocks; 42 and
    // 43 receive 3-byte snapshots that must wait, deferred.
    for ([_]u64{ 41, 42, 43 }) |group| {
        try receiver.receiveSnapshot(.{ .group_id = group, .from = 2, .term = 1, .locator = .{ .snapshot_id = "s" } }, .{ .metadata = .{ .index = 5, .term = 1, .conf_state = .{ .voters = try alloc.dupe(u64, &voters) } }, .data = try alloc.dupe(u8, "abc") });
        for (0..4) |_| _ = try runtime.drainReady(8);
    }
    try std.testing.expect(runtime.deferred_snapshots.contains(42));
    try std.testing.expect(runtime.deferred_snapshots.contains(43));
    // Nine admitted bytes stay resident: the deferred copies still hold their
    // admission, so a fourth snapshot cannot exceed the ten-byte budget.
    try std.testing.expectEqual(@as(usize, 9), runtime.pending_snapshot_bytes.load(.acquire));
    try std.testing.expectError(error.SnapshotAdmissionBackpressure, receiver.admitSnapshot(.{ .group_id = 44, .from = 2, .term = 1, .locator = .{ .snapshot_id = "s" } }, 3));
}

test "multi raft restarts with persisted snapshots larger than the pending apply budget" {
    const Fixture = struct {
        installed: [2]u64 = .{ 0, 0 },
        fn apply(ptr: *anyopaque, group: u64, snapshot: ?core.types.Snapshot, _: []const core.Entry, _: []const core.ReadState) !void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            if (snapshot) |value| self.installed[group - 7] = value.metadata.index;
        }
    };
    const alloc = std.testing.allocator;
    var fixture: Fixture = .{};
    const payload = "persisted-snapshot-larger-than-the-apply-budget";
    var stores: [2]core.MemoryStorage = undefined;
    for (&stores) |*store| {
        store.* = core.MemoryStorage.init(alloc);
        // Each replica persisted a snapshot, then crashed before installing it.
        try store.applySnapshot(.{ .metadata = .{ .index = 10, .term = 2, .conf_state = .{ .voters = @constCast(&[_]u64{1}) } }, .data = @constCast(payload) });
        store.setHardState(.{ .current_term = 2, .commit_index = 10 });
    }
    defer for (&stores) |*store| store.deinit();
    var runtime = MultiRaft.init(alloc, .{ .max_pending_apply_bytes = 8 }, .{ .state_machine = .{ .ptr = &fixture, .vtable = &.{ .apply_ready = Fixture.apply } } });
    defer runtime.deinit();
    for (&stores, 0..) |*store, i| {
        const group_id: core.types.GroupId = 7 + i;
        try std.testing.expect((try runtime.ensureReplica(.{
            .group = .{ .group_id = group_id, .local_node_id = 1, .raft_config = .{ .id = 1, .group_id = group_id, .peers = &.{1} }, .storage = store.storage() },
            .recover_persisted_snapshot = true,
        })).created);
    }
    // The empty queue takes the first snapshot; the second waits deferred.
    try std.testing.expectEqual(@as(usize, 1), runtime.pending_apply.items.len);
    try std.testing.expect(runtime.deferred_snapshots.contains(8));
    try std.testing.expect(runtime.group(8).?.raw_node.apply_paused);
    for (0..6) |_| {
        try runtime.flushPendingApply();
        _ = try runtime.drainReady(8);
    }
    try std.testing.expectEqual([2]u64{ 10, 10 }, fixture.installed);
    try std.testing.expect(!runtime.deferred_snapshots.contains(8));
    try std.testing.expectEqual(@as(u64, 10), runtime.groupStatus(7).?.applied_index);
    try std.testing.expectEqual(@as(u64, 10), runtime.groupStatus(8).?.applied_index);
    try std.testing.expectEqual(@as(usize, 0), runtime.pending_snapshot_bytes.load(.acquire));
}

test "multi raft recovered snapshot admission failure leaves no live replica" {
    var storage = core.MemoryStorage.init(std.testing.allocator);
    defer storage.deinit();
    try storage.applySnapshot(.{ .metadata = .{ .index = 10, .term = 2, .conf_state = .{ .voters = @constCast(&[_]u64{1}) } }, .data = @constCast("recovered") });
    storage.setHardState(.{ .current_term = 2, .commit_index = 10 });
    var runtime = MultiRaft.init(std.testing.allocator, .{ .max_pending_snapshot_bytes = 1 }, .{});
    defer runtime.deinit();
    const descriptor: replica_mod.ReplicaDescriptor = .{
        .group = .{ .group_id = 7, .local_node_id = 1, .raft_config = .{ .id = 1, .group_id = 7, .peers = &.{1}, .applied = 5 }, .storage = storage.storage() },
        .recover_persisted_snapshot = true,
    };
    try std.testing.expectError(error.SnapshotAdmissionBackpressure, runtime.ensureReplica(descriptor));
    try std.testing.expect(runtime.group(7) == null);
    try std.testing.expectEqual(@as(usize, 0), runtime.pending_apply.items.len);
    try std.testing.expectEqual(@as(usize, 0), runtime.pending_snapshot_bytes.load(.acquire));
    runtime.cfg.max_pending_snapshot_bytes = 1024;
    try std.testing.expect((try runtime.ensureReplica(descriptor)).created);
    try std.testing.expectEqual(@as(usize, 1), runtime.pending_apply.items.len);
    try std.testing.expect(runtime.removeGroup(7));
    try std.testing.expectEqual(@as(usize, 0), runtime.pending_snapshot_bytes.load(.acquire));
}

test "multi raft owns real groups" {
    var runtime = MultiRaft.init(std.testing.allocator, .{}, .{});
    defer runtime.deinit();

    var storage = core.MemoryStorage.init(std.testing.allocator);
    defer storage.deinit();

    var peers = [_]core.types.NodeId{1};
    try runtime.addGroup(.{
        .group_id = 11,
        .local_node_id = 1,
        .raft_config = .{
            .id = 1,
            .group_id = 11,
            .peers = peers[0..],
            .election_tick = 5,
            .heartbeat_tick = 1,
            .pre_vote = false,
        },
        .storage = storage.storage(),
    });

    try std.testing.expect(runtime.group(11) != null);
    runtime.tickAll();

    const ready_ids = try runtime.readyGroupIds(std.testing.allocator, 16);
    defer std.testing.allocator.free(ready_ids);
    try std.testing.expectEqual(@as(usize, 0), ready_ids.len);
    try std.testing.expect(runtime.removeGroup(11));
}

test "multi raft progress round drains ready work without advancing raft time" {
    const TransportCounter = struct {
        advance_time_calls: usize = 0,

        fn iface(self: *@This()) transport_iface.Transport {
            return .{
                .ptr = self,
                .vtable = &.{
                    .send_messages = sendMessages,
                    .advance_time_ms = advanceTimeMs,
                },
            };
        }

        fn sendMessages(_: *anyopaque, _: core.types.GroupId, _: []const core.Message) !void {}

        fn advanceTimeMs(ptr: *anyopaque, _: u64) !void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.advance_time_calls += 1;
        }
    };

    var transport = TransportCounter{};
    var runtime = MultiRaft.init(std.testing.allocator, .{}, .{ .transport = transport.iface() });
    defer runtime.deinit();

    var storage = core.MemoryStorage.init(std.testing.allocator);
    defer storage.deinit();

    var peers = [_]core.types.NodeId{1};
    try runtime.addGroup(.{
        .group_id = 12,
        .local_node_id = 1,
        .raft_config = .{
            .id = 1,
            .group_id = 12,
            .peers = peers[0..],
            .election_tick = 5,
            .heartbeat_tick = 1,
            .pre_vote = false,
        },
        .storage = storage.storage(),
    });
    try runtime.campaignGroup(12);

    const before = runtime.metricsSnapshot();
    const before_advance_time_calls = transport.advance_time_calls;
    const round = try runtime.runProgressRound(16);
    const after = runtime.metricsSnapshot();

    try std.testing.expect(round.processed_ready_steps > 0);
    try std.testing.expectEqual(@as(usize, 0), round.ticked_groups);
    try std.testing.expectEqual(before.rounds, after.rounds);
    try std.testing.expectEqual(before.virtual_round, after.virtual_round);
    try std.testing.expectEqual(before.virtual_time_ms, after.virtual_time_ms);
    try std.testing.expectEqual(before_advance_time_calls, transport.advance_time_calls);
}

test "snapshot worker startup failure leaves no task and can be drained" {
    if (@import("builtin").single_threaded) return error.SkipZigTest;
    var worker: SnapshotBuildWorker = .{ .io_impl = std.Io.Threaded.init(std.testing.failing_allocator, .{
        .async_limit = .nothing,
        .concurrent_limit = .limited(1),
    }) };
    defer worker.deinit();
    try std.testing.expectError(error.ConcurrencyUnavailable, worker.start());
    try std.testing.expect(worker.future == null);
}
