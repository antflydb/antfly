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
    // Reserve progress for other groups when one state machine is busy.
    max_group_apply_tasks: usize = std.math.maxInt(usize),
    max_group_apply_bytes: usize = std.math.maxInt(usize),
    max_pending_apply_tasks: usize = std.math.maxInt(usize),
    max_pending_apply_bytes: usize = std.math.maxInt(usize),
    /// Let synchronous groups use the storage worker for checkpoint and
    /// reclamation I/O. Ready persistence and acknowledgement stay synchronous.
    async_maintenance: bool = false,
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
    /// Optional applied payload high water mark. Compact to half this size
    /// when reached, even if the entry interval has not elapsed.
    applied_log_payload_high_water: usize = 0,
    applied_log_compaction_min_interval_entries: u64 = 4096,
    /// Only compact a stable group with one replica, including no learners.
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

const PendingApplyTask = struct {
    queued_ns: u64 = 0,
    attempts: u64 = 0,
    last_retry: ?anyerror = null,
    // Scratch links rebuilt before each drain; retained task ownership does not
    // depend on these indexes surviving compaction or group retirement.
    next_in_group: ?usize = null,
    completed: bool = false,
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
    learner_refresh: bool = false,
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

    fn takeReads(self: *const PendingPersistence, alloc: std.mem.Allocator, grp: *group_mod.Group, incarnation: ?u64) ![]core.ReadState {
        if (self.incarnation != incarnation) return &.{};
        if (self.kind != .ready) return grp.raw_node.takeDurableReadStates(alloc, self.operation.durable_index);
        // A new snapshot, membership or unapplied commit must go first.
        // Keep the entire Ready and all replication responses behind I/O.
        if (self.ready.snapshot != null or self.ready.conf_state != null or
            self.ready.committed_entries.len != 0 or MultiRaft.containsConfChange(self.ready.entries)) return &.{};
        return grp.raw_node.takeConfirmedReadStates(alloc, self.operation.durable_term, self.operation.durable_index);
    }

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
        return try self.installReplicaDescriptor(desc, null);
    }

    /// Publishes a descriptor whose admission is owned by an outer durable
    /// catalog transaction. This is the production Host/Reconciler boundary;
    /// it deliberately cannot write the runtime's optional standalone catalog.
    pub fn installDurableReplica(self: *MultiRaft, desc: replica_mod.ReplicaDescriptor) !replica_mod.EnsureReplicaResult {
        try self.validateReplicaAdmission(desc);
        return try self.installReplicaDescriptor(desc, null);
    }

    /// Downloads a checkpoint before a durable catalog publishes its replica.
    /// Only atomic byte admission and the transport are used during this phase.
    /// The result owns the locator used to qualify its downloaded bytes.
    pub fn prepareBootstrapSnapshot(self: *MultiRaft, desc: replica_mod.ReplicaDescriptor) !PreparedBootstrap {
        const bootstrap = switch (desc.bootstrap) {
            .fetch_snapshot => |value| value,
            else => return error.InvalidSnapshotBootstrap,
        };
        if (!bootstrap.fetch_immediately) return error.InvalidSnapshotBootstrap;
        const pinned = try bootstrap.clone(self.alloc);
        var prepared: PreparedBootstrap = .{
            .owner = self,
            .to = desc.group.local_node_id,
            .request = .{ .group_id = desc.group.group_id, .from = pinned.from, .term = pinned.term, .locator = pinned.locator },
        };
        errdefer prepared.deinit();
        const transport = self.hooks.snapshot_transport orelse return error.MissingSnapshotTransport;
        try transport.fetchSnapshot(prepared.request, prepared.receiver());
        if (prepared.snapshot == null) return error.InvalidSnapshotBootstrap;
        return prepared;
    }

    /// Install only the checkpoint downloaded for this exact catalog record.
    /// A rejected or superseded preparation releases its budget on deinit.
    pub fn installPreparedBootstrap(self: *MultiRaft, desc: replica_mod.ReplicaDescriptor, prepared: *const PreparedBootstrap) !replica_mod.EnsureReplicaResult {
        try self.validateReplicaAdmission(desc);
        if (prepared.owner != self or prepared.to != desc.group.local_node_id or prepared.snapshot == null) return error.InvalidSnapshotBootstrap;
        const b = switch (desc.bootstrap) {
            .fetch_snapshot => |value| value,
            else => return error.InvalidSnapshotBootstrap,
        };
        if (!b.fetch_immediately or !prepared.matches(.{ .group_id = desc.group.group_id, .from = b.from, .term = b.term, .locator = b.locator })) return error.InvalidSnapshotBootstrap;
        return self.installReplicaDescriptor(desc, prepared);
    }

    pub const PreparedBootstrap = struct {
        owner: *MultiRaft,
        to: u64,
        request: snapshot_transport_iface.SnapshotFetchRequest,
        reserved: ?usize = null,
        snapshot: ?core.types.Snapshot = null,
        authorization: []const u8 = &.{},

        pub fn deinit(self: *@This()) void {
            if (self.snapshot) |*snapshot| snapshot.deinit(self.owner.alloc);
            if (self.reserved) |bytes| self.owner.releaseSnapshotBytes(bytes);
            self.owner.alloc.free(self.authorization);
            self.owner.alloc.free(self.request.locator.snapshot_id);
            self.owner.alloc.free(self.request.locator.uri);
            self.* = undefined;
        }

        fn matches(self: *const @This(), req: snapshot_transport_iface.SnapshotFetchRequest) bool {
            const expected = self.request;
            return req.group_id == expected.group_id and req.from == expected.from and req.term == expected.term and
                req.locator.format == expected.locator.format and std.mem.eql(u8, req.locator.uri, expected.locator.uri) and std.mem.eql(u8, req.locator.snapshot_id, expected.locator.snapshot_id);
        }

        fn receiver(self: *@This()) snapshot_transport_iface.SnapshotReceiver {
            return .{ .ptr = self, .vtable = &.{ .admit_snapshot = admit, .cancel_snapshot_admission = cancel, .receive_snapshot = receive } };
        }

        fn admit(raw: *anyopaque, req: snapshot_transport_iface.SnapshotFetchRequest, bytes: usize) !void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            if (!self.matches(req) or self.snapshot != null or self.reserved != null) return error.InvalidSnapshotBootstrap;
            try self.owner.reserveSnapshotBytes(bytes);
            self.reserved = bytes;
        }

        fn cancel(raw: *anyopaque, bytes: usize) void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            std.debug.assert(self.reserved == bytes);
            self.owner.releaseSnapshotBytes(bytes);
            self.reserved = null;
        }

        fn receive(raw: *anyopaque, req: snapshot_transport_iface.SnapshotFetchRequest, snapshot: core.types.Snapshot) !void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            var owned = snapshot;
            errdefer owned.deinit(self.owner.alloc);
            if (!self.matches(req) or self.snapshot != null or self.reserved != owned.data.len or
                !req.admission_reserved or req.admitted_snapshot_bytes != owned.data.len or owned.metadata.index == 0) return error.InvalidSnapshotBootstrap;
            const authorization = try self.owner.alloc.dupe(u8, req.authorization);
            errdefer self.owner.alloc.free(authorization);
            try self.owner.attachSnapshotAdmission(&owned);
            self.reserved = null;
            self.snapshot = owned;
            self.authorization = authorization;
        }
    };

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
        if (self.applyBusy(desc.group.group_id)) return error.ApplyInFlight;
        return try self.installDurableReplica(desc);
    }

    fn installReplicaDescriptor(self: *MultiRaft, desc: replica_mod.ReplicaDescriptor, prepared: ?*const PreparedBootstrap) !replica_mod.EnsureReplicaResult {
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
                if (snapshot.data.len > self.cfg.max_single_apply_ready_bytes or
                    (!self.hasApplyCapacity(desc.group.group_id, 1, snapshot.data.len) and
                        !(self.pending_apply.items.len == 0 and self.cfg.max_pending_apply_tasks > 0 and
                            self.cfg.max_group_apply_tasks > 0))) return error.SnapshotAdmissionBackpressure;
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
                try self.enqueueApply(desc.group.group_id, snapshot, &.{}, &.{}, snapshot.metadata.conf_state);
                self.refreshQueueMetrics();
            }
        }

        switch (desc.bootstrap) {
            .empty, .persisted => {},
            .fetch_snapshot => |bootstrap| {
                if (bootstrap.fetch_immediately) {
                    if (prepared) |cut| {
                        try self.step(desc.group.group_id, .{ .msg_type = .snapshot, .from = bootstrap.from, .to = desc.group.local_node_id, .term = bootstrap.term, .snapshot = cut.snapshot.? });
                    } else try self.fetchSnapshot(.{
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

    pub fn applyBusy(self: *const MultiRaft, group_id: core.types.GroupId) bool {
        const machine = self.hooks.state_machine orelse return false;
        return machine.applyProgress(group_id) != .idle;
    }

    pub fn removeReplica(self: *MultiRaft, group_id: core.types.GroupId) !void {
        if (self.applyBusy(group_id)) return error.ApplyInFlight;
        if (!self.groups.contains(group_id)) return error.UnknownGroup;
        // The catalog is the durable admission record. Remove it before local
        // teardown so a catalog I/O failure leaves the hosted replica intact and
        // visible to the next reconciliation pass.
        if (self.hooks.replica_catalog) |catalog| _ = try catalog.removeReplica(group_id);
        std.debug.assert(self.removeGroup(group_id));
        if (self.hooks.group_storage) |group_storage| group_storage.retireGroup(group_id);
    }

    /// Exact physical-retirement journals remove catalog discovery only after
    /// durable unlink. Stop this replica without changing that catalog proof.
    /// A canceled snapshot worker must finish before its root can be renamed.
    pub fn retireReplicaPreservingCatalog(self: *MultiRaft, group_id: core.types.GroupId) !void {
        if (self.applyBusy(group_id)) return error.ApplyInFlight;
        const incarnation = self.group_incarnations.get(group_id) orelse return;
        if (self.snapshot_worker) |worker| {
            worker.retireGroup(group_id, incarnation);
            if (worker.isBuildingGroup(group_id, incarnation)) return error.ReplicaRetirementSnapshotBusy;
        }
        std.debug.assert(self.removeGroup(group_id));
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
        if (self.applyBusy(group_id)) return false;
        const incarnation = self.group_incarnations.get(group_id) orelse return false;
        // A control-plane unmount also ends this replica's read and apply
        // lifetime. Drop transient cursors before making the mount disappear.
        // Physical storage retirement remains the replica owner's decision.
        if (!self.groups.contains(group_id)) return false;
        if (self.hooks.state_machine) |state_machine| state_machine.retireGroup(group_id);
        const removed = self.groups.fetchRemove(group_id).?;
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

    /// Copy only counters and static labels under driver ownership. The
    /// caller can report the blocked prefix after releasing the driver.
    pub const GroupBacklog = struct {
        persistence: []const u8 = "none",
        durable_index: u64 = 0,
        persistence_ms: u64 = 0,
        tasks: usize = 0,
        first_index: u64 = 0,
        entries: usize = 0,
        reads: usize = 0,
        snapshot: bool = false,
        queued_ms: u64 = 0,
        attempts: u64 = 0,
        retry: []const u8 = "none",
        progress: storage_iface.ApplyProgress = .idle,
    };

    pub fn groupBacklog(self: *const MultiRaft, id: core.types.GroupId) GroupBacklog {
        var result: GroupBacklog = .{};
        const now = clock.monotonicNs();
        if (self.pending_persistence.get(id)) |pending| {
            result.persistence = @tagName(pending.kind);
            result.durable_index = pending.operation.durable_index;
            result.persistence_ms = (now -| pending.started_ns) / std.time.ns_per_ms;
        }
        if (self.hooks.state_machine) |machine| result.progress = machine.applyProgress(id);
        for (self.pending_apply.items) |task| {
            if (task.group_id != id) continue;
            result.tasks += 1;
            result.reads += task.read_states.len;
            if (result.tasks != 1) continue;
            result.entries = task.entries.len;
            if (task.entries.len != 0) result.first_index = task.entries[0].index;
            result.snapshot = task.snapshot != null;
            result.queued_ms = (now -| task.queued_ns) / std.time.ns_per_ms;
            result.attempts = task.attempts;
            if (task.last_retry) |err| result.retry = @errorName(err);
        }
        return result;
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
        try grp.step(msg);
        return .applied;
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
        try grp.proposeWithReceipt(data, accepted_index);
    }

    pub fn proposeIdentifiedWithReceipt(self: *MultiRaft, group_id: core.types.GroupId, request_id: u128, data: []const u8, accepted_index: *?core.types.Index) !void {
        accepted_index.* = null;
        try self.resumeOnActivity(group_id);
        const grp = self.group(group_id) orelse return error.UnknownGroup;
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

    pub fn readIndex(self: *MultiRaft, group_id: core.types.GroupId, request_ctx: []const u8) !void {
        try self.resumeOnActivity(group_id);
        const grp = self.group(group_id) orelse return error.UnknownGroup;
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

    fn drainDurableControl(
        self: *MultiRaft,
        group_id: core.types.GroupId,
        grp: *group_mod.Group,
        incarnation: u64,
        outbox: *TransportOutbox,
        durable_term: core.types.Term,
        durable_index: core.types.Index,
        allow_reads: bool,
    ) !bool {
        const heartbeat_messages = self.cfg.max_pending_outbound_messages -| self.pending_outbox.len() -| outbox.len();
        const heartbeat_bytes = if (self.pending_outbox.isEmpty() and outbox.isEmpty())
            @max(self.cfg.max_pending_outbound_bytes, self.cfg.max_single_outbound_ready_bytes)
        else
            self.cfg.max_pending_outbound_bytes -| self.pending_outbox.approxBytes() -| outbox.approxBytes();
        const heartbeats = try grp.raw_node.takeDurabilityIndependentControl(self.alloc, durable_term, durable_index, allow_reads, heartbeat_messages, heartbeat_bytes);
        defer core.message.freeMessages(self.alloc, heartbeats);
        try outbox.appendMessages(self.alloc, group_id, incarnation, heartbeats);
        return heartbeats.len != 0;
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
                const pressure = summarizeReady(group_id, pending.ready);
                const apply_tasks: usize = if (pending.ready.snapshot != null or pending.ready.committed_entries.len != 0 or pending.ready.read_states.len != 0) 1 else 0;
                const apply_bytes = pressure.snapshot_bytes +| pressure.committed_entry_bytes +| approxReadStatesSize(pending.ready.read_states);
                const outbound_admitted = self.hasOutboundCapacity(outbox.len() +| pressure.message_count, outbox.approxBytes() +| pressure.message_bytes) or
                    (self.pending_outbox.isEmpty() and outbox.isEmpty() and pressure.message_count <= self.cfg.max_pending_outbound_messages);
                const apply_admitted = self.hasApplyCapacity(group_id, apply_tasks, apply_bytes) or
                    (self.pending_apply.items.len == 0 and apply_tasks <= self.cfg.max_pending_apply_tasks);
                if (outbound_admitted and apply_admitted) {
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
                        try self.finishSnapshotCompaction(grp, completed);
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
            const sent_control = try self.drainDurableControl(group_id, grp, pending.incarnation, outbox, pending.operation.durable_term, pending.operation.durable_index, pending.kind != .ready);
            var reads_progressed = false;
            if (grp.raw_node.raft.read_states.items.len != 0 and
                self.hasApplyCapacity(group_id, 1, approxReadStatesSize(grp.raw_node.raft.read_states.items)))
            {
                const reads = try pending.takeReads(self.alloc, grp, self.group_incarnations.get(group_id));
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
            return sent_control or reads_progressed;
        }
        // A completed append can make a committed prefix ready for apply
        // on the very turn a checkpoint becomes due. Drain that already
        // durable prefix first. A new append or snapshot cannot extend this
        // preference, so a steady stream of proposals cannot starve upkeep.
        const apply_before_maintenance = grp.asyncStorageWrites() and persist_batch == null and
            grp.raw_node.raft.pending_snapshot == null and !grp.raw_node.raft.log.hasNextUnstableEntries() and
            grp.raw_node.raft.log.hasNextCommittedEntriesAllow(false) and
            self.hooks.group_storage != null and self.hooks.group_storage.?.vtable.begin_maintenance != null;
        if (!apply_before_maintenance and (grp.asyncStorageWrites() or self.cfg.async_maintenance) and persist_batch == null and self.pending_persistence.count() < self.cfg.max_pending_persistence_tasks) {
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
        if (!grp.hasReady()) {
            self.scheduler.completeReady(group_id, false);
            return false;
        }

        const ready_build_start_ns = if (diagnostics != null) clock.monotonicNs() else 0;
        var ready = grp.raw_node.prepareReady();
        if (diagnostics) |diag| diag.ready_build_elapsed_ns = clock.elapsedSinceNs(ready_build_start_ns);
        if (ready.isEmpty()) {
            self.scheduler.completeReady(group_id, false);
            return false;
        }

        const ready_pressure = summarizeReady(group_id, ready);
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
            self.scheduler.deferReady(group_id);
            return false;
        }
        const new_apply_tasks: usize = if (ready.snapshot != null or ready.committed_entries.len > 0 or ready.read_states.len > 0) 1 else 0;
        const apply_capacity_available = self.hasApplyCapacity(
            group_id,
            new_apply_tasks,
            apply_ready_bytes,
        );
        const apply_recovery_permit = apply_ready_bytes >
            self.cfg.max_single_apply_ready_bytes and self.recoveryPermitAllows(
            group_id,
            .apply_ready_too_large,
            apply_ready_bytes,
        );
        const apply_single_ready_progress = self.pending_apply.items.len == 0 and
            new_apply_tasks <= self.cfg.max_pending_apply_tasks and
            (apply_ready_bytes <= self.cfg.max_single_apply_ready_bytes or
                apply_recovery_permit);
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
        if (!apply_capacity_available and !apply_single_ready_progress) {
            if (diagnostics) |diag| {
                diag.capacity_check_elapsed_ns = clock.elapsedSinceNs(capacity_check_start_ns);
                diag.denied_by_apply_capacity = true;
            }
            self.metrics.apply_queue_denials += 1;
            self.scheduler.deferReady(group_id);
            // A blocked projection can fill its queue with local ReadStates.
            // Keep the leader's independent read-index probes moving. There
            // is no outstanding persistence here. Extract only heartbeats
            // from the previously accepted term, leaving the rest of this
            // Ready (including reads, appends and votes) unaccepted.
            const durable = grp.raw_node.prev_hard_state;
            if (grp.raw_node.raft.hard_state.voted_for != durable.voted_for) return false;
            const incarnation = self.group_incarnations.get(group_id) orelse return error.UnknownGroup;
            return self.drainDurableControl(group_id, grp, incarnation, outbox, durable.current_term, 0, false);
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
            try self.enqueueApply(group_id, ready.snapshot, ready.committed_entries, ready.read_states, grp.status().conf_state);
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
        // Revisit deferred maintenance even when application emptied Ready.
        const has_more_ready = apply_before_maintenance or grp.hasReady();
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
        try self.enqueueApply(group_id, ready.snapshot, ready.committed_entries, ready.read_states, grp.status().conf_state);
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
            .queued_ns = clock.monotonicNs(),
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
        self.pending_apply.append(self.alloc, task) catch |err| {
            task.deinit(self.alloc);
            return err;
        };
        if (snapshot != null) {
            self.removeSnapshotCandidate(group_id);
            self.metrics.snapshot_compaction_candidates = self.snapshot_candidates.count();
        }
    }

    fn flushPendingApply(self: *MultiRaft) !void {
        if (self.pending_apply.items.len == 0) {
            self.runSnapshotMaintenance();
            return;
        }

        const drain_count = @min(self.cfg.max_apply_tasks_per_round, self.pending_apply.items.len);
        if (drain_count == 0) return;

        // Legacy queues report only a completed prefix. Explicitly retryable
        // queues and direct state machines use a fair, per-group drain.
        if (self.hooks.apply_queue) |queue| {
            if (queue.vtable.is_apply_retryable != null) return self.flushPendingApplyByGroup(false);
        } else if (self.hooks.state_machine != null) {
            return self.flushPendingApplyByGroup(false);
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

    fn applyFailureIsRetryable(self: *MultiRaft, group_id: core.types.GroupId, err: anyerror) bool {
        if (self.hooks.apply_queue) |queue| return queue.isApplyRetryable(group_id, err);
        return self.hooks.state_machine.?.isApplyRetryable(group_id, err);
    }

    /// Called under the same ownership as a normal driver turn. Shutdown
    /// may outlive the progress loop. Re-enter only heads with completed
    /// storage work and retain their normal retry and acknowledgment rules.
    pub fn collectCompletedApply(self: *MultiRaft) !void {
        // An external queue owns its own completion protocol. Its heads
        // cannot be certified by a separate state machine's progress hook.
        if (self.hooks.apply_queue != null or self.pending_apply.items.len == 0 or self.hooks.state_machine == null) return;
        try self.flushPendingApplyByGroup(true);
    }

    fn flushPendingApplyByGroup(self: *MultiRaft, comptime collecting: bool) !void {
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
            if (self.hooks.state_machine) |machine| {
                const progress = machine.applyProgress(task.group_id);
                if (progress == .running or (collecting and progress != .ready)) continue;
            }
            attempts += 1;
            next_cursor = (index + 1) % tasks.len;
            task.attempts +|= 1;
            self.applyPendingTask(task.*) catch |err| {
                if (self.applyFailureIsRetryable(task.group_id, err)) {
                    task.last_retry = err;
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
        if (!collecting and !applied_snapshot) self.runSnapshotMaintenance();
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

    /// The existing checkpoint may predate an admitted learner. Refresh
    /// it even on an idle group, retaining the normal applied log tail.
    pub fn requestLearnerCheckpoint(self: *MultiRaft, group_id: core.types.GroupId) !void {
        if (self.cfg.applied_log_retained_entries == 0) return;
        const grp = self.groups.getPtr(group_id) orelse return error.UnknownGroup;
        if (!grp.snapshotTransferAdmitted()) return error.NotLeader;
        const current = grp.status();
        if (current.conf_state.learners.len != 1 or current.applied_index == 0) return;
        // applyConfChange can expose the new roster before asynchronous
        // apply advances the cut that actually includes that entry.
        if (grp.raw_node.raft.pending_conf_index > current.applied_index) return;
        const incarnation = self.group_incarnations.get(group_id) orelse return error.UnknownGroup;
        try self.queueSnapshotCandidate(group_id, current.applied_index, incarnation, current.conf_state, false);
        const queued = self.snapshot_candidates.getPtr(group_id).?;
        if (queued.conf_state.eql(current.conf_state)) queued.learner_refresh = true;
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
            if (!candidate.value_ptr.conf_state.eql(conf_state)) candidate.value_ptr.learner_refresh = false;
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

    fn appliedLogBoundary(cfg: RuntimeConfig, first: u64, entries: []const core.types.Entry, applied: u64) ?u64 {
        if (cfg.applied_log_retained_entries == 0 or applied < first) return null;
        const count = applied - first + 1;
        if (count > entries.len) return null;
        const by_count = applied -| cfg.applied_log_retained_entries;
        var boundary: ?u64 = null;
        if (by_count >= first and by_count - first + 1 >= cfg.applied_log_compaction_min_interval_entries)
            boundary = by_count;
        const high = cfg.applied_log_payload_high_water;
        if (high == 0) return boundary;

        // Only inspect the eligible applied suffix. An in-flight append
        // cannot justify discarding any more of the replication window.
        var bytes: usize = 0;
        var i: usize = @intCast(count);
        var cut: ?u64 = null;
        while (i > 0) {
            i -= 1;
            const entry = entries[i];
            if (entry.index <= (boundary orelse 0)) break;
            bytes +|= entry.data.len;
            if (bytes > high / 2 and cut == null) cut = entry.index;
            if (bytes >= high) return cut;
        }
        return boundary;
    }

    fn checkpointBoundary(requested: ?u64, compacted: u64, learner_limit: ?u64, refresh: bool) ?u64 {
        const limit = learner_limit orelse return requested;
        if (requested) |index| {
            const bounded = @min(index, limit);
            if (bounded > compacted) return bounded;
        }
        // The only usable checkpoint may predate the learner configuration.
        // Refresh its image without discarding any additional log entries.
        if (refresh and compacted != 0) return compacted;
        return null;
    }

    fn snapshotCompactionAllowed(self: *const MultiRaft, grp: *const group_mod.Group, conf_state: core.types.ConfState) bool {
        return !self.cfg.applied_log_compaction_single_node_only or grp.snapshotTransferAdmitted() or
            (conf_state.voters.len == 1 and conf_state.voters_outgoing.len == 0 and
                conf_state.learners.len == 0 and conf_state.learners_next.len == 0 and !conf_state.auto_leave);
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
                if (self.scheduler.isQuiesced(candidate.key_ptr.*)) continue;
                if (self.applyBusy(candidate.key_ptr.*)) continue;
                if (candidate.value_ptr.learner_refresh and self.pending_persistence.contains(candidate.key_ptr.*)) continue;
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
            const current_conf_state = grp.status().conf_state;
            if (!selected.conf_state.eql(current_conf_state)) {
                self.removeSnapshotCandidate(group_id);
                self.metrics.snapshot_compaction_stale_drops += 1;
                continue;
            }
            if (!self.snapshotCompactionAllowed(grp, current_conf_state)) {
                self.removeSnapshotCandidate(group_id);
                continue;
            }
            const log = &grp.raw_node.raft.log;
            var compaction = self.cfg;
            if (selected.learner_refresh) compaction.applied_log_compaction_min_interval_entries = 0;
            const requested = appliedLogBoundary(compaction, log.firstIndex(), log.entries.items, last_applied);
            const compact_index = checkpointBoundary(requested, log.firstIndex() - 1, grp.learnerCompactionLimit(), selected.learner_refresh) orelse {
                self.removeSnapshotCandidate(group_id);
                continue;
            };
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
            if (selected.learner_refresh) {
                if (grp.raw_node.raft.pending_conf_index > last_applied) {
                    self.removeSnapshotCandidate(group_id);
                    continue;
                }
                // A second request can arrive while the first image is
                // being built or published. A retained suffix means that
                // firstIndex() - 1 is not the published snapshot index.
                // Rematerializing the same cut would give its encrypted
                // payload a different identity. Only a later applied cut
                // may replace an incompatible roster.
                var published = grp.cfg.storage.snapshotMetadata(self.alloc) catch |err| {
                    try self.queueSnapshotCandidate(group_id, last_applied, incarnation, selected.conf_state, true);
                    if (err == error.ReplicaPersistenceBusy or err == error.SnapshotTemporarilyUnavailable) continue;
                    return err;
                };
                defer published.deinit(self.alloc);
                if (published.index >= last_applied) {
                    if (published.index != last_applied or published.term != snapshot_term or
                        !published.conf_state.eql(selected.conf_state))
                        self.metrics.snapshot_compaction_stale_drops += 1;
                    self.removeSnapshotCandidate(group_id);
                    continue;
                }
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
                // Once persistence starts it owns the publication decision and
                // borrows the checkpoint until completion or explicit teardown.
                // A later election can revoke the transfer grant, but cannot
                // revoke that borrow. Only unsubmitted work may be discarded.
                if (self.pending_persistence.getPtr(completed.group_id)) |pending| {
                    if (pending.kind == .snapshot) return;
                }
                if (self.group_incarnations.get(completed.group_id) != completed.incarnation) {
                    self.metrics.snapshot_compaction_stale_drops += 1;
                    self.clearSnapshotPublish(result);
                    return;
                }
                const grp = self.groups.getPtr(completed.group_id) orelse {
                    self.clearSnapshotPublish(result);
                    return;
                };
                // Building a checkpoint runs off-thread. Membership can change
                // before it is safe to make the older log prefix unavailable.
                const current_conf_state = grp.status().conf_state;
                if (!completed.metadata.conf_state.eql(current_conf_state) or
                    !self.snapshotCompactionAllowed(grp, current_conf_state))
                {
                    self.metrics.snapshot_compaction_stale_drops += 1;
                    self.clearSnapshotPublish(result);
                    return;
                }
                const current_compacted_index = grp.raw_node.raft.log.firstIndex() - 1;
                // A fresh election can admit the same roster with different
                // peer progress while the snapshot is being materialized.
                const limit = grp.learnerCompactionLimit() orelse std.math.maxInt(u64);
                if (completed.metadata.index < current_compacted_index or
                    completed.compact_index < current_compacted_index or completed.compact_index > limit)
                {
                    self.metrics.snapshot_compaction_stale_drops += 1;
                    self.clearSnapshotPublish(result);
                    return;
                }
                const group_storage = self.hooks.group_storage orelse return;
                if (self.scheduler.isQuiesced(completed.group_id)) {
                    // A paused or quarantined group must not hold the only
                    // publication slot. Keep just the newest applied target.
                    try self.queueSnapshotCandidate(completed.group_id, completed.metadata.index, completed.incarnation, completed.metadata.conf_state, false);
                    self.clearSnapshotPublish(result);
                    return;
                }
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
                            grp.pending_compact_index = completed.compact_index;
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
                try self.finishSnapshotCompaction(grp, completed);
                self.clearSnapshotPublish(result);
            },
        }
    }

    fn finishSnapshotCompaction(self: *MultiRaft, grp: *group_mod.Group, completed: *const @FieldType(SnapshotBuildResult, "success")) !void {
        try grp.compactAppliedLogTo(completed.compact_index);
        grp.pending_compact_index = 0;
        self.metrics.snapshot_compaction_completions += 1;
        self.metrics.snapshot_compaction_bytes += @intCast(completed.payload.len());
        self.metrics.snapshot_compaction_build_ns += completed.build_ns;
        // The checkpoint is already committed. Failed cleanup must never
        // retry publication or turn an accepted log cut into an apply error.
        if (self.hooks.state_machine) |machine| {
            machine.snapshotCompacted(completed.group_id, completed.compact_index, completed.metadata.index) catch |err|
                std.log.warn("raft snapshot history cleanup deferred group_id={d} compact_index={d} error={s}", .{ completed.group_id, completed.compact_index, @errorName(err) });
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
        const available = if (self.pending_persistence.count() != 0)
            @min(limit, self.cfg.max_pending_persistence_bytes -| self.pending_persistence_bytes)
        else
            limit;
        return .{ .max_bytes = available, .max_single_bytes = limit };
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

        var pending_apply_bytes: usize = 0;
        for (self.pending_apply.items) |task| pending_apply_bytes += task.approx_bytes;
        self.metrics.pending_apply_tasks = self.pending_apply.items.len;
        self.metrics.pending_apply_bytes = pending_apply_bytes;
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

    fn hasApplyCapacity(self: *const MultiRaft, group_id: core.types.GroupId, new_tasks: usize, new_bytes: usize) bool {
        if (new_tasks == 0 and new_bytes == 0) return true;
        var pending_bytes: usize = 0;
        var group_tasks: usize = 0;
        var group_bytes: usize = 0;
        for (self.pending_apply.items) |task| {
            pending_bytes +|= task.approx_bytes;
            if (task.group_id != group_id) continue;
            group_tasks += 1;
            group_bytes +|= task.approx_bytes;
        }
        // Allow one large first task within the host budget. Otherwise an
        // idle group can be starved indefinitely by a busy neighbour.
        if (group_tasks +| new_tasks > self.cfg.max_group_apply_tasks) return false;
        if (group_tasks > 0 and group_bytes +| new_bytes > self.cfg.max_group_apply_bytes) return false;
        return self.pending_apply.items.len +| new_tasks <= self.cfg.max_pending_apply_tasks and
            pending_bytes +| new_bytes <= self.cfg.max_pending_apply_bytes;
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

        for (self.pending_apply.items[0..count]) |*task| task.deinit(self.alloc);

        const remaining = self.pending_apply.items.len - count;
        std.mem.copyForwards(PendingApplyTask, self.pending_apply.items[0..remaining], self.pending_apply.items[count..]);
        self.pending_apply.items.len = remaining;
    }

    fn removePendingAppliesForGroup(self: *MultiRaft, group_id: core.types.GroupId) void {
        var retained: usize = 0;
        for (self.pending_apply.items, 0..) |*task, index| {
            if (task.group_id == group_id) {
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
        if (!task.async_storage_apply) return;
        const grp = self.group(task.group_id) orelse unreachable;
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

fn summarizeReady(group_id: core.types.GroupId, ready: core.Ready) backpressure_iface.ReadyPressure {
    return .{
        .group_id = group_id,
        .message_count = ready.messages.len,
        .message_bytes = approxMessagesSize(ready.messages),
        .committed_entries = ready.committed_entries.len,
        .committed_entry_bytes = core.types.entriesApproxEncodedSize(ready.committed_entries),
        .unstable_entries = ready.entries.len,
        .unstable_entry_bytes = core.types.entriesApproxEncodedSize(ready.entries),
        .has_snapshot = ready.snapshot != null,
        .snapshot_bytes = if (ready.snapshot) |snapshot| snapshot.data.len else 0,
    };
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
    for (read_states) |read_state| total +|= @sizeOf(core.ReadState) +| read_state.request_ctx.len;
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

test "admitted learner keeps its acknowledged suffix through checkpoint refresh and promotion" {
    const t = std.testing;
    var store = core.MemoryStorage.init(t.allocator);
    defer store.deinit();
    var voters = [_]u64{1};
    var learners = [_]u64{2};
    try store.applySnapshot(.{
        .metadata = .{ .index = 11, .term = 2, .conf_state = .{ .voters = &voters, .learners = &learners } },
        .data = &.{},
    });
    try store.append(&.{ .{ .index = 12, .term = 2 }, .{ .index = 13, .term = 2 } });
    store.setHardState(.{ .current_term = 2, .commit_index = 13 });
    var peers = [_]u64{ 1, 2 };
    var replica = try group_mod.Group.init(t.allocator, .{
        .group_id = 7,
        .local_node_id = 1,
        .raft_config = .{ .id = 1, .group_id = 7, .peers = &peers, .applied = 13, .pre_vote = false },
        .storage = store.storage(),
    });
    defer replica.deinit();
    try replica.campaign();
    const state = replica.status();
    try replica.admitSnapshotTransfer(state.hard.current_term, state.conf_state);
    const engine = &replica.raw_node.raft;
    const peer = &engine.progress[std.mem.indexOfScalar(u64, engine.peers, 2).?];
    peer.* = .{
        .match_index = 0,
        .next_index = 14,
        .recent_active = true,
        .pending_snapshot_attempt = .{ .leader_term = state.hard.current_term, .snapshot_index = 13, .snapshot_term = 2, .generation = 1, .delivery_confirmed = true },
    };
    const initial = replica.learnerCompactionLimit();
    try t.expectEqual(@as(?u64, 11), initial);
    try t.expectEqual(@as(?u64, 11), MultiRaft.checkpointBoundary(null, 11, initial, true));
    try t.expectEqual(@as(?u64, 11), MultiRaft.checkpointBoundary(13, 11, initial, true));
    try t.expectEqual(@as(?u64, null), MultiRaft.checkpointBoundary(13, 11, initial, false));
    try t.expect(!replica.learnerReadyForPromotion(2, 13));
    peer.pending_snapshot_attempt = null;
    peer.match_index = 12;
    try t.expectEqual(@as(?u64, 12), MultiRaft.checkpointBoundary(13, 11, replica.learnerCompactionLimit(), false));
    try t.expect(!replica.learnerReadyForPromotion(2, 13));
    try t.expect(!replica.learnerReadyForPromotion(2, 12));
    peer.match_index = 13;
    try t.expect(replica.learnerReadyForPromotion(2, 13));
    try t.expect(!replica.learnerReadyForPromotion(3, 13));
    peer.recent_active = false;
    try t.expect(!replica.learnerReadyForPromotion(2, 13));
    // A normal group retains the configured tail without a learner limit.
    try t.expectEqual(@as(?u64, 12), MultiRaft.checkpointBoundary(12, 11, null, false));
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
    try std.testing.expectEqual(@as(usize, "native-cut-ten".len), runtime.pending_snapshot_bytes.load(.acquire));
    fixture.blocked = false;
    for (0..4) |_| _ = try runtime.processReady(7);
    try std.testing.expectEqual(@as(u64, 12), fixture.applied);
    try std.testing.expectEqual(@as(usize, 1), fixture.snapshots);
    try std.testing.expectEqual(@as(usize, 1), fixture.reads);
    try std.testing.expectEqual(@as(usize, 0), runtime.pending_snapshot_bytes.load(.acquire));
    try std.testing.expectEqual(@as(usize, 0), runtime.pending_apply.items.len);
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
    // A recovered snapshot may exceed the ordinary backlog. Keep the hard
    // per-Ready limit and the independent snapshot reservation authoritative.
    runtime.cfg.max_pending_apply_bytes = 1;
    runtime.cfg.max_single_apply_ready_bytes = 1;
    try std.testing.expectError(error.SnapshotAdmissionBackpressure, runtime.ensureReplica(descriptor));
    try std.testing.expect(runtime.group(7) == null);
    runtime.cfg.max_single_apply_ready_bytes = 1024;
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

test "applied log payload pressure ignores unstable entries and retains a bounded suffix" {
    var cfg = RuntimeConfig{ .applied_log_payload_high_water = 10 };
    var payload: [10]u8 = @splat(0);
    const entries = [_]core.types.Entry{
        .{ .index = 41, .data = payload[0..4] },
        .{ .index = 42, .data = payload[0..2] },
        .{ .index = 43, .data = payload[0..4] },
        .{ .index = 44, .data = &payload },
    };
    try std.testing.expectEqual(@as(?u64, null), MultiRaft.appliedLogBoundary(cfg, 41, &entries, 42));
    try std.testing.expectEqual(@as(?u64, 42), MultiRaft.appliedLogBoundary(cfg, 41, &entries, 43));
    try std.testing.expectEqual(@as(?u64, 44), MultiRaft.appliedLogBoundary(cfg, 41, &entries, 44));
    cfg.applied_log_retained_entries = 0;
    try std.testing.expectEqual(@as(?u64, null), MultiRaft.appliedLogBoundary(cfg, 41, &entries, 44));
}
