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
const metadata = @import("../metadata/domain.zig");
const shard_ops = @import("shard_ops.zig");
const transition_runtime = @import("transition_runtime.zig");
const data = @import("../data/domain.zig");
const platform_time = @import("antfly_platform").time;
const raft_state_machine = @import("state_machine/mod.zig");

const transition_retry_initial_ms: u64 = 100;
const transition_retry_max_ms: u64 = 5_000;
const transition_observation_refresh_ms: u64 = 250;
const max_completed_transition_observations: usize = 1_024;

const TransitionRetry = struct {
    failures: u8,
    retry_at_ms: u64,
};

const CachedSplitObservation = struct {
    transition_id: u64,
    attempt_epoch: u64,
    observed_at_ms: u64,
    observation: metadata.SplitObservation,
};

const CachedMergeObservation = struct {
    transition_id: u64,
    observed_at_ms: u64,
    observation: metadata.MergeObservation,
};

// A retry of the same split key can reuse the transition ID. Epochs
// order attempts on a single source within one table incarnation.
const SplitAttempt = struct {
    table: u64,
    source: u64,
    destination: u64,
    epoch: u64,

    fn from(record: metadata.SplitTransitionRecord) SplitAttempt {
        return .{
            .table = record.table_contract.table_id,
            .source = record.source_group_id,
            .destination = record.destination_group_id,
            .epoch = record.attempt_epoch,
        };
    }

    fn newerThan(self: SplitAttempt, other: SplitAttempt) bool {
        return self.table == other.table and self.source == other.source and self.epoch > other.epoch;
    }
};

const CompletedSplitObservation = struct {
    transition_id: u64,
    attempt: SplitAttempt,
    observation: metadata.SplitObservation,
};

pub const RetryClock = struct {
    ptr: ?*anyopaque = null,
    now_ms_fn: *const fn (?*anyopaque) u64,

    pub fn real() RetryClock {
        return .{ .now_ms_fn = realMonotonicMillis };
    }

    pub fn nowMs(self: RetryClock) u64 {
        return self.now_ms_fn(self.ptr);
    }
};

pub const TransitionServiceMetrics = struct {
    queued_split_transitions: usize = 0,
    queued_merge_transitions: usize = 0,
    stepped_split_transitions: usize = 0,
    stepped_merge_transitions: usize = 0,
    completed_split_transitions: usize = 0,
    completed_merge_transitions: usize = 0,
    awaiting_split_source_start: usize = 0,
    bootstrapping_split_destination: usize = 0,
    split_replay_blocked: usize = 0,
    split_ready_to_finalize: usize = 0,
    awaiting_merge_receiver_acceptance: usize = 0,
    bootstrapping_merge_receiver: usize = 0,
    merge_replay_blocked: usize = 0,
    merge_ready_to_finalize: usize = 0,
};

pub const TransitionStepResult = struct {
    stepped_split: usize = 0,
    stepped_merge: usize = 0,
    completed_split: usize = 0,
    completed_merge: usize = 0,
    awaiting_split_source_start: usize = 0,
    bootstrapping_split_destination: usize = 0,
    split_replay_blocked: usize = 0,
    split_ready_to_finalize: usize = 0,
    awaiting_merge_receiver_acceptance: usize = 0,
    bootstrapping_merge_receiver: usize = 0,
    merge_replay_blocked: usize = 0,
    merge_ready_to_finalize: usize = 0,
};

const OrdinaryMergeGuard = struct {
    ptr: *anyopaque,
    require: *const fn (*anyopaque, metadata.MergeTransitionRecord) anyerror!void,
};

pub const TransitionService = struct {
    /// Deliberately uninstalled in production until the whole source snapshot
    /// and authenticated transfer capability bundle is available.
    online_driver: ?@import("../metadata/online_merge.zig").Driver = null,
    split_driver_guard: ?struct {
        ptr: *anyopaque,
        allow: *const fn (*anyopaque, metadata.SplitTransitionRecord, bool) anyerror!bool,
    } = null,
    merge_driver_guard: ?struct {
        ptr: *anyopaque,
        allow: *const fn (*anyopaque, metadata.MergeTransitionRecord) anyerror!bool,
    } = null,
    ordinary_merge_guard: ?OrdinaryMergeGuard = null,
    alloc: std.mem.Allocator,
    retry_clock: RetryClock,
    retry_jitter_salt: u64,
    ops: union(enum) {
        runtime: transition_runtime.TransitionRuntime,
        adapter: shard_ops.OwnedShardOperationAdapter,
    },
    pending_split: std.ArrayListUnmanaged(metadata.SplitTransitionRecord) = .empty,
    pending_merge: std.ArrayListUnmanaged(metadata.MergeTransitionRecord) = .empty,
    cached_split_observations: std.AutoHashMapUnmanaged(u64, CachedSplitObservation) = .empty,
    cached_merge_observations: std.AutoHashMapUnmanaged(u64, CachedMergeObservation) = .empty,
    completed_split_observations: std.ArrayListUnmanaged(CompletedSplitObservation) = .empty,
    completed_merge_observations: std.ArrayListUnmanaged(metadata.MergeRuntimeObservation) = .empty,
    completed_split_evict_index: usize = 0,
    completed_merge_evict_index: usize = 0,
    split_retries: std.AutoHashMapUnmanaged(u64, TransitionRetry) = .empty,
    merge_retries: std.AutoHashMapUnmanaged(u64, TransitionRetry) = .empty,
    split_observation_retries: std.AutoHashMapUnmanaged(u64, TransitionRetry) = .empty,
    merge_observation_retries: std.AutoHashMapUnmanaged(u64, TransitionRetry) = .empty,
    metrics: TransitionServiceMetrics = .{},
    // The owning runtime serializes entry. Shard I/O may re-enter that runtime
    // through metadata apply; only one observation/action pass may be active.
    pending_pass_active: bool = false,

    pub fn init(alloc: std.mem.Allocator, ops: anytype) !TransitionService {
        return try initWithRetryClock(alloc, ops, RetryClock.real());
    }

    pub fn initWithRetryClock(
        alloc: std.mem.Allocator,
        ops: anytype,
        retry_clock: RetryClock,
    ) !TransitionService {
        return try initWithRetryClockAndJitterSalt(
            alloc,
            ops,
            retry_clock,
            randomRetryJitterSalt(),
        );
    }

    /// Constructs a service with caller-owned retry entropy. Simulation and
    /// replay harnesses must supply a stable per-node salt so retry timing is
    /// part of their controlled state rather than host RNG state.
    pub fn initWithRetryClockAndJitterSalt(
        alloc: std.mem.Allocator,
        ops: anytype,
        retry_clock: RetryClock,
        retry_jitter_salt: u64,
    ) !TransitionService {
        const OpsType = @TypeOf(ops);
        return .{
            .alloc = alloc,
            .retry_clock = retry_clock,
            .retry_jitter_salt = retry_jitter_salt,
            .ops = if (@hasField(OpsType, "ptr") and @hasField(OpsType, "vtable"))
                .{ .adapter = try shard_ops.OwnedShardOperationAdapter.init(alloc, .{
                    .ptr = ops.ptr,
                    .vtable = ops.vtable,
                    .context_id = if (@hasField(OpsType, "context_id")) ops.context_id else 0,
                }) }
            else
                .{ .runtime = .{
                    .split = if (@hasField(OpsType, "split")) ops.split else null,
                    .merge = if (@hasField(OpsType, "merge")) ops.merge else null,
                } },
        };
    }

    pub fn deinit(self: *TransitionService) void {
        switch (self.ops) {
            .runtime => {},
            .adapter => |*adapter| adapter.deinit(),
        }
        for (self.pending_split.items) |*record| deinitSplitRecord(self.alloc, record);
        self.pending_split.deinit(self.alloc);
        for (self.pending_merge.items) |*record| deinitMergeRecord(self.alloc, record);
        self.pending_merge.deinit(self.alloc);
        self.cached_split_observations.deinit(self.alloc);
        self.cached_merge_observations.deinit(self.alloc);
        self.completed_split_observations.deinit(self.alloc);
        self.completed_merge_observations.deinit(self.alloc);
        self.split_retries.deinit(self.alloc);
        self.merge_retries.deinit(self.alloc);
        self.split_observation_retries.deinit(self.alloc);
        self.merge_observation_retries.deinit(self.alloc);
        self.* = undefined;
    }

    /// A control poll may skip the empty interval between two attempts.
    /// Preserve the executor's local phase on a repeated projection. Only
    /// explicit updates carry phase changes for an already queued attempt.
    pub fn hydrateSplit(self: *TransitionService, record: metadata.SplitTransitionRecord) !void {
        return self.updateSplit(record, .projection);
    }

    pub fn submitSplit(self: *TransitionService, record: metadata.SplitTransitionRecord) !void {
        return self.updateSplit(record, .delivery);
    }

    fn updateSplit(self: *TransitionService, record: metadata.SplitTransitionRecord, origin: enum { projection, delivery }) !void {
        const attempt = SplitAttempt.from(record);
        const completed = findCompletedSplitIndex(self.completed_split_observations.items, record.transition_id);
        if (completed) |index| {
            const prior = self.completed_split_observations.items[index].attempt;
            if (prior.newerThan(attempt) or std.meta.eql(prior, attempt)) return;
        }
        if (findSplitIndex(self.pending_split.items, record.transition_id)) |index| {
            const previous = self.pending_split.items[index];
            const prior = SplitAttempt.from(previous);
            if (prior.newerThan(attempt)) return;
            const observation_context_changed = !std.meta.eql(prior, attempt);
            var effective_record = record;
            const rollback_requested =
                previous.rollback_reason == null and record.rollback_reason != null;
            if (origin == .projection and !observation_context_changed) {
                // Polls do not drive the executor phase. They may be the only
                // delivery of the controller's decision to cancel this copy.
                if (!rollback_requested or previous.phase == .finalized or previous.phase == .rolled_back) return;
                effective_record = previous;
                effective_record.rollback_reason = record.rollback_reason;
            }
            if (!observation_context_changed) {
                if (previous.phase == .finalized or previous.phase == .rolled_back) {
                    // Terminal shard state is immutable for one attempt.
                    effective_record.phase = previous.phase;
                    effective_record.rollback_reason = previous.rollback_reason;
                } else {
                    // A rollback request is a monotonic safety latch. A later
                    // projection may lag or omit it, but must never revive the
                    // forward path for the same attempt.
                    if (previous.rollback_reason != null and
                        effective_record.rollback_reason == null)
                    {
                        effective_record.rollback_reason = previous.rollback_reason;
                    }
                    if (@backingInt(effective_record.phase) < @backingInt(previous.phase)) {
                        // Controller snapshots can lag the executor phase
                        // while carrying a newly committed rollback request.
                        // Preserve local progress while adopting that intent.
                        if (!rollback_requested) return;
                        effective_record.phase = previous.phase;
                    }
                }
            }
            const phase_changed = previous.phase != effective_record.phase;
            var replacement = try cloneSplitRecord(self.alloc, effective_record);
            errdefer deinitSplitRecord(self.alloc, &replacement);
            deinitSplitRecord(self.alloc, &self.pending_split.items[index]);
            self.pending_split.items[index] = replacement;
            // Observations describe shard reality and remain valid while the
            // replicated controller phase catches up. A new attempt or a
            // changed shard identity requires a fresh observation.
            if (observation_context_changed) {
                _ = self.removeCachedSplit(record.transition_id);
                _ = self.split_observation_retries.remove(record.transition_id);
            }
            if (observation_context_changed or phase_changed or rollback_requested)
                _ = self.split_retries.remove(record.transition_id);
        } else {
            _ = self.removeCachedSplit(record.transition_id);
            _ = self.split_observation_retries.remove(record.transition_id);
            var owned = try cloneSplitRecord(self.alloc, record);
            errdefer deinitSplitRecord(self.alloc, &owned);
            try self.pending_split.append(self.alloc, owned);
        }
        // Allocation failure must not forget a terminal attempt.
        if (completed != null) _ = self.removeCompletedSplit(record.transition_id);
        self.metrics.queued_split_transitions = self.pending_split.items.len;
    }

    pub fn submitMerge(self: *TransitionService, record: metadata.MergeTransitionRecord) !void {
        if (record.online) |online| try online.validateRecord(record);
        // Merge transition IDs are immutable operation identities. Once an ID
        // is terminal, replayed metadata for that ID is a no-op.
        if (findCompletedMergeIndex(self.completed_merge_observations.items, record.transition_id) != null)
            return;
        if (findMergeIndex(self.pending_merge.items, record.transition_id)) |index| {
            const previous = self.pending_merge.items[index];
            if (previous.online != null and record.online == null) return error.InvalidOnlineMergeState;
            if (previous.online == null and record.online != null and
                (previous.phase != .prepare or previous.rollback_reason != null)) return error.InvalidOnlineMergeState;
            if (previous.online) |online| {
                if (!@import("../metadata/online_merge.zig").updateAllowed(online, record.online.?)) return;
            }
            var effective_record = record;
            const observation_context_changed =
                previous.donor_group_id != record.donor_group_id or
                previous.receiver_group_id != record.receiver_group_id;
            const rollback_requested =
                previous.rollback_reason == null and record.rollback_reason != null;
            if (!observation_context_changed) {
                effective_record.allow_doc_identity_reassignment =
                    previous.allow_doc_identity_reassignment or
                    record.allow_doc_identity_reassignment;
                if (previous.phase == .finalized or previous.phase == .rolled_back) {
                    effective_record.phase = previous.phase;
                    effective_record.rollback_reason = previous.rollback_reason;
                } else {
                    if (previous.rollback_reason != null and
                        effective_record.rollback_reason == null)
                    {
                        effective_record.rollback_reason = previous.rollback_reason;
                    }
                    if (@backingInt(effective_record.phase) < @backingInt(previous.phase)) {
                        if (!rollback_requested) return;
                        effective_record.phase = previous.phase;
                    }
                }
            }
            const phase_changed = previous.phase != effective_record.phase;
            var replacement = try cloneMergeRecord(self.alloc, effective_record);
            errdefer deinitMergeRecord(self.alloc, &replacement);
            deinitMergeRecord(self.alloc, &self.pending_merge.items[index]);
            self.pending_merge.items[index] = replacement;
            if (observation_context_changed) {
                _ = self.removeCachedMerge(record.transition_id);
                _ = self.merge_observation_retries.remove(record.transition_id);
            }
            if (observation_context_changed or phase_changed or rollback_requested) {
                _ = self.merge_retries.remove(record.transition_id);
            }
        } else {
            _ = self.removeCachedMerge(record.transition_id);
            _ = self.merge_observation_retries.remove(record.transition_id);
            var owned = try cloneMergeRecord(self.alloc, record);
            errdefer deinitMergeRecord(self.alloc, &owned);
            try self.pending_merge.append(self.alloc, owned);
        }
        self.metrics.queued_merge_transitions = self.pending_merge.items.len;
    }

    pub fn removeSplit(self: *TransitionService, transition_id: u64) bool {
        _ = self.split_retries.remove(transition_id);
        _ = self.split_observation_retries.remove(transition_id);
        const removed_cached = self.removeCachedSplit(transition_id);
        if (findSplitIndex(self.pending_split.items, transition_id)) |index| {
            var removed = self.pending_split.orderedRemove(index);
            deinitSplitRecord(self.alloc, &removed);
            self.metrics.queued_split_transitions = self.pending_split.items.len;
            return true;
        }
        // Keep the bounded terminal snapshot after metadata compacts the
        // transition record. A same-id resubmission explicitly invalidates it.
        return removed_cached;
    }

    pub fn removeMerge(self: *TransitionService, transition_id: u64) bool {
        _ = self.merge_retries.remove(transition_id);
        _ = self.merge_observation_retries.remove(transition_id);
        const removed_cached = self.removeCachedMerge(transition_id);
        if (findMergeIndex(self.pending_merge.items, transition_id)) |index| {
            var removed = self.pending_merge.orderedRemove(index);
            deinitMergeRecord(self.alloc, &removed);
            self.metrics.queued_merge_transitions = self.pending_merge.items.len;
            return true;
        }
        return removed_cached;
    }

    pub fn hasCompletedSplit(self: *const TransitionService, transition_id: u64) bool {
        return findCompletedSplitIndex(self.completed_split_observations.items, transition_id) != null;
    }

    pub fn hasCompletedMerge(self: *const TransitionService, transition_id: u64) bool {
        return findCompletedMergeIndex(self.completed_merge_observations.items, transition_id) != null;
    }

    /// Returns only the latest observation published by the transition
    /// driver. Status and planning paths must never execute shard I/O.
    pub fn observeSplit(self: *const TransitionService, transition_id: u64) ?metadata.SplitObservation {
        if (findSplitIndex(self.pending_split.items, transition_id)) |index| {
            const record = self.pending_split.items[index];
            const cached = self.cached_split_observations.get(transition_id) orelse return null;
            if (cached.attempt_epoch != record.attempt_epoch) return null;
            return cached.observation;
        }
        if (findCompletedSplitIndex(self.completed_split_observations.items, transition_id)) |index| {
            return self.completed_split_observations.items[index].observation;
        }
        return null;
    }

    pub fn splitRecord(self: *TransitionService, transition_id: u64) ?metadata.SplitTransitionRecord {
        const index = findSplitIndex(self.pending_split.items, transition_id) orelse return null;
        return self.pending_split.items[index];
    }

    pub fn describeSplit(self: *const TransitionService, transition_id: u64) ?metadata.SplitExecutionState {
        const index = findSplitIndex(self.pending_split.items, transition_id) orelse return null;
        const record = self.pending_split.items[index];
        const observation = self.observeSplit(transition_id) orelse return null;
        return metadata.TransitionController.describeSplit(record, observation);
    }

    /// Returns only the latest observation published by the transition
    /// driver. Status and planning paths must never execute shard I/O.
    pub fn observeMerge(self: *const TransitionService, transition_id: u64) ?metadata.MergeObservation {
        if (findMergeIndex(self.pending_merge.items, transition_id) != null) {
            const cached = self.cached_merge_observations.get(transition_id) orelse return null;
            return cached.observation;
        }
        if (findCompletedMergeIndex(self.completed_merge_observations.items, transition_id)) |index| {
            return self.completed_merge_observations.items[index].observation;
        }
        return null;
    }

    pub fn mergeRecord(self: *TransitionService, transition_id: u64) ?metadata.MergeTransitionRecord {
        const index = findMergeIndex(self.pending_merge.items, transition_id) orelse return null;
        return self.pending_merge.items[index];
    }

    pub fn describeMerge(self: *const TransitionService, transition_id: u64) ?metadata.MergeExecutionState {
        const index = findMergeIndex(self.pending_merge.items, transition_id) orelse return null;
        const record = self.pending_merge.items[index];
        const observation = self.observeMerge(transition_id) orelse return null;
        return metadata.TransitionController.describeMerge(record, observation);
    }

    pub fn shardOperationAdapter(self: *TransitionService) shard_ops.ShardOperationAdapter {
        return switch (self.ops) {
            .runtime => |*runtime| runtime.shardOperationAdapter(),
            .adapter => |*adapter| adapter.adapter(),
        };
    }

    pub fn operationRegistration(
        self: *TransitionService,
    ) ?shard_ops.OwnedShardOperationAdapter.Registration {
        return switch (self.ops) {
            .runtime => null,
            .adapter => |*adapter| adapter.registration(),
        };
    }

    /// Callbacks may replace pending storage. Own every record and its strings
    /// before the first external call, then revalidate before publishing.
    fn snapshotPendingRecords(self: *TransitionService, comptime T: type) ![]T {
        const source = if (T == metadata.SplitTransitionRecord) self.pending_split.items else self.pending_merge.items;
        const records = try self.alloc.alloc(T, source.len);
        var initialized: usize = 0;
        errdefer {
            for (records[0..initialized]) |*record| {
                if (T == metadata.SplitTransitionRecord) deinitSplitRecord(self.alloc, record) else deinitMergeRecord(self.alloc, record);
            }
            self.alloc.free(records);
        }
        for (source, records) |record, *owned| {
            owned.* = if (T == metadata.SplitTransitionRecord) try cloneSplitRecord(self.alloc, record) else try cloneMergeRecord(self.alloc, record);
            initialized += 1;
        }
        return records;
    }

    fn freePendingSnapshot(self: *TransitionService, records: anytype) void {
        for (records) |*record| {
            if (@TypeOf(record.*) == metadata.SplitTransitionRecord) deinitSplitRecord(self.alloc, record) else deinitMergeRecord(self.alloc, record);
        }
        self.alloc.free(records);
    }

    fn pendingRecord(self: *TransitionService, record: anytype) ?*@TypeOf(record) {
        if (@TypeOf(record) == metadata.SplitTransitionRecord) {
            const index = findSplitIndex(self.pending_split.items, record.transition_id) orelse return null;
            return &self.pending_split.items[index];
        } else {
            const index = findMergeIndex(self.pending_merge.items, record.transition_id) orelse return null;
            return &self.pending_merge.items[index];
        }
    }

    fn pendingRecordMatches(self: *TransitionService, expected: anytype) bool {
        const current = self.pendingRecord(expected) orelse return false;
        return transitionRecordEqual(current.*, expected);
    }

    fn allowMergeDriver(self: *TransitionService, record: metadata.MergeTransitionRecord) !bool {
        if (self.merge_driver_guard) |guard| {
            if (!try guard.allow(guard.ptr, record)) return false;
            if (!self.pendingRecordMatches(record)) return false;
        }
        return true;
    }

    /// Refresh read-only observations outside status/planning request paths.
    /// Non-authority replicas retain a bounded, recent snapshot for takeover.
    pub fn refreshPendingObservations(self: *TransitionService) !void {
        if (self.pending_pass_active) return;
        self.pending_pass_active = true;
        defer self.pending_pass_active = false;
        const now_ms = self.retry_clock.nowMs();
        const runtime = self.metadataRuntime();

        const split_records = try self.snapshotPendingRecords(metadata.SplitTransitionRecord);
        defer self.freePendingSnapshot(split_records);
        for (split_records) |record| {
            if (splitObservationFresh(&self.cached_split_observations, record, now_ms)) continue;
            if (retryPending(&self.split_observation_retries, record.transition_id, now_ms)) continue;
            if (!self.pendingRecordMatches(record)) continue;
            const observation = runtime.observeSplit(record) catch |err| {
                if (!self.pendingRecordMatches(record)) continue;
                try recordRetry(
                    self.alloc,
                    &self.split_observation_retries,
                    record.transition_id,
                    now_ms,
                    self.retry_jitter_salt,
                );
                std.log.warn("split transition background observation failed transition_id={d} err={s}", .{
                    record.transition_id,
                    @errorName(err),
                });
                continue;
            };
            if (!self.pendingRecordMatches(record)) continue;
            _ = self.split_observation_retries.remove(record.transition_id);
            try self.rememberCachedSplitObservation(
                record.transition_id,
                record.attempt_epoch,
                now_ms,
                observation,
            );
        }

        const merge_records = try self.snapshotPendingRecords(metadata.MergeTransitionRecord);
        defer self.freePendingSnapshot(merge_records);
        for (merge_records) |record| {
            if (record.online != null) continue;
            if (mergeObservationFresh(&self.cached_merge_observations, record.transition_id, now_ms)) continue;
            if (retryPending(&self.merge_observation_retries, record.transition_id, now_ms)) continue;
            if (!self.pendingRecordMatches(record)) continue;
            if (!try self.allowMergeDriver(record)) continue;
            const observation = runtime.observeMerge(record) catch |err| {
                if (!self.pendingRecordMatches(record)) continue;
                try recordRetry(
                    self.alloc,
                    &self.merge_observation_retries,
                    record.transition_id,
                    now_ms,
                    self.retry_jitter_salt,
                );
                std.log.warn("merge transition background observation failed transition_id={d} err={s}", .{
                    record.transition_id,
                    @errorName(err),
                });
                continue;
            };
            if (!self.pendingRecordMatches(record)) continue;
            _ = self.merge_observation_retries.remove(record.transition_id);
            try self.rememberCachedMergeObservation(record.transition_id, now_ms, observation);
        }
    }

    pub fn stepPending(self: *TransitionService) !TransitionStepResult {
        if (self.pending_pass_active) return .{};
        self.pending_pass_active = true;
        defer self.pending_pass_active = false;
        var result = TransitionStepResult{};
        const now_ms = self.retry_clock.nowMs();
        const runtime = self.metadataRuntime();

        const split_records = try self.snapshotPendingRecords(metadata.SplitTransitionRecord);
        defer self.freePendingSnapshot(split_records);
        for (split_records) |*record| {
            const expected = record.*;
            if (record.phase == .finalized or record.phase == .rolled_back) continue;
            if (retryPending(&self.split_retries, record.transition_id, now_ms)) continue;
            if (!self.pendingRecordMatches(expected)) continue;
            const observation = runtime.observeSplit(record.*) catch |err| {
                if (!self.pendingRecordMatches(expected)) continue;
                try recordRetry(self.alloc, &self.split_retries, record.transition_id, now_ms, self.retry_jitter_salt);
                std.log.warn("split transition observation failed transition_id={d} err={s}", .{ record.transition_id, @errorName(err) });
                continue;
            };
            if (!self.pendingRecordMatches(record.*)) continue;
            _ = self.split_observation_retries.remove(record.transition_id);
            try self.rememberCachedSplitObservation(
                record.transition_id,
                record.attempt_epoch,
                now_ms,
                observation,
            );
            const state = metadata.TransitionController.describeSplit(record.*, observation);
            switch (state.tag) {
                .awaiting_source_start => result.awaiting_split_source_start += 1,
                .bootstrapping_destination => result.bootstrapping_split_destination += 1,
                .replay_blocked => result.split_replay_blocked += 1,
                .ready_to_finalize => result.split_ready_to_finalize += 1,
                else => {},
            }
            if (self.split_driver_guard) |guard| {
                const copying = switch (state.tag) {
                    .awaiting_source_start, .bootstrapping_destination, .replay_blocked => true,
                    else => false,
                };
                const allowed = guard.allow(guard.ptr, expected, copying) catch |err| {
                    if (err == error.OutOfMemory) return err;
                    try recordRetry(self.alloc, &self.split_retries, record.transition_id, now_ms, self.retry_jitter_salt);
                    std.log.warn("split driver admission deferred transition_id={d} err={s}", .{ record.transition_id, @errorName(err) });
                    continue;
                };
                if (!allowed or !self.pendingRecordMatches(expected)) continue;
            }
            _ = metadata.TransitionDriver.stepSplitObserved(runtime, record, observation) catch |err| {
                if (!self.pendingRecordMatches(expected)) continue;
                try recordRetry(self.alloc, &self.split_retries, record.transition_id, now_ms, self.retry_jitter_salt);
                std.log.warn("split transition step failed transition_id={d} phase={s} err={s}", .{ record.transition_id, @tagName(record.phase), @errorName(err) });
                continue;
            };
            if (!self.pendingRecordMatches(expected)) continue;
            // Re-find the live entry after I/O; never retain an array pointer.
            self.pendingRecord(expected).?.phase = record.phase;
            _ = self.split_retries.remove(record.transition_id);
            const updated_observation: ?metadata.SplitObservation = runtime.observeSplit(record.*) catch |err| blk: {
                if (!self.pendingRecordMatches(record.*)) continue;
                try recordRetry(
                    self.alloc,
                    &self.split_retries,
                    record.transition_id,
                    now_ms,
                    self.retry_jitter_salt,
                );
                std.log.warn("split transition post-step observation failed transition_id={d} err={s}", .{ record.transition_id, @errorName(err) });
                break :blk null;
            };
            if (!self.pendingRecordMatches(record.*)) continue;
            if (updated_observation) |updated| {
                _ = self.split_retries.remove(record.transition_id);
                try self.rememberCachedSplitObservation(
                    record.transition_id,
                    record.attempt_epoch,
                    now_ms,
                    updated,
                );
                if (record.phase == .finalized or record.phase == .rolled_back) {
                    try self.rememberCompletedSplitObservation(record.*, updated);
                }
            }
            result.stepped_split += 1;
        }

        const merge_records = try self.snapshotPendingRecords(metadata.MergeTransitionRecord);
        defer self.freePendingSnapshot(merge_records);
        for (merge_records) |*record| {
            const expected = record.*;
            if (record.phase == .finalized or record.phase == .rolled_back) continue;
            if (retryPending(&self.merge_retries, record.transition_id, now_ms)) continue;
            if (!self.pendingRecordMatches(expected)) continue;
            if (!try self.allowMergeDriver(expected)) continue;
            if (record.online == null and record.phase == .prepare and record.rollback_reason == null) {
                if (self.online_driver) |driver| if (driver.admit) |admit| {
                    const admitted = admit(driver.ptr, record.*) catch |err| {
                        if (!self.pendingRecordMatches(expected)) continue;
                        try recordRetry(self.alloc, &self.merge_retries, record.transition_id, now_ms, self.retry_jitter_salt);
                        std.log.warn("online merge admission pending transition_id={d} err={s}", .{ record.transition_id, @errorName(err) });
                        continue;
                    };
                    if (admitted) |initial| {
                        if (self.pendingRecordMatches(expected)) self.pendingRecord(expected).?.online = initial;
                        _ = self.merge_retries.remove(record.transition_id);
                        result.stepped_merge += 1;
                        continue;
                    }
                    if (!self.pendingRecordMatches(expected)) continue;
                };
            }
            if (record.online) |online| {
                const driver = self.online_driver orelse {
                    try recordRetry(self.alloc, &self.merge_retries, record.transition_id, now_ms, self.retry_jitter_salt);
                    continue;
                };
                const next = driver.step(online, record.rollback_reason != null) catch |err| {
                    if (!self.pendingRecordMatches(expected)) continue;
                    if (err == error.OnlineMergePublicationPending or err == error.OnlineMergeArtifactPending) {
                        const jitter_ms = if (self.retry_jitter_salt == 0) 0 else mixRetryJitter(self.retry_jitter_salt ^ record.transition_id ^ now_ms) % 101;
                        try self.merge_retries.put(self.alloc, record.transition_id, .{ .failures = 0, .retry_at_ms = now_ms +| 250 +| jitter_ms });
                        continue;
                    }
                    try recordRetry(self.alloc, &self.merge_retries, record.transition_id, now_ms, self.retry_jitter_salt);
                    std.log.warn("online merge step failed transition_id={d} phase={s} err={s}", .{ record.transition_id, @tagName(online.phase), @errorName(err) });
                    continue;
                };
                // Reentrant committed metadata notification may already have
                // installed the successor. Never overwrite a different record.
                if (self.pendingRecordMatches(expected)) {
                    const live = self.pendingRecord(expected).?;
                    live.online = next;
                    if (next.phase == .complete) live.phase = .finalized;
                    if (next.phase == .cancelled) live.phase = .rolled_back;
                }
                _ = self.merge_retries.remove(record.transition_id);
                result.stepped_merge += 1;
                continue;
            }
            if (self.ordinary_merge_guard) |guard| {
                if (record.rollback_reason == null) guard.require(guard.ptr, record.*) catch |err| {
                    if (!self.pendingRecordMatches(expected)) continue;
                    try recordRetry(self.alloc, &self.merge_retries, record.transition_id, now_ms, self.retry_jitter_salt);
                    std.log.warn("ordinary merge admission pending transition_id={d} err={s}", .{ record.transition_id, @errorName(err) });
                    continue;
                };
            }
            const observation = runtime.observeMerge(record.*) catch |err| {
                if (!self.pendingRecordMatches(expected)) continue;
                try recordRetry(self.alloc, &self.merge_retries, record.transition_id, now_ms, self.retry_jitter_salt);
                std.log.warn("merge transition observation failed transition_id={d} err={s}", .{ record.transition_id, @errorName(err) });
                continue;
            };
            if (!self.pendingRecordMatches(record.*)) continue;
            _ = self.merge_observation_retries.remove(record.transition_id);
            try self.rememberCachedMergeObservation(record.transition_id, now_ms, observation);
            const state = metadata.TransitionController.describeMerge(record.*, observation);
            switch (state.tag) {
                .awaiting_receiver_acceptance => result.awaiting_merge_receiver_acceptance += 1,
                .bootstrapping_receiver => result.bootstrapping_merge_receiver += 1,
                .replay_blocked => result.merge_replay_blocked += 1,
                .ready_to_finalize => result.merge_ready_to_finalize += 1,
                else => {},
            }
            _ = metadata.TransitionDriver.stepMergeObserved(runtime, record, observation) catch |err| {
                if (!self.pendingRecordMatches(expected)) continue;
                try recordRetry(self.alloc, &self.merge_retries, record.transition_id, now_ms, self.retry_jitter_salt);
                std.log.warn("merge transition step failed transition_id={d} phase={s} err={s}", .{ record.transition_id, @tagName(record.phase), @errorName(err) });
                continue;
            };
            if (!self.pendingRecordMatches(expected)) continue;
            // Re-find the live entry after I/O; never retain an array pointer.
            self.pendingRecord(expected).?.phase = record.phase;
            _ = self.merge_retries.remove(record.transition_id);
            const updated_observation: ?metadata.MergeObservation = runtime.observeMerge(record.*) catch |err| blk: {
                if (!self.pendingRecordMatches(record.*)) continue;
                try recordRetry(
                    self.alloc,
                    &self.merge_retries,
                    record.transition_id,
                    now_ms,
                    self.retry_jitter_salt,
                );
                std.log.warn("merge transition post-step observation failed transition_id={d} err={s}", .{ record.transition_id, @errorName(err) });
                break :blk null;
            };
            if (!self.pendingRecordMatches(record.*)) continue;
            if (updated_observation) |updated| {
                _ = self.merge_retries.remove(record.transition_id);
                try self.rememberCachedMergeObservation(
                    record.transition_id,
                    now_ms,
                    updated,
                );
                if (record.phase == .finalized or record.phase == .rolled_back) {
                    try self.rememberCompletedMergeObservation(record.transition_id, updated);
                }
            }
            result.stepped_merge += 1;
        }

        // Terminal records can arrive through metadata replication without
        // having been executed by this replica. Refresh them once before
        // compaction and retain the observation independently of the pending
        // record so status remains truthful after the queue is drained.
        try self.refreshTerminalObservations(runtime, now_ms);
        try self.preserveTerminalObservations();
        result.completed_split = self.compactCompletedSplits();
        result.completed_merge = self.compactCompletedMerges();
        self.metrics.stepped_split_transitions += result.stepped_split;
        self.metrics.stepped_merge_transitions += result.stepped_merge;
        self.metrics.completed_split_transitions += result.completed_split;
        self.metrics.completed_merge_transitions += result.completed_merge;
        self.metrics.awaiting_split_source_start += result.awaiting_split_source_start;
        self.metrics.bootstrapping_split_destination += result.bootstrapping_split_destination;
        self.metrics.split_replay_blocked += result.split_replay_blocked;
        self.metrics.split_ready_to_finalize += result.split_ready_to_finalize;
        self.metrics.awaiting_merge_receiver_acceptance += result.awaiting_merge_receiver_acceptance;
        self.metrics.bootstrapping_merge_receiver += result.bootstrapping_merge_receiver;
        self.metrics.merge_replay_blocked += result.merge_replay_blocked;
        self.metrics.merge_ready_to_finalize += result.merge_ready_to_finalize;
        self.metrics.queued_split_transitions = self.pending_split.items.len;
        self.metrics.queued_merge_transitions = self.pending_merge.items.len;
        return result;
    }

    fn metadataRuntime(self: *TransitionService) metadata.MetadataTransitionRuntime {
        return .{
            .ptr = self,
            .vtable = &.{
                .observe_split = observeSplitMeta,
                .observe_merge = observeMergeMeta,
                .execute = executeMeta,
            },
        };
    }

    fn observeSplitMeta(ptr: *anyopaque, record: metadata.SplitTransitionRecord) !metadata.SplitObservation {
        const self: *TransitionService = @ptrCast(@alignCast(ptr));
        return switch (self.ops) {
            .runtime => |*runtime| try runtime.metadataRuntime().observeSplit(record),
            .adapter => |*adapter| try adapter.adapter().observeSplit(record),
        };
    }

    fn observeMergeMeta(ptr: *anyopaque, record: metadata.MergeTransitionRecord) !metadata.MergeObservation {
        if (record.online != null) return error.OnlineMergeUnavailable;
        const self: *TransitionService = @ptrCast(@alignCast(ptr));
        return switch (self.ops) {
            .runtime => |*runtime| try runtime.metadataRuntime().observeMerge(record),
            .adapter => |*adapter| try adapter.adapter().observeMerge(record),
        };
    }

    fn executeMeta(ptr: *anyopaque, action: metadata.TransitionAction) !void {
        const self: *TransitionService = @ptrCast(@alignCast(ptr));
        switch (self.ops) {
            .runtime => |*runtime| try runtime.metadataRuntime().execute(action),
            .adapter => |*adapter| try adapter.adapter().execute(action),
        }
    }

    fn refreshTerminalObservations(
        self: *TransitionService,
        runtime: metadata.MetadataTransitionRuntime,
        now_ms: u64,
    ) !void {
        const split_records = try self.snapshotPendingRecords(metadata.SplitTransitionRecord);
        defer self.freePendingSnapshot(split_records);
        for (split_records) |record| {
            if (!self.pendingRecordMatches(record)) continue;
            if (record.phase != .finalized and record.phase != .rolled_back) continue;
            if (self.cached_split_observations.get(record.transition_id)) |cached| {
                if (cached.attempt_epoch == record.attempt_epoch and
                    observationFresh(cached.observed_at_ms, now_ms) and
                    splitObservationMatchesTerminalRecord(record, cached.observation))
                {
                    _ = self.split_retries.remove(record.transition_id);
                    _ = self.split_observation_retries.remove(record.transition_id);
                    continue;
                }
            }
            if (retryPending(&self.split_retries, record.transition_id, now_ms)) continue;
            if (!self.pendingRecordMatches(record)) continue;
            const observation = runtime.observeSplit(record) catch |err| {
                if (!self.pendingRecordMatches(record)) continue;
                try recordRetry(
                    self.alloc,
                    &self.split_retries,
                    record.transition_id,
                    now_ms,
                    self.retry_jitter_salt,
                );
                std.log.warn("terminal split transition observation failed transition_id={d} err={s}", .{
                    record.transition_id,
                    @errorName(err),
                });
                continue;
            };
            if (!self.pendingRecordMatches(record)) continue;
            _ = self.split_retries.remove(record.transition_id);
            _ = self.split_observation_retries.remove(record.transition_id);
            try self.rememberCachedSplitObservation(
                record.transition_id,
                record.attempt_epoch,
                now_ms,
                observation,
            );
        }

        const merge_records = try self.snapshotPendingRecords(metadata.MergeTransitionRecord);
        defer self.freePendingSnapshot(merge_records);
        for (merge_records) |record| {
            if (record.online != null) continue;
            if (!self.pendingRecordMatches(record)) continue;
            if (record.phase != .finalized and record.phase != .rolled_back) continue;
            if (self.cached_merge_observations.get(record.transition_id)) |cached| {
                if (observationFresh(cached.observed_at_ms, now_ms) and
                    mergeObservationMatchesTerminalRecord(record, cached.observation))
                {
                    _ = self.merge_retries.remove(record.transition_id);
                    _ = self.merge_observation_retries.remove(record.transition_id);
                    continue;
                }
            }
            if (retryPending(&self.merge_retries, record.transition_id, now_ms)) continue;
            if (!self.pendingRecordMatches(record)) continue;
            if (!try self.allowMergeDriver(record)) continue;
            const observation = runtime.observeMerge(record) catch |err| {
                if (!self.pendingRecordMatches(record)) continue;
                try recordRetry(
                    self.alloc,
                    &self.merge_retries,
                    record.transition_id,
                    now_ms,
                    self.retry_jitter_salt,
                );
                std.log.warn("terminal merge transition observation failed transition_id={d} err={s}", .{
                    record.transition_id,
                    @errorName(err),
                });
                continue;
            };
            if (!self.pendingRecordMatches(record)) continue;
            _ = self.merge_retries.remove(record.transition_id);
            _ = self.merge_observation_retries.remove(record.transition_id);
            try self.rememberCachedMergeObservation(record.transition_id, now_ms, observation);
        }
    }

    fn preserveTerminalObservations(self: *TransitionService) !void {
        for (self.pending_split.items) |record| {
            if (record.phase != .finalized and record.phase != .rolled_back) continue;
            const cached = self.cached_split_observations.get(record.transition_id) orelse continue;
            if (cached.attempt_epoch != record.attempt_epoch) continue;
            if (!splitObservationMatchesTerminalRecord(record, cached.observation)) continue;
            try self.rememberCompletedSplitObservation(record, cached.observation);
        }

        for (self.pending_merge.items) |record| {
            if (record.phase != .finalized and record.phase != .rolled_back) continue;
            const cached = self.cached_merge_observations.get(record.transition_id) orelse continue;
            if (!mergeObservationMatchesTerminalRecord(record, cached.observation)) continue;
            try self.rememberCompletedMergeObservation(
                record.transition_id,
                cached.observation,
            );
        }
    }

    fn compactCompletedSplits(self: *TransitionService) usize {
        var write_index: usize = 0;
        var removed: usize = 0;
        for (self.pending_split.items, 0..) |record, read_index| {
            const completed = if (findCompletedSplitIndex(
                self.completed_split_observations.items,
                record.transition_id,
            )) |index| blk: {
                const observation = self.completed_split_observations.items[index];
                break :blk std.meta.eql(observation.attempt, SplitAttempt.from(record)) and
                    splitObservationMatchesTerminalRecord(record, observation.observation);
            } else false;
            if (completed) {
                _ = self.split_retries.remove(record.transition_id);
                _ = self.split_observation_retries.remove(record.transition_id);
                _ = self.removeCachedSplit(record.transition_id);
                var doomed = record;
                deinitSplitRecord(self.alloc, &doomed);
                removed += 1;
                continue;
            }
            if (write_index != read_index) self.pending_split.items[write_index] = record;
            write_index += 1;
        }
        self.pending_split.items.len = write_index;
        return removed;
    }

    fn compactCompletedMerges(self: *TransitionService) usize {
        var write_index: usize = 0;
        var removed: usize = 0;
        for (self.pending_merge.items, 0..) |record, read_index| {
            const completed = if (findCompletedMergeIndex(
                self.completed_merge_observations.items,
                record.transition_id,
            )) |index|
                mergeObservationMatchesTerminalRecord(
                    record,
                    self.completed_merge_observations.items[index].observation,
                )
            else
                false;
            if (completed) {
                _ = self.merge_retries.remove(record.transition_id);
                _ = self.merge_observation_retries.remove(record.transition_id);
                _ = self.removeCachedMerge(record.transition_id);
                var doomed = record;
                deinitMergeRecord(self.alloc, &doomed);
                removed += 1;
                continue;
            }
            if (write_index != read_index) self.pending_merge.items[write_index] = record;
            write_index += 1;
        }
        self.pending_merge.items.len = write_index;
        return removed;
    }

    fn rememberCompletedSplitObservation(
        self: *TransitionService,
        record: metadata.SplitTransitionRecord,
        observation: metadata.SplitObservation,
    ) !void {
        const entry = CompletedSplitObservation{
            .transition_id = record.transition_id,
            .attempt = SplitAttempt.from(record),
            .observation = observation,
        };
        if (findCompletedSplitIndex(self.completed_split_observations.items, record.transition_id)) |index| {
            self.completed_split_observations.items[index] = entry;
            return;
        }
        if (self.completed_split_observations.items.len == max_completed_transition_observations) {
            self.completed_split_observations.items[self.completed_split_evict_index] = entry;
            self.completed_split_evict_index =
                (self.completed_split_evict_index + 1) % max_completed_transition_observations;
            return;
        }
        try self.completed_split_observations.append(self.alloc, entry);
    }

    fn rememberCachedSplitObservation(
        self: *TransitionService,
        transition_id: u64,
        attempt_epoch: u64,
        observed_at_ms: u64,
        observation: metadata.SplitObservation,
    ) !void {
        try self.cached_split_observations.put(self.alloc, transition_id, .{
            .transition_id = transition_id,
            .attempt_epoch = attempt_epoch,
            .observed_at_ms = observed_at_ms,
            .observation = observation,
        });
    }

    fn rememberCachedMergeObservation(
        self: *TransitionService,
        transition_id: u64,
        observed_at_ms: u64,
        observation: metadata.MergeObservation,
    ) !void {
        try self.cached_merge_observations.put(self.alloc, transition_id, .{
            .transition_id = transition_id,
            .observed_at_ms = observed_at_ms,
            .observation = observation,
        });
    }

    fn rememberCompletedMergeObservation(
        self: *TransitionService,
        transition_id: u64,
        observation: metadata.MergeObservation,
    ) !void {
        if (findCompletedMergeIndex(self.completed_merge_observations.items, transition_id)) |index| {
            self.completed_merge_observations.items[index].observation = observation;
            return;
        }
        if (self.completed_merge_observations.items.len == max_completed_transition_observations) {
            self.completed_merge_observations.items[self.completed_merge_evict_index] = .{
                .transition_id = transition_id,
                .observation = observation,
            };
            self.completed_merge_evict_index =
                (self.completed_merge_evict_index + 1) % max_completed_transition_observations;
            return;
        }
        try self.completed_merge_observations.append(self.alloc, .{
            .transition_id = transition_id,
            .observation = observation,
        });
    }

    fn removeCompletedSplit(self: *TransitionService, transition_id: u64) bool {
        const index = findCompletedSplitIndex(self.completed_split_observations.items, transition_id) orelse return false;
        _ = self.completed_split_observations.orderedRemove(index);
        return true;
    }

    fn removeCompletedMerge(self: *TransitionService, transition_id: u64) bool {
        const index = findCompletedMergeIndex(self.completed_merge_observations.items, transition_id) orelse return false;
        _ = self.completed_merge_observations.orderedRemove(index);
        return true;
    }

    fn removeCachedSplit(self: *TransitionService, transition_id: u64) bool {
        return self.cached_split_observations.remove(transition_id);
    }

    fn removeCachedMerge(self: *TransitionService, transition_id: u64) bool {
        return self.cached_merge_observations.remove(transition_id);
    }
};

fn realMonotonicMillis(_: ?*anyopaque) u64 {
    return @intCast(@divTrunc(platform_time.monotonicNs(), std.time.ns_per_ms));
}

fn randomRetryJitterSalt() u64 {
    var salt: u64 = undefined;
    std.Options.debug_io.random(std.mem.asBytes(&salt));
    return if (salt == 0) 1 else salt;
}

/// Resolves optional caller-owned entropy without forcing production callers
/// to know how retry salts are generated.
pub fn resolveRetryJitterSalt(configured: ?u64) u64 {
    return configured orelse randomRetryJitterSalt();
}

fn mixRetryJitter(value: u64) u64 {
    var mixed = value;
    mixed = (mixed ^ (mixed >> 30)) *% 0xbf58_476d_1ce4_e5b9;
    mixed = (mixed ^ (mixed >> 27)) *% 0x94d0_49bb_1331_11eb;
    return mixed ^ (mixed >> 31);
}

fn retryDelayMs(
    jitter_salt: u64,
    transition_id: u64,
    failures: u8,
) u64 {
    const shift: u6 = @intCast(@min(failures - 1, 6));
    const ceiling_ms = @min(transition_retry_initial_ms << shift, transition_retry_max_ms);
    // A zero salt is reserved for deterministic tests. Production services
    // receive an independently randomized salt so replicas and transitions do
    // not synchronize their retry waves during a shared outage.
    if (jitter_salt == 0) return ceiling_ms;
    const floor_ms = @max(ceiling_ms / 2, 1);
    const span_ms = ceiling_ms - floor_ms + 1;
    const entropy = mixRetryJitter(
        jitter_salt ^ transition_id ^ (@as(u64, failures) *% 0x9e37_79b9_7f4a_7c15),
    );
    return floor_ms + (entropy % span_ms);
}

fn retryPending(retries: *const std.AutoHashMapUnmanaged(u64, TransitionRetry), transition_id: u64, now_ms: u64) bool {
    const retry = retries.get(transition_id) orelse return false;
    return now_ms < retry.retry_at_ms;
}

fn recordRetry(
    alloc: std.mem.Allocator,
    retries: *std.AutoHashMapUnmanaged(u64, TransitionRetry),
    transition_id: u64,
    now_ms: u64,
    jitter_salt: u64,
) !void {
    const entry = try retries.getOrPut(alloc, transition_id);
    const failures = if (entry.found_existing) @min(entry.value_ptr.failures +| 1, 8) else 1;
    const delay_ms = retryDelayMs(jitter_salt, transition_id, failures);
    entry.value_ptr.* = .{
        .failures = failures,
        .retry_at_ms = now_ms +| delay_ms,
    };
}

test "transition retry jitter is bounded and desynchronizes services" {
    for (1..9) |failure_index| {
        const failures: u8 = @intCast(failure_index);
        const ceiling_ms = retryDelayMs(0, 77, failures);
        const jittered_ms = retryDelayMs(0x1234_5678_9abc_def0, 77, failures);
        try std.testing.expect(jittered_ms >= @max(ceiling_ms / 2, 1));
        try std.testing.expect(jittered_ms <= ceiling_ms);
    }

    const baseline_ms = retryDelayMs(1, 77, 4);
    var found_distinct_delay = false;
    for (2..32) |salt| {
        if (retryDelayMs(@intCast(salt), 77, 4) != baseline_ms) {
            found_distinct_delay = true;
            break;
        }
    }
    try std.testing.expect(found_distinct_delay);
}

// Value equality, including owned strings: identical metadata replacement is
// harmless, but removed/replaced attempts and rollback changes fence stale I/O.
fn transitionRecordEqual(left: anytype, right: @TypeOf(left)) bool {
    return switch (@typeInfo(@TypeOf(left))) {
        .@"struct" => |info| blk: {
            inline for (info.field_names) |reflected_name|
                if (!transitionRecordEqual(@field(left, reflected_name), @field(right, reflected_name))) break :blk false;
            break :blk true;
        },
        .optional => if (left) |value| if (right) |other| transitionRecordEqual(value, other) else false else right == null,
        .pointer => std.mem.eql(u8, left, right),
        else => std.meta.eql(left, right),
    };
}

fn findSplitIndex(records: []const metadata.SplitTransitionRecord, transition_id: u64) ?usize {
    for (records, 0..) |record, i| {
        if (record.transition_id == transition_id) return i;
    }
    return null;
}

fn findMergeIndex(records: []const metadata.MergeTransitionRecord, transition_id: u64) ?usize {
    for (records, 0..) |record, i| {
        if (record.transition_id == transition_id) return i;
    }
    return null;
}

fn findCompletedSplitIndex(records: []const CompletedSplitObservation, transition_id: u64) ?usize {
    for (records, 0..) |record, i| {
        if (record.transition_id == transition_id) return i;
    }
    return null;
}

fn findCompletedMergeIndex(records: []const metadata.MergeRuntimeObservation, transition_id: u64) ?usize {
    for (records, 0..) |record, i| {
        if (record.transition_id == transition_id) return i;
    }
    return null;
}

fn observationFresh(observed_at_ms: u64, now_ms: u64) bool {
    if (now_ms < observed_at_ms) return false;
    return now_ms - observed_at_ms < transition_observation_refresh_ms;
}

fn splitObservationMatchesTerminalRecord(
    record: metadata.SplitTransitionRecord,
    observation: metadata.SplitObservation,
) bool {
    return switch (record.phase) {
        .finalized => observation.status.phase == .finalized,
        .rolled_back => observation.status.phase == .rolled_back,
        else => false,
    };
}

fn mergeObservationMatchesTerminalRecord(
    record: metadata.MergeTransitionRecord,
    observation: metadata.MergeObservation,
) bool {
    return switch (record.phase) {
        .finalized => observation.donor.phase == .finalized and observation.receiver.phase == .finalized,
        .rolled_back => observation.donor.phase == .rolled_back and observation.receiver.phase == .rolled_back,
        else => false,
    };
}

fn splitObservationFresh(
    records: *const std.AutoHashMapUnmanaged(u64, CachedSplitObservation),
    record: metadata.SplitTransitionRecord,
    now_ms: u64,
) bool {
    const cached = records.get(record.transition_id) orelse return false;
    return cached.attempt_epoch == record.attempt_epoch and
        observationFresh(cached.observed_at_ms, now_ms);
}

fn mergeObservationFresh(
    records: *const std.AutoHashMapUnmanaged(u64, CachedMergeObservation),
    transition_id: u64,
    now_ms: u64,
) bool {
    const cached = records.get(transition_id) orelse return false;
    return observationFresh(cached.observed_at_ms, now_ms);
}

fn cloneSplitRecord(alloc: std.mem.Allocator, record: metadata.SplitTransitionRecord) !metadata.SplitTransitionRecord {
    return try metadata.table_manager.cloneSplitTransitionRecord(alloc, record);
}

fn deinitSplitRecord(alloc: std.mem.Allocator, record: *metadata.SplitTransitionRecord) void {
    metadata.table_manager.freeSplitTransitionRecord(alloc, record.*);
    record.* = undefined;
}

fn cloneMergeRecord(alloc: std.mem.Allocator, record: metadata.MergeTransitionRecord) !metadata.MergeTransitionRecord {
    return try metadata.table_manager.cloneMergeTransitionRecord(alloc, record);
}

fn deinitMergeRecord(alloc: std.mem.Allocator, record: *metadata.MergeTransitionRecord) void {
    metadata.table_manager.freeMergeTransitionRecord(alloc, record.*);
    record.* = undefined;
}

test "metadata transition driver online service never invokes ordinary merge fallback" {
    const Stub = struct {
        const Parent = @This();
        ordinary_calls: usize = 0,
        admission_calls: usize = 0,
        publication_calls: usize = 0,
        artifact_pending: bool = false,
        recovery_published: bool = false,
        recovered_durable: ?@import("../metadata/online_merge.zig").State = null,
        admission_mode: enum { transient, eligible, ineligible } = .transient,
        initial: @import("../metadata/online_merge.zig").State = undefined,
        fn statementOwned(_: *anyopaque, _: metadata.MergeTransitionRecord) !bool {
            return false;
        }
        fn admit(ptr: *anyopaque, _: metadata.MergeTransitionRecord) !?@import("../metadata/online_merge.zig").State {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.admission_calls += 1;
            return switch (self.admission_mode) {
                .transient => error.GroupLeaderUnavailable,
                .eligible => self.initial,
                .ineligible => null,
            };
        }
        fn now(ptr: ?*anyopaque) u64 {
            return @as(*u64, @ptrCast(@alignCast(ptr.?))).*;
        }
        fn observe(ptr: *anyopaque, state: @import("../metadata/online_merge.zig").State) !@import("../metadata/online_merge.zig").Observation {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            if (state.phase != .publish) return error.UnexpectedOnlineStep;
            if (self.recovery_published) {
                const certificate: @import("antfly_local_sources").storage_source_snapshot.Certificate = .{ .cut = .{ .namespace = state.scope.fence.namespace, .applied_index = 19, .retained_start = 11 }, .objects = 1, .content_bytes = 100, .schema_manifest_digest = @splat(2), .ordered_content_digest = @splat(3) };
                return .{ .scope = state.scope, .certificate = certificate, .source_progress = .{ .namespace = state.scope.namespace(), .consumer_epoch = state.scope.consumer_epoch, .pin = state.scope.pin(), .start = 11, .acknowledged = 11, .admitted_applied_index = 19, .snapshot_phase = .published, .snapshot_certificate = try certificate.digest() } };
            }
            return .{ .scope = state.scope, .source_progress = .{ .namespace = state.scope.namespace(), .consumer_epoch = state.scope.consumer_epoch, .pin = state.scope.pin(), .start = 11, .acknowledged = 11, .admitted_applied_index = 19, .snapshot_phase = .pinned } };
        }
        fn execute(ptr: *anyopaque, _: @import("../metadata/online_merge.zig").State, action: @import("../metadata/online_merge.zig").Action, _: *const @import("../metadata/online_merge.zig").Observation) !void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            if (action != .prepare_certificate) return error.UnexpectedOnlineStep;
            self.publication_calls += 1;
            if (self.artifact_pending) return error.OnlineMergeArtifactPending;
            return error.OnlineMergePublicationPending;
        }
        fn cas(ptr: *anyopaque, previous: @import("../metadata/online_merge.zig").State, next: @import("../metadata/online_merge.zig").State, cancel: bool, proof: ?@import("../metadata/online_merge.zig").DagCutoverProof) !bool {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            if (!self.recovery_published) return error.UnexpectedOnlineStep;
            try std.testing.expect(!cancel);
            try std.testing.expect(proof == null);
            try std.testing.expectEqual(.publish, previous.phase);
            try std.testing.expectEqual(.snapshot, next.phase);
            try std.testing.expect(@import("../metadata/online_merge.zig").updateAllowed(previous, next));
            self.recovered_durable = next;
            return true;
        }
        const vtable: shard_ops.ShardOperationAdapter.VTable = blk: {
            var value: shard_ops.ShardOperationAdapter.VTable = undefined;
            for (@typeInfo(@TypeOf(value)).@"struct".field_names, @typeInfo(@TypeOf(value)).@"struct".field_types) |reflected_name, field_type| {
                if (@typeInfo(field_type) == .optional) {
                    @field(value, reflected_name) = null;
                    continue;
                }
                @field(value, reflected_name) = struct {
                    fn call(ptr: *anyopaque, _: u64, _: @typeInfo(@typeInfo(field_type).pointer.child).@"fn".param_types[2].?) @typeInfo(@typeInfo(field_type).pointer.child).@"fn".return_type.? {
                        const self: *Parent = @ptrCast(@alignCast(ptr));
                        self.ordinary_calls += 1;
                        return error.UnexpectedOrdinaryMergeFallback;
                    }
                }.call;
            }
            break :blk value;
        };
    };
    var stub = Stub{};
    var service = try TransitionService.init(std.testing.allocator, shard_ops.ShardOperationAdapter{ .ptr = &stub, .vtable = &Stub.vtable });
    defer service.deinit();
    const record: metadata.MergeTransitionRecord = .{
        .transition_id = 1,
        .donor_group_id = 2,
        .receiver_group_id = 3,
        .table_contract = .{ .table_id = 1, .table_name = "docs", .schema_json = "{}", .indexes_json = "{}", .source_identity = .{ .shard_id = 2, .range_id = 4 }, .target_identity = .{ .shard_id = 3, .range_id = 5 } },
        .online = .{ .scope = .{ .fence = .{ .transition_id = 1, .attempt = 1, .owner_group_id = 2, .peer_group_id = 3, .role = .merge_source, .namespace = .{ .table_id = 1, .shard_id = 2, .range_id = 4 }, .catalog_digest = @splat(1) }, .receiver_namespace = .{ .table_id = 1, .shard_id = 3, .range_id = 5 }, .consumer_epoch = 1, .copy_attempt = .{ .donor_term = 1, .sequence = 1 } } },
    };
    try service.submitMerge(record);
    try service.refreshPendingObservations();
    const result = try service.stepPending();
    try std.testing.expectEqual(@as(usize, 0), result.stepped_merge);
    try std.testing.expectEqual(@as(usize, 1), service.pending_merge.items.len);
    try std.testing.expect(service.pending_merge.items[0].online.?.eql(record.online.?));
    var direct = record;
    try std.testing.expectError(error.OnlineMergeUnavailable, metadata.TransitionDriver.stepMerge(service.metadataRuntime(), &direct));
    try std.testing.expectEqual(@as(usize, 0), stub.ordinary_calls);
    try std.testing.expect(service.removeMerge(record.transition_id));
    var ordinary = record;
    ordinary.online = null;
    try service.submitMerge(ordinary);
    stub.initial = record.online.?;
    var capabilities: @import("../metadata/online_merge.zig").Capabilities = .{};
    inline for (comptime std.meta.fieldNames(@TypeOf(capabilities))) |reflected_name| @field(capabilities, reflected_name) = true;
    service.online_driver = .{ .ptr = &stub, .capabilities = capabilities, .observe = Stub.observe, .execute = Stub.execute, .compare_and_set = Stub.cas, .admit = Stub.admit };
    // A statement nomination is also a plain prepare row. Neither a
    // follower's observation nor a leader's admission may start legacy I/O.
    service.merge_driver_guard = .{ .ptr = &stub, .allow = Stub.statementOwned };
    try service.refreshPendingObservations();
    try std.testing.expectEqual(0, (try service.stepPending()).stepped_merge);
    try std.testing.expectEqual(0, stub.admission_calls);
    try std.testing.expectEqual(0, stub.ordinary_calls);
    service.merge_driver_guard = null;
    _ = try service.stepPending();
    try std.testing.expectEqual(@as(usize, 1), stub.admission_calls);
    try std.testing.expectEqual(@as(usize, 0), stub.ordinary_calls);
    try std.testing.expect(service.pending_merge.items[0].online == null);
    service.merge_retries.clearRetainingCapacity();
    stub.admission_mode = .eligible;
    _ = try service.stepPending();
    try std.testing.expectEqual(@as(usize, 2), stub.admission_calls);
    try std.testing.expectEqual(@as(usize, 0), stub.ordinary_calls);
    try std.testing.expect(service.pending_merge.items[0].online.?.eql(stub.initial));
    try std.testing.expect(service.removeMerge(record.transition_id));
    try service.submitMerge(ordinary);
    stub.admission_mode = .ineligible;
    _ = try service.stepPending();
    try std.testing.expectEqual(@as(usize, 3), stub.admission_calls);
    try std.testing.expect(stub.ordinary_calls != 0);
    try std.testing.expect(service.removeMerge(record.transition_id));
    var publishing = record;
    publishing.online.?.phase = .publish;
    try service.submitMerge(publishing);
    var clock_ms: u64 = 1000;
    service.retry_clock = .{ .ptr = &clock_ms, .now_ms_fn = Stub.now };
    service.retry_jitter_salt = 0;
    _ = try service.stepPending();
    try std.testing.expectEqual(@as(usize, 1), stub.publication_calls);
    const pending = service.merge_retries.get(record.transition_id).?;
    try std.testing.expectEqual(@as(u8, 0), pending.failures);
    try std.testing.expectEqual(@as(u64, 1250), pending.retry_at_ms);
    clock_ms = 1249;
    _ = try service.stepPending();
    try std.testing.expectEqual(@as(usize, 1), stub.publication_calls);
    clock_ms = 1250;
    _ = try service.stepPending();
    try std.testing.expectEqual(@as(usize, 2), stub.publication_calls);
    try std.testing.expectEqual(@as(u64, 1500), service.merge_retries.get(record.transition_id).?.retry_at_ms);
    // The same bounded progress policy applies to artifact transfer/verifier
    // slices, without treating successful work as an exponential failure.
    stub.artifact_pending = true;
    clock_ms = 1500;
    _ = try service.stepPending();
    try std.testing.expectEqual(@as(usize, 3), stub.publication_calls);
    try std.testing.expectEqual(@as(u8, 0), service.merge_retries.get(record.transition_id).?.failures);
    try std.testing.expectEqual(@as(u64, 1750), service.merge_retries.get(record.transition_id).?.retry_at_ms);
    clock_ms = 1749;
    _ = try service.stepPending();
    try std.testing.expectEqual(@as(usize, 3), stub.publication_calls);
    clock_ms = 1750;
    _ = try service.stepPending();
    try std.testing.expectEqual(@as(usize, 4), stub.publication_calls);
    try std.testing.expectEqual(@as(u8, 0), service.merge_retries.get(record.transition_id).?.failures);
    try std.testing.expectEqual(@as(u64, 2000), service.merge_retries.get(record.transition_id).?.retry_at_ms);
    // Explicit disable changes admission policy, not recovery authority.
    // Exercise the actual scheduler with the recovery-only installed shape.
    try std.testing.expect(service.removeMerge(record.transition_id));
    service.online_driver.?.admit = null;
    const admissions_before = stub.admission_calls;
    const ordinary_before = stub.ordinary_calls;
    try service.submitMerge(ordinary);
    _ = try service.stepPending();
    try std.testing.expectEqual(admissions_before, stub.admission_calls);
    try std.testing.expect(stub.ordinary_calls > ordinary_before);
    try std.testing.expect(service.pending_merge.items[0].online == null);
    try std.testing.expect(service.removeMerge(record.transition_id));
    const ordinary_before_recovery = stub.ordinary_calls;
    stub.recovery_published = true;
    try service.submitMerge(publishing);
    _ = try service.stepPending();
    try std.testing.expectEqual(admissions_before, stub.admission_calls);
    try std.testing.expectEqual(ordinary_before_recovery, stub.ordinary_calls);
    try std.testing.expectEqual(.snapshot, service.pending_merge.items[0].online.?.phase);
    try std.testing.expect(stub.recovered_durable.?.eql(service.pending_merge.items[0].online.?));
}

test "transition service owns records and fences reentrant observations" {
    const Pass = enum { step, background, terminal };
    const Stub = struct {
        service: *TransitionService = undefined,
        remove: bool,
        fail: bool,
        calls: usize = 0,

        const vtable: shard_ops.ShardOperationAdapter.VTable = blk: {
            var value: shard_ops.ShardOperationAdapter.VTable = undefined;
            for (@typeInfo(@TypeOf(value)).@"struct".field_names, @typeInfo(@TypeOf(value)).@"struct".field_types) |reflected_name, field_type| {
                if (std.mem.eql(u8, reflected_name, "observe_split")) {
                    @field(value, reflected_name) = observeSplit;
                } else if (std.mem.eql(u8, reflected_name, "observe_merge")) {
                    @field(value, reflected_name) = observeMerge;
                } else if (@typeInfo(field_type) == .optional) {
                    @field(value, reflected_name) = null;
                } else {
                    @field(value, reflected_name) = struct {
                        fn call(_: *anyopaque, _: u64, _: @typeInfo(@typeInfo(field_type).pointer.child).@"fn".param_types[2].?) !void {
                            return error.UnexpectedStaleTransitionAction;
                        }
                    }.call;
                }
            }
            break :blk value;
        };

        fn mutate(self: *@This(), record: anytype) !void {
            self.calls += 1;
            const split = @TypeOf(record) == metadata.SplitTransitionRecord;
            if (split) {
                try std.testing.expect(self.service.removeSplit(record.transition_id));
            } else {
                try std.testing.expect(self.service.removeMerge(record.transition_id));
            }
            if (!self.remove) {
                var replacement = record;
                replacement.phase = .prepare;
                replacement.rollback_reason = "replacement-rollback";
                if (split) replacement.attempt_epoch += 1 else replacement.receiver_group_id += 1;
                if (split) try self.service.submitSplit(replacement) else try self.service.submitMerge(replacement);
            }
            // Reallocate the pending array while the outer pass is suspended.
            for (100..132) |id| {
                var extra = record;
                extra.transition_id = id;
                extra.phase = .prepare;
                if (split) try self.service.submitSplit(extra) else try self.service.submitMerge(extra);
            }
            const nested = try self.service.stepPending();
            try std.testing.expectEqual(@as(usize, 0), nested.stepped_split + nested.stepped_merge);
            try self.service.refreshPendingObservations();
            try std.testing.expectEqual(@as(usize, 1), self.calls);
            // This borrow must still describe the original owned snapshot.
            try std.testing.expectEqualStrings("original-table", record.table_contract.table_name);
            try std.testing.expect(record.rollback_reason == null);
        }

        fn observeSplit(ptr: *anyopaque, _: u64, record: metadata.SplitTransitionRecord) !metadata.SplitObservation {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            try self.mutate(record);
            if (self.fail) return error.SupersededObservation;
            return std.mem.zeroes(metadata.SplitObservation);
        }
        fn observeMerge(ptr: *anyopaque, _: u64, record: metadata.MergeTransitionRecord) !metadata.MergeObservation {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            try self.mutate(record);
            if (self.fail) return error.SupersededObservation;
            return std.mem.zeroes(metadata.MergeObservation);
        }
    };
    inline for (.{ metadata.SplitTransitionRecord, metadata.MergeTransitionRecord }) |T| {
        for ([_]Pass{ .step, .background, .terminal }) |pass| {
            for ([_]bool{ false, true }) |remove| {
                for ([_]bool{ false, true }) |fail| {
                    var stub = Stub{ .remove = remove, .fail = fail };
                    var service = try TransitionService.init(std.testing.allocator, shard_ops.ShardOperationAdapter{ .ptr = &stub, .vtable = &Stub.vtable });
                    defer service.deinit();
                    stub.service = &service;
                    var record: T = if (T == metadata.SplitTransitionRecord)
                        .{ .transition_id = 1, .attempt_epoch = 1, .source_group_id = 2, .destination_group_id = 3 }
                    else
                        .{ .transition_id = 1, .donor_group_id = 2, .receiver_group_id = 3 };
                    record.table_contract.table_name = "original-table";
                    if (pass == .terminal) record.phase = .finalized;
                    if (T == metadata.SplitTransitionRecord) try service.submitSplit(record) else try service.submitMerge(record);
                    if (pass == .background) try service.refreshPendingObservations() else _ = try service.stepPending();
                    try std.testing.expectEqual(@as(usize, 1), stub.calls);
                    try std.testing.expect(!service.pendingRecordMatches(record));
                    try std.testing.expectEqual(@as(usize, 0), service.cached_split_observations.count() + service.cached_merge_observations.count());
                    try std.testing.expectEqual(@as(usize, 0), service.split_retries.count() + service.merge_retries.count() + service.split_observation_retries.count() + service.merge_observation_retries.count());
                }
            }
        }
    }
}

test "transition service pending snapshots unwind allocation failures" {
    const Probe = struct {
        fn run(alloc: std.mem.Allocator) !void {
            var service = TransitionService{
                .alloc = alloc,
                .retry_clock = RetryClock.real(),
                .retry_jitter_salt = 1,
                .ops = .{ .runtime = .{} },
            };
            defer service.deinit();
            try service.submitSplit(.{
                .transition_id = 1,
                .attempt_epoch = 1,
                .source_group_id = 2,
                .destination_group_id = 3,
                .split_key = "middle",
                .source_range_end = "end",
                .table_contract = .{ .table_name = "docs", .schema_json = "{}", .indexes_json = "{}" },
            });
            try service.submitMerge(.{
                .transition_id = 4,
                .donor_group_id = 5,
                .receiver_group_id = 6,
                .rollback_reason = "operator",
                .table_contract = .{ .table_name = "docs", .schema_json = "{}", .indexes_json = "{}" },
            });
            const splits = try service.snapshotPendingRecords(metadata.SplitTransitionRecord);
            defer service.freePendingSnapshot(splits);
            const merges = try service.snapshotPendingRecords(metadata.MergeTransitionRecord);
            defer service.freePendingSnapshot(merges);
        }
    };
    try std.testing.checkAllAllocationFailures(std.testing.allocator, Probe.run, .{});
}

test "transition service steps split and merge queues through runtime" {
    const FakeSplit = struct {
        status: data.SplitTransitionStatus = .{
            .phase = .prepare,
            .source_split_phase = .prepare,
            .bootstrapped = false,
            .replay_required = false,
            .replay_caught_up = false,
            .cutover_ready = false,
            .destination_ready_for_reads = false,
            .source_delta_sequence = 0,
            .dest_delta_sequence = 0,
        },

        fn iface(self: *@This()) transition_runtime.SplitRuntime {
            return .{
                .ptr = self,
                .vtable = &.{
                    .observe_status = observeStatus,
                    .prepare_source = prepareSource,
                    .start_source = startSource,
                    .bootstrap_destination = bootstrapDestination,
                    .catch_up_destination = catchUpDestination,
                    .finalize_source = finalizeSource,
                    .rollback_source = rollbackSource,
                },
            };
        }

        fn observeStatus(ptr: *anyopaque, _: u64, _: u64, _: u64, _: u64) !data.SplitTransitionStatus {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            return self.status;
        }

        fn prepareSource(ptr: *anyopaque, _: u64, _: u64, _: u64, _: u64, _: []const u8, _: ?[]const u8) !bool {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.status.phase = .prepare;
            self.status.source_split_phase = .prepare;
            return true;
        }

        fn startSource(ptr: *anyopaque, _: u64, _: u64, _: u64, _: u64) !bool {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.status.phase = .bootstrap_peer;
            self.status.source_split_phase = .splitting;
            self.status.replay_required = true;
            return true;
        }

        fn bootstrapDestination(ptr: *anyopaque, _: u64, _: u64, _: u64, _: u64) !bool {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.status.phase = .replay_deltas;
            self.status.bootstrapped = true;
            self.status.source_delta_sequence = 1;
            self.status.dest_delta_sequence = 0;
            return true;
        }

        fn catchUpDestination(ptr: *anyopaque, _: u64, _: u64, _: u64, _: u64) !usize {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.status.phase = .cutover_ready;
            self.status.replay_caught_up = true;
            self.status.cutover_ready = true;
            self.status.destination_ready_for_reads = true;
            self.status.dest_delta_sequence = 1;
            return 1;
        }

        fn finalizeSource(ptr: *anyopaque, _: u64, _: u64, _: u64, _: u64) !bool {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.status.phase = .finalized;
            self.status.source_split_phase = .none;
            self.status.replay_required = false;
            return true;
        }

        fn rollbackSource(_: *anyopaque, _: u64, _: u64, _: u64, _: u64) !bool {
            return true;
        }
    };

    const FakeMerge = struct {
        status: data.MergeTransitionStatus = .{
            .phase = .prepare,
            .donor_group_id = 21,
            .receiver_group_id = 22,
            .receiver_accepts_donor_range = false,
            .bootstrapped = false,
            .replay_required = false,
            .replay_caught_up = false,
            .cutover_ready = false,
            .receiver_ready_for_reads = false,
            .donor_delta_sequence = 0,
            .receiver_delta_sequence = 0,
        },

        fn iface(self: *@This()) transition_runtime.MergeRuntime {
            return .{
                .ptr = self,
                .vtable = &.{
                    .observe_status = observeStatus,
                    .record_doc_identity_reassignment = recordDocIdentityReassignment,
                    .accept_receiver = acceptReceiver,
                    .catch_up_receiver = catchUpReceiver,
                    .finalize_merge = finalizeMerge,
                    .rollback_merge = rollbackMerge,
                },
            };
        }

        fn observeStatus(ptr: *anyopaque, _: u64, _: u64) !data.MergeTransitionStatus {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            return self.status;
        }

        fn recordDocIdentityReassignment(ptr: *anyopaque, _: u64, _: u64) !void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.status.allow_doc_identity_reassignment = true;
        }

        fn acceptReceiver(ptr: *anyopaque, _: u64, _: u64) !void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.status.phase = .bootstrap_peer;
            self.status.receiver_accepts_donor_range = true;
        }

        fn catchUpReceiver(ptr: *anyopaque, _: u64, _: u64) !usize {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.status.phase = .cutover_ready;
            self.status.bootstrapped = true;
            self.status.replay_required = true;
            self.status.replay_caught_up = true;
            self.status.cutover_ready = true;
            self.status.receiver_ready_for_reads = true;
            self.status.receiver_delta_sequence = 1;
            self.status.donor_delta_sequence = 1;
            return 1;
        }

        fn finalizeMerge(ptr: *anyopaque, _: u64, _: u64) !bool {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.status.phase = .finalized;
            self.status.replay_required = false;
            return true;
        }

        fn rollbackMerge(_: *anyopaque, _: u64, _: u64) !bool {
            return true;
        }
    };

    var split = FakeSplit{};
    var merge = FakeMerge{};
    var svc = try TransitionService.init(std.testing.allocator, .{
        .split = split.iface(),
        .merge = merge.iface(),
    });
    defer svc.deinit();

    try svc.submitSplit(.{
        .transition_id = 1,
        .attempt_epoch = 1,
        .source_group_id = 11,
        .destination_group_id = 12,
    });
    try svc.submitMerge(.{
        .transition_id = 2,
        .donor_group_id = 21,
        .receiver_group_id = 22,
        .allow_doc_identity_reassignment = true,
    });

    _ = try svc.stepPending();
    _ = try svc.stepPending();
    _ = try svc.stepPending();
    _ = try svc.stepPending();
    _ = try svc.stepPending();

    try std.testing.expectEqual(@as(usize, 0), svc.pending_split.items.len);
    try std.testing.expectEqual(@as(usize, 0), svc.pending_merge.items.len);
    try std.testing.expectEqual(@as(usize, 1), svc.metrics.completed_split_transitions);
    try std.testing.expectEqual(@as(usize, 1), svc.metrics.completed_merge_transitions);
    try std.testing.expectEqual(@as(usize, 1), svc.metrics.awaiting_split_source_start);
    try std.testing.expectEqual(@as(usize, 1), svc.metrics.bootstrapping_split_destination);
    try std.testing.expectEqual(@as(usize, 1), svc.metrics.split_replay_blocked);
    try std.testing.expectEqual(@as(usize, 1), svc.metrics.split_ready_to_finalize);
    try std.testing.expectEqual(@as(usize, 1), svc.metrics.awaiting_merge_receiver_acceptance);
    try std.testing.expectEqual(@as(usize, 1), svc.metrics.bootstrapping_merge_receiver);
    try std.testing.expectEqual(@as(usize, 0), svc.metrics.merge_replay_blocked);
    try std.testing.expectEqual(@as(usize, 1), svc.metrics.merge_ready_to_finalize);
    try std.testing.expect(merge.status.allow_doc_identity_reassignment);
}

test "transition service preserves nested guarded adapter identity" {
    const Split = struct {
        fn iface(self: *@This()) transition_runtime.SplitRuntime {
            return .{
                .ptr = self,
                .vtable = &.{
                    .observe_status = observeStatus,
                    .prepare_source = unsupportedPrepare,
                    .start_source = unsupportedBool,
                    .bootstrap_destination = unsupportedBool,
                    .catch_up_destination = unsupportedUsize,
                    .finalize_source = unsupportedBool,
                    .rollback_source = unsupportedBool,
                },
            };
        }

        fn observeStatus(_: *anyopaque, _: u64, _: u64, _: u64, _: u64) !data.SplitTransitionStatus {
            return .{
                .phase = .prepare,
                .source_split_phase = .prepare,
                .bootstrapped = false,
                .replay_required = false,
                .replay_caught_up = false,
                .cutover_ready = false,
                .destination_ready_for_reads = false,
                .source_delta_sequence = 0,
                .dest_delta_sequence = 0,
            };
        }

        fn unsupportedPrepare(_: *anyopaque, _: u64, _: u64, _: u64, _: u64, _: []const u8, _: ?[]const u8) !bool {
            return error.TestUnexpectedResult;
        }

        fn unsupportedBool(_: *anyopaque, _: u64, _: u64, _: u64, _: u64) !bool {
            return error.TestUnexpectedResult;
        }

        fn unsupportedUsize(_: *anyopaque, _: u64, _: u64, _: u64, _: u64) !usize {
            return error.TestUnexpectedResult;
        }
    };

    const record = metadata.SplitTransitionRecord{
        .transition_id = 31,
        .attempt_epoch = 1,
        .source_group_id = 41,
        .destination_group_id = 42,
    };
    var split = Split{};
    var runtime = transition_runtime.TransitionRuntime{ .split = split.iface() };
    var owner = try shard_ops.OwnedShardOperationAdapter.init(
        std.testing.allocator,
        runtime.shardOperationAdapter(),
    );
    defer owner.deinit();
    var registration = owner.registration();
    defer registration.deinit();

    var svc = try TransitionService.init(std.testing.allocator, owner.adapter());
    defer svc.deinit();
    const observation = try svc.shardOperationAdapter().observeSplit(record);
    try std.testing.expectEqual(data.RangeTransitionPhase.prepare, observation.status.phase);

    registration.deinit();
    try std.testing.expectError(
        error.TransitionOperationsRetired,
        svc.shardOperationAdapter().observeSplit(record),
    );
}

test "transition service retries split bootstrap after leader recovery" {
    const Clock = struct {
        now_ms: u64 = 1_000,

        fn source(self: *@This()) RetryClock {
            return .{
                .ptr = self,
                .now_ms_fn = nowMs,
            };
        }

        fn nowMs(ptr: ?*anyopaque) u64 {
            const self: *@This() = @ptrCast(@alignCast(ptr.?));
            return self.now_ms;
        }
    };

    const Split = struct {
        recovering_status: data.SplitTransitionStatus = .{
            .phase = .bootstrap_peer,
            .source_split_phase = .splitting,
            .bootstrapped = false,
            .replay_required = true,
            .replay_caught_up = false,
            .cutover_ready = false,
            .destination_ready_for_reads = false,
            .source_delta_sequence = 1,
            .dest_delta_sequence = 0,
        },
        healthy_status: data.SplitTransitionStatus = .{
            .phase = .cutover_ready,
            .source_split_phase = .splitting,
            .bootstrapped = true,
            .replay_required = true,
            .replay_caught_up = true,
            .cutover_ready = true,
            .destination_ready_for_reads = true,
            .source_delta_sequence = 1,
            .dest_delta_sequence = 1,
        },
        bootstrap_calls: usize = 0,
        healthy_finalize_calls: usize = 0,
        failures_remaining: usize = 2,

        fn iface(self: *@This()) transition_runtime.SplitRuntime {
            return .{
                .ptr = self,
                .vtable = &.{
                    .observe_status = observeStatus,
                    .prepare_source = prepareSource,
                    .start_source = startSource,
                    .bootstrap_destination = bootstrapDestination,
                    .catch_up_destination = catchUpDestination,
                    .finalize_source = finalizeSource,
                    .rollback_source = rollbackSource,
                },
            };
        }

        fn observeStatus(ptr: *anyopaque, transition_id: u64, _: u64, _: u64, _: u64) !data.SplitTransitionStatus {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            return switch (transition_id) {
                7 => self.recovering_status,
                8 => self.healthy_status,
                else => error.UnknownGroup,
            };
        }

        fn prepareSource(_: *anyopaque, _: u64, _: u64, _: u64, _: u64, _: []const u8, _: ?[]const u8) !bool {
            return true;
        }

        fn startSource(_: *anyopaque, _: u64, _: u64, _: u64, _: u64) !bool {
            return true;
        }

        fn bootstrapDestination(ptr: *anyopaque, transition_id: u64, _: u64, _: u64, _: u64) !bool {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            if (transition_id != 7) return error.UnknownGroup;
            self.bootstrap_calls += 1;
            if (self.failures_remaining > 0) {
                self.failures_remaining -= 1;
                return error.GroupLeaderUnavailable;
            }
            self.recovering_status.phase = .replay_deltas;
            self.recovering_status.bootstrapped = true;
            return true;
        }

        fn catchUpDestination(ptr: *anyopaque, transition_id: u64, _: u64, _: u64, _: u64) !usize {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            if (transition_id != 7) return error.UnknownGroup;
            self.recovering_status.phase = .cutover_ready;
            self.recovering_status.replay_caught_up = true;
            self.recovering_status.cutover_ready = true;
            self.recovering_status.destination_ready_for_reads = true;
            self.recovering_status.dest_delta_sequence = self.recovering_status.source_delta_sequence;
            return 1;
        }

        fn finalizeSource(ptr: *anyopaque, transition_id: u64, _: u64, _: u64, _: u64) !bool {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            const status = switch (transition_id) {
                7 => &self.recovering_status,
                8 => blk: {
                    self.healthy_finalize_calls += 1;
                    break :blk &self.healthy_status;
                },
                else => return error.UnknownGroup,
            };
            status.phase = .finalized;
            status.source_split_phase = .none;
            status.replay_required = false;
            return true;
        }

        fn rollbackSource(_: *anyopaque, _: u64, _: u64, _: u64, _: u64) !bool {
            return true;
        }
    };

    var clock = Clock{};
    var split = Split{};
    var svc = try TransitionService.initWithRetryClock(
        std.testing.allocator,
        .{ .split = split.iface() },
        clock.source(),
    );
    defer svc.deinit();
    svc.retry_jitter_salt = 0;
    try svc.submitSplit(.{
        .transition_id = 7,
        .attempt_epoch = 1,
        .source_group_id = 11,
        .destination_group_id = 12,
        .phase = .bootstrap_peer,
    });
    try svc.submitSplit(.{
        .transition_id = 8,
        .attempt_epoch = 1,
        .source_group_id = 21,
        .destination_group_id = 22,
        .phase = .cutover_pending,
    });

    _ = try svc.stepPending();
    try std.testing.expectEqual(@as(usize, 1), split.bootstrap_calls);
    try std.testing.expectEqual(@as(usize, 1), split.healthy_finalize_calls);
    try std.testing.expectEqual(@as(usize, 2), svc.pending_split.items.len);

    _ = try svc.stepPending();
    try std.testing.expectEqual(@as(usize, 1), split.bootstrap_calls);
    try std.testing.expectEqual(@as(usize, 1), svc.pending_split.items.len);
    try std.testing.expectEqual(metadata.TransitionPhase.bootstrap_peer, svc.pending_split.items[0].phase);
    try std.testing.expectEqual(@as(usize, 1), svc.metrics.completed_split_transitions);

    clock.now_ms += transition_retry_initial_ms - 1;
    _ = try svc.stepPending();
    try std.testing.expectEqual(@as(usize, 1), split.bootstrap_calls);

    clock.now_ms += 1;
    _ = try svc.stepPending();
    try std.testing.expectEqual(@as(usize, 2), split.bootstrap_calls);

    clock.now_ms += transition_retry_initial_ms * 2 - 1;
    _ = try svc.stepPending();
    try std.testing.expectEqual(@as(usize, 2), split.bootstrap_calls);

    clock.now_ms += 1;
    _ = try svc.stepPending();
    try std.testing.expectEqual(@as(usize, 3), split.bootstrap_calls);
    try std.testing.expect(split.recovering_status.bootstrapped);
    try std.testing.expectEqual(@as(usize, 1), svc.pending_split.items.len);
    try std.testing.expectEqual(metadata.TransitionPhase.bootstrap_peer, svc.pending_split.items[0].phase);
    try std.testing.expect(!svc.split_retries.contains(7));

    _ = try svc.stepPending();
    _ = try svc.stepPending();
    _ = try svc.stepPending();
    try std.testing.expectEqual(@as(usize, 0), svc.pending_split.items.len);
    try std.testing.expectEqual(@as(usize, 2), svc.metrics.completed_split_transitions);
}

test "transition service upserts and removes queued transitions by id" {
    var svc = try TransitionService.init(std.testing.allocator, .{});
    defer svc.deinit();

    try svc.submitSplit(.{
        .transition_id = 7,
        .attempt_epoch = 1,
        .source_group_id = 1,
        .destination_group_id = 2,
    });
    try svc.submitSplit(.{
        .transition_id = 7,
        .attempt_epoch = 1,
        .source_group_id = 1,
        .destination_group_id = 3,
        .phase = .replay_deltas,
    });
    try std.testing.expectEqual(@as(usize, 1), svc.pending_split.items.len);
    try std.testing.expectEqual(@as(u64, 3), svc.pending_split.items[0].destination_group_id);
    try std.testing.expectEqual(metadata.TransitionPhase.replay_deltas, svc.pending_split.items[0].phase);
    try svc.submitSplit(.{
        .transition_id = 7,
        .attempt_epoch = 1,
        .source_group_id = 1,
        .destination_group_id = 3,
        .phase = .replay_deltas,
        .rollback_reason = "operator abort",
    });
    try svc.submitSplit(.{
        .transition_id = 7,
        .attempt_epoch = 1,
        .source_group_id = 1,
        .destination_group_id = 3,
        .phase = .replay_deltas,
    });
    try std.testing.expectEqualStrings(
        "operator abort",
        svc.pending_split.items[0].rollback_reason.?,
    );
    try std.testing.expect(svc.removeSplit(7));
    try std.testing.expectEqual(@as(usize, 0), svc.pending_split.items.len);

    try svc.submitMerge(.{
        .transition_id = 8,
        .donor_group_id = 4,
        .receiver_group_id = 5,
    });
    try svc.submitMerge(.{
        .transition_id = 8,
        .donor_group_id = 4,
        .receiver_group_id = 6,
        .phase = .rolling_back,
        .rollback_reason = "operator abort",
        .allow_doc_identity_reassignment = true,
    });
    try svc.submitMerge(.{
        .transition_id = 8,
        .donor_group_id = 4,
        .receiver_group_id = 6,
        .phase = .rolling_back,
    });
    try std.testing.expectEqual(@as(usize, 1), svc.pending_merge.items.len);
    try std.testing.expectEqual(@as(u64, 6), svc.pending_merge.items[0].receiver_group_id);
    try std.testing.expectEqual(metadata.TransitionPhase.rolling_back, svc.pending_merge.items[0].phase);
    try std.testing.expectEqualStrings(
        "operator abort",
        svc.pending_merge.items[0].rollback_reason.?,
    );
    try std.testing.expect(
        svc.pending_merge.items[0].allow_doc_identity_reassignment,
    );
    try std.testing.expect(svc.removeMerge(8));
    try std.testing.expectEqual(@as(usize, 0), svc.pending_merge.items.len);
}

test "transition service queue replacement is allocation-failure safe" {
    const Runner = struct {
        fn run(alloc: std.mem.Allocator) !void {
            var svc = try TransitionService.init(alloc, .{});
            defer svc.deinit();
            try svc.submitSplit(.{
                .transition_id = 7,
                .attempt_epoch = 1,
                .source_group_id = 11,
                .destination_group_id = 12,
                .split_key = "doc:m",
                .source_range_end = "doc:z",
                .rollback_reason = "first",
            });
            try svc.submitSplit(.{
                .transition_id = 7,
                .attempt_epoch = 2,
                .source_group_id = 11,
                .destination_group_id = 12,
                .phase = .replay_deltas,
                .split_key = "doc:n",
                .source_range_end = "doc:z",
                .rollback_reason = "replacement",
            });
            try svc.submitMerge(.{
                .transition_id = 8,
                .donor_group_id = 21,
                .receiver_group_id = 22,
                .rollback_reason = "first",
            });
            try svc.submitMerge(.{
                .transition_id = 8,
                .donor_group_id = 21,
                .receiver_group_id = 22,
                .phase = .finalizing,
                .rollback_reason = "replacement",
            });
        }
    };
    try std.testing.checkAllAllocationFailures(std.testing.allocator, Runner.run, .{});
}

test "transition service compaction preserves live records after terminal records" {
    var svc = try TransitionService.init(std.testing.allocator, .{});
    defer svc.deinit();

    try svc.submitSplit(.{
        .transition_id = 1,
        .attempt_epoch = 1,
        .source_group_id = 11,
        .destination_group_id = 12,
        .split_key = "doc:b",
    });
    try svc.submitSplit(.{
        .transition_id = 2,
        .attempt_epoch = 1,
        .source_group_id = 21,
        .destination_group_id = 22,
        .phase = .finalized,
        .split_key = "doc:m",
    });
    try svc.submitSplit(.{
        .transition_id = 3,
        .attempt_epoch = 1,
        .source_group_id = 31,
        .destination_group_id = 32,
        .phase = .replay_deltas,
        .split_key = "doc:t",
    });
    try svc.rememberCompletedSplitObservation(svc.pending_split.items[1], .{ .status = .{
        .phase = .finalized,
        .source_split_phase = .none,
        .bootstrapped = true,
        .replay_required = false,
        .replay_caught_up = true,
        .cutover_ready = true,
        .destination_ready_for_reads = true,
        .source_delta_sequence = 0,
        .dest_delta_sequence = 0,
    } });

    try std.testing.expectEqual(@as(usize, 1), svc.compactCompletedSplits());
    try std.testing.expectEqual(@as(usize, 2), svc.pending_split.items.len);
    try std.testing.expectEqual(@as(u64, 1), svc.pending_split.items[0].transition_id);
    try std.testing.expectEqual(@as(u64, 3), svc.pending_split.items[1].transition_id);
    try std.testing.expectEqualStrings("doc:t", svc.pending_split.items[1].split_key.?);

    try svc.submitMerge(.{
        .transition_id = 11,
        .donor_group_id = 111,
        .receiver_group_id = 112,
        .rollback_reason = "keep-first",
    });
    try svc.submitMerge(.{
        .transition_id = 12,
        .donor_group_id = 121,
        .receiver_group_id = 122,
        .phase = .rolled_back,
        .rollback_reason = "remove",
    });
    try svc.submitMerge(.{
        .transition_id = 13,
        .donor_group_id = 131,
        .receiver_group_id = 132,
        .phase = .replay_deltas,
        .rollback_reason = "keep-last",
    });
    const rolled_back_merge_status = data.MergeTransitionStatus{
        .phase = .rolled_back,
        .donor_group_id = 121,
        .receiver_group_id = 122,
        .receiver_accepts_donor_range = false,
        .bootstrapped = false,
        .replay_required = false,
        .replay_caught_up = false,
        .cutover_ready = false,
        .receiver_ready_for_reads = false,
        .donor_delta_sequence = 0,
        .receiver_delta_sequence = 0,
    };
    try svc.rememberCompletedMergeObservation(12, .{
        .donor = rolled_back_merge_status,
        .receiver = rolled_back_merge_status,
    });

    try std.testing.expectEqual(@as(usize, 1), svc.compactCompletedMerges());
    try std.testing.expectEqual(@as(usize, 2), svc.pending_merge.items.len);
    try std.testing.expectEqual(@as(u64, 11), svc.pending_merge.items[0].transition_id);
    try std.testing.expectEqual(@as(u64, 13), svc.pending_merge.items[1].transition_id);
    try std.testing.expectEqualStrings("keep-last", svc.pending_merge.items[1].rollback_reason.?);
}

test "transition service invalidates completed observations only on resubmit" {
    var svc = try TransitionService.init(std.testing.allocator, .{});
    defer svc.deinit();

    const prior: metadata.SplitTransitionRecord = .{ .transition_id = 17, .attempt_epoch = 1, .source_group_id = 71, .destination_group_id = 72 };
    try svc.rememberCompletedSplitObservation(prior, .{
        .status = .{
            .phase = .rolled_back,
            .source_split_phase = null,
            .bootstrapped = false,
            .replay_required = false,
            .replay_caught_up = false,
            .cutover_ready = false,
            .destination_ready_for_reads = false,
            .source_delta_sequence = 0,
            .dest_delta_sequence = 0,
        },
    });
    try svc.hydrateSplit(prior);
    try std.testing.expect(svc.hasCompletedSplit(17));
    try std.testing.expectEqual(0, svc.pending_split.items.len);
    var retry = prior;
    retry.attempt_epoch += 1;
    try svc.hydrateSplit(retry);
    try svc.hydrateSplit(prior);
    try std.testing.expectEqual(2, svc.splitRecord(17).?.attempt_epoch);
    try std.testing.expect(!svc.hasCompletedSplit(17));
    try std.testing.expectEqual(@as(usize, 1), svc.pending_split.items.len);
    try std.testing.expect(svc.removeSplit(17));
    try std.testing.expectEqual(@as(usize, 0), svc.pending_split.items.len);
    try std.testing.expect(!svc.removeSplit(17));

    const merge_status = data.MergeTransitionStatus{
        .phase = .finalized,
        .donor_group_id = 81,
        .receiver_group_id = 82,
        .receiver_accepts_donor_range = true,
        .bootstrapped = true,
        .replay_required = false,
        .replay_caught_up = true,
        .cutover_ready = true,
        .receiver_ready_for_reads = true,
        .donor_delta_sequence = 3,
        .receiver_delta_sequence = 3,
    };
    try svc.rememberCompletedMergeObservation(18, .{
        .donor = merge_status,
        .receiver = merge_status,
    });
    try std.testing.expect(svc.hasCompletedMerge(18));
    try std.testing.expect(!svc.removeMerge(18));
    try std.testing.expect(svc.hasCompletedMerge(18));
    try std.testing.expectEqual(.finalized, svc.observeMerge(18).?.receiver.phase);
    try svc.submitMerge(.{
        .transition_id = 18,
        .donor_group_id = 81,
        .receiver_group_id = 82,
    });
    try std.testing.expect(svc.hasCompletedMerge(18));
    try std.testing.expectEqual(@as(usize, 0), svc.pending_merge.items.len);
}

test "transition service clones queued transition record strings" {
    const RecordingSplit = struct {
        status: data.SplitTransitionStatus = .{
            .phase = .prepare,
            .source_split_phase = null,
            .bootstrapped = false,
            .replay_required = false,
            .replay_caught_up = false,
            .cutover_ready = false,
            .destination_ready_for_reads = false,
            .source_delta_sequence = 0,
            .dest_delta_sequence = 0,
        },
        last_split_key: ?[]u8 = null,
        last_source_range_end: ?[]u8 = null,

        pub fn deinit(self: *@This(), alloc: std.mem.Allocator) void {
            if (self.last_split_key) |split_key| alloc.free(split_key);
            if (self.last_source_range_end) |end| alloc.free(end);
            self.* = undefined;
        }

        fn iface(self: *@This()) transition_runtime.SplitRuntime {
            return .{
                .ptr = self,
                .vtable = &.{
                    .observe_status = observeStatus,
                    .prepare_source = prepareSource,
                    .start_source = unsupportedBool,
                    .bootstrap_destination = unsupportedBool,
                    .catch_up_destination = unsupportedUsize,
                    .finalize_source = unsupportedBool,
                    .rollback_source = unsupportedBool,
                },
            };
        }

        fn observeStatus(ptr: *anyopaque, _: u64, _: u64, _: u64, _: u64) !data.SplitTransitionStatus {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            return self.status;
        }

        fn prepareSource(ptr: *anyopaque, _: u64, _: u64, _: u64, _: u64, split_key: []const u8, source_range_end: ?[]const u8) !bool {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            if (self.last_split_key) |existing| std.testing.allocator.free(existing);
            if (self.last_source_range_end) |existing| std.testing.allocator.free(existing);
            self.last_split_key = try std.testing.allocator.dupe(u8, split_key);
            self.last_source_range_end = if (source_range_end) |end| try std.testing.allocator.dupe(u8, end) else null;
            self.status.phase = .prepare;
            self.status.source_split_phase = .prepare;
            return true;
        }

        fn unsupportedBool(_: *anyopaque, _: u64, _: u64, _: u64, _: u64) !bool {
            return error.TestUnexpectedResult;
        }

        fn unsupportedUsize(_: *anyopaque, _: u64, _: u64, _: u64, _: u64) !usize {
            return error.TestUnexpectedResult;
        }
    };

    const RecordingMerge = struct {
        status: data.MergeTransitionStatus = .{
            .phase = .prepare,
            .donor_group_id = 21,
            .receiver_group_id = 22,
            .receiver_accepts_donor_range = false,
            .bootstrapped = false,
            .replay_required = false,
            .replay_caught_up = false,
            .cutover_ready = false,
            .receiver_ready_for_reads = false,
            .donor_delta_sequence = 0,
            .receiver_delta_sequence = 0,
        },
        rollback_calls: usize = 0,

        fn iface(self: *@This()) transition_runtime.MergeRuntime {
            return .{
                .ptr = self,
                .vtable = &.{
                    .observe_status = observeStatus,
                    .accept_receiver = unsupportedAccept,
                    .catch_up_receiver = unsupportedCatchUp,
                    .finalize_merge = unsupportedFinalize,
                    .rollback_merge = rollbackMerge,
                },
            };
        }

        fn observeStatus(ptr: *anyopaque, _: u64, _: u64) !data.MergeTransitionStatus {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            return self.status;
        }

        fn rollbackMerge(ptr: *anyopaque, _: u64, _: u64) !bool {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.rollback_calls += 1;
            self.status.phase = .rolled_back;
            return true;
        }

        fn unsupportedAccept(_: *anyopaque, _: u64, _: u64) !void {
            return error.TestUnexpectedResult;
        }

        fn unsupportedCatchUp(_: *anyopaque, _: u64, _: u64) !usize {
            return error.TestUnexpectedResult;
        }

        fn unsupportedFinalize(_: *anyopaque, _: u64, _: u64) !bool {
            return error.TestUnexpectedResult;
        }
    };

    var split = RecordingSplit{};
    defer split.deinit(std.testing.allocator);
    var merge = RecordingMerge{};
    var svc = try TransitionService.init(std.testing.allocator, .{
        .split = split.iface(),
        .merge = merge.iface(),
    });
    defer svc.deinit();

    const split_key_a = try std.testing.allocator.dupe(u8, "doc:m");
    defer std.testing.allocator.free(split_key_a);
    const split_end_a = try std.testing.allocator.dupe(u8, "doc:z");
    defer std.testing.allocator.free(split_end_a);
    const rollback_a = try std.testing.allocator.dupe(u8, "rollback-a");
    defer std.testing.allocator.free(rollback_a);
    try svc.submitSplit(.{
        .transition_id = 17,
        .attempt_epoch = 1,
        .source_group_id = 71,
        .destination_group_id = 72,
        .split_key = split_key_a,
        .source_range_end = split_end_a,
        .rollback_reason = rollback_a,
    });

    const split_key_b = try std.testing.allocator.dupe(u8, "doc:n");
    defer std.testing.allocator.free(split_key_b);
    const split_end_b = try std.testing.allocator.dupe(u8, "doc:y");
    defer std.testing.allocator.free(split_end_b);
    try svc.submitSplit(.{
        .transition_id = 17,
        .attempt_epoch = 1,
        .source_group_id = 71,
        .destination_group_id = 73,
        .split_key = split_key_b,
        .source_range_end = split_end_b,
    });

    const merge_reason = try std.testing.allocator.dupe(u8, "operator abort");
    defer std.testing.allocator.free(merge_reason);
    try svc.submitMerge(.{
        .transition_id = 18,
        .donor_group_id = 81,
        .receiver_group_id = 82,
        .rollback_reason = merge_reason,
    });

    @memset(split_key_a, 'x');
    @memset(split_end_a, 'x');
    @memset(rollback_a, 'x');
    @memset(split_key_b, 'q');
    @memset(split_end_b, 'q');
    @memset(merge_reason, 'r');

    _ = try svc.stepPending();

    try std.testing.expectEqualStrings("doc:n", split.last_split_key.?);
    try std.testing.expectEqualStrings("doc:y", split.last_source_range_end.?);
    try std.testing.expectEqual(@as(usize, 1), merge.rollback_calls);
}

test "transition service refreshes bounded observations and preserves terminal status" {
    const Clock = struct {
        now_ms: u64 = 1_000,

        fn source(self: *@This()) RetryClock {
            return .{
                .ptr = self,
                .now_ms_fn = nowMs,
            };
        }

        fn nowMs(ptr: ?*anyopaque) u64 {
            const self: *@This() = @ptrCast(@alignCast(ptr.?));
            return self.now_ms;
        }
    };

    const FakeSplit = struct {
        observe_calls: usize = 0,
        fail_observation: bool = false,
        status: data.SplitTransitionStatus = .{
            .phase = .replay_deltas,
            .source_split_phase = .splitting,
            .bootstrapped = true,
            .replay_required = true,
            .replay_caught_up = false,
            .cutover_ready = false,
            .destination_ready_for_reads = false,
            .source_delta_sequence = 3,
            .dest_delta_sequence = 2,
        },

        fn iface(self: *@This()) transition_runtime.SplitRuntime {
            return .{
                .ptr = self,
                .vtable = &.{
                    .observe_status = observeStatus,
                    .prepare_source = unsupportedPrepare,
                    .start_source = unsupportedBool,
                    .bootstrap_destination = unsupportedBool,
                    .catch_up_destination = unsupportedUsize,
                    .finalize_source = unsupportedBool,
                    .rollback_source = unsupportedBool,
                },
            };
        }

        fn observeStatus(ptr: *anyopaque, _: u64, _: u64, _: u64, _: u64) !data.SplitTransitionStatus {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.observe_calls += 1;
            if (self.fail_observation) return error.GroupLeaderUnavailable;
            return self.status;
        }

        fn unsupportedPrepare(_: *anyopaque, _: u64, _: u64, _: u64, _: u64, _: []const u8, _: ?[]const u8) !bool {
            return error.TestUnexpectedResult;
        }

        fn unsupportedBool(_: *anyopaque, _: u64, _: u64, _: u64, _: u64) !bool {
            return error.TestUnexpectedResult;
        }

        fn unsupportedUsize(_: *anyopaque, _: u64, _: u64, _: u64, _: u64) !usize {
            return error.TestUnexpectedResult;
        }
    };

    const FakeMerge = struct {
        observe_calls: usize = 0,
        status: data.MergeTransitionStatus = .{
            .phase = .cutover_ready,
            .donor_group_id = 91,
            .receiver_group_id = 92,
            .receiver_accepts_donor_range = true,
            .bootstrapped = true,
            .replay_required = true,
            .replay_caught_up = true,
            .cutover_ready = true,
            .receiver_ready_for_reads = true,
            .donor_delta_sequence = 4,
            .receiver_delta_sequence = 4,
        },

        fn iface(self: *@This()) transition_runtime.MergeRuntime {
            return .{
                .ptr = self,
                .vtable = &.{
                    .observe_status = observeStatus,
                    .accept_receiver = unsupportedVoid,
                    .catch_up_receiver = unsupportedUsize,
                    .finalize_merge = unsupportedBool,
                    .rollback_merge = unsupportedBool,
                },
            };
        }

        fn observeStatus(ptr: *anyopaque, _: u64, _: u64) !data.MergeTransitionStatus {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.observe_calls += 1;
            return self.status;
        }

        fn unsupportedVoid(_: *anyopaque, _: u64, _: u64) !void {
            return error.TestUnexpectedResult;
        }

        fn unsupportedBool(_: *anyopaque, _: u64, _: u64) !bool {
            return error.TestUnexpectedResult;
        }

        fn unsupportedUsize(_: *anyopaque, _: u64, _: u64) !usize {
            return error.TestUnexpectedResult;
        }
    };

    var clock = Clock{};
    var split = FakeSplit{};
    var merge = FakeMerge{};
    var svc = try TransitionService.initWithRetryClock(
        std.testing.allocator,
        .{
            .split = split.iface(),
            .merge = merge.iface(),
        },
        clock.source(),
    );
    defer svc.deinit();
    svc.retry_jitter_salt = 0;

    try svc.submitSplit(.{
        .transition_id = 71,
        .attempt_epoch = 1,
        .source_group_id = 11,
        .destination_group_id = 12,
    });
    try svc.submitMerge(.{
        .transition_id = 72,
        .donor_group_id = 91,
        .receiver_group_id = 92,
    });
    try std.testing.expect(svc.observeSplit(71) == null);
    try std.testing.expect(svc.observeMerge(72) == null);
    try svc.refreshPendingObservations();
    try std.testing.expectEqual(@as(usize, 1), split.observe_calls);
    try std.testing.expectEqual(@as(usize, 1), merge.observe_calls);

    // A control-loop burst reuses the bounded snapshot instead of multiplying
    // shard RPCs. Once the interval elapses, every pending observation is
    // refreshed independently.
    try svc.refreshPendingObservations();
    clock.now_ms += transition_observation_refresh_ms - 1;
    try svc.refreshPendingObservations();
    try std.testing.expectEqual(@as(usize, 1), split.observe_calls);
    try std.testing.expectEqual(@as(usize, 1), merge.observe_calls);
    clock.now_ms += 1;
    try svc.refreshPendingObservations();
    try std.testing.expectEqual(@as(usize, 2), split.observe_calls);
    try std.testing.expectEqual(@as(usize, 2), merge.observe_calls);

    const split_observation = svc.observeSplit(71) orelse return error.TestExpectedEqual;
    try std.testing.expectEqual(data.SplitTransitionStatus, @TypeOf(split_observation.status));
    try std.testing.expectEqual(.replay_deltas, split_observation.status.phase);
    try std.testing.expectEqual(@as(u64, 3), split_observation.status.source_delta_sequence);
    const split_state = svc.describeSplit(71) orelse return error.TestExpectedEqual;
    try std.testing.expectEqual(metadata.SplitExecutionStateTag.replay_blocked, split_state.tag);
    try std.testing.expect(split_state.actionable());
    try std.testing.expect(split_state.action == .catch_up_split_destination);

    const merge_observation = svc.observeMerge(72) orelse return error.TestExpectedEqual;
    try std.testing.expectEqual(.cutover_ready, merge_observation.receiver.phase);
    try std.testing.expectEqual(@as(u64, 4), merge_observation.receiver.receiver_delta_sequence);
    const merge_state = svc.describeMerge(72) orelse return error.TestExpectedEqual;
    try std.testing.expectEqual(metadata.MergeExecutionStateTag.ready_to_finalize, merge_state.tag);
    try std.testing.expect(merge_state.actionable());
    try std.testing.expect(merge_state.action == .finalize_merge);

    try std.testing.expect(svc.observeSplit(999) == null);
    try std.testing.expect(svc.observeMerge(999) == null);
    try std.testing.expect(svc.describeSplit(999) == null);
    try std.testing.expect(svc.describeMerge(999) == null);

    // Failed follower refreshes use the same bounded exponential pacing as
    // transition actions, without delaying actions after an authority change.
    split.fail_observation = true;
    clock.now_ms += transition_observation_refresh_ms;
    try svc.refreshPendingObservations();
    try std.testing.expectEqual(@as(usize, 3), split.observe_calls);
    try svc.refreshPendingObservations();
    clock.now_ms += transition_retry_initial_ms - 1;
    try svc.refreshPendingObservations();
    try std.testing.expectEqual(@as(usize, 3), split.observe_calls);
    clock.now_ms += 1;
    try svc.refreshPendingObservations();
    try std.testing.expectEqual(@as(usize, 4), split.observe_calls);
    clock.now_ms += transition_retry_initial_ms * 2 - 1;
    try svc.refreshPendingObservations();
    try std.testing.expectEqual(@as(usize, 4), split.observe_calls);
    split.fail_observation = false;
    clock.now_ms += 1;
    try svc.refreshPendingObservations();
    try std.testing.expectEqual(@as(usize, 5), split.observe_calls);

    split.status.phase = .finalized;
    split.status.source_split_phase = .none;
    merge.status.phase = .finalized;
    try svc.submitSplit(.{
        .transition_id = 71,
        .attempt_epoch = 1,
        .source_group_id = 11,
        .destination_group_id = 12,
        .phase = .finalized,
    });
    try svc.submitMerge(.{
        .transition_id = 72,
        .donor_group_id = 91,
        .receiver_group_id = 92,
        .phase = .finalized,
    });
    const completed = try svc.stepPending();
    try std.testing.expectEqual(@as(usize, 1), completed.completed_split);
    try std.testing.expectEqual(@as(usize, 1), completed.completed_merge);
    try std.testing.expect(svc.splitRecord(71) == null);
    try std.testing.expect(svc.mergeRecord(72) == null);
    try std.testing.expectEqual(.finalized, svc.observeSplit(71).?.status.phase);
    try std.testing.expectEqual(.finalized, svc.observeMerge(72).?.receiver.phase);
}

test "transition service retains terminal records until terminal observation succeeds" {
    const Clock = struct {
        now_ms: u64 = 1_000,

        fn source(self: *@This()) RetryClock {
            return .{
                .ptr = self,
                .now_ms_fn = nowMs,
            };
        }

        fn nowMs(ptr: ?*anyopaque) u64 {
            const self: *@This() = @ptrCast(@alignCast(ptr.?));
            return self.now_ms;
        }
    };

    const FakeSplit = struct {
        fail_observation: bool = false,
        phase: data.RangeTransitionPhase = .replay_deltas,

        fn iface(self: *@This()) transition_runtime.SplitRuntime {
            return .{
                .ptr = self,
                .vtable = &.{
                    .observe_status = observeStatus,
                    .prepare_source = unsupportedPrepare,
                    .start_source = unsupportedBool,
                    .bootstrap_destination = unsupportedBool,
                    .catch_up_destination = unsupportedUsize,
                    .finalize_source = unsupportedBool,
                    .rollback_source = unsupportedBool,
                },
            };
        }

        fn observeStatus(ptr: *anyopaque, _: u64, _: u64, _: u64, _: u64) !data.SplitTransitionStatus {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            if (self.fail_observation) return error.GroupLeaderUnavailable;
            return .{
                .phase = self.phase,
                .source_split_phase = if (self.phase == .finalized) .none else .splitting,
                .bootstrapped = true,
                .replay_required = true,
                .replay_caught_up = self.phase == .finalized,
                .cutover_ready = self.phase == .finalized,
                .destination_ready_for_reads = self.phase == .finalized,
                .source_delta_sequence = 4,
                .dest_delta_sequence = if (self.phase == .finalized) 4 else 3,
            };
        }

        fn unsupportedPrepare(_: *anyopaque, _: u64, _: u64, _: u64, _: u64, _: []const u8, _: ?[]const u8) !bool {
            return error.TestUnexpectedResult;
        }

        fn unsupportedBool(_: *anyopaque, _: u64, _: u64, _: u64, _: u64) !bool {
            return error.TestUnexpectedResult;
        }

        fn unsupportedUsize(_: *anyopaque, _: u64, _: u64, _: u64, _: u64) !usize {
            return error.TestUnexpectedResult;
        }
    };

    var clock = Clock{};
    var split = FakeSplit{};
    var svc = try TransitionService.initWithRetryClock(
        std.testing.allocator,
        .{ .split = split.iface() },
        clock.source(),
    );
    defer svc.deinit();
    svc.retry_jitter_salt = 0;

    try svc.submitSplit(.{
        .transition_id = 73,
        .attempt_epoch = 1,
        .source_group_id = 11,
        .destination_group_id = 12,
        .phase = .replay_deltas,
    });
    try svc.refreshPendingObservations();
    try std.testing.expectEqual(.replay_deltas, svc.observeSplit(73).?.status.phase);

    try svc.submitSplit(.{
        .transition_id = 73,
        .attempt_epoch = 1,
        .source_group_id = 11,
        .destination_group_id = 12,
        .phase = .finalized,
    });

    split.fail_observation = true;
    const unavailable = try svc.stepPending();
    try std.testing.expectEqual(@as(usize, 0), unavailable.completed_split);
    try std.testing.expect(svc.splitRecord(73) != null);
    try std.testing.expectEqual(.replay_deltas, svc.observeSplit(73).?.status.phase);
    try std.testing.expect(!svc.hasCompletedSplit(73));

    split.fail_observation = false;
    split.phase = .finalized;
    clock.now_ms += transition_retry_initial_ms;
    const observed = try svc.stepPending();
    try std.testing.expectEqual(@as(usize, 1), observed.completed_split);
    try std.testing.expect(svc.splitRecord(73) == null);
    try std.testing.expectEqual(.finalized, svc.observeSplit(73).?.status.phase);
}

test "transition service steps real split coordinator from prepared source state" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const src_root = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/svc-real-split-src", .{tmp.sub_path});
    defer std.testing.allocator.free(src_root);
    const dst_root = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/svc-real-split-dst", .{tmp.sub_path});
    defer std.testing.allocator.free(dst_root);

    {
        var source = try data.RaftApplyStore.init(std.testing.allocator, .{ .root_dir = src_root });
        defer source.deinit();

        const prepare = try raft_state_machine.encodeCommittedEntries(std.testing.allocator, &.{
            .{ .term = 1, .index = 1, .entry_type = .normal, .data = @constCast("range:doc:a:doc:z") },
            .{ .term = 1, .index = 2, .entry_type = .normal, .data = @constCast("put:doc:b={\"v\":\"left-0\"}") },
            .{ .term = 1, .index = 3, .entry_type = .normal, .data = @constCast("put:doc:t={\"v\":\"right-0\"}") },
            .{ .term = 1, .index = 4, .entry_type = .normal, .data = @constCast("split_prepare:991:1:2302:doc:m") },
        });
        defer std.testing.allocator.free(prepare);
        try source.snapshotBuilder().applyBatch(.{
            .group_id = 2301,
            .commit_index = 4,
            .entries_bytes = prepare,
        });
    }

    var split = try transition_runtime.SplitCoordinatorRuntime.init(std.testing.allocator, .{
        .transition_id = 991,
        .attempt_epoch = 1,
        .source_root_dir = src_root,
        .dest_root_dir = dst_root,
        .source_group_id = 2301,
        .dest_group_id = 2302,
    });
    defer split.deinit();

    var svc = try TransitionService.init(std.testing.allocator, .{
        .split = split.runtime(),
    });
    defer svc.deinit();

    try svc.submitSplit(.{
        .transition_id = 991,
        .attempt_epoch = 1,
        .source_group_id = 2301,
        .destination_group_id = 2302,
    });

    const step = try svc.stepPending();
    try std.testing.expectEqual(@as(usize, 1), step.stepped_split);
    try std.testing.expectEqual(@as(usize, 1), step.awaiting_split_source_start);

    const after = svc.describeSplit(991) orelse return error.TestExpectedEqual;
    try std.testing.expectEqual(metadata.SplitExecutionStateTag.bootstrapping_destination, after.tag);
    try std.testing.expect(after.action == .bootstrap_split_destination);
}

test "transition service steps real merge coordinator from prepared donor state" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const donor_root = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/svc-real-merge-donor", .{tmp.sub_path});
    defer std.testing.allocator.free(donor_root);
    const receiver_root = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/svc-real-merge-receiver", .{tmp.sub_path});
    defer std.testing.allocator.free(receiver_root);

    {
        var donor = try data.RaftApplyStore.init(std.testing.allocator, .{ .root_dir = donor_root });
        defer donor.deinit();

        const setup = try raft_state_machine.encodeCommittedEntries(std.testing.allocator, &.{
            .{ .term = 1, .index = 1, .entry_type = .normal, .data = @constCast("range:doc:m:doc:z") },
            .{ .term = 1, .index = 2, .entry_type = .normal, .data = @constCast("put:doc:t={\"v\":\"donor\"}") },
        });
        defer std.testing.allocator.free(setup);
        try donor.snapshotBuilder().applyBatch(.{
            .group_id = 2401,
            .commit_index = 2,
            .entries_bytes = setup,
        });
    }

    {
        var receiver = try data.SplitDestination.init(std.testing.allocator, .{ .root_dir = receiver_root });
        defer receiver.deinit();
        try receiver.db.updateRange(.{ .start = "doc:a", .end = "doc:m" });
        try receiver.db.batch(.{
            .writes = &.{
                .{ .key = "doc:b", .value = "{\"v\":\"receiver\"}" },
            },
        });
    }

    var merge = try transition_runtime.MergeCoordinatorRuntime.init(std.testing.allocator, .{
        .donor_root_dir = donor_root,
        .receiver_root_dir = receiver_root,
        .donor_group_id = 2401,
        .receiver_group_id = 2402,
    });
    defer merge.deinit();

    var svc = try TransitionService.init(std.testing.allocator, .{
        .merge = merge.runtime(),
    });
    defer svc.deinit();

    try svc.submitMerge(.{
        .transition_id = 992,
        .donor_group_id = 2401,
        .receiver_group_id = 2402,
    });

    var rounds: usize = 0;
    while (rounds < 8 and svc.metrics.completed_merge_transitions == 0) : (rounds += 1) {
        _ = try svc.stepPending();
    }

    try std.testing.expectEqual(@as(usize, 0), svc.metrics.queued_merge_transitions);
    try std.testing.expectEqual(@as(usize, 1), svc.metrics.completed_merge_transitions);

    var receiver = try data.SplitDestination.initReadOnly(std.testing.allocator, receiver_root);
    defer receiver.deinit();
    const range = receiver.getRange();
    try std.testing.expectEqualStrings("doc:a", range.start);
    try std.testing.expectEqualStrings("doc:z", range.end);
    const donor_doc = (try receiver.get(std.testing.allocator, "doc:t")) orelse return error.TestExpectedEqual;
    defer std.testing.allocator.free(donor_doc);
    try std.testing.expectEqualStrings("{\"v\":\"donor\"}", donor_doc);
}
