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
const runtime = @import("mod.zig");
const clock = @import("clock.zig");

fn sleepOneMillisecond() void {
    std.testing.io.sleep(.fromNanoseconds(std.time.ns_per_ms), .awake) catch {};
}

const StorageRecorder = struct {
    alloc: std.mem.Allocator,
    stores: std.AutoHashMapUnmanaged(core.types.GroupId, *core.MemoryStorage) = .empty,
    persist_calls: usize = 0,
    persisted_entries: usize = 0,
    persisted_snapshots: usize = 0,
    persist_failures_remaining: usize = 0,
    compact_failures_remaining: usize = 0,
    compact_failure_group: ?core.types.GroupId = null,
    compact_successes: usize = 0,
    compacted_groups: [8]core.types.GroupId = @as([8]core.types.GroupId, @splat(0)),
    retired_groups: usize = 0,
    async_begin: bool = false,
    maintenance_due: bool = false,
    release_persistence: bool = true,
    release_compaction: bool = true,
    retained_ready: ?core.Ready = null,
    retained_group: core.types.GroupId = 0,
    retained_compact_index: ?u64 = null,

    pub fn deinit(self: *StorageRecorder) void {
        if (self.retained_ready) |*ready| ready.deinit(self.alloc);
        self.stores.deinit(self.alloc);
        self.* = undefined;
    }

    fn registerStore(self: *StorageRecorder, group_id: core.types.GroupId, store: *core.MemoryStorage) !void {
        try self.stores.put(self.alloc, group_id, store);
    }

    fn iface(self: *StorageRecorder) runtime.storage_iface.GroupStorage {
        return .{
            .ptr = self,
            .vtable = if (self.async_begin) &.{
                .persist_ready = persistReady,
                .begin_ready = beginReady,
                .begin_maintenance = beginMaintenance,
                .begin_compact_snapshot = beginCompactSnapshot,
                .compact_snapshot = compactSnapshot,
                .retire_group = retireGroup,
            } else &.{
                .persist_ready = persistReady,
                .compact_snapshot = compactSnapshot,
                .retire_group = retireGroup,
            },
        };
    }

    fn beginReady(ptr: *anyopaque, group_id: core.types.GroupId, ready: core.Ready, _: ?runtime.storage_iface.PersistenceWake) !?runtime.storage_iface.PendingReadyPersistence {
        const self: *StorageRecorder = @ptrCast(@alignCast(ptr));
        std.debug.assert(self.retained_ready == null);
        self.retained_ready = try ready.clone(self.alloc);
        self.retained_group = group_id;
        return .{ .ptr = self, .durable_term = self.stores.get(group_id).?.hard_state.current_term, .durable_vote = self.stores.get(group_id).?.hard_state.voted_for, .durable_index = try self.stores.get(group_id).?.storage().lastIndex(), .vtable = &.{ .is_complete = isComplete, .complete = complete, .deinit = finish } };
    }

    fn beginMaintenance(ptr: *anyopaque, group_id: core.types.GroupId, admission: *runtime.storage_iface.PersistenceAdmission, wake: ?runtime.storage_iface.PersistenceWake) !?runtime.storage_iface.PendingReadyPersistence {
        const self: *StorageRecorder = @ptrCast(@alignCast(ptr));
        if (!self.maintenance_due) return null;
        if (!admission.admits(1024)) return null;
        self.maintenance_due = false;
        return beginReady(ptr, group_id, .{}, wake);
    }

    fn isComplete(ptr: *anyopaque) bool {
        const self: *StorageRecorder = @ptrCast(@alignCast(ptr));
        return if (self.retained_compact_index != null) self.release_compaction and self.release_persistence else self.release_persistence;
    }

    fn beginCompactSnapshot(ptr: *anyopaque, group_id: u64, metadata: core.types.SnapshotMetadata, payload: runtime.storage_iface.SnapshotMaterialization, index: u64, admission: *runtime.storage_iface.PersistenceAdmission, wake: ?runtime.storage_iface.PersistenceWake) !?runtime.storage_iface.PendingReadyPersistence {
        const self: *StorageRecorder = @ptrCast(@alignCast(ptr));
        if (!admission.admits(1024)) return null;
        if (self.compact_failures_remaining > 0) {
            self.compact_failures_remaining -= 1;
            return error.InjectedSnapshotPublishFailure;
        }
        const operation = try beginReady(ptr, group_id, .{ .snapshot = .{ .metadata = metadata, .data = switch (payload) {
            .bytes => |bytes| bytes,
            .artifact => return error.UnexpectedSnapshotArtifact,
        } } }, wake);
        self.retained_compact_index = index;
        return operation;
    }

    fn complete(ptr: *anyopaque) !void {
        const self: *StorageRecorder = @ptrCast(@alignCast(ptr));
        if (self.retained_compact_index) |index| return compactSnapshot(ptr, self.retained_group, self.retained_ready.?.snapshot.?, index);
        try persistReady(self, self.retained_group, self.retained_ready.?);
    }

    fn finish(ptr: *anyopaque) void {
        const self: *StorageRecorder = @ptrCast(@alignCast(ptr));
        self.retained_ready.?.deinit(self.alloc);
        self.retained_ready = null;
        self.retained_compact_index = null;
    }

    fn persistReady(ptr: *anyopaque, group_id: core.types.GroupId, ready: core.Ready) !void {
        const self: *StorageRecorder = @ptrCast(@alignCast(ptr));
        const store = self.stores.get(group_id) orelse return error.UnknownGroup;
        self.persist_calls += 1;
        if (self.persist_failures_remaining > 0) {
            self.persist_failures_remaining -= 1;
            return error.InjectedReadyPersistenceFailure;
        }
        self.persisted_entries += ready.entries.len;
        if (ready.snapshot != null) self.persisted_snapshots += 1;

        if (ready.snapshot) |snapshot| {
            try store.applySnapshot(snapshot);
        }
        if (ready.hard_state) |hard_state| {
            store.setHardState(hard_state);
        }
        if (ready.conf_state) |conf_state| try store.setConfState(conf_state);
        if (ready.entries.len > 0) {
            try store.append(ready.entries);
        }
    }

    fn compactSnapshot(ptr: *anyopaque, group_id: core.types.GroupId, snapshot: core.types.Snapshot, compact_index: core.types.Index) !void {
        const self: *StorageRecorder = @ptrCast(@alignCast(ptr));
        const store = self.stores.get(group_id) orelse return error.UnknownGroup;
        self.persist_calls += 1;
        self.persisted_snapshots += 1;
        if (self.compact_failures_remaining > 0 and
            (self.compact_failure_group == null or self.compact_failure_group.? == group_id))
        {
            self.compact_failures_remaining -= 1;
            return error.InjectedSnapshotPublishFailure;
        }
        try store.compactToSnapshot(snapshot, compact_index);
        if (self.compact_successes < self.compacted_groups.len) {
            self.compacted_groups[self.compact_successes] = group_id;
        }
        self.compact_successes += 1;
    }

    fn retireGroup(ptr: *anyopaque, group_id: core.types.GroupId) void {
        const self: *StorageRecorder = @ptrCast(@alignCast(ptr));
        self.retired_groups += 1;
        _ = self.stores.remove(group_id);
    }
};

const FailingRemovalCatalog = struct {
    fail_remove: bool = true,
    remove_calls: usize = 0,

    fn iface(self: *@This()) runtime.replica_catalog_iface.ReplicaCatalog {
        return .{
            .ptr = self,
            .vtable = &.{
                .upsert_replica = upsertReplica,
                .remove_replica = removeReplica,
                .list_replicas = listReplicas,
            },
        };
    }

    fn upsertReplica(_: *anyopaque, _: runtime.ReplicaRecord) !void {}

    fn removeReplica(ptr: *anyopaque, _: core.types.GroupId) !bool {
        const self: *@This() = @ptrCast(@alignCast(ptr));
        self.remove_calls += 1;
        if (self.fail_remove) return error.InjectedCatalogRemovalFailure;
        return true;
    }

    fn listReplicas(_: *anyopaque, alloc: std.mem.Allocator) ![]runtime.ReplicaRecord {
        return try alloc.alloc(runtime.ReplicaRecord, 0);
    }
};

const ReadOnlyVersionedCatalog = struct {
    record: *const runtime.ReplicaRecord,
    upsert_calls: usize = 0,

    fn iface(self: *@This()) runtime.replica_catalog_iface.ReplicaCatalog {
        return .{
            .ptr = self,
            .vtable = &.{
                .capabilities = capabilities,
                .upsert_replica = upsertReplica,
                .remove_replica = removeReplica,
                .list_replicas = listReplicas,
            },
        };
    }

    fn capabilities(_: *anyopaque) runtime.replica_catalog_iface.CatalogCapabilities {
        return .{
            .max_read_record_version = 2,
            .max_write_record_version = 1,
            .writes_explicit_snapshot_format = false,
        };
    }

    fn upsertReplica(ptr: *anyopaque, _: runtime.ReplicaRecord) !void {
        const self: *@This() = @ptrCast(@alignCast(ptr));
        self.upsert_calls += 1;
        return error.ReadOnlyVersionedCatalog;
    }

    fn removeReplica(_: *anyopaque, _: core.types.GroupId) !bool {
        return false;
    }

    fn listReplicas(ptr: *anyopaque, alloc: std.mem.Allocator) ![]runtime.ReplicaRecord {
        const self: *@This() = @ptrCast(@alignCast(ptr));
        const records = try alloc.alloc(runtime.ReplicaRecord, 1);
        errdefer alloc.free(records);
        records[0] = try self.record.clone(alloc);
        return records;
    }
};

const DiskBatcherRecorder = struct {
    alloc: std.mem.Allocator,
    stores: std.AutoHashMapUnmanaged(core.types.GroupId, *core.MemoryStorage) = .empty,
    begin_calls: usize = 0,
    finish_calls: usize = 0,
    persist_calls: usize = 0,
    persisted_entries: usize = 0,

    pub fn deinit(self: *DiskBatcherRecorder) void {
        self.stores.deinit(self.alloc);
        self.* = undefined;
    }

    fn registerStore(self: *DiskBatcherRecorder, group_id: core.types.GroupId, store: *core.MemoryStorage) !void {
        try self.stores.put(self.alloc, group_id, store);
    }

    fn iface(self: *DiskBatcherRecorder) runtime.storage_iface.DiskBatcher {
        return .{
            .ptr = self,
            .vtable = &.{
                .begin_batch = beginBatch,
            },
        };
    }

    fn beginBatch(ptr: *anyopaque) !runtime.storage_iface.PersistBatch {
        const self: *DiskBatcherRecorder = @ptrCast(@alignCast(ptr));
        self.begin_calls += 1;
        return .{
            .ptr = self,
            .vtable = &.{
                .persist_ready = persistReady,
                .finish = finish,
            },
        };
    }

    fn persistReady(ptr: *anyopaque, group_id: core.types.GroupId, ready: core.Ready) !void {
        const self: *DiskBatcherRecorder = @ptrCast(@alignCast(ptr));
        const store = self.stores.get(group_id) orelse return error.UnknownGroup;
        self.persist_calls += 1;
        self.persisted_entries += ready.entries.len;
        if (ready.snapshot) |snapshot| try store.applySnapshot(snapshot);
        if (ready.hard_state) |hard_state| store.setHardState(hard_state);
        if (ready.conf_state) |conf_state| try store.setConfState(conf_state);
        if (ready.entries.len > 0) try store.append(ready.entries);
    }

    fn finish(ptr: *anyopaque) !void {
        const self: *DiskBatcherRecorder = @ptrCast(@alignCast(ptr));
        self.finish_calls += 1;
    }
};

const TestSnapshotArtifact = struct {
    alloc: std.mem.Allocator,
    bytes: []u8,

    fn create(alloc: std.mem.Allocator, bytes: []u8) !runtime.storage_iface.SnapshotArtifact {
        const self = try alloc.create(TestSnapshotArtifact);
        self.* = .{ .alloc = alloc, .bytes = bytes };
        return .{
            .ptr = self,
            .vtable = &.{
                .len = len,
                .write_to = writeTo,
                .read_all = readAll,
                .deinit = deinit,
            },
        };
    }

    fn len(ptr: *anyopaque) u64 {
        const self: *TestSnapshotArtifact = @ptrCast(@alignCast(ptr));
        return self.bytes.len;
    }

    fn writeTo(ptr: *anyopaque, writer: *std.Io.Writer) !void {
        const self: *TestSnapshotArtifact = @ptrCast(@alignCast(ptr));
        try writer.writeAll(self.bytes);
    }

    fn readAll(ptr: *anyopaque, alloc: std.mem.Allocator) ![]u8 {
        const self: *TestSnapshotArtifact = @ptrCast(@alignCast(ptr));
        return try alloc.dupe(u8, self.bytes);
    }

    pub fn deinit(ptr: *anyopaque) void {
        const self: *TestSnapshotArtifact = @ptrCast(@alignCast(ptr));
        const alloc = self.alloc;
        alloc.free(self.bytes);
        alloc.destroy(self);
    }
};

const ApplyRecorder = struct {
    alloc: std.mem.Allocator,
    apply_calls: usize = 0,
    applied_entries: usize = 0,
    applied_read_states: usize = 0,
    last_applied_index: core.types.Index = 0,
    last_applied_by_group: [128]core.types.Index = @as([128]core.types.Index, @splat(0)),
    last_read_index: core.types.Index = 0,
    snapshot_materializations: std.atomic.Value(usize) = .init(0),
    snapshot_failures_remaining: std.atomic.Value(usize) = .init(0),
    snapshot_prepare_failures_remaining: usize = 0,
    published_compactions: usize = 0,
    last_compacted_group: core.types.GroupId = 0,
    last_compact_index: core.types.Index = 0,
    last_snapshot_index: core.types.Index = 0,
    materialized_groups: [8]std.atomic.Value(core.types.GroupId) = @as([8]std.atomic.Value(core.types.GroupId), @splat(.init(0))),
    block_snapshot_materialization: bool = false,
    snapshot_materialization_started: std.Io.Event = .unset,
    release_snapshot_materialization: std.Io.Event = .unset,
    materialize_artifact: bool = false,

    const PreparedSnapshot = struct {
        recorder: *ApplyRecorder,
        group_id: core.types.GroupId,
        applied_index: core.types.Index,

        fn source(self: *@This()) runtime.storage_iface.SnapshotSource {
            return .{
                .ptr = self,
                .vtable = &.{
                    .materialize = materialize,
                    .cancel = cancel,
                    .deinit = deinit,
                },
            };
        }

        fn materialize(ptr: *anyopaque, alloc: std.mem.Allocator) !runtime.storage_iface.SnapshotMaterialization {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            const ordinal = self.recorder.snapshot_materializations.fetchAdd(1, .monotonic);
            if (ordinal < self.recorder.materialized_groups.len) {
                self.recorder.materialized_groups[ordinal].store(self.group_id, .release);
            }
            const failures = self.recorder.snapshot_failures_remaining.load(.acquire);
            if (failures > 0 and self.recorder.snapshot_failures_remaining.cmpxchgStrong(failures, failures - 1, .acq_rel, .acquire) == null) {
                return error.InjectedSnapshotBuildFailure;
            }
            if (self.recorder.block_snapshot_materialization) {
                self.recorder.snapshot_materialization_started.set(std.testing.io);
                self.recorder.release_snapshot_materialization.waitUncancelable(std.testing.io);
            }
            const bytes = try std.fmt.allocPrint(alloc, "applied-state-{d}", .{self.applied_index});
            if (!self.recorder.materialize_artifact) return .{ .bytes = bytes };
            return .{ .artifact = TestSnapshotArtifact.create(alloc, bytes) catch |err| {
                alloc.free(bytes);
                return err;
            } };
        }

        pub fn deinit(ptr: *anyopaque) void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            std.heap.page_allocator.destroy(self);
        }

        fn cancel(ptr: *anyopaque) void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.recorder.release_snapshot_materialization.set(std.testing.io);
        }
    };

    fn iface(self: *ApplyRecorder) runtime.storage_iface.StateMachine {
        return .{
            .ptr = self,
            .vtable = &.{
                .prepare_snapshot = prepareSnapshot,
                .snapshot_compacted = snapshotCompacted,
                .build_snapshot = buildSnapshot,
                .apply_ready = applyReady,
            },
        };
    }

    fn snapshotCompacted(ptr: *anyopaque, group_id: core.types.GroupId, compact_index: core.types.Index, snapshot_index: core.types.Index) !void {
        const self: *ApplyRecorder = @ptrCast(@alignCast(ptr));
        self.published_compactions += 1;
        self.last_compacted_group = group_id;
        self.last_compact_index = compact_index;
        self.last_snapshot_index = snapshot_index;
    }

    fn prepareSnapshot(ptr: *anyopaque, group_id: core.types.GroupId, applied_index: core.types.Index) !?runtime.storage_iface.SnapshotSource {
        const self: *ApplyRecorder = @ptrCast(@alignCast(ptr));
        if (self.snapshot_prepare_failures_remaining > 0) {
            self.snapshot_prepare_failures_remaining -= 1;
            return error.InjectedSnapshotPrepareFailure;
        }
        const group_applied = if (group_id < self.last_applied_by_group.len)
            self.last_applied_by_group[@intCast(group_id)]
        else
            self.last_applied_index;
        if (applied_index != group_applied) return error.AppliedSnapshotIndexMismatch;
        const prepared = try std.heap.page_allocator.create(PreparedSnapshot);
        prepared.* = .{ .recorder = self, .group_id = group_id, .applied_index = applied_index };
        return prepared.source();
    }

    fn buildSnapshot(_: *anyopaque, alloc: std.mem.Allocator, _: core.types.GroupId) !?[]u8 {
        return try alloc.dupe(u8, "applied-state");
    }

    fn applyReady(
        ptr: *anyopaque,
        group_id: core.types.GroupId,
        snapshot: ?core.types.Snapshot,
        committed_entries: []const core.Entry,
        read_states: []const core.ReadState,
    ) !void {
        _ = snapshot;
        const self: *ApplyRecorder = @ptrCast(@alignCast(ptr));
        self.apply_calls += 1;
        self.applied_entries += committed_entries.len;
        self.applied_read_states += read_states.len;
        if (committed_entries.len > 0) {
            self.last_applied_index = committed_entries[committed_entries.len - 1].index;
            if (group_id < self.last_applied_by_group.len) {
                self.last_applied_by_group[@intCast(group_id)] = self.last_applied_index;
            }
        }
        if (read_states.len > 0) {
            self.last_read_index = read_states[read_states.len - 1].index;
        }
    }
};

const ApplyQueueRecorder = struct {
    enqueue_calls: usize = 0,
    drain_calls: usize = 0,
    queued_tasks: usize = 0,
    applied_entries: usize = 0,
    applied_read_states: usize = 0,

    fn iface(self: *ApplyQueueRecorder) runtime.storage_iface.ApplyQueue {
        return .{
            .ptr = self,
            .vtable = &.{
                .enqueue_apply = enqueueApply,
                .drain = drain,
                .abort = abort,
            },
        };
    }

    fn enqueueApply(
        ptr: *anyopaque,
        group_id: core.types.GroupId,
        _: ?core.types.Snapshot,
        committed_entries: []const core.Entry,
        read_states: []const core.ReadState,
    ) !void {
        _ = group_id;
        const self: *ApplyQueueRecorder = @ptrCast(@alignCast(ptr));
        self.enqueue_calls += 1;
        self.queued_tasks += 1;
        self.applied_entries += committed_entries.len;
        self.applied_read_states += read_states.len;
    }

    fn drain(ptr: *anyopaque) runtime.storage_iface.ApplyDrainResult {
        const self: *ApplyQueueRecorder = @ptrCast(@alignCast(ptr));
        self.drain_calls += 1;
        const completed = self.queued_tasks;
        self.queued_tasks = 0;
        return .{ .completed = completed };
    }

    fn abort(ptr: *anyopaque) void {
        const self: *ApplyQueueRecorder = @ptrCast(@alignCast(ptr));
        self.queued_tasks = 0;
    }
};

const PartialApplyRecorder = struct {
    attempts: usize = 0,
    failed_once: bool = false,
    successful_by_group: [256]usize = @as([256]usize, @splat(0)),

    fn iface(self: *@This()) runtime.storage_iface.StateMachine {
        return .{
            .ptr = self,
            .vtable = &.{ .apply_ready = applyReady },
        };
    }

    fn applyReady(
        ptr: *anyopaque,
        group_id: core.types.GroupId,
        _: ?core.types.Snapshot,
        _: []const core.Entry,
        _: []const core.ReadState,
    ) !void {
        const self: *@This() = @ptrCast(@alignCast(ptr));
        self.attempts += 1;
        if (!self.failed_once and self.attempts == 2) {
            self.failed_once = true;
            return error.InjectedApplyFailure;
        }
        self.successful_by_group[@intCast(group_id)] += 1;
    }
};

const TransportRecorder = struct {
    alloc: std.mem.Allocator,
    send_calls: usize = 0,
    peer_batch_calls: usize = 0,
    sent_messages: usize = 0,
    batched_peer_count: usize = 0,
    batched_group_count: usize = 0,
    heartbeats: usize = 0,
    read_heartbeat: ?[16]u8 = null,
    heartbeat_reply: ?[16]u8 = null,
    appends: usize = 0,

    fn iface(self: *TransportRecorder) runtime.transport_iface.Transport {
        return .{
            .ptr = self,
            .vtable = &.{
                .send_messages = sendMessages,
                .send_peer_batches = sendPeerBatches,
            },
        };
    }

    fn sendMessages(ptr: *anyopaque, group_id: core.types.GroupId, messages: []const core.Message) !void {
        _ = group_id;
        const self: *TransportRecorder = @ptrCast(@alignCast(ptr));
        self.send_calls += 1;
        self.sent_messages += messages.len;
        self.recordKinds(messages);
    }

    fn sendPeerBatches(ptr: *anyopaque, batches: []const runtime.transport_iface.PeerBatch) !void {
        const self: *TransportRecorder = @ptrCast(@alignCast(ptr));
        self.peer_batch_calls += 1;
        self.batched_peer_count += batches.len;
        for (batches) |peer_batch| {
            for (peer_batch.groups) |group_batch| {
                self.batched_group_count += 1;
                self.sent_messages += group_batch.messages.len;
                self.recordKinds(group_batch.messages);
            }
        }
    }

    fn recordKinds(self: *@This(), messages: []const core.Message) void {
        for (messages) |msg| {
            if (msg.msg_type == .heartbeat or msg.msg_type == .heartbeat_response) self.heartbeats += 1;
            if (msg.msg_type == .heartbeat and msg.to == 2 and msg.context.len == 16)
                self.read_heartbeat = msg.context[0..16].*;
            if (msg.msg_type == .heartbeat_response and msg.context.len == 16)
                self.heartbeat_reply = msg.context[0..16].*;
            if (msg.msg_type == .append_entries or msg.msg_type == .append_entries_response or msg.msg_type == .request_vote or msg.msg_type == .request_vote_response) self.appends += 1;
        }
    }
};

const SnapshotTransportRecorder = struct {
    submit_calls: usize = 0,
    deferrals_remaining: usize = 0,
    retry_after_ms: u64 = 0,
    send_calls: usize = 0,
    sent_bytes: usize = 0,
    last_group_id: core.types.GroupId = 0,
    last_incarnation: u64 = 0,
    last_to: core.types.NodeId = 0,
    cancellations: usize = 0,
    last_cancelled: ?runtime.snapshot_transport_iface.SnapshotAttemptKey = null,

    fn iface(self: *SnapshotTransportRecorder) runtime.snapshot_transport_iface.SnapshotTransport {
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

    fn submitSnapshot(
        ptr: *anyopaque,
        req: runtime.snapshot_transport_iface.SnapshotSendRequest,
    ) !runtime.snapshot_transport_iface.AsyncSnapshotSubmitResult {
        const self: *SnapshotTransportRecorder = @ptrCast(@alignCast(ptr));
        self.submit_calls += 1;
        if (self.deferrals_remaining > 0) {
            self.deferrals_remaining -= 1;
            return .{ .retry_later = .{ .retry_after_ms = self.retry_after_ms } };
        }
        try sendSnapshot(ptr, req);
        return .accepted;
    }

    fn drainCompletions(_: *anyopaque, _: []runtime.snapshot_transport_iface.SnapshotCompletion) usize {
        return 0;
    }

    fn cancelSubmission(
        ptr: *anyopaque,
        key: runtime.snapshot_transport_iface.SnapshotAttemptKey,
    ) void {
        const self: *SnapshotTransportRecorder = @ptrCast(@alignCast(ptr));
        self.cancellations += 1;
        self.last_cancelled = key;
    }

    fn sendSnapshot(ptr: *anyopaque, req: runtime.snapshot_transport_iface.SnapshotSendRequest) !void {
        const self: *SnapshotTransportRecorder = @ptrCast(@alignCast(ptr));
        self.send_calls += 1;
        self.sent_bytes += req.snapshot.data.len;
        self.last_group_id = req.group_id;
        self.last_incarnation = req.incarnation;
        self.last_to = req.to;
    }
};

const SnapshotThrottleRecorder = struct {
    allow: bool = true,
    begin_calls: usize = 0,
    end_calls: usize = 0,

    fn iface(self: *SnapshotThrottleRecorder) runtime.snapshot_iface.SnapshotThrottle {
        return .{
            .ptr = self,
            .vtable = &.{
                .begin_snapshot = beginSnapshot,
                .end_snapshot = endSnapshot,
            },
        };
    }

    fn beginSnapshot(ptr: *anyopaque, group_id: core.types.GroupId) bool {
        _ = group_id;
        const self: *SnapshotThrottleRecorder = @ptrCast(@alignCast(ptr));
        self.begin_calls += 1;
        return self.allow;
    }

    fn endSnapshot(ptr: *anyopaque, group_id: core.types.GroupId) void {
        _ = group_id;
        const self: *SnapshotThrottleRecorder = @ptrCast(@alignCast(ptr));
        self.end_calls += 1;
    }
};

const BackpressureRecorder = struct {
    allow: bool = true,
    denied_group: ?core.types.GroupId = null,
    tracked_group: ?core.types.GroupId = null,
    calls: usize = 0,
    tracked_calls: usize = 0,
    last_pressure: runtime.ReadyPressure = .{ .group_id = 0 },

    fn iface(self: *BackpressureRecorder) runtime.Backpressure {
        return .{
            .ptr = self,
            .vtable = &.{
                .allow_ready = allowReady,
            },
        };
    }

    fn allowReady(ptr: *anyopaque, pressure: runtime.ReadyPressure) bool {
        const self: *BackpressureRecorder = @ptrCast(@alignCast(ptr));
        self.calls += 1;
        if (self.tracked_group == pressure.group_id) self.tracked_calls += 1;
        self.last_pressure = pressure;
        return self.allow and self.denied_group != pressure.group_id;
    }
};

fn addSingleNodeGroup(
    host: *runtime.MultiRaft,
    group_id: core.types.GroupId,
    store: *core.MemoryStorage,
    async_storage_writes: bool,
) !void {
    var peers = [_]core.types.NodeId{1};
    try host.addGroup(.{
        .group_id = group_id,
        .local_node_id = 1,
        .raft_config = .{
            .id = 1,
            .group_id = group_id,
            .peers = peers[0..],
            .election_tick = 5,
            .heartbeat_tick = 1,
            .pre_vote = false,
            .async_storage_writes = async_storage_writes,
        },
        .storage = store.storage(),
    });
}

fn drainGroup(host: *runtime.MultiRaft, group_id: core.types.GroupId) !usize {
    var passes: usize = 0;
    while (passes < 16) : (passes += 1) {
        const processed = try host.processReady(group_id);
        if (!processed) break;
    }
    return passes;
}

test "multi raft slow async persistence lets a different group certify a read" {
    const alloc = std.testing.allocator;
    var slow = core.MemoryStorage.init(alloc);
    defer slow.deinit();
    var healthy = core.MemoryStorage.init(alloc);
    defer healthy.deinit();
    var storage = StorageRecorder{ .alloc = alloc, .async_begin = true };
    defer storage.deinit();
    var apply = ApplyRecorder{ .alloc = alloc };
    var host = runtime.MultiRaft.init(alloc, .{ .max_pending_persistence_tasks = 1 }, .{
        .group_storage = storage.iface(),
        .state_machine = apply.iface(),
    });
    defer host.deinit();
    for ([_]*core.MemoryStorage{ &slow, &healthy }, 1..) |store, id| {
        try storage.registerStore(id, store);
        try addSingleNodeGroup(&host, id, store, true);
        try host.campaignGroup(id);
        _ = try drainGroup(&host, id);
    }

    const before = apply.applied_entries;
    const reads = apply.applied_read_states;
    storage.release_persistence = false;
    try host.propose(1, "pending");
    _ = try host.processReady(1);
    try std.testing.expect(host.pending_persistence.contains(1));

    // Saturate the persistence queue. No durable change is needed for
    // the established second leader to answer its own ReadIndex.
    try host.readIndex(2, "independent-read");
    _ = try drainGroup(&host, 2);
    try std.testing.expectEqual(reads + 1, apply.applied_read_states);
    try std.testing.expectEqual(before, apply.applied_entries);
    try std.testing.expect(host.pending_persistence.contains(1));
    try std.testing.expectEqual(@as(u64, 1), try slow.storage().lastIndex());

    // The first group has a single voter. Its new ReadIndex already
    // covers the outstanding write and cannot use the earlier prefix.
    try host.readIndex(1, "after-pending");
    _ = try host.processReady(1);
    try std.testing.expectEqual(reads + 1, apply.applied_read_states);
    storage.release_persistence = true;
    _ = try drainGroup(&host, 1);
    try std.testing.expectEqual(before + 1, apply.applied_entries);
    try std.testing.expectEqual(reads + 2, apply.applied_read_states);
    try std.testing.expectEqual(@as(u64, 2), apply.last_read_index);
    try std.testing.expectEqual(@as(usize, 0), host.pending_persistence.count());
}

test "multi raft slow async persistence keeps heartbeats live without releasing durability acknowledgements" {
    var store = core.MemoryStorage.init(std.testing.allocator);
    defer store.deinit();
    var storage = StorageRecorder{ .alloc = std.testing.allocator, .async_begin = true };
    defer storage.deinit();
    try storage.registerStore(19, &store);
    var apply = ApplyRecorder{ .alloc = std.testing.allocator };
    var transport = TransportRecorder{ .alloc = std.testing.allocator };
    var host = runtime.MultiRaft.init(std.testing.allocator, .{}, .{
        .group_storage = storage.iface(),
        .state_machine = apply.iface(),
        .transport = transport.iface(),
    });
    defer host.deinit();
    try host.addGroup(.{
        .group_id = 19,
        .local_node_id = 1,
        .raft_config = .{ .id = 1, .group_id = 19, .peers = &.{ 1, 2, 3 }, .election_tick = 5, .heartbeat_tick = 1, .pre_vote = false, .check_quorum = true, .async_storage_writes = true },
        .storage = store.storage(),
    });
    try host.campaignGroup(19);
    _ = try drainGroup(&host, 19);
    try host.step(19, .{ .msg_type = .request_vote_response, .from = 2, .to = 1, .term = 1 });
    _ = try drainGroup(&host, 19);
    try std.testing.expectEqual(core.types.StateRole.leader, host.group(19).?.status().soft.role);
    // Make the leader's initial entry committed before holding the next WAL.
    try host.step(19, .{ .msg_type = .append_entries_response, .from = 2, .to = 1, .term = 1, .log_index = 1 });
    _ = try drainGroup(&host, 19);
    const previous_appends = transport.appends;
    const previous_heartbeats = transport.heartbeats;
    const previous_applied = apply.applied_entries;
    storage.release_persistence = false;
    try host.propose(19, "must-be-durable-before-replication");
    _ = try host.processReady(19);
    try std.testing.expectEqual(@as(usize, 1), host.pending_persistence.count());
    // Equivalent to a 12.3-second stalled sync, without wall-clock sleeps.
    const pending_started = host.oldest_pending_persistence_ns.load(.acquire);
    const timeout = 5 * std.time.ns_per_s;
    try std.testing.expect(!host.persistenceIsStalledAt(pending_started + timeout - 1, timeout));
    try std.testing.expect(host.persistenceIsStalledAt(pending_started + timeout, timeout));
    for (0..123) |_| {
        try host.step(19, .{ .msg_type = .heartbeat_response, .from = 2, .to = 1, .term = 1 });
        _ = try host.runRound(1, 1);
    }
    try std.testing.expectEqual(core.types.StateRole.leader, host.group(19).?.status().soft.role);
    try std.testing.expect(transport.heartbeats > previous_heartbeats);
    try std.testing.expectEqual(previous_appends, transport.appends);
    try std.testing.expectEqual(previous_applied, apply.applied_entries);
    try std.testing.expectEqual(@as(u64, 1), try store.storage().lastIndex());
    // The leader's previous commit is installed. Confirm its prefix
    // with a real ReadIndex heartbeat while the next append is held.
    const reads = apply.applied_read_states;
    try host.readIndex(19, "same-group");
    _ = try host.processReady(19);
    try std.testing.expectEqual(reads, apply.applied_read_states);
    // A forwarded response at the very same index is not a local
    // quorum confirmation. It must remain in the regular Ready path.
    try host.step(19, .{ .msg_type = .read_index_response, .from = 2, .to = 1, .log_index = 1, .context = @constCast("forwarded") });
    _ = try host.processReady(19);
    try std.testing.expectEqual(reads, apply.applied_read_states);
    var context = transport.read_heartbeat orelse return error.MissingReadHeartbeat;
    // Echoing a context on a rejected heartbeat cannot establish quorum.
    try host.step(19, .{ .msg_type = .heartbeat_response, .from = 2, .to = 1, .term = 1, .context = &context, .reject = true });
    _ = try host.processReady(19);
    try std.testing.expectEqual(reads, apply.applied_read_states);
    try host.step(19, .{ .msg_type = .heartbeat_response, .from = 2, .to = 1, .term = 1, .context = &context });
    _ = try host.processReady(19);
    try std.testing.expectEqual(reads + 1, apply.applied_read_states);
    try std.testing.expectEqual(@as(u64, 1), apply.last_read_index);
    try std.testing.expectEqual(previous_applied, apply.applied_entries);
    try std.testing.expectEqual(previous_appends, transport.appends);
    try std.testing.expect(host.pending_persistence.contains(19));
    storage.release_persistence = true;
    _ = try drainGroup(&host, 19);
    // The deferred response drains exactly once with the normal Ready.
    try std.testing.expectEqual(reads + 2, apply.applied_read_states);
    try std.testing.expect(!host.persistenceIsStalledAt(pending_started + 12_300 * std.time.ns_per_ms, timeout));
    try std.testing.expectEqual(@as(u64, 0), host.metricsSnapshot().pending_persistence_age_ms);
    try std.testing.expectEqual(@as(u64, 2), try store.storage().lastIndex());
    try std.testing.expect(transport.appends > previous_appends);
    try host.step(19, .{ .msg_type = .append_entries_response, .from = 2, .to = 1, .term = 1, .log_index = 2 });
    _ = try drainGroup(&host, 19);
    try std.testing.expectEqual(@as(u64, 2), host.group(19).?.status().applied_index);
    // Failure also leaves the barrier closed; repeated rounds cannot retry
    // partial completion or accidentally release the retained responses.
    storage.release_persistence = false;
    try host.propose(19, "failed-sync");
    _ = try host.processReady(19);
    // Quorum confirmation cannot outlive this leadership while a
    // second Ready is pending. Step down before the owner drains it.
    const confirmed = apply.applied_read_states;
    transport.read_heartbeat = null;
    try host.readIndex(19, "leadership-lost");
    _ = try host.processReady(19);
    context = transport.read_heartbeat orelse return error.MissingReadHeartbeat;
    try host.step(19, .{ .msg_type = .heartbeat_response, .from = 2, .to = 1, .term = 1, .context = &context });
    try host.step(19, .{ .msg_type = .heartbeat, .from = 3, .to = 1, .term = 2, .commit_index = 2 });
    _ = try host.processReady(19);
    try std.testing.expectEqual(core.types.StateRole.follower, host.group(19).?.status().soft.role);
    try std.testing.expectEqual(confirmed, apply.applied_read_states);
    const before_failure = transport.appends;
    storage.persist_failures_remaining = 1;
    storage.release_persistence = true;
    try std.testing.expectError(error.InjectedReadyPersistenceFailure, host.processReady(19));
    try std.testing.expectError(error.InjectedReadyPersistenceFailure, host.processReady(19));
    try std.testing.expect(host.persistenceIsStalledAt(std.math.maxInt(u64), timeout));
    try std.testing.expectEqual(before_failure, transport.appends);
    try std.testing.expect(host.removeGroup(19));
    try std.testing.expectEqual(@as(usize, 0), host.pending_persistence.count());
    try std.testing.expect(storage.retained_ready == null);
    try std.testing.expect(!host.persistenceIsStalledAt(std.math.maxInt(u64), timeout));
}

test "multi raft async persistence ceiling quarantines without consuming Ready and recovery stays fenced" {
    var store = core.MemoryStorage.init(std.testing.allocator);
    defer store.deinit();
    var storage = StorageRecorder{ .alloc = std.testing.allocator, .async_begin = true, .release_persistence = false };
    defer storage.deinit();
    try storage.registerStore(20, &store);
    var host = runtime.MultiRaft.init(std.testing.allocator, .{ .max_single_persistence_bytes = 1 }, .{ .group_storage = storage.iface() });
    defer host.deinit();
    try addSingleNodeGroup(&host, 20, &store, true);
    try host.campaignGroup(20);
    try std.testing.expect(!(try host.processReady(20)));
    const quarantine = host.scheduler.groupQuarantine(20).?;
    try std.testing.expectEqual(runtime.scheduler.QuarantineReason.persistence_ready_too_large, quarantine.reason);
    try std.testing.expect(host.group(20).?.hasReady());
    try std.testing.expectEqual(@as(usize, 0), host.pending_persistence.count());
    try std.testing.expectEqual(@as(usize, 0), storage.persist_calls);
    try host.resumeQuarantinedGroup(20, .{ .expected_incident_id = quarantine.incident_id, .new_limit_bytes = 64 * 1024 });
    try std.testing.expect(try host.processReady(20));
    try std.testing.expectEqual(@as(usize, 1), host.pending_persistence.count());
    storage.release_persistence = true;
    storage.persist_failures_remaining = 1;
    try std.testing.expectError(error.InjectedReadyPersistenceFailure, host.processReady(20));
    const old_incarnation = host.group_incarnations.get(20).?;
    try std.testing.expect(host.removeGroup(20));
    try addSingleNodeGroup(&host, 20, &store, true);
    try std.testing.expect(host.group_incarnations.get(20).? != old_incarnation);
    try std.testing.expectEqual(@as(usize, 0), host.pending_persistence.count());
    try std.testing.expect(storage.retained_ready == null);
    try std.testing.expect(!host.group(20).?.hasReady());
}

test "multi raft processReady drains a synchronous single-node group" {
    var store = core.MemoryStorage.init(std.testing.allocator);
    defer store.deinit();

    var storage_recorder = StorageRecorder{ .alloc = std.testing.allocator };
    defer storage_recorder.deinit();
    try storage_recorder.registerStore(11, &store);

    var apply_recorder = ApplyRecorder{ .alloc = std.testing.allocator };
    var transport_recorder = TransportRecorder{ .alloc = std.testing.allocator };

    var host = runtime.MultiRaft.init(std.testing.allocator, .{}, .{
        .group_storage = storage_recorder.iface(),
        .state_machine = apply_recorder.iface(),
        .transport = transport_recorder.iface(),
    });
    defer host.deinit();

    try addSingleNodeGroup(&host, 11, &store, false);
    try host.group(11).?.campaign();

    const passes = try drainGroup(&host, 11);
    try std.testing.expect(passes > 0);
    try std.testing.expectEqual(@as(usize, 0), (try host.drainReady(8)).processed_ready_steps);

    const grp = host.group(11).?;
    try std.testing.expect(!grp.hasReady());
    try std.testing.expectEqual(core.types.StateRole.leader, grp.status().soft.role);
    try std.testing.expectEqual(@as(core.types.Index, 1), grp.status().hard.commit_index);

    try std.testing.expect(storage_recorder.persist_calls > 0);
    try std.testing.expectEqual(@as(usize, 1), storage_recorder.persisted_entries);
    try std.testing.expect(apply_recorder.apply_calls > 0);
    try std.testing.expectEqual(@as(usize, 1), apply_recorder.applied_entries);
    try std.testing.expectEqual(@as(core.types.Index, 1), apply_recorder.last_applied_index);
    try std.testing.expectEqual(@as(usize, 0), transport_recorder.sent_messages);
    try std.testing.expectEqual(@as(core.types.Index, 1), store.hard_state.commit_index);
}

test "multi raft drainReady continues async pipeline without starving peer" {
    var async_store = core.MemoryStorage.init(std.testing.allocator);
    defer async_store.deinit();
    var peer_store = core.MemoryStorage.init(std.testing.allocator);
    defer peer_store.deinit();

    var storage_recorder = StorageRecorder{ .alloc = std.testing.allocator };
    defer storage_recorder.deinit();
    try storage_recorder.registerStore(21, &async_store);
    try storage_recorder.registerStore(22, &peer_store);

    var apply_recorder = ApplyRecorder{ .alloc = std.testing.allocator };
    var transport_recorder = TransportRecorder{ .alloc = std.testing.allocator };

    var host = runtime.MultiRaft.init(std.testing.allocator, .{}, .{
        .group_storage = storage_recorder.iface(),
        .state_machine = apply_recorder.iface(),
        .transport = transport_recorder.iface(),
    });
    defer host.deinit();

    try addSingleNodeGroup(&host, 21, &async_store, true);
    try addSingleNodeGroup(&host, 22, &peer_store, false);
    try host.group(21).?.campaign();
    try host.group(22).?.campaign();

    const processed = try host.drainReady(16);
    try std.testing.expectEqual(@as(usize, 2), processed.processed_groups);
    try std.testing.expect(processed.processed_ready_steps > processed.processed_groups);
    try std.testing.expectEqual(@as(usize, 0), (try host.drainReady(8)).processed_ready_steps);

    const async_group = host.group(21).?;
    try std.testing.expect(!async_group.hasReady());
    try std.testing.expectEqual(core.types.StateRole.leader, async_group.status().soft.role);
    try std.testing.expectEqual(@as(core.types.Index, 1), async_group.status().hard.commit_index);
    const peer_group = host.group(22).?;
    try std.testing.expect(!peer_group.hasReady());
    try std.testing.expectEqual(core.types.StateRole.leader, peer_group.status().soft.role);
    try std.testing.expectEqual(@as(core.types.Index, 1), peer_group.status().hard.commit_index);

    try std.testing.expect(storage_recorder.persist_calls > 0);
    try std.testing.expectEqual(@as(usize, 2), storage_recorder.persisted_entries);
    try std.testing.expect(apply_recorder.apply_calls > 0);
    try std.testing.expectEqual(@as(usize, 2), apply_recorder.applied_entries);
    try std.testing.expectEqual(@as(core.types.Index, 1), apply_recorder.last_applied_index);
    try std.testing.expectEqual(@as(usize, 0), transport_recorder.sent_messages);
    try std.testing.expectEqual(@as(core.types.Index, 1), async_store.hard_state.commit_index);
    try std.testing.expectEqual(@as(core.types.Index, 1), peer_store.hard_state.commit_index);
}

test "multi raft drainReady does not retry a no-progress frontier" {
    var store = core.MemoryStorage.init(std.testing.allocator);
    defer store.deinit();

    var storage_recorder = StorageRecorder{ .alloc = std.testing.allocator };
    defer storage_recorder.deinit();
    try storage_recorder.registerStore(23, &store);

    var backpressure = BackpressureRecorder{ .allow = false };
    var host = runtime.MultiRaft.init(std.testing.allocator, .{}, .{
        .group_storage = storage_recorder.iface(),
        .backpressure = backpressure.iface(),
    });
    defer host.deinit();

    try addSingleNodeGroup(&host, 23, &store, false);
    try host.campaignGroup(23);

    try std.testing.expectEqual(@as(usize, 0), (try host.drainReady(64)).processed_ready_steps);
    try std.testing.expectEqual(@as(usize, 1), backpressure.calls);
    try std.testing.expect(host.group(23).?.hasReady());

    backpressure.allow = true;
    try std.testing.expect((try host.drainReady(64)).processed_ready_steps > 0);
    try std.testing.expect(!host.group(23).?.hasReady());
}

test "multi raft drainReady reserves continuations for productive groups" {
    var async_store = core.MemoryStorage.init(std.testing.allocator);
    defer async_store.deinit();
    var denied_store = core.MemoryStorage.init(std.testing.allocator);
    defer denied_store.deinit();

    var storage_recorder = StorageRecorder{ .alloc = std.testing.allocator };
    defer storage_recorder.deinit();
    try storage_recorder.registerStore(24, &async_store);
    try storage_recorder.registerStore(25, &denied_store);

    var apply_recorder = ApplyRecorder{ .alloc = std.testing.allocator };
    var backpressure = BackpressureRecorder{
        .denied_group = 25,
        .tracked_group = 25,
    };
    var host = runtime.MultiRaft.init(std.testing.allocator, .{}, .{
        .group_storage = storage_recorder.iface(),
        .state_machine = apply_recorder.iface(),
        .backpressure = backpressure.iface(),
    });
    defer host.deinit();

    try addSingleNodeGroup(&host, 24, &async_store, true);
    try addSingleNodeGroup(&host, 25, &denied_store, false);
    try host.campaignGroup(24);
    try host.campaignGroup(25);

    const first = try host.drainReady(16);
    try std.testing.expectEqual(@as(usize, 1), first.processed_groups);
    try std.testing.expect(first.processed_ready_steps > first.processed_groups);
    try std.testing.expectEqual(@as(usize, 1), backpressure.tracked_calls);
    try std.testing.expect(!host.group(24).?.hasReady());
    try std.testing.expect(host.group(25).?.hasReady());

    backpressure.denied_group = null;
    const second = try host.drainReady(16);
    try std.testing.expectEqual(@as(usize, 1), second.processed_groups);
    try std.testing.expect(second.processed_ready_steps > 0);
    try std.testing.expect(!host.group(25).?.hasReady());
}

test "multi raft drainReady processes multiple hosted groups" {
    var store_a = core.MemoryStorage.init(std.testing.allocator);
    defer store_a.deinit();
    var store_b = core.MemoryStorage.init(std.testing.allocator);
    defer store_b.deinit();

    var storage_recorder = StorageRecorder{ .alloc = std.testing.allocator };
    defer storage_recorder.deinit();
    try storage_recorder.registerStore(31, &store_a);
    try storage_recorder.registerStore(32, &store_b);

    var apply_recorder = ApplyRecorder{ .alloc = std.testing.allocator };
    var transport_recorder = TransportRecorder{ .alloc = std.testing.allocator };

    var host = runtime.MultiRaft.init(std.testing.allocator, .{}, .{
        .group_storage = storage_recorder.iface(),
        .state_machine = apply_recorder.iface(),
        .transport = transport_recorder.iface(),
    });
    defer host.deinit();

    try addSingleNodeGroup(&host, 31, &store_a, false);
    try addSingleNodeGroup(&host, 32, &store_b, false);
    try host.group(31).?.campaign();
    try host.group(32).?.campaign();

    {
        const ready_ids = try host.readyGroupIds(std.testing.allocator, 8);
        defer std.testing.allocator.free(ready_ids);
        try std.testing.expectEqual(@as(usize, 2), ready_ids.len);
    }

    try std.testing.expectEqual(@as(usize, 1), (try host.drainReady(1)).processed_ready_steps);

    {
        const ready_ids = try host.readyGroupIds(std.testing.allocator, 8);
        defer std.testing.allocator.free(ready_ids);
        try std.testing.expectEqual(@as(usize, 1), ready_ids.len);
    }

    try std.testing.expectEqual(@as(usize, 1), (try host.drainReady(8)).processed_ready_steps);
    try std.testing.expectEqual(@as(usize, 0), (try host.drainReady(8)).processed_ready_steps);

    try std.testing.expectEqual(core.types.StateRole.leader, host.group(31).?.status().soft.role);
    try std.testing.expectEqual(core.types.StateRole.leader, host.group(32).?.status().soft.role);
    try std.testing.expectEqual(@as(core.types.Index, 1), host.group(31).?.status().hard.commit_index);
    try std.testing.expectEqual(@as(core.types.Index, 1), host.group(32).?.status().hard.commit_index);

    try std.testing.expectEqual(@as(usize, 2), storage_recorder.persisted_entries);
    try std.testing.expectEqual(@as(usize, 2), apply_recorder.applied_entries);
    try std.testing.expectEqual(@as(usize, 0), transport_recorder.sent_messages);
    try std.testing.expectEqual(@as(core.types.Index, 1), store_a.hard_state.commit_index);
    try std.testing.expectEqual(@as(core.types.Index, 1), store_b.hard_state.commit_index);
}

test "multi raft snapshot throttle gates snapshot ready processing" {
    var store = core.MemoryStorage.init(std.testing.allocator);
    defer store.deinit();

    var storage_recorder = StorageRecorder{ .alloc = std.testing.allocator };
    defer storage_recorder.deinit();
    try storage_recorder.registerStore(41, &store);

    var apply_recorder = ApplyRecorder{ .alloc = std.testing.allocator };
    var transport_recorder = TransportRecorder{ .alloc = std.testing.allocator };
    var throttle = SnapshotThrottleRecorder{ .allow = false };

    var host = runtime.MultiRaft.init(std.testing.allocator, .{}, .{
        .group_storage = storage_recorder.iface(),
        .state_machine = apply_recorder.iface(),
        .transport = transport_recorder.iface(),
        .snapshot_throttle = throttle.iface(),
    });
    defer host.deinit();

    var peers = [_]core.types.NodeId{ 1, 2 };
    try host.addGroup(.{
        .group_id = 41,
        .local_node_id = 2,
        .raft_config = .{
            .id = 2,
            .group_id = 41,
            .peers = peers[0..],
            .election_tick = 10,
            .heartbeat_tick = 1,
            .pre_vote = false,
        },
        .storage = store.storage(),
    });

    try host.step(41, .{
        .msg_type = .snapshot,
        .from = 1,
        .to = 2,
        .term = 2,
        .snapshot = .{
            .metadata = .{
                .index = 11,
                .term = 11,
                .conf_state = .{
                    .voters = peers[0..],
                },
            },
            .data = &.{},
        },
    });

    try std.testing.expect(host.group(41).?.hasReady());
    try std.testing.expectEqual(false, try host.processReady(41));
    try std.testing.expect(host.group(41).?.hasReady());
    try std.testing.expectEqual(@as(usize, 1), throttle.begin_calls);
    try std.testing.expectEqual(@as(usize, 0), throttle.end_calls);
    try std.testing.expectEqual(@as(usize, 0), storage_recorder.persisted_snapshots);

    throttle.allow = true;
    try std.testing.expectEqual(true, try host.processReady(41));
    try std.testing.expectEqual(@as(usize, 2), throttle.begin_calls);
    try std.testing.expectEqual(@as(usize, 1), throttle.end_calls);
    try std.testing.expectEqual(@as(usize, 1), storage_recorder.persisted_snapshots);
    try std.testing.expectEqual(@as(usize, 1), transport_recorder.sent_messages);
    try std.testing.expectEqual(@as(core.types.Index, 11), store.snapshot_state.metadata.index);
}

test "multi raft drainReady batches outbound transport by peer" {
    var store_a = core.MemoryStorage.init(std.testing.allocator);
    defer store_a.deinit();
    var store_b = core.MemoryStorage.init(std.testing.allocator);
    defer store_b.deinit();

    var storage_recorder = StorageRecorder{ .alloc = std.testing.allocator };
    defer storage_recorder.deinit();
    try storage_recorder.registerStore(51, &store_a);
    try storage_recorder.registerStore(52, &store_b);

    var apply_recorder = ApplyRecorder{ .alloc = std.testing.allocator };
    var transport_recorder = TransportRecorder{ .alloc = std.testing.allocator };

    var host = runtime.MultiRaft.init(std.testing.allocator, .{}, .{
        .group_storage = storage_recorder.iface(),
        .state_machine = apply_recorder.iface(),
        .transport = transport_recorder.iface(),
    });
    defer host.deinit();

    var peers = [_]core.types.NodeId{ 1, 2 };
    try host.addGroup(.{
        .group_id = 51,
        .local_node_id = 1,
        .raft_config = .{
            .id = 1,
            .group_id = 51,
            .peers = peers[0..],
            .election_tick = 5,
            .heartbeat_tick = 1,
            .pre_vote = false,
        },
        .storage = store_a.storage(),
    });
    try host.addGroup(.{
        .group_id = 52,
        .local_node_id = 1,
        .raft_config = .{
            .id = 1,
            .group_id = 52,
            .peers = peers[0..],
            .election_tick = 5,
            .heartbeat_tick = 1,
            .pre_vote = false,
        },
        .storage = store_b.storage(),
    });

    try host.group(51).?.campaign();
    try host.group(52).?.campaign();

    try std.testing.expectEqual(@as(usize, 2), (try host.drainReady(8)).processed_ready_steps);
    try std.testing.expectEqual(@as(usize, 1), transport_recorder.peer_batch_calls);
    try std.testing.expectEqual(@as(usize, 1), transport_recorder.batched_peer_count);
    try std.testing.expectEqual(@as(usize, 2), transport_recorder.batched_group_count);
    try std.testing.expectEqual(@as(usize, 2), transport_recorder.sent_messages);
}

test "multi raft runRound ticks and drains work" {
    var store_a = core.MemoryStorage.init(std.testing.allocator);
    defer store_a.deinit();
    var store_b = core.MemoryStorage.init(std.testing.allocator);
    defer store_b.deinit();

    var storage_recorder = StorageRecorder{ .alloc = std.testing.allocator };
    defer storage_recorder.deinit();
    try storage_recorder.registerStore(61, &store_a);
    try storage_recorder.registerStore(62, &store_b);

    var apply_recorder = ApplyRecorder{ .alloc = std.testing.allocator };
    var transport_recorder = TransportRecorder{ .alloc = std.testing.allocator };

    var host = runtime.MultiRaft.init(std.testing.allocator, .{}, .{
        .group_storage = storage_recorder.iface(),
        .state_machine = apply_recorder.iface(),
        .transport = transport_recorder.iface(),
    });
    defer host.deinit();

    try addSingleNodeGroup(&host, 61, &store_a, false);
    try addSingleNodeGroup(&host, 62, &store_b, false);
    try host.group(61).?.campaign();
    try host.group(62).?.campaign();

    const round = try host.runRound(2, 8);
    try std.testing.expectEqual(@as(usize, 2), round.ticked_groups);
    try std.testing.expectEqual(@as(usize, 2), round.processed_groups);
    try std.testing.expectEqual(@as(u64, 1), round.virtual_round);
    try std.testing.expectEqual(@as(u64, 100), round.virtual_time_ms);
    try std.testing.expectEqual(@as(u64, 1), host.virtualRound());
    try std.testing.expectEqual(@as(u64, 100), host.virtualTimeMs());
    try std.testing.expectEqual(core.types.StateRole.leader, host.group(61).?.status().soft.role);
    try std.testing.expectEqual(core.types.StateRole.leader, host.group(62).?.status().soft.role);
    try std.testing.expectEqual(@as(usize, 2), apply_recorder.applied_entries);
}

test "multi raft compacts active applied log after retained entry window" {
    try checkAppliedLogWindow(.{
        .applied_log_retained_entries = 2,
        .applied_log_compaction_min_interval_entries = 1,
    });
}

test "multi raft compacts large applied batches before the entry interval" {
    // Four nine-byte payloads reach the high water mark. Two remain
    // after each snapshot. Eight proposals require repeated compaction.
    try checkAppliedLogWindow(.{ .applied_log_payload_high_water = 36 });
}

fn checkAppliedLogWindow(cfg: runtime.RuntimeConfig) !void {
    var store = core.MemoryStorage.init(std.testing.allocator);
    defer store.deinit();

    var storage_recorder = StorageRecorder{ .alloc = std.testing.allocator };
    defer storage_recorder.deinit();
    try storage_recorder.registerStore(63, &store);

    var apply_recorder = ApplyRecorder{ .alloc = std.testing.allocator, .materialize_artifact = true };

    var host = runtime.MultiRaft.init(std.testing.allocator, cfg, .{
        .group_storage = storage_recorder.iface(),
        .state_machine = apply_recorder.iface(),
    });
    defer host.deinit();

    try addSingleNodeGroup(&host, 63, &store, false);
    try host.group(63).?.campaign();
    try std.testing.expectEqual(@as(usize, 1), try drainGroup(&host, 63));

    var proposal_index: usize = 0;
    while (proposal_index < 8) : (proposal_index += 1) {
        const payload = try std.fmt.allocPrint(std.testing.allocator, "payload-{d}", .{proposal_index});
        defer std.testing.allocator.free(payload);
        try host.propose(63, payload);
        try std.testing.expectEqual(@as(usize, 1), try drainGroup(&host, 63));
        const n = proposal_index + 1;
        if (cfg.applied_log_payload_high_water != 0 and n >= 4 and n % 2 == 0) {
            const deadline = clock.monotonicNs() +| 5 * std.time.ns_per_s;
            while (host.group(63).?.raw_node.raft.log.firstIndex() < n and clock.monotonicNs() < deadline) {
                _ = try host.drainReady(0);
                sleepOneMillisecond();
            }
            try std.testing.expectEqual(n, host.group(63).?.raw_node.raft.log.firstIndex());
        }
    }

    const completion_deadline = clock.monotonicNs() +| 5 * std.time.ns_per_s;
    while (host.group(63).?.raw_node.raft.log.firstIndex() < 8 and clock.monotonicNs() < completion_deadline) {
        _ = try host.drainReady(0);
        sleepOneMillisecond();
    }

    const grp = host.group(63) orelse return error.UnknownGroup;
    try std.testing.expectEqual(@as(core.types.Index, 9), apply_recorder.last_applied_index);
    try std.testing.expect(host.metricsSnapshot().snapshot_compaction_completions > 0);
    try std.testing.expect(apply_recorder.snapshot_materializations.load(.monotonic) > 0);
    try std.testing.expectEqual(@as(core.types.Index, 8), grp.raw_node.raft.log.firstIndex());
    try std.testing.expectEqual(@as(core.types.Index, 8), try store.storage().firstIndex());
    try std.testing.expectEqual(@as(core.types.Term, 1), try store.storage().term(7));
    try std.testing.expectEqual(@as(core.types.Index, 9), grp.raw_node.raft.log.lastIndex());
}

test "multi raft applies an incoming snapshot before stale compaction maintenance" {
    var store = core.MemoryStorage.init(std.testing.allocator);
    defer store.deinit();

    var storage_recorder = StorageRecorder{ .alloc = std.testing.allocator };
    defer storage_recorder.deinit();
    try storage_recorder.registerStore(66, &store);
    var apply_recorder = ApplyRecorder{ .alloc = std.testing.allocator };

    var host = runtime.MultiRaft.init(std.testing.allocator, .{
        .applied_log_retained_entries = 1,
        .applied_log_compaction_min_interval_entries = 1,
    }, .{
        .group_storage = storage_recorder.iface(),
        .state_machine = apply_recorder.iface(),
    });
    defer host.deinit();

    var peers = [_]core.types.NodeId{ 1, 2 };
    try host.addGroup(.{
        .group_id = 66,
        .local_node_id = 2,
        .raft_config = .{
            .id = 2,
            .group_id = 66,
            .peers = peers[0..],
            .election_tick = 10,
            .heartbeat_tick = 1,
            .pre_vote = false,
        },
        .storage = store.storage(),
    });

    const incarnation = host.group_incarnations.get(66).?;
    try host.snapshot_candidates.put(std.testing.allocator, 66, .{
        .applied_index = 2,
        .incarnation = incarnation,
        .enqueue_sequence = 1,
        .conf_state = try (core.types.ConfState{ .voters = peers[0..] }).clone(std.testing.allocator),
    });
    try host.step(66, .{
        .msg_type = .snapshot,
        .from = 1,
        .to = 2,
        .term = 2,
        .snapshot = .{
            .metadata = .{
                .index = 11,
                .term = 2,
                .conf_state = .{ .voters = peers[0..] },
            },
            .data = @constCast("incoming-state"),
        },
    });

    try std.testing.expect(try host.processReady(66));
    try std.testing.expectEqual(@as(usize, 1), apply_recorder.apply_calls);
    try std.testing.expectEqual(@as(usize, 0), host.snapshot_candidates.count());
    try std.testing.expectEqual(@as(core.types.Index, 11), store.snapshot_state.metadata.index);
    try std.testing.expectEqualStrings("incoming-state", store.snapshot_state.data);
}

test "multi raft cancels and drops a snapshot from a retired group incarnation" {
    var old_store = core.MemoryStorage.init(std.testing.allocator);
    defer old_store.deinit();
    var replacement_store = core.MemoryStorage.init(std.testing.allocator);
    defer replacement_store.deinit();

    var storage_recorder = StorageRecorder{ .alloc = std.testing.allocator };
    defer storage_recorder.deinit();
    try storage_recorder.registerStore(64, &old_store);
    var apply_recorder = ApplyRecorder{
        .alloc = std.testing.allocator,
        .block_snapshot_materialization = true,
    };
    defer apply_recorder.release_snapshot_materialization.set(std.testing.io);

    var host = runtime.MultiRaft.init(std.testing.allocator, .{
        .applied_log_retained_entries = 1,
        .applied_log_compaction_min_interval_entries = 1,
    }, .{
        .group_storage = storage_recorder.iface(),
        .state_machine = apply_recorder.iface(),
    });
    defer host.deinit();

    try addSingleNodeGroup(&host, 64, &old_store, false);
    try host.group(64).?.campaign();
    try std.testing.expectEqual(@as(usize, 1), try drainGroup(&host, 64));
    try host.propose(64, "old-generation");
    try std.testing.expectEqual(@as(usize, 1), try drainGroup(&host, 64));

    const start_deadline = clock.monotonicNs() +| 5 * std.time.ns_per_s;
    while (!apply_recorder.snapshot_materialization_started.isSet() and clock.monotonicNs() < start_deadline) {
        sleepOneMillisecond();
    }
    try std.testing.expect(apply_recorder.snapshot_materialization_started.isSet());
    try std.testing.expect(host.removeGroup(64));
    try std.testing.expect(apply_recorder.release_snapshot_materialization.isSet());
    try storage_recorder.registerStore(64, &replacement_store);
    try addSingleNodeGroup(&host, 64, &replacement_store, false);

    const stale_deadline = clock.monotonicNs() +| 5 * std.time.ns_per_s;
    while (host.metricsSnapshot().snapshot_compaction_stale_drops == 0 and clock.monotonicNs() < stale_deadline) {
        _ = try host.drainReady(0);
        sleepOneMillisecond();
    }
    try std.testing.expectEqual(@as(usize, 1), host.metricsSnapshot().snapshot_compaction_stale_drops);
    try std.testing.expectEqual(@as(usize, 0), storage_recorder.persisted_snapshots);
}

test "multi raft discards an in-flight compaction after a learner joins" {
    var store = core.MemoryStorage.init(std.testing.allocator);
    defer store.deinit();
    var storage_recorder = StorageRecorder{ .alloc = std.testing.allocator };
    defer storage_recorder.deinit();
    try storage_recorder.registerStore(64, &store);
    var apply_recorder = ApplyRecorder{
        .alloc = std.testing.allocator,
        .block_snapshot_materialization = true,
    };

    var host = runtime.MultiRaft.init(std.testing.allocator, .{
        .applied_log_retained_entries = 1,
        .applied_log_compaction_min_interval_entries = 1,
    }, .{
        .group_storage = storage_recorder.iface(),
        .state_machine = apply_recorder.iface(),
    });
    defer host.deinit();
    defer apply_recorder.release_snapshot_materialization.set(std.testing.io);

    try addSingleNodeGroup(&host, 64, &store, false);
    const grp = host.group(64).?;
    try grp.campaign();
    _ = try drainGroup(&host, 64);
    try host.propose(64, "before-learner");
    _ = try drainGroup(&host, 64);

    const start_deadline = clock.monotonicNs() +| 5 * std.time.ns_per_s;
    while (!apply_recorder.snapshot_materialization_started.isSet() and clock.monotonicNs() < start_deadline) {
        sleepOneMillisecond();
    }
    try std.testing.expect(apply_recorder.snapshot_materialization_started.isSet());

    try grp.proposeConfChange(.{ .change_type = .add_learner_node, .node_id = 2 });
    _ = try drainGroup(&host, 64);
    try std.testing.expectEqualSlices(core.types.NodeId, &.{2}, grp.status().conf_state.learners);
    apply_recorder.release_snapshot_materialization.set(std.testing.io);

    const stale_deadline = clock.monotonicNs() +| 5 * std.time.ns_per_s;
    while (host.metricsSnapshot().snapshot_compaction_stale_drops == 0 and clock.monotonicNs() < stale_deadline) {
        _ = try host.drainReady(0);
        sleepOneMillisecond();
    }
    try std.testing.expectEqual(@as(usize, 1), host.metricsSnapshot().snapshot_compaction_stale_drops);
    try std.testing.expectEqual(@as(usize, 1), host.metricsSnapshot().snapshot_compaction_requests);
    try std.testing.expectEqual(@as(core.types.Index, 1), try store.storage().firstIndex());

    try grp.proposeConfChange(.{ .change_type = .remove_node, .node_id = 2 });
    _ = try drainGroup(&host, 64);
    const completion_deadline = clock.monotonicNs() +| 5 * std.time.ns_per_s;
    while (host.metricsSnapshot().snapshot_compaction_completions == 0 and clock.monotonicNs() < completion_deadline) {
        _ = try host.drainReady(0);
        sleepOneMillisecond();
    }
    try std.testing.expectEqual(@as(usize, 1), host.metricsSnapshot().snapshot_compaction_completions);
    try std.testing.expectEqual(@as(core.types.Index, 4), try store.storage().firstIndex());
    try std.testing.expectEqualSlices(core.types.NodeId, &.{1}, store.snapshot_state.metadata.conf_state.voters);
    try std.testing.expectEqual(@as(usize, 0), store.snapshot_state.metadata.conf_state.learners.len);
}

test "multi raft retries a failed snapshot build without requiring another write" {
    var store = core.MemoryStorage.init(std.testing.allocator);
    defer store.deinit();
    var storage_recorder = StorageRecorder{ .alloc = std.testing.allocator };
    defer storage_recorder.deinit();
    try storage_recorder.registerStore(65, &store);
    var apply_recorder = ApplyRecorder{ .alloc = std.testing.allocator };
    apply_recorder.snapshot_failures_remaining.store(1, .release);

    var host = runtime.MultiRaft.init(std.testing.allocator, .{
        .applied_log_retained_entries = 1,
        .applied_log_compaction_min_interval_entries = 1,
    }, .{
        .group_storage = storage_recorder.iface(),
        .state_machine = apply_recorder.iface(),
    });
    defer host.deinit();

    try addSingleNodeGroup(&host, 65, &store, false);
    try host.group(65).?.campaign();
    try std.testing.expectEqual(@as(usize, 1), try drainGroup(&host, 65));
    try host.propose(65, "compact-after-failure");
    try std.testing.expectEqual(@as(usize, 1), try drainGroup(&host, 65));

    var attempts: usize = 0;
    while (host.metricsSnapshot().snapshot_compaction_completions == 0 and attempts < 5_000) : (attempts += 1) {
        _ = try host.drainReady(0);
        sleepOneMillisecond();
    }
    const metrics = host.metricsSnapshot();
    try std.testing.expectEqual(@as(usize, 1), metrics.snapshot_compaction_failures);
    try std.testing.expect(metrics.snapshot_compaction_retries >= 1);
    try std.testing.expectEqual(@as(usize, 1), metrics.snapshot_compaction_completions);
    try std.testing.expectEqual(1, apply_recorder.published_compactions);
    try std.testing.expectEqual(65, apply_recorder.last_compacted_group);
    try std.testing.expectEqual(1, apply_recorder.last_compact_index);
    try std.testing.expectEqual(2, apply_recorder.last_snapshot_index);
}

test "multi raft does not replay apply when snapshot preparation is deferred" {
    var store = core.MemoryStorage.init(std.testing.allocator);
    defer store.deinit();
    var storage_recorder = StorageRecorder{ .alloc = std.testing.allocator };
    defer storage_recorder.deinit();
    try storage_recorder.registerStore(67, &store);
    var apply_recorder = ApplyRecorder{
        .alloc = std.testing.allocator,
        .snapshot_prepare_failures_remaining = 1,
    };

    var host = runtime.MultiRaft.init(std.testing.allocator, .{
        .applied_log_retained_entries = 1,
        .applied_log_compaction_min_interval_entries = 1,
    }, .{
        .group_storage = storage_recorder.iface(),
        .state_machine = apply_recorder.iface(),
    });
    defer host.deinit();

    try addSingleNodeGroup(&host, 67, &store, false);
    try host.group(67).?.campaign();
    try std.testing.expectEqual(@as(usize, 1), try drainGroup(&host, 67));
    try host.propose(67, "apply-once");
    try std.testing.expectEqual(@as(usize, 1), try drainGroup(&host, 67));

    try std.testing.expectEqual(@as(usize, 2), apply_recorder.apply_calls);
    try std.testing.expectEqual(@as(usize, 2), apply_recorder.applied_entries);
    try std.testing.expectEqual(@as(core.types.Index, 2), apply_recorder.last_applied_index);
    try std.testing.expectEqual(@as(usize, 1), host.metricsSnapshot().snapshot_compaction_failures);
    try std.testing.expectEqual(@as(usize, 1), host.metricsSnapshot().snapshot_compaction_retries);

    _ = try host.drainReady(0);
    try std.testing.expectEqual(@as(usize, 2), apply_recorder.apply_calls);
}

test "multi raft yields a repeatedly failing snapshot publish to queued groups" {
    var failing_store = core.MemoryStorage.init(std.testing.allocator);
    defer failing_store.deinit();
    var waiting_store = core.MemoryStorage.init(std.testing.allocator);
    defer waiting_store.deinit();
    var storage_recorder = StorageRecorder{
        .alloc = std.testing.allocator,
        .compact_failures_remaining = 5,
        .compact_failure_group = 68,
    };
    defer storage_recorder.deinit();
    try storage_recorder.registerStore(68, &failing_store);
    try storage_recorder.registerStore(69, &waiting_store);
    var apply_recorder = ApplyRecorder{ .alloc = std.testing.allocator };

    var host = runtime.MultiRaft.init(std.testing.allocator, .{
        .applied_log_retained_entries = 1,
        .applied_log_compaction_min_interval_entries = 1,
    }, .{
        .group_storage = storage_recorder.iface(),
        .state_machine = apply_recorder.iface(),
    });
    defer host.deinit();

    try addSingleNodeGroup(&host, 68, &failing_store, false);
    try addSingleNodeGroup(&host, 69, &waiting_store, false);
    try host.group(68).?.campaign();
    try host.group(69).?.campaign();
    try std.testing.expectEqual(@as(usize, 1), try drainGroup(&host, 68));
    try std.testing.expectEqual(@as(usize, 1), try drainGroup(&host, 69));
    try host.propose(68, "publish-fails");
    try std.testing.expectEqual(@as(usize, 1), try drainGroup(&host, 68));
    try host.propose(69, "must-not-starve");
    try std.testing.expectEqual(@as(usize, 1), try drainGroup(&host, 69));

    var attempts: usize = 0;
    while (host.metricsSnapshot().snapshot_compaction_completions < 2 and attempts < 5_000) : (attempts += 1) {
        _ = try host.drainReady(0);
        sleepOneMillisecond();
    }
    try std.testing.expectEqual(@as(usize, 2), host.metricsSnapshot().snapshot_compaction_completions);
    try std.testing.expectEqual(@as(core.types.GroupId, 69), storage_recorder.compacted_groups[0]);
    try std.testing.expectEqual(@as(core.types.GroupId, 68), storage_recorder.compacted_groups[1]);
}

test "multi raft shutdown cancels a blocked snapshot materialization" {
    var store = core.MemoryStorage.init(std.testing.allocator);
    defer store.deinit();
    var storage_recorder = StorageRecorder{ .alloc = std.testing.allocator };
    defer storage_recorder.deinit();
    try storage_recorder.registerStore(70, &store);
    var apply_recorder = ApplyRecorder{
        .alloc = std.testing.allocator,
        .block_snapshot_materialization = true,
    };

    var host = runtime.MultiRaft.init(std.testing.allocator, .{
        .applied_log_retained_entries = 1,
        .applied_log_compaction_min_interval_entries = 1,
    }, .{
        .group_storage = storage_recorder.iface(),
        .state_machine = apply_recorder.iface(),
    });
    var host_live = true;
    defer if (host_live) host.deinit();

    try addSingleNodeGroup(&host, 70, &store, false);
    try host.group(70).?.campaign();
    try std.testing.expectEqual(@as(usize, 1), try drainGroup(&host, 70));
    try host.propose(70, "blocked-build");
    try std.testing.expectEqual(@as(usize, 1), try drainGroup(&host, 70));

    const start_deadline = clock.monotonicNs() +| 5 * std.time.ns_per_s;
    while (!apply_recorder.snapshot_materialization_started.isSet() and clock.monotonicNs() < start_deadline) {
        sleepOneMillisecond();
    }
    try std.testing.expect(apply_recorder.snapshot_materialization_started.isSet());

    host.deinit();
    host_live = false;
    try std.testing.expect(apply_recorder.release_snapshot_materialization.isSet());
}

test "multi raft snapshot scheduling is fair when a hot group requeues" {
    try checkSnapshotFairness(false);
}

test "multi raft paused snapshot owner releases the publication slot and resumes its newest candidate" {
    try checkSnapshotFairness(true);
}

fn checkSnapshotFairness(pause: bool) !void {
    var hot_store = core.MemoryStorage.init(std.testing.allocator);
    defer hot_store.deinit();
    var cold_store = core.MemoryStorage.init(std.testing.allocator);
    defer cold_store.deinit();
    var storage_recorder = StorageRecorder{ .alloc = std.testing.allocator };
    defer storage_recorder.deinit();
    try storage_recorder.registerStore(66, &hot_store);
    try storage_recorder.registerStore(67, &cold_store);
    var apply_recorder = ApplyRecorder{
        .alloc = std.testing.allocator,
        .block_snapshot_materialization = true,
    };
    defer apply_recorder.release_snapshot_materialization.set(std.testing.io);

    var host = runtime.MultiRaft.init(std.testing.allocator, .{
        .applied_log_retained_entries = 1,
        .applied_log_compaction_min_interval_entries = 1,
    }, .{
        .group_storage = storage_recorder.iface(),
        .state_machine = apply_recorder.iface(),
    });
    defer host.deinit();

    try addSingleNodeGroup(&host, 66, &hot_store, false);
    try addSingleNodeGroup(&host, 67, &cold_store, false);
    try host.group(66).?.campaign();
    try host.group(67).?.campaign();
    try std.testing.expectEqual(@as(usize, 1), try drainGroup(&host, 66));
    try std.testing.expectEqual(@as(usize, 1), try drainGroup(&host, 67));
    try host.propose(66, "hot-0");
    try std.testing.expectEqual(@as(usize, 1), try drainGroup(&host, 66));

    const start_deadline = clock.monotonicNs() +| 5 * std.time.ns_per_s;
    while (!apply_recorder.snapshot_materialization_started.isSet() and clock.monotonicNs() < start_deadline) {
        sleepOneMillisecond();
    }
    try std.testing.expect(apply_recorder.snapshot_materialization_started.isSet());
    try host.propose(67, "cold");
    try std.testing.expectEqual(@as(usize, 1), try drainGroup(&host, 67));
    for (1..5) |i| {
        var payload: [16]u8 = undefined;
        try host.propose(66, try std.fmt.bufPrint(&payload, "hot-{d}", .{i}));
        try std.testing.expectEqual(@as(usize, 1), try drainGroup(&host, 66));
    }

    if (pause) try host.quiesceGroup(66);
    apply_recorder.release_snapshot_materialization.set(std.testing.io);
    if (pause) {
        const deadline = clock.monotonicNs() +| 5 * std.time.ns_per_s;
        while (try cold_store.storage().firstIndex() == 1 and clock.monotonicNs() < deadline) {
            _ = try host.drainReady(0);
            sleepOneMillisecond();
        }
        try std.testing.expectEqual(@as(u64, 2), try cold_store.storage().firstIndex());
        try std.testing.expectEqual(@as(u64, 1), try hot_store.storage().firstIndex());
        try std.testing.expectEqual(@as(usize, 2), apply_recorder.snapshot_materializations.load(.acquire));
        try host.resumeGroup(66);
    }
    const completion_deadline = clock.monotonicNs() +| 5 * std.time.ns_per_s;
    while (apply_recorder.snapshot_materializations.load(.acquire) < 3 and clock.monotonicNs() < completion_deadline) {
        _ = try host.drainReady(0);
        sleepOneMillisecond();
    }
    try std.testing.expect(apply_recorder.snapshot_materializations.load(.acquire) >= 3);
    try std.testing.expectEqual(@as(core.types.GroupId, 66), apply_recorder.materialized_groups[0].load(.acquire));
    try std.testing.expectEqual(@as(core.types.GroupId, 67), apply_recorder.materialized_groups[1].load(.acquire));
    if (pause) {
        while (try hot_store.storage().firstIndex() == 1 and clock.monotonicNs() < completion_deadline) {
            _ = try host.drainReady(0);
            sleepOneMillisecond();
        }
        try std.testing.expectEqual(@as(u64, 6), try hot_store.storage().firstIndex());
    }
}

test "multi raft quiescing skips host round and drain fairness" {
    var store_a = core.MemoryStorage.init(std.testing.allocator);
    defer store_a.deinit();
    var store_b = core.MemoryStorage.init(std.testing.allocator);
    defer store_b.deinit();

    var storage_recorder = StorageRecorder{ .alloc = std.testing.allocator };
    defer storage_recorder.deinit();
    try storage_recorder.registerStore(71, &store_a);
    try storage_recorder.registerStore(72, &store_b);

    var apply_recorder = ApplyRecorder{ .alloc = std.testing.allocator };
    var transport_recorder = TransportRecorder{ .alloc = std.testing.allocator };

    var host = runtime.MultiRaft.init(std.testing.allocator, .{}, .{
        .group_storage = storage_recorder.iface(),
        .state_machine = apply_recorder.iface(),
        .transport = transport_recorder.iface(),
    });
    defer host.deinit();

    try addSingleNodeGroup(&host, 71, &store_a, false);
    try addSingleNodeGroup(&host, 72, &store_b, false);
    try host.group(71).?.campaign();
    try host.group(72).?.campaign();
    try host.quiesceGroup(71);

    const round = try host.runRound(8, 8);
    try std.testing.expectEqual(@as(usize, 1), round.ticked_groups);
    try std.testing.expectEqual(@as(usize, 1), round.processed_groups);
    try std.testing.expect(host.group(71).?.hasReady());
    try std.testing.expect(!host.group(72).?.hasReady());

    try host.resumeGroup(71);
    try std.testing.expectEqual(@as(usize, 1), (try host.drainReady(8)).processed_ready_steps);
    try std.testing.expect(!host.group(71).?.hasReady());
}

test "runtime control plane commands drive lifecycle" {
    var store = core.MemoryStorage.init(std.testing.allocator);
    defer store.deinit();

    var host = runtime.MultiRaft.init(std.testing.allocator, .{}, .{});
    defer host.deinit();

    var peers = [_]core.types.NodeId{1};
    try runtime.control_plane.apply(&host, .{
        .add_group = .{
            .group_id = 81,
            .local_node_id = 1,
            .raft_config = .{
                .id = 1,
                .group_id = 81,
                .peers = peers[0..],
                .election_tick = 5,
                .heartbeat_tick = 1,
                .pre_vote = false,
            },
            .storage = store.storage(),
        },
    });

    try std.testing.expect(host.group(81) != null);
    try runtime.control_plane.apply(&host, .{ .quiesce_group = 81 });
    try std.testing.expect(host.isGroupQuiesced(81));
    try runtime.control_plane.apply(&host, .{ .resume_group = 81 });
    try std.testing.expect(!host.isGroupQuiesced(81));
    try runtime.control_plane.apply(&host, .{ .campaign_group = 81 });
    try std.testing.expect(host.group(81).?.hasReady());
    try runtime.control_plane.apply(&host, .{ .remove_group = 81 });
    try std.testing.expect(host.group(81) == null);
}

test "multi raft uses disk batcher and apply queue across a host round" {
    var store_a = core.MemoryStorage.init(std.testing.allocator);
    defer store_a.deinit();
    var store_b = core.MemoryStorage.init(std.testing.allocator);
    defer store_b.deinit();

    var disk_batcher = DiskBatcherRecorder{ .alloc = std.testing.allocator };
    defer disk_batcher.deinit();
    try disk_batcher.registerStore(91, &store_a);
    try disk_batcher.registerStore(92, &store_b);

    var apply_queue = ApplyQueueRecorder{};
    var transport_recorder = TransportRecorder{ .alloc = std.testing.allocator };

    var host = runtime.MultiRaft.init(std.testing.allocator, .{}, .{
        .disk_batcher = disk_batcher.iface(),
        .apply_queue = apply_queue.iface(),
        .transport = transport_recorder.iface(),
    });
    defer host.deinit();

    try addSingleNodeGroup(&host, 91, &store_a, false);
    try addSingleNodeGroup(&host, 92, &store_b, false);
    try host.group(91).?.campaign();
    try host.group(92).?.campaign();

    const round = try host.runRound(2, 8);
    try std.testing.expectEqual(@as(usize, 2), round.processed_groups);
    try std.testing.expectEqual(@as(usize, 1), disk_batcher.begin_calls);
    try std.testing.expectEqual(@as(usize, 1), disk_batcher.finish_calls);
    try std.testing.expectEqual(@as(usize, 2), disk_batcher.persist_calls);
    try std.testing.expectEqual(@as(usize, 2), disk_batcher.persisted_entries);
    try std.testing.expectEqual(@as(usize, 2), apply_queue.enqueue_calls);
    try std.testing.expectEqual(@as(usize, 1), apply_queue.drain_calls);
    try std.testing.expectEqual(@as(usize, 2), apply_queue.applied_entries);

    const metrics = host.metricsSnapshot();
    try std.testing.expectEqual(@as(usize, 2), metrics.group_count);
    try std.testing.expectEqual(@as(usize, 0), metrics.quiesced_group_count);
    try std.testing.expectEqual(@as(usize, 1), metrics.rounds);
    try std.testing.expectEqual(@as(u64, 1), metrics.virtual_round);
    try std.testing.expectEqual(@as(u64, 100), metrics.virtual_time_ms);
    try std.testing.expectEqual(@as(usize, 2), metrics.ticked_groups);
    try std.testing.expectEqual(@as(usize, 2), metrics.processed_groups);
    try std.testing.expectEqual(@as(usize, 1), metrics.persist_batches);
    try std.testing.expectEqual(@as(usize, 1), metrics.apply_queue_drains);
}

test "multi raft retires a successful apply prefix before retrying a failed suffix" {
    for ([_]bool{ false, true }) |use_apply_queue| {
        var store_a = core.MemoryStorage.init(std.testing.allocator);
        defer store_a.deinit();
        var store_b = core.MemoryStorage.init(std.testing.allocator);
        defer store_b.deinit();

        var storage_recorder = StorageRecorder{ .alloc = std.testing.allocator };
        defer storage_recorder.deinit();
        try storage_recorder.registerStore(171, &store_a);
        try storage_recorder.registerStore(172, &store_b);

        var apply_recorder = PartialApplyRecorder{};
        var apply_worker = runtime.QueuedApplyWorker.init(std.testing.allocator, apply_recorder.iface());
        defer apply_worker.deinit();
        var hooks = runtime.RuntimeHooks{
            .group_storage = storage_recorder.iface(),
            .state_machine = apply_recorder.iface(),
        };
        if (use_apply_queue) hooks.apply_queue = apply_worker.queue();

        var host = runtime.MultiRaft.init(std.testing.allocator, .{}, hooks);
        defer host.deinit();
        try addSingleNodeGroup(&host, 171, &store_a, false);
        try addSingleNodeGroup(&host, 172, &store_b, false);
        try host.group(171).?.campaign();
        try host.group(172).?.campaign();

        try std.testing.expectError(error.InjectedApplyFailure, host.drainReady(8));
        try std.testing.expectEqual(@as(usize, 1), apply_recorder.successful_by_group[171] + apply_recorder.successful_by_group[172]);

        try std.testing.expectEqual(@as(usize, 0), (try host.drainReady(0)).processed_ready_steps);
        try std.testing.expectEqual(@as(usize, 3), apply_recorder.attempts);
        try std.testing.expectEqual(@as(usize, 1), apply_recorder.successful_by_group[171]);
        try std.testing.expectEqual(@as(usize, 1), apply_recorder.successful_by_group[172]);
    }
}

test "multi raft skips persistence for message-only ready" {
    var store = core.MemoryStorage.init(std.testing.allocator);
    defer store.deinit();

    var storage_recorder = StorageRecorder{ .alloc = std.testing.allocator };
    defer storage_recorder.deinit();
    try storage_recorder.registerStore(155, &store);

    var transport_recorder = TransportRecorder{ .alloc = std.testing.allocator };
    var host = runtime.MultiRaft.init(std.testing.allocator, .{}, .{
        .group_storage = storage_recorder.iface(),
        .transport = transport_recorder.iface(),
    });
    defer host.deinit();

    var peers = [_]core.types.NodeId{ 1, 2 };
    try host.addGroup(.{
        .group_id = 155,
        .local_node_id = 1,
        .raft_config = .{
            .id = 1,
            .group_id = 155,
            .peers = peers[0..],
            .election_tick = 5,
            .heartbeat_tick = 1,
            .pre_vote = false,
        },
        .storage = store.storage(),
    });

    try host.group(155).?.campaign();
    _ = try drainGroup(&host, 155);
    try host.step(155, .{
        .msg_type = .request_vote_response,
        .from = 2,
        .to = 1,
        .term = 1,
    });
    _ = try drainGroup(&host, 155);
    try std.testing.expectEqual(core.types.StateRole.leader, host.group(155).?.status().soft.role);

    const persisted_before_heartbeat = storage_recorder.persist_calls;
    transport_recorder.send_calls = 0;
    transport_recorder.peer_batch_calls = 0;
    transport_recorder.sent_messages = 0;
    transport_recorder.batched_peer_count = 0;
    transport_recorder.batched_group_count = 0;

    const round = try host.runRound(1, 1);
    try std.testing.expectEqual(@as(usize, 1), round.processed_groups);
    try std.testing.expect(transport_recorder.sent_messages > 0);
    try std.testing.expectEqual(persisted_before_heartbeat, storage_recorder.persist_calls);
    try std.testing.expect(round.slowest_ready_group.persist_ready_detail.skipped_no_durable_state);
    try std.testing.expect(!round.slowest_ready_group.persist_ready_detail.used_group_storage);
    try std.testing.expect(!round.slowest_ready_group.persist_ready_detail.used_batch);
}

test "multi raft metrics track quiesced groups and throttle denials" {
    var store = core.MemoryStorage.init(std.testing.allocator);
    defer store.deinit();

    var storage_recorder = StorageRecorder{ .alloc = std.testing.allocator };
    defer storage_recorder.deinit();
    try storage_recorder.registerStore(93, &store);

    var throttle = SnapshotThrottleRecorder{ .allow = false };
    var host = runtime.MultiRaft.init(std.testing.allocator, .{}, .{
        .group_storage = storage_recorder.iface(),
        .snapshot_throttle = throttle.iface(),
    });
    defer host.deinit();

    var peers = [_]core.types.NodeId{ 1, 2 };
    try host.addGroup(.{
        .group_id = 93,
        .local_node_id = 2,
        .raft_config = .{
            .id = 2,
            .group_id = 93,
            .peers = peers[0..],
            .election_tick = 10,
            .heartbeat_tick = 1,
            .pre_vote = false,
        },
        .storage = store.storage(),
    });
    try host.quiesceGroup(93);
    try std.testing.expectEqual(@as(usize, 1), host.metricsSnapshot().quiesced_group_count);
    try host.resumeGroup(93);

    try host.step(93, .{
        .msg_type = .snapshot,
        .from = 1,
        .to = 2,
        .term = 2,
        .snapshot = .{
            .metadata = .{
                .index = 11,
                .term = 11,
                .conf_state = .{
                    .voters = peers[0..],
                },
            },
            .data = &.{},
        },
    });

    try std.testing.expectEqual(false, try host.processReady(93));
    try std.testing.expectEqual(@as(usize, 1), host.metricsSnapshot().snapshot_throttle_denials);
}

test "multi raft routes outbound snapshots through snapshot transport" {
    var store = core.MemoryStorage.init(std.testing.allocator);
    defer store.deinit();

    var voters = [_]core.types.NodeId{ 1, 2 };
    try store.applySnapshot(.{
        .metadata = .{
            .index = 11,
            .term = 11,
            .conf_state = .{
                .voters = voters[0..],
            },
        },
        .data = &.{},
    });
    store.setHardState(.{
        .current_term = 11,
        .commit_index = 11,
    });

    var storage_recorder = StorageRecorder{ .alloc = std.testing.allocator };
    defer storage_recorder.deinit();
    try storage_recorder.registerStore(94, &store);

    var transport_recorder = TransportRecorder{ .alloc = std.testing.allocator };
    var snapshot_transport = SnapshotTransportRecorder{ .deferrals_remaining = 1 };

    var host = runtime.MultiRaft.init(std.testing.allocator, .{
        .snapshot_transport_completion_timeout_ms = 0,
    }, .{
        .group_storage = storage_recorder.iface(),
        .transport = transport_recorder.iface(),
        .snapshot_transport = snapshot_transport.iface(),
    });
    defer host.deinit();

    try host.addGroup(.{
        .group_id = 94,
        .local_node_id = 1,
        .raft_config = .{
            .id = 1,
            .group_id = 94,
            .peers = voters[0..],
            .election_tick = 10,
            .heartbeat_tick = 1,
            .pre_vote = false,
        },
        .storage = store.storage(),
    });

    try host.campaignGroup(94);
    try host.step(94, .{
        .msg_type = .request_vote_response,
        .from = 2,
        .to = 1,
        .term = 12,
    });
    _ = try host.processReady(94);
    transport_recorder.sent_messages = 0;
    transport_recorder.send_calls = 0;
    transport_recorder.peer_batch_calls = 0;
    transport_recorder.batched_peer_count = 0;
    transport_recorder.batched_group_count = 0;
    snapshot_transport.submit_calls = 0;
    snapshot_transport.send_calls = 0;
    snapshot_transport.deferrals_remaining = 1;

    const grp = host.group(94).?;
    grp.raw_node.raft.progress[1] = .{
        .match_index = 0,
        .next_index = 1,
        .state = .probe,
        .probe_sent = false,
        .recent_active = true,
    };

    try host.step(94, .{
        .msg_type = .append_entries_response,
        .from = 2,
        .to = 1,
        .term = 12,
        .log_index = 0,
        .reject = true,
        .reject_hint = 0,
    });

    try std.testing.expectEqual(true, try host.processReady(94));
    try std.testing.expectEqual(@as(usize, 0), snapshot_transport.send_calls);
    try std.testing.expectEqual(@as(usize, 1), host.metricsSnapshot().pending_outbound_messages);
    try std.testing.expectEqual(@as(usize, 1), host.metricsSnapshot().transport_snapshot_submission_deferrals);

    // A normal capacity wake-up/next runtime turn retries the retained entry;
    // Raft does not need to regenerate the snapshot Ready.
    try std.testing.expectEqual(false, try host.processReady(94));
    try std.testing.expectEqual(@as(usize, 1), snapshot_transport.send_calls);
    try std.testing.expectEqual(@as(usize, 2), snapshot_transport.submit_calls);
    try std.testing.expectEqual(@as(core.types.GroupId, 94), snapshot_transport.last_group_id);
    try std.testing.expect(snapshot_transport.last_incarnation != 0);
    try std.testing.expectEqual(@as(core.types.NodeId, 2), snapshot_transport.last_to);
    try std.testing.expectEqual(@as(usize, 0), transport_recorder.sent_messages);
    try std.testing.expectEqual(@as(usize, 1), host.metricsSnapshot().transport_snapshot_sends);
    try std.testing.expectEqual(@as(usize, 0), host.metricsSnapshot().pending_outbound_messages);

    // An accepted asynchronous attempt is a bounded lease. A transport that
    // never completes it is cancelled by exact identity and Raft is released
    // to generate a fresh attempt instead of hanging in snapshot state.
    snapshot_transport.deferrals_remaining = std.math.maxInt(usize);
    _ = try host.processReady(94);
    try std.testing.expectEqual(@as(usize, 1), snapshot_transport.cancellations);
    const cancelled = snapshot_transport.last_cancelled.?;
    try std.testing.expectEqual(@as(core.types.GroupId, 94), cancelled.group_id);
    try std.testing.expectEqual(snapshot_transport.last_incarnation, cancelled.incarnation);
    try std.testing.expectEqual(@as(core.types.NodeId, 2), cancelled.to);
    try std.testing.expectEqual(@as(core.types.Index, 11), cancelled.snapshot_index);
    const metrics = host.metricsSnapshot();
    try std.testing.expectEqual(@as(usize, 1), metrics.transport_snapshot_completion_timeouts);
    try std.testing.expectEqual(@as(usize, 1), metrics.transport_snapshot_cancellations);
    try std.testing.expectEqual(@as(usize, 0), metrics.transport_snapshot_owned_attempts);
}

test "multi raft fetches snapshot through snapshot transport and steps it into the group" {
    var store = core.MemoryStorage.init(std.testing.allocator);
    defer store.deinit();

    var storage_recorder = StorageRecorder{ .alloc = std.testing.allocator };
    defer storage_recorder.deinit();
    try storage_recorder.registerStore(95, &store);

    var transport_recorder = TransportRecorder{ .alloc = std.testing.allocator };

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const root_dir = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/snapshots", .{tmp.sub_path});
    defer std.testing.allocator.free(root_dir);
    var snapshot_transport = try runtime.LocalSnapshotTransport.init(std.testing.allocator, root_dir);
    defer snapshot_transport.deinit();

    var voters = [_]core.types.NodeId{ 1, 2 };
    const snapshot_bytes = try std.testing.allocator.dupe(u8, "runtime-snapshot");
    defer std.testing.allocator.free(snapshot_bytes);
    try snapshot_transport.transport().sendSnapshot(.{
        .group_id = 95,
        .to = 2,
        .term = 4,
        .snapshot = .{
            .metadata = .{
                .index = 11,
                .term = 11,
                .conf_state = .{
                    .voters = voters[0..],
                },
            },
            .data = snapshot_bytes,
        },
        .locator = .{ .snapshot_id = "runtime-fetch" },
    });

    var host = runtime.MultiRaft.init(std.testing.allocator, .{}, .{
        .group_storage = storage_recorder.iface(),
        .transport = transport_recorder.iface(),
        .snapshot_transport = snapshot_transport.transport(),
    });
    defer host.deinit();

    try host.addGroup(.{
        .group_id = 95,
        .local_node_id = 2,
        .raft_config = .{
            .id = 2,
            .group_id = 95,
            .peers = voters[0..],
            .election_tick = 10,
            .heartbeat_tick = 1,
            .pre_vote = false,
        },
        .storage = store.storage(),
    });

    try runtime.control_plane.apply(&host, .{
        .fetch_snapshot = .{
            .group_id = 95,
            .from = 1,
            .term = 4,
            .locator = .{ .snapshot_id = "runtime-fetch" },
        },
    });

    try std.testing.expect(host.group(95).?.hasReady());
    try std.testing.expectEqual(true, try host.processReady(95));
    try std.testing.expectEqual(@as(core.types.Index, 11), store.snapshot_state.metadata.index);
    try std.testing.expectEqualStrings("runtime-snapshot", store.snapshot_state.data);
    try std.testing.expectEqual(@as(usize, 1), transport_recorder.sent_messages);
    try std.testing.expectEqual(@as(usize, 1), host.metricsSnapshot().transport_message_sends);
}

test "multi raft ensureReplica creates persisted replica and can remove it" {
    var store = core.MemoryStorage.init(std.testing.allocator);
    defer store.deinit();
    store.setHardState(.{
        .current_term = 3,
        .commit_index = 2,
    });

    var catalog = runtime.MemoryReplicaCatalog.init(std.testing.allocator);
    defer catalog.deinit();
    var host = runtime.MultiRaft.init(std.testing.allocator, .{}, .{
        .replica_catalog = catalog.catalog(),
    });
    defer host.deinit();

    var peers = [_]core.types.NodeId{1};
    const result = try host.ensureReplica(.{
        .group = .{
            .group_id = 131,
            .local_node_id = 1,
            .raft_config = .{
                .id = 1,
                .group_id = 131,
                .peers = peers[0..],
                .election_tick = 5,
                .heartbeat_tick = 1,
                .pre_vote = false,
            },
            .storage = store.storage(),
        },
        .bootstrap = .persisted,
    });
    try std.testing.expect(result.created);
    try std.testing.expectEqual(@as(core.types.Index, 2), host.group(131).?.status().hard.commit_index);

    var mismatched_peers = [_]core.types.NodeId{2};
    try std.testing.expectError(error.LocalNodeIdMismatch, host.ensureReplica(.{
        .group = .{
            .group_id = 131,
            .local_node_id = 2,
            .raft_config = .{
                .id = 2,
                .group_id = 131,
                .peers = mismatched_peers[0..],
            },
            .storage = store.storage(),
        },
        .bootstrap = .persisted,
    }));
    const persisted = try catalog.catalog().listReplicas(std.testing.allocator);
    defer {
        for (persisted) |*persisted_record| persisted_record.deinit(std.testing.allocator);
        std.testing.allocator.free(persisted);
    }
    try std.testing.expectEqual(@as(usize, 1), persisted.len);
    try std.testing.expectEqual(@as(core.types.NodeId, 1), persisted[0].local_node_id);

    try host.removeReplica(131);
    try std.testing.expect(host.group(131) == null);
}

test "multi raft ensureReplica can fetch snapshot bootstrap" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const root_dir = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/snapshots", .{tmp.sub_path});
    defer std.testing.allocator.free(root_dir);
    var snapshot_transport = try runtime.LocalSnapshotTransport.init(std.testing.allocator, root_dir);
    defer snapshot_transport.deinit();

    var voters = [_]core.types.NodeId{ 1, 2 };
    const snapshot_bytes = try std.testing.allocator.dupe(u8, "ensure-snapshot");
    defer std.testing.allocator.free(snapshot_bytes);
    try snapshot_transport.transport().sendSnapshot(.{
        .group_id = 132,
        .to = 2,
        .term = 6,
        .snapshot = .{
            .metadata = .{
                .index = 15,
                .term = 6,
                .conf_state = .{
                    .voters = voters[0..],
                },
            },
            .data = snapshot_bytes,
        },
        .locator = .{ .snapshot_id = "ensure-rejoin" },
    });

    for ([_]bool{ false, true }) |prepare_before_admission| {
        var store = core.MemoryStorage.init(std.testing.allocator);
        defer store.deinit();
        var storage_recorder = StorageRecorder{ .alloc = std.testing.allocator };
        defer storage_recorder.deinit();
        try storage_recorder.registerStore(132, &store);

        var host = runtime.MultiRaft.init(std.testing.allocator, .{}, .{
            .group_storage = storage_recorder.iface(),
            .snapshot_transport = snapshot_transport.transport(),
        });
        defer host.deinit();

        var locator_id = "ensure-rejoin".*;
        const descriptor: runtime.ReplicaDescriptor = .{
            .group = .{
                .group_id = 132,
                .local_node_id = 2,
                .raft_config = .{
                    .id = 2,
                    .group_id = 132,
                    .peers = voters[0..],
                    .election_tick = 10,
                    .heartbeat_tick = 1,
                    .pre_vote = false,
                },
                .storage = store.storage(),
            },
            .bootstrap = .{
                .fetch_snapshot = .{
                    .from = 1,
                    .term = 6,
                    .locator = .{ .snapshot_id = &locator_id },
                },
            },
        };
        const result = if (prepare_before_admission) staged: {
            var fetched = try host.prepareBootstrapSnapshot(descriptor);
            defer fetched.deinit();
            try std.testing.expect(host.group(132) == null);
            try std.testing.expectEqual(@as(usize, snapshot_bytes.len), host.metricsSnapshot().pending_snapshot_bytes);
            var stale = descriptor;
            stale.bootstrap.fetch_snapshot.term += 1;
            try std.testing.expectError(error.InvalidSnapshotBootstrap, host.installPreparedBootstrap(stale, &fetched));
            locator_id[0] = 'x';
            try std.testing.expectError(error.InvalidSnapshotBootstrap, host.installPreparedBootstrap(descriptor, &fetched));
            locator_id[0] = 'e';
            try std.testing.expect(host.group(132) == null);
            break :staged try host.installPreparedBootstrap(descriptor, &fetched);
        } else try host.ensureReplica(descriptor);
        try std.testing.expect(result.created);
        try std.testing.expect(result.fetched_snapshot);
        try std.testing.expect(host.group(132).?.hasReady());
        try std.testing.expectEqual(
            @as(usize, "ensure-snapshot".len),
            host.metricsSnapshot().pending_snapshot_bytes,
        );
        try std.testing.expectEqual(true, try host.processReady(132));
        try std.testing.expectEqual(@as(core.types.Index, 15), store.snapshot_state.metadata.index);
        try std.testing.expectEqual(@as(usize, 0), host.metricsSnapshot().pending_snapshot_bytes);
    }
}

test "multi raft rejects snapshot bootstrap above aggregate ownership budget" {
    var store = core.MemoryStorage.init(std.testing.allocator);
    defer store.deinit();

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const root_dir = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/snapshots", .{tmp.sub_path});
    defer std.testing.allocator.free(root_dir);
    var snapshot_transport = try runtime.LocalSnapshotTransport.init(std.testing.allocator, root_dir);
    defer snapshot_transport.deinit();
    var voters = [_]core.types.NodeId{ 1, 2 };
    const payload = try std.testing.allocator.dupe(u8, "over-budget-snapshot");
    defer std.testing.allocator.free(payload);
    try snapshot_transport.transport().sendSnapshot(.{
        .group_id = 133,
        .to = 2,
        .term = 6,
        .snapshot = .{
            .metadata = .{ .index = 15, .term = 6, .conf_state = .{ .voters = voters[0..] } },
            .data = payload,
        },
        .locator = .{ .snapshot_id = "over-budget" },
    });

    var host = runtime.MultiRaft.init(std.testing.allocator, .{
        .max_pending_snapshot_bytes = payload.len - 1,
    }, .{ .snapshot_transport = snapshot_transport.transport() });
    defer host.deinit();
    try std.testing.expectError(error.SnapshotAdmissionBackpressure, host.ensureReplica(.{
        .group = .{
            .group_id = 133,
            .local_node_id = 2,
            .raft_config = .{
                .id = 2,
                .group_id = 133,
                .peers = voters[0..],
                .election_tick = 10,
                .heartbeat_tick = 1,
                .pre_vote = false,
            },
            .storage = store.storage(),
        },
        .bootstrap = .{ .fetch_snapshot = .{
            .from = 1,
            .term = 6,
            .locator = .{ .snapshot_id = "over-budget" },
        } },
    }));
    try std.testing.expectEqual(@as(usize, 0), host.metricsSnapshot().pending_snapshot_bytes);
    try std.testing.expectEqual(@as(usize, 1), host.metricsSnapshot().snapshot_admission_denials);
}

test "multi raft backpressure can defer ready processing" {
    var store = core.MemoryStorage.init(std.testing.allocator);
    defer store.deinit();

    var storage_recorder = StorageRecorder{ .alloc = std.testing.allocator };
    defer storage_recorder.deinit();
    try storage_recorder.registerStore(133, &store);

    var backpressure = BackpressureRecorder{ .allow = false };
    var host = runtime.MultiRaft.init(std.testing.allocator, .{}, .{
        .group_storage = storage_recorder.iface(),
        .backpressure = backpressure.iface(),
    });
    defer host.deinit();

    try addSingleNodeGroup(&host, 133, &store, false);
    try host.campaignGroup(133);

    try std.testing.expectEqual(false, try host.processReady(133));
    try std.testing.expect(host.group(133).?.hasReady());
    try std.testing.expectEqual(@as(usize, 1), backpressure.calls);
    try std.testing.expect(backpressure.last_pressure.unstable_entries > 0);
    try std.testing.expectEqual(@as(usize, 1), host.metricsSnapshot().backpressure_denials);

    backpressure.allow = true;
    try std.testing.expectEqual(true, try host.processReady(133));
    try std.testing.expectEqual(@as(core.types.Index, 1), store.hard_state.commit_index);
}

test "multi raft backpressure rejects async ready before cloning messages" {
    var store = core.MemoryStorage.init(std.testing.allocator);
    defer store.deinit();

    var storage_recorder = StorageRecorder{ .alloc = std.testing.allocator };
    defer storage_recorder.deinit();
    try storage_recorder.registerStore(135, &store);

    var backpressure = BackpressureRecorder{ .allow = false };
    var host = runtime.MultiRaft.init(std.testing.allocator, .{}, .{
        .group_storage = storage_recorder.iface(),
        .backpressure = backpressure.iface(),
    });
    defer host.deinit();

    try addSingleNodeGroup(&host, 135, &store, true);
    try host.campaignGroup(135);
    try std.testing.expect(host.group(135).?.hasReady());

    var failing = std.testing.FailingAllocator.init(std.testing.allocator, .{ .fail_index = 0 });
    const original_alloc = host.alloc;
    const process_result = blk: {
        host.alloc = failing.allocator();
        defer host.alloc = original_alloc;
        break :blk host.processReady(135);
    };
    try std.testing.expectEqual(false, try process_result);
    try std.testing.expectEqual(@as(usize, 0), failing.alloc_index);
}

test "multi raft limit backpressure denies oversized snapshot ready" {
    var store = core.MemoryStorage.init(std.testing.allocator);
    defer store.deinit();

    var storage_recorder = StorageRecorder{ .alloc = std.testing.allocator };
    defer storage_recorder.deinit();
    try storage_recorder.registerStore(134, &store);

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const root_dir = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/snapshots", .{tmp.sub_path});
    defer std.testing.allocator.free(root_dir);
    var snapshot_transport = try runtime.LocalSnapshotTransport.init(std.testing.allocator, root_dir);
    defer snapshot_transport.deinit();

    var voters = [_]core.types.NodeId{ 1, 2 };
    const snapshot_bytes = try std.testing.allocator.dupe(u8, "oversized-snapshot");
    defer std.testing.allocator.free(snapshot_bytes);
    try snapshot_transport.transport().sendSnapshot(.{
        .group_id = 134,
        .to = 2,
        .term = 6,
        .snapshot = .{
            .metadata = .{
                .index = 9,
                .term = 6,
                .conf_state = .{
                    .voters = voters[0..],
                },
            },
            .data = snapshot_bytes,
        },
        .locator = .{ .snapshot_id = "oversized" },
    });

    var backpressure = runtime.LimitBackpressure.init(.{
        .max_snapshot_bytes = 4,
    });
    var host = runtime.MultiRaft.init(std.testing.allocator, .{}, .{
        .group_storage = storage_recorder.iface(),
        .snapshot_transport = snapshot_transport.transport(),
        .backpressure = backpressure.policy(),
    });
    defer host.deinit();

    _ = try host.ensureReplica(.{
        .group = .{
            .group_id = 134,
            .local_node_id = 2,
            .raft_config = .{
                .id = 2,
                .group_id = 134,
                .peers = voters[0..],
                .election_tick = 10,
                .heartbeat_tick = 1,
                .pre_vote = false,
            },
            .storage = store.storage(),
        },
        .bootstrap = .{
            .fetch_snapshot = .{
                .from = 1,
                .term = 6,
                .locator = .{ .snapshot_id = "oversized" },
            },
        },
    });

    try std.testing.expect(host.group(134).?.hasReady());
    try std.testing.expectEqual(false, try host.processReady(134));
    try std.testing.expectEqual(@as(usize, 1), host.metricsSnapshot().backpressure_denials);
    try std.testing.expectEqual(@as(usize, 1), backpressure.denials);
}

test "multi raft transport queue defers outbound messages across rounds" {
    var store1 = core.MemoryStorage.init(std.testing.allocator);
    defer store1.deinit();
    var store2 = core.MemoryStorage.init(std.testing.allocator);
    defer store2.deinit();

    var transport = TransportRecorder{ .alloc = std.testing.allocator };
    var host = runtime.MultiRaft.init(std.testing.allocator, .{
        .max_transport_messages_per_round = 1,
    }, .{
        .transport = transport.iface(),
    });
    defer host.deinit();

    var peers = [_]core.types.NodeId{ 1, 2 };
    try host.addGroup(.{
        .group_id = 151,
        .local_node_id = 1,
        .raft_config = .{
            .id = 1,
            .group_id = 151,
            .peers = peers[0..],
            .election_tick = 5,
            .heartbeat_tick = 1,
            .pre_vote = false,
        },
        .storage = store1.storage(),
    });
    try host.addGroup(.{
        .group_id = 152,
        .local_node_id = 1,
        .raft_config = .{
            .id = 1,
            .group_id = 152,
            .peers = peers[0..],
            .election_tick = 5,
            .heartbeat_tick = 1,
            .pre_vote = false,
        },
        .storage = store2.storage(),
    });

    try host.campaignGroup(151);
    try host.campaignGroup(152);

    try std.testing.expectEqual(@as(usize, 2), (try host.drainReady(8)).processed_ready_steps);
    try std.testing.expectEqual(@as(usize, 1), transport.sent_messages);
    try std.testing.expectEqual(@as(usize, 1), host.metricsSnapshot().pending_outbound_messages);

    try std.testing.expectEqual(@as(usize, 0), (try host.drainReady(0)).processed_ready_steps);
    try std.testing.expectEqual(@as(usize, 2), transport.sent_messages);
    try std.testing.expectEqual(@as(usize, 0), host.metricsSnapshot().pending_outbound_messages);
}

test "multi raft transport queue denial leaves ready pending" {
    var store1 = core.MemoryStorage.init(std.testing.allocator);
    defer store1.deinit();
    var store2 = core.MemoryStorage.init(std.testing.allocator);
    defer store2.deinit();

    var transport = TransportRecorder{ .alloc = std.testing.allocator };
    var host = runtime.MultiRaft.init(std.testing.allocator, .{
        .max_pending_outbound_messages = 1,
        .max_transport_messages_per_round = 0,
    }, .{
        .transport = transport.iface(),
    });
    defer host.deinit();

    var peers = [_]core.types.NodeId{ 1, 2 };
    try host.addGroup(.{
        .group_id = 153,
        .local_node_id = 1,
        .raft_config = .{
            .id = 1,
            .group_id = 153,
            .peers = peers[0..],
            .election_tick = 5,
            .heartbeat_tick = 1,
            .pre_vote = false,
        },
        .storage = store1.storage(),
    });
    try host.addGroup(.{
        .group_id = 154,
        .local_node_id = 1,
        .raft_config = .{
            .id = 1,
            .group_id = 154,
            .peers = peers[0..],
            .election_tick = 5,
            .heartbeat_tick = 1,
            .pre_vote = false,
        },
        .storage = store2.storage(),
    });

    try host.campaignGroup(153);
    try host.campaignGroup(154);

    try std.testing.expectEqual(@as(usize, 1), (try host.drainReady(8)).processed_ready_steps);
    try std.testing.expectEqual(@as(usize, 1), host.metricsSnapshot().pending_outbound_messages);
    try std.testing.expectEqual(@as(usize, 1), host.metricsSnapshot().transport_queue_denials);
    try std.testing.expect(host.group(154).?.hasReady());
}

test "multi raft drainReady admits one oversized outbound ready only into an empty queue" {
    var store1 = core.MemoryStorage.init(std.testing.allocator);
    defer store1.deinit();
    var store2 = core.MemoryStorage.init(std.testing.allocator);
    defer store2.deinit();

    var transport = TransportRecorder{ .alloc = std.testing.allocator };
    var host = runtime.MultiRaft.init(std.testing.allocator, .{
        .max_pending_outbound_messages = 8,
        .max_pending_outbound_bytes = 1,
        .max_single_outbound_ready_bytes = 4096,
        .max_transport_messages_per_round = 0,
    }, .{ .transport = transport.iface() });
    defer host.deinit();

    var peers = [_]core.types.NodeId{ 1, 2 };
    for ([_]struct { id: u64, store: *core.MemoryStorage }{
        .{ .id = 253, .store = &store1 },
        .{ .id = 254, .store = &store2 },
    }) |item| {
        try host.addGroup(.{
            .group_id = item.id,
            .local_node_id = 1,
            .raft_config = .{
                .id = 1,
                .group_id = item.id,
                .peers = peers[0..],
                .election_tick = 5,
                .heartbeat_tick = 1,
                .pre_vote = false,
            },
            .storage = item.store.storage(),
        });
        try host.campaignGroup(item.id);
    }

    try std.testing.expectEqual(@as(usize, 1), (try host.drainReady(8)).processed_ready_steps);
    try std.testing.expect(host.metricsSnapshot().pending_outbound_bytes > 1);
    try std.testing.expectEqual(@as(usize, 1), host.metricsSnapshot().transport_queue_denials);
    try std.testing.expect(host.group(254).?.hasReady());
}

test "multi raft apply queue drains with per-round budget" {
    var store1 = core.MemoryStorage.init(std.testing.allocator);
    defer store1.deinit();
    var store2 = core.MemoryStorage.init(std.testing.allocator);
    defer store2.deinit();

    var storage_recorder = StorageRecorder{ .alloc = std.testing.allocator };
    defer storage_recorder.deinit();
    try storage_recorder.registerStore(155, &store1);
    try storage_recorder.registerStore(156, &store2);

    var apply_recorder = ApplyRecorder{ .alloc = std.testing.allocator };
    var host = runtime.MultiRaft.init(std.testing.allocator, .{
        .max_apply_tasks_per_round = 1,
    }, .{
        .group_storage = storage_recorder.iface(),
        .state_machine = apply_recorder.iface(),
    });
    defer host.deinit();

    try addSingleNodeGroup(&host, 155, &store1, false);
    try addSingleNodeGroup(&host, 156, &store2, false);
    try host.campaignGroup(155);
    try host.campaignGroup(156);

    try std.testing.expectEqual(@as(usize, 2), (try host.drainReady(8)).processed_ready_steps);
    try std.testing.expectEqual(@as(usize, 1), apply_recorder.applied_entries);
    try std.testing.expectEqual(@as(usize, 1), host.metricsSnapshot().pending_apply_tasks);

    try std.testing.expectEqual(@as(usize, 0), (try host.drainReady(0)).processed_ready_steps);
    try std.testing.expectEqual(@as(usize, 2), apply_recorder.applied_entries);
    try std.testing.expectEqual(@as(usize, 0), host.metricsSnapshot().pending_apply_tasks);
}

test "multi raft drainReady admits one oversized apply ready only into an empty queue" {
    var store1 = core.MemoryStorage.init(std.testing.allocator);
    defer store1.deinit();
    var store2 = core.MemoryStorage.init(std.testing.allocator);
    defer store2.deinit();

    var storage_recorder = StorageRecorder{ .alloc = std.testing.allocator };
    defer storage_recorder.deinit();
    try storage_recorder.registerStore(255, &store1);
    try storage_recorder.registerStore(256, &store2);
    var apply_recorder = ApplyRecorder{ .alloc = std.testing.allocator };
    var host = runtime.MultiRaft.init(std.testing.allocator, .{
        .max_pending_apply_tasks = 8,
        .max_pending_apply_bytes = 1,
        .max_single_apply_ready_bytes = 4096,
        .max_apply_tasks_per_round = 0,
    }, .{
        .group_storage = storage_recorder.iface(),
        .state_machine = apply_recorder.iface(),
    });
    defer host.deinit();

    try addSingleNodeGroup(&host, 255, &store1, false);
    try addSingleNodeGroup(&host, 256, &store2, false);
    try host.campaignGroup(255);
    try host.campaignGroup(256);

    try std.testing.expectEqual(@as(usize, 1), (try host.drainReady(8)).processed_ready_steps);
    try std.testing.expect(host.metricsSnapshot().pending_apply_bytes > 1);
    try std.testing.expectEqual(@as(usize, 1), host.metricsSnapshot().apply_queue_denials);
    try std.testing.expect(host.group(256).?.hasReady());
}

test "multi raft drainReady always makes progress on one oversized Ready" {
    var store = core.MemoryStorage.init(std.testing.allocator);
    defer store.deinit();

    var storage_recorder = StorageRecorder{ .alloc = std.testing.allocator };
    defer storage_recorder.deinit();
    try storage_recorder.registerStore(257, &store);
    var apply_recorder = ApplyRecorder{ .alloc = std.testing.allocator };
    var host = runtime.MultiRaft.init(std.testing.allocator, .{
        .max_pending_outbound_bytes = 1,
        .max_pending_apply_bytes = 1,
    }, .{
        .group_storage = storage_recorder.iface(),
        .state_machine = apply_recorder.iface(),
    });
    defer host.deinit();

    try addSingleNodeGroup(&host, 257, &store, false);
    try host.campaignGroup(257);

    try std.testing.expectEqual(@as(usize, 1), (try host.drainReady(1)).processed_ready_steps);
    try std.testing.expect(!host.group(257).?.hasReady());
}

test "multi raft empty drain remains allocation free after group admission" {
    var failing = std.testing.FailingAllocator.init(std.testing.allocator, .{});
    const alloc = failing.allocator();
    var store = core.MemoryStorage.init(alloc);
    defer store.deinit();
    var host = runtime.MultiRaft.init(alloc, .{}, .{});
    defer host.deinit();

    try addSingleNodeGroup(&host, 262, &store, false);
    _ = try host.drainReady(8);
    failing.fail_index = failing.alloc_index;
    failing.resize_fail_index = failing.resize_index;
    const drained = try host.drainReady(8);
    try std.testing.expectEqual(@as(usize, 0), drained.processed_ready_steps);
}

test "multi raft drainReady quarantines an impossible outbound Ready hard ceiling" {
    var store = core.MemoryStorage.init(std.testing.allocator);
    defer store.deinit();

    var host = runtime.MultiRaft.init(std.testing.allocator, .{
        .max_pending_outbound_bytes = 1,
        .max_single_outbound_ready_bytes = 1,
    }, .{});
    defer host.deinit();

    var peers = [_]core.types.NodeId{ 1, 2 };
    try host.addGroup(.{
        .group_id = 258,
        .local_node_id = 1,
        .raft_config = .{
            .id = 1,
            .group_id = 258,
            .peers = peers[0..],
            .election_tick = 5,
            .heartbeat_tick = 1,
            .pre_vote = false,
        },
        .storage = store.storage(),
    });
    try host.campaignGroup(258);

    try std.testing.expectEqual(@as(usize, 0), (try host.drainReady(1)).processed_ready_steps);
    try std.testing.expectEqual(@as(usize, 0), host.metricsSnapshot().pending_outbound_bytes);
    try std.testing.expectEqual(@as(usize, 0), host.metricsSnapshot().transport_queue_denials);
    try std.testing.expectEqual(@as(usize, 1), host.metricsSnapshot().oversized_outbound_ready_rejections);
    try std.testing.expectEqual(@as(usize, 1), host.metricsSnapshot().quarantined_group_count);
    try std.testing.expect(host.isGroupQuiesced(258));
    const quarantine = host.groupQuarantine(258).?;
    try std.testing.expectEqual(runtime.QuarantineReason.outbound_ready_too_large, quarantine.reason);
    try std.testing.expect(quarantine.observed_bytes > quarantine.configured_limit);
    try std.testing.expect(host.group(258).?.hasReady());
    // A quarantined group is not reconsidered every round, avoiding warning
    // and counter storms while preserving its Ready for operator recovery.
    try std.testing.expectError(error.GroupHardQuarantined, host.campaignGroup(258));
    try std.testing.expectError(error.GroupHardQuarantined, host.resumeGroup(258));
    try std.testing.expectEqual(@as(usize, 0), (try host.drainReady(1)).processed_ready_steps);
    try std.testing.expectEqual(@as(usize, 1), host.metricsSnapshot().oversized_outbound_ready_rejections);
    try std.testing.expectError(error.QuarantineIncidentChanged, host.resumeQuarantinedGroup(258, .{
        .expected_incident_id = quarantine.incident_id + 1,
        .new_limit_bytes = quarantine.observed_bytes,
    }));
    try host.resumeQuarantinedGroup(258, .{
        .expected_incident_id = quarantine.incident_id,
        .new_limit_bytes = quarantine.observed_bytes,
    });
    try std.testing.expect(!host.isGroupQuiesced(258));
    try std.testing.expectEqual(@as(usize, 0), host.metricsSnapshot().quarantined_group_count);
    try std.testing.expectEqual(@as(?runtime.GroupQuarantine, null), host.groupQuarantine(258));
    try std.testing.expectEqual(@as(usize, 2), host.metricsSnapshot().quarantine_resume_attempts);
    try std.testing.expectEqual(@as(usize, 1), host.metricsSnapshot().quarantine_resume_successes);
    try std.testing.expectEqual(@as(usize, 1), host.metricsSnapshot().quarantine_resume_conflicts);
    // The permit is scoped to the retained Ready and consumed when it
    // advances; the process-wide one-byte ceiling remains unchanged.
    try std.testing.expectEqual(@as(usize, 1), (try host.drainReady(1)).processed_ready_steps);
    try host.campaignGroup(258);
    try std.testing.expectEqual(@as(usize, 0), (try host.drainReady(1)).processed_ready_steps);
    const next_incident = host.groupQuarantine(258).?;
    try std.testing.expectEqual(@as(usize, 1), next_incident.configured_limit);
    try std.testing.expect(next_incident.incident_id != quarantine.incident_id);
}

test "multi raft drainReady quarantines an impossible apply Ready hard ceiling" {
    var store = core.MemoryStorage.init(std.testing.allocator);
    defer store.deinit();

    var storage_recorder = StorageRecorder{ .alloc = std.testing.allocator };
    defer storage_recorder.deinit();
    try storage_recorder.registerStore(259, &store);
    var apply_recorder = ApplyRecorder{ .alloc = std.testing.allocator };
    var host = runtime.MultiRaft.init(std.testing.allocator, .{
        .max_pending_apply_bytes = 1,
        .max_single_apply_ready_bytes = 1,
    }, .{
        .group_storage = storage_recorder.iface(),
        .state_machine = apply_recorder.iface(),
    });
    defer host.deinit();

    try addSingleNodeGroup(&host, 259, &store, false);
    try host.campaignGroup(259);

    try std.testing.expectEqual(@as(usize, 0), (try host.drainReady(1)).processed_ready_steps);
    try std.testing.expectEqual(@as(usize, 0), host.metricsSnapshot().pending_apply_bytes);
    try std.testing.expectEqual(@as(usize, 0), host.metricsSnapshot().apply_queue_denials);
    try std.testing.expectEqual(@as(usize, 1), host.metricsSnapshot().oversized_apply_ready_rejections);
    try std.testing.expect(host.isGroupQuiesced(259));
    try std.testing.expectEqual(
        runtime.QuarantineReason.apply_ready_too_large,
        host.groupQuarantine(259).?.reason,
    );
    try std.testing.expect(host.group(259).?.hasReady());
}

test "multi raft recovery permit is consumed by a failed processing attempt" {
    var store = core.MemoryStorage.init(std.testing.allocator);
    defer store.deinit();
    var storage_recorder = StorageRecorder{ .alloc = std.testing.allocator };
    defer storage_recorder.deinit();
    try storage_recorder.registerStore(263, &store);

    var host = runtime.MultiRaft.init(std.testing.allocator, .{
        .max_single_outbound_ready_bytes = 1,
    }, .{ .group_storage = storage_recorder.iface() });
    defer host.deinit();
    var peers = [_]core.types.NodeId{ 1, 2 };
    try host.addGroup(.{
        .group_id = 263,
        .local_node_id = 1,
        .raft_config = .{
            .id = 1,
            .group_id = 263,
            .peers = peers[0..],
            .election_tick = 5,
            .heartbeat_tick = 1,
            .pre_vote = false,
        },
        .storage = store.storage(),
    });
    try host.campaignGroup(263);
    _ = try host.drainReady(1);
    const first = host.groupQuarantine(263).?;
    try host.resumeQuarantinedGroup(263, .{
        .expected_incident_id = first.incident_id,
        .new_limit_bytes = first.observed_bytes,
    });

    storage_recorder.persist_failures_remaining = 1;
    try std.testing.expectError(error.InjectedReadyPersistenceFailure, host.drainReady(1));

    // The failed attempt crossed the permit's processing boundary. Retrying
    // without a newly fenced operator action must quarantine the retained
    // oversized Ready instead of reusing the old allowance.
    _ = try host.drainReady(1);
    const second = host.groupQuarantine(263).?;
    try std.testing.expect(second.incident_id != first.incident_id);
}

test "multi raft oversized Ready isolation still flushes healthy groups in the batch" {
    var healthy_store = core.MemoryStorage.init(std.testing.allocator);
    defer healthy_store.deinit();
    var oversized_store = core.MemoryStorage.init(std.testing.allocator);
    defer oversized_store.deinit();

    var storage_recorder = StorageRecorder{ .alloc = std.testing.allocator };
    defer storage_recorder.deinit();
    try storage_recorder.registerStore(260, &healthy_store);
    try storage_recorder.registerStore(261, &oversized_store);
    var apply_recorder = ApplyRecorder{ .alloc = std.testing.allocator };
    var host = runtime.MultiRaft.init(std.testing.allocator, .{
        .max_single_outbound_ready_bytes = 1,
    }, .{
        .group_storage = storage_recorder.iface(),
        .state_machine = apply_recorder.iface(),
    });
    defer host.deinit();

    try addSingleNodeGroup(&host, 260, &healthy_store, false);
    var peers = [_]core.types.NodeId{ 1, 2 };
    try host.addGroup(.{
        .group_id = 261,
        .local_node_id = 1,
        .raft_config = .{
            .id = 1,
            .group_id = 261,
            .peers = peers[0..],
            .election_tick = 5,
            .heartbeat_tick = 1,
            .pre_vote = false,
        },
        .storage = oversized_store.storage(),
    });
    try host.campaignGroup(260);
    try host.campaignGroup(261);

    const drained = try host.drainReady(8);
    try std.testing.expectEqual(@as(usize, 1), drained.processed_ready_steps);
    try std.testing.expect(apply_recorder.applied_entries > 0);
    try std.testing.expect(!host.group(260).?.hasReady());
    try std.testing.expect(host.isGroupQuiesced(261));
    try std.testing.expectEqual(@as(usize, 1), host.metricsSnapshot().oversized_outbound_ready_rejections);
}

test "multi raft removal drops pending applies and retires replica storage" {
    var store = core.MemoryStorage.init(std.testing.allocator);
    defer store.deinit();

    var storage_recorder = StorageRecorder{ .alloc = std.testing.allocator };
    defer storage_recorder.deinit();
    try storage_recorder.registerStore(157, &store);

    var apply_recorder = ApplyRecorder{ .alloc = std.testing.allocator };
    var host = runtime.MultiRaft.init(std.testing.allocator, .{
        .max_apply_tasks_per_round = 0,
    }, .{
        .group_storage = storage_recorder.iface(),
        .state_machine = apply_recorder.iface(),
    });
    defer host.deinit();

    try addSingleNodeGroup(&host, 157, &store, false);
    try host.campaignGroup(157);
    try std.testing.expect(try host.processReady(157));
    try std.testing.expectEqual(@as(usize, 1), host.metricsSnapshot().pending_apply_tasks);

    try host.removeReplica(157);
    try std.testing.expectEqual(@as(usize, 0), host.metricsSnapshot().pending_apply_tasks);
    try std.testing.expectEqual(@as(usize, 0), apply_recorder.applied_entries);
    try std.testing.expectEqual(@as(usize, 1), storage_recorder.retired_groups);
}

test "multi raft catalog failure leaves replica hosted for reconciliation retry" {
    var store = core.MemoryStorage.init(std.testing.allocator);
    defer store.deinit();

    var storage_recorder = StorageRecorder{ .alloc = std.testing.allocator };
    defer storage_recorder.deinit();
    try storage_recorder.registerStore(158, &store);
    var replica_catalog = FailingRemovalCatalog{};

    var host = runtime.MultiRaft.init(std.testing.allocator, .{}, .{
        .group_storage = storage_recorder.iface(),
        .replica_catalog = replica_catalog.iface(),
    });
    defer host.deinit();
    try addSingleNodeGroup(&host, 158, &store, false);

    try std.testing.expectError(error.InjectedCatalogRemovalFailure, host.removeReplica(158));
    try std.testing.expect(host.group(158) != null);
    try std.testing.expectEqual(@as(usize, 0), storage_recorder.retired_groups);

    replica_catalog.fail_remove = false;
    try host.removeReplica(158);
    try std.testing.expect(host.group(158) == null);
    try std.testing.expectEqual(@as(usize, 1), storage_recorder.retired_groups);
    try std.testing.expectEqual(@as(usize, 2), replica_catalog.remove_calls);
}

test "in-memory disk batcher and queued apply worker integrate with host" {
    var store = core.MemoryStorage.init(std.testing.allocator);
    defer store.deinit();

    var disk_batcher = runtime.InMemoryDiskBatcher.init(std.testing.allocator);
    defer disk_batcher.deinit();
    try disk_batcher.registerStore(101, &store);

    var apply_recorder = ApplyRecorder{ .alloc = std.testing.allocator };
    var apply_worker = runtime.QueuedApplyWorker.init(std.testing.allocator, apply_recorder.iface());
    defer apply_worker.deinit();

    var host = runtime.MultiRaft.init(std.testing.allocator, .{}, .{
        .disk_batcher = disk_batcher.batcher(),
        .apply_queue = apply_worker.queue(),
    });
    defer host.deinit();

    try addSingleNodeGroup(&host, 101, &store, false);
    try host.campaignGroup(101);
    const passes = try drainGroup(&host, 101);
    try std.testing.expect(passes > 0);
    try std.testing.expectEqual(@as(core.types.Index, 1), store.hard_state.commit_index);
    try std.testing.expectEqual(@as(usize, 1), apply_recorder.applied_entries);
}

test "multi raft resumes quiesced group on inbound and local activity" {
    var store = core.MemoryStorage.init(std.testing.allocator);
    defer store.deinit();

    var host = runtime.MultiRaft.init(std.testing.allocator, .{}, .{});
    defer host.deinit();

    var peers = [_]core.types.NodeId{1};
    try host.addGroup(.{
        .group_id = 111,
        .local_node_id = 1,
        .raft_config = .{
            .id = 1,
            .group_id = 111,
            .peers = peers[0..],
            .election_tick = 5,
            .heartbeat_tick = 1,
            .pre_vote = false,
        },
        .storage = store.storage(),
    });

    try host.quiesceGroup(111);
    try std.testing.expect(host.isGroupQuiesced(111));

    try host.step(111, .{
        .msg_type = .heartbeat,
        .from = 1,
        .to = 1,
        .term = 1,
    });
    try std.testing.expect(!host.isGroupQuiesced(111));

    try host.quiesceGroup(111);
    try host.propose(111, "x");
    try std.testing.expect(!host.isGroupQuiesced(111));
}

test "multi raft serves groups and routes peer lifecycle through transport" {
    var store = core.MemoryStorage.init(std.testing.allocator);
    defer store.deinit();

    var transport = runtime.InMemoryTransportHost.init(std.testing.allocator);
    defer transport.deinit();

    var host = runtime.MultiRaft.init(std.testing.allocator, .{}, .{
        .transport = transport.transport(),
    });
    defer host.deinit();

    var peers = [_]core.types.NodeId{1};
    try host.addGroup(.{
        .group_id = 121,
        .local_node_id = 1,
        .raft_config = .{
            .id = 1,
            .group_id = 121,
            .peers = peers[0..],
            .election_tick = 5,
            .heartbeat_tick = 1,
            .pre_vote = false,
        },
        .storage = store.storage(),
    });

    try std.testing.expect(transport.isServing(121));
    try runtime.control_plane.apply(&host, .{
        .add_peer = .{
            .group_id = 121,
            .peer = .{
                .node_id = 2,
                .endpoints = &.{.{ .protocol = .http3, .address = "https://node2" }},
            },
        },
    });
    try std.testing.expectEqual(@as(usize, 1), transport.peerCount(121));

    try runtime.control_plane.apply(&host, .{
        .remove_peer = .{
            .group_id = 121,
            .node_id = 2,
        },
    });
    try std.testing.expectEqual(@as(usize, 0), transport.peerCount(121));

    try runtime.control_plane.apply(&host, .{ .remove_group = 121 });
    try std.testing.expect(!transport.isServing(121));
    const metrics = host.metricsSnapshot();
    try std.testing.expectEqual(@as(usize, 1), metrics.transport_group_serves);
    try std.testing.expectEqual(@as(usize, 1), metrics.transport_group_unserves);
    try std.testing.expectEqual(@as(usize, 1), metrics.transport_peer_adds);
    try std.testing.expectEqual(@as(usize, 1), metrics.transport_peer_removes);
}

test "multi raft restoreReplicasFromCatalog reconstructs persisted replica" {
    var store = core.MemoryStorage.init(std.testing.allocator);
    defer store.deinit();
    store.setHardState(.{
        .current_term = 4,
        .commit_index = 7,
    });

    var catalog = runtime.MemoryReplicaCatalog.init(std.testing.allocator);
    defer catalog.deinit();

    var factory = runtime.MemoryReplicaFactory.init(std.testing.allocator);
    defer factory.deinit();
    try factory.registerStore(141, &store);

    var peers = [_]core.types.NodeId{1};
    try catalog.catalog().upsertReplica(.{
        .group_id = 141,
        .local_node_id = 1,
        .raft = .{
            .peers = peers[0..],
            .election_tick = 5,
            .heartbeat_tick = 1,
            .pre_vote = false,
        },
        .bootstrap = .persisted,
    });

    var host = runtime.MultiRaft.init(std.testing.allocator, .{}, .{
        .replica_catalog = catalog.catalog(),
        .replica_factory = factory.factory(),
    });
    defer host.deinit();

    try std.testing.expectEqual(@as(usize, 1), try host.restoreReplicasFromCatalog(std.testing.allocator));
    try std.testing.expect(host.group(141) != null);
    try std.testing.expectEqual(@as(core.types.Index, 7), host.group(141).?.status().hard.commit_index);
    try std.testing.expectEqual(@as(usize, 1), host.metricsSnapshot().restored_replicas);
}

test "multi raft validates catalog admission before durability and fences config replacement" {
    var store = core.MemoryStorage.init(std.testing.allocator);
    defer store.deinit();
    var catalog = runtime.MemoryReplicaCatalog.init(std.testing.allocator);
    defer catalog.deinit();
    var host = runtime.MultiRaft.init(std.testing.allocator, .{}, .{
        .replica_catalog = catalog.catalog(),
    });
    defer host.deinit();

    const empty_peers = [_]core.types.NodeId{};
    try std.testing.expectError(error.EmptyPeerSet, host.ensureReplica(.{
        .group = .{
            .group_id = 146,
            .local_node_id = 1,
            .raft_config = .{
                .id = 1,
                .group_id = 146,
                .peers = empty_peers[0..],
            },
            .storage = store.storage(),
        },
    }));
    try std.testing.expect(!catalog.contains(146));

    var peers = [_]core.types.NodeId{1};
    _ = try host.ensureReplica(.{
        .group = .{
            .group_id = 146,
            .local_node_id = 1,
            .raft_config = .{
                .id = 1,
                .group_id = 146,
                .peers = peers[0..],
            },
            .storage = store.storage(),
        },
    });
    // Explicit and implicit defaults describe the same admission and must be
    // idempotent across mixed-version descriptor producers.
    _ = try host.ensureReplica(.{
        .group = .{
            .group_id = 146,
            .local_node_id = 1,
            .raft_config = .{
                .id = 1,
                .group_id = 146,
                .peers = peers[0..],
                .max_committed_size_per_ready = std.math.maxInt(usize),
                .max_inflight_bytes = std.math.maxInt(usize),
            },
            .storage = store.storage(),
        },
    });
    // Transport reachability and desired membership may expand while the live
    // replica remains installed. Admission must remain idempotent and, just as
    // importantly, must not smuggle that topology into observed ConfState.
    var relocation_peers = [_]core.types.NodeId{ 1, 2 };
    _ = try host.ensureReplica(.{
        .group = .{
            .group_id = 146,
            .local_node_id = 1,
            .raft_config = .{
                .id = 1,
                .group_id = 146,
                .peers = relocation_peers[0..],
            },
            .storage = store.storage(),
        },
    });
    try std.testing.expectEqualSlices(
        core.types.NodeId,
        &.{1},
        host.group(146).?.status().conf_state.voters,
    );

    const policy_conflict_descriptor: runtime.ReplicaDescriptor = .{
        .group = .{
            .group_id = 146,
            .local_node_id = 1,
            .raft_config = .{
                .id = 1,
                .group_id = 146,
                .peers = peers[0..],
                .election_tick = 11,
            },
            .storage = store.storage(),
        },
    };
    const conflict = host.replicaAdmissionConflict(policy_conflict_descriptor) orelse
        return error.ExpectedReplicaAdmissionConflict;
    switch (conflict) {
        .runtime_policy => |policy_conflict| try std.testing.expectEqual(
            runtime.group.ReplicaRuntimePolicyField.election_tick,
            policy_conflict.field,
        ),
        .local_node_id => return error.UnexpectedReplicaIdentityConflict,
    }
    try std.testing.expectError(
        error.ReplicaRuntimePolicyMismatch,
        host.ensureReplica(policy_conflict_descriptor),
    );
    const records = try catalog.catalog().listReplicas(std.testing.allocator);
    defer {
        for (records) |*record| record.deinit(std.testing.allocator);
        std.testing.allocator.free(records);
    }
    try std.testing.expectEqual(@as(usize, 1), records.len);
    try std.testing.expectEqual(@as(u32, 10), records[0].raft.election_tick);
}

test "multi raft restore is read-only across decoder-first catalog upgrades" {
    var store = core.MemoryStorage.init(std.testing.allocator);
    defer store.deinit();
    var factory = runtime.MemoryReplicaFactory.init(std.testing.allocator);
    defer factory.deinit();
    try factory.registerStore(144, &store);

    var peers = [_]core.types.NodeId{1};
    const record: runtime.ReplicaRecord = .{
        .group_id = 144,
        .local_node_id = 1,
        .raft = .{ .peers = peers[0..] },
        .bootstrap = .{ .fetch_snapshot = .{
            .from = 2,
            .locator = .{
                .snapshot_id = "decoder-first",
                .format = .chunked_manifest_v2,
            },
            .fetch_immediately = false,
        } },
    };
    var catalog = ReadOnlyVersionedCatalog{ .record = &record };
    var host = runtime.MultiRaft.init(std.testing.allocator, .{}, .{
        .replica_catalog = catalog.iface(),
        .replica_factory = factory.factory(),
    });
    defer host.deinit();

    try std.testing.expectEqual(
        @as(usize, 1),
        try host.restoreReplicasFromCatalog(std.testing.allocator),
    );
    try std.testing.expect(host.group(144) != null);
    try std.testing.expectEqual(@as(usize, 0), catalog.upsert_calls);

    // New admission is still rejected before any runtime or catalog side
    // effect until this catalog activates the v2 writer.
    var second_store = core.MemoryStorage.init(std.testing.allocator);
    defer second_store.deinit();
    try std.testing.expectError(error.ReplicaCatalogRecordUnsupported, host.ensureReplica(.{
        .group = .{
            .group_id = 145,
            .local_node_id = 1,
            .raft_config = .{
                .id = 1,
                .group_id = 145,
                .peers = peers[0..],
            },
            .storage = second_store.storage(),
        },
        .bootstrap = record.bootstrap,
    }));
    try std.testing.expect(host.group(145) == null);
    try std.testing.expectEqual(@as(usize, 0), catalog.upsert_calls);
}

test "runtime control plane restore_replicas can rejoin via snapshot bootstrap" {
    var store = core.MemoryStorage.init(std.testing.allocator);
    defer store.deinit();

    var storage_recorder = StorageRecorder{ .alloc = std.testing.allocator };
    defer storage_recorder.deinit();
    try storage_recorder.registerStore(142, &store);

    var catalog = runtime.MemoryReplicaCatalog.init(std.testing.allocator);
    defer catalog.deinit();

    var factory = runtime.MemoryReplicaFactory.init(std.testing.allocator);
    defer factory.deinit();
    try factory.registerStore(142, &store);

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const root_dir = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/snapshots", .{tmp.sub_path});
    defer std.testing.allocator.free(root_dir);
    var snapshot_transport = try runtime.LocalSnapshotTransport.init(std.testing.allocator, root_dir);
    defer snapshot_transport.deinit();

    var voters = [_]core.types.NodeId{ 1, 2 };
    const snapshot_bytes = try std.testing.allocator.dupe(u8, "catalog-rejoin");
    defer std.testing.allocator.free(snapshot_bytes);
    try snapshot_transport.transport().sendSnapshot(.{
        .group_id = 142,
        .to = 2,
        .term = 6,
        .snapshot = .{
            .metadata = .{
                .index = 20,
                .term = 6,
                .conf_state = .{
                    .voters = voters[0..],
                },
            },
            .data = snapshot_bytes,
        },
        .locator = .{ .snapshot_id = "catalog-rejoin" },
    });

    try catalog.catalog().upsertReplica(.{
        .group_id = 142,
        .local_node_id = 2,
        .raft = .{
            .peers = voters[0..],
            .election_tick = 10,
            .heartbeat_tick = 1,
            .pre_vote = false,
        },
        .bootstrap = .{
            .fetch_snapshot = .{
                .from = 1,
                .term = 6,
                .locator = .{ .snapshot_id = "catalog-rejoin" },
            },
        },
    });

    var host = runtime.MultiRaft.init(std.testing.allocator, .{}, .{
        .group_storage = storage_recorder.iface(),
        .snapshot_transport = snapshot_transport.transport(),
        .replica_catalog = catalog.catalog(),
        .replica_factory = factory.factory(),
    });
    defer host.deinit();

    try runtime.control_plane.apply(&host, .restore_replicas);
    try std.testing.expect(host.group(142) != null);
    try std.testing.expect(host.group(142).?.hasReady());
    try std.testing.expectEqual(true, try host.processReady(142));
    try std.testing.expectEqual(@as(core.types.Index, 20), store.snapshot_state.metadata.index);
    try std.testing.expectEqualStrings("catalog-rejoin", store.snapshot_state.data);
}

test "multi raft restoreReplicasFromCatalog works with file replica catalog" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const tmp_path = try tmp.dir.realPathFileAlloc(std.testing.io, ".", std.testing.allocator);
    defer std.testing.allocator.free(tmp_path);
    const path = try std.fs.path.join(std.testing.allocator, &.{ tmp_path, "replica-catalog.bin" });
    defer std.testing.allocator.free(path);
    var store = core.MemoryStorage.init(std.testing.allocator);
    defer store.deinit();
    store.setHardState(.{
        .current_term = 5,
        .commit_index = 3,
    });

    {
        var catalog = try runtime.FileReplicaCatalog.init(std.testing.allocator, path);
        defer catalog.deinit();

        var peers = [_]core.types.NodeId{1};
        try catalog.catalog().upsertReplica(.{
            .group_id = 143,
            .local_node_id = 1,
            .raft = .{
                .peers = peers[0..],
                .election_tick = 5,
                .heartbeat_tick = 1,
                .pre_vote = false,
            },
            .bootstrap = .persisted,
        });
    }

    var catalog = try runtime.FileReplicaCatalog.init(std.testing.allocator, path);
    defer catalog.deinit();

    var factory = runtime.MemoryReplicaFactory.init(std.testing.allocator);
    defer factory.deinit();
    try factory.registerStore(143, &store);

    var host = runtime.MultiRaft.init(std.testing.allocator, .{}, .{
        .replica_catalog = catalog.catalog(),
        .replica_factory = factory.factory(),
    });
    defer host.deinit();

    try std.testing.expectEqual(@as(usize, 1), try host.restoreReplicasFromCatalog(std.testing.allocator));
    try std.testing.expectEqual(@as(core.types.Index, 3), host.group(143).?.status().hard.commit_index);
}

fn exerciseApplyDeferral(queued: bool, budget: usize, fatal: bool) !void {
    var store_a = core.MemoryStorage.init(std.testing.allocator);
    defer store_a.deinit();
    var store_b = core.MemoryStorage.init(std.testing.allocator);
    defer store_b.deinit();

    var storage_recorder = StorageRecorder{ .alloc = std.testing.allocator };
    defer storage_recorder.deinit();
    try storage_recorder.registerStore(51, &store_a);
    try storage_recorder.registerStore(52, &store_b);

    var apply_recorder = RetryableApplyRecorder{ .failure = if (fatal) error.InjectedApplyFailure else error.WriterBusy };
    var transport_recorder = TransportRecorder{ .alloc = std.testing.allocator };

    var host = runtime.MultiRaft.init(std.testing.allocator, .{ .max_apply_tasks_per_round = budget, .applied_log_retained_entries = 0 }, .{
        .group_storage = storage_recorder.iface(),
        .state_machine = if (queued) null else apply_recorder.iface(),
        .apply_queue = if (queued) apply_recorder.queue() else null,
        .transport = transport_recorder.iface(),
    });
    defer host.deinit();

    var peers = [_]core.types.NodeId{ 1, 2 };
    try host.addGroup(.{
        .group_id = 51,
        .local_node_id = 1,
        .raft_config = .{
            .id = 1,
            .group_id = 51,
            .peers = peers[0..],
            .election_tick = 5,
            .heartbeat_tick = 1,
            .pre_vote = false,
        },
        .storage = store_a.storage(),
    });
    try host.addGroup(.{
        .group_id = 52,
        .local_node_id = 1,
        .raft_config = .{
            .id = 1,
            .group_id = 52,
            .peers = peers[0..],
            .election_tick = 5,
            .heartbeat_tick = 1,
            .pre_vote = false,
        },
        .storage = store_b.storage(),
    });

    try host.group(51).?.campaign();
    try host.group(52).?.campaign();

    // A deferred snapshot fences its later entry and read barrier. The healthy
    // group's read must complete while that snapshot is still unavailable.
    const alloc = std.testing.allocator;
    try host.pending_apply.append(alloc, .{
        .group_id = 51,
        .snapshot = .{ .data = &.{}, .metadata = .{ .index = 1, .term = 1 } },
        .entries = &.{},
        .read_states = &.{},
        .conf_state = null,
        .approx_bytes = 0,
    });
    try host.pending_apply.append(alloc, .{
        .group_id = 51,
        .snapshot = null,
        .entries = try alloc.dupe(core.Entry, &.{.{ .term = 1, .index = 2 }}),
        .read_states = try alloc.dupe(core.ReadState, &.{.{ .index = 2, .request_ctx = try alloc.dupe(u8, "blocked-read") }}),
        .conf_state = null,
        .approx_bytes = 0,
    });
    try host.pending_apply.append(alloc, .{
        .group_id = 52,
        .snapshot = null,
        .entries = &.{},
        .read_states = try alloc.dupe(core.ReadState, &.{.{ .index = 0, .request_ctx = try alloc.dupe(u8, "healthy-read") }}),
        .conf_state = null,
        .approx_bytes = 0,
    });
    if (fatal) {
        try std.testing.expectError(error.InjectedApplyFailure, host.runRound(2, 8));
        try std.testing.expectEqual(@as(usize, 0), transport_recorder.sent_messages);
        try std.testing.expectEqual(@as(usize, 0), apply_recorder.healthy_reads);
    } else {
        for (0..3) |_| _ = try host.runRound(2, 8);
        try std.testing.expect(transport_recorder.sent_messages > 0);
        try std.testing.expectEqual(@as(usize, 1), apply_recorder.healthy_reads);
        try std.testing.expectEqual(@as(usize, 0), apply_recorder.blocked_reads);
        try std.testing.expectEqual(@as(usize, 0), apply_recorder.applied_count);
        try std.testing.expectEqual(@as(usize, 2), host.pending_apply.items.len);
    }
    apply_recorder.failure = null;
    for (0..4) |_| _ = try host.runRound(2, 8);
    try std.testing.expectEqualSlices(u64, &.{ 1, 2 }, apply_recorder.applied[0..apply_recorder.applied_count]);
    try std.testing.expectEqual(@as(usize, 1), apply_recorder.blocked_reads);
    try std.testing.expectEqual(@as(usize, 1), apply_recorder.healthy_reads);
    try std.testing.expectEqual(@as(usize, 0), host.pending_apply.items.len);
}

const RetryableApplyRecorder = struct {
    failure: ?anyerror,
    applied: [4]u64 = @splat(0),
    applied_count: usize = 0,
    healthy_reads: usize = 0,
    blocked_reads: usize = 0,
    queued_result: ?runtime.storage_iface.ApplyDrainResult = null,

    fn iface(self: *@This()) runtime.storage_iface.StateMachine {
        return .{ .ptr = self, .vtable = &.{ .apply_ready = apply, .is_apply_retryable = retryable } };
    }

    fn retryable(_: *anyopaque, _: u64, err: anyerror) bool {
        return err == error.WriterBusy;
    }

    fn apply(ptr: *anyopaque, group_id: u64, snapshot: ?core.types.Snapshot, entries: []const core.Entry, reads: []const core.ReadState) !void {
        const self: *@This() = @ptrCast(@alignCast(ptr));
        if (group_id == 51) {
            if (self.failure) |err| return err;
            const index = if (snapshot) |value| value.metadata.index else if (entries.len > 0) entries[entries.len - 1].index else 0;
            if (index != 0) {
                self.applied[self.applied_count] = index;
                self.applied_count += 1;
            }
            self.blocked_reads += reads.len;
        } else {
            self.healthy_reads += reads.len;
        }
    }

    fn queue(self: *@This()) runtime.storage_iface.ApplyQueue {
        return .{ .ptr = self, .vtable = &.{ .enqueue_apply = enqueue, .drain = drain, .abort = abortQueue, .is_apply_retryable = retryable } };
    }

    fn enqueue(ptr: *anyopaque, group_id: u64, snapshot: ?core.types.Snapshot, entries: []const core.Entry, reads: []const core.ReadState) !void {
        const self: *@This() = @ptrCast(@alignCast(ptr));
        if (apply(ptr, group_id, snapshot, entries, reads)) |_| {
            self.queued_result = .{ .completed = 1 };
        } else |err| {
            self.queued_result = .{ .completed = 0, .failure = err };
        }
    }

    fn drain(ptr: *anyopaque) runtime.storage_iface.ApplyDrainResult {
        const self: *@This() = @ptrCast(@alignCast(ptr));
        return self.queued_result.?;
    }

    fn abortQueue(ptr: *anyopaque) void {
        const self: *@This() = @ptrCast(@alignCast(ptr));
        self.queued_result = null;
    }
};

test "multi raft retryable apply preserves healthy transport and read completion" {
    for ([_]bool{ false, true }) |queued| try exerciseApplyDeferral(queued, 8, false);
}

test "multi raft retryable apply remains fair with a one-task budget" {
    for ([_]bool{ false, true }) |queued| try exerciseApplyDeferral(queued, 1, false);
}

test "multi raft fatal apply still stops the host turn" {
    for ([_]bool{ false, true }) |queued| try exerciseApplyDeferral(queued, 8, true);
}

test "multi raft retryable async apply acknowledges only completed groups" {
    for ([_]bool{ false, true }) |queued| {
        var blocked_store = core.MemoryStorage.init(std.testing.allocator);
        defer blocked_store.deinit();
        var healthy_store = core.MemoryStorage.init(std.testing.allocator);
        defer healthy_store.deinit();
        var storage = StorageRecorder{ .alloc = std.testing.allocator };
        defer storage.deinit();
        try storage.registerStore(51, &blocked_store);
        try storage.registerStore(52, &healthy_store);
        var apply = RetryableApplyRecorder{ .failure = error.WriterBusy };
        var host = runtime.MultiRaft.init(std.testing.allocator, .{}, .{
            .group_storage = storage.iface(),
            .state_machine = if (queued) null else apply.iface(),
            .apply_queue = if (queued) apply.queue() else null,
        });
        defer host.deinit();
        try addSingleNodeGroup(&host, 51, &blocked_store, true);
        try addSingleNodeGroup(&host, 52, &healthy_store, true);
        try host.group(51).?.campaign();
        try host.group(52).?.campaign();
        for (0..3) |_| _ = try host.drainReady(8);
        try std.testing.expectEqual(@as(u64, 0), host.group(51).?.status().applied_index);
        try std.testing.expectEqual(@as(u64, 1), host.group(52).?.status().applied_index);
        try std.testing.expectEqual(@as(usize, 0), apply.applied_count);
        apply.failure = null;
        for (0..3) |_| _ = try host.drainReady(8);
        try std.testing.expectEqual(@as(u64, 1), host.group(51).?.status().applied_index);
        try std.testing.expectEqual(@as(usize, 1), apply.applied_count);
        try std.testing.expectEqual(@as(usize, 0), host.pending_apply.items.len);
    }
}

test "multi raft returns read heartbeats when local apply and read delivery are blocked" {
    const a = std.testing.allocator;
    for ([_]bool{ false, true }) |asynchronous| {
        var store = core.MemoryStorage.init(a);
        defer store.deinit();
        store.setHardState(.{ .current_term = 1, .voted_for = 2, .commit_index = 1 });
        try store.append(&.{.{ .index = 1, .term = 1 }});
        try store.setConfState(.{ .voters = @constCast(&[_]u64{ 1, 2, 3 }) });
        var storage = StorageRecorder{ .alloc = a };
        defer storage.deinit();
        try storage.registerStore(51, &store);
        var transport = TransportRecorder{ .alloc = a };
        var apply = RetryableApplyRecorder{ .failure = error.WriterBusy };
        var host = runtime.MultiRaft.init(a, .{ .max_group_apply_tasks = 1 }, .{
            .group_storage = storage.iface(),
            .transport = transport.iface(),
            .state_machine = apply.iface(),
        });
        defer host.deinit();
        try host.addGroup(.{ .group_id = 51, .local_node_id = 1, .raft_config = .{ .id = 1, .group_id = 51, .peers = &.{ 1, 2, 3 }, .async_storage_writes = asynchronous }, .storage = store.storage() });
        _ = try host.processReady(51);
        try std.testing.expectEqual(1, host.pending_apply.items.len);
        try std.testing.expectEqual(0, host.pending_persistence.count());

        // This ReadState must wait behind the committed entry. The leader's
        // independent read-index probes must still reach a quorum.
        try host.step(51, .{ .msg_type = .read_index_response, .from = 2, .to = 1, .log_index = 1, .context = @constCast("local") });
        for (0..3) |i| {
            var ctx: [16]u8 = @splat(@intCast(i + 1));
            try host.step(51, .{ .msg_type = .heartbeat, .from = 2, .to = 1, .term = 1, .commit_index = 1, .context = &ctx });
            _ = try host.processReady(51);
            try std.testing.expectEqual(@as(?[16]u8, ctx), transport.heartbeat_reply);
            try std.testing.expectEqual(i + 1, transport.heartbeats);
            try std.testing.expectEqual(0, apply.blocked_reads);
            try std.testing.expectEqual(0, apply.applied_count);
            try std.testing.expectEqual(1, host.pending_apply.items.len);
        }
        apply.failure = null;
        for (0..6) |_| _ = try host.processReady(51);
        try std.testing.expectEqual(1, apply.applied_count);
        try std.testing.expectEqual(1, apply.blocked_reads);
        try std.testing.expectEqual(3, transport.heartbeats);
        try std.testing.expectEqual(0, host.pending_apply.items.len);
    }
}

test "multi raft completed append keeps heartbeats live while apply admission is blocked" {
    var store = core.MemoryStorage.init(std.testing.allocator);
    defer store.deinit();
    // Term one is already durable; the new entry and its acknowledgement are
    // retained behind the append barrier and then behind apply admission.
    store.setHardState(.{ .current_term = 1, .voted_for = 2 });
    try store.append(&.{.{ .index = 1, .term = 1 }});
    try store.setConfState(.{ .voters = @constCast(&[_]u64{ 1, 2, 3 }) });
    var storage = StorageRecorder{ .alloc = std.testing.allocator, .async_begin = true, .release_persistence = false };
    defer storage.deinit();
    try storage.registerStore(21, &store);
    var transport = TransportRecorder{ .alloc = std.testing.allocator };
    var host = runtime.MultiRaft.init(std.testing.allocator, .{ .max_pending_apply_tasks = 0 }, .{ .group_storage = storage.iface(), .transport = transport.iface() });
    defer host.deinit();
    try host.addGroup(.{ .group_id = 21, .local_node_id = 1, .raft_config = .{ .id = 1, .group_id = 21, .peers = &.{ 1, 2, 3 }, .async_storage_writes = true }, .storage = store.storage() });
    // Admit the incoming Ready with room for application, then revoke that
    // queue's capacity while its physical append is outstanding.
    host.cfg.max_pending_apply_tasks = 1;
    try host.step(21, .{ .msg_type = .append_entries, .from = 2, .to = 1, .term = 1, .log_index = 1, .log_term = 1, .commit_index = 1, .entries = @constCast(&[_]core.Entry{.{ .index = 2, .term = 1 }}) });
    try std.testing.expect(try host.processReady(21));
    try std.testing.expectEqual(@as(usize, 1), host.pending_persistence.count());
    host.cfg.max_pending_apply_tasks = 0;
    storage.release_persistence = true;
    const previous_appends = transport.appends;
    for (0..8) |_| {
        try host.step(21, .{ .msg_type = .heartbeat, .from = 2, .to = 1, .term = 1, .commit_index = 1 });
        _ = try host.processReady(21);
    }
    try std.testing.expect(transport.heartbeats >= 8);
    try std.testing.expectEqual(previous_appends, transport.appends);
    try std.testing.expectEqual(@as(usize, 1), host.pending_persistence.count());
    host.cfg.max_pending_apply_tasks = 1;
    _ = try drainGroup(&host, 21);
    try std.testing.expectEqual(@as(usize, 0), host.pending_persistence.count());
    try std.testing.expectEqual(@as(u64, 2), try store.storage().lastIndex());
}

test "multi raft drains the durable commit before admitting checkpoint maintenance" {
    const a = std.testing.allocator;
    var store = core.MemoryStorage.init(a);
    defer store.deinit();
    var storage = StorageRecorder{ .alloc = a, .async_begin = true };
    defer storage.deinit();
    try storage.registerStore(22, &store);
    var apply = ApplyRecorder{ .alloc = a };
    var host = runtime.MultiRaft.init(a, .{}, .{ .group_storage = storage.iface(), .state_machine = apply.iface() });
    defer host.deinit();
    try addSingleNodeGroup(&host, 22, &store, true);
    try host.campaignGroup(22);
    _ = try drainGroup(&host, 22);
    const before = apply.applied_entries;
    try host.propose(22, "commit-before-checkpoint");
    try std.testing.expect(try host.processReady(22));
    try std.testing.expect(host.pending_persistence.contains(22));
    storage.maintenance_due = true;
    try std.testing.expect(try host.processReady(22));
    try std.testing.expectEqual(before, apply.applied_entries);
    // Some stores also persist the commit-only HardState. Let those
    // completions through, stopping exactly when the checkpoint starts.
    for (0..8) |_| {
        if (!storage.maintenance_due) break;
        _ = try host.processReady(22);
    }
    try std.testing.expect(!storage.maintenance_due);
    try std.testing.expect(host.pending_persistence.contains(22));
    try std.testing.expectEqual(before + 1, apply.applied_entries);
    _ = try drainGroup(&host, 22);
    try std.testing.expectEqual(0, host.pending_persistence.count());
    try std.testing.expectEqual(before + 1, apply.applied_entries);
}

test "multi raft idle checkpoint admission is bounded and durable-prefix reads complete while I/O is held" {
    try checkIdleCheckpoint(true);
    try checkIdleCheckpoint(false);
}

fn checkIdleCheckpoint(async_writes: bool) !void {
    var store = core.MemoryStorage.init(std.testing.allocator);
    defer store.deinit();
    var storage = StorageRecorder{ .alloc = std.testing.allocator, .async_begin = true };
    defer storage.deinit();
    try storage.registerStore(22, &store);
    var apply = ApplyRecorder{ .alloc = std.testing.allocator };
    var host = runtime.MultiRaft.init(std.testing.allocator, .{ .async_maintenance = !async_writes }, .{ .group_storage = storage.iface(), .state_machine = apply.iface() });
    defer host.deinit();
    try addSingleNodeGroup(&host, 22, &store, async_writes);
    try host.campaignGroup(22);
    _ = try drainGroup(&host, 22);
    const previous_reads = apply.applied_read_states;
    storage.maintenance_due = true;
    storage.release_persistence = false;
    host.cfg.max_single_persistence_bytes = 1;
    try std.testing.expect(!(try host.processReady(22)));
    const incident = host.scheduler.groupQuarantine(22).?;
    try std.testing.expectEqual(runtime.scheduler.QuarantineReason.persistence_ready_too_large, incident.reason);
    try std.testing.expect(storage.maintenance_due);
    try std.testing.expect(storage.retained_ready == null);
    try host.resumeQuarantinedGroup(22, .{ .expected_incident_id = incident.incident_id, .new_limit_bytes = 1024 });
    try std.testing.expect(try host.processReady(22));
    try std.testing.expectEqual(@as(usize, 1), host.pending_persistence.count());
    try host.readIndex(22, "read-during-checkpoint");
    _ = try host.processReady(22);
    try std.testing.expectEqual(previous_reads + 1, apply.applied_read_states);
    try std.testing.expectEqual(@as(usize, 1), host.pending_persistence.count());
    // The independent heartbeat/read path cannot publish a later proposal
    // or its read proof before the WAL worker releases the durable prefix.
    // Restore normal admission for the independent Ready after the
    // deliberately undersized checkpoint permit has been consumed.
    host.cfg.max_single_persistence_bytes = 64 << 20;
    const durable_index = try store.storage().lastIndex();
    try host.propose(22, "during-checkpoint");
    try host.readIndex(22, "after-proposal");
    _ = try host.processReady(22);
    try std.testing.expectEqual(durable_index, try store.storage().lastIndex());
    try std.testing.expectEqual(durable_index, apply.last_applied_index);
    try std.testing.expectEqual(previous_reads + 1, apply.applied_read_states);
    storage.release_persistence = true;
    _ = try drainGroup(&host, 22);
    try std.testing.expectEqual(@as(usize, 0), host.pending_persistence.count());
    try std.testing.expectEqual(durable_index + 1, try store.storage().lastIndex());
    try std.testing.expectEqual(durable_index + 1, apply.last_applied_index);
    try std.testing.expectEqual(previous_reads + 2, apply.applied_read_states);
}

test "multi raft election waits for its own durable term and vote without restarting under slow I/O" {
    var store = core.MemoryStorage.init(std.testing.allocator);
    defer store.deinit();
    var storage = StorageRecorder{ .alloc = std.testing.allocator, .async_begin = true, .release_persistence = false };
    defer storage.deinit();
    try storage.registerStore(23, &store);
    var transport = TransportRecorder{ .alloc = std.testing.allocator };
    var host = runtime.MultiRaft.init(std.testing.allocator, .{}, .{ .group_storage = storage.iface(), .transport = transport.iface() });
    defer host.deinit();
    try host.addGroup(.{ .group_id = 23, .local_node_id = 1, .raft_config = .{ .id = 1, .group_id = 23, .peers = &.{ 1, 2, 3 }, .election_tick = 5, .heartbeat_tick = 1, .pre_vote = false, .check_quorum = true, .async_storage_writes = true }, .storage = store.storage() });
    try host.campaignGroup(23);
    try std.testing.expect(try host.processReady(23));
    for (0..123) |_| _ = try host.runRound(1, 1);
    // The first request has not crossed its durability barrier. Starting
    // another election here would invalidate the request before it was sent.
    try std.testing.expectEqual(@as(u64, 1), host.group(23).?.status().hard.current_term);
    try std.testing.expectEqual(core.types.StateRole.candidate, host.group(23).?.status().soft.role);
    try std.testing.expectEqual(@as(usize, 0), transport.appends);
    storage.release_persistence = true;
    _ = try drainGroup(&host, 23);
    try std.testing.expect(transport.appends > 0);
    try host.step(23, .{ .msg_type = .request_vote_response, .from = 2, .to = 1, .term = 1 });
    _ = try drainGroup(&host, 23);
    try std.testing.expectEqual(core.types.StateRole.leader, host.group(23).?.status().soft.role);
}

test "multi raft learner retries do not rematerialize an immutable checkpoint above the retained tail" {
    const t = std.testing;
    const id = 26;
    var store = core.MemoryStorage.init(t.allocator);
    defer store.deinit();
    var storage = StorageRecorder{ .alloc = t.allocator, .async_begin = true };
    defer storage.deinit();
    try storage.registerStore(id, &store);
    var apply = ApplyRecorder{ .alloc = t.allocator };
    var host = runtime.MultiRaft.init(t.allocator, .{
        .applied_log_retained_entries = 1,
        .applied_log_compaction_min_interval_entries = 1,
    }, .{ .group_storage = storage.iface(), .state_machine = apply.iface() });
    defer host.deinit();
    try addSingleNodeGroup(&host, id, &store, true);
    try host.campaignGroup(id);
    _ = try drainGroup(&host, id);
    try host.propose(id, "before-learner");
    _ = try drainGroup(&host, id);
    // A zero-step maintenance pass can submit a build, but publishing
    // the async completion consumes a Ready step for this group.
    const initial_deadline = clock.monotonicNs() +| 5 * std.time.ns_per_s;
    while (apply.published_compactions == 0 and clock.monotonicNs() < initial_deadline) {
        _ = try host.drainReady(1);
        sleepOneMillisecond();
    }
    try t.expectEqual(1, apply.published_compactions);
    try t.expectEqual(2, apply.last_snapshot_index);
    try t.expectEqual(2, try store.storage().firstIndex());
    try t.expectEqual(0, store.snapshot_state.metadata.conf_state.learners.len);

    const grp = host.group(id).?;
    try grp.proposeConfChange(.{ .change_type = .add_learner_node, .node_id = 2 });
    _ = try drainGroup(&host, id);
    const current = grp.status();
    try t.expectEqual(3, current.applied_index);
    try t.expectEqualSlices(core.types.NodeId, &.{2}, current.conf_state.learners);
    try grp.admitSnapshotTransfer(current.hard.current_term, current.conf_state);

    // Stop between materialization and durable publication. A second
    // learner request during this interval cannot see the new image yet.
    storage.release_compaction = false;
    try host.requestLearnerCheckpoint(id);
    const pending_deadline = clock.monotonicNs() +| 5 * std.time.ns_per_s;
    while (storage.retained_compact_index == null and clock.monotonicNs() < pending_deadline) {
        _ = try host.drainReady(0);
        sleepOneMillisecond();
    }
    try t.expectEqual(@as(?u64, 1), storage.retained_compact_index);
    try host.requestLearnerCheckpoint(id);
    try t.expect(host.snapshot_candidates.contains(id));
    storage.release_compaction = true;
    _ = try drainGroup(&host, id);
    _ = try host.drainReady(0);
    try t.expect(!host.snapshot_candidates.contains(id));
    try t.expectEqual(2, host.metricsSnapshot().snapshot_compaction_requests);
    try t.expectEqual(2, apply.published_compactions);
    try t.expectEqual(3, store.snapshot_state.metadata.index);
    try t.expectEqual(try grp.termAt(3), store.snapshot_state.metadata.term);
    try t.expect(store.snapshot_state.metadata.conf_state.eql(current.conf_state));
    try t.expectEqual(2, try store.storage().firstIndex());

    // Repeated requests on the idle group must consult the published cut,
    // even after the completed build has left the worker and queue.
    for (0..3) |_| {
        try host.requestLearnerCheckpoint(id);
        _ = try host.drainReady(0);
        try t.expect(!host.snapshot_candidates.contains(id));
        try t.expectEqual(2, host.metricsSnapshot().snapshot_compaction_requests);
    }
    try t.expectEqual(2, apply.snapshot_materializations.load(.acquire));

    try host.propose(id, "later-entry");
    _ = try drainGroup(&host, id);
    try host.requestLearnerCheckpoint(id);
    const newer_deadline = clock.monotonicNs() +| 5 * std.time.ns_per_s;
    while (apply.published_compactions < 3 and clock.monotonicNs() < newer_deadline) {
        _ = try host.drainReady(1);
        sleepOneMillisecond();
    }
    try t.expectEqual(3, apply.snapshot_materializations.load(.acquire));
    try t.expectEqual(3, apply.published_compactions);
    try t.expectEqual(4, store.snapshot_state.metadata.index);
    try t.expectEqual(2, try store.storage().firstIndex());
    try t.expectEqual(0, host.metricsSnapshot().snapshot_compaction_failures);
}

test "multi raft replacement retains the voter suffix through a newer checkpoint and restart" {
    const t = std.testing;
    const id = 26;
    var store = core.MemoryStorage.init(t.allocator);
    defer store.deinit();
    var storage = StorageRecorder{ .alloc = t.allocator, .async_begin = true, .release_compaction = false };
    defer storage.deinit();
    try storage.registerStore(id, &store);
    var apply = ApplyRecorder{ .alloc = t.allocator };
    const cfg = runtime.RuntimeConfig{ .applied_log_retained_entries = 1, .applied_log_compaction_min_interval_entries = 32 };
    const hooks = runtime.RuntimeHooks{ .group_storage = storage.iface(), .state_machine = apply.iface() };
    var changes = [_]core.types.ConfChangeSingle{.{ .change_type = .add_learner_node, .node_id = 2 }};
    const cut = 2;
    var term: u64 = undefined;
    {
        var host = runtime.MultiRaft.init(t.allocator, cfg, hooks);
        defer host.deinit();
        try addSingleNodeGroup(&host, id, &store, true);
        try host.campaignGroup(id);
        _ = try drainGroup(&host, id);
        const grp = host.group(id).?;
        try host.propose(id, "last reporter cut");
        _ = try drainGroup(&host, id);
        try t.expectEqual(cut, grp.status().applied_index);
        term = grp.status().hard.current_term;
        try t.expectError(error.InvalidSnapshotRetention, grp.admitLearnerSnapshotTransfer(term, grp.status().conf_state, cut));
        try host.propose(id, "missed write");
        _ = try drainGroup(&host, id);
        try host.proposeConfChangeV2(id, .{ .changes = &changes });
        _ = try drainGroup(&host, id);
        try host.propose(id, "later write");
        _ = try drainGroup(&host, id);
        const conf = grp.status().conf_state;
        try t.expectEqual(5, grp.status().applied_index);
        try grp.admitLearnerSnapshotTransfer(term, conf, cut);
        try grp.admitLearnerSnapshotTransfer(term, conf, cut);
        try t.expectError(error.SnapshotRetentionConflict, grp.admitLearnerSnapshotTransfer(term, conf, cut + 1));
        try t.expectError(error.SnapshotRetentionConflict, grp.admitSnapshotTransfer(term, conf));
        try host.step(id, .{ .msg_type = .append_entries_response, .from = 2, .to = 1, .term = term, .log_index = 5 });
        _ = try drainGroup(&host, id);
        try t.expect(grp.learnerReadyForPromotion(2, 5));
        try host.requestLearnerCheckpoint(id);
        const deadline = clock.monotonicNs() +| 5 * std.time.ns_per_s;
        while (storage.retained_compact_index == null and clock.monotonicNs() < deadline) {
            _ = try host.drainReady(0);
            sleepOneMillisecond();
        }
        try t.expectEqual(@as(?u64, cut), storage.retained_compact_index);
        // An in-flight storage operation cannot be undone by a tighter grant.
        try t.expectError(error.InvalidSnapshotRetention, grp.admitLearnerSnapshotTransfer(term, conf, cut - 1));
        storage.release_compaction = true;
        _ = try drainGroup(&host, id);
        try t.expectEqual(5, apply.last_snapshot_index);
        try t.expectEqual(cut, apply.last_compact_index);
    }

    // The leader grant is volatile. The suffix and the checkpoint survive
    // independently, so the new leader can revalidate the original cut.
    var host = runtime.MultiRaft.init(t.allocator, cfg, hooks);
    defer host.deinit();
    try addSingleNodeGroup(&host, id, &store, true);
    const grp = host.group(id).?;
    try t.expectEqual(cut + 1, grp.raw_node.raft.log.firstIndex());
    const entries = grp.raw_node.raft.log.entries.items;
    try t.expectEqual(3, entries.len);
    try t.expectEqualStrings("missed write", entries[0].data);
    try t.expectEqual(core.types.EntryType.conf_change_v2, entries[1].entry_type);
    try t.expectEqualStrings("later write", entries[2].data);
    try host.campaignGroup(id);
    _ = try drainGroup(&host, id);
    const current = grp.status();
    try t.expect(current.hard.current_term > term);
    try t.expect(!grp.snapshotTransferAdmitted());
    try t.expectError(error.NotLeader, grp.admitLearnerSnapshotTransfer(term, current.conf_state, cut));
    term = current.hard.current_term;
    try t.expectError(error.InvalidSnapshotRetention, grp.admitLearnerSnapshotTransfer(term, current.conf_state, cut - 1));
    try t.expectError(error.InvalidSnapshotRetention, grp.admitLearnerSnapshotTransfer(term, current.conf_state, current.applied_index + 1));
    try grp.admitLearnerSnapshotTransfer(term, current.conf_state, cut);
    try host.proposeConfChange(id, .{ .change_type = .remove_node, .node_id = 2 });
    _ = try drainGroup(&host, id);
    try host.proposeConfChangeV2(id, .{ .changes = &changes });
    _ = try drainGroup(&host, id);
    try t.expectEqualSlices(u64, &.{2}, grp.status().conf_state.learners);
    try t.expect(!grp.snapshotTransferAdmitted());
    try grp.admitLearnerSnapshotTransfer(term, grp.status().conf_state, cut);
    try host.proposeConfChange(id, .{ .change_type = .add_node, .node_id = 2 });
    _ = try drainGroup(&host, id);
    try t.expectEqual(0, grp.status().conf_state.learners.len);
    try t.expect(!grp.snapshotTransferAdmitted());
    try grp.admitSnapshotTransfer(term, grp.status().conf_state);
    try t.expect(grp.learnerCompactionLimit() == null);
}

test "multi raft asynchronous snapshot publication retries startup, fences compaction and keeps durable reads live" {
    var store = core.MemoryStorage.init(std.testing.allocator);
    defer store.deinit();
    // Arm publication failure and hold before a Ready can schedule compaction.
    // Ordinary log persistence stays live throughout this scenario.
    var storage = StorageRecorder{ .alloc = std.testing.allocator, .async_begin = true, .release_compaction = false, .compact_failures_remaining = 1 };
    defer storage.deinit();
    try storage.registerStore(24, &store);
    var apply = ApplyRecorder{ .alloc = std.testing.allocator };
    var host = runtime.MultiRaft.init(std.testing.allocator, .{
        .applied_log_retained_entries = 1,
        .applied_log_compaction_min_interval_entries = 1,
    }, .{ .group_storage = storage.iface(), .state_machine = apply.iface() });
    defer host.deinit();
    try addSingleNodeGroup(&host, 24, &store, true);
    try host.campaignGroup(24);
    _ = try drainGroup(&host, 24);
    try host.propose(24, "published-before-compaction");
    _ = try drainGroup(&host, 24);
    // Ready persistence is complete; hold only the snapshot's publication.
    const deadline = clock.monotonicNs() +| 5 * std.time.ns_per_s;
    while (storage.retained_compact_index == null and clock.monotonicNs() < deadline) {
        _ = try host.drainReady(0);
        sleepOneMillisecond();
    }
    try std.testing.expect(storage.retained_compact_index != null);
    try std.testing.expectEqual(@as(usize, 1), host.metricsSnapshot().snapshot_compaction_failures);
    try std.testing.expectEqual(@as(usize, 1), host.metricsSnapshot().snapshot_compaction_retries);
    try std.testing.expect(host.snapshot_publish != null);
    try std.testing.expectEqual(@as(u64, 1), try store.storage().firstIndex());
    try std.testing.expectEqual(@as(u64, 1), host.group(24).?.raw_node.raft.log.firstIndex());
    try std.testing.expectEqual(0, apply.published_compactions);
    const reads = apply.applied_read_states;
    try host.readIndex(24, "read-during-snapshot-publication");
    _ = try host.processReady(24);
    try std.testing.expectEqual(reads + 1, apply.applied_read_states);
    try std.testing.expect(host.snapshot_publish != null);
    storage.release_compaction = true;
    _ = try drainGroup(&host, 24);
    try std.testing.expectEqual(@as(u64, 2), try store.storage().firstIndex());
    try std.testing.expectEqual(@as(u64, 2), host.group(24).?.raw_node.raft.log.firstIndex());
    try std.testing.expectEqual(1, apply.published_compactions);
    try std.testing.expectEqual(24, apply.last_compacted_group);
    try std.testing.expectEqual(1, apply.last_compact_index);
    try std.testing.expectEqual(2, apply.last_snapshot_index);
    try std.testing.expectEqual(@as(usize, 1), host.metricsSnapshot().snapshot_compaction_completions);
    try std.testing.expectEqual(@as(usize, 0), host.pending_persistence.count());
    try std.testing.expect(host.snapshot_publish == null);
}

test "multi raft pending snapshot keeps its payload through a leader change" {
    const t = std.testing;
    const id = 68;
    var store = core.MemoryStorage.init(t.allocator);
    defer store.deinit();
    var storage = StorageRecorder{ .alloc = t.allocator, .async_begin = true, .release_compaction = false };
    defer storage.deinit();
    try storage.registerStore(id, &store);
    var apply = ApplyRecorder{ .alloc = t.allocator };
    var transport = TransportRecorder{ .alloc = t.allocator };
    var host = runtime.MultiRaft.init(t.allocator, .{
        .applied_log_retained_entries = 1,
        .applied_log_compaction_min_interval_entries = 1,
        .applied_log_compaction_single_node_only = true,
    }, .{ .group_storage = storage.iface(), .state_machine = apply.iface(), .transport = transport.iface() });
    defer host.deinit();
    try host.addGroup(.{
        .group_id = id,
        .local_node_id = 1,
        .raft_config = .{ .id = 1, .group_id = id, .peers = &.{ 1, 2, 3 }, .pre_vote = false, .async_storage_writes = true },
        .storage = store.storage(),
    });
    try host.campaignGroup(id);
    _ = try drainGroup(&host, id);
    try host.step(id, .{ .msg_type = .request_vote_response, .from = 2, .to = 1, .term = 1 });
    _ = try drainGroup(&host, id);
    const grp = host.group(id).?;
    try grp.admitSnapshotTransfer(1, grp.status().conf_state);
    try host.step(id, .{ .msg_type = .append_entries_response, .from = 2, .to = 1, .term = 1, .log_index = 1 });
    _ = try drainGroup(&host, id);
    try t.expectEqual(1, grp.status().applied_index);
    try host.propose(id, "applied-before-election");
    _ = try drainGroup(&host, id);
    try host.step(id, .{ .msg_type = .append_entries_response, .from = 2, .to = 1, .term = 1, .log_index = 2 });
    _ = try drainGroup(&host, id);
    const deadline = clock.monotonicNs() +| 5 * std.time.ns_per_s;
    while (storage.retained_compact_index == null and clock.monotonicNs() < deadline) {
        _ = try host.drainReady(0);
        sleepOneMillisecond();
    }
    try t.expectEqual(@as(?u64, 1), storage.retained_compact_index);
    try t.expect(grp.snapshotTransferAdmitted());

    // A newer leader invalidates future transfers while the already
    // submitted operation still owns the old checkpoint's bytes.
    try host.step(id, .{ .msg_type = .heartbeat, .from = 3, .to = 1, .term = 2, .commit_index = 2 });
    try t.expect(!grp.snapshotTransferAdmitted());
    _ = try host.drainReady(0);
    try t.expect(host.snapshot_publish != null);
    try t.expectEqual(0, host.metricsSnapshot().snapshot_compaction_stale_drops);
    try t.expectEqual(0, apply.published_compactions);
    try t.expectEqual(1, try store.storage().firstIndex());

    storage.release_compaction = true;
    _ = try drainGroup(&host, id);
    try t.expect(host.snapshot_publish == null);
    try t.expectEqual(0, host.pending_persistence.count());
    try t.expectEqual(1, apply.published_compactions);
    try t.expectEqual(2, try store.storage().firstIndex());
    try t.expectEqual(2, grp.raw_node.raft.log.firstIndex());
    try t.expectEqual(2, grp.status().hard.current_term);
    try t.expect(!grp.snapshotTransferAdmitted());
}

test "multi raft completed incoming snapshot still requires apply admission" {
    var store = core.MemoryStorage.init(std.testing.allocator);
    defer store.deinit();
    store.setHardState(.{ .current_term = 1, .voted_for = 2 });
    try store.setConfState(.{ .voters = @constCast(&[_]u64{ 1, 2, 3 }) });
    var storage = StorageRecorder{ .alloc = std.testing.allocator, .async_begin = true, .release_persistence = false };
    defer storage.deinit();
    try storage.registerStore(25, &store);
    var apply = ApplyRecorder{ .alloc = std.testing.allocator };
    var host = runtime.MultiRaft.init(std.testing.allocator, .{}, .{ .group_storage = storage.iface(), .state_machine = apply.iface() });
    defer host.deinit();
    try host.addGroup(.{ .group_id = 25, .local_node_id = 1, .raft_config = .{ .id = 1, .group_id = 25, .peers = &.{ 1, 2, 3 }, .async_storage_writes = true }, .storage = store.storage() });
    try host.step(25, .{ .msg_type = .snapshot, .from = 2, .to = 1, .term = 1, .snapshot = .{
        .metadata = .{ .index = 5, .term = 1, .conf_state = .{ .voters = @constCast(&[_]u64{ 1, 2, 3 }) } },
        .data = @constCast("state-at-five"),
    } });
    try std.testing.expect(try host.processReady(25));
    try std.testing.expectEqual(@as(usize, 1), host.pending_persistence.count());
    storage.release_persistence = true;
    host.cfg.max_pending_apply_tasks = 0;
    try std.testing.expect(!(try host.processReady(25)));
    try std.testing.expectEqual(@as(usize, 1), host.pending_persistence.count());
    try std.testing.expectEqual(@as(usize, 0), apply.apply_calls);
    // A nonempty queue also removes the one-Ready liveness exception. The
    // snapshot's payload must count against its remaining byte capacity.
    host.cfg.max_pending_apply_tasks = 2;
    host.cfg.max_pending_apply_bytes = 2;
    host.cfg.max_apply_tasks_per_round = 0;
    try host.pending_apply.append(std.testing.allocator, .{ .group_id = 25, .snapshot = null, .entries = &.{}, .read_states = &.{}, .conf_state = null, .approx_bytes = 1 });
    try std.testing.expect(!(try host.processReady(25)));
    try std.testing.expectEqual(@as(usize, 1), host.pending_persistence.count());
    try std.testing.expectEqual(@as(usize, 1), host.pending_apply.items.len);
    host.pending_apply.clearRetainingCapacity(); // The placeholder owns no allocations.
    host.cfg.max_pending_apply_bytes = std.math.maxInt(usize);
    host.cfg.max_apply_tasks_per_round = 32;
    host.cfg.max_pending_apply_tasks = 1;
    _ = try drainGroup(&host, 25);
    try std.testing.expectEqual(@as(usize, 0), host.pending_persistence.count());
    try std.testing.expectEqual(@as(usize, 1), apply.apply_calls);
    try std.testing.expectEqual(@as(u64, 5), store.snapshot_state.metadata.index);
}

test "multi raft blocked storage head isolates healthy reads writes and ticks for ten seconds" {
    const Fixture = struct {
        const Job = struct {
            blocked: bool,
            gate: *std.atomic.Value(bool),

            pub fn run(job: *@This()) !void {
                const start = clock.monotonicNs();
                while (job.blocked and !job.gate.load(.acquire)) {
                    if (clock.elapsedSinceNs(start) > 20 * std.time.ns_per_s) return error.TestDeadline;
                    sleepOneMillisecond();
                }
            }
            pub fn deinit(_: *@This()) void {}
        };
        const Pool = runtime.apply_worker.OrderedStorage(Job, 2);
        pool: Pool,
        gate: std.atomic.Value(bool) = .init(false),
        reads: [2]usize = .{ 0, 0 },
        writes: [2]usize = .{ 0, 0 },

        fn progress(ptr: *anyopaque, group: u64) runtime.storage_iface.ApplyProgress {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            return self.pool.progress(group);
        }
        fn retry(_: *anyopaque, _: u64, err: anyerror) bool {
            return err == error.ApplyWorkersBusy;
        }
        fn apply(ptr: *anyopaque, group: u64, _: ?core.types.Snapshot, entries: []const core.Entry, reads: []const core.ReadState) !void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            const i = group - 1;
            if (entries.len > 0) {
                const last = entries[entries.len - 1];
                if (last.index > 1) {
                    if (try self.pool.take(group, last.term, last.index)) |job| {
                        var completed = job;
                        completed.deinit();
                        self.writes[i] += entries.len;
                    } else {
                        try self.pool.submit(group, last.term, last.index, .{ .blocked = group == 1, .gate = &self.gate });
                        return error.ApplyWorkersBusy;
                    }
                }
            }
            self.reads[i] += reads.len;
        }
    };
    const alloc = std.testing.allocator;
    var slow = core.MemoryStorage.init(alloc);
    defer slow.deinit();
    var healthy = core.MemoryStorage.init(alloc);
    defer healthy.deinit();
    var storage = StorageRecorder{ .alloc = alloc };
    defer storage.deinit();
    var fixture = Fixture{ .pool = Fixture.Pool.init(alloc) };
    defer fixture.pool.deinit();
    var host = runtime.MultiRaft.init(alloc, .{ .max_group_apply_tasks = 2, .max_pending_apply_tasks = 5 }, .{
        .group_storage = storage.iface(),
        .state_machine = .{ .ptr = &fixture, .vtable = &.{ .apply_ready = Fixture.apply, .apply_progress = Fixture.progress, .is_apply_retryable = Fixture.retry } },
    });
    defer host.deinit();
    defer fixture.gate.store(true, .release);
    for ([_]*core.MemoryStorage{ &slow, &healthy }, 1..) |store, id| {
        try storage.registerStore(id, store);
        try addSingleNodeGroup(&host, id, store, true);
        try host.campaignGroup(id);
        _ = try drainGroup(&host, id);
    }
    try host.propose(1, "blocked");
    _ = try host.drainReady(8);
    const stalled = host.groupBacklog(1);
    try std.testing.expectEqual(.running, stalled.progress);
    try std.testing.expectEqual(@as(u64, 2), stalled.first_index);
    try std.testing.expectEqual(@as(u64, 1), stalled.attempts);
    try std.testing.expectEqualStrings("ApplyWorkersBusy", stalled.retry);
    try std.testing.expect(host.applyBusy(1));
    try std.testing.expectError(error.ApplyInFlight, host.removeReplica(1));
    try std.testing.expect(!host.removeGroup(1));
    try host.readIndex(1, "must-wait");
    try host.propose(1, "next");
    const start = clock.monotonicNs();
    for (0..10) |second| {
        try host.tickGroup(2);
        try host.propose(2, "healthy");
        try host.readIndex(2, "independent");
        while (clock.elapsedSinceNs(start) < (second + 1) * std.time.ns_per_s) {
            _ = try host.drainReady(8);
            sleepOneMillisecond();
        }
        try std.testing.expectEqual(second + 1, fixture.reads[1]);
        try std.testing.expectEqual(second + 1, fixture.writes[1]);
        try std.testing.expectEqual(second + 2, host.group(2).?.status().applied_index);
        try std.testing.expectEqual(@as(u64, 1), host.group(1).?.status().applied_index);
        try std.testing.expectEqual(@as(usize, 0), fixture.reads[0]);
        try std.testing.expectEqual(@as(usize, 0), fixture.writes[0]);
    }
    fixture.gate.store(true, .release);
    // No tick or ordinary drain is available after the driver stops. Only
    // the completed head may be collected, never the next write or read.
    for (0..2000) |_| {
        try host.collectCompletedApply();
        if (!host.applyBusy(1)) break;
        sleepOneMillisecond();
    }
    try std.testing.expect(!host.applyBusy(1));
    try std.testing.expectEqual(@as(u64, 2), host.group(1).?.status().applied_index);
    try std.testing.expectEqual(@as(usize, 0), fixture.reads[0]);
    try std.testing.expectEqual(@as(usize, 1), fixture.writes[0]);
    try host.collectCompletedApply();
    try std.testing.expect(!host.applyBusy(1));
    for (0..2000) |_| {
        _ = try host.drainReady(8);
        if (fixture.reads[0] == 1 and fixture.writes[0] == 2) break;
        sleepOneMillisecond();
    }
    try std.testing.expectEqual(@as(usize, 1), fixture.reads[0]);
    try std.testing.expectEqual(@as(usize, 2), fixture.writes[0]);
    try std.testing.expectEqual(@as(u64, 3), host.group(1).?.status().applied_index);
    try std.testing.expectEqual(@as(usize, 0), host.pending_apply.items.len);
}

test "ordered storage saturation and failed completion do not release a newer head" {
    const Job = struct {
        released: *usize,
        fail: bool,
        pub fn run(self: *@This()) !void {
            if (self.fail) return error.SyntheticApplyFailure;
        }
        pub fn deinit(self: *@This()) void {
            self.released.* += 1;
        }
    };
    var releases: usize = 0;
    const Wake = struct {
        count: std.atomic.Value(usize) = .init(0),
        fn notify(ptr: *anyopaque) void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            _ = self.count.fetchAdd(1, .release);
        }
    };
    var wake = Wake{};
    var pool = runtime.apply_worker.OrderedStorage(Job, 2).init(std.testing.allocator);
    defer pool.deinit();
    pool.completion_wake = .{ .ptr = &wake, .notify = Wake.notify };
    const job = Job{ .released = &releases, .fail = false };
    try pool.submit(1, 2, 1, .{ .released = &releases, .fail = true });
    try pool.submit(2, 3, 1, job);
    try std.testing.expectError(error.ApplyWorkersBusy, pool.submit(3, 1, 1, job));
    try std.testing.expectError(error.ApplyAlreadyPending, pool.submit(1, 2, 2, job));
    try std.testing.expectError(error.ApplyIdentityMismatch, pool.take(1, 3, 1));
    try std.testing.expectError(error.ApplyIdentityMismatch, pool.take(1, 2, 2));
    try std.testing.expect(!pool.hasCapacity());
    for (0..2000) |_| {
        if (wake.count.load(.acquire) == 2) break;
        sleepOneMillisecond();
    }
    try std.testing.expectEqual(@as(usize, 2), wake.count.load(.acquire));
    try std.testing.expectError(error.SyntheticApplyFailure, pool.take(1, 2, 1));
    try std.testing.expectEqual(@as(usize, 1), releases);
    try std.testing.expect(pool.hasCapacity());
    try std.testing.expect((try pool.take(1, 2, 1)) == null);
    var completed = (try pool.take(2, 3, 1)).?;
    completed.deinit();
    try std.testing.expectEqual(@as(usize, 2), releases);
    try std.testing.expect(pool.empty());
}

test "ordered storage collection never waits for a parked completion wake" {
    const Job = struct {
        pub fn run(_: *@This()) !void {}
        pub fn deinit(_: *@This()) void {}
    };
    const Gate = struct {
        entered: std.atomic.Value(bool) = .init(false),
        release: std.atomic.Value(bool) = .init(false),
        expired: std.atomic.Value(bool) = .init(false),
        fn notify(ptr: *anyopaque) void {
            const gate: *@This() = @ptrCast(@alignCast(ptr));
            gate.entered.store(true, .release);
            for (0..2000) |_| {
                if (gate.release.load(.acquire)) return;
                sleepOneMillisecond();
            }
            gate.expired.store(true, .release);
        }
    };
    var gate = Gate{};
    var pool = runtime.apply_worker.OrderedStorage(Job, 2).init(std.testing.allocator);
    defer pool.deinit();
    defer gate.release.store(true, .release);
    pool.completion_wake = .{ .ptr = &gate, .notify = Gate.notify };
    try pool.submit(1, 1, 1, .{});
    for (0..2000) |_| {
        if (gate.entered.load(.acquire)) break;
        sleepOneMillisecond();
    }
    try std.testing.expect(gate.entered.load(.acquire));
    var first = (try pool.take(1, 1, 1)).?;
    defer first.deinit();
    try std.testing.expect(!gate.expired.load(.acquire));
    pool.completion_wake = null;
    try pool.submit(2, 1, 1, .{});
    for (0..2000) |_| {
        if (pool.progress(2) == .ready) break;
        sleepOneMillisecond();
    }
    var second = (try pool.take(2, 1, 1)).?;
    defer second.deinit();
    try std.testing.expect(!gate.expired.load(.acquire));
}
