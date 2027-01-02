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
const core = @import("../core/contracts.zig");

const checkpoint = @import("replication_checkpoint");

pub const SnapshotArtifact = checkpoint.Artifact;
pub const SnapshotMaterialization = checkpoint.Materialization;
pub const SnapshotSource = checkpoint.Pin;

pub const ReadyPersistenceDiagnostics = struct {
    skipped_no_durable_state: bool = false,
    used_batch: bool = false,
    used_group_storage: bool = false,
    storage_apply_elapsed_ns: u64 = 0,
    encode_elapsed_ns: u64 = 0,
    wal_append_elapsed_ns: u64 = 0,
    wal_wait_elapsed_ns: u64 = 0,
    wal_coalesce_elapsed_ns: u64 = 0,
    wal_txn_open_elapsed_ns: u64 = 0,
    wal_put_elapsed_ns: u64 = 0,
    wal_commit_elapsed_ns: u64 = 0,
    wal_physical_commits: u64 = 0,
    wal_inner_segment_syncs: u64 = 0,
    wal_inner_index_syncs: u64 = 0,
    wal_post_commit_segment_syncs: u64 = 0,
    wal_post_commit_index_syncs: u64 = 0,
    encoded_bytes: u64 = 0,
    delta_records_since_checkpoint: u64 = 0,
    delta_bytes_since_checkpoint: u64 = 0,
};

/// One bounded persistence operation. The storage owner outlives the handle.
/// Worker code owns only immutable encoded bytes; completion publishes log
/// visibility on the host thread. Deinit joins outstanding I/O, including on
/// retirement, so no completion can refer to a replacement replica.
pub const PersistenceWake = struct {
    ptr: *anyopaque,
    notify: *const fn (*anyopaque) void,
};

/// A rejected maintenance admission reports pressure without starting I/O.
/// The host can defer competing groups or quarantine a single oversized task.
pub const PersistenceAdmission = struct {
    /// Available now, accounting for other groups' in-flight operations.
    max_bytes: usize,
    /// Ceiling when the queue drains, including any active recovery permit.
    /// A caller with only a fixed limit leaves this unset.
    max_single_bytes: ?usize = null,
    observed_bytes: usize = 0,
    pub fn admits(self: *@This(), bytes: usize) bool {
        self.observed_bytes = bytes;
        return bytes <= self.max_bytes;
    }
};

pub const PendingReadyPersistence = struct {
    ptr: *anyopaque,
    durable_term: core.types.Term,
    durable_vote: ?core.types.NodeId = null,
    owned_bytes: usize = 0,
    durable_index: core.types.Index = 0,
    vtable: *const VTable,
    pub const VTable = struct {
        is_complete: *const fn (*anyopaque) bool,
        complete: *const fn (*anyopaque) anyerror!void,
        deinit: *const fn (*anyopaque) void,
    };
    pub fn isComplete(self: @This()) bool {
        return self.vtable.is_complete(self.ptr);
    }
    pub fn complete(self: @This()) !void {
        return self.vtable.complete(self.ptr);
    }
    pub fn deinit(self: @This()) void {
        self.vtable.deinit(self.ptr);
    }
};

// GroupStorage owns raft-log durability for one hosted group. Snapshot
// publication records state at snapshot.metadata.index while compact_index is
// the inclusive durable log-prefix boundary; entries after it remain available
// for incremental follower catch-up. Implementations must consume passed
// slices synchronously and must not retain them.
pub const GroupStorage = struct {
    ptr: *anyopaque,
    vtable: *const VTable,

    pub const VTable = struct {
        persist_ready: *const fn (ptr: *anyopaque, group_id: core.types.GroupId, ready: core.Ready) anyerror!void,
        /// Null selects the synchronous path (e.g. a commit-only
        /// observation). Successful admission transfers ownership to the host.
        begin_ready: ?*const fn (*anyopaque, core.types.GroupId, core.Ready, ?PersistenceWake) anyerror!?PendingReadyPersistence = null,
        /// Called before the next Ready, including on otherwise idle groups.
        /// Serializes deferred checkpoints/watermarks with log persistence.
        begin_maintenance: ?*const fn (*anyopaque, core.types.GroupId, *PersistenceAdmission, ?PersistenceWake) anyerror!?PendingReadyPersistence = null,
        /// The caller retains the immutable payload until operation.deinit.
        /// Completion publishes the compacted storage view on the host thread.
        begin_compact_snapshot: ?*const fn (*anyopaque, core.types.GroupId, core.types.SnapshotMetadata, SnapshotMaterialization, core.types.Index, *PersistenceAdmission, ?PersistenceWake) anyerror!?PendingReadyPersistence = null,
        compact_snapshot: *const fn (
            ptr: *anyopaque,
            group_id: core.types.GroupId,
            snapshot: core.types.Snapshot,
            compact_index: core.types.Index,
        ) anyerror!void,
        compact_snapshot_artifact: ?*const fn (
            ptr: *anyopaque,
            group_id: core.types.GroupId,
            metadata: core.types.SnapshotMetadata,
            artifact: SnapshotArtifact,
            compact_index: core.types.Index,
        ) anyerror!void = null,
        persist_ready_diagnostics: ?*const fn (
            ptr: *anyopaque,
            group_id: core.types.GroupId,
            ready: core.Ready,
            diagnostics: *ReadyPersistenceDiagnostics,
        ) anyerror!void = null,
        /// Infallibly releases process-owned state for a replica that has left
        /// local placement. Durable files may be retained for generation-aware
        /// GC, but a later replica incarnation must not reuse the open owner.
        /// Implementations must report optional shutdown/flush failures through
        /// diagnostics rather than leaving local retirement partially applied.
        retire_group: ?*const fn (ptr: *anyopaque, group_id: core.types.GroupId) void = null,
    };

    pub fn persistReady(self: GroupStorage, group_id: core.types.GroupId, ready: core.Ready) !void {
        return try self.vtable.persist_ready(self.ptr, group_id, ready);
    }

    pub fn compactSnapshot(
        self: GroupStorage,
        group_id: core.types.GroupId,
        snapshot: core.types.Snapshot,
        compact_index: core.types.Index,
    ) !void {
        return try self.vtable.compact_snapshot(self.ptr, group_id, snapshot, compact_index);
    }

    pub fn compactSnapshotArtifact(
        self: GroupStorage,
        alloc: std.mem.Allocator,
        group_id: core.types.GroupId,
        metadata: core.types.SnapshotMetadata,
        artifact: SnapshotArtifact,
        compact_index: core.types.Index,
    ) !void {
        if (self.vtable.compact_snapshot_artifact) |compact| {
            return try compact(self.ptr, group_id, metadata, artifact, compact_index);
        }
        const data = try artifact.readAll(alloc);
        defer alloc.free(data);
        return try self.compactSnapshot(group_id, .{ .metadata = metadata, .data = data }, compact_index);
    }

    pub fn persistReadyWithDiagnostics(
        self: GroupStorage,
        group_id: core.types.GroupId,
        ready: core.Ready,
        diagnostics: ?*ReadyPersistenceDiagnostics,
    ) !void {
        if (diagnostics) |diag| {
            if (self.vtable.persist_ready_diagnostics) |persist_ready_diagnostics| {
                return try persist_ready_diagnostics(self.ptr, group_id, ready, diag);
            }
        }
        return try self.persistReady(group_id, ready);
    }

    pub fn retireGroup(self: GroupStorage, group_id: core.types.GroupId) void {
        if (self.vtable.retire_group) |retire_group| retire_group(self.ptr, group_id);
    }
};

// PersistBatch lets the host batch raft-log durability work across groups.
// Implementations must consume the passed slices synchronously and must not retain them.
pub const PersistBatch = struct {
    ptr: *anyopaque,
    vtable: *const VTable,

    pub const VTable = struct {
        persist_ready: *const fn (ptr: *anyopaque, group_id: core.types.GroupId, ready: core.Ready) anyerror!void,
        persist_ready_diagnostics: ?*const fn (
            ptr: *anyopaque,
            group_id: core.types.GroupId,
            ready: core.Ready,
            diagnostics: *ReadyPersistenceDiagnostics,
        ) anyerror!void = null,
        finish: *const fn (ptr: *anyopaque) anyerror!void,
    };

    pub fn persistReady(self: PersistBatch, group_id: core.types.GroupId, ready: core.Ready) !void {
        return try self.vtable.persist_ready(self.ptr, group_id, ready);
    }

    pub fn persistReadyWithDiagnostics(
        self: PersistBatch,
        group_id: core.types.GroupId,
        ready: core.Ready,
        diagnostics: ?*ReadyPersistenceDiagnostics,
    ) !void {
        if (diagnostics) |diag| {
            if (self.vtable.persist_ready_diagnostics) |persist_ready_diagnostics| {
                return try persist_ready_diagnostics(self.ptr, group_id, ready, diag);
            }
        }
        return try self.persistReady(group_id, ready);
    }

    pub fn finish(self: PersistBatch) !void {
        return try self.vtable.finish(self.ptr);
    }
};

// DiskBatcher creates host-round persistence batches.
pub const DiskBatcher = struct {
    ptr: *anyopaque,
    vtable: *const VTable,

    pub const VTable = struct {
        begin_batch: *const fn (ptr: *anyopaque) anyerror!PersistBatch,
    };

    pub fn beginBatch(self: DiskBatcher) !PersistBatch {
        return try self.vtable.begin_batch(self.ptr);
    }
};

pub const ApplyProgress = enum { idle, running, ready };

// StateMachine owns apply-side effects for one hosted group.
// Implementations must consume the slices synchronously and must not retain them.
pub const StateMachine = struct {
    ptr: *anyopaque,
    vtable: *const VTable,

    pub const VTable = struct {
        prepare_snapshot: ?*const fn (
            ptr: *anyopaque,
            group_id: core.types.GroupId,
            applied_index: core.types.Index,
        ) anyerror!?SnapshotSource = null,
        build_snapshot: ?*const fn (
            ptr: *anyopaque,
            alloc: std.mem.Allocator,
            group_id: core.types.GroupId,
        ) anyerror!?[]u8 = null,
        apply_ready: *const fn (
            ptr: *anyopaque,
            group_id: core.types.GroupId,
            snapshot: ?core.types.Snapshot,
            committed_entries: []const core.Entry,
            read_states: []const core.ReadState,
        ) anyerror!void,
        /// An ordered delegate may stage the durable projection before
        /// native application. False selects the ordinary builder. A deferred
        /// task retains the same Ready until collection or retirement.
        stage_projection: ?*const fn (*anyopaque, *anyopaque, core.types.GroupId, []const core.Entry) anyerror!bool = null,
        /// Optional entry-ordered apply when the delegate also owns a
        /// projection that needs the primary command's result.
        apply_ready_with_projection: ?*const fn (
            ptr: *anyopaque,
            group_id: core.types.GroupId,
            snapshot: ?core.types.Snapshot,
            committed_entries: []const core.Entry,
            read_states: []const core.ReadState,
        ) anyerror!void = null,
        /// True only for failures whose retained task can be safely replayed.
        /// Deferral must not publish apply/read completion. Other groups and
        /// persisted transport may continue while this group's task is held.
        /// Pending work fences physical retirement until the same ordered
        /// head has collected its completion on the driver.
        apply_progress: ?*const fn (*anyopaque, core.types.GroupId) ApplyProgress = null,
        is_apply_retryable: ?*const fn (ptr: *anyopaque, group_id: core.types.GroupId, err: anyerror) bool = null,
        /// Best-effort maintenance after durable publication and log compaction.
        /// Only compact_index is disposable. The snapshot can be much newer.
        snapshot_compacted: ?*const fn (*anyopaque, core.types.GroupId, core.types.Index, core.types.Index) anyerror!void = null,
        retire_group: ?*const fn (
            ptr: *anyopaque,
            group_id: core.types.GroupId,
        ) void = null,
    };

    pub fn prepareSnapshot(
        self: StateMachine,
        group_id: core.types.GroupId,
        applied_index: core.types.Index,
    ) !?SnapshotSource {
        const prepare = self.vtable.prepare_snapshot orelse return null;
        return try prepare(self.ptr, group_id, applied_index);
    }

    pub fn buildSnapshot(self: StateMachine, alloc: std.mem.Allocator, group_id: core.types.GroupId) !?[]u8 {
        const build = self.vtable.build_snapshot orelse return null;
        return try build(self.ptr, alloc, group_id);
    }

    pub fn applyReady(
        self: StateMachine,
        group_id: core.types.GroupId,
        snapshot: ?core.types.Snapshot,
        committed_entries: []const core.Entry,
        read_states: []const core.ReadState,
    ) !void {
        return try self.vtable.apply_ready(self.ptr, group_id, snapshot, committed_entries, read_states);
    }

    pub fn applyProgress(self: StateMachine, group_id: core.types.GroupId) ApplyProgress {
        const progress = self.vtable.apply_progress orelse return .idle;
        return progress(self.ptr, group_id);
    }

    pub fn isApplyRetryable(self: StateMachine, group_id: core.types.GroupId, err: anyerror) bool {
        const classify = self.vtable.is_apply_retryable orelse return false;
        return classify(self.ptr, group_id, err);
    }

    pub fn snapshotCompacted(self: StateMachine, group_id: core.types.GroupId, compact_index: core.types.Index, snapshot_index: core.types.Index) !void {
        const notify = self.vtable.snapshot_compacted orelse return;
        try notify(self.ptr, group_id, compact_index, snapshot_index);
    }

    pub fn retireGroup(self: StateMachine, group_id: core.types.GroupId) void {
        const retire = self.vtable.retire_group orelse return;
        retire(self.ptr, group_id);
    }
};

pub const ApplyDrainResult = struct {
    completed: usize,
    failure: ?anyerror = null,
};

// ApplyQueue lets the host enqueue apply work and then drain it once per host round.
// Implementations must consume the passed slices synchronously and must not retain them.
// Each apply_ready call must be atomic or idempotent on failure. drain reports the exact
// successfully-applied task prefix so the host can retire it when a later task fails;
// abort discards only work that drain did not report as completed.
pub const ApplyQueue = struct {
    ptr: *anyopaque,
    vtable: *const VTable,

    pub const VTable = struct {
        enqueue_apply: *const fn (
            ptr: *anyopaque,
            group_id: core.types.GroupId,
            snapshot: ?core.types.Snapshot,
            committed_entries: []const core.Entry,
            read_states: []const core.ReadState,
        ) anyerror!void,
        drain: *const fn (ptr: *anyopaque) ApplyDrainResult,
        abort: *const fn (ptr: *anyopaque) void,
        /// Opts into per-group scheduling. The host drains one task at a time
        /// so a retryable failure cannot hide another group's completion.
        is_apply_retryable: ?*const fn (ptr: *anyopaque, group_id: core.types.GroupId, err: anyerror) bool = null,
    };

    pub fn enqueueApply(
        self: ApplyQueue,
        group_id: core.types.GroupId,
        snapshot: ?core.types.Snapshot,
        committed_entries: []const core.Entry,
        read_states: []const core.ReadState,
    ) !void {
        return try self.vtable.enqueue_apply(self.ptr, group_id, snapshot, committed_entries, read_states);
    }

    pub fn drain(self: ApplyQueue) ApplyDrainResult {
        return self.vtable.drain(self.ptr);
    }

    pub fn isApplyRetryable(self: ApplyQueue, group_id: core.types.GroupId, err: anyerror) bool {
        const classify = self.vtable.is_apply_retryable orelse return false;
        return classify(self.ptr, group_id, err);
    }

    pub fn abort(self: ApplyQueue) void {
        self.vtable.abort(self.ptr);
    }
};
