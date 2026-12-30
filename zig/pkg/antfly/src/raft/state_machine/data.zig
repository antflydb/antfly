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
const raft_engine = @import("raft_engine");
const applied_sink_mod = @import("../../replication/applied_sink.zig");
const mod = @import("../../replication/application.zig");

pub const DataStateMachine = struct {
    alloc: std.mem.Allocator,
    applied_sink: applied_sink_mod.AppliedIndexSink,
    snapshot_builder: ?mod.SnapshotBuilder = null,
    delegate: ?raft_engine.runtime.storage_iface.StateMachine = null,
    returns: []const @import("../return_admission.zig").Binding = &.{},
    protected_directory: bool = false,

    pub fn stateMachine(self: *DataStateMachine) raft_engine.runtime.storage_iface.StateMachine {
        return .{
            .ptr = self,
            .vtable = &.{
                .prepare_snapshot = prepareSnapshot,
                .snapshot_compacted = snapshotCompacted,
                .build_snapshot = buildSnapshot,
                .apply_ready = applyReady,
                .apply_progress = applyProgress,
                .is_apply_retryable = isApplyRetryable,
                .retire_group = retireGroup,
            },
        };
    }

    fn prepareSnapshot(
        ptr: *anyopaque,
        group_id: raft_engine.core.types.GroupId,
        applied_index: raft_engine.core.types.Index,
    ) !?raft_engine.runtime.storage_iface.SnapshotSource {
        const self: *DataStateMachine = @ptrCast(@alignCast(ptr));
        const builder = self.snapshot_builder orelse return null;
        return try builder.prepareSnapshot(group_id, applied_index);
    }

    fn snapshotCompacted(ptr: *anyopaque, group_id: u64, compact_index: u64, snapshot_index: u64) !void {
        const self: *DataStateMachine = @ptrCast(@alignCast(ptr));
        const builder = self.snapshot_builder orelse return;
        try builder.snapshotCompacted(group_id, compact_index, snapshot_index);
    }

    fn buildSnapshot(ptr: *anyopaque, alloc: std.mem.Allocator, group_id: raft_engine.core.types.GroupId) !?[]u8 {
        const self: *DataStateMachine = @ptrCast(@alignCast(ptr));
        const builder = self.snapshot_builder orelse return null;
        return try builder.buildSnapshot(alloc, group_id);
    }

    fn applicationSnapshot(self: *const DataStateMachine, group: u64, value: raft_engine.core.types.Snapshot) !raft_engine.core.types.Snapshot {
        const wire = @import("../../replication/return_image.zig").Transfer;
        const registered = @import("../return_admission.zig").Binding.find(self.returns, group);
        if (registered) |binding| {
            if (self.protected_directory and !binding.plan.protected_native) return error.UnsupportedRaftReturnHost;
            if (binding.plan.protected_native and value.metadata.index <= binding.plan.cut) return error.ConflictingHandoff;
        }
        if (self.protected_directory or (registered != null and registered.?.plan.protected_native)) {
            _ = try wire.decode(value.data);
            return value;
        }
        if (wire.framed(value.data)) return error.UnsupportedRaftReturnHost;
        return value;
    }

    fn applyReady(
        ptr: *anyopaque,
        group_id: raft_engine.core.types.GroupId,
        received: ?raft_engine.core.types.Snapshot,
        committed_entries: []const raft_engine.core.Entry,
        read_states: []const raft_engine.core.ReadState,
    ) !void {
        const self: *DataStateMachine = @ptrCast(@alignCast(ptr));
        // Keep the authenticated witness with its body through both apply
        // delegates. Only an enrolled directory may consume a wire frame.
        const snapshot = if (received) |value| try self.applicationSnapshot(group_id, value) else null;
        if (self.delegate == null and (snapshot != null or committed_entries.len != 0)) {
            if (self.snapshot_builder) |builder| if (builder.requiresApplyDelegate()) return error.StorageKernelOwnerUnavailable;
        }
        const RaftRequest = @import("../../replication/request_identity.zig").RaftRequest;
        const apply_owned_projection = for (committed_entries) |entry| {
            // The raw projection holds only the current route. When a
            // follower catches up across a handoff, alternate projection and
            // native execution so earlier entries still see their own route.
            if (entry.entry_type == .normal and (RaftRequest.isEnvelope(entry.data) or
                @import("../../common/data_raft_protocol.zig").changesStatementRoute(entry.data))) break true;
        } else false;
        const ordered_apply = if (apply_owned_projection)
            (self.delegate orelse return error.StorageKernelOwnerUnavailable).vtable.apply_ready_with_projection orelse
                return error.StorageKernelOwnerUnavailable
        else
            null;
        if (snapshot) |value| {
            if (self.snapshot_builder) |snapshot_builder| {
                const installed = snapshot_builder.installSnapshot(
                    self.alloc,
                    group_id,
                    value.metadata.index,
                    value.data,
                ) catch |err| return normalizeDurableProjectionApplyError(err);
                if (!installed) {
                    return error.SnapshotInstallUnsupported;
                }
            }
        }
        // The ordered head cannot change until collection. A ready native
        // job proves that its raw projection already succeeded. In particular
        // do not re-encode or re-apply an entire multi-entry batch per job.
        const resuming = if (self.delegate) |delegate| delegate.applyProgress(group_id) == .ready else false;
        // Collect a completed projection before entering the native stage.
        // A ready native job is also evidence of prior projection success.
        const staged = staged: {
            if (snapshot != null or apply_owned_projection or committed_entries.len == 0) break :staged false;
            const delegate = self.delegate orelse break :staged false;
            const stage = delegate.vtable.stage_projection orelse break :staged false;
            const builder = self.snapshot_builder orelse break :staged false;
            break :staged stage(delegate.ptr, builder.ptr, group_id, committed_entries) catch |err|
                return normalizeDurableProjectionApplyError(err);
        };
        if (!staged and !resuming and !apply_owned_projection and committed_entries.len > 0) {
            if (self.snapshot_builder) |snapshot_builder| {
                const payload = try @import("entries.zig").encodeCommittedEntries(self.alloc, committed_entries);
                defer self.alloc.free(payload);
                snapshot_builder.applyBatch(.{
                    .group_id = group_id,
                    .commit_index = committed_entries[committed_entries.len - 1].index,
                    .entries_bytes = payload,
                }) catch |err| return normalizeDurableProjectionApplyError(err);
            }
        }
        if (self.delegate) |delegate| {
            if (ordered_apply) |apply| {
                try apply(delegate.ptr, group_id, snapshot, committed_entries, read_states);
            } else {
                try delegate.applyReady(group_id, snapshot, committed_entries, read_states);
            }
        }
        const applied_index = if (committed_entries.len > 0)
            committed_entries[committed_entries.len - 1].index
        else if (snapshot) |value|
            value.metadata.index
        else
            0;
        if (applied_index > 0) try self.applied_sink.setAppliedIndex(group_id, applied_index);
    }

    fn applyProgress(ptr: *anyopaque, group_id: u64) raft_engine.runtime.storage_iface.ApplyProgress {
        const self: *DataStateMachine = @ptrCast(@alignCast(ptr));
        const delegate = self.delegate orelse return .idle;
        return delegate.applyProgress(group_id);
    }

    fn isApplyRetryable(_: *anyopaque, _: u64, err: anyerror) bool {
        // Prepared-owner admission may yield before the ordered adapter runs.
        // Both that contract and normalized writer contention are replay-safe.
        // A placement retirement may also close the local projection while
        // this replica still has Ready work. Leave it unapplied until the
        // host reconciles removal or readmission and let other groups advance.
        return mod.isRetryableDataApply(err) or err == error.ApplyStoreGroupRetired;
    }

    fn retireGroup(ptr: *anyopaque, group_id: raft_engine.core.types.GroupId) void {
        const self: *DataStateMachine = @ptrCast(@alignCast(ptr));
        if (self.delegate) |delegate| delegate.retireGroup(group_id);
    }
};

/// The durable data projection can reject owner creation or an atomic batch
/// while memory or file descriptors are exhausted. The Raft entry is already
/// committed, and both snapshot installation and batch publication are
/// retry-safe, so keep the Ready pending and let the production progress loop
/// retry after capacity returns. Other storage errors remain fatal with their
/// original identity.
fn normalizeDurableProjectionApplyError(err: anyerror) anyerror {
    return if (err == error.ResourceBudgetExceeded or @import("../../api/storage_descriptor_errors.zig").isPressure(err))
        error.RaftApplyWriterUnavailable
    else
        err;
}

test "data state machine defers unavailable durable projections" {
    const FaultingBuilder = struct {
        apply_calls: usize = 0,
        fault: anyerror = error.ResourceBudgetExceeded,

        fn builder(self: *@This()) mod.SnapshotBuilder {
            return .{
                .ptr = self,
                .vtable = &.{
                    .build_snapshot = buildSnapshot,
                    .apply_batch = applyBatch,
                },
            };
        }

        fn buildSnapshot(_: *anyopaque, alloc: std.mem.Allocator, _: u64) ![]u8 {
            return try alloc.dupe(u8, &.{});
        }

        fn applyBatch(ptr: *anyopaque, _: mod.ApplyBatch) !void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.apply_calls += 1;
            return self.fault;
        }
    };

    var builder = FaultingBuilder{};
    var state_machine = DataStateMachine{
        .alloc = std.testing.allocator,
        .applied_sink = applied_sink_mod.noopAppliedIndexSink(),
        .snapshot_builder = builder.builder(),
    };
    try std.testing.expectError(
        error.RaftApplyWriterUnavailable,
        state_machine.stateMachine().applyReady(17, null, &.{.{
            .term = 3,
            .index = 9,
            .data = @constCast("entry"),
        }}, &.{}),
    );
    try std.testing.expectEqual(@as(usize, 1), builder.apply_calls);
    try std.testing.expect(normalizeDurableProjectionApplyError(error.RaftApplyWriterUnavailable) == error.RaftApplyWriterUnavailable);
    builder.fault = error.ApplyStoreGroupRetired;
    const machine = state_machine.stateMachine();
    try std.testing.expectError(error.ApplyStoreGroupRetired, machine.applyReady(17, null, &.{.{
        .term = 3,
        .index = 9,
        .data = @constCast("entry"),
    }}, &.{}));
    try std.testing.expect(machine.isApplyRetryable(17, error.ApplyStoreGroupRetired));
    try std.testing.expect(machine.isApplyRetryable(17, error.ApplyStorageFull));
    try std.testing.expect(!machine.isApplyRetryable(17, error.NoSpaceLeft));
    try std.testing.expect(!machine.isApplyRetryable(17, error.DiskQuota));
    for (@import("../../api/storage_descriptor_errors.zig").failures) |fault| {
        builder.fault = fault;
        try std.testing.expectError(error.RaftApplyWriterUnavailable, machine.applyReady(17, null, &.{.{
            .term = 3,
            .index = 9,
            .data = @constCast("entry"),
        }}, &.{}));
    }
    try std.testing.expect(machine.isApplyRetryable(17, error.RaftApplyWriterUnavailable));
    try std.testing.expect(!machine.isApplyRetryable(17, error.InvalidApplicationCheckpoint));
    try std.testing.expect(
        normalizeDurableProjectionApplyError(error.OutOfMemory) == error.OutOfMemory,
    );
}
