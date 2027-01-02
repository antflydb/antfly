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
const record_reader = @import("antfly-json").records;
const data_raft_protocol = @import("../../common/data_raft_protocol.zig");
const backend_erased = @import("antfly_local_sources").storage_backend_erased;
const docstore = @import("antfly_local_sources").storage_docstore;
const internal_keys = @import("antfly_local_sources").storage_internal_keys;
const range_state = @import("antfly_local_sources").storage_db_range_state;
const db_types = @import("antfly_local_sources").storage_db_types;
const merge_state = @import("antfly_local_sources").storage_db_merge_state;
const merge_rows = @import("merge_row_admission.zig");
const shard_mod = @import("antfly_local_sources").storage_shard;

pub const AppliedDataKV = struct {
    key: []const u8,
    value: []const u8,
};

pub const AppliedDataRange = docstore.ByteRange;
pub const SplitPhase = shard_mod.SplitPhase;
pub const SplitDelta = shard_mod.SplitDelta;

pub const AppliedSplitState = struct {
    phase: SplitPhase,
    transition_id: u64,
    attempt_epoch: u64,
    split_key: []const u8,
    new_shard_id: u64,
    original_range_end: []const u8,
};

pub const MergeSourcePhase = @import("../../storage/data_raft_projection_wire.zig").MergeSourcePhase;
pub const AppliedMergeSourceState = @import("../../storage/data_raft_projection_wire.zig").AppliedMergeSourceState;

pub const SplitHandoff = struct {
    byte_range: AppliedDataRange,
    split_state: AppliedSplitState,
    base_delta_sequence: u64,
    entries: []AppliedDataKV,
};

pub const SplitHandoffMetadata = struct {
    byte_range: AppliedDataRange,
    split_state: AppliedSplitState,
    base_delta_sequence: u64,
};

pub const GroupStatePage = struct {
    entries: []AppliedDataKV,
    exhausted: bool,

    pub fn deinit(self: *GroupStatePage, alloc: std.mem.Allocator) void {
        freeGroupStateEntries(alloc, self.entries);
        self.* = undefined;
    }
};

pub const DataOperation = union(enum) {
    put: struct {
        key: []u8,
        value: []u8,
    },
    delete: []u8,
    set_range: struct {
        start: []u8,
        end: []u8,
    },
    prepare_split: SplitTransition,
    start_split: SplitTransition,
    acknowledge_split: SplitAcknowledgement,
    finalize_split: SplitTransition,
    rollback_split: SplitTransition,
    merge_source_transition: MergeSourceTransition,
    merge_receiver_checkpoint: MergeReceiverCheckpoint,
    /// Scope the following document effects to one merge copy envelope.
    merge_copy_fence: ?db_types.MergeReplicationContext,
    /// Owned bounded native batch JSON, including its page effect digest.
    merge_page_fence: []const u8,
    /// Irreversibly activates a Raft batch log format for this group.
    set_raft_batch_protocol: u16,
    /// Source effects execute only in the native delegate, after this guard.
    require_source_pin_protocol: void,
    /// Synthesized by the committed decoder, never a caller-selected barrier.
    require_raft_batch_protocol: struct { version: u16, owner_group_id: ?u64 = null },
    topology_guard: @import("online_topology_arbitration.zig").Guard,
    topology_end: void,
    /// Internal apply boundary. Split deltas use the committed Raft index as
    /// their stable cursor, independent of each replica's apply batching.
    flush_split_delta: u64,
    /// Minimum durable decoder barrier for a native-only control entry.
    /// Appended to preserve existing operation tag values.
    require_batch_protocol: u16,
};

pub const SplitTransition = struct {
    transition_id: u64,
    attempt_epoch: u64,
    new_shard_id: u64,
    split_key: []u8,
    allow_unprepared: bool = false,
    statement_cancel: bool = false,
    initial_range: ?AppliedDataRange = null,
};

pub const MergeSourceTransition = struct {
    kind: enum { prepare, finalize, rollback },
    transition_id: u64,
    receiver_group_id: u64,
    raft_index: u64,
};

pub const MergeReceiverCheckpoint = struct {
    checkpoint: db_types.MergeReplicationCheckpoint,

    pub fn init(alloc: std.mem.Allocator, checkpoint: db_types.MergeReplicationCheckpoint) !MergeReceiverCheckpoint {
        var owned = checkpoint;
        owned.receiver_base_start = try alloc.dupe(u8, checkpoint.receiver_base_start);
        errdefer alloc.free(owned.receiver_base_start);
        owned.receiver_base_end = try alloc.dupe(u8, checkpoint.receiver_base_end);
        errdefer alloc.free(owned.receiver_base_end);
        owned.merged_start = try alloc.dupe(u8, checkpoint.merged_start);
        errdefer alloc.free(owned.merged_start);
        owned.merged_end = try alloc.dupe(u8, checkpoint.merged_end);
        errdefer alloc.free(owned.merged_end);
        owned.page_source_catalogs = if (checkpoint.page_source_catalogs) |catalogs| try catalogs.clone(alloc) else null;
        return .{ .checkpoint = owned };
    }

    pub fn deinit(self: MergeReceiverCheckpoint, alloc: std.mem.Allocator) void {
        alloc.free(self.checkpoint.receiver_base_start);
        alloc.free(self.checkpoint.receiver_base_end);
        alloc.free(self.checkpoint.merged_start);
        alloc.free(self.checkpoint.merged_end);
        if (self.checkpoint.page_source_catalogs) |catalogs| {
            var owned = catalogs;
            owned.deinit(alloc);
        }
    }
};

pub const SplitAcknowledgement = struct {
    transition_id: u64,
    attempt_epoch: u64,
    destination_group_id: u64,
    delta_sequence: u64,
};

// A receipt must name the exact attempt it acknowledged. Inferring a
// missing epoch from the current transition can credit a later retry.
fn decodeSplitAcknowledgement(raw: []const u8) !SplitAcknowledgement {
    if (raw.len != 32) return error.InvalidSplitAcknowledgement;
    return .{
        .transition_id = std.mem.readInt(u64, raw[0..8], .little),
        .attempt_epoch = std.mem.readInt(u64, raw[8..16], .little),
        .destination_group_id = std.mem.readInt(u64, raw[16..24], .little),
        .delta_sequence = std.mem.readInt(u64, raw[24..32], .little),
    };
}

pub const SplitTerminalOutcome = enum(u8) {
    finalized = 1,
    rolled_back = 2,
};

/// Bounded durable idempotency fence for a completed source split. The
/// source-local epoch orders attempts; transition IDs remain opaque identities.
pub const AppliedSplitTerminal = struct {
    transition_id: u64,
    attempt_epoch: u64,
    destination_group_id: u64,
    split_key: []const u8,
    outcome: SplitTerminalOutcome,
};

pub fn validateSplitIdentity(state: AppliedSplitState, transition_id: u64, attempt_epoch: u64, destination_group_id: u64, split_key: ?[]const u8) !void {
    if (state.transition_id != transition_id or state.attempt_epoch != attempt_epoch or state.new_shard_id != destination_group_id)
        return error.ConflictingSplitTransition;
    if (split_key) |expected| {
        if (!std.mem.eql(u8, state.split_key, expected)) return error.ConflictingSplitTransition;
    }
}

pub fn validateSplitTerminalIdentity(terminal: AppliedSplitTerminal, transition_id: u64, attempt_epoch: u64, destination_group_id: u64, split_key: ?[]const u8) !void {
    if (terminal.transition_id != transition_id or terminal.attempt_epoch != attempt_epoch or terminal.destination_group_id != destination_group_id)
        return error.ConflictingSplitTransition;
    if (split_key) |expected| {
        if (!std.mem.eql(u8, terminal.split_key, expected)) return error.ConflictingSplitTransition;
    }
}

pub fn currentRange(store: *docstore.DocStore, alloc: std.mem.Allocator, group_id: u64) !AppliedDataRange {
    var txn = try store.beginReadTxn();
    defer txn.abort();
    return try currentRangeTxn(&txn, alloc, group_id);
}

pub fn hasCurrentRangeTxn(txn: *docstore.DocStore.Txn, alloc: std.mem.Allocator, group_id: u64) !bool {
    const key = try groupRangeKeyAlloc(alloc, group_id);
    defer alloc.free(key);
    _ = txn.getLeased(key) catch |err| switch (err) {
        error.NotFound => return false,
        else => return err,
    };
    return true;
}

pub fn hasCurrentRange(store: *docstore.DocStore, alloc: std.mem.Allocator, group_id: u64) !bool {
    const key = try groupRangeKeyAlloc(alloc, group_id);
    defer alloc.free(key);
    const raw = store.get(alloc, key) catch |err| switch (err) {
        error.NotFound => return false,
        else => return err,
    };
    alloc.free(raw);
    return true;
}

pub fn currentRaftBatchProtocolVersion(
    store: *docstore.DocStore,
    alloc: std.mem.Allocator,
    group_id: u64,
) !u16 {
    const key = try groupRaftBatchProtocolKeyAlloc(alloc, group_id);
    defer alloc.free(key);
    const value = store.get(alloc, key) catch |err| switch (err) {
        error.NotFound => return 0,
        else => return err,
    };
    defer alloc.free(value);
    if (value.len != @sizeOf(u16)) return error.InvalidRaftBatchProtocolVersion;
    const version = std.mem.readInt(u16, value[0..2], .little);
    if (!data_raft_protocol.validBatchBarrier(version))
        return error.InvalidRaftBatchProtocolVersion;
    return version;
}

pub fn snapshotProtocolVersion(txn: *docstore.DocStore.Txn, group_id: u64) !u16 {
    var buf: [96]u8 = undefined;
    const key = try std.fmt.bufPrint(&buf, protocol_key_format, .{group_id});
    const raw = txn.get(key) catch |err| switch (err) {
        error.NotFound => return 0,
        else => return err,
    };
    if (raw.len != 2) return error.InvalidRaftBatchProtocolVersion;
    const version = std.mem.readInt(u16, raw[0..2], .little);
    if (!data_raft_protocol.validBatchBarrier(version)) return error.InvalidRaftBatchProtocolVersion;
    return version;
}

pub fn snapshotRequiresNativePrimary(txn: *docstore.DocStore.Txn, group_id: u64) !bool {
    return try snapshotProtocolVersion(txn, group_id) >= data_raft_protocol.batch_native_snapshot_protocol_version;
}

pub fn dupeRangeAlloc(alloc: std.mem.Allocator, byte_range: AppliedDataRange) !AppliedDataRange {
    const start = try alloc.dupe(u8, byte_range.start);
    errdefer if (start.len > 0) alloc.free(start);
    const end = try alloc.dupe(u8, byte_range.end);
    return .{ .start = start, .end = end };
}

fn currentRangeTxn(txn: *docstore.DocStore.Txn, alloc: std.mem.Allocator, group_id: u64) !AppliedDataRange {
    return (try declaredRangeTxn(txn, alloc, group_id)) orelse .{ .start = "", .end = "" };
}

fn declaredRangeTxn(txn: *docstore.DocStore.Txn, alloc: std.mem.Allocator, group_id: u64) !?AppliedDataRange {
    const key = try groupRangeKeyAlloc(alloc, group_id);
    defer alloc.free(key);
    const raw = txn.get(key) catch |err| switch (err) {
        error.NotFound => return null,
        else => return err,
    };
    return try range_state.decodeRangeAlloc(alloc, raw);
}

pub fn groupState(store: *docstore.DocStore, alloc: std.mem.Allocator, group_id: u64) ![]AppliedDataKV {
    var txn = try store.beginReadTxn();
    defer txn.abort();
    return try groupStateTxn(&txn, alloc, group_id);
}

fn groupStateTxn(txn: *docstore.DocStore.Txn, alloc: std.mem.Allocator, group_id: u64) ![]AppliedDataKV {
    const logical_prefix = try groupDocumentPrefixAlloc(alloc, group_id);
    defer alloc.free(logical_prefix);
    const lower = try internal_keys.documentRangeLowerAlloc(alloc, logical_prefix);
    defer alloc.free(lower);
    const upper = (try internal_keys.documentRangeUpperAlloc(alloc, logical_prefix)) orelse return &.{};
    defer alloc.free(upper);

    return try collectGroupDocumentsInPhysicalRangeTxn(txn, alloc, group_id, lower, upper);
}

pub fn replaceGroupSnapshot(
    store: *docstore.DocStore,
    alloc: std.mem.Allocator,
    group_id: u64,
    byte_range: AppliedDataRange,
    entries: []const AppliedDataKV,
) !void {
    try replaceGroupSnapshotWithMetadata(store, alloc, group_id, byte_range, entries, &.{});
}

pub fn replaceGroupSnapshotWithMetadata(
    store: *docstore.DocStore,
    alloc: std.mem.Allocator,
    group_id: u64,
    byte_range: AppliedDataRange,
    entries: []const AppliedDataKV,
    metadata_writes: []const docstore.KVPair,
) !void {
    try replaceGroupSnapshotWithMetadataAndDeletes(store, alloc, group_id, byte_range, entries, metadata_writes, &.{});
}

fn replaceGroupSnapshotWithMetadataAndDeletes(
    store: *docstore.DocStore,
    alloc: std.mem.Allocator,
    group_id: u64,
    byte_range: AppliedDataRange,
    entries: []const AppliedDataKV,
    metadata_writes: []const docstore.KVPair,
    metadata_deletes: []const []const u8,
) !void {
    const logical_prefix = try groupDocumentPrefixAlloc(alloc, group_id);
    defer alloc.free(logical_prefix);
    const lower = try internal_keys.documentRangeLowerAlloc(alloc, logical_prefix);
    defer alloc.free(lower);
    const upper = (try internal_keys.documentRangeUpperAlloc(alloc, logical_prefix)) orelse return error.InvalidAppliedDataRange;
    defer alloc.free(upper);

    const existing = try store.scanRangeKeys(alloc, lower, upper);
    defer {
        for (existing) |key| alloc.free(key);
        alloc.free(existing);
    }
    var txn = try store.beginWriteTxn();
    errdefer txn.abort();
    for (existing) |key| try txn.delete(key);
    for (metadata_deletes) |key| try txn.delete(key);

    const encoded_range = try range_state.encodeRangeAlloc(alloc, byte_range);
    defer alloc.free(encoded_range);
    {
        const range_key = try groupRangeKeyAlloc(alloc, group_id);
        defer alloc.free(range_key);
        try txn.put(range_key, encoded_range);
    }
    for (entries) |entry| {
        const document_key = try groupDocumentStoreKeyAlloc(alloc, group_id, entry.key);
        defer alloc.free(document_key);
        try txn.put(document_key, entry.value);
    }
    for (metadata_writes) |write| try txn.put(write.key, write.value);
    try txn.commit();
}

pub const GroupSnapshotComparison = struct {
    contains_projected_keys: bool,
    equal: bool,
};

/// Compares a sorted candidate with the durable projection without copying
/// projected values. The read transaction pins one coherent store generation.
pub fn compareGroupSnapshot(
    store: *docstore.DocStore,
    alloc: std.mem.Allocator,
    group_id: u64,
    byte_range: AppliedDataRange,
    candidate: []const AppliedDataKV,
) !GroupSnapshotComparison {
    const logical_prefix = try groupDocumentPrefixAlloc(alloc, group_id);
    defer alloc.free(logical_prefix);
    const lower = try internal_keys.documentRangeLowerAlloc(alloc, logical_prefix);
    defer alloc.free(lower);
    const upper = (try internal_keys.documentRangeUpperAlloc(alloc, logical_prefix)) orelse
        return .{ .contains_projected_keys = candidate.len == 0, .equal = candidate.len == 0 };
    defer alloc.free(upper);

    var txn = try store.beginReadTxn();
    defer txn.abort();
    var cursor = try txn.openCursor();
    defer cursor.close();
    cursor.setUpperBound(upper);

    var equal = true;
    var equal_index: usize = 0;
    var contains_index: usize = 0;
    var entry = try cursor.seekAtOrAfter(lower);
    while (entry) |kv| : (entry = try cursor.next()) {
        if (std.mem.order(u8, kv.key, upper) != .lt) break;
        const logical_key = (try internal_keys.decodePrimaryDocumentKeyAlloc(alloc, kv.key)) orelse continue;
        defer alloc.free(logical_key);
        if (!std.mem.startsWith(u8, logical_key, logical_prefix)) continue;
        const key = logical_key[logical_prefix.len..];

        if (equal_index >= candidate.len or
            !std.mem.eql(u8, candidate[equal_index].key, key) or
            !std.mem.eql(u8, candidate[equal_index].value, kv.value))
        {
            equal = false;
        }
        equal_index += 1;

        if (std.mem.order(u8, key, byte_range.start) == .lt) continue;
        if (byte_range.end.len > 0 and std.mem.order(u8, key, byte_range.end) != .lt) continue;
        while (contains_index < candidate.len and std.mem.order(u8, candidate[contains_index].key, key) == .lt)
            contains_index += 1;
        if (contains_index == candidate.len or !std.mem.eql(u8, candidate[contains_index].key, key))
            return .{ .contains_projected_keys = false, .equal = false };
    }
    if (equal_index != candidate.len) equal = false;
    return .{ .contains_projected_keys = true, .equal = equal };
}

pub fn currentSplitState(store: *docstore.DocStore, alloc: std.mem.Allocator, group_id: u64) !?AppliedSplitState {
    var probe = try store.beginProbeTxn();
    defer probe.abort();
    return currentSplitStateTxn(&probe, alloc, group_id);
}

pub fn currentSplitStateTxn(probe: *docstore.DocStore.Txn, alloc: std.mem.Allocator, group_id: u64) !?AppliedSplitState {
    const raw = (try probeMetadata(probe, alloc, group_id, groupSplitStateKeyAlloc)) orelse return null;
    const decoded = try decodeSplitStateAlloc(alloc, raw);
    if (decoded.phase == .none) {
        freeSplitState(alloc, decoded);
        return null;
    }
    return decoded;
}

pub fn freeSplitState(alloc: std.mem.Allocator, state: AppliedSplitState) void {
    if (state.split_key.len > 0) alloc.free(@constCast(state.split_key));
    if (state.original_range_end.len > 0) alloc.free(@constCast(state.original_range_end));
}

pub fn currentMergeSourceState(
    store: *docstore.DocStore,
    alloc: std.mem.Allocator,
    group_id: u64,
) !?AppliedMergeSourceState {
    var probe = try store.beginProbeTxn();
    defer probe.abort();
    return mergeSourceStateAt(&probe, alloc, group_id);
}

fn mergeSourceStateAt(probe: *docstore.DocStore.Txn, alloc: std.mem.Allocator, group_id: u64) !?AppliedMergeSourceState {
    const raw = (try probeMetadata(probe, alloc, group_id, groupMergeSourceStateKeyAlloc)) orelse return null;
    return try decodeMergeSourceState(raw);
}

pub fn currentMergeReceiverState(
    store: *docstore.DocStore,
    alloc: std.mem.Allocator,
    group_id: u64,
) !?merge_state.State {
    var probe = try store.beginProbeTxn();
    defer probe.abort();
    return currentMergeReceiverStateTxn(&probe, alloc, group_id);
}

pub fn currentMergeReceiverStateTxn(probe: *docstore.DocStore.Txn, alloc: std.mem.Allocator, group_id: u64) !?merge_state.State {
    const raw = (try probeMetadata(probe, alloc, group_id, groupMergeReceiverStateKeyAlloc)) orelse return null;
    return try merge_state.decodeAlloc(alloc, raw);
}

pub fn freeGroupStateEntries(alloc: std.mem.Allocator, entries: []AppliedDataKV) void {
    for (entries) |entry| {
        alloc.free(@constCast(entry.key));
        alloc.free(@constCast(entry.value));
    }
    alloc.free(entries);
}

pub fn freeHandoff(alloc: std.mem.Allocator, handoff: SplitHandoff) void {
    range_state.freeRange(alloc, handoff.byte_range);
    freeSplitState(alloc, handoff.split_state);
    freeGroupStateEntries(alloc, handoff.entries);
}

pub fn freeHandoffMetadata(alloc: std.mem.Allocator, handoff: SplitHandoffMetadata) void {
    range_state.freeRange(alloc, handoff.byte_range);
    freeSplitState(alloc, handoff.split_state);
}

pub fn currentSplitDeltaSequence(store: *docstore.DocStore, alloc: std.mem.Allocator, group_id: u64) !u64 {
    var txn = try store.beginReadTxn();
    defer txn.abort();
    return currentSplitDeltaSequenceTxn(&txn, alloc, group_id);
}

pub fn currentSplitDeltaSequenceTxn(txn: *docstore.DocStore.Txn, alloc: std.mem.Allocator, group_id: u64) !u64 {
    const key = try groupSplitDeltaSeqKeyAlloc(alloc, group_id);
    defer alloc.free(key);
    const raw = txn.getLeased(key) catch |err| switch (err) {
        error.NotFound => return 0,
        else => return err,
    };
    if (raw.len != 8) return error.InvalidSplitDeltaSequence;
    return std.mem.readInt(u64, raw[0..8], .little);
}

pub fn currentSplitAcknowledgement(store: *docstore.DocStore, alloc: std.mem.Allocator, group_id: u64) !?SplitAcknowledgement {
    var txn = try store.beginReadTxn();
    defer txn.abort();
    return currentSplitAcknowledgementTxn(&txn, alloc, group_id);
}

pub fn currentSplitAcknowledgementTxn(txn: *docstore.DocStore.Txn, alloc: std.mem.Allocator, group_id: u64) !?SplitAcknowledgement {
    const key = try groupSplitAcknowledgementKeyAlloc(alloc, group_id);
    defer alloc.free(key);
    const raw = txn.getLeased(key) catch |err| switch (err) {
        error.NotFound => return null,
        else => return err,
    };
    return try decodeSplitAcknowledgement(raw);
}

pub fn currentSplitTerminal(store: *docstore.DocStore, alloc: std.mem.Allocator, group_id: u64) !?AppliedSplitTerminal {
    var probe = try store.beginProbeTxn();
    defer probe.abort();
    return currentSplitTerminalTxn(&probe, alloc, group_id);
}

pub fn currentSplitTerminalTxn(probe: *docstore.DocStore.Txn, alloc: std.mem.Allocator, group_id: u64) !?AppliedSplitTerminal {
    const raw = (try probeMetadata(probe, alloc, group_id, groupSplitTerminalKeyAlloc)) orelse return null;
    return try decodeSplitTerminalAlloc(alloc, raw);
}

fn probeMetadata(probe: *docstore.DocStore.Txn, alloc: std.mem.Allocator, group_id: u64, comptime keyAlloc: fn (std.mem.Allocator, u64) anyerror![]u8) !?[]const u8 {
    const key = try keyAlloc(alloc, group_id);
    defer alloc.free(key);
    return probe.get(key) catch |err| switch (err) {
        error.NotFound => null,
        else => return err,
    };
}

/// The apply-store shard lock keeps the live projection fixed for this probe.
pub fn observeBatchAdmission(store: *docstore.DocStore, alloc: std.mem.Allocator, group_id: u64) !@import("../../storage/data_raft_projection_wire.zig").BatchAdmission {
    var probe = try store.beginProbeTxn();
    defer probe.abort();
    var observation: @import("../../storage/data_raft_projection_wire.zig").BatchAdmission = .{
        .protocol_version = try snapshotProtocolVersion(&probe, group_id),
    };
    if (try currentSplitStateTxn(&probe, alloc, group_id)) |state| {
        freeSplitState(alloc, state);
        observation.split_active = true;
        return observation;
    }
    if (try currentSplitTerminalTxn(&probe, alloc, group_id)) |terminal| {
        defer freeSplitTerminal(alloc, terminal);
        observation.split_finalized = terminal.outcome == .finalized;
    }
    if (try mergeSourceStateAt(&probe, alloc, group_id)) |source| {
        observation.merge_source_blocked = source.phase != .rolled_back;
        if (observation.merge_source_blocked) return observation;
    }
    observation.merge_receiver = try currentMergeReceiverStateTxn(&probe, alloc, group_id);
    return observation;
}

pub fn freeSplitTerminal(alloc: std.mem.Allocator, terminal: AppliedSplitTerminal) void {
    if (terminal.split_key.len > 0) alloc.free(@constCast(terminal.split_key));
}

pub fn captureSplitHandoff(store: *docstore.DocStore, alloc: std.mem.Allocator, group_id: u64) !SplitHandoff {
    const metadata = try captureSplitHandoffMetadata(store, alloc, group_id);
    errdefer freeHandoffMetadata(alloc, metadata);
    const entries = try groupStateInRange(store, alloc, group_id, metadata.byte_range);
    return .{
        .byte_range = metadata.byte_range,
        .split_state = metadata.split_state,
        .base_delta_sequence = metadata.base_delta_sequence,
        .entries = entries,
    };
}

pub fn captureSplitHandoffMetadata(
    store: *docstore.DocStore,
    alloc: std.mem.Allocator,
    group_id: u64,
) !SplitHandoffMetadata {
    const split_state = (try currentSplitState(store, alloc, group_id)) orelse return error.SplitInProgress;
    errdefer freeSplitState(alloc, split_state);

    try shard_mod.validateFinalizeSplit(.{
        .phase = split_state.phase,
        .split_key = split_state.split_key,
        .new_shard_id = split_state.new_shard_id,
        .started_at = 0,
        .original_range_end = split_state.original_range_end,
    });

    const byte_range: AppliedDataRange = .{
        .start = try alloc.dupe(u8, split_state.split_key),
        .end = try alloc.dupe(u8, split_state.original_range_end),
    };
    errdefer range_state.freeRange(alloc, byte_range);

    return .{
        .byte_range = byte_range,
        .split_state = split_state,
        .base_delta_sequence = try currentSplitDeltaSequence(store, alloc, group_id),
    };
}

pub fn listDeltasAfter(store: *docstore.DocStore, alloc: std.mem.Allocator, group_id: u64, after_seq: u64) ![]SplitDelta {
    return try listDeltasPage(store, alloc, group_id, after_seq, std.math.maxInt(u64), std.math.maxInt(usize), std.math.maxInt(usize));
}

pub fn listDeltasPage(
    store: *docstore.DocStore,
    alloc: std.mem.Allocator,
    group_id: u64,
    after_seq: u64,
    through_seq: u64,
    max_entries: usize,
    max_bytes: usize,
) ![]SplitDelta {
    if (max_entries == 0 or max_bytes == 0 or after_seq >= through_seq)
        return try alloc.alloc(SplitDelta, 0);
    const prefix = try groupSplitDeltaPrefixAlloc(alloc, group_id);
    defer alloc.free(prefix);
    const after_key = if (after_seq == 0) null else try groupSplitDeltaKeyAlloc(alloc, group_id, after_seq);
    defer if (after_key) |key| alloc.free(key);
    const all = try store.scanPrefixPage(alloc, prefix, after_key, max_entries);
    defer {
        for (all) |kv| {
            alloc.free(kv.key);
            alloc.free(kv.value);
        }
        alloc.free(all);
    }

    var results = std.ArrayListUnmanaged(SplitDelta).empty;
    errdefer {
        for (results.items) |*delta| shard_mod.freeDelta(alloc, delta);
        results.deinit(alloc);
    }

    var used_bytes: usize = 0;
    for (all) |kv| {
        const seq = parseSplitDeltaSeq(group_id, kv.key) orelse continue;
        if (seq <= after_seq) continue;
        if (seq > through_seq) break;
        const encoded_bytes = std.math.add(usize, kv.key.len, kv.value.len) catch return error.OutOfMemory;
        if (results.items.len > 0 and encoded_bytes > max_bytes -| used_bytes)
            break;
        const decoded = try shard_mod.decodeSplitDeltaAlloc(alloc, seq, kv.value);
        errdefer {
            var cleanup = decoded;
            shard_mod.freeDelta(alloc, &cleanup);
        }
        try results.append(alloc, decoded);
        used_bytes +|= encoded_bytes;
        if (results.items.len >= max_entries) break;
    }
    return try results.toOwnedSlice(alloc);
}

pub fn applyHandoff(store: *docstore.DocStore, alloc: std.mem.Allocator, group_id: u64, handoff: SplitHandoff) !void {
    var writes = std.ArrayListUnmanaged(docstore.KVPair).empty;
    defer {
        for (writes.items) |write| alloc.free(@constCast(write.key));
        writes.deinit(alloc);
    }

    const range_key = try groupRangeKeyAlloc(alloc, group_id);
    const encoded_range = try range_state.encodeRangeAlloc(alloc, handoff.byte_range);
    defer alloc.free(encoded_range);
    try writes.append(alloc, .{ .key = range_key, .value = encoded_range });

    for (handoff.entries) |entry| {
        const key = try groupDocumentStoreKeyAlloc(alloc, group_id, entry.key);
        try writes.append(alloc, .{ .key = key, .value = entry.value });
    }

    const deletes: []const []const u8 = &.{};
    try store.putBatch(writes.items, deletes);
}

pub fn applyDeltas(store: *docstore.DocStore, alloc: std.mem.Allocator, group_id: u64, deltas: []const SplitDelta) !void {
    const target_range = try currentRange(store, alloc, group_id);
    defer range_state.freeRange(alloc, target_range);

    for (deltas) |delta| {
        var writes = std.ArrayListUnmanaged(docstore.KVPair).empty;
        defer {
            for (writes.items) |write| alloc.free(@constCast(write.key));
            writes.deinit(alloc);
        }
        for (delta.writes) |write| {
            const logical_key = (try internal_keys.decodePrimaryDocumentKeyAlloc(alloc, write.key)) orelse continue;
            defer alloc.free(logical_key);
            const doc_key = stripAnyGroupDocumentPrefixAlloc(alloc, logical_key) catch continue;
            defer alloc.free(doc_key);
            if (!target_range.contains(doc_key)) continue;
            const remapped_key = try groupDocumentStoreKeyAlloc(alloc, group_id, doc_key);
            try writes.append(alloc, .{ .key = remapped_key, .value = write.value });
        }

        var del_keys = std.ArrayListUnmanaged([]const u8).empty;
        defer {
            for (del_keys.items) |key| alloc.free(@constCast(key));
            del_keys.deinit(alloc);
        }
        for (delta.deletes) |key| {
            const logical_key = (try internal_keys.decodePrimaryDocumentKeyAlloc(alloc, key)) orelse continue;
            defer alloc.free(logical_key);
            const doc_key = stripAnyGroupDocumentPrefixAlloc(alloc, logical_key) catch continue;
            defer alloc.free(doc_key);
            if (!target_range.contains(doc_key)) continue;
            try del_keys.append(alloc, try groupDocumentStoreKeyAlloc(alloc, group_id, doc_key));
        }

        try store.putBatch(writes.items, del_keys.items);
    }
}

pub fn buildSnapshot(store: *docstore.DocStore, alloc: std.mem.Allocator, group_id: u64) ![]u8 {
    var txn = try store.beginReadTxn();
    defer txn.abort();
    return try buildSnapshotTxn(&txn, alloc, group_id);
}

pub fn buildSnapshotTxn(txn: *docstore.DocStore.Txn, alloc: std.mem.Allocator, group_id: u64) ![]u8 {
    var out: std.Io.Writer.Allocating = .init(alloc);
    errdefer out.deinit();
    try writeSnapshotTxn(txn, alloc, group_id, &out.writer, null);
    return try out.toOwnedSlice();
}

pub fn writeSnapshotTxn(
    txn: *docstore.DocStore.Txn,
    alloc: std.mem.Allocator,
    group_id: u64,
    writer: *std.Io.Writer,
    cancelled: ?*const std.atomic.Value(bool),
) !void {
    if (cancelled) |flag| if (flag.load(.acquire)) return error.SnapshotBuildCancelled;
    if (try snapshotRequiresNativePrimary(txn, group_id)) return error.NativeSnapshotRequired;
    const byte_range = try currentRangeTxn(txn, alloc, group_id);
    defer range_state.freeRange(alloc, byte_range);
    try writer.writeAll(group_snapshot_magic);
    try writer.writeByte(group_snapshot_version);
    try writeSnapshotBytes(writer, byte_range.start);
    try writeSnapshotBytes(writer, byte_range.end);
    try writeGroupDocumentsTxn(txn, alloc, group_id, writer, cancelled);
    var controls = SnapshotControlWriter{ .writer = writer };
    try visitGroupControlsTxn(txn, alloc, group_id, cancelled, &controls);
    try writer.writeByte(0);
}

/// Native-authoritative snapshots retain the same ordered control stream, but
/// transport the primary checkpoint once instead of also copying API rows.
/// The caller streams exactly native_size bytes immediately after this prefix.
pub fn writeNativeSnapshotPrefixTxn(
    txn: *docstore.DocStore.Txn,
    alloc: std.mem.Allocator,
    group_id: u64,
    writer: *std.Io.Writer,
    native_size: u64,
    cancelled: ?*const std.atomic.Value(bool),
    native_range: ?AppliedDataRange,
) !void {
    if (native_size == 0) return error.InvalidGroupStateSnapshot;
    if (cancelled) |flag| if (flag.load(.acquire)) return error.SnapshotBuildCancelled;
    const projected = try declaredRangeTxn(txn, alloc, group_id);
    defer if (projected) |range| range_state.freeRange(alloc, range);
    if (projected) |range| if (native_range) |expected| {
        if (!std.mem.eql(u8, range.start, expected.start) or !std.mem.eql(u8, range.end, expected.end))
            return error.SnapshotRangeMismatch;
    };
    const byte_range: AppliedDataRange = projected orelse native_range orelse .{ .start = "", .end = "" };
    try writer.writeAll(group_snapshot_magic);
    try writer.writeByte(group_native_snapshot_version);
    try writeSnapshotBytes(writer, byte_range.start);
    try writeSnapshotBytes(writer, byte_range.end);
    try writer.writeByte(0); // No duplicate logical document corpus.
    var controls = SnapshotControlWriter{ .writer = writer };
    try visitGroupControlsTxn(txn, alloc, group_id, cancelled, &controls);
    try writer.writeByte(0);
    var size: [8]u8 = undefined;
    std.mem.writeInt(u64, &size, native_size, .little);
    try writer.writeAll(&size);
}

const SnapshotControlWriter = struct {
    writer: *std.Io.Writer,

    fn append(self: *@This(), entry: AppliedDataKV) !void {
        try self.writer.writeByte(1);
        try writeSnapshotBytes(self.writer, entry.key);
        try writeSnapshotBytes(self.writer, entry.value);
    }
};

fn writeGroupDocumentsTxn(
    txn: *docstore.DocStore.Txn,
    alloc: std.mem.Allocator,
    group_id: u64,
    writer: *std.Io.Writer,
    cancelled: ?*const std.atomic.Value(bool),
) !void {
    const logical_prefix = try groupDocumentPrefixAlloc(alloc, group_id);
    defer alloc.free(logical_prefix);
    const lower = try internal_keys.documentRangeLowerAlloc(alloc, logical_prefix);
    defer alloc.free(lower);
    const upper = (try internal_keys.documentRangeUpperAlloc(alloc, logical_prefix)) orelse {
        try writer.writeByte(0);
        return;
    };
    defer alloc.free(upper);

    var cur = try txn.openCursor();
    defer cur.close();
    cur.setUpperBound(upper);
    var entry = try cur.seekAtOrAfter(lower);
    while (entry) |kv| : (entry = try cur.next()) {
        if (cancelled) |flag| if (flag.load(.acquire)) return error.SnapshotBuildCancelled;
        if (std.mem.order(u8, kv.key, upper) != .lt) break;
        const logical_key = (try internal_keys.decodePrimaryDocumentKeyAlloc(alloc, kv.key)) orelse continue;
        defer alloc.free(logical_key);
        if (!std.mem.startsWith(u8, logical_key, logical_prefix)) continue;
        try writer.writeByte(1);
        try writeSnapshotBytes(writer, logical_key[logical_prefix.len..]);
        try writeSnapshotBytes(writer, kv.value);
    }
    try writer.writeByte(0);
}

fn writeSnapshotBytes(writer: *std.Io.Writer, bytes: []const u8) !void {
    try writeSnapshotU32(writer, try snapshotLength(bytes.len));
    try writer.writeAll(bytes);
}

fn writeSnapshotU32(writer: *std.Io.Writer, value: u32) !void {
    var encoded: [4]u8 = undefined;
    std.mem.writeInt(u32, &encoded, value, .little);
    try writer.writeAll(&encoded);
}

pub const GroupStateSnapshot = struct {
    byte_range: AppliedDataRange,
    entries: []AppliedDataKV,
    controls: []AppliedDataKV,

    pub fn deinit(self: *GroupStateSnapshot, alloc: std.mem.Allocator) void {
        range_state.freeRange(alloc, self.byte_range);
        freeGroupStateEntries(alloc, self.entries);
        freeGroupStateEntries(alloc, self.controls);
        self.* = undefined;
    }
};

pub const GroupStateSnapshotView = struct {
    byte_range: AppliedDataRange,
    entries: []AppliedDataKV,
    controls: []AppliedDataKV,

    pub fn deinit(self: *GroupStateSnapshotView, alloc: std.mem.Allocator) void {
        alloc.free(self.entries);
        alloc.free(self.controls);
        self.* = undefined;
    }
};

// Routing moves to the left interval at START. The native primary and
// copy projection retain both intervals until the handoff is finalized.
fn snapshotDocumentRange(group: u64, routed: AppliedDataRange, state: ?AppliedSplitState) !AppliedDataRange {
    const active = state orelse return routed;
    if (active.new_shard_id == 0 or active.new_shard_id == group or
        !std.mem.lessThan(u8, routed.start, active.split_key) or
        (active.original_range_end.len != 0 and !std.mem.lessThan(u8, active.split_key, active.original_range_end)))
        return error.InvalidGroupStateSnapshot;
    switch (active.phase) {
        .splitting, .finalizing => {
            if (!std.mem.eql(u8, routed.end, active.split_key)) return error.InvalidGroupStateSnapshot;
            return .{ .start = routed.start, .end = active.original_range_end };
        },
        .prepare, .rolling_back => {
            if (!std.mem.eql(u8, routed.end, active.original_range_end)) return error.InvalidGroupStateSnapshot;
            return routed;
        },
        .none => return error.InvalidGroupStateSnapshot,
    }
}

pub const GroupStateSnapshotStream = struct {
    encoded: []const u8,
    byte_range: AppliedDataRange,
    entries_pos: usize,
    controls_pos: usize,
    first_entry_key: ?[]const u8,
    last_entry_key: ?[]const u8,
    native_primary: ?[]const u8 = null,
    /// Present only while the receiver consumes a native body separately
    /// from its range and projection controls. Never a synthetic byte slice.
    streamed_native_size: ?u64 = null,
    control_replay: ?ControlReplay = null,

    /// Buffered projection readers return whole encoded records. A block is
    /// borrowed only until the next refill, never beyond an iterator pass.
    /// Positions are byte offsets in the original authenticated projection.
    pub const ControlReplay = struct {
        context: *anyopaque,
        refill: *const fn (*anyopaque, usize) anyerror![]const u8,
    };

    pub fn hasNative(self: GroupStateSnapshotStream) bool {
        return self.native_primary != null or self.streamed_native_size != null;
    }

    /// A split's original end may borrow a replay block. Consume it before
    /// the next controls pass, or use documentRangeOwned across a replay.
    pub fn documentRange(self: @This(), group: u64) !AppliedDataRange {
        var cursor = self.controls();
        while (try cursor.next()) |control| {
            if ((groupControlKind(group, control.key) orelse return error.InvalidGroupStateSnapshot) == .split_state)
                return snapshotDocumentRange(group, self.byte_range, try decodeSplitStateBorrowed(control.value));
        }
        return self.byte_range;
    }

    pub fn documentRangeOwned(self: @This(), alloc: std.mem.Allocator, group: u64) !AppliedDataRange {
        const range = try self.documentRange(group);
        const start = try alloc.dupe(u8, range.start);
        errdefer alloc.free(start);
        return .{ .start = start, .end = try alloc.dupe(u8, range.end) };
    }

    pub const Iterator = struct {
        encoded: []const u8,
        pos: usize,
        finished: bool = false,

        replay: ?ControlReplay = null,
        offset: usize = 0,

        fn needsRefill(self: Iterator) bool {
            return self.replay != null and self.pos == self.encoded.len;
        }

        pub fn next(self: *Iterator) !?AppliedDataKV {
            if (self.finished) return null;
            if (self.needsRefill()) {
                const source = self.replay.?;
                self.offset = try std.math.add(usize, self.offset, self.pos);
                self.encoded = try source.refill(source.context, self.offset);
                self.pos = 0;
            }
            if (self.pos >= self.encoded.len) return error.InvalidGroupStateSnapshot;
            const tag = self.encoded[self.pos];
            self.pos += 1;
            if (tag == 0) {
                if (self.replay != null and self.pos != self.encoded.len) return error.InvalidGroupStateSnapshot;
                self.finished = true;
                return null;
            }
            if (tag != 1) return error.InvalidGroupStateSnapshot;
            return .{
                .key = try readSnapshotBytesView(self.encoded, &self.pos),
                .value = try readSnapshotBytesView(self.encoded, &self.pos),
            };
        }
    };

    pub fn init(encoded: []const u8) !GroupStateSnapshotStream {
        return parse(encoded, .complete);
    }

    /// The prefix ends immediately after the native length. The staging
    /// owner must authenticate exactly that many bytes before installation.
    pub fn initNativeProjection(prefix: []const u8) !GroupStateSnapshotStream {
        return parse(prefix, .native_prefix);
    }

    /// The header stops after the empty entries list. Read controls from
    /// authenticated blocks instead of keeping the receipt history resident.
    pub fn initNativeReplay(header: []const u8, size: u64, replay: ControlReplay) !GroupStateSnapshotStream {
        if (size == 0) return error.InvalidGroupStateSnapshot;
        var result = try parse(header, .native_header);
        result.streamed_native_size = size;
        result.control_replay = replay;
        return result;
    }

    fn parse(encoded: []const u8, comptime mode: enum { complete, native_prefix, native_header }) !GroupStateSnapshotStream {
        if (encoded.len < group_snapshot_magic.len + 1 or
            !std.mem.eql(u8, encoded[0..group_snapshot_magic.len], group_snapshot_magic) or
            (encoded[group_snapshot_magic.len] != group_snapshot_version and
                encoded[group_snapshot_magic.len] != group_native_snapshot_version))
        {
            return error.InvalidGroupStateSnapshot;
        }
        var pos: usize = group_snapshot_magic.len + 1;
        const start = try readSnapshotBytesView(encoded, &pos);
        const end = try readSnapshotBytesView(encoded, &pos);
        const entries_pos = pos;
        var entry_iterator = Iterator{ .encoded = encoded, .pos = entries_pos };
        var first_entry_key: ?[]const u8 = null;
        var last_entry_key: ?[]const u8 = null;
        while (try entry_iterator.next()) |entry| {
            if (last_entry_key) |previous| {
                if (std.mem.order(u8, previous, entry.key) != .lt) return error.InvalidGroupStateSnapshot;
            } else {
                first_entry_key = entry.key;
            }
            last_entry_key = entry.key;
        }
        pos = entry_iterator.pos;
        const controls_pos = pos;
        if (mode != .native_header) try skipSnapshotTerminatedEntries(encoded, &pos);
        var native_primary: ?[]const u8 = null;
        var streamed_native_size: ?u64 = null;
        if (mode == .native_header) {
            if (encoded[group_snapshot_magic.len] != group_native_snapshot_version or first_entry_key != null)
                return error.InvalidGroupStateSnapshot;
        } else if (encoded[group_snapshot_magic.len] == group_native_snapshot_version) {
            if (first_entry_key != null or encoded.len - pos < 8) return error.InvalidGroupStateSnapshot;
            const len = std.mem.readInt(u64, encoded[pos..][0..8], .little);
            pos += 8;
            if (len == 0) return error.InvalidGroupStateSnapshot;
            switch (mode) {
                .complete => {
                    if (len != encoded.len - pos) return error.InvalidGroupStateSnapshot;
                    native_primary = encoded[pos..];
                    pos = encoded.len;
                },
                .native_prefix => streamed_native_size = len,
                .native_header => unreachable,
            }
        } else if (mode == .native_prefix) return error.InvalidGroupStateSnapshot;
        if (pos != encoded.len) return error.InvalidGroupStateSnapshot;
        return .{
            .encoded = encoded,
            .byte_range = .{ .start = start, .end = end },
            .entries_pos = entries_pos,
            .controls_pos = controls_pos,
            .first_entry_key = first_entry_key,
            .last_entry_key = last_entry_key,
            .native_primary = native_primary,
            .streamed_native_size = streamed_native_size,
        };
    }

    pub fn entries(self: GroupStateSnapshotStream) Iterator {
        return .{ .encoded = self.encoded, .pos = self.entries_pos };
    }

    pub fn returnManifest(self: GroupStateSnapshotStream) !?return_receipts.Manifest {
        var controls_it = self.controls();
        while (try controls_it.next()) |control| {
            if (std.mem.eql(u8, control.key, return_receipts.manifest_key))
                return try return_receipts.Manifest.decode(control.value);
        }
        return null;
    }

    pub fn batchProtocolVersion(self: GroupStateSnapshotStream, group_id: u64) !u16 {
        var it = self.controls();
        while (try it.next()) |entry| {
            if (groupControlKind(group_id, entry.key)) |kind| if (kind == .raft_batch_protocol) {
                if (entry.value.len != 2) return error.InvalidGroupStateSnapshot;
                return std.mem.readInt(u16, entry.value[0..2], .little);
            };
        }
        return 0;
    }

    pub fn withMissingNativeBounds(self: GroupStateSnapshotStream, alloc: std.mem.Allocator, bounds: AppliedDataRange) ![]u8 {
        if (self.native_primary == null or self.byte_range.start.len != 0 or self.byte_range.end.len != 0)
            return error.SnapshotRangeMismatch;
        const capacity = try std.math.add(usize, self.encoded.len, try std.math.add(usize, bounds.start.len, bounds.end.len));
        const encoded = try alloc.alloc(u8, capacity);
        errdefer alloc.free(encoded);
        const header = group_snapshot_magic.len + 1;
        var writer = std.Io.Writer.fixed(encoded);
        try writer.writeAll(self.encoded[0..header]);
        try writeSnapshotBytes(&writer, bounds.start);
        try writeSnapshotBytes(&writer, bounds.end);
        try writer.writeAll(self.encoded[self.entries_pos..]);
        return encoded;
    }

    pub fn controls(self: GroupStateSnapshotStream) Iterator {
        return .{ .encoded = self.encoded, .pos = self.controls_pos, .replay = self.control_replay };
    }
};

const SliceSnapshotIterator = struct {
    values: []const AppliedDataKV,
    index: usize = 0,

    fn next(self: *SliceSnapshotIterator) !?AppliedDataKV {
        if (self.index >= self.values.len) return null;
        defer self.index += 1;
        return self.values[self.index];
    }
};

pub fn decodeGroupStateSnapshotAlloc(alloc: std.mem.Allocator, encoded: []const u8) !GroupStateSnapshot {
    if (encoded.len < group_snapshot_magic.len + 1 or
        !std.mem.eql(u8, encoded[0..group_snapshot_magic.len], group_snapshot_magic))
    {
        return error.InvalidGroupStateSnapshot;
    }
    const snapshot_version = encoded[group_snapshot_magic.len];
    if (snapshot_version != group_snapshot_version) return error.InvalidGroupStateSnapshot;
    var pos: usize = group_snapshot_magic.len + 1;
    const start = try readSnapshotBytesAlloc(alloc, encoded, &pos);
    errdefer alloc.free(start);
    const end = try readSnapshotBytesAlloc(alloc, encoded, &pos);
    errdefer alloc.free(end);
    const entries = try readSnapshotTerminatedEntriesAlloc(alloc, encoded, &pos);
    errdefer freeGroupStateEntries(alloc, entries);
    const controls = try readSnapshotTerminatedEntriesAlloc(alloc, encoded, &pos);
    errdefer freeGroupStateEntries(alloc, controls);
    if (pos != encoded.len) return error.InvalidGroupStateSnapshot;
    return .{
        .byte_range = .{ .start = start, .end = end },
        .entries = entries,
        .controls = controls,
    };
}

pub fn decodeGroupStateSnapshotViewAlloc(alloc: std.mem.Allocator, encoded: []const u8) !GroupStateSnapshotView {
    if (encoded.len < group_snapshot_magic.len + 1 or
        !std.mem.eql(u8, encoded[0..group_snapshot_magic.len], group_snapshot_magic) or
        encoded[group_snapshot_magic.len] != group_snapshot_version)
    {
        return error.InvalidGroupStateSnapshot;
    }
    var pos: usize = group_snapshot_magic.len + 1;
    const start = try readSnapshotBytesView(encoded, &pos);
    const end = try readSnapshotBytesView(encoded, &pos);
    const entries = try readSnapshotTerminatedEntryViewsAlloc(alloc, encoded, &pos);
    errdefer alloc.free(entries);
    const controls = try readSnapshotTerminatedEntryViewsAlloc(alloc, encoded, &pos);
    errdefer alloc.free(controls);
    if (pos != encoded.len) return error.InvalidGroupStateSnapshot;
    return .{
        .byte_range = .{ .start = start, .end = end },
        .entries = entries,
        .controls = controls,
    };
}

/// Both fields own their bytes. A streamed receiver can inspect them after
/// the control block is reused without replaying the projection for each
/// lookup. Publication still validates the projection against the source.
pub const ProjectionControls = struct {
    protocol_version: u16,
    return_manifest: ?return_receipts.Manifest,
};

pub fn validateGroupStateSnapshotStream(alloc: std.mem.Allocator, group_id: u64, snapshot: GroupStateSnapshotStream) !void {
    _ = try inspectGroupStateSnapshotStream(alloc, group_id, snapshot);
}

pub fn inspectGroupStateSnapshotStream(alloc: std.mem.Allocator, group_id: u64, snapshot: GroupStateSnapshotStream) !ProjectionControls {
    const summary = try validateGroupStateSnapshotEntryBounds(
        alloc,
        group_id,
        snapshot.byte_range,
        snapshot.first_entry_key,
        snapshot.last_entry_key,
        snapshot.controls(),
    );
    const native_required = summary.protocol_version >= data_raft_protocol.batch_native_snapshot_protocol_version;
    if (native_required != snapshot.hasNative()) return error.InvalidGroupStateSnapshot;
    return summary;
}

pub fn installSnapshot(store: *docstore.DocStore, alloc: std.mem.Allocator, group_id: u64, encoded: []const u8) !void {
    try installSnapshotWithMetadata(store, alloc, group_id, encoded, &.{});
}

/// Imports a validated snapshot into a private, empty generation. Publication
/// is owned by the caller, so independently committed chunks cannot become
/// visible. Memory is bounded by one chunk of transformed keys and descriptors.
pub fn installSnapshotStreamIntoEmptyStore(
    store: *docstore.DocStore,
    alloc: std.mem.Allocator,
    group_id: u64,
    snapshot: GroupStateSnapshotStream,
    external_metadata_writes: []const docstore.KVPair,
) !void {
    if (snapshot.hasNative()) return error.NativeSnapshotRequired;
    try validateGroupStateSnapshotStream(alloc, group_id, snapshot);

    try installSnapshotProjectionIntoEmptyStore(store, alloc, group_id, snapshot, external_metadata_writes);
}

/// Fixed managed cohorts carry their primary separately and cannot apply
/// topology transitions. Restore their projection directly into the private
/// recipient generation from authenticated frames.
pub fn stageCohortProjection(store: *docstore.DocStore, alloc: std.mem.Allocator, group_id: u64, input: anytype, metadata: []const docstore.KVPair) !void {
    var magic: [group_snapshot_magic.len]u8 = undefined;
    try input.read(&magic);
    if (!std.mem.eql(u8, &magic, group_snapshot_magic) or try input.int(u8) != group_snapshot_version)
        return error.InvalidGroupStateSnapshot;
    const start = try readCohortBytes(alloc, input, 16 * 1024 * 1024);
    defer alloc.free(start);
    const end = try readCohortBytes(alloc, input, 16 * 1024 * 1024);
    defer alloc.free(end);
    const range: AppliedDataRange = .{ .start = start, .end = end };
    if (start.len != 0 and end.len != 0 and std.mem.order(u8, start, end) != .lt) return error.InvalidGroupStateSnapshot;
    var last: ?[]u8 = null;
    defer if (last) |key| alloc.free(key);
    var finished = false;
    while (!finished) {
        var txn = try store.beginWriteTxn();
        errdefer txn.abort();
        var batch_bytes: usize = 0;
        for (0..128) |_| {
            switch (try input.int(u8)) {
                0 => {
                    finished = true;
                    break;
                },
                1 => {},
                else => return error.InvalidGroupStateSnapshot,
            }
            const row = try readCohortBytes(alloc, input, 16 * 1024 * 1024);
            errdefer alloc.free(row);
            if (!range.contains(row) or (last != null and std.mem.order(u8, last.?, row) != .lt)) return error.InvalidGroupStateSnapshot;
            const value = try readCohortBytes(alloc, input, 16 * 1024 * 1024);
            defer alloc.free(value);
            const key = try groupDocumentStoreKeyAlloc(alloc, group_id, row);
            defer alloc.free(key);
            try txn.put(key, value);
            if (last) |prior| alloc.free(prior);
            last = row;
            batch_bytes += key.len + value.len;
            if (batch_bytes >= 4 * 1024 * 1024) break;
        }
        try txn.commit();
    }
    var txn = try store.beginWriteTxn();
    errdefer txn.abort();
    const control = try input.int(u8);
    if (control == 1) {
        const key = try readCohortBytes(alloc, input, 256);
        defer alloc.free(key);
        const value = try readCohortBytes(alloc, input, 2);
        defer alloc.free(value);
        const kind = groupControlKind(group_id, key) orelse return error.InvalidGroupStateSnapshot;
        if (kind != .raft_batch_protocol) return error.InvalidGroupStateSnapshot;
        try validateGroupControlEntry(alloc, group_id, .{ .key = key, .value = value });
        if (std.mem.readInt(u16, value[0..2], .little) >= data_raft_protocol.batch_native_snapshot_protocol_version or try input.int(u8) != 0)
            return error.InvalidGroupStateSnapshot;
        try txn.put(key, value);
    } else if (control != 0) return error.InvalidGroupStateSnapshot;
    try input.finish();
    const range_key = try groupRangeKeyAlloc(alloc, group_id);
    defer alloc.free(range_key);
    const range_value = try range_state.encodeRangeAlloc(alloc, range);
    defer alloc.free(range_value);
    try txn.put(range_key, range_value);
    for (metadata) |entry| try txn.put(entry.key, entry.value);
    try txn.commit();
    try store.sync(true);
}

fn readCohortBytes(alloc: std.mem.Allocator, input: anytype, limit: usize) ![]u8 {
    const length = try input.int(u32);
    if (length > limit) return error.InvalidGroupStateSnapshot;
    const bytes = try alloc.alloc(u8, length);
    errdefer alloc.free(bytes);
    try input.read(bytes);
    return bytes;
}

/// The source is the verified, unpublished native generation owned by the
/// caller. Both projections are prepared from that one checkpoint extraction.
pub fn installNativeSnapshotStreamIntoEmptyStore(
    store: *docstore.DocStore,
    alloc: std.mem.Allocator,
    group_id: u64,
    snapshot: GroupStateSnapshotStream,
    native_source: *docstore.DocStore,
    external_metadata_writes: []const docstore.KVPair,
) !void {
    if (!snapshot.hasNative()) return error.InvalidGroupStateSnapshot;
    try validateGroupStateSnapshotStream(alloc, group_id, snapshot);
    if (try snapshotStatementCut(alloc, group_id, snapshot, std.math.maxInt(u64))) |cut| {
        defer cut.deinit();
        var native_txn = try native_source.beginReadTxn();
        defer native_txn.abort();
        const receipts = @import("antfly_local_sources").storage_db_apply_receipts;
        const head = try receipts.readOrderedApplyReceiptTxn(&native_txn) orelse return error.InvalidTimelinePosition;
        if (!std.meta.eql(head, cut.effect)) return error.InvalidTimelinePosition;
        const owner = (try receipts.visibility.recoveryOwner(&native_txn)) orelse return error.MissingTimelineBaseline;
        if (!std.meta.eql(owner.lineage, cut.lineage)) return error.InvalidTimelineOwner;
        const progress = try receipts.visibility.Progress.load(&native_txn, owner);
        if (!std.meta.eql(progress.seal, cut.seal)) return error.InvalidTimelineOwner;
    }
    try installSnapshotProjectionIntoEmptyStore(store, alloc, group_id, snapshot, &.{});
    try reconcileAuthoritativeGroupDocumentsPaged(store, native_source, alloc, group_id, try snapshot.documentRange(group_id), external_metadata_writes, 512, 4 * 1024 * 1024);
}

fn installSnapshotProjectionIntoEmptyStore(
    store: *docstore.DocStore,
    alloc: std.mem.Allocator,
    group_id: u64,
    snapshot: GroupStateSnapshotStream,
    external_metadata_writes: []const docstore.KVPair,
) !void {
    const max_chunk_entries = 512;
    var writes: [max_chunk_entries]docstore.KVPair = undefined;
    var owned_keys: [max_chunk_entries][]u8 = undefined;
    var entries = snapshot.entries();
    var exhausted = false;
    while (!exhausted) {
        var len: usize = 0;
        defer for (owned_keys[0..len]) |key| alloc.free(key);
        while (len < writes.len) {
            const entry = (try entries.next()) orelse {
                exhausted = true;
                break;
            };
            const key = try groupDocumentStoreKeyAlloc(alloc, group_id, entry.key);
            owned_keys[len] = key;
            writes[len] = .{ .key = key, .value = entry.value };
            len += 1;
        }
        if (len > 0) try store.putBatch(writes[0..len], &.{});
    }

    var controls = snapshot.controls();
    exhausted = false;
    while (!exhausted) {
        var len: usize = 0;
        while (len < writes.len) {
            const control = (try controls.next()) orelse {
                exhausted = true;
                break;
            };
            writes[len] = .{ .key = control.key, .value = control.value };
            len += 1;
            // putBatch borrows these views. Commit before a refill reuses them.
            if (controls.needsRefill()) break;
        }
        if (len > 0) try store.putBatch(writes[0..len], &.{});
    }

    const range_key = try groupRangeKeyAlloc(alloc, group_id);
    defer alloc.free(range_key);
    const range_value = try range_state.encodeRangeAlloc(alloc, snapshot.byte_range);
    defer alloc.free(range_value);
    if (external_metadata_writes.len > max_chunk_entries - 1) return error.SnapshotMetadataTooLarge;
    writes[0] = .{ .key = range_key, .value = range_value };
    @memcpy(writes[1..][0..external_metadata_writes.len], external_metadata_writes);
    try store.putBatch(writes[0 .. external_metadata_writes.len + 1], &.{});
    try store.sync(true);
}

pub fn installSnapshotWithMetadata(
    store: *docstore.DocStore,
    alloc: std.mem.Allocator,
    group_id: u64,
    encoded: []const u8,
    external_metadata_writes: []const docstore.KVPair,
) !void {
    var snapshot = try decodeGroupStateSnapshotViewAlloc(alloc, encoded);
    defer snapshot.deinit(alloc);
    try validateGroupStateSnapshot(alloc, group_id, snapshot);
    // This path installs only legacy snapshots. Drains require the native
    // generation owner, including when no route has yet been installed.
    try requireRetainedStatementDrain(store, group_id, null);
    for (snapshot.controls) |control| {
        const kind = groupControlKind(group_id, control.key) orelse return error.InvalidGroupStateSnapshot;
        if (kind == .statement_drain) return error.NativeSnapshotRequired;
    }

    const existing_controls = try groupControlState(store, alloc, group_id);
    defer freeGroupStateEntries(alloc, existing_controls);
    const deletes = try alloc.alloc([]const u8, existing_controls.len);
    defer alloc.free(deletes);
    for (existing_controls, 0..) |control, i| deletes[i] = control.key;
    const writes = try alloc.alloc(docstore.KVPair, snapshot.controls.len + external_metadata_writes.len);
    defer alloc.free(writes);
    for (snapshot.controls, 0..) |control, i| writes[i] = .{ .key = control.key, .value = control.value };
    @memcpy(writes[snapshot.controls.len..], external_metadata_writes);
    try replaceGroupSnapshotWithMetadataAndDeletes(
        store,
        alloc,
        group_id,
        snapshot.byte_range,
        snapshot.entries,
        writes,
        deletes,
    );
}

pub fn validateGroupStateSnapshot(alloc: std.mem.Allocator, group_id: u64, snapshot: anytype) !void {
    var first_entry_key: ?[]const u8 = null;
    var previous_entry_key: ?[]const u8 = null;
    for (snapshot.entries) |entry| {
        if (previous_entry_key) |previous| {
            if (std.mem.order(u8, previous, entry.key) != .lt) return error.InvalidGroupStateSnapshot;
        } else {
            first_entry_key = entry.key;
        }
        previous_entry_key = entry.key;
    }
    _ = try validateGroupStateSnapshotEntryBounds(
        alloc,
        group_id,
        .{ .start = snapshot.byte_range.start, .end = snapshot.byte_range.end },
        first_entry_key,
        previous_entry_key,
        SliceSnapshotIterator{ .values = snapshot.controls },
    );
}

fn validateGroupStateSnapshotEntryBounds(
    alloc: std.mem.Allocator,
    group_id: u64,
    byte_range: AppliedDataRange,
    first_entry_key: ?[]const u8,
    last_entry_key: ?[]const u8,
    controls_iterator: anytype,
) !ProjectionControls {
    if (byte_range.start.len > 0 and byte_range.end.len > 0 and
        std.mem.order(u8, byte_range.start, byte_range.end) != .lt)
    {
        return error.InvalidGroupStateSnapshot;
    }

    // Do not retain slices into a previous replay block.
    var state: ?AppliedSplitState = null;
    defer if (state) |value| freeSplitState(alloc, value);
    var sequence: ?u64 = null;
    var acknowledgement_bytes: [32]u8 = undefined;
    var acknowledgement_len: usize = 0;
    var terminal: ?AppliedSplitTerminal = null;
    defer if (terminal) |value| freeSplitTerminal(alloc, value);
    var delta_count: u64 = 0;
    var max_delta_sequence: u64 = 0;
    var statement_drain: ?[32]u8 = null;
    const replay = if (@TypeOf(controls_iterator) == GroupStateSnapshotStream.Iterator) controls_iterator.replay != null else false;
    var route_edges: []const u8 = &.{};
    defer if (replay) alloc.free(route_edges);
    var statement_bound = false;
    var statement_position = false;
    var statement_seal: ?statement_visibility.SourceSeal = null;
    var statement_bounds: [32]u8 = undefined;
    var previous_control_order: ?u8 = null;
    var previous_delta_sequence: u64 = 0;
    var spool_count: u32 = 0;
    var spool_manifest: ?u32 = null;
    var spool_seen_manifest = false;
    var spool_assembly: ?@import("antfly_local_sources").storage_db_merge_page_contract.Assembly = null;
    var protocol_version: u16 = 0;
    var return_manifest: ?return_receipts.Manifest = null;
    var receipt_stream = return_receipts.Stream.init();
    var prior_raft_receipt: ?return_receipts.RaftKey = null;
    var controls = controls_iterator;
    while (try controls.next()) |control| {
        try validateGroupControlEntry(alloc, group_id, control);
        const kind = groupControlKind(group_id, control.key) orelse unreachable;
        const control_order: u8 = switch (kind) {
            .statement_drain => 14,
            .statement_lineage => 15,
            .statement_binding => 16,
            .statement_effect => 17,
            .raft_batch_protocol => 0,
            .split_state => 1,
            .delta_sequence => 2,
            .acknowledgement => 3,
            .terminal => 4,
            .merge_source => 5,
            .merge_receiver => 6,
            .merge_page => 7,
            .online_topology => 8,
            .delta => 9,
            .merge_spool_slot, .merge_spool_manifest => 10,
            .return_manifest => 11,
            .return_receipt => 12,
            .return_raft_receipt => 13,
        };
        if (previous_control_order) |previous| {
            if (control_order < previous or (control_order == previous and control_order != 9 and control_order != 10 and control_order != 12 and control_order != 13))
                return error.InvalidGroupStateSnapshot;
        }
        previous_control_order = control_order;
        switch (kind) {
            .statement_drain => {
                if (!data_raft_protocol.isMountedStatementFloor(protocol_version))
                    return error.InvalidGroupStateSnapshot;
                statement_drain = try decodeStatementDrain(control.value);
            },
            // Entry validation bounded this lineage before the copy. A
            // replay refill can overwrite it before the binding arrives.
            .statement_lineage => route_edges = if (replay) try alloc.dupe(u8, control.value) else control.value,
            .statement_binding => {
                var parsed = statement_route.decode(alloc, group_id, control.value) catch |err| switch (err) {
                    error.OutOfMemory => return err,
                    else => return error.InvalidGroupStateSnapshot,
                };
                defer parsed.deinit();
                if (!std.meta.eql(parsed.value.logical_digest, statement_drain orelse return error.InvalidGroupStateSnapshot))
                    return error.InvalidGroupStateSnapshot;
                try RouteLineage.validate(route_edges, control.value, parsed.value.installed);
                statement_bound = true;
                statement_bounds = parsed.value.bounds;
            },
            .statement_effect => {
                statement_position = true;
                statement_seal = try decodeStatementSeal(control.value);
            },
            .raft_batch_protocol => protocol_version = std.mem.readInt(u16, control.value[0..2], .little),
            .split_state => state = decodeSplitStateAlloc(alloc, control.value) catch return error.InvalidGroupStateSnapshot,
            .delta_sequence => sequence = std.mem.readInt(u64, control.value[0..8], .little),
            .acknowledgement => {
                acknowledgement_len = control.value.len;
                @memcpy(acknowledgement_bytes[0..acknowledgement_len], control.value);
            },
            .terminal => terminal = decodeSplitTerminalAlloc(alloc, control.value) catch return error.InvalidGroupStateSnapshot,
            .return_manifest => return_manifest = try return_receipts.Manifest.decode(control.value),
            .return_receipt => try receipt_stream.add(
                (return_manifest orelse return error.InvalidGroupStateSnapshot).cut,
                control.key,
                control.value,
            ),
            .return_raft_receipt => {
                const manifest = return_manifest orelse return error.InvalidGroupStateSnapshot;
                if (manifest.native_floor == null) return error.InvalidGroupStateSnapshot;
                if (prior_raft_receipt) |key| {
                    if (std.mem.order(u8, &key, control.key) != .lt) return error.InvalidGroupStateSnapshot;
                }
                _ = try return_receipts.decodeRaftRecord(control.key, control.value, manifest.cut, std.math.maxInt(u64));
                prior_raft_receipt = control.key[0..@sizeOf(return_receipts.RaftKey)].*;
            },
            .merge_source => {},
            .merge_receiver => {},
            .online_topology => if (protocol_version < data_raft_protocol.batch_native_snapshot_protocol_version) return error.InvalidGroupStateSnapshot,
            .merge_page => {
                var decoded = try @import("antfly_local_sources").storage_db_merge_page_contract.decode(alloc, control.value);
                defer decoded.deinit();
                spool_assembly = decoded.value.assembly;
            },
            .merge_spool_slot => |slot| {
                if (spool_seen_manifest or slot != spool_count) return error.InvalidGroupStateSnapshot;
                if (spool_assembly) |assembly| if (slot < assembly.next_offset / @import("antfly_local_sources").storage_db_merge_page_contract.chunk_bytes and
                    !std.mem.eql(u8, control.value[0..32], &assembly.transfer_digest)) return error.InvalidGroupStateSnapshot;
                spool_count += 1;
            },
            .merge_spool_manifest => {
                if (spool_seen_manifest) return error.InvalidGroupStateSnapshot;
                spool_seen_manifest = true;
                spool_manifest = std.mem.readInt(u32, control.value[0..4], .little);
            },
            .delta => |delta_sequence| {
                if (delta_sequence == 0 or delta_sequence <= previous_delta_sequence)
                    return error.InvalidGroupStateSnapshot;
                previous_delta_sequence = delta_sequence;
                delta_count += 1;
                max_delta_sequence = @max(max_delta_sequence, delta_sequence);
            },
        }
    }

    if (return_manifest) |manifest| try receipt_stream.validate(manifest);
    if (route_edges.len != 0 and !statement_bound) return error.InvalidGroupStateSnapshot;
    if (statement_bound != statement_position) return error.InvalidGroupStateSnapshot;
    const source_sequence = sequence orelse 0;
    if (spool_count != (spool_manifest orelse 0)) return error.InvalidGroupStateSnapshot;
    if ((spool_count != 0 or spool_assembly != null) and protocol_version < data_raft_protocol.batch_merge_chunk_protocol_version) return error.InvalidGroupStateSnapshot;
    if (spool_assembly) |assembly| if (assembly.next_offset / @import("antfly_local_sources").storage_db_merge_page_contract.chunk_bytes > spool_count) return error.InvalidGroupStateSnapshot;
    if ((delta_count > 0 and sequence == null) or
        max_delta_sequence > source_sequence or
        (delta_count > 0 and max_delta_sequence != source_sequence))
    {
        return error.InvalidGroupStateSnapshot;
    }

    const acknowledgement = if (acknowledgement_len != 0)
        decodeSplitAcknowledgement(acknowledgement_bytes[0..acknowledgement_len]) catch return error.InvalidGroupStateSnapshot
    else
        null;

    if (statement_seal) |frozen| {
        if (!statement_bound or !std.meta.eql(frozen.bounds, statement_bounds)) return error.InvalidGroupStateSnapshot;
        if (state) |active| {
            const explicit = acknowledgement orelse return error.InvalidGroupStateSnapshot;
            const expected = splitCopyAtCut(group_id, active, byte_range.start, byte_range.end, statement_bounds, explicit, sequence orelse return error.InvalidGroupStateSnapshot) catch return error.InvalidGroupStateSnapshot;
            if (!std.meta.eql(frozen.copy, expected)) return error.InvalidGroupStateSnapshot;
        } else if (!std.mem.allEqual(u8, &frozen.copy, 0)) {
            // Both merge parents have copy seals without a split journal.
            // Their entire mounted interval must match. A split missing its
            // journal still has a shortened routing interval and fails here.
            // Native installation also compares the exact seal and receipt.
            const digest = @import("antfly_local_sources").storage_statement_read_fence.RankedRead.rangeDigest;
            if (!std.meta.eql(digest(byte_range.start, byte_range.end), frozen.bounds)) return error.InvalidGroupStateSnapshot;
        }
    }

    if (state) |active| {
        // PREPARE preserves the full range. START creates the delta
        // counter, so a snapshot in between can legitimately omit it.
        if (sequence == null and (active.phase != .prepare or delta_count != 0 or acknowledgement != null)) return error.InvalidGroupStateSnapshot;
        if (terminal) |completed| {
            if (active.attempt_epoch <= completed.attempt_epoch) return error.InvalidGroupStateSnapshot;
        }
    } else if (delta_count != 0 or sequence != null) {
        return error.InvalidGroupStateSnapshot;
    }

    const snapshot_range = AppliedDataRange{
        .start = byte_range.start,
        .end = byte_range.end,
    };
    const document_range = try snapshotDocumentRange(group_id, snapshot_range, state);
    if (document_range.start.len > 0 and document_range.end.len > 0 and
        std.mem.order(u8, document_range.start, document_range.end) != .lt)
    {
        return error.InvalidGroupStateSnapshot;
    }
    if (first_entry_key) |key| if (!document_range.contains(key)) return error.InvalidGroupStateSnapshot;
    if (last_entry_key) |key| if (!document_range.contains(key)) return error.InvalidGroupStateSnapshot;

    if (acknowledgement) |ack| {
        if (state) |active| {
            if (ack.delta_sequence > source_sequence or
                active.transition_id != ack.transition_id or
                active.attempt_epoch != ack.attempt_epoch or
                active.new_shard_id != ack.destination_group_id)
            {
                return error.InvalidGroupStateSnapshot;
            }
        } else if (terminal) |completed| {
            if (completed.outcome != .finalized or
                completed.transition_id != ack.transition_id or
                completed.attempt_epoch != ack.attempt_epoch or
                completed.destination_group_id != ack.destination_group_id)
            {
                return error.InvalidGroupStateSnapshot;
            }
        } else {
            return error.InvalidGroupStateSnapshot;
        }
    }
    return .{ .protocol_version = protocol_version, .return_manifest = return_manifest };
}

const return_receipts = @import("raft_return_receipts.zig");

const statement_route = @import("../statement_route.zig");
const drain_key_format = "\x00\x00__metadata__:data_group_statement_drain:{d}";
const route_key_format = "\x00\x00__metadata__:data_group_statement_route:{d}";
const lineage_key_format = "\x00\x00__metadata__:data_group_statement_lineage:{d}";
const effect_key_format = "\x00\x00__metadata__:data_group_statement_effect:{d}";
const StatementPosition = @import("antfly_local_sources").storage_db_apply_receipts.OrderedApplyReceipt;

// One replaceable control per activated group, atomically advanced by raw
// apply. Election no-ops and membership entries deliberately leave it alone.
// The immutable installation record remains byte-identical across snapshots.
pub fn stageStatementEffect(alloc: std.mem.Allocator, group: u64, effect: StatementPosition, writes: *std.ArrayListUnmanaged(docstore.OwnedKVPair)) !void {
    return stageStatementHead(alloc, group, effect, null, writes);
}

pub fn stageStatementHead(alloc: std.mem.Allocator, group: u64, effect: StatementPosition, seal: ?statement_visibility.SourceSeal, writes: *std.ArrayListUnmanaged(docstore.OwnedKVPair)) !void {
    if (effect.term == 0 or effect.index == 0) return error.InvalidTimelinePosition;
    const key = try std.fmt.allocPrint(alloc, effect_key_format, .{group});
    errdefer alloc.free(key);
    const value = try alloc.alloc(u8, if (seal == null) 16 else if (seal.?.drain == null) 112 else 128);
    errdefer alloc.free(value);
    if (seal) |cut| {
        try cut.validate();
        value[16..48].* = cut.plan;
        value[48..80].* = cut.bounds;
        value[80..112].* = cut.copy;
        if (cut.drain) |boundary| boundary.encode(value[112..128]);
    }
    std.mem.writeInt(u64, value[0..8], effect.term, .little);
    std.mem.writeInt(u64, value[8..16], effect.index, .little);
    try writes.append(alloc, .{ .key = key, .value = value });
}

fn decodeStatementSeal(value: []const u8) !?statement_visibility.SourceSeal {
    if (value.len == 16) return null;
    if (value.len != 112 and value.len != 128) return error.InvalidGroupStateSnapshot;
    const seal = statement_visibility.SourceSeal{
        .plan = value[16..48].*,
        .bounds = value[48..80].*,
        .copy = value[80..112].*,
        .drain = if (value.len == 128) .decode(value[112..128]) else null,
    };
    try seal.validate();
    return seal;
}

fn decodeStatementEffect(value: []const u8) !StatementPosition {
    _ = try decodeStatementSeal(value);
    const term = std.mem.readInt(u64, value[0..8], .little);
    const index = std.mem.readInt(u64, value[8..16], .little);
    if (term == 0 or index == 0) return error.InvalidTimelinePosition;
    return .{ .term = term, .index = index };
}

pub const StatementHead = @import("../merge_membership_admission.zig").StatementHead;

pub fn statementEffectTxn(txn: *docstore.DocStore.Txn, group: u64) !StatementPosition {
    return (try statementHeadTxn(txn, group)).position;
}

pub fn statementHeadTxn(txn: *docstore.DocStore.Txn, group: u64) !StatementHead {
    var buf: [160]u8 = undefined;
    const bytes = txn.get(try std.fmt.bufPrint(&buf, effect_key_format, .{group})) catch |err| switch (err) {
        error.NotFound => return error.InvalidTimelinePosition,
        else => return err,
    };
    return .{ .position = try decodeStatementEffect(bytes), .seal = try decodeStatementSeal(bytes) };
}

fn decodeStatementDrain(bytes: []const u8) ![32]u8 {
    if (bytes.len != 32 or std.mem.allEqual(u8, bytes, 0)) return error.InvalidGroupStateSnapshot;
    return bytes[0..32].*;
}

pub fn statementDrainTxn(txn: *docstore.DocStore.Txn, group: u64) !?[32]u8 {
    var buf: [160]u8 = undefined;
    const bytes = txn.get(try std.fmt.bufPrint(&buf, drain_key_format, .{group})) catch |err| switch (err) {
        error.NotFound => return null,
        else => return err,
    };
    return try decodeStatementDrain(bytes);
}

// The first drain binds the group to one logical migration, independent
// of signer replacement. Keep it even after the native baseline is live.
pub fn stageStatementDrain(store: *docstore.DocStore, alloc: std.mem.Allocator, group: u64, digest: [32]u8, writes: *std.ArrayListUnmanaged(docstore.OwnedKVPair)) !void {
    if (group == 0 or std.mem.allEqual(u8, &digest, 0)) return error.InvalidTimelineOwner;
    if (!data_raft_protocol.isMountedStatementFloor(try currentRaftBatchProtocolVersion(store, alloc, group)))
        return error.NativeSnapshotRequired;
    return stageOrderedStatementDrain(store, alloc, group, digest, writes);
}

/// The matching require_batch_protocol is folded in log order in the same write transaction.
pub fn stageOrderedStatementDrain(store: *docstore.DocStore, alloc: std.mem.Allocator, group: u64, digest: [32]u8, writes: *std.ArrayListUnmanaged(docstore.OwnedKVPair)) !void {
    if (group == 0 or std.mem.allEqual(u8, &digest, 0)) return error.InvalidTimelineOwner;

    if (try matchesStatementDrain(store, group, digest, writes.items)) return;
    const key = try std.fmt.allocPrint(alloc, drain_key_format, .{group});
    errdefer alloc.free(key);
    const value = try alloc.dupe(u8, &digest);
    errdefer alloc.free(value);
    try writes.append(alloc, .{ .key = key, .value = value });
}

fn matchesStatementDrain(store: *docstore.DocStore, group: u64, expected: [32]u8, staged: []const docstore.OwnedKVPair) !bool {
    var txn = try store.beginReadTxn();
    defer txn.abort();
    const held = try statementDrainTxn(&txn, group);
    if (held) |prior| if (!std.meta.eql(prior, expected)) return error.InvalidTimelineOwner;
    var buf: [160]u8 = undefined;
    const key = try std.fmt.bufPrint(&buf, drain_key_format, .{group});
    var found = held != null;
    for (staged) |item| {
        if (!std.mem.eql(u8, key, item.key)) continue;
        if (!std.mem.eql(u8, item.value, &expected)) return error.InvalidTimelineOwner;
        found = true;
    }
    return found;
}

pub fn snapshotStatementDrain(group: u64, snapshot: GroupStateSnapshotStream) !?[32]u8 {
    var controls = snapshot.controls();
    var drain: ?[32]u8 = null;
    var buf: [160]u8 = undefined;
    const key = try std.fmt.bufPrint(&buf, drain_key_format, .{group});
    while (try controls.next()) |control| {
        if (!std.mem.eql(u8, key, control.key)) continue;
        if (drain != null or !snapshot.hasNative()) return error.InvalidGroupStateSnapshot;
        drain = try decodeStatementDrain(control.value);
    }
    return drain;
}

pub fn requireRetainedStatementDrain(store: *docstore.DocStore, group: u64, incoming: ?[32]u8) !void {
    var txn = try store.beginReadTxn();
    defer txn.abort();
    if (try statementDrainTxn(&txn, group)) |held| {
        if (!std.meta.eql(held, incoming orelse return error.InvalidTimelineOwner)) return error.InvalidTimelineOwner;
    }
}

/// Only call while applying the authorized range activation under the
/// group writer. Commit the returned control with the apply watermark.
/// A repeat must describe the identical binding. Topology changes require
/// their own ordered transfer, never a blind overwrite.
pub fn stageStatementRoute(store: *docstore.DocStore, alloc: std.mem.Allocator, group_id: u64, route: *const statement_route.Record, writes: *std.ArrayListUnmanaged(docstore.OwnedKVPair)) !void {
    if (!data_raft_protocol.isMountedStatementFloor(try currentRaftBatchProtocolVersion(store, alloc, group_id)))
        return error.NativeSnapshotRequired;
    return stageOrderedStatementRoute(store, alloc, group_id, route, writes);
}

/// The matching require_batch_protocol is folded in log order in the same write transaction.
pub fn stageOrderedStatementRoute(store: *docstore.DocStore, alloc: std.mem.Allocator, group_id: u64, route: *const statement_route.Record, writes: *std.ArrayListUnmanaged(docstore.OwnedKVPair)) !void {
    if (!try matchesStatementDrain(store, group_id, route.logical_digest, writes.items)) return error.InvalidTimelineOwner;
    const key = try std.fmt.allocPrint(alloc, route_key_format, .{group_id});
    errdefer alloc.free(key);
    const value = try route.encode(alloc, group_id);
    errdefer alloc.free(value);
    for (writes.items) |item| {
        if (!std.mem.eql(u8, item.key, key)) continue;
        if (!std.mem.eql(u8, item.value, value)) return error.InvalidTimelineOwner;
        alloc.free(key);
        alloc.free(value);
        return;
    }
    const old = store.get(alloc, key) catch |err| switch (err) {
        error.NotFound => null,
        else => return err,
    };
    if (old) |bytes| {
        defer alloc.free(bytes);
        if (!std.mem.eql(u8, bytes, value)) return error.InvalidTimelineOwner;
        alloc.free(key);
        alloc.free(value);
        return;
    }
    try writes.append(alloc, .{ .key = key, .value = value });
}

/// Finish the source in the same batch as its route, lineage, head and
/// Raft watermark. The legacy finalizer must not run as a separate entry:
/// it consumes the active split and delta evidence needed by the seal.
/// The caller holds the group writer throughout both projection reads.
pub fn appendStatementSuccessor(store: *docstore.DocStore, a: std.mem.Allocator, install: *const statement_route.Installation, writes: *std.ArrayListUnmanaged(docstore.OwnedKVPair), deletes: *std.ArrayListUnmanaged([]u8)) !void {
    const cut = install.replacement orelse return error.InvalidTimelineRecord;
    const group = install.record.fence.route.group_id;
    {
        var tx = try store.beginReadTxn();
        defer tx.abort();
        try stageOrderedSuccessor(&tx, a, &cut.plan, &cut.parents, &install.record, writes);
    }
    if (cut.plan.kind == .merge) {
        if (group == cut.plan.destination) {
            const range: AppliedDataRange = install.record.descriptor.initial_range orelse .{ .start = "", .end = "" };
            try appendGroupRangeWrite(a, group, .{ .start = range.start, .end = range.end }, writes, deletes);
        }
        return;
    }
    if (group != cut.plan.source) return;
    const state = try currentSplitState(store, a, group) orelse return error.ConflictingSplitTransition;
    defer freeSplitState(a, state);
    try appendOperationEffects(store, a, group, &.{.{ .finalize_split = .{
        .transition_id = cut.plan.transition,
        .attempt_epoch = cut.plan.attempt,
        .new_shard_id = cut.plan.destination,
        .split_key = @constCast(state.split_key),
    } }}, writes, deletes);
}

/// The ordered delegate owns the group mutex and supplies a plan rebuilt
/// from a committed metadata decision. Read all predecessor controls in
/// one transaction and stage the replacement alongside the Raft watermark.
/// An initial drain cannot authorize a successor, even on a fresh replica.
pub fn stageOrderedSuccessor(txn: *docstore.DocStore.Txn, a: std.mem.Allocator, plan: *const @import("../../metadata/storage/statement_activation.zig").Split.Prepared, parents: *const @import("../../metadata/storage/statement_activation.zig").Split.Parents, next: *const statement_route.Record, writes: *std.ArrayListUnmanaged(docstore.OwnedKVPair)) !void {
    const group = next.fence.route.group_id;
    try next.verifySplitSide(a, plan, .next);
    const selected = for (plan.next.ranges) |r| {
        if (r.group == group) break r;
    } else return error.InvalidTimelineOwner;
    const change = try parents.derive(plan, selected, next.copy_predecessor, next.installed);
    const child = plan.kind == .split and group == plan.destination;
    if (child) {
        // The raw store cannot validate the native bootstrap receipt.
        // Only an empty owner at the declared boundary is eligible. The
        // native baseline txn checks the exact copy before installing.
        if (try statementRouteTxn(txn, a, group)) |old| {
            old.deinit();
            return error.InvalidTimelineOwner;
        }
        if (try statementDrainTxn(txn, group) != null) return error.InvalidTimelineOwner;
        var scratch: [160]u8 = undefined;
        if (txn.get(try std.fmt.bufPrint(&scratch, effect_key_format, .{group}))) |_| return error.InvalidTimelineOwner else |err| if (err != error.NotFound) return err;
        const interval_key = try groupRangeKeyAlloc(a, group);
        defer a.free(interval_key);
        const interval = try range_state.decodeRangeBorrowed(try txn.get(interval_key));
        const actual = @import("antfly_local_sources").storage_statement_read_fence.RankedRead.rangeDigest(interval.start, interval.end);
        if (!std.meta.eql(actual, next.bounds)) return error.InvalidTimelineOwner;
    } else {
        const before = try statementRouteTxn(txn, a, group) orelse return error.MissingTimelineBaseline;
        defer before.deinit();
        try before.value.verifySplitSide(a, plan, .prior);
        if (!std.mem.eql(u8, before.value.table, next.table) or
            !std.meta.eql(plan.prior_cut, try statementDrainTxn(txn, group) orelse return error.MissingTimelineBaseline)) return error.InvalidTimelineOwner;
        // Only the retained source changes its range hint. A split must
        // not smuggle a new schema, identity or storage generation.
        var expected = next.target();
        expected.descriptor = before.value.descriptor;
        if (plan.kind == .merge and group == plan.destination) {
            const digest = @import("antfly_local_sources").storage_statement_read_fence.RankedRead.rangeDigest;
            try requireStatementMergeBounds(txn, a, group, before.value.bounds);
            const enlarged: AppliedDataRange = next.descriptor.initial_range orelse .{ .start = "", .end = "" };
            if (!std.meta.eql(digest(enlarged.start, enlarged.end), next.bounds)) return error.InvalidTimelineOwner;
            expected.descriptor.initial_range = next.descriptor.initial_range;
        } else if (group == plan.source) expected.descriptor.initial_range = next.descriptor.initial_range;
        if (!std.meta.eql(try expected.admissionDigest(a), try next.target().admissionDigest(a))) return error.InvalidTimelineOwner;
        const head = try statementHeadTxn(txn, group);
        if (!std.meta.eql(head.position, change.parent.position) or !std.meta.eql(head.seal, change.parent.seal)) return error.InvalidTimelinePosition;
        if (group == plan.source) {
            // The ordinary finalizer ignores an old attempt. An install
            // must instead reject it before staging a new route.
            const terminal_key = try groupSplitTerminalKeyAlloc(a, group);
            defer a.free(terminal_key);
            if (txn.get(terminal_key)) |bytes| {
                const terminal = try decodeSplitTerminalAlloc(a, bytes);
                defer freeSplitTerminal(a, terminal);
                if (terminal.attempt_epoch >= plan.attempt) return error.ConflictingSplitTransition;
            } else |err| if (err != error.NotFound) return err;
            const seal = try prepareSplitSealTxn(txn, a, group, plan.*, head.position, .{
                .transition_id = plan.transition,
                .attempt_epoch = plan.attempt,
                .destination_group_id = plan.destination,
                .delta_sequence = parents.sequence,
            });
            if (!std.meta.eql(seal, head.seal orelse return error.InvalidTimelineOwner)) return error.InvalidTimelineOwner;
        }
    }
    var buf: [160]u8 = undefined;
    inline for (.{ drain_key_format, route_key_format, effect_key_format, lineage_key_format }) |fmt| {
        const key = try std.fmt.bufPrint(&buf, fmt, .{group});
        for (writes.items) |w| if (std.mem.eql(u8, w.key, key)) return error.InvalidTimelinePosition;
    }
    const previous = writes.items.len;
    errdefer {
        for (writes.items[previous..]) |w| {
            a.free(w.key);
            a.free(w.value);
        }
        writes.shrinkRetainingCapacity(previous);
    }
    try writes.ensureUnusedCapacity(a, 3);
    {
        const drain = try std.fmt.allocPrint(a, drain_key_format, .{group});
        errdefer a.free(drain);
        writes.appendAssumeCapacity(.{ .key = drain, .value = try a.dupe(u8, &next.logical_digest) });
    }
    {
        const key = try std.fmt.allocPrint(a, route_key_format, .{group});
        errdefer a.free(key);
        writes.appendAssumeCapacity(.{ .key = key, .value = try next.encode(a, group) });
    }
    if (!child) {
        const old = try txn.get(try std.fmt.bufPrint(&buf, route_key_format, .{group}));
        try RouteLineage.append(txn, a, group, old, writes.items[writes.items.len - 1].value, next.installed, writes);
    } else if ((try RouteLineage.read(txn, group)).len != 0) return error.InvalidTimelineOwner;
    try stageStatementEffect(a, group, next.installed, writes);
}

/// A retained owner appends one edge per split or merge. Keep these off
/// the query and ordinary apply paths. A lagging follower validates the
/// first missing edge from its frozen prefix. The lifetime bound matches
/// the metadata activation receipt's limit on committed changes.
const RouteLineage = struct {
    // Old and new encoded route digests, old drain, exact frozen control,
    // then the installed term/index. Terms and indexes are group-local.
    const size = 32 + 32 + 32 + 112 + 16;
    const limit = size * 4095;

    fn read(txn: *docstore.DocStore.Txn, group: u64) ![]const u8 {
        var key: [160]u8 = undefined;
        const value = txn.get(try std.fmt.bufPrint(&key, lineage_key_format, .{group})) catch |err| switch (err) {
            error.NotFound => return &.{},
            else => return err,
        };
        if (value.len == 0 or value.len % size != 0 or value.len > limit) return error.InvalidTimelineOwner;
        return value;
    }

    fn validate(edges: []const u8, route: []const u8, installed: StatementPosition) !void {
        _ = try inspect(edges, route, installed, null);
    }

    fn inspect(edges: []const u8, route: []const u8, installed: StatementPosition, replay: ?StatementPosition) !?StatementPredecessor {
        if (edges.len == 0) {
            if (replay != null) return error.InvalidTimelineOwner;
            return null;
        }
        var entry_digest: ?[32]u8 = null;
        if (edges.len > limit or edges.len % size != 0 or route.len < 32) return error.InvalidTimelineOwner;
        var last = StatementPosition{ .term = 0, .index = 0 };
        for (0..edges.len / size) |i| {
            const edge = edges[i * size ..][0..size];
            if (i != 0 and !std.mem.eql(u8, edge[0..32], edges[(i - 1) * size + 32 ..][0..32])) return error.InvalidTimelineOwner;
            // A receiver can be empty at install and still have an earlier
            // committed entry replayed against this edge on its next boot.
            if (std.mem.allEqual(u8, edge[0..32], 0) or std.mem.eql(u8, edge[0..32], edge[32..64])) return error.InvalidTimelineOwner;
            _ = try decodeStatementDrain(edge[64..96]);
            const frozen = try decodeStatementEffect(edge[96..208]);
            const next = try decodeStatementEffect(edge[208..224]);
            if (frozen.index <= last.index or frozen.term < last.term or next.index <= frozen.index or next.term < frozen.term)
                return error.InvalidTimelinePosition;
            if (replay) |entry| {
                // Install belongs to the next route. Freeze is the last
                // statement on the prior one. Never cover slots in between.
                if (entry.index >= next.index) {
                    if (entry.term < next.term or (entry.index == next.index and entry.term != next.term))
                        return error.InvalidTimelinePosition;
                } else if (entry_digest == null) {
                    if (entry.index > frozen.index or entry.term > frozen.term or
                        (entry.index == frozen.index and entry.term != frozen.term))
                        return error.InvalidTimelinePosition;
                    entry_digest = edge[0..32].*;
                }
            }
            last = next;
        }
        const tail = edges[edges.len - size ..];
        if (!std.meta.eql(last, installed) or !std.mem.eql(u8, tail[32..64], route[0..32]))
            return error.InvalidTimelineOwner;
        if (replay == null) return null;
        return .{
            .raw_head = installed,
            .frozen = try decodeStatementEffect(tail[96..208]),
            .seal = (try decodeStatementSeal(tail[96..208])) orelse return error.InvalidTimelineOwner,
            .previous_digest = tail[0..32].*,
            .previous_drain = tail[64..96].*,
            .entry_digest = entry_digest orelse return error.InvalidTimelinePosition,
        };
    }

    fn append(txn: *docstore.DocStore.Txn, a: std.mem.Allocator, group: u64, old: []const u8, next: []const u8, position: StatementPosition, writes: *std.ArrayListUnmanaged(docstore.OwnedKVPair)) !void {
        if (old.len < 32 or next.len < 32) return error.InvalidTimelineOwner;
        // A subsequent txn.get may reuse the borrowed route buffer.
        const previous = old[0..32].*;
        const history = try read(txn, group);
        if (history.len >= limit) return error.InvalidTimelineOwner;
        const key = try std.fmt.allocPrint(a, lineage_key_format, .{group});
        errdefer a.free(key);
        const data = try a.alloc(u8, history.len + size);
        errdefer a.free(data);
        @memcpy(data[0..history.len], history);
        const edge = data[history.len..];
        edge[0..32].* = previous;
        @memcpy(edge[32..64], next[0..32]);
        edge[64..96].* = try statementDrainTxn(txn, group) orelse return error.InvalidTimelineOwner;
        var scratch: [160]u8 = undefined;
        const seal = try txn.get(try std.fmt.bufPrint(&scratch, effect_key_format, .{group}));
        if (seal.len != 112) return error.InvalidTimelineOwner;
        @memcpy(edge[96..208], seal);
        std.mem.writeInt(u64, edge[208..216], position.term, .little);
        std.mem.writeInt(u64, edge[216..224], position.index, .little);
        try validate(data, next, position);
        try writes.append(a, .{ .key = key, .value = data });
    }
};

/// A value-only proof. The native owner may still be at the last frozen
/// parent when the raw successor has been committed. An earlier replayed
/// entry can belong to a different route further back in this same chain.
pub const StatementPredecessor = struct {
    raw_head: StatementPosition,
    frozen: StatementPosition,
    seal: statement_visibility.SourceSeal,
    previous_digest: [32]u8,
    previous_drain: [32]u8,
    entry_digest: [32]u8,
};

/// The caller checks the exact log identity under the group lease and
/// independently proves the mounted native receipt before skipping replay.
/// A null result leaves the ordinary install / apply checks in force.
pub fn predecessorStatementCut(store: *docstore.DocStore, alloc: std.mem.Allocator, group: u64, term: u64, index: u64, route_bytes: []const u8) !?StatementPredecessor {
    if (term == 0 or index == 0) return error.InvalidTimelinePosition;
    const route = try statement_route.decode(alloc, group, route_bytes);
    defer route.deinit();
    const installed = route.value.installed;
    if (index >= installed.index) {
        if (term < installed.term or (index == installed.index and term != installed.term)) return error.InvalidTimelinePosition;
        return null;
    }

    var txn = try store.beginReadTxn();
    defer txn.abort();
    const current = try statementRouteValue(&txn, group) orelse return error.MissingTimelineBaseline;
    if (!std.mem.eql(u8, route_bytes, current) or
        !std.meta.eql(route.value.logical_digest, try statementDrainTxn(&txn, group) orelse return error.InvalidTimelineOwner))
        return error.InvalidTimelineOwner;
    const head = try statementHeadTxn(&txn, group);
    if (head.position.index < installed.index or head.position.term < installed.term or
        (head.position.index == installed.index and head.position.term != installed.term))
        return error.InvalidTimelinePosition;
    if (head.seal) |seal| {
        if (!std.meta.eql(seal.bounds, route.value.bounds) or head.position.index == installed.index)
            return error.InvalidTimelineOwner;
    }
    // Read the borrowed edge bytes last. No further reads may replace them.
    var prior = try RouteLineage.inspect(try RouteLineage.read(&txn, group), route_bytes, installed, .{ .term = term, .index = index }) orelse return error.InvalidTimelineOwner;
    prior.raw_head = head.position;
    return prior;
}

pub const StatementCut = struct {
    edges: []const u8 = &.{},
    route: []const u8,
    lineage: [16]u8,
    effect: StatementPosition,
    seal: ?statement_visibility.SourceSeal = null,
    replay_alloc: ?std.mem.Allocator = null,

    pub fn deinit(self: StatementCut) void {
        if (self.replay_alloc) |alloc| {
            alloc.free(self.edges);
            alloc.free(self.route);
        }
    }
};

/// Validate before taking the generation lock. Complete snapshots borrow
/// the input. A replay owns only the bounded route and lineage through
/// the comparison with the prior generation. Call deinit on either form.
pub fn snapshotStatementCut(a: std.mem.Allocator, group: u64, snapshot: GroupStateSnapshotStream, applied: u64) !?StatementCut {
    var controls = snapshot.controls();
    var edges: []const u8 = &.{};
    var binding: ?[]const u8 = null;
    const replay = snapshot.control_replay != null;
    errdefer if (replay) {
        a.free(edges);
        if (binding) |bytes| a.free(bytes);
    };
    var drain: ?[32]u8 = null;
    var install: StatementPosition = undefined;
    var bounds: [32]u8 = undefined;
    var lineage: [16]u8 = undefined;
    while (try controls.next()) |control| {
        switch (groupControlKind(group, control.key) orelse return error.InvalidGroupStateSnapshot) {
            .statement_drain => {
                if (drain != null) return error.InvalidGroupStateSnapshot;
                drain = try decodeStatementDrain(control.value);
            },
            .statement_lineage => {
                if (edges.len != 0 or binding != null) return error.InvalidGroupStateSnapshot;
                try validateGroupControlEntry(a, group, control);
                edges = if (replay) try a.dupe(u8, control.value) else control.value;
            },
            .statement_binding => {
                if (binding != null) return error.InvalidGroupStateSnapshot;
                // Decode and bound the record before retaining any bytes.
                var parsed = try statement_route.decode(a, group, control.value);
                defer parsed.deinit();
                if (!std.meta.eql(parsed.value.logical_digest, drain orelse return error.InvalidGroupStateSnapshot))
                    return error.InvalidGroupStateSnapshot;
                install = parsed.value.installed;
                bounds = parsed.value.bounds;
                lineage = (parsed.value.fence.statement_timeline orelse return error.InvalidTimelineOwner).lineage;
                try RouteLineage.validate(edges, control.value, install);
                binding = if (replay) try a.dupe(u8, control.value) else control.value;
            },
            .statement_effect => {
                const bytes = binding orelse return error.InvalidGroupStateSnapshot;
                const effect = try decodeStatementEffect(control.value);
                if (effect.index > applied or effect.index < install.index or effect.term < install.term or
                    (effect.index == install.index and effect.term != install.term))
                    return error.InvalidTimelinePosition;
                if (!snapshot.hasNative()) return error.NativeSnapshotRequired;
                const seal = try decodeStatementSeal(control.value);
                if (seal) |frozen| {
                    if (!std.meta.eql(frozen.bounds, bounds) or effect.index == install.index)
                        return error.InvalidTimelineOwner;
                }
                return .{ .route = bytes, .lineage = lineage, .effect = effect, .seal = seal, .edges = edges, .replay_alloc = if (replay) a else null };
            },
            else => {},
        }
    }
    if (binding != null or edges.len != 0) return error.InvalidTimelinePosition;
    return null;
}

// Borrowed helper for fixed snapshots. Replay callers keep a StatementCut.
fn snapshotStatementRoute(a: std.mem.Allocator, group: u64, snapshot: GroupStateSnapshotStream, applied: u64) !?[]const u8 {
    std.debug.assert(snapshot.control_replay == null);
    const cut = try snapshotStatementCut(a, group, snapshot, applied) orelse return null;
    return cut.route;
}

test "shard state native replay preserves split bounds and statement lineage across control refills" {
    const Replay = struct {
        bytes: []const u8,
        block: []u8,

        fn refill(raw: *anyopaque, offset: usize) ![]const u8 {
            const self: *@This() = @ptrCast(@alignCast(raw));
            // Deliberately invalidate every earlier borrow, including at EOF.
            @memset(self.block, 0);
            var record: GroupStateSnapshotStream.Iterator = .{ .encoded = self.bytes, .pos = offset };
            _ = try record.next();
            const bytes = self.bytes[offset..record.pos];
            @memcpy(self.block[0..bytes.len], bytes);
            return self.block[0..bytes.len];
        }
    };
    const a = std.testing.allocator;
    const realm: [32]u8 = @splat('a');
    const timeline = try @import("antfly_local_sources").common_topology_records.TableRecord.StatementTimeline.derive(realm, 7, 3);
    const route: statement_route.Record = .{
        .bounds = @import("antfly_local_sources").storage_statement_read_fence.RankedRead.rangeDigest("a", "z"),
        .installed = .{ .term = 1, .index = 30 },
        .logical_digest = @splat(7),
        .table = "docs",
        .fence = .{ .metadata_group_id = 1, .metadata_incarnation = realm, .catalog_revision = 8, .table_id = 7, .topology_epoch = 5, .statement_timeline = timeline, .route = .{ .group_id = 91, .range_id = 21, .identity_namespace = .{ .table_id = 7, .shard_id = 21, .range_id = 21 } } },
        .descriptor = .{ .lsm_root_generation = 1, .identity = .{ .table_id = 7, .shard_id = 21, .range_id = 21 } },
    };
    const binding = try route.encode(a, 91);
    defer a.free(binding);
    var edge: [RouteLineage.size]u8 = @splat(2);
    edge[32..64].* = binding[0..32].*;
    std.mem.writeInt(u64, edge[96..104], 1, .little);
    std.mem.writeInt(u64, edge[104..112], 29, .little);
    std.mem.writeInt(u64, edge[208..216], 1, .little);
    std.mem.writeInt(u64, edge[216..224], 30, .little);

    var out: std.Io.Writer.Allocating = .init(a);
    defer out.deinit();
    const writer = &out.writer;
    try writer.writeAll(group_snapshot_magic);
    try writer.writeByte(group_native_snapshot_version);
    try writeSnapshotBytes(writer, "a");
    try writeSnapshotBytes(writer, "m");
    try writer.writeByte(0);
    const header_len = out.written().len;
    var controls: SnapshotControlWriter = .{ .writer = writer };
    const protocol_key = try groupRaftBatchProtocolKeyAlloc(a, 91);
    defer a.free(protocol_key);
    var protocol: [2]u8 = undefined;
    std.mem.writeInt(u16, &protocol, data_raft_protocol.statement_version, .little);
    try controls.append(.{ .key = protocol_key, .value = &protocol });
    const split_key = try groupSplitStateKeyAlloc(a, 91);
    defer a.free(split_key);
    const split = try encodeSplitStateAlloc(a, .{ .phase = .splitting, .transition_id = 1, .attempt_epoch = 2, .split_key = "m", .new_shard_id = 92, .original_range_end = "z" });
    defer a.free(split);
    try controls.append(.{ .key = split_key, .value = split });
    const sequence_key = try groupSplitDeltaSeqKeyAlloc(a, 91);
    defer a.free(sequence_key);
    try controls.append(.{ .key = sequence_key, .value = &@as([8]u8, @splat(0)) });
    var key: [160]u8 = undefined;
    try controls.append(.{ .key = try std.fmt.bufPrint(&key, drain_key_format, .{91}), .value = &route.logical_digest });
    try controls.append(.{ .key = try std.fmt.bufPrint(&key, lineage_key_format, .{91}), .value = &edge });
    try controls.append(.{ .key = try std.fmt.bufPrint(&key, route_key_format, .{91}), .value = binding });
    try controls.append(.{ .key = try std.fmt.bufPrint(&key, effect_key_format, .{91}), .value = edge[208..224] });
    try writer.writeByte(0);

    const block = try a.alloc(u8, out.written().len);
    defer a.free(block);
    var replay: Replay = .{ .bytes = out.written(), .block = block };
    const stream = try GroupStateSnapshotStream.initNativeReplay(out.written()[0..header_len], 1, .{ .context = &replay, .refill = Replay.refill });
    const documents = try stream.documentRangeOwned(a, 91);
    defer range_state.freeRange(a, documents);
    try validateGroupStateSnapshotStream(a, 91, stream);
    try std.testing.expectError(error.InvalidTimelinePosition, snapshotStatementCut(a, 91, stream, 29));
    const cut = (try snapshotStatementCut(a, 91, stream, 30)).?;
    defer cut.deinit();
    try std.testing.expectEqualDeep(route.logical_digest, (try snapshotStatementDrain(91, stream)).?);
    try std.testing.expectEqualSlices(u8, &edge, cut.edges);
    try std.testing.expectEqualSlices(u8, binding, cut.route);
    try std.testing.expectEqualStrings("m", stream.byte_range.end);
    try std.testing.expectEqualStrings("z", documents.end);
}

pub fn requireRetainedStatementCut(a: std.mem.Allocator, store: *docstore.DocStore, group: u64, previous_applied: u64, drain: ?[32]u8, incoming: ?StatementCut) !void {
    const cut = incoming orelse {
        try requireRetainedStatementDrain(store, group, drain);
        return requireRetainedStatementRoute(store, group, null);
    };
    var next = try statement_route.decode(a, group, cut.route);
    defer next.deinit();
    if (!std.meta.eql(next.value.logical_digest, drain orelse return error.InvalidTimelineOwner) or
        !std.meta.eql(next.value.fence.statement_timeline.?.lineage, cut.lineage)) return error.InvalidTimelineOwner;
    try RouteLineage.validate(cut.edges, cut.route, next.value.installed);
    var txn = try store.beginReadTxn();
    defer txn.abort();
    const history = try RouteLineage.read(&txn, group);
    if (!std.mem.startsWith(u8, cut.edges, history)) return error.InvalidTimelineOwner;
    const extension = cut.edges[history.len..];
    const held = try statementDrainTxn(&txn, group);
    var buf: [160]u8 = undefined;
    const borrowed_route = txn.get(try std.fmt.bufPrint(&buf, route_key_format, .{group})) catch |err| switch (err) {
        error.NotFound => {
            if (history.len != 0) return error.InvalidTimelineOwner;
            // A drained follower may have missed activation and a later
            // split. Its digest must identify the very first installed cut.
            if (held) |prior| {
                const first = if (extension.len == 0) next.value.logical_digest else extension[64..96].*;
                if (!std.meta.eql(prior, first)) return error.InvalidTimelineOwner;
            }
            return;
        },
        else => return err,
    };
    const current = try a.dupe(u8, borrowed_route);
    defer a.free(current);
    const head = try statementHeadTxn(&txn, group);
    const old = head.position;
    if (old.index > previous_applied) return error.InvalidTimelinePosition;
    if (extension.len == 0) {
        if (!std.mem.eql(u8, current, cut.route) or !std.meta.eql(held, drain)) return error.InvalidTimelineOwner;
    } else {
        var prior = try statement_route.decode(a, group, current);
        defer prior.deinit();
        try RouteLineage.validate(cut.edges[0..history.len], current, prior.value.installed);
        const edge = extension[0..RouteLineage.size];
        if (!std.mem.eql(u8, current[0..32], edge[0..32]) or
            !std.meta.eql(held orelse return error.InvalidTimelineOwner, edge[64..96].*) or
            !std.meta.eql(prior.value.logical_digest, edge[64..96].*) or
            !std.mem.eql(u8, prior.value.table, next.value.table) or
            !std.meta.eql(prior.value.fence.statement_timeline, next.value.fence.statement_timeline) or
            !std.meta.eql(prior.value.fence.metadata_incarnation, next.value.fence.metadata_incarnation) or
            prior.value.fence.metadata_group_id != next.value.fence.metadata_group_id or
            !std.meta.eql(prior.value.fence.route, next.value.fence.route))
            return error.InvalidTimelineOwner;
        const frozen = try decodeStatementEffect(edge[96..208]);
        const seal = (try decodeStatementSeal(edge[96..208])).?;
        const installed = try decodeStatementEffect(edge[208..224]);
        if (!std.meta.eql(seal.bounds, prior.value.bounds)) return error.InvalidTimelineOwner;
        if (installed.index <= previous_applied or frozen.term < old.term or frozen.index < old.index)
            return error.InvalidTimelinePosition;
        if (frozen.index <= previous_applied and
            (!std.meta.eql(frozen, old) or !std.meta.eql(head.seal orelse return error.InvalidTimelineOwner, seal)))
            return error.InvalidTimelineOwner;
    }
    if (cut.effect.index == old.index and !std.meta.eql(head.seal, cut.seal)) return error.InvalidTimelineOwner;
    if (cut.effect.term < old.term or
        (cut.effect.index <= previous_applied and !std.meta.eql(cut.effect, old)))
        return error.InvalidTimelinePosition;
}

pub fn requireRetainedStatementRoute(store: *docstore.DocStore, group: u64, incoming: ?[]const u8) !void {
    var buf: [160]u8 = undefined;
    const key = try std.fmt.bufPrint(&buf, route_key_format, .{group});
    var txn = try store.beginReadTxn();
    defer txn.abort();
    const current = txn.get(key) catch |err| switch (err) {
        error.NotFound => return,
        else => return err,
    };
    if (!std.mem.eql(u8, current, incoming orelse return error.InvalidTimelineOwner))
        return error.InvalidTimelineOwner;
}

pub fn statementRouteBytes(store: *docstore.DocStore, alloc: std.mem.Allocator, group: u64) ![]u8 {
    var txn = try store.beginReadTxn();
    defer txn.abort();
    return alloc.dupe(u8, (try statementRouteValue(&txn, group)) orelse return error.MissingTimelineBaseline);
}

pub fn statementRouteValue(txn: *docstore.DocStore.Txn, group_id: u64) !?[]const u8 {
    var buf: [160]u8 = undefined;
    const key = try std.fmt.bufPrint(&buf, route_key_format, .{group_id});
    const route = txn.getLeased(key) catch |err| switch (err) {
        error.NotFound => return null,
        else => return err,
    };
    // A cold owner must establish the ordered language in the same cut as
    // the route. A split checkpoint alone contains no such authority.
    if (!data_raft_protocol.isMountedStatementFloor(try snapshotProtocolVersion(txn, group_id)))
        return error.NativeSnapshotRequired;
    return route;
}

pub fn statementRouteTxn(txn: *docstore.DocStore.Txn, alloc: std.mem.Allocator, group_id: u64) !?std.json.Parsed(statement_route.Record) {
    const bytes = (try statementRouteValue(txn, group_id)) orelse return null;
    return try statement_route.decode(alloc, group_id, bytes);
}

const statement_visibility = @import("antfly_local_sources").storage_db_apply_receipts.visibility;

/// Inputs already authorized by the metadata transition. The sequence
/// belongs to raw split replication, not the native applied cursor.
pub const SplitSealRequest = struct {
    plan: [32]u8,
    prior_cut: [32]u8,
    predecessor: StatementPosition,
    ack: SplitAcknowledgement,
    destination_bounds: [32]u8,
};

pub fn prepareSplitSealTxn(txn: *docstore.DocStore.Txn, alloc: std.mem.Allocator, group: u64, prepared: @import("../../metadata/storage/statement_activation.zig").Split.Prepared, predecessor: StatementPosition, ack: SplitAcknowledgement) !statement_visibility.SourceSeal {
    if (group != prepared.source or prepared.destination != ack.destination_group_id or
        prepared.transition != ack.transition_id or prepared.attempt != ack.attempt_epoch)
        return error.ConflictingSplitTransition;
    var raw = try statementRouteTxn(txn, alloc, group) orelse return error.MissingTimelineBaseline;
    defer raw.deinit();
    try raw.value.verifySplitSide(alloc, &prepared, .prior);
    return splitSealForRouteTxn(txn, alloc, group, &raw.value, .{
        .plan = prepared.plan,
        .prior_cut = prepared.prior_cut,
        .predecessor = predecessor,
        .ack = ack,
        .destination_bounds = prepared.destination_bounds,
    });
}

fn splitCopyAtCut(group: u64, state: AppliedSplitState, start: []const u8, end: []const u8, bounds: [32]u8, ack: SplitAcknowledgement, sequence: u64) ![32]u8 {
    if (state.phase != .splitting and state.phase != .finalizing) return error.SplitInProgress;
    try validateSplitIdentity(state, ack.transition_id, ack.attempt_epoch, ack.destination_group_id, null);
    if (sequence != ack.delta_sequence) return error.InvalidSplitDeltaSequence;
    const digest = @import("antfly_local_sources").storage_statement_read_fence.RankedRead.rangeDigest;
    if (!std.mem.eql(u8, end, state.split_key) or !std.mem.lessThan(u8, start, state.split_key) or
        (state.original_range_end.len != 0 and !std.mem.lessThan(u8, state.split_key, state.original_range_end)) or
        !std.meta.eql(bounds, digest(start, state.original_range_end))) return error.InvalidTimelineOwner;
    return statement_visibility.SourceSeal.splitCopy(digest(state.split_key, state.original_range_end), .{
        .marker = .{ .transition_id = state.transition_id, .attempt_epoch = state.attempt_epoch, .source_group_id = group, .destination_group_id = state.new_shard_id, .bootstrap_complete = true },
        .sequence = sequence,
    });
}

/// Resolve the cut in one raw transaction, under the group writer. The
/// caller checks projection-root continuity before proposing the cut and
/// must compare the native predecessor again inside ordered apply.
pub fn splitSealTxn(txn: *docstore.DocStore.Txn, alloc: std.mem.Allocator, group: u64, request: SplitSealRequest) !statement_visibility.SourceSeal {
    var route = try statementRouteTxn(txn, alloc, group) orelse return error.MissingTimelineBaseline;
    defer route.deinit();
    return splitSealForRouteTxn(txn, alloc, group, &route.value, request);
}

/// Copy and successor apply use the same installed bounds. A follower
/// may not have materialized its raw projection yet. A conflicting
/// declaration must always fail before the enlarged range is published.
fn requireStatementMergeBounds(txn: *docstore.DocStore.Txn, a: std.mem.Allocator, group: u64, bounds: [32]u8) !void {
    const range = try declaredRangeTxn(txn, a, group) orelse return;
    defer range_state.freeRange(a, range);
    const digest = @import("antfly_local_sources").storage_statement_read_fence.RankedRead.rangeDigest(range.start, range.end);
    if (!std.meta.eql(digest, bounds)) return error.InvalidTimelineOwner;
}

/// The native stage is the only copy journal.
pub fn checkStatementMergePrefix(store: *docstore.DocStore, a: std.mem.Allocator, group: u64, route: *const statement_route.Record, copy: @import("../statement_entry.zig").MergeCopy.Prefix, previous: StatementPosition, incoming: StatementPosition) !bool {
    if (route.fence.route.group_id != group or !std.meta.eql(route.bounds, copy.bounds)) return error.InvalidTimelineOwner;
    if (copy.predecessor.index < route.installed.index or copy.predecessor.term < route.installed.term or
        (copy.predecessor.index == route.installed.index and copy.predecessor.term != route.installed.term))
        return error.InvalidTimelinePosition;
    const current = try copy.current(previous, incoming);
    var read = try store.beginProbeTxn();
    defer read.abort();
    try requireStatementMergeBounds(&read, a, group, route.bounds);
    if (try currentSplitStateTxn(&read, a, group)) |active| {
        freeSplitState(a, active);
        return error.ConflictingSplitTransition;
    }
    if (try mergeSourceStateAt(&read, a, group)) |source| if (source.phase != .rolled_back) return error.MergeSourceFenced;
    if (try currentMergeReceiverStateTxn(&read, a, group)) |held| {
        var receiver = held;
        defer receiver.deinit(a);
        if (receiver.phase == .accepting or receiver.phase == .rolling_back) return error.ConflictingMergeTransition;
    }
    return current;
}

/// Fold a source transition at the exact raw prefix shared by the
/// proposing owner and replay. No legacy FINALIZE can enter this path.
/// The ordered close advances the effect cursor without changing rows.
pub fn appendStatementSourceOperations(store: *docstore.DocStore, alloc: std.mem.Allocator, group: u64, step: @import("../statement_entry.zig").SourceControl, bounds: [32]u8, sealed: bool, ops: *std.ArrayListUnmanaged(DataOperation)) !void {
    try ops.ensureUnusedCapacity(alloc, 2);
    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();
    const a = arena.allocator();
    var read = try store.beginReadTxn();
    defer read.abort();
    if (step.kind == .rollback) {
        const restored = try checkedStatementRollbackRange(&read, a, group, step, bounds, sealed);
        if (restored) |range| try appendInitialStatementRange(alloc, ops, range);
    } else {
        if (sealed or step.allow_unprepared) return error.InvalidTimelineRecord;
        // The proposer may have seeded its projection from the native
        // owner. Followers must derive the same initial bounds from Raft.
        // Never overwrite an existing, conflicting projection.
        var routed = try currentRangeTxn(&read, a, group);
        var seed = false;
        if (step.original) |range| {
            if (step.kind != .prepare) return error.InvalidTimelineRecord;
            if (read.get(try groupRangeKeyAlloc(a, group))) |_| {
                if (!std.mem.eql(u8, routed.start, range.start) or !std.mem.eql(u8, routed.end, range.end)) return error.InvalidTimelineOwner;
            } else |err| {
                if (err != error.NotFound) return err;
                routed = .{ .start = @constCast(range.start), .end = @constCast(range.end) };
                seed = true;
            }
        }
        const state = if (read.get(try groupSplitStateKeyAlloc(a, group))) |bytes| try decodeSplitStateAlloc(a, bytes) else |err| switch (err) {
            error.NotFound => null,
            else => return err,
        };
        const original = try snapshotDocumentRange(group, routed, state);
        const digest = @import("antfly_local_sources").storage_statement_read_fence.RankedRead.rangeDigest;
        if (!std.meta.eql(digest(original.start, original.end), bounds)) return error.InvalidTimelineOwner;
        if (read.get(try groupSplitTerminalKeyAlloc(a, group))) |bytes| {
            const terminal = try decodeSplitTerminalAlloc(a, bytes);
            if (terminal.attempt_epoch >= step.attempt) return error.ConflictingSplitTransition;
        } else |err| if (err != error.NotFound) return err;
        if (step.kind == .prepare) {
            if (state != null) return error.ConflictingSplitTransition;
            try shard_mod.validatePrepareSplit(routed, null, step.boundary);
            if (seed) try appendInitialStatementRange(alloc, ops, routed);
        } else {
            const active = state orelse return error.ConflictingSplitTransition;
            try validateSplitIdentity(active, step.transition, step.attempt, step.destination, step.boundary);
            if (step.kind == .acknowledge) {
                if (active.phase != .splitting) return error.SplitInProgress;
                const high = try read.get(try groupSplitDeltaSeqKeyAlloc(a, group));
                const through = step.sequence orelse return error.InvalidSplitDeltaSequence;
                if (high.len != 8 or through > std.mem.readInt(u64, high[0..8], .little)) return error.InvalidSplitDeltaSequence;
                // Delta keys are sparse Raft positions. A high watermark
                // alone cannot prove that the requested cursor exists.
                if (through != 0) _ = read.get(try groupSplitDeltaKeyAlloc(a, group, through)) catch |err| switch (err) {
                    error.NotFound => return error.InvalidSplitDeltaSequence,
                    else => return err,
                };
                ops.appendAssumeCapacity(.{ .acknowledge_split = .{ .transition_id = step.transition, .attempt_epoch = step.attempt, .destination_group_id = step.destination, .delta_sequence = through } });
                return;
            }
            if (active.phase != .prepare) return error.ConflictingSplitTransition;
        }
    }
    const change = SplitTransition{ .transition_id = step.transition, .attempt_epoch = step.attempt, .new_shard_id = step.destination, .allow_unprepared = step.allow_unprepared, .statement_cancel = step.allow_unprepared, .split_key = try alloc.dupe(u8, step.boundary) };
    ops.appendAssumeCapacity(switch (step.kind) {
        .prepare => .{ .prepare_split = change },
        .start => .{ .start_split = change },
        .rollback => .{ .rollback_split = change },
        .acknowledge => unreachable,
    });
}

fn checkStatementRollbackTxn(tx: *docstore.DocStore.Txn, a: std.mem.Allocator, group: u64, rollback: @import("../statement_entry.zig").SourceControl, bounds: [32]u8, sealed: bool) !void {
    _ = try checkedStatementRollbackRange(tx, a, group, rollback, bounds, sealed);
}

fn appendInitialStatementRange(alloc: std.mem.Allocator, ops: *std.ArrayListUnmanaged(DataOperation), range: AppliedDataRange) !void {
    const lower = try alloc.dupe(u8, range.start);
    errdefer alloc.free(lower);
    ops.appendAssumeCapacity(.{ .set_range = .{ .start = lower, .end = try alloc.dupe(u8, range.end) } });
}

fn checkedStatementRollbackRange(tx: *docstore.DocStore.Txn, a: std.mem.Allocator, group: u64, rollback: @import("../statement_entry.zig").SourceControl, bounds: [32]u8, sealed: bool) !?AppliedDataRange {
    var routed = try currentRangeTxn(tx, a, group);
    var seed = false;
    if (rollback.original) |range| {
        if (!rollback.allow_unprepared or sealed) return error.InvalidTimelineRecord;
        if (tx.get(try groupRangeKeyAlloc(a, group))) |_| {} else |err| {
            if (err != error.NotFound) return err;
            routed = .{ .start = @constCast(range.start), .end = @constCast(range.end) };
            seed = true;
        }
    }
    const key = try groupSplitStateKeyAlloc(a, group);
    const active = if (tx.get(key)) |bytes| try decodeSplitStateAlloc(a, bytes) else |err| switch (err) {
        error.NotFound => null,
        else => return err,
    };
    const terminal_key = try groupSplitTerminalKeyAlloc(a, group);
    const terminal = if (tx.get(terminal_key)) |bytes| try decodeSplitTerminalAlloc(a, bytes) else |err| switch (err) {
        error.NotFound => null,
        else => return err,
    };
    if (active) |state| {
        try validateSplitIdentity(state, rollback.transition, rollback.attempt, rollback.destination, rollback.boundary);
        if (terminal) |prior| if (prior.attempt_epoch >= state.attempt_epoch) return error.ConflictingSplitTransition;
    } else if (rollback.allow_unprepared and !sealed and (terminal == null or terminal.?.attempt_epoch < rollback.attempt)) {
        // Persist an ordered cancellation even if the command to prepare
        // was never delivered. A delayed prepare cannot resurrect it.
        try shard_mod.validatePrepareSplit(routed, null, rollback.boundary);
    } else {
        const done = terminal orelse return error.ConflictingSplitTransition;
        try validateSplitTerminalIdentity(done, rollback.transition, rollback.attempt, rollback.destination, rollback.boundary);
        if (done.outcome != .rolled_back or sealed) return error.ConflictingSplitTransition;
    }
    const original = try snapshotDocumentRange(group, routed, active);
    const digest = @import("antfly_local_sources").storage_statement_read_fence.RankedRead.rangeDigest;
    if (!std.meta.eql(digest(original.start, original.end), bounds)) return error.InvalidTimelineOwner;
    if (rollback.original) |range| {
        if (!std.mem.eql(u8, original.start, range.start) or !std.mem.eql(u8, original.end, range.end) or
            (seed and (active != null or terminal != null))) return error.InvalidTimelineOwner;
    }
    return if (seed) routed else null;
}

fn splitSealForRouteTxn(txn: *docstore.DocStore.Txn, alloc: std.mem.Allocator, group: u64, record: *const statement_route.Record, request: SplitSealRequest) !statement_visibility.SourceSeal {
    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();
    const a = arena.allocator();
    if (!std.meta.eql(request.prior_cut, record.logical_digest) or
        !std.meta.eql(request.prior_cut, try statementDrainTxn(txn, group) orelse return error.MissingTimelineBaseline))
        return error.InvalidTimelineOwner;
    if (!std.meta.eql(request.predecessor, try statementEffectTxn(txn, group))) return error.InvalidTimelinePosition;
    const state = try decodeSplitStateAlloc(a, try txn.get(try groupSplitStateKeyAlloc(a, group)));
    if (state.phase != .splitting and state.phase != .finalizing) return error.SplitInProgress;
    const ack = request.ack;
    try validateSplitIdentity(state, ack.transition_id, ack.attempt_epoch, ack.destination_group_id, null);
    // Legacy acknowledgments lack an independently recorded attempt.
    const durable = try decodeSplitAcknowledgement(try txn.get(try groupSplitAcknowledgementKeyAlloc(a, group)));
    if (!std.meta.eql(ack, durable)) return error.ConflictingSplitTransition;
    const sequence = try txn.get(try groupSplitDeltaSeqKeyAlloc(a, group));
    if (sequence.len != 8 or std.mem.readInt(u64, sequence[0..8], .little) != ack.delta_sequence)
        return error.InvalidSplitDeltaSequence;
    const left = try range_state.decodeRangeBorrowed(try txn.get(try groupRangeKeyAlloc(a, group)));
    const digest = @import("antfly_local_sources").storage_statement_read_fence.RankedRead.rangeDigest;
    if (!std.meta.eql(request.destination_bounds, digest(state.split_key, state.original_range_end))) return error.InvalidTimelineOwner;
    const seal = statement_visibility.SourceSeal{
        .plan = request.plan,
        .bounds = record.bounds,
        .copy = try splitCopyAtCut(group, state, left.start, left.end, record.bounds, durable, std.mem.readInt(u64, sequence[0..8], .little)),
    };
    try seal.validate();
    return seal;
}

const GroupControlKind = union(enum) {
    statement_drain,
    statement_lineage,
    statement_binding,
    statement_effect,
    raft_batch_protocol,
    split_state,
    delta_sequence,
    acknowledgement,
    terminal,
    merge_source,
    merge_receiver,
    merge_page,
    online_topology,
    merge_spool_slot: u32,
    merge_spool_manifest,
    return_manifest,
    return_receipt,
    return_raft_receipt,
    delta: u64,
};

fn groupControlKind(group_id: u64, key: []const u8) ?GroupControlKind {
    if (std.mem.eql(u8, key, return_receipts.manifest_key)) return .return_manifest;
    if (key.len == @sizeOf(return_receipts.Key) and std.mem.startsWith(u8, key, return_receipts.receipt_prefix)) return .return_receipt;
    if (key.len == @sizeOf(return_receipts.RaftKey) and std.mem.startsWith(u8, key, return_receipts.raft_receipt_prefix)) return .return_raft_receipt;
    var buf: [160]u8 = undefined;
    const protocol_key = std.fmt.bufPrint(&buf, "\x00\x00__metadata__:data_group_raft_batch_protocol:{d}", .{group_id}) catch return null;
    if (std.mem.eql(u8, protocol_key, key)) return .raft_batch_protocol;
    const drain_key = std.fmt.bufPrint(&buf, drain_key_format, .{group_id}) catch return null;
    if (std.mem.eql(u8, drain_key, key)) return .statement_drain;
    const lineage_key = std.fmt.bufPrint(&buf, lineage_key_format, .{group_id}) catch return null;
    if (std.mem.eql(u8, lineage_key, key)) return .statement_lineage;
    const binding_key = std.fmt.bufPrint(&buf, route_key_format, .{group_id}) catch return null;
    if (std.mem.eql(u8, binding_key, key)) return .statement_binding;
    const effect_key = std.fmt.bufPrint(&buf, effect_key_format, .{group_id}) catch return null;
    if (std.mem.eql(u8, effect_key, key)) return .statement_effect;
    const state_key = std.fmt.bufPrint(&buf, "\x00\x00__metadata__:data_group_split_state:{d}", .{group_id}) catch return null;
    if (std.mem.eql(u8, state_key, key)) return .split_state;
    const sequence_key = std.fmt.bufPrint(&buf, "\x00\x00__metadata__:data_group_split_delta_seq:{d}", .{group_id}) catch return null;
    if (std.mem.eql(u8, sequence_key, key)) return .delta_sequence;
    const acknowledgement_key = std.fmt.bufPrint(&buf, "\x00\x00__metadata__:data_group_split_ack:{d}", .{group_id}) catch return null;
    if (std.mem.eql(u8, acknowledgement_key, key)) return .acknowledgement;
    const terminal_key = std.fmt.bufPrint(&buf, "\x00\x00__metadata__:data_group_split_terminal:{d}", .{group_id}) catch return null;
    if (std.mem.eql(u8, terminal_key, key)) return .terminal;
    const merge_source_key = std.fmt.bufPrint(&buf, "\x00\x00__metadata__:data_group_merge_source:{d}", .{group_id}) catch return null;
    if (std.mem.eql(u8, merge_source_key, key)) return .merge_source;
    const merge_receiver_key = std.fmt.bufPrint(&buf, "\x00\x00__metadata__:data_group_merge_receiver:{d}", .{group_id}) catch return null;
    if (std.mem.eql(u8, merge_receiver_key, key)) return .merge_receiver;
    const merge_page_key = std.fmt.bufPrint(&buf, "\x00\x00__metadata__:data_group_merge_page:{d}", .{group_id}) catch return null;
    if (std.mem.eql(u8, merge_page_key, key)) return .merge_page;
    const online_key = @import("online_topology_arbitration.zig").reservationKey(&buf, group_id) catch return null;
    if (std.mem.eql(u8, online_key, key)) return .online_topology;
    const spool_prefix = std.fmt.bufPrint(&buf, "\x00\x00__metadata__:data_group_merge_spool:{d}:", .{group_id}) catch return null;
    if (std.mem.startsWith(u8, key, spool_prefix)) {
        const chunks = @import("antfly_local_sources").storage_db_merge_page_chunks;
        const suffix = key[spool_prefix.len..];
        if (std.mem.eql(u8, suffix, chunks.manifest_key)) return .merge_spool_manifest;
        if (suffix.len == chunks.slot_prefix.len + 4 and std.mem.startsWith(u8, suffix, chunks.slot_prefix)) return .{ .merge_spool_slot = std.mem.readInt(u32, suffix[chunks.slot_prefix.len..][0..4], .big) };
        return null;
    }
    return if (parseSplitDeltaSeq(group_id, key)) |sequence| .{ .delta = sequence } else null;
}

fn validateGroupControlEntry(alloc: std.mem.Allocator, group_id: u64, entry: AppliedDataKV) !void {
    const kind = groupControlKind(group_id, entry.key) orelse return error.InvalidGroupStateSnapshot;
    switch (kind) {
        .return_manifest, .return_receipt, .return_raft_receipt => {}, // The snapshot validator checks the set together.
        .online_topology => {
            const reservation = @import("online_topology_arbitration.zig").Reservation.decode(entry.value) catch return error.InvalidGroupStateSnapshot;
            if (reservation.scope.fence.owner_group_id != group_id) return error.InvalidGroupStateSnapshot;
        },
        .merge_spool_slot => |slot| {
            if (slot >= 4096) return error.InvalidGroupStateSnapshot;
            @import("antfly_local_sources").storage_db_merge_page_chunks.validateSlot(entry.value) catch return error.InvalidGroupStateSnapshot;
        },
        .merge_spool_manifest => {
            if (entry.value.len != 4 or std.mem.readInt(u32, entry.value[0..4], .little) > 4096) return error.InvalidGroupStateSnapshot;
        },
        .statement_effect => {
            _ = try decodeStatementEffect(entry.value);
        },
        // Checked together in validateGroupStateSnapshotEntryBounds.
        .statement_lineage => if (entry.value.len == 0 or entry.value.len % RouteLineage.size != 0 or entry.value.len > RouteLineage.limit) return error.InvalidGroupStateSnapshot,
        .statement_drain, .statement_binding => {},
        .raft_batch_protocol => {
            if (entry.value.len != @sizeOf(u16)) return error.InvalidGroupStateSnapshot;
            const version = std.mem.readInt(u16, entry.value[0..2], .little);
            if (!data_raft_protocol.validBatchBarrier(version))
                return error.InvalidGroupStateSnapshot;
        },
        .split_state => {
            const state = decodeSplitStateAlloc(alloc, entry.value) catch return error.InvalidGroupStateSnapshot;
            defer freeSplitState(alloc, state);
            if (state.phase == .none or state.transition_id == 0 or state.attempt_epoch == 0 or
                state.new_shard_id == 0 or state.split_key.len == 0)
            {
                return error.InvalidGroupStateSnapshot;
            }
        },
        .delta_sequence => if (entry.value.len != 8) return error.InvalidGroupStateSnapshot,
        .acknowledgement => if (entry.value.len != 32) return error.InvalidGroupStateSnapshot,
        .terminal => {
            const terminal = decodeSplitTerminalAlloc(alloc, entry.value) catch return error.InvalidGroupStateSnapshot;
            defer freeSplitTerminal(alloc, terminal);
            if (terminal.transition_id == 0 or terminal.attempt_epoch == 0 or
                terminal.destination_group_id == 0 or terminal.split_key.len == 0)
            {
                return error.InvalidGroupStateSnapshot;
            }
        },
        .merge_source => _ = decodeMergeSourceState(entry.value) catch
            return error.InvalidGroupStateSnapshot,
        .merge_receiver => {
            var state = merge_state.decodeAlloc(alloc, entry.value) catch
                return error.InvalidGroupStateSnapshot;
            state.deinit(alloc);
        },
        .merge_page => {
            var progress = @import("antfly_local_sources").storage_db_merge_page_contract.decode(alloc, entry.value) catch return error.InvalidGroupStateSnapshot;
            defer progress.deinit();
            if (progress.value.receiver_group_id != group_id) return error.InvalidGroupStateSnapshot;
        },
        .delta => shard_mod.validateSplitDelta(entry.value) catch return error.InvalidGroupStateSnapshot,
    }
}

fn readSnapshotTerminatedEntriesAlloc(alloc: std.mem.Allocator, encoded: []const u8, pos: *usize) ![]AppliedDataKV {
    var entries = std.ArrayListUnmanaged(AppliedDataKV).empty;
    errdefer {
        for (entries.items) |entry| {
            alloc.free(@constCast(entry.key));
            alloc.free(@constCast(entry.value));
        }
        entries.deinit(alloc);
    }
    while (true) {
        if (pos.* >= encoded.len) return error.InvalidGroupStateSnapshot;
        const tag = encoded[pos.*];
        pos.* += 1;
        if (tag == 0) break;
        if (tag != 1) return error.InvalidGroupStateSnapshot;
        const key = try readSnapshotBytesAlloc(alloc, encoded, pos);
        const value = readSnapshotBytesAlloc(alloc, encoded, pos) catch |err| {
            alloc.free(key);
            return err;
        };
        entries.append(alloc, .{ .key = key, .value = value }) catch |err| {
            alloc.free(key);
            alloc.free(value);
            return err;
        };
    }
    return try entries.toOwnedSlice(alloc);
}

fn readSnapshotTerminatedEntryViewsAlloc(alloc: std.mem.Allocator, encoded: []const u8, pos: *usize) ![]AppliedDataKV {
    var entries = std.ArrayListUnmanaged(AppliedDataKV).empty;
    errdefer entries.deinit(alloc);
    while (true) {
        if (pos.* >= encoded.len) return error.InvalidGroupStateSnapshot;
        const tag = encoded[pos.*];
        pos.* += 1;
        if (tag == 0) break;
        if (tag != 1) return error.InvalidGroupStateSnapshot;
        try entries.append(alloc, .{
            .key = try readSnapshotBytesView(encoded, pos),
            .value = try readSnapshotBytesView(encoded, pos),
        });
    }
    return try entries.toOwnedSlice(alloc);
}

fn skipSnapshotTerminatedEntries(encoded: []const u8, pos: *usize) !void {
    while (true) {
        if (pos.* >= encoded.len) return error.InvalidGroupStateSnapshot;
        const tag = encoded[pos.*];
        pos.* += 1;
        if (tag == 0) return;
        if (tag != 1) return error.InvalidGroupStateSnapshot;
        _ = try readSnapshotBytesView(encoded, pos);
        _ = try readSnapshotBytesView(encoded, pos);
    }
}

fn readSnapshotBytesAlloc(alloc: std.mem.Allocator, encoded: []const u8, pos: *usize) ![]u8 {
    const len = try readSnapshotU32(encoded, pos);
    if (pos.* > encoded.len or len > encoded.len - pos.*) return error.InvalidGroupStateSnapshot;
    const value = try alloc.dupe(u8, encoded[pos.* .. pos.* + len]);
    pos.* += len;
    return value;
}

fn readSnapshotBytesView(encoded: []const u8, pos: *usize) ![]const u8 {
    const len = try readSnapshotU32(encoded, pos);
    if (pos.* > encoded.len or len > encoded.len - pos.*) return error.InvalidGroupStateSnapshot;
    defer pos.* += len;
    return encoded[pos.* .. pos.* + len];
}

fn readSnapshotU32(encoded: []const u8, pos: *usize) !u32 {
    if (pos.* > encoded.len or encoded.len - pos.* < 4) return error.InvalidGroupStateSnapshot;
    const value = std.mem.readInt(u32, encoded[pos.*..][0..4], .little);
    pos.* += 4;
    return value;
}

fn groupControlState(store: *docstore.DocStore, alloc: std.mem.Allocator, group_id: u64) ![]AppliedDataKV {
    var txn = try store.beginReadTxn();
    defer txn.abort();
    return try groupControlStateTxn(&txn, alloc, group_id);
}

fn groupControlStateTxn(txn: *docstore.DocStore.Txn, alloc: std.mem.Allocator, group_id: u64) ![]AppliedDataKV {
    const Collector = struct {
        alloc: std.mem.Allocator,
        out: std.ArrayListUnmanaged(AppliedDataKV) = .empty,

        fn append(self: *@This(), entry: AppliedDataKV) !void {
            const key = try self.alloc.dupe(u8, entry.key);
            errdefer self.alloc.free(key);
            const value = try self.alloc.dupe(u8, entry.value);
            errdefer self.alloc.free(value);
            try self.out.append(self.alloc, .{ .key = key, .value = value });
        }
    };
    var collector = Collector{ .alloc = alloc };
    errdefer {
        for (collector.out.items) |entry| {
            alloc.free(@constCast(entry.key));
            alloc.free(@constCast(entry.value));
        }
        collector.out.deinit(alloc);
    }
    try visitGroupControlsTxn(txn, alloc, group_id, null, &collector);
    return try collector.out.toOwnedSlice(alloc);
}

/// Visit controls in wire order using values borrowed from the pinned read
/// transaction. In particular, do not collect the split journal or merge row
/// spool: either can be much larger than the snapshot writer's memory budget.
fn visitGroupControlsTxn(
    txn: *docstore.DocStore.Txn,
    alloc: std.mem.Allocator,
    group_id: u64,
    cancelled: ?*const std.atomic.Value(bool),
    sink: anytype,
) !void {
    if (cancelled) |flag| if (flag.load(.acquire)) return error.SnapshotBuildCancelled;
    var point_keys: [9][]u8 = undefined;
    var initialized: usize = 0;
    defer for (point_keys[0..initialized]) |key| alloc.free(key);
    point_keys[initialized] = try groupRaftBatchProtocolKeyAlloc(alloc, group_id);
    initialized += 1;
    point_keys[initialized] = try groupSplitStateKeyAlloc(alloc, group_id);
    initialized += 1;
    point_keys[initialized] = try groupSplitDeltaSeqKeyAlloc(alloc, group_id);
    initialized += 1;
    point_keys[initialized] = try groupSplitAcknowledgementKeyAlloc(alloc, group_id);
    initialized += 1;
    point_keys[initialized] = try groupSplitTerminalKeyAlloc(alloc, group_id);
    initialized += 1;
    point_keys[initialized] = try groupMergeSourceStateKeyAlloc(alloc, group_id);
    initialized += 1;
    point_keys[initialized] = try groupMergeReceiverStateKeyAlloc(alloc, group_id);
    initialized += 1;
    point_keys[initialized] = try groupMergePageKeyAlloc(alloc, group_id);
    initialized += 1;
    var online_key_buf: [160]u8 = undefined;
    point_keys[initialized] = try alloc.dupe(u8, try @import("online_topology_arbitration.zig").reservationKey(&online_key_buf, group_id));
    initialized += 1;
    for (point_keys) |key| {
        if (cancelled) |flag| if (flag.load(.acquire)) return error.SnapshotBuildCancelled;
        const borrowed = txn.get(key) catch |err| switch (err) {
            error.NotFound => continue,
            else => return err,
        };
        try sink.append(.{ .key = key, .value = borrowed });
    }

    const delta_prefix = try groupSplitDeltaPrefixAlloc(alloc, group_id);
    defer alloc.free(delta_prefix);
    try visitGroupControlPrefixTxn(txn, delta_prefix, cancelled, sink);
    const spool_prefix = try groupMergeChunkKey(alloc, group_id, "");
    defer alloc.free(spool_prefix);
    try visitGroupControlPrefixTxn(txn, spool_prefix, cancelled, sink);
    const manifest: ?[]const u8 = txn.get(return_receipts.manifest_key) catch |err| switch (err) {
        error.NotFound => null,
        else => return err,
    };
    if (manifest) |bytes| {
        try sink.append(.{ .key = return_receipts.manifest_key, .value = bytes });
    }
    try visitGroupControlPrefixTxn(txn, return_receipts.receipt_prefix, cancelled, sink);
    try visitGroupControlPrefixTxn(txn, return_receipts.raft_receipt_prefix, cancelled, sink);
    if (cancelled) |flag| if (flag.load(.acquire)) return error.SnapshotBuildCancelled;
    var drain_buf: [160]u8 = undefined;
    const drain_key = try std.fmt.bufPrint(&drain_buf, drain_key_format, .{group_id});
    const drain = txn.get(drain_key) catch |err| switch (err) {
        error.NotFound => null,
        else => return err,
    };
    if (drain) |bytes| {
        _ = try decodeStatementDrain(bytes);
        try sink.append(.{ .key = drain_key, .value = bytes });
    }
    var binding_buf: [160]u8 = undefined;
    const binding_key = try std.fmt.bufPrint(&binding_buf, route_key_format, .{group_id});
    const history = try RouteLineage.read(txn, group_id);
    if (history.len != 0) {
        var history_buf: [160]u8 = undefined;
        try sink.append(.{ .key = try std.fmt.bufPrint(&history_buf, lineage_key_format, .{group_id}), .value = history });
    }
    const binding = txn.get(binding_key) catch |err| switch (err) {
        error.NotFound => return,
        else => return err,
    };
    if (drain == null) return error.InvalidGroupStateSnapshot;
    try sink.append(.{ .key = binding_key, .value = binding });
    var effect_buf: [160]u8 = undefined;
    const effect_key = try std.fmt.bufPrint(&effect_buf, effect_key_format, .{group_id});
    const effect = try txn.get(effect_key);
    _ = try decodeStatementEffect(effect);
    try sink.append(.{ .key = effect_key, .value = effect });
}

fn visitGroupControlPrefixTxn(
    txn: *docstore.DocStore.Txn,
    prefix: []const u8,
    cancelled: ?*const std.atomic.Value(bool),
    sink: anytype,
) !void {
    if (cancelled) |flag| if (flag.load(.acquire)) return error.SnapshotBuildCancelled;
    var cursor = try txn.openCursor();
    defer cursor.close();
    // These control families end in ':' and have a fixed, bounded metadata
    // prefix. Bound the cursor so it never decodes an adjacent family's value.
    var upper_buf: [128]u8 = undefined;
    std.debug.assert(prefix.len > 0 and prefix.len <= upper_buf.len and prefix[prefix.len - 1] == ':');
    @memcpy(upper_buf[0..prefix.len], prefix);
    upper_buf[prefix.len - 1] += 1;
    cursor.setUpperBound(upper_buf[0..prefix.len]);
    var entry = try cursor.seekAtOrAfter(prefix);
    while (entry) |kv| {
        if (cancelled) |flag| if (flag.load(.acquire)) return error.SnapshotBuildCancelled;
        if (!std.mem.startsWith(u8, kv.key, prefix)) break;
        try sink.append(.{ .key = kv.key, .value = kv.value });
        // Cancellation is checked before fetching the next potentially large
        // spool slot, not just after the cursor has materialized its value.
        if (cancelled) |flag| if (flag.load(.acquire)) return error.SnapshotBuildCancelled;
        entry = try cursor.next();
    }
}

/// A replacement snapshot may add results, but it must carry every receipt
/// already retained by this replica. Both streams are in request-ID order.
pub fn verifyRetainedRaftReceipts(store: *docstore.DocStore, snapshot: GroupStateSnapshotStream) !void {
    const Compare = struct {
        controls: GroupStateSnapshotStream.Iterator,

        fn append(self: *@This(), retained: AppliedDataKV) !void {
            while (try self.controls.next()) |incoming| {
                if (!std.mem.startsWith(u8, incoming.key, return_receipts.raft_receipt_prefix)) continue;
                switch (std.mem.order(u8, incoming.key, retained.key)) {
                    .lt => continue,
                    .gt => return error.ConflictingHandoff,
                    .eq => {
                        if (!std.mem.eql(u8, incoming.value, retained.value)) return error.ConflictingHandoff;
                        return;
                    },
                }
            }
            return error.ConflictingHandoff;
        }
    };
    var txn = try store.beginReadTxn();
    defer txn.abort();
    var compare: Compare = .{ .controls = snapshot.controls() };
    try visitGroupControlPrefixTxn(&txn, return_receipts.raft_receipt_prefix, null, &compare);
}

pub fn verifyRaftReceiptJournal(store: *docstore.DocStore, manifest: return_receipts.Manifest, through: u64) !void {
    _ = try verifyRaftReceiptJournalAfter(store, manifest, manifest.cut, through);
}

pub const RaftJournalSummary = struct {
    original_count: u64 = 0,
    last_success_index: u64 = 0,
};

/// Verify the whole journal and count original commands in the replay
/// interval. Matching this count to the ordered command stream detects
/// orphaned receipts without indexing the journal a second time.
/// Always include successes before the interval in the native requirement.
pub fn verifyRaftReceiptJournalAfter(store: *docstore.DocStore, manifest: return_receipts.Manifest, after: u64, through: u64) !RaftJournalSummary {
    const Check = struct {
        txn: *docstore.DocStore.Txn,
        manifest: return_receipts.Manifest,
        after: u64,
        through: u64,
        summary: RaftJournalSummary = .{},

        fn append(self: *@This(), entry: AppliedDataKV) !void {
            if (self.manifest.native_floor == null) return error.ConflictingHandoff;
            const record = try return_receipts.decodeRaftRecord(entry.key, entry.value, self.manifest.cut, self.through);
            if (record.index > self.after) self.summary.original_count = try std.math.add(u64, self.summary.original_count, 1);
            const rejection = @import("../../replication/return_outcome.zig").decode(&record.outcome) catch return error.InvalidGroupStateSnapshot;
            if (rejection == null) self.summary.last_success_index = @max(self.summary.last_success_index, record.index);
            const id = std.mem.readInt(u128, entry.key[return_receipts.raft_receipt_prefix.len..][0..16], .big);
            _ = self.txn.get(&return_receipts.keyFor(id)) catch |err| switch (err) {
                error.NotFound => return,
                else => return err,
            };
            return error.ConflictingHandoff;
        }
    };
    var txn = try store.beginReadTxn();
    defer txn.abort();
    var check: Check = .{ .txn = &txn, .manifest = manifest, .after = after, .through = through };
    try visitGroupControlPrefixTxn(&txn, return_receipts.raft_receipt_prefix, null, &check);
    return check.summary;
}

pub fn verifyReturnedReceiptSet(store: *docstore.DocStore, group_cut: u64, plan: [32]u8) !return_receipts.Manifest {
    var txn = try store.beginReadTxn();
    defer txn.abort();
    const encoded = txn.get(return_receipts.manifest_key) catch |err| switch (err) {
        error.NotFound => return error.MissingHandoffOrigin,
        else => return err,
    };
    const manifest = try return_receipts.Manifest.decode(encoded);
    if (manifest.cut != group_cut or !std.mem.eql(u8, &manifest.plan, &plan)) return error.ConflictingHandoff;
    const ReceiptCheck = struct {
        cut: u64,
        stream: return_receipts.Stream,

        fn append(self: *@This(), entry: AppliedDataKV) !void {
            try self.stream.add(self.cut, entry.key, entry.value);
        }
    };
    var check: ReceiptCheck = .{ .cut = group_cut, .stream = return_receipts.Stream.init() };
    try visitGroupControlPrefixTxn(&txn, return_receipts.receipt_prefix, null, &check);
    try check.stream.validate(manifest);
    return manifest;
}

fn groupStateInRange(
    store: *docstore.DocStore,
    alloc: std.mem.Allocator,
    group_id: u64,
    byte_range: AppliedDataRange,
) ![]AppliedDataKV {
    const lower = try groupDocumentLowerBoundAlloc(alloc, group_id, byte_range.start);
    defer alloc.free(lower);
    const upper = try groupDocumentUpperBoundAlloc(alloc, group_id, byte_range.end);
    defer if (upper) |bound| alloc.free(bound);

    return try collectGroupDocumentsInPhysicalRange(store, alloc, group_id, lower, if (upper) |bound| bound else "");
}

pub fn groupStatePageInRange(
    store: *docstore.DocStore,
    alloc: std.mem.Allocator,
    group_id: u64,
    byte_range: AppliedDataRange,
    after_key: ?[]const u8,
    max_entries: usize,
    max_bytes: usize,
) !GroupStatePage {
    return groupStatePageProjected(true, store, alloc, group_id, byte_range, after_key, max_entries, max_bytes);
}

/// Cleanup needs only logical keys. Do not materialize a wide projected row
/// merely to discard its value when constructing the ordinary delete batch.
pub fn groupStateKeysPageInRange(
    store: *docstore.DocStore,
    alloc: std.mem.Allocator,
    group_id: u64,
    byte_range: AppliedDataRange,
    after_key: ?[]const u8,
    max_entries: usize,
    max_bytes: usize,
) !GroupStatePage {
    return groupStatePageProjected(false, store, alloc, group_id, byte_range, after_key, max_entries, max_bytes);
}

fn groupStatePageProjected(
    comptime include_values: bool,
    store: *docstore.DocStore,
    alloc: std.mem.Allocator,
    group_id: u64,
    byte_range: AppliedDataRange,
    after_key: ?[]const u8,
    max_entries: usize,
    max_bytes: usize,
) !GroupStatePage {
    if (max_entries == 0 or max_bytes == 0)
        return .{ .entries = try alloc.alloc(AppliedDataKV, 0), .exhausted = false };

    const lower = if (after_key) |key|
        try groupDocumentStoreKeyAlloc(alloc, group_id, key)
    else
        try groupDocumentLowerBoundAlloc(alloc, group_id, byte_range.start);
    defer alloc.free(lower);
    const upper = try groupDocumentUpperBoundAlloc(alloc, group_id, byte_range.end);
    defer if (upper) |bound| alloc.free(bound);

    var txn = try store.beginReadTxn();
    defer txn.abort();
    var cursor = if (include_values) try txn.openCursor() else try txn.openPhysicalCursorAdapter();
    defer cursor.close();
    cursor.setUpperBound(upper);

    var entries = std.ArrayListUnmanaged(AppliedDataKV).empty;
    errdefer {
        for (entries.items) |entry| {
            alloc.free(@constCast(entry.key));
            alloc.free(@constCast(entry.value));
        }
        entries.deinit(alloc);
    }

    var used_bytes: usize = 0;
    var exhausted = true;
    var entry = try cursor.seekAtOrAfter(lower);
    while (entry) |kv| : (entry = try cursor.next()) {
        if (upper) |bound| if (std.mem.order(u8, kv.key, bound) != .lt) break;
        if (!internal_keys.isPrimaryDocumentKey(kv.key)) continue;
        const logical_key = (try internal_keys.decodePrimaryDocumentKeyAlloc(alloc, kv.key)) orelse continue;
        defer alloc.free(logical_key);
        const raw_key = try stripGroupDocumentPrefixAlloc(alloc, logical_key, group_id);
        errdefer alloc.free(raw_key);
        if (after_key) |after| {
            if (std.mem.order(u8, raw_key, after) != .gt) {
                alloc.free(raw_key);
                continue;
            }
        }
        const entry_bytes = std.math.add(usize, raw_key.len, if (include_values) kv.value.len else 0) catch return error.OutOfMemory;
        if (entries.items.len > 0 and
            (entries.items.len >= max_entries or entry_bytes > max_bytes -| used_bytes))
        {
            alloc.free(raw_key);
            exhausted = false;
            break;
        }
        const value = try alloc.dupe(u8, if (include_values) kv.value else "");
        errdefer alloc.free(value);
        try entries.append(alloc, .{ .key = raw_key, .value = value });
        used_bytes +|= entry_bytes;
        if (entries.items.len >= max_entries or used_bytes >= max_bytes) {
            exhausted = false;
            break;
        }
    }
    return .{
        .entries = try entries.toOwnedSlice(alloc),
        .exhausted = exhausted,
    };
}

test "group state range scan keys-only cleanup pages do not materialize wide values" {
    const alloc = std.testing.allocator;
    const TestDirectory = @import("antfly_local_sources").common_test_directory.TestDirectory;
    var directory = try TestDirectory.init("group-state-key-pages");
    defer directory.cleanup();
    var store = try docstore.DocStore.open(alloc, directory.path().ptr, .{});
    defer store.close();
    const wide = try alloc.alloc(u8, 256 * 1024);
    defer alloc.free(wide);
    @memset(wide, 'x');
    for ([_][]const u8{ "a", "m\x00", "n", "z" }) |key| {
        const physical = try groupDocumentStoreKeyAlloc(alloc, 7, key);
        defer alloc.free(physical);
        try store.put(physical, wide);
    }
    // The value-returning scan requires at least 256 KiB for its first row;
    // the deletion projection remains bounded by key count/bytes alone.
    var scratch: [8 * 1024]u8 = undefined;
    var bounded = std.heap.FixedBufferAllocator.init(&scratch);
    const page_alloc = bounded.allocator();
    var first = try groupStateKeysPageInRange(&store, page_alloc, 7, .{ .start = "m", .end = "z" }, null, 1, 16);
    defer first.deinit(page_alloc);
    try std.testing.expectEqual(@as(usize, 1), first.entries.len);
    try std.testing.expectEqualStrings("m\x00", first.entries[0].key);
    try std.testing.expectEqualStrings("", first.entries[0].value);
    try std.testing.expect(!first.exhausted);
    var second = try groupStateKeysPageInRange(&store, page_alloc, 7, .{ .start = "m", .end = "z" }, first.entries[0].key, 128, 512 * 1024);
    defer second.deinit(page_alloc);
    try std.testing.expectEqual(@as(usize, 1), second.entries.len);
    try std.testing.expectEqualStrings("n", second.entries[0].key);
    try std.testing.expectEqualStrings("", second.entries[0].value);
    try std.testing.expect(second.exhausted);
    var empty = try groupStateKeysPageInRange(&store, page_alloc, 7, .{ .start = "m", .end = "z" }, second.entries[0].key, 128, 512 * 1024);
    defer empty.deinit(page_alloc);
    try std.testing.expectEqual(@as(usize, 0), empty.entries.len);
    try std.testing.expect(empty.exhausted);
}

fn nextPrimaryRawKeyAlloc(
    cursor: *backend_erased.Cursor,
    entry: *?backend_erased.Entry,
    alloc: std.mem.Allocator,
    group_id: ?u64,
    upper_bound: ?[]const u8,
) !?[]u8 {
    while (entry.*) |kv| {
        if (upper_bound) |bound| {
            if (std.mem.order(u8, kv.key, bound) != .lt) {
                entry.* = null;
                return null;
            }
        }
        if (!internal_keys.isPrimaryDocumentKey(kv.key) and
            !(group_id == null and internal_keys.isRelationalRowKey(kv.key)))
        {
            entry.* = try cursor.next();
            continue;
        }
        const logical_key = (try internal_keys.decodeStoredDocumentRowKeyAlloc(alloc, kv.key)) orelse {
            entry.* = try cursor.next();
            continue;
        };
        defer alloc.free(logical_key);
        const raw_key = if (group_id) |id|
            try stripGroupDocumentPrefixAlloc(alloc, logical_key, id)
        else
            try alloc.dupe(u8, logical_key);
        entry.* = try cursor.next();
        return raw_key;
    }
    return null;
}

fn sourceContainsProjectedDocuments(
    projected: *docstore.DocStore,
    source_txn: *docstore.DocStore.Txn,
    alloc: std.mem.Allocator,
    group_id: u64,
    byte_range: AppliedDataRange,
) !bool {
    const projected_lower = try groupDocumentLowerBoundAlloc(alloc, group_id, byte_range.start);
    defer alloc.free(projected_lower);
    const projected_upper = try groupDocumentUpperBoundAlloc(alloc, group_id, byte_range.end);
    defer if (projected_upper) |bound| alloc.free(bound);
    const source_lower = try internal_keys.documentRangeLowerAlloc(alloc, byte_range.start);
    defer alloc.free(source_lower);
    const source_upper = if (byte_range.end.len > 0)
        try internal_keys.documentRangeLowerAlloc(alloc, byte_range.end)
    else
        null;
    defer if (source_upper) |bound| alloc.free(bound);

    var projected_txn = try projected.beginReadTxn();
    defer projected_txn.abort();
    var projected_cursor = try projected_txn.openCursor();
    defer projected_cursor.close();
    projected_cursor.setUpperBound(projected_upper);
    var projected_entry = try projected_cursor.seekAtOrAfter(projected_lower);

    var source_cursor = try source_txn.openCursor();
    defer source_cursor.close();
    source_cursor.setUpperBound(source_upper);
    var source_entry = try source_cursor.seekAtOrAfter(source_lower);
    var source_key = try nextPrimaryRawKeyAlloc(&source_cursor, &source_entry, alloc, null, source_upper);
    defer if (source_key) |key| alloc.free(key);

    while (try nextPrimaryRawKeyAlloc(
        &projected_cursor,
        &projected_entry,
        alloc,
        group_id,
        projected_upper,
    )) |projected_key| {
        defer alloc.free(projected_key);
        while (source_key) |candidate| {
            switch (std.mem.order(u8, candidate, projected_key)) {
                .lt => {
                    const replacement = try nextPrimaryRawKeyAlloc(
                        &source_cursor,
                        &source_entry,
                        alloc,
                        null,
                        source_upper,
                    );
                    alloc.free(candidate);
                    source_key = replacement;
                },
                .eq => break,
                .gt => return false,
            }
        }
        if (source_key == null) return false;
    }
    return true;
}

const DeletePhysicalKeySpan = struct {
    offset: usize,
    len: usize,
};

const DeletePhysicalRangeScratch = struct {
    key_bytes: std.ArrayListUnmanaged(u8) = .empty,
    key_spans: std.ArrayListUnmanaged(DeletePhysicalKeySpan) = .empty,
    after_key: std.ArrayListUnmanaged(u8) = .empty,

    fn clearPage(self: *@This()) void {
        self.key_bytes.clearRetainingCapacity();
        self.key_spans.clearRetainingCapacity();
    }

    fn resetRange(self: *@This()) void {
        self.clearPage();
        self.after_key.clearRetainingCapacity();
    }

    pub fn deinit(self: *@This(), alloc: std.mem.Allocator) void {
        self.key_bytes.deinit(alloc);
        self.key_spans.deinit(alloc);
        self.after_key.deinit(alloc);
        self.* = undefined;
    }
};

const DeletePhysicalRangePage = struct {
    exhausted: bool,
    deleted_entries: usize,
};

fn deleteGroupDocumentPhysicalRangePage(
    projected: *docstore.DocStore,
    alloc: std.mem.Allocator,
    logical_prefix: []const u8,
    lower: []const u8,
    upper: []const u8,
    scratch: *DeletePhysicalRangeScratch,
    max_page_entries: usize,
    max_page_bytes: usize,
) !DeletePhysicalRangePage {
    if (std.mem.order(u8, lower, upper) != .lt) return .{
        .exhausted = true,
        .deleted_entries = 0,
    };
    scratch.clearPage();
    errdefer scratch.clearPage();

    var exhausted = true;
    {
        var read_txn = try projected.beginReadTxn();
        defer read_txn.abort();
        var cursor = try read_txn.openCursor();
        defer cursor.close();
        cursor.setUpperBound(upper);

        var scanned_entries: usize = 0;
        var scanned_bytes: usize = 0;
        const after_key: ?[]const u8 = if (scratch.after_key.items.len > 0)
            scratch.after_key.items
        else
            null;
        var entry = try cursor.seekAtOrAfter(after_key orelse lower);
        while (entry) |kv| : (entry = try cursor.next()) {
            if (std.mem.order(u8, kv.key, upper) != .lt) break;
            if (after_key) |key| {
                if (std.mem.order(u8, kv.key, key) != .gt) continue;
            }
            if (scanned_entries > 0 and
                (scanned_entries >= max_page_entries or kv.key.len > max_page_bytes -| scanned_bytes))
            {
                exhausted = false;
                break;
            }

            const logical_key = (try internal_keys.decodePrimaryDocumentKeyAlloc(alloc, kv.key)) orelse
                return error.InvalidAppliedDataRange;
            defer alloc.free(logical_key);
            if (!std.mem.startsWith(u8, logical_key, logical_prefix))
                return error.InvalidAppliedDataRange;
            const key_offset = scratch.key_bytes.items.len;
            try scratch.key_bytes.appendSlice(alloc, kv.key);
            try scratch.key_spans.append(alloc, .{
                .offset = key_offset,
                .len = kv.key.len,
            });
            scanned_entries += 1;
            scanned_bytes +|= kv.key.len;
            if (scanned_entries >= max_page_entries or scanned_bytes >= max_page_bytes) {
                exhausted = false;
                break;
            }
        }
    }

    if (!exhausted) {
        if (scratch.key_spans.items.len == 0) return error.InvalidAppliedDataRange;
        const last = scratch.key_spans.items[scratch.key_spans.items.len - 1];
        try scratch.after_key.ensureTotalCapacity(alloc, last.len);
    }

    if (scratch.key_spans.items.len > 0) {
        var write_txn = try projected.beginWriteTxn();
        errdefer write_txn.abort();
        for (scratch.key_spans.items) |span| {
            try write_txn.delete(scratch.key_bytes.items[span.offset..][0..span.len]);
        }
        try write_txn.commit();
    }

    const deleted_entries = scratch.key_spans.items.len;
    if (!exhausted) {
        if (deleted_entries == 0) return error.InvalidAppliedDataRange;
        const last = scratch.key_spans.items[deleted_entries - 1];
        scratch.after_key.clearRetainingCapacity();
        scratch.after_key.appendSliceAssumeCapacity(
            scratch.key_bytes.items[last.offset..][0..last.len],
        );
    } else {
        scratch.after_key.clearRetainingCapacity();
    }
    scratch.clearPage();
    return .{
        .exhausted = exhausted,
        .deleted_entries = deleted_entries,
    };
}

fn deleteGroupDocumentPhysicalRangePagedWithScratch(
    projected: *docstore.DocStore,
    alloc: std.mem.Allocator,
    logical_prefix: []const u8,
    lower: []const u8,
    upper: []const u8,
    scratch: *DeletePhysicalRangeScratch,
    max_page_entries: usize,
    max_page_bytes: usize,
) !void {
    scratch.resetRange();
    while (true) {
        const page = try deleteGroupDocumentPhysicalRangePage(
            projected,
            alloc,
            logical_prefix,
            lower,
            upper,
            scratch,
            max_page_entries,
            max_page_bytes,
        );
        if (page.exhausted) break;
    }
}

fn deleteGroupDocumentsOutsideRangePaged(
    projected: *docstore.DocStore,
    alloc: std.mem.Allocator,
    group_id: u64,
    byte_range: AppliedDataRange,
    max_page_entries: usize,
    max_page_bytes: usize,
) !void {
    const logical_prefix = try groupDocumentPrefixAlloc(alloc, group_id);
    defer alloc.free(logical_prefix);
    const group_lower = try internal_keys.documentRangeLowerAlloc(alloc, logical_prefix);
    defer alloc.free(group_lower);
    const group_upper = (try internal_keys.documentRangeUpperAlloc(alloc, logical_prefix)) orelse
        return error.InvalidAppliedDataRange;
    defer alloc.free(group_upper);
    var scratch = DeletePhysicalRangeScratch{};
    defer scratch.deinit(alloc);

    if (byte_range.start.len > 0) {
        const retained_lower = try groupDocumentLowerBoundAlloc(alloc, group_id, byte_range.start);
        defer alloc.free(retained_lower);
        try deleteGroupDocumentPhysicalRangePagedWithScratch(
            projected,
            alloc,
            logical_prefix,
            group_lower,
            retained_lower,
            &scratch,
            max_page_entries,
            max_page_bytes,
        );
    }
    if (byte_range.end.len > 0) {
        const retained_upper = (try groupDocumentUpperBoundAlloc(alloc, group_id, byte_range.end)) orelse
            return error.InvalidAppliedDataRange;
        defer alloc.free(retained_upper);
        try deleteGroupDocumentPhysicalRangePagedWithScratch(
            projected,
            alloc,
            logical_prefix,
            retained_upper,
            group_upper,
            &scratch,
            max_page_entries,
            max_page_bytes,
        );
    }
}

/// Reconciles an authoritative DB into the Raft projection without destructive
/// intermediate states. The caller excludes Raft apply for this group. Existing
/// projected keys are validated as a subset first; page commits can therefore
/// only move the projection toward the authoritative root and are safe to retry
/// after any interruption. The root marker is committed only with the final page.
pub fn reconcileAuthoritativeGroupDocumentsPaged(
    projected: *docstore.DocStore,
    source: *docstore.DocStore,
    alloc: std.mem.Allocator,
    group_id: u64,
    byte_range: AppliedDataRange,
    final_metadata_writes: []const docstore.KVPair,
    max_page_entries: usize,
    max_page_bytes: usize,
) !void {
    var source_txn = try source.beginReadTxn();
    defer source_txn.abort();
    try reconcileAuthoritativeGroupDocumentsTxn(projected, &source_txn, false, alloc, group_id, byte_range, final_metadata_writes, max_page_entries, max_page_bytes);
}

pub fn reconcileAuthoritativeGroupDocumentsTxn(
    projected: *docstore.DocStore,
    source_txn: *docstore.DocStore.Txn,
    exact_repair: bool,
    alloc: std.mem.Allocator,
    group_id: u64,
    byte_range: AppliedDataRange,
    final_metadata_writes: []const docstore.KVPair,
    max_page_entries: usize,
    max_page_bytes: usize,
) !void {
    if (max_page_entries == 0 or max_page_bytes == 0) return error.InvalidArgument;
    if (byte_range.start.len > 0 and byte_range.end.len > 0 and
        std.mem.order(u8, byte_range.start, byte_range.end) != .lt)
    {
        return error.InvalidAppliedDataRange;
    }
    // Revalidate even when retrying after the stale rows were deleted.
    if (exact_repair) {
        if (try currentSplitState(projected, alloc, group_id)) |state| {
            defer freeSplitState(alloc, state);
            // A follower can receive PREPARE and START immediately
            // after a COMMIT that invalidated its projection. The
            // authoritative owner still covers the original bounds.
            // Restore documents only, preserving routing, ACK and WAL.
            const routed = try currentRange(projected, alloc, group_id);
            defer range_state.freeRange(alloc, routed);
            const original = try snapshotDocumentRange(group_id, routed, state);
            if (!std.mem.eql(u8, original.start, byte_range.start) or
                !std.mem.eql(u8, original.end, byte_range.end)) return error.SplitSourceProjectionNotReady;
        }
    }
    if (!try sourceContainsProjectedDocuments(projected, source_txn, alloc, group_id, byte_range)) {
        if (!exact_repair) return error.SplitSourceProjectionNotReady;
        // The raw projection cannot know which prepared keys COMMIT deleted.
        // Rebuild only after the native receipt and owner have been verified.
        // No handoff may observe the intermediate pages.
        const logical_prefix = try groupDocumentPrefixAlloc(alloc, group_id);
        defer alloc.free(logical_prefix);
        const lower = try internal_keys.documentRangeLowerAlloc(alloc, logical_prefix);
        defer alloc.free(lower);
        const upper = (try internal_keys.documentRangeUpperAlloc(alloc, logical_prefix)) orelse return error.InvalidAppliedDataRange;
        defer alloc.free(upper);
        var scratch = DeletePhysicalRangeScratch{};
        defer scratch.deinit(alloc);
        try deleteGroupDocumentPhysicalRangePagedWithScratch(projected, alloc, logical_prefix, lower, upper, &scratch, max_page_entries, max_page_bytes);
    }

    const source_lower = try internal_keys.documentRangeLowerAlloc(alloc, byte_range.start);
    defer alloc.free(source_lower);
    const source_upper = if (byte_range.end.len > 0)
        try internal_keys.documentRangeLowerAlloc(alloc, byte_range.end)
    else
        null;
    defer if (source_upper) |bound| alloc.free(bound);

    // The Raft projection stores API values, never schema-bound AROW bytes.
    // Cache one immutable layout for this streaming snapshot; this is bounded
    // by one schema rather than the number of rows or historical epochs.
    var layout_arena = std.heap.ArenaAllocator.init(alloc);
    defer layout_arena.deinit();
    const storage_schema = @import("antfly_local_sources").storage_schema;
    const row_codec = @import("antfly_local_sources").storage_db_algebraic_relational_row_codec;
    const relational_store = @import("antfly_local_sources").storage_db_relational_store;
    var schema: ?storage_schema.TableSchema = null;
    var layout: ?row_codec.PhysicalLayout = null;
    var source_cursor = try source_txn.openCursor();
    defer source_cursor.close();
    source_cursor.setUpperBound(source_upper);
    var entry = try source_cursor.seekAtOrAfter(source_lower);
    while (entry != null) {
        var write_txn = try projected.beginWriteTxn();
        errdefer write_txn.abort();
        var page_entries: usize = 0;
        var page_bytes: usize = 0;
        while (entry) |kv| {
            if (source_upper) |bound| if (std.mem.order(u8, kv.key, bound) != .lt) {
                entry = null;
                break;
            };
            if (!internal_keys.isPrimaryDocumentKey(kv.key) and !internal_keys.isRelationalRowKey(kv.key)) {
                entry = try source_cursor.next();
                continue;
            }
            const raw_key = (try internal_keys.decodeStoredDocumentRowKeyAlloc(alloc, kv.key)) orelse {
                entry = try source_cursor.next();
                continue;
            };
            defer alloc.free(raw_key);
            const projected_key = try groupDocumentStoreKeyAlloc(alloc, group_id, raw_key);
            defer alloc.free(projected_key);
            const logical_value = if (internal_keys.isRelationalRowKey(kv.key)) logical: {
                const version = try relational_store.rowSchemaVersion(kv.value);
                if (schema == null or schema.?.version != version) {
                    schema = null;
                    layout = null;
                    _ = layout_arena.reset(.retain_capacity);
                    const owned = layout_arena.allocator();
                    const schema_key = try storage_schema.schemaVersionKeyAlloc(owned, version);
                    const encoded = source_txn.get(schema_key) catch |err| switch (err) {
                        error.NotFound => return error.UnknownSchemaVersion,
                        else => return err,
                    };
                    schema = try storage_schema.deserializeSchema(owned, encoded);
                    if (schema.?.version != version) return error.InvalidSchema;
                    layout = try row_codec.PhysicalLayout.init(owned, schema.?);
                }
                break :logical try relational_store.decodeValueForSchemaAndLayoutAlloc(alloc, kv.value, schema.?, &layout.?);
            } else null;
            defer if (logical_value) |value| alloc.free(value);
            const value = logical_value orelse kv.value;
            const entry_bytes = std.math.add(usize, projected_key.len, value.len) catch return error.OutOfMemory;
            if (page_entries > 0 and
                (page_entries >= max_page_entries or entry_bytes > max_page_bytes -| page_bytes))
            {
                break;
            }
            try write_txn.put(projected_key, value);
            page_entries += 1;
            page_bytes +|= entry_bytes;
            entry = try source_cursor.next();
            if (page_entries >= max_page_entries or page_bytes >= max_page_bytes) break;
        }
        if (page_entries == 0) {
            write_txn.abort();
            if (entry == null) break;
            continue;
        }
        try write_txn.commit();
    }

    // A replacement generation may narrow the authoritative range. Keys beyond
    // that boundary are not part of the subset comparison, but retaining them
    // would make a later Raft snapshot inconsistent with its declared range.
    // Scan only the two excluded physical intervals so work is proportional to
    // stale documents rather than the retained corpus. Cleanup is bounded and
    // retry-safe; the completion marker remains absent until every stale key
    // has been removed.
    try deleteGroupDocumentsOutsideRangePaged(
        projected,
        alloc,
        group_id,
        byte_range,
        max_page_entries,
        max_page_bytes,
    );

    const active_split = try currentSplitState(projected, alloc, group_id);
    defer if (active_split) |state| freeSplitState(alloc, state);
    const replacement_range: AppliedDataRange = if (active_split != null)
        try currentRange(projected, alloc, group_id)
    else
        try dupeRangeAlloc(alloc, byte_range);
    defer range_state.freeRange(alloc, replacement_range);
    const range_key = try groupRangeKeyAlloc(alloc, group_id);
    defer alloc.free(range_key);
    const encoded_range = try range_state.encodeRangeAlloc(alloc, replacement_range);
    defer alloc.free(encoded_range);
    var final_txn = try projected.beginWriteTxn();
    errdefer final_txn.abort();
    try final_txn.put(range_key, encoded_range);
    for (final_metadata_writes) |write| try final_txn.put(write.key, write.value);
    try final_txn.commit();
}

fn collectGroupDocumentsInPhysicalRange(
    store: *docstore.DocStore,
    alloc: std.mem.Allocator,
    group_id: u64,
    lower: []const u8,
    upper: []const u8,
) ![]AppliedDataKV {
    var txn = try store.beginReadTxn();
    defer txn.abort();
    return try collectGroupDocumentsInPhysicalRangeTxn(&txn, alloc, group_id, lower, upper);
}

fn collectGroupDocumentsInPhysicalRangeTxn(
    txn: *docstore.DocStore.Txn,
    alloc: std.mem.Allocator,
    group_id: u64,
    lower: []const u8,
    upper: []const u8,
) ![]AppliedDataKV {
    const kvs = try docstore.DocStore.scanRangeTxn(alloc, txn, lower, upper);
    var processed: usize = 0;
    defer {
        for (kvs[processed..]) |kv| {
            alloc.free(kv.key);
            alloc.free(kv.value);
        }
        alloc.free(kvs);
    }

    var state = std.ArrayListUnmanaged(AppliedDataKV).empty;
    errdefer {
        for (state.items) |entry| {
            alloc.free(entry.key);
            alloc.free(entry.value);
        }
        state.deinit(alloc);
    }

    const logical_prefix = try groupDocumentPrefixAlloc(alloc, group_id);
    defer alloc.free(logical_prefix);

    for (kvs) |kv| {
        const logical_key = (try internal_keys.decodePrimaryDocumentKeyAlloc(alloc, kv.key)) orelse {
            alloc.free(kv.key);
            alloc.free(kv.value);
            processed += 1;
            continue;
        };
        defer alloc.free(logical_key);
        if (!std.mem.startsWith(u8, logical_key, logical_prefix)) {
            alloc.free(kv.key);
            alloc.free(kv.value);
            processed += 1;
            continue;
        }
        const key = try stripGroupDocumentPrefixAlloc(alloc, logical_key, group_id);
        state.append(alloc, .{ .key = key, .value = kv.value }) catch |err| {
            alloc.free(key);
            return err;
        };
        alloc.free(kv.key);
        processed += 1;
    }
    return try state.toOwnedSlice(alloc);
}

test "paged authoritative reconciliation removes stale out-of-range documents before publication" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const projected_path = try std.fmt.allocPrint(alloc, ".zig-cache/tmp/{s}/paged-reconcile-projected", .{tmp.sub_path});
    defer alloc.free(projected_path);
    const projected_path_z = try alloc.dupeSentinel(u8, projected_path, 0);
    defer alloc.free(projected_path_z);
    var projected = try docstore.DocStore.open(alloc, projected_path_z.ptr, .{});
    defer projected.close();

    const source_path = try std.fmt.allocPrint(alloc, ".zig-cache/tmp/{s}/paged-reconcile-source", .{tmp.sub_path});
    defer alloc.free(source_path);
    const source_path_z = try alloc.dupeSentinel(u8, source_path, 0);
    defer alloc.free(source_path_z);
    var source = try docstore.DocStore.open(alloc, source_path_z.ptr, .{});
    defer source.close();

    try replaceGroupSnapshot(
        &projected,
        alloc,
        61,
        .{ .start = "doc:0", .end = "doc:zz" },
        &.{
            .{ .key = "doc:00", .value = "stale-before-0" },
            .{ .key = "doc:01", .value = "stale-before-1" },
            .{ .key = "doc:02", .value = "stale-before-2" },
            .{ .key = "doc:b", .value = "old" },
            .{ .key = "doc:x", .value = "stale-after-0" },
            .{ .key = "doc:y", .value = "stale-after-1" },
            .{ .key = "doc:z", .value = "stale-after-2" },
        },
    );
    for ([_]AppliedDataKV{
        .{ .key = "doc:b", .value = "new" },
        .{ .key = "doc:c", .value = "added" },
    }) |entry| {
        const key = try internal_keys.documentKeyAlloc(alloc, entry.key);
        defer alloc.free(key);
        try source.put(key, entry.value);
    }

    const marker_key = "\x00\x00__metadata__:paged-reconcile-complete";
    try std.testing.expectError(
        error.InvalidAppliedDataRange,
        reconcileAuthoritativeGroupDocumentsPaged(
            &projected,
            &source,
            alloc,
            61,
            .{ .start = "doc:m", .end = "doc:a" },
            &.{.{ .key = marker_key, .value = "complete" }},
            1,
            1,
        ),
    );
    const state_after_invalid_range = try groupState(&projected, alloc, 61);
    defer freeGroupStateEntries(alloc, state_after_invalid_range);
    try std.testing.expectEqual(@as(usize, 7), state_after_invalid_range.len);
    try std.testing.expectError(error.NotFound, projected.get(alloc, marker_key));

    const logical_prefix = try groupDocumentPrefixAlloc(alloc, 61);
    defer alloc.free(logical_prefix);
    const group_lower = try internal_keys.documentRangeLowerAlloc(alloc, logical_prefix);
    defer alloc.free(group_lower);
    const retained_lower = try groupDocumentLowerBoundAlloc(alloc, 61, "doc:a");
    defer alloc.free(retained_lower);
    var cleanup_scratch = DeletePhysicalRangeScratch{};
    defer cleanup_scratch.deinit(alloc);
    const interrupted_cleanup = try deleteGroupDocumentPhysicalRangePage(
        &projected,
        alloc,
        logical_prefix,
        group_lower,
        retained_lower,
        &cleanup_scratch,
        1,
        1,
    );
    try std.testing.expect(!interrupted_cleanup.exhausted);
    try std.testing.expectEqual(@as(usize, 1), interrupted_cleanup.deleted_entries);
    try std.testing.expect(cleanup_scratch.after_key.items.len > 0);
    try std.testing.expectError(error.NotFound, projected.get(alloc, marker_key));
    const interrupted_state = try groupState(&projected, alloc, 61);
    defer freeGroupStateEntries(alloc, interrupted_state);
    try std.testing.expectEqual(@as(usize, 6), interrupted_state.len);
    try std.testing.expectEqualStrings("doc:01", interrupted_state[0].key);

    const first_resume_key = try alloc.dupe(u8, cleanup_scratch.after_key.items);
    defer alloc.free(first_resume_key);
    const resumed_cleanup = try deleteGroupDocumentPhysicalRangePage(
        &projected,
        alloc,
        logical_prefix,
        group_lower,
        retained_lower,
        &cleanup_scratch,
        1,
        1,
    );
    try std.testing.expect(!resumed_cleanup.exhausted);
    try std.testing.expectEqual(@as(usize, 1), resumed_cleanup.deleted_entries);
    try std.testing.expect(std.mem.order(u8, first_resume_key, cleanup_scratch.after_key.items) == .lt);
    const resumed_state = try groupState(&projected, alloc, 61);
    defer freeGroupStateEntries(alloc, resumed_state);
    try std.testing.expectEqual(@as(usize, 5), resumed_state.len);
    try std.testing.expectEqualStrings("doc:02", resumed_state[0].key);

    for (0..2) |_| {
        try reconcileAuthoritativeGroupDocumentsPaged(
            &projected,
            &source,
            alloc,
            61,
            .{ .start = "doc:a", .end = "doc:m" },
            &.{.{ .key = marker_key, .value = "complete" }},
            1,
            1,
        );
    }

    const state = try groupState(&projected, alloc, 61);
    defer freeGroupStateEntries(alloc, state);
    try std.testing.expectEqual(@as(usize, 2), state.len);
    try std.testing.expectEqualStrings("doc:b", state[0].key);
    try std.testing.expectEqualStrings("new", state[0].value);
    try std.testing.expectEqualStrings("doc:c", state[1].key);
    try std.testing.expectEqualStrings("added", state[1].value);
    const byte_range = try currentRange(&projected, alloc, 61);
    defer range_state.freeRange(alloc, byte_range);
    try std.testing.expectEqualStrings("doc:a", byte_range.start);
    try std.testing.expectEqualStrings("doc:m", byte_range.end);
    const marker = try projected.get(alloc, marker_key);
    defer alloc.free(marker);
    try std.testing.expectEqualStrings("complete", marker);
}

test "paged authoritative reconciliation projects schema-bound relational rows across epochs" {
    const alloc = std.testing.allocator;
    const schema_mod = @import("antfly_local_sources").storage_schema;
    const relational = @import("antfly_local_sources").storage_db_relational_store;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const source_path = try std.fmt.allocPrintSentinel(alloc, ".zig-cache/tmp/{s}/relational-projection-source", .{tmp.sub_path}, 0);
    defer alloc.free(source_path);
    var source = try docstore.DocStore.open(alloc, source_path.ptr, .{});
    defer source.close();
    const projected_path = try std.fmt.allocPrintSentinel(alloc, ".zig-cache/tmp/{s}/relational-projection-target", .{tmp.sub_path}, 0);
    defer alloc.free(projected_path);
    var projected = try docstore.DocStore.open(alloc, projected_path.ptr, .{});
    defer projected.close();
    for ([_]u32{ 1, 2, 1 }, [_][]const u8{ "doc:a", "doc:b", "doc:c" }) |version, key| {
        const schema: schema_mod.TableSchema = .{ .version = version, .storage_mode = .relational, .relational_columns = &.{.{ .name = "id", .path = "id", .column_type = .string, .required = true }} };
        const schema_key = try schema_mod.schemaVersionKeyAlloc(alloc, version);
        defer alloc.free(schema_key);
        const schema_bytes = try schema_mod.serializeSchema(alloc, schema);
        defer alloc.free(schema_bytes);
        try source.put(schema_key, schema_bytes);
        const row_key = try relational.keyAlloc(alloc, key);
        defer alloc.free(row_key);
        const encoded = try relational.encodeValueForSchemaAlloc(alloc, "{\"id\":\"kept\"}", schema);
        defer alloc.free(encoded);
        try source.put(row_key, encoded);
    }
    for (0..2) |_| try reconcileAuthoritativeGroupDocumentsPaged(&projected, &source, alloc, 61, .{ .start = "doc:a", .end = "doc:z" }, &.{}, 1, 1);
    const rows = try groupState(&projected, alloc, 61);
    defer freeGroupStateEntries(alloc, rows);
    try std.testing.expectEqual(@as(usize, 3), rows.len);
    for (rows, [_][]const u8{ "doc:a", "doc:b", "doc:c" }) |row, key| {
        try std.testing.expectEqualStrings(key, row.key);
        try std.testing.expectEqualStrings("{\"id\":\"kept\"}", row.value);
    }
}

test "paged authoritative reconciliation is allocation-failure safe" {
    const setup_alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const projected_path = try std.fmt.allocPrint(setup_alloc, ".zig-cache/tmp/{s}/paged-reconcile-oom-projected", .{tmp.sub_path});
    defer setup_alloc.free(projected_path);
    const projected_path_z = try setup_alloc.dupeSentinel(u8, projected_path, 0);
    defer setup_alloc.free(projected_path_z);
    var projected = try docstore.DocStore.open(setup_alloc, projected_path_z.ptr, .{});
    defer projected.close();

    const source_path = try std.fmt.allocPrint(setup_alloc, ".zig-cache/tmp/{s}/paged-reconcile-oom-source", .{tmp.sub_path});
    defer setup_alloc.free(source_path);
    const source_path_z = try setup_alloc.dupeSentinel(u8, source_path, 0);
    defer setup_alloc.free(source_path_z);
    var source = try docstore.DocStore.open(setup_alloc, source_path_z.ptr, .{});
    defer source.close();

    try replaceGroupSnapshot(
        &projected,
        setup_alloc,
        62,
        .{ .start = "doc:0", .end = "doc:zz" },
        &.{
            .{ .key = "doc:00", .value = "stale-before-0" },
            .{ .key = "doc:01", .value = "stale-before-1" },
            .{ .key = "doc:c", .value = "old" },
            .{ .key = "doc:x", .value = "stale-after-0" },
            .{ .key = "doc:y", .value = "stale-after-1" },
        },
    );
    for ([_]AppliedDataKV{
        .{ .key = "doc:a", .value = "a" },
        .{ .key = "doc:b", .value = "b" },
        .{ .key = "doc:c", .value = "new" },
        .{ .key = "doc:d", .value = "d" },
    }) |entry| {
        const key = try internal_keys.documentKeyAlloc(setup_alloc, entry.key);
        defer setup_alloc.free(key);
        try source.put(key, entry.value);
    }

    const Runner = struct {
        fn run(
            alloc: std.mem.Allocator,
            projected_store: *docstore.DocStore,
            source_store: *docstore.DocStore,
        ) !void {
            const marker_key = "\x00\x00__metadata__:paged-reconcile-oom-complete";
            try reconcileAuthoritativeGroupDocumentsPaged(
                projected_store,
                source_store,
                alloc,
                62,
                .{ .start = "doc:a", .end = "doc:m" },
                &.{.{ .key = marker_key, .value = "complete" }},
                1,
                32,
            );
            const state = try groupState(projected_store, alloc, 62);
            defer freeGroupStateEntries(alloc, state);
            try std.testing.expectEqual(@as(usize, 4), state.len);
            const marker = try projected_store.get(alloc, marker_key);
            defer alloc.free(marker);
            try std.testing.expectEqualStrings("complete", marker);
        }
    };
    try std.testing.checkAllAllocationFailures(
        setup_alloc,
        Runner.run,
        .{ &projected, &source },
    );
}

test "group state range scan is allocation-failure safe" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const path = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/group-state-range-oom", .{tmp.sub_path});
    defer std.testing.allocator.free(path);
    const path_z = try std.testing.allocator.dupeSentinel(u8, path, 0);
    defer std.testing.allocator.free(path_z);
    var store = try docstore.DocStore.open(std.testing.allocator, path_z.ptr, .{});
    defer store.close();

    var writes = std.ArrayListUnmanaged(docstore.OwnedKVPair).empty;
    defer freeOwnedWrites(std.testing.allocator, &writes);
    var deletes = std.ArrayListUnmanaged([]u8).empty;
    defer {
        for (deletes.items) |key| std.testing.allocator.free(key);
        deletes.deinit(std.testing.allocator);
    }
    const operations = [_]DataOperation{
        .{ .set_range = .{ .start = @constCast("doc:a"), .end = @constCast("") } },
        .{ .put = .{ .key = @constCast("doc:n"), .value = @constCast("one") } },
        .{ .put = .{ .key = @constCast("doc:t"), .value = @constCast("two") } },
        .{ .put = .{ .key = @constCast("doc:z"), .value = @constCast("exclusive-end") } },
    };
    try appendOperationEffects(&store, std.testing.allocator, 61, &operations, &writes, &deletes);
    try putOwnedBatch(&store, std.testing.allocator, writes.items, deletes.items);
    const ttl_key = try internal_keys.ttlKeyAlloc(std.testing.allocator, "g:61:doc:t");
    defer std.testing.allocator.free(ttl_key);
    try store.put(ttl_key, "1234");

    const Runner = struct {
        fn run(alloc: std.mem.Allocator, source: *docstore.DocStore) !void {
            const state = try groupStateInRange(source, alloc, 61, .{ .start = "doc:m", .end = "doc:z" });
            defer freeGroupStateEntries(alloc, state);
            try std.testing.expectEqual(@as(usize, 2), state.len);
        }
    };
    try @import("antfly_platform").allocator.checkAllAllocationFailures(std.testing.allocator, Runner.run, .{&store});
}

fn allocPreparedSplitState(
    alloc: std.mem.Allocator,
    original_range_end: []const u8,
    transition: SplitTransition,
) !AppliedSplitState {
    const split_key = try alloc.dupe(u8, transition.split_key);
    errdefer alloc.free(split_key);
    const range_end = try alloc.dupe(u8, original_range_end);
    errdefer alloc.free(range_end);
    return .{
        .phase = .prepare,
        .transition_id = transition.transition_id,
        .attempt_epoch = transition.attempt_epoch,
        .split_key = split_key,
        .new_shard_id = transition.new_shard_id,
        .original_range_end = range_end,
    };
}

fn appendSplitStateWrite(
    alloc: std.mem.Allocator,
    group_id: u64,
    state: AppliedSplitState,
    writes: *std.ArrayListUnmanaged(docstore.OwnedKVPair),
    deletes: *std.ArrayListUnmanaged([]u8),
) !void {
    const key = try groupSplitStateKeyAlloc(alloc, group_id);
    errdefer alloc.free(key);
    const value = try encodeSplitStateAlloc(alloc, state);
    errdefer alloc.free(value);
    removeOwnedWriteByKey(alloc, writes, key);
    removeDeleteByKey(alloc, deletes, key);
    try writes.append(alloc, .{ .key = key, .value = value });
}

fn appendSplitAcknowledgementClear(
    alloc: std.mem.Allocator,
    group_id: u64,
    writes: *std.ArrayListUnmanaged(docstore.OwnedKVPair),
    deletes: *std.ArrayListUnmanaged([]u8),
) !void {
    const key = try groupSplitAcknowledgementKeyAlloc(alloc, group_id);
    defer alloc.free(key);
    removeOwnedWriteByKey(alloc, writes, key);
    removeDeleteByKey(alloc, deletes, key);
    try deletes.append(alloc, try alloc.dupe(u8, key));
}

/// A speculative literal write can already be in the split log when the
/// native owner declines it. The delta sequence is its ordered index.
/// Preserve that sequence as an empty barrier and retire the proof for
/// the document projection in the same write. Never synthesize a delta.
pub fn rejectProjectedStatementRows(store: *docstore.DocStore, alloc: std.mem.Allocator, group_id: u64, index: u64, proof_key: []const u8) !void {
    const key = try groupSplitDeltaKeyAlloc(alloc, group_id, index);
    defer alloc.free(key);
    const replace = check: {
        var txn = try store.beginReadTxn();
        defer txn.abort();
        const delta = txn.get(key) catch |err| switch (err) {
            error.NotFound => {
                _ = txn.get(proof_key) catch |proof_err| switch (proof_err) {
                    error.NotFound => return,
                    else => return proof_err,
                };
                break :check false;
            },
            else => return err,
        };
        try shard_mod.validateSplitDelta(delta);
        break :check true;
    };
    if (!replace) return store.tryPutOrderedBatch(&.{}, &.{proof_key});
    const empty = try shard_mod.encodeSplitDeltaAlloc(alloc, 0, &.{}, &.{});
    defer alloc.free(empty);
    try store.tryPutOrderedBatch(&.{.{ .key = key, .value = empty }}, &.{proof_key});
}

fn appendPendingSplitDelta(
    alloc: std.mem.Allocator,
    group_id: u64,
    sequence: u64,
    delta_writes: *std.ArrayListUnmanaged(docstore.OwnedKVPair),
    delta_deletes: *std.ArrayListUnmanaged([]u8),
    writes: *std.ArrayListUnmanaged(docstore.OwnedKVPair),
    deletes: *std.ArrayListUnmanaged([]u8),
) !void {
    if (sequence == 0) return error.InvalidSplitDeltaSequence;
    if (delta_writes.items.len == 0 and delta_deletes.items.len == 0) return;

    const delta_writes_view = try alloc.alloc(docstore.KVPair, delta_writes.items.len);
    defer alloc.free(delta_writes_view);
    for (delta_writes.items, 0..) |write, i| {
        delta_writes_view[i] = .{ .key = write.key, .value = write.value };
    }
    const delta_deletes_view = try alloc.alloc([]const u8, delta_deletes.items.len);
    defer alloc.free(delta_deletes_view);
    for (delta_deletes.items, 0..) |key, i| delta_deletes_view[i] = key;

    const encoded_delta = try shard_mod.encodeSplitDeltaAlloc(alloc, 0, delta_writes_view, delta_deletes_view);
    defer alloc.free(encoded_delta);
    const delta_key = try groupSplitDeltaKeyAlloc(alloc, group_id, sequence);
    errdefer alloc.free(delta_key);
    const delta_value = try alloc.dupe(u8, encoded_delta);
    errdefer alloc.free(delta_value);
    removeOwnedWriteByKey(alloc, writes, delta_key);
    removeDeleteByKey(alloc, deletes, delta_key);
    try writes.append(alloc, .{ .key = delta_key, .value = delta_value });

    const sequence_key = try groupSplitDeltaSeqKeyAlloc(alloc, group_id);
    errdefer alloc.free(sequence_key);
    removeOwnedWriteByKey(alloc, writes, sequence_key);
    removeDeleteByKey(alloc, deletes, sequence_key);
    var sequence_buf: [8]u8 = undefined;
    std.mem.writeInt(u64, &sequence_buf, sequence, .little);
    const sequence_value = try alloc.dupe(u8, &sequence_buf);
    errdefer alloc.free(sequence_value);
    try writes.append(alloc, .{ .key = sequence_key, .value = sequence_value });

    for (delta_writes.items) |write| {
        alloc.free(write.key);
        alloc.free(write.value);
    }
    delta_writes.clearRetainingCapacity();
    for (delta_deletes.items) |key| alloc.free(key);
    delta_deletes.clearRetainingCapacity();
}

fn appendRaftBatchProtocolEffect(
    store: *docstore.DocStore,
    alloc: std.mem.Allocator,
    group_id: u64,
    version: u16,
    writes: *std.ArrayListUnmanaged(docstore.OwnedKVPair),
    deletes: *std.ArrayListUnmanaged([]u8),
) !void {
    if (!data_raft_protocol.validBatchBarrier(version))
        return error.InvalidRaftBatchProtocolVersion;
    const current = try currentRaftBatchProtocolVersion(store, alloc, group_id);
    // A barrier activates a minimum decoder version. A leader can inherit
    // a stronger unapplied barrier before its own probe observes the marker.
    // Both entries are committed, so replay must keep the stronger floor.
    if (version <= current) return;
    const key = try groupRaftBatchProtocolKeyAlloc(alloc, group_id);
    errdefer alloc.free(key);
    removeOwnedWriteByKey(alloc, writes, key);
    removeDeleteByKey(alloc, deletes, key);
    const value = try alloc.alloc(u8, @sizeOf(u16));
    errdefer alloc.free(value);
    std.mem.writeInt(u16, value[0..2], version, .little);
    try writes.append(alloc, .{ .key = key, .value = value });
}

fn validateMergeSourceIdentity(
    state: AppliedMergeSourceState,
    transition: MergeSourceTransition,
) !void {
    if (state.transition_id != transition.transition_id or
        state.receiver_group_id != transition.receiver_group_id)
        return error.ConflictingMergeTransition;
}

fn appendMergeSourceStateWrite(
    alloc: std.mem.Allocator,
    group_id: u64,
    state: AppliedMergeSourceState,
    writes: *std.ArrayListUnmanaged(docstore.OwnedKVPair),
    deletes: *std.ArrayListUnmanaged([]u8),
) !void {
    const key = try groupMergeSourceStateKeyAlloc(alloc, group_id);
    errdefer alloc.free(key);
    removeOwnedWriteByKey(alloc, writes, key);
    removeDeleteByKey(alloc, deletes, key);
    const encoded = encodeMergeSourceState(state);
    const value = try alloc.dupe(u8, &encoded);
    errdefer alloc.free(value);
    try writes.append(alloc, .{ .key = key, .value = value });
}

fn appendGroupRangeWrite(
    alloc: std.mem.Allocator,
    group_id: u64,
    byte_range: AppliedDataRange,
    writes: *std.ArrayListUnmanaged(docstore.OwnedKVPair),
    deletes: *std.ArrayListUnmanaged([]u8),
) !void {
    const key = try groupRangeKeyAlloc(alloc, group_id);
    errdefer alloc.free(key);
    removeOwnedWriteByKey(alloc, writes, key);
    removeDeleteByKey(alloc, deletes, key);
    const value = try range_state.encodeRangeAlloc(alloc, byte_range);
    errdefer alloc.free(value);
    try writes.append(alloc, .{ .key = key, .value = value });
}

fn appendMergeReceiverStateWrite(
    alloc: std.mem.Allocator,
    group_id: u64,
    state: merge_state.State,
    writes: *std.ArrayListUnmanaged(docstore.OwnedKVPair),
    deletes: *std.ArrayListUnmanaged([]u8),
) ![]const u8 {
    const key = try groupMergeReceiverStateKeyAlloc(alloc, group_id);
    errdefer alloc.free(key);
    removeOwnedWriteByKey(alloc, writes, key);
    removeDeleteByKey(alloc, deletes, key);
    var encoded = std.ArrayListUnmanaged(u8).empty;
    errdefer encoded.deinit(alloc);
    try merge_state.encode(&encoded, alloc, state);
    const value = try encoded.toOwnedSlice(alloc);
    errdefer alloc.free(value);
    try writes.append(alloc, .{ .key = key, .value = value });
    return value;
}

pub fn appendOperationEffects(
    store: *docstore.DocStore,
    alloc: std.mem.Allocator,
    group_id: u64,
    operations: []const DataOperation,
    writes: *std.ArrayListUnmanaged(docstore.OwnedKVPair),
    deletes: *std.ArrayListUnmanaged([]u8),
) !void {
    // Protocol barriers are deliberately metadata-only. Keep their one-time
    // activation path from opening split/range state and, more importantly,
    // from manufacturing an empty split delta.
    if (operations.len == 1) switch (operations[0]) {
        .set_raft_batch_protocol => |version| {
            try appendRaftBatchProtocolEffect(store, alloc, group_id, version, writes, deletes);
            return;
        },
        .require_batch_protocol => |minimum| {
            if (minimum == 0 or (minimum > data_raft_protocol.batch_protocol_version and !data_raft_protocol.isMountedStatementFloor(minimum)) or try currentRaftBatchProtocolVersion(store, alloc, group_id) < minimum) return error.UnsupportedBatchProtocolVersion;
            return;
        },
        else => {},
    };
    var byte_range = try currentRange(store, alloc, group_id);
    defer range_state.freeRange(alloc, byte_range);
    const range_initialized = try hasCurrentRange(store, alloc, group_id);
    var split_state = try currentSplitState(store, alloc, group_id);
    defer if (split_state) |state| freeSplitState(alloc, state);
    var needs_split_ack = false;
    for (operations) |op| switch (op) {
        .acknowledge_split, .finalize_split => needs_split_ack = true,
        else => {},
    };
    var split_acknowledgement = if (needs_split_ack)
        try currentSplitAcknowledgement(store, alloc, group_id)
    else
        null;
    // Avoid an extra metadata lookup on the overwhelmingly common unsplit
    // write path. Acknowledgements require an active split and delta capture
    // only exists while split state is present.
    var source_delta_sequence = if (split_state != null)
        try currentSplitDeltaSequence(store, alloc, group_id)
    else
        0;
    var split_terminal = try currentSplitTerminal(store, alloc, group_id);
    defer if (split_terminal) |terminal| freeSplitTerminal(alloc, terminal);
    var merge_source_state = try currentMergeSourceState(store, alloc, group_id);
    const arbitration = @import("online_topology_arbitration.zig");
    var online_reservation: ?arbitration.Reservation = null;
    for (operations) |op| if (op == .topology_guard) {
        var online_key_buf: [160]u8 = undefined;
        const raw = store.get(alloc, try arbitration.reservationKey(&online_key_buf, group_id)) catch |err| switch (err) {
            error.NotFound => null,
            else => return err,
        };
        defer if (raw) |value| alloc.free(value);
        if (raw) |value| online_reservation = try arbitration.Reservation.decode(value);
        break;
    };
    var merge_receiver_state = try currentMergeReceiverState(store, alloc, group_id);
    defer if (merge_receiver_state) |*state| state.deinit(alloc);
    var needs_raft_batch_protocol = false;
    for (operations) |op| switch (op) {
        .start_split, .finalize_split, .set_raft_batch_protocol, .require_source_pin_protocol, .require_raft_batch_protocol, .require_batch_protocol, .merge_source_transition, .merge_receiver_checkpoint, .merge_copy_fence, .merge_page_fence => needs_raft_batch_protocol = true,
        else => {},
    };
    var raft_batch_protocol_version: u16 = if (needs_raft_batch_protocol)
        try currentRaftBatchProtocolVersion(store, alloc, group_id)
    else
        0;
    const pages = @import("antfly_local_sources").storage_db_merge_page_contract;
    var page_progress: ?std.json.Parsed(pages.Progress) = null;
    defer if (page_progress) |*value| value.deinit();
    if (needs_raft_batch_protocol) {
        const page_key = try groupMergePageKeyAlloc(alloc, group_id);
        defer alloc.free(page_key);
        const raw = store.get(alloc, page_key) catch |err| switch (err) {
            error.NotFound => null,
            else => return err,
        };
        defer if (raw) |value| alloc.free(value);
        if (raw) |value| page_progress = try pages.decode(alloc, value);
    }
    var delta_writes = std.ArrayListUnmanaged(docstore.OwnedKVPair).empty;
    defer {
        for (delta_writes.items) |write| {
            alloc.free(write.key);
            alloc.free(write.value);
        }
        delta_writes.deinit(alloc);
    }
    var delta_deletes = std.ArrayListUnmanaged([]u8).empty;
    defer {
        for (delta_deletes.items) |key| alloc.free(key);
        delta_deletes.deinit(alloc);
    }

    var rows: DocumentEffects = .{ .alloc = alloc, .writes = writes, .deletes = deletes };
    defer rows.index.deinit(alloc);
    var deltas: DocumentEffects = .{ .alloc = alloc, .writes = &delta_writes, .deletes = &delta_deletes };
    defer deltas.index.deinit(alloc);
    var merge_copy_allowed = true;
    var topology_index: ?u64 = null;
    var scoped_merge_copy = false;
    var topology_rejected = false;
    for (operations) |op| {
        if (topology_rejected and op != .topology_guard and op != .topology_end) continue;
        if (op != .put and op != .delete) {
            rows.invalidate();
            deltas.invalidate();
        }
        switch (op) {
            .topology_end => {
                topology_rejected = false;
                topology_index = null;
            },
            .topology_guard => |guard| {
                topology_index = guard.index;
                topology_rejected = false;
                const ordinary_active = split_state != null or
                    (merge_source_state != null and merge_source_state.?.phase != .rolled_back) or
                    (merge_receiver_state != null and merge_receiver_state.?.phase != .finalized and merge_receiver_state.?.phase != .rolled_back);
                const before = online_reservation;
                if (try arbitration.decide(&online_reservation, guard, ordinary_active)) |rejection| {
                    topology_rejected = true;
                    try appendTopologyRejection(alloc, group_id, guard.index, rejection, writes);
                } else if (!std.meta.eql(before, online_reservation)) {
                    var online_key_buf: [160]u8 = undefined;
                    const key = try arbitration.reservationKey(&online_key_buf, group_id);
                    removeOwnedWriteByKey(alloc, writes, key);
                    removeDeleteByKey(alloc, deletes, key);
                    const owned_key = try alloc.dupe(u8, key);
                    errdefer alloc.free(owned_key);
                    const value = try alloc.dupe(u8, &try online_reservation.?.encode());
                    errdefer alloc.free(value);
                    try writes.append(alloc, .{ .key = owned_key, .value = value });
                }
            },
            .require_source_pin_protocol => if (raft_batch_protocol_version < data_raft_protocol.batch_source_pin_protocol_version) return error.UnsupportedBatchProtocolVersion,
            .require_raft_batch_protocol => |required| {
                if (required.owner_group_id) |expected| if (expected != group_id) return error.PrivateIndexOwnerJobChanged;
                if (required.version == 0 or (required.version > data_raft_protocol.batch_protocol_version and !data_raft_protocol.isMountedStatementFloor(required.version)) or raft_batch_protocol_version < required.version) return error.UnsupportedBatchProtocolVersion;
            },
            .require_batch_protocol => |minimum| if (minimum == 0 or (minimum > data_raft_protocol.batch_protocol_version and !data_raft_protocol.isMountedStatementFloor(minimum)) or raft_batch_protocol_version < minimum) return error.UnsupportedBatchProtocolVersion,
            .merge_page_fence => |encoded| {
                scoped_merge_copy = true;
                var parsed = try record_reader.parseFromSlice(db_types.BatchRequest, alloc, encoded, .{});
                defer parsed.deinit();
                const request = parsed.value;
                try pages.validateRequest(request);
                const context = request.merge_replication orelse return error.InvalidMergePage;
                merge_copy_allowed = merge_state.copyAllowed(merge_receiver_state, context);
                if (!merge_copy_allowed) continue;
                const required_page_protocol = if (db_types.requiresGraphRelationshipProtocol(request)) data_raft_protocol.batch_merge_retirements_protocol_version else if (request.merge_page.?.source.retention != null) data_raft_protocol.batch_source_scope_protocol_version else if (request.merge_page.?.source.integrity != null) data_raft_protocol.batch_relational_transfer_protocol_version else if (request.merge_page.?.next_snapshot_position != null) data_raft_protocol.batch_native_snapshot_protocol_version else if (request.merge_page.?.chunk != null) data_raft_protocol.batch_merge_chunk_protocol_version else data_raft_protocol.batch_merge_page_protocol_version;
                if (raft_batch_protocol_version < required_page_protocol) return error.RaftBatchMergeProtocolNotActivated;
                if (page_progress == null) return error.MergePageSourceMissing;
                try pages.validateRange(alloc, merge_receiver_state.?, request);
                switch (try pages.plan(page_progress.?.value, request)) {
                    .replay => merge_copy_allowed = false,
                    .apply => |next| {
                        if (request.merge_page.?.phase == .cleanup)
                            try validateMergeCleanupOverlay(store, alloc, group_id, merge_receiver_state.?, request, writes.items, deletes.items);
                        if (request.merge_page.?.chunk) |chunk| {
                            if (chunk.complete()) {
                                if (merge_source_state != null and merge_source_state.?.phase == .finalized) return error.MergeSourceFenced;
                                const split: ?shard_mod.SplitState = if (split_state) |state| .{ .phase = state.phase, .split_key = state.split_key, .new_shard_id = state.new_shard_id, .started_at = 0, .original_range_end = state.original_range_end } else null;
                                try shard_mod.validateSplitAwareOwnership(byte_range, split, chunk.row_key);
                            }
                            try appendMergeChunkEffects(store, alloc, group_id, page_progress.?.value, request, writes, deletes);
                            if (chunk.complete() and split_state != null and split_state.?.phase == .splitting) {
                                const final_row = writes.items[writes.items.len - 1];
                                const owned_key = try alloc.dupe(u8, final_row.key);
                                errdefer alloc.free(owned_key);
                                const owned_value = try alloc.dupe(u8, final_row.value);
                                errdefer alloc.free(owned_value);
                                removeOwnedWriteByKey(alloc, &delta_writes, owned_key);
                                removeDeleteByKey(alloc, &delta_deletes, owned_key);
                                try delta_writes.append(alloc, .{ .key = owned_key, .value = owned_value });
                            }
                        }
                        const encoded_progress = try appendMergePageWrite(alloc, group_id, next, writes, deletes);
                        page_progress.?.deinit();
                        page_progress = null;
                        page_progress = try pages.decode(alloc, encoded_progress);
                    },
                }
            },
            .merge_copy_fence => |replication| {
                scoped_merge_copy = replication != null;
                if (replication) |context| {
                    if (context.copy_attempt.donor_term != 0 and
                        raft_batch_protocol_version < data_raft_protocol.batch_merge_copy_attempt_protocol_version)
                        return error.RaftBatchMergeProtocolNotActivated;
                }
                merge_copy_allowed = if (replication) |context| merge_state.copyAllowed(merge_receiver_state, context) else true;
                if (merge_copy_allowed) if (replication) |context| if (page_progress) |progress| if (progress.value.matches(context)) return error.MergePageRequired;
            },
            .set_raft_batch_protocol => |version| {
                // Mixed applies may include a negotiated snapshot barrier.
                // Match the standalone setter even when this entry is stale.
                if (!data_raft_protocol.validBatchBarrier(version))
                    return error.InvalidRaftBatchProtocolVersion;
                // Include stronger barriers staged earlier in this apply batch.
                if (version <= raft_batch_protocol_version) continue;
                try appendRaftBatchProtocolEffect(
                    store,
                    alloc,
                    group_id,
                    version,
                    writes,
                    deletes,
                );
                raft_batch_protocol_version = version;
            },
            .put => |put| {
                if (!merge_copy_allowed) continue;
                if (merge_source_state != null and merge_source_state.?.phase == .finalized)
                    return error.MergeSourceFenced;
                const shard_split_state: ?shard_mod.SplitState = if (split_state) |state| .{
                    .phase = state.phase,
                    .split_key = state.split_key,
                    .new_shard_id = state.new_shard_id,
                    .started_at = 0,
                    .original_range_end = state.original_range_end,
                } else null;
                if (!scoped_merge_copy) if (merge_rows.receivingRange(merge_receiver_state)) |base|
                    try merge_rows.requireKey(base, put.key);
                try shard_mod.validateSplitAwareOwnership(byte_range, shard_split_state, put.key);
                const state_key = try groupDocumentStoreKeyAlloc(alloc, group_id, put.key);
                try rows.stage(state_key, put.value);
                if (split_state != null and split_state.?.phase == .splitting) {
                    try deltas.stage(try alloc.dupe(u8, state_key), put.value);
                }
            },
            .delete => |key_to_delete| {
                if (!merge_copy_allowed) continue;
                if (merge_source_state != null and merge_source_state.?.phase == .finalized)
                    return error.MergeSourceFenced;
                const shard_split_state: ?shard_mod.SplitState = if (split_state) |state| .{
                    .phase = state.phase,
                    .split_key = state.split_key,
                    .new_shard_id = state.new_shard_id,
                    .started_at = 0,
                    .original_range_end = state.original_range_end,
                } else null;
                if (!scoped_merge_copy) if (merge_rows.receivingRange(merge_receiver_state)) |base|
                    try merge_rows.requireKey(base, key_to_delete);
                try shard_mod.validateSplitAwareOwnership(byte_range, shard_split_state, key_to_delete);
                const state_key = try groupDocumentStoreKeyAlloc(alloc, group_id, key_to_delete);
                try rows.stage(state_key, null);
                if (split_state != null and split_state.?.phase == .splitting) {
                    try deltas.stage(try alloc.dupe(u8, state_key), null);
                }
            },
            .set_range => |range| {
                range_state.freeRange(alloc, byte_range);
                byte_range = .{
                    .start = try alloc.dupe(u8, range.start),
                    .end = try alloc.dupe(u8, range.end),
                };
                const range_key = try groupRangeKeyAlloc(alloc, group_id);
                errdefer alloc.free(range_key);
                removeOwnedWriteByKey(alloc, writes, range_key);
                removeDeleteByKey(alloc, deletes, range_key);
                const range_value = try range_state.encodeRangeAlloc(alloc, byte_range);
                errdefer alloc.free(range_value);
                try writes.append(alloc, .{ .key = range_key, .value = range_value });
            },
            .prepare_split => |prepare| {
                if (prepare.attempt_epoch == 0) return error.InvalidSplitAttemptEpoch;
                if (split_terminal) |terminal| {
                    if (prepare.attempt_epoch < terminal.attempt_epoch) continue;
                    if (prepare.attempt_epoch == terminal.attempt_epoch) {
                        try validateSplitTerminalIdentity(terminal, prepare.transition_id, prepare.attempt_epoch, prepare.new_shard_id, prepare.split_key);
                        continue;
                    }
                }
                if (split_state) |state| {
                    const already_prepared = switch (state.phase) {
                        .prepare, .splitting, .finalizing => state.transition_id == prepare.transition_id and
                            state.attempt_epoch == prepare.attempt_epoch and
                            state.new_shard_id == prepare.new_shard_id and
                            std.mem.eql(u8, state.split_key, prepare.split_key),
                        .none, .rolling_back => false,
                    };
                    if (already_prepared) continue;
                    if (state.phase == .prepare or state.phase == .splitting or state.phase == .finalizing)
                        return error.ConflictingSplitTransition;
                }
                // The native owner can predate the projection's first range
                // record. Bootstrap once from its ordered descriptor, after
                // rejecting stale attempts and before capturing the old end.
                if (!range_initialized and split_state == null and split_terminal == null and
                    byte_range.start.len == 0 and byte_range.end.len == 0)
                {
                    if (prepare.initial_range) |bounds| {
                        const initial = try dupeRangeAlloc(alloc, bounds);
                        range_state.freeRange(alloc, byte_range);
                        byte_range = initial;
                        try appendGroupRangeWrite(alloc, group_id, byte_range, writes, deletes);
                    }
                }
                const shard_split_state: ?shard_mod.SplitState = if (split_state) |state| .{
                    .phase = state.phase,
                    .split_key = state.split_key,
                    .new_shard_id = state.new_shard_id,
                    .started_at = 0,
                    .original_range_end = state.original_range_end,
                } else null;
                try shard_mod.validatePrepareSplit(byte_range, shard_split_state, prepare.split_key);

                if (split_state) |state| {
                    freeSplitState(alloc, state);
                    split_state = null;
                }

                split_state = try allocPreparedSplitState(alloc, byte_range.end, prepare);
                try appendSplitStateWrite(alloc, group_id, split_state.?, writes, deletes);

                try appendSplitAcknowledgementClear(alloc, group_id, writes, deletes);
                split_acknowledgement = null;
            },
            .start_split => |start| {
                if (start.attempt_epoch == 0) return error.InvalidSplitAttemptEpoch;
                if (split_terminal) |terminal| {
                    if (start.attempt_epoch < terminal.attempt_epoch) continue;
                    if (start.attempt_epoch == terminal.attempt_epoch) {
                        try validateSplitTerminalIdentity(terminal, start.transition_id, start.attempt_epoch, start.new_shard_id, start.split_key);
                        continue;
                    }
                }
                if (split_state) |state| {
                    const already_started = switch (state.phase) {
                        .splitting, .finalizing => state.transition_id == start.transition_id and
                            state.attempt_epoch == start.attempt_epoch and
                            state.new_shard_id == start.new_shard_id and
                            std.mem.eql(u8, state.split_key, start.split_key),
                        .none, .prepare, .rolling_back => false,
                    };
                    if (already_started) continue;
                    if (state.phase == .splitting or state.phase == .finalizing)
                        return error.ConflictingSplitTransition;
                }
                if (split_state == null) {
                    // A replacement generation can inherit a Raft applied index
                    // just ahead of its projected state. Start carries the full
                    // transition identity, so recover the missing prepare only
                    // while the unsplit range still validates it. Conflicting or
                    // already-narrowed generations remain rejected below.
                    try shard_mod.validatePrepareSplit(byte_range, null, start.split_key);
                    split_state = try allocPreparedSplitState(alloc, byte_range.end, start);
                    try appendSplitAcknowledgementClear(alloc, group_id, writes, deletes);
                    split_acknowledgement = null;
                }
                const shard_split_state: ?shard_mod.SplitState = if (split_state) |state| .{
                    .phase = state.phase,
                    .split_key = state.split_key,
                    .new_shard_id = state.new_shard_id,
                    .started_at = 0,
                    .original_range_end = state.original_range_end,
                } else null;
                try shard_mod.validateStartSplit(shard_split_state, start.split_key);
                try validateSplitIdentity(split_state.?, start.transition_id, start.attempt_epoch, start.new_shard_id, start.split_key);

                split_state.?.phase = .splitting;

                const original_start = try alloc.dupe(u8, byte_range.start);
                errdefer alloc.free(original_start);
                range_state.freeRange(alloc, byte_range);
                byte_range = .{
                    .start = original_start,
                    .end = try alloc.dupe(u8, start.split_key),
                };

                const range_key = try groupRangeKeyAlloc(alloc, group_id);
                errdefer alloc.free(range_key);
                removeOwnedWriteByKey(alloc, writes, range_key);
                removeDeleteByKey(alloc, deletes, range_key);
                const range_value = try range_state.encodeRangeAlloc(alloc, byte_range);
                errdefer alloc.free(range_value);
                try writes.append(alloc, .{ .key = range_key, .value = range_value });

                try appendSplitStateWrite(alloc, group_id, split_state.?, writes, deletes);

                const split_delta_seq_key = try groupSplitDeltaSeqKeyAlloc(alloc, group_id);
                errdefer alloc.free(split_delta_seq_key);
                removeOwnedWriteByKey(alloc, writes, split_delta_seq_key);
                removeDeleteByKey(alloc, deletes, split_delta_seq_key);
                if (raft_batch_protocol_version >= data_raft_protocol.batch_split_finalize_ack_protocol_version) source_delta_sequence = 0;
                var zero_seq: [8]u8 = undefined;
                std.mem.writeInt(u64, &zero_seq, 0, .little);
                const zero_seq_value = try alloc.dupe(u8, &zero_seq);
                errdefer alloc.free(zero_seq_value);
                try writes.append(alloc, .{ .key = split_delta_seq_key, .value = zero_seq_value });
            },
            .acknowledge_split => |acknowledgement| {
                const state = split_state orelse return error.SplitInProgress;
                try validateSplitIdentity(state, acknowledgement.transition_id, acknowledgement.attempt_epoch, acknowledgement.destination_group_id, null);
                if (state.phase != .splitting and state.phase != .finalizing) return error.SplitInProgress;
                if (split_acknowledgement) |current| {
                    if (current.transition_id != acknowledgement.transition_id or
                        current.attempt_epoch != acknowledgement.attempt_epoch or
                        current.destination_group_id != acknowledgement.destination_group_id)
                        return error.ConflictingSplitTransition;
                    if (acknowledgement.delta_sequence <= current.delta_sequence) continue;
                }
                if (acknowledgement.delta_sequence > source_delta_sequence)
                    return error.SplitAcknowledgementAheadOfSource;
                const acknowledgement_key = try groupSplitAcknowledgementKeyAlloc(alloc, group_id);
                errdefer alloc.free(acknowledgement_key);
                removeOwnedWriteByKey(alloc, writes, acknowledgement_key);
                removeDeleteByKey(alloc, deletes, acknowledgement_key);
                const value = try alloc.alloc(u8, 32);
                errdefer alloc.free(value);
                std.mem.writeInt(u64, value[0..8], acknowledgement.transition_id, .little);
                std.mem.writeInt(u64, value[8..16], acknowledgement.attempt_epoch, .little);
                std.mem.writeInt(u64, value[16..24], acknowledgement.destination_group_id, .little);
                std.mem.writeInt(u64, value[24..32], acknowledgement.delta_sequence, .little);
                try writes.append(alloc, .{ .key = acknowledgement_key, .value = value });
                split_acknowledgement = acknowledgement;
            },
            .finalize_split => |finalize| {
                if (finalize.attempt_epoch == 0) return error.InvalidSplitAttemptEpoch;
                if (split_terminal) |terminal| {
                    if (finalize.attempt_epoch < terminal.attempt_epoch) continue;
                    if (finalize.attempt_epoch == terminal.attempt_epoch) {
                        try validateSplitTerminalIdentity(terminal, finalize.transition_id, finalize.attempt_epoch, finalize.new_shard_id, finalize.split_key);
                        if (terminal.outcome != .finalized) return error.ConflictingSplitTransition;
                        continue;
                    }
                }
                if (split_state) |state| try validateSplitIdentity(state, finalize.transition_id, finalize.attempt_epoch, finalize.new_shard_id, finalize.split_key);
                const shard_split_state: ?shard_mod.SplitState = if (split_state) |state| .{
                    .phase = state.phase,
                    .split_key = state.split_key,
                    .new_shard_id = state.new_shard_id,
                    .started_at = 0,
                    .original_range_end = state.original_range_end,
                } else null;
                try shard_mod.validateFinalizeSplit(shard_split_state);
                // Replay pre-barrier entries with their original semantics. After
                // activation all replicas consume the same refusal receipt,
                // including the native document-store apply delegate.
                if (raft_batch_protocol_version >= data_raft_protocol.batch_split_finalize_ack_protocol_version) {
                    const caught_up = if (split_acknowledgement) |ack|
                        ack.transition_id == finalize.transition_id and ack.attempt_epoch == finalize.attempt_epoch and
                            ack.destination_group_id == finalize.new_shard_id and ack.delta_sequence == source_delta_sequence
                    else
                        false;
                    if (!caught_up or delta_writes.items.len != 0 or delta_deletes.items.len != 0) {
                        try appendTopologyRejection(alloc, group_id, topology_index orelse return error.SplitInProgress, .busy, writes);
                        topology_rejected = true;
                        continue;
                    }
                }
                try appendFinalizeSplitDeletes(store, alloc, group_id, split_state.?, writes, deletes, raft_batch_protocol_version >= data_raft_protocol.batch_split_finalize_ack_protocol_version);
                try appendSplitDeltaClears(store, alloc, group_id, deletes);
                const split_state_key = try groupSplitStateKeyAlloc(alloc, group_id);
                defer alloc.free(split_state_key);
                removeOwnedWriteByKey(alloc, writes, split_state_key);
                removeDeleteByKey(alloc, deletes, split_state_key);
                try deletes.append(alloc, try alloc.dupe(u8, split_state_key));
                removeOwnedWritesWithPrefix(alloc, writes, "\x00\x00__metadata__:data_group_split_delta:");
                const split_delta_seq_key = try groupSplitDeltaSeqKeyAlloc(alloc, group_id);
                defer alloc.free(split_delta_seq_key);
                removeOwnedWriteByKey(alloc, writes, split_delta_seq_key);
                try appendSplitTerminal(
                    alloc,
                    group_id,
                    .{
                        .transition_id = finalize.transition_id,
                        .attempt_epoch = finalize.attempt_epoch,
                        .destination_group_id = finalize.new_shard_id,
                        .split_key = finalize.split_key,
                        .outcome = .finalized,
                    },
                    &split_terminal,
                    writes,
                    deletes,
                );
                freeSplitState(alloc, split_state.?);
                split_state = null;
            },
            .rollback_split => |rollback| {
                if (rollback.attempt_epoch == 0) return error.InvalidSplitAttemptEpoch;
                if (split_terminal) |terminal| {
                    if (rollback.attempt_epoch < terminal.attempt_epoch) continue;
                    if (rollback.attempt_epoch == terminal.attempt_epoch) {
                        try validateSplitTerminalIdentity(terminal, rollback.transition_id, rollback.attempt_epoch, rollback.new_shard_id, rollback.split_key);
                        if (terminal.outcome != .rolled_back) return error.ConflictingSplitTransition;
                        continue;
                    }
                }
                const terminal: AppliedSplitTerminal = .{
                    .transition_id = rollback.transition_id,
                    .attempt_epoch = rollback.attempt_epoch,
                    .destination_group_id = rollback.new_shard_id,
                    .split_key = rollback.split_key,
                    .outcome = .rolled_back,
                };
                if (rollback.allow_unprepared and (split_state == null or split_state.?.phase == .none)) {
                    if (rollback.transition_id == 0 or rollback.new_shard_id == 0 or rollback.new_shard_id == group_id or rollback.split_key.len == 0)
                        return error.InvalidSplitState;
                    // A finalized predecessor can retain its source ACK.
                    // It cannot accompany the new cancellation tombstone.
                    // Preserve historical legacy entry replay.
                    if (rollback.statement_cancel) {
                        try appendSplitAcknowledgementClear(alloc, group_id, writes, deletes);
                        split_acknowledgement = null;
                    }
                    try shard_mod.validatePrepareSplit(byte_range, null, rollback.split_key);
                    try appendSplitTerminal(alloc, group_id, terminal, &split_terminal, writes, deletes);
                    continue;
                }
                if (split_state) |state| try validateSplitIdentity(state, rollback.transition_id, rollback.attempt_epoch, rollback.new_shard_id, rollback.split_key);
                const shard_split_state: ?shard_mod.SplitState = if (split_state) |state| .{
                    .phase = state.phase,
                    .split_key = state.split_key,
                    .new_shard_id = state.new_shard_id,
                    .started_at = 0,
                    .original_range_end = state.original_range_end,
                } else null;
                try shard_mod.validateRollbackSplit(shard_split_state);
                const original_start = try alloc.dupe(u8, byte_range.start);
                errdefer alloc.free(original_start);
                range_state.freeRange(alloc, byte_range);
                byte_range = .{
                    .start = original_start,
                    .end = try alloc.dupe(u8, split_state.?.original_range_end),
                };
                const range_key = try groupRangeKeyAlloc(alloc, group_id);
                errdefer alloc.free(range_key);
                removeOwnedWriteByKey(alloc, writes, range_key);
                removeDeleteByKey(alloc, deletes, range_key);
                const range_value = try range_state.encodeRangeAlloc(alloc, byte_range);
                errdefer alloc.free(range_value);
                try writes.append(alloc, .{ .key = range_key, .value = range_value });

                try appendSplitDeltaClears(store, alloc, group_id, deletes);
                const split_state_key = try groupSplitStateKeyAlloc(alloc, group_id);
                defer alloc.free(split_state_key);
                removeOwnedWriteByKey(alloc, writes, split_state_key);
                removeDeleteByKey(alloc, deletes, split_state_key);
                try deletes.append(alloc, try alloc.dupe(u8, split_state_key));
                removeOwnedWritesWithPrefix(alloc, writes, "\x00\x00__metadata__:data_group_split_delta:");
                const split_delta_seq_key = try groupSplitDeltaSeqKeyAlloc(alloc, group_id);
                defer alloc.free(split_delta_seq_key);
                removeOwnedWriteByKey(alloc, writes, split_delta_seq_key);
                const acknowledgement_key = try groupSplitAcknowledgementKeyAlloc(alloc, group_id);
                defer alloc.free(acknowledgement_key);
                removeOwnedWriteByKey(alloc, writes, acknowledgement_key);
                removeDeleteByKey(alloc, deletes, acknowledgement_key);
                try deletes.append(alloc, try alloc.dupe(u8, acknowledgement_key));
                split_acknowledgement = null;
                try appendSplitTerminal(alloc, group_id, terminal, &split_terminal, writes, deletes);
                freeSplitState(alloc, split_state.?);
                split_state = null;
            },
            .merge_source_transition => |transition| {
                if (raft_batch_protocol_version < data_raft_protocol.batch_merge_transition_protocol_version)
                    return error.RaftBatchMergeProtocolNotActivated;
                if (transition.transition_id == 0 or transition.receiver_group_id == 0 or
                    transition.receiver_group_id == group_id or transition.raft_index == 0)
                    return error.InvalidMergeSourceTransition;
                if (merge_source_state) |current| {
                    if (current.transition_id == transition.transition_id and
                        (current.phase == .finalized or current.phase == .rolled_back))
                    {
                        try validateMergeSourceIdentity(current, transition);
                        continue;
                    }
                }
                switch (transition.kind) {
                    .prepare => if (merge_source_state) |current| switch (current.phase) {
                        .accepting => {
                            try validateMergeSourceIdentity(current, transition);
                            continue;
                        },
                        .finalized => return error.ConflictingMergeTransition,
                        .rolled_back => {
                            if (current.transition_id == transition.transition_id) {
                                try validateMergeSourceIdentity(current, transition);
                                continue;
                            }
                        },
                    },
                    .finalize => {
                        const current = merge_source_state orelse return error.MergeTransitionNotReady;
                        try validateMergeSourceIdentity(current, transition);
                        switch (current.phase) {
                            .accepting => {},
                            .finalized => continue,
                            .rolled_back => return error.ConflictingMergeTransition,
                        }
                    },
                    .rollback => if (merge_source_state) |current| switch (current.phase) {
                        .accepting => try validateMergeSourceIdentity(current, transition),
                        .finalized => return error.ConflictingMergeTransition,
                        .rolled_back => {
                            if (current.transition_id == transition.transition_id) {
                                try validateMergeSourceIdentity(current, transition);
                                continue;
                            }
                        },
                    },
                }
                merge_source_state = .{
                    .transition_id = transition.transition_id,
                    .receiver_group_id = transition.receiver_group_id,
                    .phase = switch (transition.kind) {
                        .prepare => .accepting,
                        .finalize => .finalized,
                        .rollback => .rolled_back,
                    },
                    .applied_index = transition.raft_index,
                };
                try appendMergeSourceStateWrite(
                    alloc,
                    group_id,
                    merge_source_state.?,
                    writes,
                    deletes,
                );
            },
            .merge_receiver_checkpoint => |owned_checkpoint| {
                if (owned_checkpoint.checkpoint.kind == .qualify_cutover and
                    raft_batch_protocol_version < data_raft_protocol.batch_merge_cutover_receipt_protocol_version)
                    return error.RaftBatchMergeProtocolNotActivated;
                if (owned_checkpoint.checkpoint.page_source) |source| if (source.retention != null and
                    raft_batch_protocol_version < data_raft_protocol.batch_source_scope_protocol_version)
                    return error.RaftBatchMergeProtocolNotActivated;
                if (owned_checkpoint.checkpoint.page_source) |source| if (source.integrity != null and
                    raft_batch_protocol_version < data_raft_protocol.batch_relational_transfer_protocol_version)
                    return error.RaftBatchMergeProtocolNotActivated;
                if (owned_checkpoint.checkpoint.copy_attempt.donor_term != 0 and
                    raft_batch_protocol_version < data_raft_protocol.batch_merge_copy_attempt_protocol_version)
                    return error.RaftBatchMergeProtocolNotActivated;
                if (raft_batch_protocol_version < data_raft_protocol.batch_merge_transition_protocol_version)
                    return error.RaftBatchMergeProtocolNotActivated;
                // Every replica owns an independent durable apply projection. A
                // donor coordinator can reconcile only its local copy before it
                // proposes the receiver checkpoint, so a freshly placed receiver
                // replica has no range record yet. The first replicated accept is
                // the authoritative initialization boundary for that pristine
                // projection. Once any range has been published, exact base-range
                // validation remains fail closed.
                const checkpoint_range: AppliedDataRange = .{
                    .start = owned_checkpoint.checkpoint.receiver_base_start,
                    .end = owned_checkpoint.checkpoint.receiver_base_end,
                };
                const plan = try merge_state.planCheckpointApply(
                    alloc,
                    if (merge_receiver_state) |*state| state else null,
                    if (!range_initialized and merge_receiver_state == null and
                        owned_checkpoint.checkpoint.kind == .accept)
                        checkpoint_range
                    else
                        byte_range,
                    owned_checkpoint.checkpoint,
                );
                defer plan.deinit(alloc);

                const page_plan = try pages.checkpointPlan(merge_receiver_state, plan.state, owned_checkpoint.checkpoint, if (page_progress) |value| value.value else null);
                switch (page_plan) {
                    .unchanged => {},
                    .clear => {
                        const page_key = try groupMergePageKeyAlloc(alloc, group_id);
                        errdefer alloc.free(page_key);
                        removeOwnedWriteByKey(alloc, writes, page_key);
                        removeDeleteByKey(alloc, deletes, page_key);
                        try deletes.append(alloc, page_key);
                        if (page_progress) |*value| value.deinit();
                        page_progress = null;
                    },
                    .bind => |progress| {
                        const required_page_protocol = if (progress.source.retention != null) data_raft_protocol.batch_source_scope_protocol_version else if (progress.source.integrity != null) data_raft_protocol.batch_relational_transfer_protocol_version else data_raft_protocol.batch_merge_page_protocol_version;
                        if (raft_batch_protocol_version < required_page_protocol) return error.RaftBatchMergeProtocolNotActivated;
                        const encoded_progress = try appendMergePageWrite(alloc, group_id, progress, writes, deletes);
                        if (page_progress) |*value| value.deinit();
                        page_progress = null;
                        page_progress = try pages.decode(alloc, encoded_progress);
                    },
                }
                if (page_plan != .unchanged) try clearMergeChunkEffects(store, alloc, group_id, writes, deletes);

                const next_start = try alloc.dupe(u8, plan.range.start);
                const next_end = alloc.dupe(u8, plan.range.end) catch |err| {
                    alloc.free(next_start);
                    return err;
                };
                range_state.freeRange(alloc, byte_range);
                byte_range = .{ .start = next_start, .end = next_end };
                try appendGroupRangeWrite(alloc, group_id, byte_range, writes, deletes);

                const encoded_state = try appendMergeReceiverStateWrite(
                    alloc,
                    group_id,
                    plan.state,
                    writes,
                    deletes,
                );
                if (merge_receiver_state) |*state| state.deinit(alloc);
                merge_receiver_state = try merge_state.decodeAlloc(alloc, encoded_state);
            },
            .flush_split_delta => |raft_index| {
                if (split_state != null and split_state.?.phase == .splitting and
                    (delta_writes.items.len > 0 or delta_deletes.items.len > 0))
                {
                    if (raft_index <= source_delta_sequence) return error.InvalidSplitDeltaSequence;
                    try appendPendingSplitDelta(
                        alloc,
                        group_id,
                        raft_index,
                        &delta_writes,
                        &delta_deletes,
                        writes,
                        deletes,
                    );
                    source_delta_sequence = raft_index;
                }
            },
        }
    }

    if (split_state != null and split_state.?.phase == .splitting and (delta_writes.items.len > 0 or delta_deletes.items.len > 0)) {
        try appendPendingSplitDelta(
            alloc,
            group_id,
            std.math.add(u64, source_delta_sequence, 1) catch return error.InvalidSplitDeltaSequence,
            &delta_writes,
            &delta_deletes,
            writes,
            deletes,
        );
    }
}

pub fn putOwnedBatch(
    store: *docstore.DocStore,
    alloc: std.mem.Allocator,
    writes: []const docstore.OwnedKVPair,
    deletes: []const []const u8,
) !void {
    return submitOwnedBatch(store, alloc, writes, deletes, .ordinary);
}

pub fn putOrderedBatch(
    store: *docstore.DocStore,
    alloc: std.mem.Allocator,
    writes: []const docstore.OwnedKVPair,
    deletes: []const []const u8,
) !void {
    return submitOwnedBatch(store, alloc, writes, deletes, .ordered);
}

fn submitOwnedBatch(
    store: *docstore.DocStore,
    alloc: std.mem.Allocator,
    writes: []const docstore.OwnedKVPair,
    deletes: []const []const u8,
    mode: enum { ordinary, ordered },
) !void {
    const borrowed = try alloc.alloc(docstore.KVPair, writes.len);
    defer alloc.free(borrowed);
    for (writes, 0..) |write, i| {
        borrowed[i] = .{
            .key = write.key,
            .value = write.value,
        };
    }
    switch (mode) {
        .ordinary => try store.putBatch(borrowed, deletes),
        .ordered => try store.tryPutOrderedBatch(borrowed, deletes),
    }
}

pub fn freeOwnedWrites(
    alloc: std.mem.Allocator,
    writes: *std.ArrayListUnmanaged(docstore.OwnedKVPair),
) void {
    for (writes.items) |write| {
        alloc.free(write.key);
        alloc.free(write.value);
    }
    writes.deinit(alloc);
}

fn groupDocumentPrefixAlloc(alloc: std.mem.Allocator, group_id: u64) ![]u8 {
    return try std.fmt.allocPrint(alloc, "g:{d}:", .{group_id});
}

/// Keep the existing swap-remove order, including the order encoded into a
/// split delta. Borrowed keys stay valid until their effect is displaced or
/// a non-row operation takes ownership of the lists again.
const DocumentEffects = struct {
    const Location = union(enum) { write: usize, delete: usize };
    const scan_limit = 32;

    alloc: std.mem.Allocator,
    writes: *std.ArrayListUnmanaged(docstore.OwnedKVPair),
    deletes: *std.ArrayListUnmanaged([]u8),
    index: std.StringHashMapUnmanaged(Location) = .empty,
    scan_only: bool = false,

    fn invalidate(self: *DocumentEffects) void {
        if (self.index.count() != 0) self.index.clearRetainingCapacity();
        self.scan_only = false;
    }

    fn indexExisting(self: *DocumentEffects) !void {
        const count = self.writes.items.len + self.deletes.items.len;
        if (count < scan_limit or self.scan_only or self.index.count() != 0) return;
        try self.index.ensureTotalCapacity(self.alloc, @intCast(count));
        for (self.writes.items, 0..) |pair, i| self.index.putAssumeCapacity(pair.key, .{ .write = i });
        for (self.deletes.items, 0..) |key, i| self.index.putAssumeCapacity(key, .{ .delete = i });
        // A caller can seed the overlay with repeated effects. Preserve the
        // original remove-all semantics for the rest of that row sequence.
        if (self.index.count() != count) {
            self.index.clearRetainingCapacity();
            self.scan_only = true;
        }
    }

    fn displace(self: *DocumentEffects, prior: Location) void {
        switch (prior) {
            .write => |i| {
                const removed = self.writes.swapRemove(i);
                if (i < self.writes.items.len)
                    self.index.getPtr(self.writes.items[i].key).?.* = .{ .write = i };
                self.alloc.free(removed.key);
                self.alloc.free(removed.value);
            },
            .delete => |i| {
                const removed = self.deletes.swapRemove(i);
                if (i < self.deletes.items.len)
                    self.index.getPtr(self.deletes.items[i]).?.* = .{ .delete = i };
                self.alloc.free(removed);
            },
        }
    }

    /// Consume key on every path. Reserve all storage before removing a
    /// previous value so callers always own a valid, independently freeable list.
    fn stage(self: *DocumentEffects, key: []u8, value: ?[]const u8) !void {
        errdefer self.alloc.free(key);
        const owned = if (value) |bytes| try self.alloc.dupe(u8, bytes) else null;
        errdefer if (owned) |bytes| self.alloc.free(bytes);
        if (owned != null) {
            try self.writes.ensureUnusedCapacity(self.alloc, 1);
        } else {
            try self.deletes.ensureUnusedCapacity(self.alloc, 1);
        }
        try self.indexExisting();
        if (self.index.count() != 0) {
            const slot = try self.index.getOrPut(self.alloc, key);
            if (slot.found_existing) {
                slot.key_ptr.* = key;
                self.displace(slot.value_ptr.*);
            }
            slot.value_ptr.* = if (owned != null)
                .{ .write = self.writes.items.len }
            else
                .{ .delete = self.deletes.items.len };
        } else {
            removeOwnedWriteByKey(self.alloc, self.writes, key);
            removeDeleteByKey(self.alloc, self.deletes, key);
        }
        if (owned) |bytes| {
            self.writes.appendAssumeCapacity(.{ .key = key, .value = bytes });
        } else {
            self.deletes.appendAssumeCapacity(key);
        }
    }
};

fn removeOwnedWriteByKey(
    alloc: std.mem.Allocator,
    writes: *std.ArrayListUnmanaged(docstore.OwnedKVPair),
    key: []const u8,
) void {
    var i: usize = 0;
    while (i < writes.items.len) {
        if (std.mem.eql(u8, writes.items[i].key, key)) {
            const removed = writes.swapRemove(i);
            alloc.free(removed.key);
            alloc.free(removed.value);
            continue;
        }
        i += 1;
    }
}

fn removeDeleteByKey(
    alloc: std.mem.Allocator,
    deletes: *std.ArrayListUnmanaged([]u8),
    key: []const u8,
) void {
    var i: usize = 0;
    while (i < deletes.items.len) {
        if (std.mem.eql(u8, deletes.items[i], key)) {
            const removed = deletes.swapRemove(i);
            alloc.free(removed);
            continue;
        }
        i += 1;
    }
}

fn removeOwnedWritesWithPrefix(
    alloc: std.mem.Allocator,
    writes: *std.ArrayListUnmanaged(docstore.OwnedKVPair),
    prefix: []const u8,
) void {
    var i: usize = 0;
    while (i < writes.items.len) {
        if (std.mem.startsWith(u8, writes.items[i].key, prefix)) {
            const removed = writes.swapRemove(i);
            alloc.free(removed.key);
            alloc.free(removed.value);
            continue;
        }
        i += 1;
    }
}

fn appendSplitTerminal(
    alloc: std.mem.Allocator,
    group_id: u64,
    terminal: AppliedSplitTerminal,
    current: *?AppliedSplitTerminal,
    writes: *std.ArrayListUnmanaged(docstore.OwnedKVPair),
    deletes: *std.ArrayListUnmanaged([]u8),
) !void {
    const key = try groupSplitTerminalKeyAlloc(alloc, group_id);
    defer alloc.free(key);
    removeOwnedWriteByKey(alloc, writes, key);
    removeDeleteByKey(alloc, deletes, key);
    {
        const owned_key = try alloc.dupe(u8, key);
        errdefer alloc.free(owned_key);
        const value = try encodeSplitTerminalAlloc(alloc, terminal);
        errdefer alloc.free(value);
        try writes.append(alloc, .{ .key = owned_key, .value = value });
    }
    const owned_split_key = try alloc.dupe(u8, terminal.split_key);
    errdefer alloc.free(owned_split_key);
    if (current.*) |previous| freeSplitTerminal(alloc, previous);
    current.* = .{
        .transition_id = terminal.transition_id,
        .attempt_epoch = terminal.attempt_epoch,
        .destination_group_id = terminal.destination_group_id,
        .split_key = owned_split_key,
        .outcome = terminal.outcome,
    };
}

fn groupDocumentLogicalKeyAlloc(alloc: std.mem.Allocator, group_id: u64, key: []const u8) ![]u8 {
    return try std.fmt.allocPrint(alloc, "g:{d}:{s}", .{ group_id, key });
}

fn groupDocumentStoreKeyAlloc(alloc: std.mem.Allocator, group_id: u64, key: []const u8) ![]u8 {
    const logical_key = try groupDocumentLogicalKeyAlloc(alloc, group_id, key);
    defer alloc.free(logical_key);
    return try internal_keys.documentKeyAlloc(alloc, logical_key);
}

fn groupRangeKeyAlloc(alloc: std.mem.Allocator, group_id: u64) ![]u8 {
    return try std.fmt.allocPrint(alloc, "\x00\x00__metadata__:data_group_range:{d}", .{group_id});
}

const protocol_key_format = "\x00\x00__metadata__:data_group_raft_batch_protocol:{d}";

pub fn groupRaftBatchProtocolKeyAlloc(alloc: std.mem.Allocator, group_id: u64) ![]u8 {
    return try std.fmt.allocPrint(alloc, protocol_key_format, .{group_id});
}

fn groupSplitStateKeyAlloc(alloc: std.mem.Allocator, group_id: u64) ![]u8 {
    return try std.fmt.allocPrint(alloc, "\x00\x00__metadata__:data_group_split_state:{d}", .{group_id});
}

fn groupSplitDeltaSeqKeyAlloc(alloc: std.mem.Allocator, group_id: u64) ![]u8 {
    return try std.fmt.allocPrint(alloc, "\x00\x00__metadata__:data_group_split_delta_seq:{d}", .{group_id});
}

fn groupSplitAcknowledgementKeyAlloc(alloc: std.mem.Allocator, group_id: u64) ![]u8 {
    return try std.fmt.allocPrint(alloc, "\x00\x00__metadata__:data_group_split_ack:{d}", .{group_id});
}

fn groupSplitTerminalKeyAlloc(alloc: std.mem.Allocator, group_id: u64) ![]u8 {
    return try std.fmt.allocPrint(alloc, "\x00\x00__metadata__:data_group_split_terminal:{d}", .{group_id});
}

fn groupMergeSourceStateKeyAlloc(alloc: std.mem.Allocator, group_id: u64) ![]u8 {
    return try std.fmt.allocPrint(alloc, "\x00\x00__metadata__:data_group_merge_source:{d}", .{group_id});
}

fn groupMergeReceiverStateKeyAlloc(alloc: std.mem.Allocator, group_id: u64) ![]u8 {
    return try std.fmt.allocPrint(alloc, "\x00\x00__metadata__:data_group_merge_receiver:{d}", .{group_id});
}

fn groupMergePageKeyAlloc(alloc: std.mem.Allocator, group_id: u64) ![]u8 {
    return std.fmt.allocPrint(alloc, "\x00\x00__metadata__:data_group_merge_page:{d}", .{group_id});
}

fn groupMergeChunkKey(alloc: std.mem.Allocator, group_id: u64, key: []const u8) ![]u8 {
    return std.fmt.allocPrint(alloc, "\x00\x00__metadata__:data_group_merge_spool:{d}:{s}", .{ group_id, key });
}

fn clearMergeChunkEffects(store: *docstore.DocStore, alloc: std.mem.Allocator, group_id: u64, writes: *std.ArrayListUnmanaged(docstore.OwnedKVPair), deletes: *std.ArrayListUnmanaged([]u8)) !void {
    const chunks = @import("antfly_local_sources").storage_db_merge_page_chunks;
    const manifest_key = try groupMergeChunkKey(alloc, group_id, chunks.manifest_key);
    defer alloc.free(manifest_key);
    for (deletes.items) |key| if (std.mem.eql(u8, key, manifest_key)) return;
    var owned_manifest: ?[]u8 = null;
    defer if (owned_manifest) |value| alloc.free(value);
    const manifest = blk: {
        for (writes.items) |write| if (std.mem.eql(u8, write.key, manifest_key)) break :blk write.value;
        owned_manifest = store.get(alloc, manifest_key) catch |err| switch (err) {
            error.NotFound => return,
            else => return err,
        };
        break :blk owned_manifest.?;
    };
    const count = try chunks.slotCount(manifest);
    for (0..@as(usize, count) + 1) |i| {
        const native_key = if (i == count) try alloc.dupe(u8, chunks.manifest_key) else try chunks.slotKey(alloc, @intCast(i));
        defer alloc.free(native_key);
        const mapped = try groupMergeChunkKey(alloc, group_id, native_key);
        errdefer alloc.free(mapped);
        removeOwnedWriteByKey(alloc, writes, mapped);
        removeDeleteByKey(alloc, deletes, mapped);
        try deletes.append(alloc, mapped);
    }
}

fn appendMergeChunkEffects(store: *docstore.DocStore, alloc: std.mem.Allocator, group_id: u64, progress: @import("antfly_local_sources").storage_db_merge_page_contract.Progress, request: db_types.BatchRequest, writes: *std.ArrayListUnmanaged(docstore.OwnedKVPair), deletes: *std.ArrayListUnmanaged([]u8)) !void {
    const chunks = @import("antfly_local_sources").storage_db_merge_page_chunks;
    const pages = @import("antfly_local_sources").storage_db_merge_page_contract;
    const Reader = struct {
        store: *docstore.DocStore,
        alloc: std.mem.Allocator,
        group: u64,
        progress: []const u8,
        writes: []const docstore.OwnedKVPair,
        deletes: []const []const u8,
        manifest: ?[]u8 = null,
        pub fn get(self: *@This(), key: []const u8) ![]const u8 {
            if (std.mem.eql(u8, key, pages.key)) return self.progress;
            const mapped = try groupMergeChunkKey(self.alloc, self.group, key);
            defer self.alloc.free(mapped);
            for (self.deletes) |deleted| if (std.mem.eql(u8, deleted, mapped)) return error.NotFound;
            for (self.writes) |write| if (std.mem.eql(u8, write.key, mapped)) return write.value;
            if (self.manifest) |value| self.alloc.free(value);
            self.manifest = null;
            self.manifest = try self.store.get(self.alloc, mapped);
            return self.manifest.?;
        }
        pub fn copyChunk(self: *@This(), key: []const u8, transfer: pages.Digest, destination: []u8) !void {
            const mapped = try groupMergeChunkKey(self.alloc, self.group, key);
            defer self.alloc.free(mapped);
            for (self.deletes) |deleted| if (std.mem.eql(u8, deleted, mapped)) return error.NotFound;
            for (self.writes) |write| if (std.mem.eql(u8, write.key, mapped)) return chunks.copyChecked(write.value, transfer, destination);
            const stored = try self.store.get(self.alloc, mapped);
            defer self.alloc.free(stored);
            try chunks.copyChecked(stored, transfer, destination);
        }
    };
    const encoded_progress = try pages.encode(alloc, progress);
    defer alloc.free(encoded_progress);
    var reader: Reader = .{ .store = store, .alloc = alloc, .group = group_id, .progress = encoded_progress, .writes = writes.items, .deletes = deletes.items };
    defer if (reader.manifest) |value| alloc.free(value);
    var prepared = try chunks.prepare(alloc, &reader, request, .none);
    defer prepared.deinit();
    for (prepared.writes) |write| {
        const mapped = try groupMergeChunkKey(alloc, group_id, write.key);
        errdefer alloc.free(mapped);
        const value = try alloc.dupe(u8, write.value);
        errdefer alloc.free(value);
        removeOwnedWriteByKey(alloc, writes, mapped);
        removeDeleteByKey(alloc, deletes, mapped);
        try writes.append(alloc, .{ .key = mapped, .value = value });
    }
    for (prepared.deletes) |key| {
        const mapped = try groupMergeChunkKey(alloc, group_id, key);
        errdefer alloc.free(mapped);
        removeOwnedWriteByKey(alloc, writes, mapped);
        removeDeleteByKey(alloc, deletes, mapped);
        try deletes.append(alloc, mapped);
    }
    for (prepared.request.writes) |write| {
        const mapped = try groupDocumentStoreKeyAlloc(alloc, group_id, write.key);
        errdefer alloc.free(mapped);
        const value = try alloc.dupe(u8, write.value);
        errdefer alloc.free(value);
        removeOwnedWriteByKey(alloc, writes, mapped);
        removeDeleteByKey(alloc, deletes, mapped);
        try writes.append(alloc, .{ .key = mapped, .value = value });
    }
}

/// Merge persisted keys with effects already staged by earlier entries in the
/// same apply batch. Do not hydrate values, copy the corpus, or certify EOF
/// against a store snapshot that omits those pending puts/deletes.
fn validateMergeCleanupOverlay(store: *docstore.DocStore, alloc: std.mem.Allocator, group_id: u64, state: merge_state.State, request: db_types.BatchRequest, writes: []const docstore.OwnedKVPair, deletes: []const []const u8) !void {
    const page = request.merge_page.?;
    const merged = state.merged_range.?;
    const donor: AppliedDataRange = if (!std.mem.eql(u8, merged.start, state.receiver_base_range.start))
        .{ .start = merged.start, .end = state.receiver_base_range.start }
    else
        .{ .start = state.receiver_base_range.end, .end = merged.end };
    const lower = if (page.after.len != 0) try groupDocumentStoreKeyAlloc(alloc, group_id, page.after) else try groupDocumentLowerBoundAlloc(alloc, group_id, donor.start);
    defer alloc.free(lower);
    const upper = if (donor.end.len != 0) (try groupDocumentUpperBoundAlloc(alloc, group_id, donor.end)).? else blk: {
        const prefix = try groupDocumentPrefixAlloc(alloc, group_id);
        defer alloc.free(prefix);
        break :blk (try internal_keys.documentRangeUpperAlloc(alloc, prefix)) orelse return error.InvalidMergePage;
    };
    defer alloc.free(upper);
    var txn = try store.beginReadTxn();
    defer txn.abort();
    var cursor = try txn.openPhysicalCursorAdapter();
    defer cursor.close();
    cursor.setUpperBound(upper);
    var current = try cursor.seekAtOrAfter(lower);
    var after: ?[]u8 = if (page.after.len != 0) try alloc.dupe(u8, lower) else null;
    defer if (after) |value| alloc.free(value);
    var index: usize = 0;
    while (true) {
        while (current) |row| {
            if (std.mem.order(u8, row.key, upper) != .lt) {
                current = null;
                break;
            }
            if (internal_keys.isPrimaryDocumentKey(row.key) and
                (after == null or std.mem.order(u8, row.key, after.?) == .gt) and !mergeOverlayDeleted(deletes, row.key)) break;
            current = try cursor.next();
        }
        var candidate: ?[]const u8 = if (current) |row| row.key else null;
        for (writes) |write| {
            if (!internal_keys.isPrimaryDocumentKey(write.key) or std.mem.order(u8, write.key, lower) == .lt or
                std.mem.order(u8, write.key, upper) != .lt or (after != null and std.mem.order(u8, write.key, after.?) != .gt) or
                mergeOverlayDeleted(deletes, write.key)) continue;
            if (candidate == null or std.mem.order(u8, write.key, candidate.?) == .lt) candidate = write.key;
        }
        const actual = candidate orelse break;
        if (index == request.deletes.len) return error.InvalidMergePage;
        const expected = try groupDocumentStoreKeyAlloc(alloc, group_id, request.deletes[index]);
        errdefer alloc.free(expected);
        if (!std.mem.eql(u8, expected, actual)) return error.InvalidMergePage;
        if (after) |value| alloc.free(value);
        after = expected;
        index += 1;
        if (index == request.deletes.len and !page.exhausted) return;
    }
    if (index != request.deletes.len) return error.InvalidMergePage;
}

fn mergeOverlayDeleted(deletes: []const []const u8, key: []const u8) bool {
    for (deletes) |deleted| if (std.mem.eql(u8, deleted, key)) return true;
    return false;
}

fn appendMergePageWrite(alloc: std.mem.Allocator, group_id: u64, progress: @import("antfly_local_sources").storage_db_merge_page_contract.Progress, writes: *std.ArrayListUnmanaged(docstore.OwnedKVPair), deletes: *std.ArrayListUnmanaged([]u8)) ![]const u8 {
    const page_key = try groupMergePageKeyAlloc(alloc, group_id);
    errdefer alloc.free(page_key);
    const encoded = try @import("antfly_local_sources").storage_db_merge_page_contract.encode(alloc, progress);
    errdefer alloc.free(encoded);
    removeOwnedWriteByKey(alloc, writes, page_key);
    removeDeleteByKey(alloc, deletes, page_key);
    try writes.append(alloc, .{ .key = page_key, .value = encoded });
    return encoded;
}

const merge_source_state_format_version: u8 = 1;
const merge_source_state_encoded_len = 1 + 1 + 8 + 8 + 8;

fn encodeMergeSourceState(state: AppliedMergeSourceState) [merge_source_state_encoded_len]u8 {
    var encoded: [merge_source_state_encoded_len]u8 = undefined;
    encoded[0] = merge_source_state_format_version;
    encoded[1] = @backingInt(state.phase);
    std.mem.writeInt(u64, encoded[2..10], state.transition_id, .little);
    std.mem.writeInt(u64, encoded[10..18], state.receiver_group_id, .little);
    std.mem.writeInt(u64, encoded[18..26], state.applied_index, .little);
    return encoded;
}

fn decodeMergeSourceState(encoded: []const u8) !AppliedMergeSourceState {
    if (encoded.len != merge_source_state_encoded_len or
        encoded[0] != merge_source_state_format_version)
        return error.InvalidMergeSourceState;
    const phase = std.enums.fromInt(MergeSourcePhase, encoded[1]) orelse
        return error.InvalidMergeSourceState;
    const state: AppliedMergeSourceState = .{
        .phase = phase,
        .transition_id = std.mem.readInt(u64, encoded[2..10], .little),
        .receiver_group_id = std.mem.readInt(u64, encoded[10..18], .little),
        .applied_index = std.mem.readInt(u64, encoded[18..26], .little),
    };
    if (state.transition_id == 0 or state.receiver_group_id == 0 or
        state.applied_index == 0)
        return error.InvalidMergeSourceState;
    return state;
}

fn groupSplitDeltaPrefixAlloc(alloc: std.mem.Allocator, group_id: u64) ![]u8 {
    return try std.fmt.allocPrint(alloc, "\x00\x00__metadata__:data_group_split_delta:{d}:", .{group_id});
}

fn groupSplitDeltaKeyAlloc(alloc: std.mem.Allocator, group_id: u64, seq: u64) ![]u8 {
    const prefix = try groupSplitDeltaPrefixAlloc(alloc, group_id);
    defer alloc.free(prefix);
    const key = try alloc.alloc(u8, prefix.len + 8);
    @memcpy(key[0..prefix.len], prefix);
    std.mem.writeInt(u64, key[prefix.len..][0..8], seq, .big);
    return key;
}

fn parseSplitDeltaSeq(group_id: u64, key: []const u8) ?u64 {
    var buf: [128]u8 = undefined;
    const prefix = std.fmt.bufPrint(&buf, "\x00\x00__metadata__:data_group_split_delta:{d}:", .{group_id}) catch return null;
    if (!std.mem.startsWith(u8, key, prefix)) return null;
    if (key.len != prefix.len + 8) return null;
    return std.mem.readInt(u64, key[prefix.len..][0..8], .big);
}

fn groupDocumentLowerBoundAlloc(alloc: std.mem.Allocator, group_id: u64, key: []const u8) ![]u8 {
    const logical = try groupDocumentLogicalKeyAlloc(alloc, group_id, key);
    defer alloc.free(logical);
    return try internal_keys.documentRangeLowerAlloc(alloc, logical);
}

fn groupDocumentUpperBoundAlloc(alloc: std.mem.Allocator, group_id: u64, key: []const u8) !?[]u8 {
    if (key.len == 0) return null;
    const logical = try groupDocumentLogicalKeyAlloc(alloc, group_id, key);
    defer alloc.free(logical);
    // Byte ranges are [start, end), while documentRangeUpperAlloc is a
    // prefix upper bound and would include the document exactly at `end`.
    return try internal_keys.documentRangeLowerAlloc(alloc, logical);
}

fn stripGroupDocumentPrefixAlloc(alloc: std.mem.Allocator, logical_key: []const u8, group_id: u64) ![]u8 {
    const prefix = try groupDocumentPrefixAlloc(alloc, group_id);
    defer alloc.free(prefix);
    if (!std.mem.startsWith(u8, logical_key, prefix)) return error.InvalidAppliedDataDocumentKey;
    return try alloc.dupe(u8, logical_key[prefix.len..]);
}

fn stripAnyGroupDocumentPrefixAlloc(alloc: std.mem.Allocator, logical_key: []const u8) ![]u8 {
    if (!std.mem.startsWith(u8, logical_key, "g:")) return error.InvalidAppliedDataDocumentKey;
    const sep = std.mem.indexOfScalarPos(u8, logical_key, 2, ':') orelse return error.InvalidAppliedDataDocumentKey;
    return try alloc.dupe(u8, logical_key[sep + 1 ..]);
}

const group_snapshot_magic = @import("../../replication/native_snapshot_delegate.zig").snapshot_magic;
const group_snapshot_version: u8 = 3;
const group_native_snapshot_version = @import("../../replication/native_snapshot_delegate.zig").native_version;

pub fn encodeGroupStateSnapshot(
    alloc: std.mem.Allocator,
    byte_range: AppliedDataRange,
    entries: []const AppliedDataKV,
    controls: []const AppliedDataKV,
) ![]u8 {
    var out = std.ArrayListUnmanaged(u8).empty;
    errdefer out.deinit(alloc);
    try out.appendSlice(alloc, group_snapshot_magic);
    try out.append(alloc, group_snapshot_version);
    try appendSnapshotU32(alloc, &out, try snapshotLength(byte_range.start.len));
    try out.appendSlice(alloc, byte_range.start);
    try appendSnapshotU32(alloc, &out, try snapshotLength(byte_range.end.len));
    try out.appendSlice(alloc, byte_range.end);
    try appendSnapshotTerminatedEntries(alloc, &out, entries);
    try appendSnapshotTerminatedEntries(alloc, &out, controls);
    return try out.toOwnedSlice(alloc);
}

fn appendSnapshotTerminatedEntries(alloc: std.mem.Allocator, out: *std.ArrayListUnmanaged(u8), entries: []const AppliedDataKV) !void {
    for (entries) |entry| {
        try out.append(alloc, 1);
        try appendSnapshotU32(alloc, out, try snapshotLength(entry.key.len));
        try out.appendSlice(alloc, entry.key);
        try appendSnapshotU32(alloc, out, try snapshotLength(entry.value.len));
        try out.appendSlice(alloc, entry.value);
    }
    try out.append(alloc, 0);
}

fn snapshotLength(value: usize) !u32 {
    return std.math.cast(u32, value) orelse error.GroupStateSnapshotTooLarge;
}

fn appendSnapshotU32(alloc: std.mem.Allocator, out: *std.ArrayListUnmanaged(u8), value: u32) !void {
    var encoded: [4]u8 = undefined;
    std.mem.writeInt(u32, &encoded, value, .little);
    try out.appendSlice(alloc, &encoded);
}

fn encodeSplitStateAlloc(alloc: std.mem.Allocator, state: AppliedSplitState) ![]u8 {
    if (state.split_key.len > std.math.maxInt(u32) or state.original_range_end.len > std.math.maxInt(u32))
        return error.SplitStateTooLarge;
    const keys_len = std.math.add(usize, state.split_key.len, state.original_range_end.len) catch
        return error.SplitStateTooLarge;
    const total_len = std.math.add(usize, 1 + 8 + 8 + 8 + 4 + 4, keys_len) catch
        return error.SplitStateTooLarge;
    const buf = try alloc.alloc(u8, total_len);
    errdefer alloc.free(buf);
    var pos: usize = 0;
    buf[pos] = @backingInt(state.phase);
    pos += 1;
    std.mem.writeInt(u64, buf[pos..][0..8], state.transition_id, .little);
    pos += 8;
    std.mem.writeInt(u64, buf[pos..][0..8], state.attempt_epoch, .little);
    pos += 8;
    std.mem.writeInt(u64, buf[pos..][0..8], state.new_shard_id, .little);
    pos += 8;
    std.mem.writeInt(u32, buf[pos..][0..4], @intCast(state.split_key.len), .little);
    pos += 4;
    @memcpy(buf[pos..][0..state.split_key.len], state.split_key);
    pos += state.split_key.len;
    std.mem.writeInt(u32, buf[pos..][0..4], @intCast(state.original_range_end.len), .little);
    pos += 4;
    @memcpy(buf[pos..][0..state.original_range_end.len], state.original_range_end);
    pos += state.original_range_end.len;
    return buf[0..pos];
}

fn decodeSplitStateBorrowed(encoded: []const u8) !AppliedSplitState {
    if (encoded.len < 1 + 8 + 8 + 8 + 4 + 4) return error.InvalidSplitState;
    var pos: usize = 0;
    const phase = std.enums.fromInt(SplitPhase, encoded[pos]) orelse return error.InvalidSplitState;
    pos += 1;
    const transition_id = std.mem.readInt(u64, encoded[pos..][0..8], .little);
    pos += 8;
    const attempt_epoch = std.mem.readInt(u64, encoded[pos..][0..8], .little);
    pos += 8;
    const new_shard_id = std.mem.readInt(u64, encoded[pos..][0..8], .little);
    pos += 8;
    const split_key_len: usize = std.mem.readInt(u32, encoded[pos..][0..4], .little);
    pos += 4;
    if (split_key_len > encoded.len - pos or encoded.len - pos - split_key_len < 4)
        return error.InvalidSplitState;
    const split_key = encoded[pos .. pos + split_key_len];
    pos += split_key_len;
    const original_range_end_len: usize = std.mem.readInt(u32, encoded[pos..][0..4], .little);
    pos += 4;
    if (original_range_end_len != encoded.len - pos) return error.InvalidSplitState;
    const original_range_end = encoded[pos .. pos + original_range_end_len];
    return .{
        .phase = phase,
        .transition_id = transition_id,
        .attempt_epoch = attempt_epoch,
        .split_key = split_key,
        .new_shard_id = new_shard_id,
        .original_range_end = original_range_end,
    };
}

fn decodeSplitStateAlloc(alloc: std.mem.Allocator, encoded: []const u8) !AppliedSplitState {
    var state = try decodeSplitStateBorrowed(encoded);
    state.split_key = try alloc.dupe(u8, state.split_key);
    errdefer alloc.free(state.split_key);
    state.original_range_end = try alloc.dupe(u8, state.original_range_end);
    return state;
}

const split_terminal_format_version: u8 = 2;

fn encodeSplitTerminalAlloc(alloc: std.mem.Allocator, terminal: AppliedSplitTerminal) ![]u8 {
    const header_len = 1 + 1 + 8 + 8 + 8 + 4;
    if (terminal.split_key.len > std.math.maxInt(u32)) return error.SplitTerminalTooLarge;
    const encoded_len = std.math.add(usize, header_len, terminal.split_key.len) catch
        return error.SplitTerminalTooLarge;
    const encoded = try alloc.alloc(u8, encoded_len);
    encoded[0] = split_terminal_format_version;
    encoded[1] = @backingInt(terminal.outcome);
    std.mem.writeInt(u64, encoded[2..10], terminal.transition_id, .little);
    std.mem.writeInt(u64, encoded[10..18], terminal.attempt_epoch, .little);
    std.mem.writeInt(u64, encoded[18..26], terminal.destination_group_id, .little);
    std.mem.writeInt(u32, encoded[26..30], @intCast(terminal.split_key.len), .little);
    @memcpy(encoded[30..], terminal.split_key);
    return encoded;
}

fn decodeSplitTerminalAlloc(alloc: std.mem.Allocator, encoded: []const u8) !AppliedSplitTerminal {
    if (encoded.len < 30 or encoded[0] != split_terminal_format_version) return error.InvalidSplitTerminal;
    const outcome = std.enums.fromInt(SplitTerminalOutcome, encoded[1]) orelse return error.InvalidSplitTerminal;
    const split_key_len: usize = std.mem.readInt(u32, encoded[26..30], .little);
    if (split_key_len != encoded.len - 30) return error.InvalidSplitTerminal;
    return .{
        .transition_id = std.mem.readInt(u64, encoded[2..10], .little),
        .attempt_epoch = std.mem.readInt(u64, encoded[10..18], .little),
        .destination_group_id = std.mem.readInt(u64, encoded[18..26], .little),
        .split_key = try alloc.dupe(u8, encoded[30..]),
        .outcome = outcome,
    };
}

test "split state codecs preserve multi-kibibyte boundaries" {
    const split_key = try std.testing.allocator.alloc(u8, 8 * 1024);
    defer std.testing.allocator.free(split_key);
    @memset(split_key, 'm');
    const range_end = try std.testing.allocator.alloc(u8, 12 * 1024);
    defer std.testing.allocator.free(range_end);
    @memset(range_end, 'z');

    const encoded = try encodeSplitStateAlloc(std.testing.allocator, .{
        .phase = .splitting,
        .transition_id = 17,
        .attempt_epoch = 3,
        .split_key = split_key,
        .new_shard_id = 19,
        .original_range_end = range_end,
    });
    defer std.testing.allocator.free(encoded);
    const decoded = try decodeSplitStateAlloc(std.testing.allocator, encoded);
    defer freeSplitState(std.testing.allocator, decoded);
    try std.testing.expectEqualSlices(u8, split_key, decoded.split_key);
    try std.testing.expectEqualSlices(u8, range_end, decoded.original_range_end);

    const terminal_encoded = try encodeSplitTerminalAlloc(std.testing.allocator, .{
        .transition_id = 17,
        .attempt_epoch = 3,
        .destination_group_id = 19,
        .split_key = split_key,
        .outcome = .finalized,
    });
    defer std.testing.allocator.free(terminal_encoded);
    const terminal = try decodeSplitTerminalAlloc(std.testing.allocator, terminal_encoded);
    defer freeSplitTerminal(std.testing.allocator, terminal);
    try std.testing.expectEqualSlices(u8, split_key, terminal.split_key);
}

fn appendTopologyRejection(alloc: std.mem.Allocator, group_id: u64, index: u64, rejection: @import("online_topology_arbitration.zig").Rejection, writes: *std.ArrayListUnmanaged(docstore.OwnedKVPair)) !void {
    const arbitration = @import("online_topology_arbitration.zig");
    var rejection_buf: [176]u8 = undefined;
    const owned_key = try alloc.dupe(u8, try arbitration.rejectionKey(&rejection_buf, group_id, index));
    errdefer alloc.free(owned_key);
    const owned_value = try alloc.dupe(u8, &.{@backingInt(rejection)});
    errdefer alloc.free(owned_value);
    try writes.append(alloc, .{ .key = owned_key, .value = owned_value });
}

fn appendFinalizeSplitDeletes(
    store: *docstore.DocStore,
    alloc: std.mem.Allocator,
    group_id: u64,
    split_state: AppliedSplitState,
    writes: *std.ArrayListUnmanaged(docstore.OwnedKVPair),
    deletes: *std.ArrayListUnmanaged([]u8),
    reclaim_staged: bool,
) !void {
    const lower = try groupDocumentLowerBoundAlloc(alloc, group_id, split_state.split_key);
    defer alloc.free(lower);
    const upper = (try groupDocumentUpperBoundAlloc(alloc, group_id, split_state.original_range_end)) orelse blk: {
        const prefix = try groupDocumentPrefixAlloc(alloc, group_id);
        defer alloc.free(prefix);
        break :blk (try internal_keys.documentRangeUpperAlloc(alloc, prefix)) orelse return error.InvalidAppliedDataRange;
    };
    defer alloc.free(upper);

    // Earlier entries in this Ready may have staged rows absent from the store.
    var i: usize = 0;
    while (reclaim_staged and i < writes.items.len) {
        const key = writes.items[i].key;
        if (std.mem.order(u8, key, lower) == .lt or std.mem.order(u8, key, upper) != .lt) {
            i += 1;
            continue;
        }
        const removed = writes.swapRemove(i);
        alloc.free(removed.key);
        alloc.free(removed.value);
    }

    const keys = try store.scanRangeKeys(alloc, lower, upper);
    defer alloc.free(keys);
    errdefer for (keys) |key| alloc.free(key);
    try deletes.appendSlice(alloc, keys);
}

fn appendSplitDeltaClears(
    store: *docstore.DocStore,
    alloc: std.mem.Allocator,
    group_id: u64,
    deletes: *std.ArrayListUnmanaged([]u8),
) !void {
    const prefix = try groupSplitDeltaPrefixAlloc(alloc, group_id);
    defer alloc.free(prefix);
    {
        const keys = try store.scanPrefixKeysPage(alloc, prefix, null, std.math.maxInt(usize));
        defer alloc.free(keys);
        errdefer for (keys) |key| alloc.free(key);
        try deletes.appendSlice(alloc, keys);
    }

    const seq_key = try groupSplitDeltaSeqKeyAlloc(alloc, group_id);
    errdefer alloc.free(seq_key);
    try deletes.append(alloc, seq_key);
}

test "data raft history control protocol guard follows ordered activation without row effects" {
    const a = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try std.fmt.allocPrintSentinel(a, ".zig-cache/tmp/{s}/history-protocol-guard", .{tmp.sub_path}, 0);
    defer a.free(path);
    var store = try docstore.DocStore.open(a, path.ptr, .{});
    defer store.close();
    {
        var writes: std.ArrayListUnmanaged(docstore.OwnedKVPair) = .empty;
        defer freeOwnedWrites(a, &writes);
        var deletes: std.ArrayListUnmanaged([]u8) = .empty;
        defer deletes.deinit(a);
        try std.testing.expectError(error.UnsupportedBatchProtocolVersion, appendOperationEffects(&store, a, 601, &.{.{ .require_batch_protocol = 1 }}, &writes, &deletes));
        try appendOperationEffects(&store, a, 601, &.{ .{ .set_raft_batch_protocol = 1 }, .{ .require_batch_protocol = 1 } }, &writes, &deletes);
        try std.testing.expectEqual(@as(usize, 1), writes.items.len);
        try std.testing.expectEqual(@as(usize, 0), deletes.items.len);
        try putOwnedBatch(&store, a, writes.items, deletes.items);
    }
    {
        var writes: std.ArrayListUnmanaged(docstore.OwnedKVPair) = .empty;
        defer freeOwnedWrites(a, &writes);
        var deletes: std.ArrayListUnmanaged([]u8) = .empty;
        defer deletes.deinit(a);
        try appendOperationEffects(&store, a, 601, &.{.{ .require_batch_protocol = 1 }}, &writes, &deletes);
        try appendOperationEffects(&store, a, 601, &.{ .{ .require_batch_protocol = 1 }, .{ .require_batch_protocol = 1 } }, &writes, &deletes);
        for ([_]u16{ 0, 2, data_raft_protocol.batch_protocol_version + 1 }) |minimum| try std.testing.expectError(error.UnsupportedBatchProtocolVersion, appendOperationEffects(&store, a, 601, &.{.{ .require_batch_protocol = minimum }}, &writes, &deletes));
        try std.testing.expectEqual(@as(usize, 0), writes.items.len);
        try std.testing.expectEqual(@as(usize, 0), deletes.items.len);
        for ([_]u16{ 0, data_raft_protocol.quepaxa_generation_successor_decoder_version, 130, 131, 132, data_raft_protocol.maximum_decodable_batch_protocol_version + 1 }) |invalid| {
            try std.testing.expectError(error.InvalidRaftBatchProtocolVersion, appendOperationEffects(&store, a, 601, &.{.{ .set_raft_batch_protocol = invalid }}, &writes, &deletes));
            try std.testing.expectError(error.InvalidRaftBatchProtocolVersion, appendOperationEffects(&store, a, 601, &.{ .{ .set_raft_batch_protocol = invalid }, .{ .require_batch_protocol = 1 } }, &writes, &deletes));
        }
        try appendOperationEffects(&store, a, 601, &.{
            .{ .set_raft_batch_protocol = 3 },
            .{ .set_raft_batch_protocol = 2 },
            .{ .require_batch_protocol = 3 },
        }, &writes, &deletes);
        try std.testing.expectEqual(@as(usize, 1), writes.items.len);
        try putOwnedBatch(&store, a, writes.items, deletes.items);
        try std.testing.expectEqual(@as(u16, 3), try currentRaftBatchProtocolVersion(&store, a, 601));
    }
    for ([_]u16{ data_raft_protocol.quepaxa_portable_native_snapshot_protocol_version, data_raft_protocol.raft_portable_native_snapshot_protocol_version }) |snapshot| {
        var writes: std.ArrayListUnmanaged(docstore.OwnedKVPair) = .empty;
        defer freeOwnedWrites(a, &writes);
        var deletes: std.ArrayListUnmanaged([]u8) = .empty;
        defer deletes.deinit(a);
        try appendOperationEffects(&store, a, 601, &.{
            .{ .set_raft_batch_protocol = snapshot },
            .{ .set_raft_batch_protocol = data_raft_protocol.batch_protocol_version },
            .{ .require_batch_protocol = data_raft_protocol.batch_protocol_version },
        }, &writes, &deletes);
        try std.testing.expectEqual(@as(usize, 1), writes.items.len);
        try putOwnedBatch(&store, a, writes.items, deletes.items);
        try std.testing.expectEqual(snapshot, try currentRaftBatchProtocolVersion(&store, a, 601));
        try std.testing.expectError(error.UnsupportedBatchProtocolVersion, appendOperationEffects(&store, a, 601, &.{.{ .require_batch_protocol = snapshot }}, &writes, &deletes));
    }
}

test "shard state store persists ranges and document state" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const path = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/shard-state-store", .{tmp.sub_path});
    defer std.testing.allocator.free(path);
    const path_z = try std.testing.allocator.dupeSentinel(u8, path, 0);
    defer std.testing.allocator.free(path_z);

    var store = try docstore.DocStore.open(std.testing.allocator, path_z.ptr, .{});
    defer store.close();

    var writes = std.ArrayListUnmanaged(docstore.OwnedKVPair).empty;
    defer freeOwnedWrites(std.testing.allocator, &writes);
    var deletes = std.ArrayListUnmanaged([]u8).empty;
    defer {
        for (deletes.items) |key| std.testing.allocator.free(key);
        deletes.deinit(std.testing.allocator);
    }

    const ops = [_]DataOperation{
        .{ .set_range = .{ .start = @constCast("doc:a"), .end = @constCast("doc:z") } },
        .{ .put = .{ .key = @constCast("doc:c"), .value = @constCast("value-c") } },
        .{ .put = .{ .key = @constCast("doc:m"), .value = @constCast("value-m") } },
    };
    try appendOperationEffects(&store, std.testing.allocator, 17, &ops, &writes, &deletes);
    try putOwnedBatch(&store, std.testing.allocator, writes.items, deletes.items);

    const byte_range = try currentRange(&store, std.testing.allocator, 17);
    defer range_state.freeRange(std.testing.allocator, byte_range);
    try std.testing.expectEqualStrings("doc:a", byte_range.start);
    try std.testing.expectEqualStrings("doc:z", byte_range.end);

    const state = try groupState(&store, std.testing.allocator, 17);
    defer {
        for (state) |entry| {
            std.testing.allocator.free(entry.key);
            std.testing.allocator.free(entry.value);
        }
        std.testing.allocator.free(state);
    }
    try std.testing.expectEqual(@as(usize, 2), state.len);
    try std.testing.expectEqualStrings("doc:c", state[0].key);
    try std.testing.expectEqualStrings("value-c", state[0].value);
    try std.testing.expectEqualStrings("doc:m", state[1].key);
    try std.testing.expectEqualStrings("value-m", state[1].value);

    const snapshot = try buildSnapshot(&store, std.testing.allocator, 17);
    defer std.testing.allocator.free(snapshot);
    try std.testing.expect(snapshot.len > 0);
}

test "ordered statement prepare seeds missing follower bounds and rejects mismatches" {
    const t = std.testing;
    var tmp = t.tmpDir(.{});
    defer tmp.cleanup();
    var arena = std.heap.ArenaAllocator.init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const path = try std.fmt.allocPrintSentinel(a, ".zig-cache/tmp/{s}/statement-voters", .{tmp.sub_path}, 0);
    var store = try docstore.DocStore.open(t.allocator, path.ptr, .{});
    defer store.close();
    const digest = @import("antfly_local_sources").storage_statement_read_fence.RankedRead.rangeDigest;
    const bounds = digest("aaaa", "");
    {
        var tx = try store.beginReadTxn();
        defer tx.abort();
        try t.expect(try declaredRangeTxn(&tx, a, 23) == null);
        try requireStatementMergeBounds(&tx, a, 23, bounds);
    }
    const Control = @import("../statement_entry.zig").SourceControl;
    const prepare = Control{ .transition = 41, .attempt = 1, .destination = 42, .prior = @splat(1), .boundary = "doc:m", .kind = .prepare, .original = .{ .start = "aaaa", .end = "" } };
    var ops: std.ArrayListUnmanaged(DataOperation) = .empty;
    try t.expectError(error.InvalidTimelineOwner, appendStatementSourceOperations(&store, a, 23, prepare, digest("", ""), false, &ops));
    try t.expectEqual(0, ops.items.len);
    for (0..3) |i| {
        var step = prepare;
        if (i != 0) {
            step.original = null;
            step.kind = if (i == 1) .start else .rollback;
        }
        ops.clearRetainingCapacity();
        try appendStatementSourceOperations(&store, a, 23, step, bounds, false, &ops);
        try t.expectEqual(@as(usize, if (i == 0) 2 else 1), ops.items.len);
        var writes: std.ArrayListUnmanaged(docstore.OwnedKVPair) = .empty;
        var deletes: std.ArrayListUnmanaged([]u8) = .empty;
        try appendOperationEffects(&store, a, 23, ops.items, &writes, &deletes);
        try putOwnedBatch(&store, a, writes.items, deletes.items);
        const current = try currentRange(&store, a, 23);
        try t.expectEqualStrings("aaaa", current.start);
        try t.expectEqualStrings(if (i == 1) "doc:m" else "", current.end);
    }
    {
        var tx = try store.beginReadTxn();
        defer tx.abort();
        try requireStatementMergeBounds(&tx, a, 23, bounds);
        try t.expectError(error.InvalidTimelineOwner, requireStatementMergeBounds(&tx, a, 23, digest("", "")));
    }
    // Admission may see unresolved work before PREPARE has ever
    // populated the raw projection. Cancel on an independent group.
    var early = prepare;
    early.kind = .rollback;
    early.allow_unprepared = true;
    ops.clearRetainingCapacity();
    try t.expectError(error.InvalidTimelineOwner, appendStatementSourceOperations(&store, a, 24, early, digest("", ""), false, &ops));
    try t.expectEqual(0, ops.items.len);
    try appendStatementSourceOperations(&store, a, 24, early, bounds, false, &ops);
    try t.expectEqual(2, ops.items.len);
    var cancelled: std.ArrayListUnmanaged(docstore.OwnedKVPair) = .empty;
    var removed: std.ArrayListUnmanaged([]u8) = .empty;
    try appendOperationEffects(&store, a, 24, ops.items, &cancelled, &removed);
    try putOwnedBatch(&store, a, cancelled.items, removed.items);
    try t.expectEqualStrings("aaaa", (try currentRange(&store, a, 24)).start);
    ops.clearRetainingCapacity();
    try t.expectError(error.ConflictingSplitTransition, appendStatementSourceOperations(&store, a, 24, prepare, bounds, false, &ops));
    try appendStatementSourceOperations(&store, a, 24, early, bounds, false, &ops);
    try t.expectEqual(1, ops.items.len);
    var conflicting = prepare;
    conflicting.original = .{ .start = "bbbb", .end = "" };
    try t.expectError(error.InvalidTimelineOwner, appendStatementSourceOperations(&store, a, 23, conflicting, digest("bbbb", ""), false, &ops));
}

test "shard state store split prepare initializes only undeclared source bounds" {
    const a = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try std.fmt.allocPrintSentinel(a, ".zig-cache/tmp/{s}/split-bounds", .{tmp.sub_path}, 0);
    defer a.free(path);
    var store = try docstore.DocStore.open(a, path.ptr, .{});
    defer store.close();

    const Apply = struct {
        fn run(db: *docstore.DocStore, group: u64, operation: DataOperation) !void {
            var writes = std.ArrayListUnmanaged(docstore.OwnedKVPair).empty;
            defer freeOwnedWrites(a, &writes);
            var deletes = std.ArrayListUnmanaged([]u8).empty;
            defer {
                for (deletes.items) |key| a.free(key);
                deletes.deinit(a);
            }
            try appendOperationEffects(db, a, group, &.{operation}, &writes, &deletes);
            try putOwnedBatch(db, a, writes.items, deletes.items);
        }
    };
    try Apply.run(&store, 24, .{ .set_range = .{ .start = @constCast(""), .end = @constCast("") } });
    for ([_]u64{ 23, 24 }) |group| {
        try Apply.run(&store, group, .{ .prepare_split = .{
            .transition_id = 41,
            .attempt_epoch = 1,
            .new_shard_id = 42,
            .split_key = @constCast("doc:m"),
            .initial_range = .{ .start = "doc:a", .end = "doc:z" },
        } });
        const bounds = try currentRange(&store, a, group);
        defer range_state.freeRange(a, bounds);
        const state = (try currentSplitState(&store, a, group)).?;
        defer freeSplitState(a, state);
        try std.testing.expectEqualStrings(if (group == 23) "doc:a" else "", bounds.start);
        try std.testing.expectEqualStrings(if (group == 23) "doc:z" else "", bounds.end);
        try std.testing.expectEqualStrings(bounds.end, state.original_range_end);
    }
}

test "shard state store persists split lifecycle and ownership" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const path = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/shard-state-split", .{tmp.sub_path});
    defer std.testing.allocator.free(path);
    const path_z = try std.testing.allocator.dupeSentinel(u8, path, 0);
    defer std.testing.allocator.free(path_z);

    var store = try docstore.DocStore.open(std.testing.allocator, path_z.ptr, .{});
    defer store.close();

    var writes = std.ArrayListUnmanaged(docstore.OwnedKVPair).empty;
    defer freeOwnedWrites(std.testing.allocator, &writes);
    var deletes = std.ArrayListUnmanaged([]u8).empty;
    defer {
        for (deletes.items) |key| std.testing.allocator.free(key);
        deletes.deinit(std.testing.allocator);
    }

    const set_range_ops = [_]DataOperation{
        .{ .set_range = .{ .start = @constCast("doc:a"), .end = @constCast("doc:z") } },
    };
    try appendOperationEffects(&store, std.testing.allocator, 23, &set_range_ops, &writes, &deletes);
    try putOwnedBatch(&store, std.testing.allocator, writes.items, deletes.items);
    freeOwnedWrites(std.testing.allocator, &writes);
    writes = .empty;
    for (deletes.items) |key| std.testing.allocator.free(key);
    deletes.clearRetainingCapacity();

    const prepare_ops = [_]DataOperation{
        .{ .prepare_split = .{ .transition_id = 41, .attempt_epoch = 1, .new_shard_id = 42, .split_key = @constCast("doc:m") } },
    };
    try appendOperationEffects(&store, std.testing.allocator, 23, &prepare_ops, &writes, &deletes);
    try putOwnedBatch(&store, std.testing.allocator, writes.items, deletes.items);
    freeOwnedWrites(std.testing.allocator, &writes);
    writes = .empty;
    for (deletes.items) |key| std.testing.allocator.free(key);
    deletes.clearRetainingCapacity();

    const prepared = (try currentSplitState(&store, std.testing.allocator, 23)).?;
    defer freeSplitState(std.testing.allocator, prepared);
    try std.testing.expectEqual(SplitPhase.prepare, prepared.phase);
    try std.testing.expectEqual(@as(u64, 42), prepared.new_shard_id);
    {
        const snapshot = try buildSnapshot(&store, std.testing.allocator, 23);
        defer std.testing.allocator.free(snapshot);
        try validateGroupStateSnapshotStream(std.testing.allocator, 23, try GroupStateSnapshotStream.init(snapshot));
    }
    try std.testing.expectEqualStrings("doc:m", prepared.split_key);

    try appendOperationEffects(&store, std.testing.allocator, 23, &prepare_ops, &writes, &deletes);
    try std.testing.expectEqual(@as(usize, 0), writes.items.len);
    try std.testing.expectEqual(@as(usize, 0), deletes.items.len);
    const conflicting_prepare = [_]DataOperation{
        .{ .prepare_split = .{ .transition_id = 41, .attempt_epoch = 1, .new_shard_id = 43, .split_key = @constCast("doc:m") } },
    };
    try std.testing.expectError(
        error.ConflictingSplitTransition,
        appendOperationEffects(&store, std.testing.allocator, 23, &conflicting_prepare, &writes, &deletes),
    );
    const conflicting_start = [_]DataOperation{
        .{ .start_split = .{ .transition_id = 41, .attempt_epoch = 1, .new_shard_id = 43, .split_key = @constCast("doc:m") } },
    };
    try std.testing.expectError(
        error.ConflictingSplitTransition,
        appendOperationEffects(&store, std.testing.allocator, 23, &conflicting_start, &writes, &deletes),
    );

    const start_ops = [_]DataOperation{
        .{ .start_split = .{ .transition_id = 41, .attempt_epoch = 1, .new_shard_id = 42, .split_key = @constCast("doc:m") } },
    };
    try appendOperationEffects(&store, std.testing.allocator, 23, &start_ops, &writes, &deletes);
    try putOwnedBatch(&store, std.testing.allocator, writes.items, deletes.items);
    freeOwnedWrites(std.testing.allocator, &writes);
    writes = .empty;
    for (deletes.items) |key| std.testing.allocator.free(key);
    deletes.clearRetainingCapacity();

    try appendOperationEffects(&store, std.testing.allocator, 23, &start_ops, &writes, &deletes);
    try std.testing.expectEqual(@as(usize, 0), writes.items.len);
    try std.testing.expectEqual(@as(usize, 0), deletes.items.len);
    try std.testing.expectError(
        error.ConflictingSplitTransition,
        appendOperationEffects(&store, std.testing.allocator, 23, &conflicting_start, &writes, &deletes),
    );
    const conflicting_finalize = [_]DataOperation{
        .{ .finalize_split = .{ .transition_id = 41, .attempt_epoch = 1, .new_shard_id = 43, .split_key = @constCast("doc:m") } },
    };
    try std.testing.expectError(
        error.ConflictingSplitTransition,
        appendOperationEffects(&store, std.testing.allocator, 23, &conflicting_finalize, &writes, &deletes),
    );
    const conflicting_rollback = [_]DataOperation{
        .{ .rollback_split = .{ .transition_id = 41, .attempt_epoch = 1, .new_shard_id = 43, .split_key = @constCast("doc:m") } },
    };
    try std.testing.expectError(
        error.ConflictingSplitTransition,
        appendOperationEffects(&store, std.testing.allocator, 23, &conflicting_rollback, &writes, &deletes),
    );
    const conflicting_acknowledgement = [_]DataOperation{
        .{ .acknowledge_split = .{ .transition_id = 41, .attempt_epoch = 1, .destination_group_id = 43, .delta_sequence = 0 } },
    };
    try std.testing.expectError(
        error.ConflictingSplitTransition,
        appendOperationEffects(&store, std.testing.allocator, 23, &conflicting_acknowledgement, &writes, &deletes),
    );
    const acknowledgement_ops = [_]DataOperation{
        .{ .acknowledge_split = .{ .transition_id = 41, .attempt_epoch = 1, .destination_group_id = 42, .delta_sequence = 0 } },
    };
    try appendOperationEffects(&store, std.testing.allocator, 23, &acknowledgement_ops, &writes, &deletes);
    try putOwnedBatch(&store, std.testing.allocator, writes.items, deletes.items);
    freeOwnedWrites(std.testing.allocator, &writes);
    writes = .empty;
    for (deletes.items) |key| std.testing.allocator.free(key);
    deletes.clearRetainingCapacity();
    const acknowledgement = (try currentSplitAcknowledgement(&store, std.testing.allocator, 23)) orelse
        return error.MissingSplitAcknowledgement;
    try std.testing.expectEqual(@as(u64, 41), acknowledgement.transition_id);
    try std.testing.expectEqual(@as(u64, 42), acknowledgement.destination_group_id);

    const delta_sequence_key = try groupSplitDeltaSeqKeyAlloc(std.testing.allocator, 23);
    defer std.testing.allocator.free(delta_sequence_key);
    var delta_sequence_bytes: [8]u8 = undefined;
    std.mem.writeInt(u64, &delta_sequence_bytes, 2, .little);
    try store.put(delta_sequence_key, &delta_sequence_bytes);

    const advanced_acknowledgement = [_]DataOperation{
        .{ .acknowledge_split = .{ .transition_id = 41, .attempt_epoch = 1, .destination_group_id = 42, .delta_sequence = 2 } },
        .{ .acknowledge_split = .{ .transition_id = 41, .attempt_epoch = 1, .destination_group_id = 42, .delta_sequence = 1 } },
    };
    try appendOperationEffects(&store, std.testing.allocator, 23, &advanced_acknowledgement, &writes, &deletes);
    try std.testing.expectEqual(@as(usize, 1), writes.items.len);
    try putOwnedBatch(&store, std.testing.allocator, writes.items, deletes.items);
    freeOwnedWrites(std.testing.allocator, &writes);
    writes = .empty;
    for (deletes.items) |key| std.testing.allocator.free(key);
    deletes.clearRetainingCapacity();

    const stale_acknowledgement = [_]DataOperation{
        .{ .acknowledge_split = .{ .transition_id = 41, .attempt_epoch = 1, .destination_group_id = 42, .delta_sequence = 1 } },
    };
    try appendOperationEffects(&store, std.testing.allocator, 23, &stale_acknowledgement, &writes, &deletes);
    try std.testing.expectEqual(@as(usize, 0), writes.items.len);
    try std.testing.expectEqual(@as(usize, 0), deletes.items.len);
    const retained_acknowledgement = (try currentSplitAcknowledgement(&store, std.testing.allocator, 23)) orelse
        return error.MissingSplitAcknowledgement;
    try std.testing.expectEqual(@as(u64, 2), retained_acknowledgement.delta_sequence);

    const future_acknowledgement = [_]DataOperation{
        .{ .acknowledge_split = .{ .transition_id = 41, .attempt_epoch = 1, .destination_group_id = 42, .delta_sequence = 3 } },
    };
    try std.testing.expectError(
        error.SplitAcknowledgementAheadOfSource,
        appendOperationEffects(&store, std.testing.allocator, 23, &future_acknowledgement, &writes, &deletes),
    );
    const stale_incarnation_acknowledgement = [_]DataOperation{
        .{ .acknowledge_split = .{ .transition_id = 40, .attempt_epoch = 1, .destination_group_id = 42, .delta_sequence = 2 } },
    };
    try std.testing.expectError(
        error.ConflictingSplitTransition,
        appendOperationEffects(&store, std.testing.allocator, 23, &stale_incarnation_acknowledgement, &writes, &deletes),
    );

    const narrowed_range = try currentRange(&store, std.testing.allocator, 23);
    defer range_state.freeRange(std.testing.allocator, narrowed_range);
    try std.testing.expectEqualStrings("doc:a", narrowed_range.start);
    try std.testing.expectEqualStrings("doc:m", narrowed_range.end);

    const out_of_range_put = [_]DataOperation{
        .{ .put = .{ .key = @constCast("doc:zz"), .value = @constCast("blocked") } },
    };
    try std.testing.expectError(error.KeyOutOfRange, appendOperationEffects(&store, std.testing.allocator, 23, &out_of_range_put, &writes, &deletes));

    const rollback_ops = [_]DataOperation{
        .{ .rollback_split = .{ .transition_id = 41, .attempt_epoch = 1, .new_shard_id = 42, .split_key = @constCast("doc:m") } },
    };
    try appendOperationEffects(&store, std.testing.allocator, 23, &rollback_ops, &writes, &deletes);
    try putOwnedBatch(&store, std.testing.allocator, writes.items, deletes.items);
    freeOwnedWrites(std.testing.allocator, &writes);
    writes = .empty;
    for (deletes.items) |key| std.testing.allocator.free(key);
    deletes.clearRetainingCapacity();

    const restored_range = try currentRange(&store, std.testing.allocator, 23);
    defer range_state.freeRange(std.testing.allocator, restored_range);
    try std.testing.expectEqualStrings("doc:a", restored_range.start);
    try std.testing.expectEqualStrings("doc:z", restored_range.end);
    try std.testing.expect((try currentSplitState(&store, std.testing.allocator, 23)) == null);
    try std.testing.expect((try currentSplitAcknowledgement(&store, std.testing.allocator, 23)) == null);
    const rolled_back = (try currentSplitTerminal(&store, std.testing.allocator, 23)) orelse
        return error.MissingSplitTerminal;
    defer freeSplitTerminal(std.testing.allocator, rolled_back);
    try std.testing.expectEqual(SplitTerminalOutcome.rolled_back, rolled_back.outcome);

    try appendOperationEffects(&store, std.testing.allocator, 23, &prepare_ops, &writes, &deletes);
    try std.testing.expectEqual(@as(usize, 0), writes.items.len);
    try std.testing.expectEqual(@as(usize, 0), deletes.items.len);
    const next_prepare = [_]DataOperation{
        .{ .prepare_split = .{ .transition_id = 41, .attempt_epoch = 2, .new_shard_id = 43, .split_key = @constCast("doc:n") } },
    };
    try appendOperationEffects(&store, std.testing.allocator, 23, &next_prepare, &writes, &deletes);
    try std.testing.expect(writes.items.len > 0);
}

test "shard state store requires explicit split acknowledgement attempts on disk and in snapshots" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/legacy-split-ack", .{tmp.sub_path});
    defer std.testing.allocator.free(path);
    const path_z = try std.testing.allocator.dupeSentinel(u8, path, 0);
    defer std.testing.allocator.free(path_z);
    var store = try docstore.DocStore.open(std.testing.allocator, path_z.ptr, .{});
    defer store.close();

    var writes = std.ArrayListUnmanaged(docstore.OwnedKVPair).empty;
    defer freeOwnedWrites(std.testing.allocator, &writes);
    var deletes = std.ArrayListUnmanaged([]u8).empty;
    defer {
        for (deletes.items) |key| std.testing.allocator.free(key);
        deletes.deinit(std.testing.allocator);
    }
    const setup = [_]DataOperation{
        .{ .set_range = .{ .start = @constCast("doc:a"), .end = @constCast("doc:z") } },
        .{ .prepare_split = .{ .transition_id = 71, .attempt_epoch = 3, .new_shard_id = 72, .split_key = @constCast("doc:m") } },
        .{ .start_split = .{ .transition_id = 71, .attempt_epoch = 3, .new_shard_id = 72, .split_key = @constCast("doc:m") } },
    };
    try appendOperationEffects(&store, std.testing.allocator, 71, &setup, &writes, &deletes);
    try putOwnedBatch(&store, std.testing.allocator, writes.items, deletes.items);

    const acknowledgement_key = try groupSplitAcknowledgementKeyAlloc(std.testing.allocator, 71);
    defer std.testing.allocator.free(acknowledgement_key);
    var v1: [16]u8 = undefined;
    std.mem.writeInt(u64, v1[0..8], 72, .little);
    std.mem.writeInt(u64, v1[8..16], 0, .little);
    var v2: [24]u8 = undefined;
    std.mem.writeInt(u64, v2[0..8], 71, .little);
    std.mem.writeInt(u64, v2[8..16], 72, .little);
    std.mem.writeInt(u64, v2[16..24], 0, .little);
    const a = std.testing.allocator;
    for ([_][]const u8{ &v1, &v2 }) |incomplete| {
        try store.put(acknowledgement_key, incomplete);
        try std.testing.expectError(error.InvalidSplitAcknowledgement, currentSplitAcknowledgement(&store, a, 71));
        const snapshot = try buildSnapshot(&store, a, 71);
        defer a.free(snapshot);
        try std.testing.expectError(error.InvalidGroupStateSnapshot, validateGroupStateSnapshotStream(a, 71, try GroupStateSnapshotStream.init(snapshot)));
    }

    var full: [32]u8 = undefined;
    std.mem.writeInt(u64, full[0..8], 71, .little);
    @memcpy(full[16..32], v1[0..]);
    for ([_]u64{ 2, 3 }) |attempt| {
        std.mem.writeInt(u64, full[8..16], attempt, .little);
        try store.put(acknowledgement_key, &full);
        const ack = (try currentSplitAcknowledgement(&store, a, 71)) orelse return error.MissingSplitAcknowledgement;
        try std.testing.expectEqual(attempt, ack.attempt_epoch);
        const snapshot = try buildSnapshot(&store, a, 71);
        defer a.free(snapshot);
        const stream = try GroupStateSnapshotStream.init(snapshot);
        if (attempt == 3) {
            try validateGroupStateSnapshotStream(a, 71, stream);
        } else {
            try std.testing.expectError(error.InvalidGroupStateSnapshot, validateGroupStateSnapshotStream(a, 71, stream));
        }
    }
}

test "shard state snapshot v4 requires native authority and projects only verified native rows" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const source_path = try std.fmt.allocPrintSentinel(alloc, ".zig-cache/tmp/{s}/v4-controls", .{tmp.sub_path}, 0);
    defer alloc.free(source_path);
    var source = try docstore.DocStore.open(alloc, source_path.ptr, .{});
    defer source.close();
    const target_path = try std.fmt.allocPrintSentinel(alloc, ".zig-cache/tmp/{s}/v4-target", .{tmp.sub_path}, 0);
    defer alloc.free(target_path);
    var target = try docstore.DocStore.open(alloc, target_path.ptr, .{});
    defer target.close();
    const native_path = try std.fmt.allocPrintSentinel(alloc, ".zig-cache/tmp/{s}/v4-native", .{tmp.sub_path}, 0);
    defer alloc.free(native_path);
    var primary = try docstore.DocStore.open(alloc, native_path.ptr, .{});
    defer primary.close();
    try replaceGroupSnapshot(&source, alloc, 91, .{ .start = "a", .end = "z" }, &.{.{ .key = "b", .value = "obsolete projection" }});
    const protocol_key = try groupRaftBatchProtocolKeyAlloc(alloc, 91);
    defer alloc.free(protocol_key);
    var protocol: [2]u8 = undefined;
    std.mem.writeInt(u16, &protocol, data_raft_protocol.batch_native_snapshot_protocol_version, .little);
    try source.put(protocol_key, &protocol);
    var txn = try source.beginReadTxn();
    defer txn.abort();
    try std.testing.expect(try snapshotRequiresNativePrimary(&txn, 91));
    try std.testing.expectError(error.NativeSnapshotRequired, buildSnapshotTxn(&txn, alloc, 91));
    var output: std.Io.Writer.Allocating = .init(alloc);
    defer output.deinit();
    const native_bytes = "native checkpoint is owned and validated by the install boundary";
    try writeNativeSnapshotPrefixTxn(&txn, alloc, 92, &output.writer, native_bytes.len, null, null);
    try output.writer.writeAll(native_bytes);
    const legacy = try GroupStateSnapshotStream.init(output.written());
    const repaired = try legacy.withMissingNativeBounds(alloc, .{ .start = "a", .end = "z" });
    defer alloc.free(repaired);
    const repaired_state = try GroupStateSnapshotStream.init(repaired);
    try std.testing.expectEqualStrings("a", repaired_state.byte_range.start);
    try std.testing.expectEqualStrings("z", repaired_state.byte_range.end);
    try std.testing.expectEqualStrings(native_bytes, repaired_state.native_primary.?);
    try std.testing.expectError(error.SnapshotRangeMismatch, repaired_state.withMissingNativeBounds(alloc, .{ .start = "b", .end = "z" }));
    output.clearRetainingCapacity();
    try writeNativeSnapshotPrefixTxn(&txn, alloc, 92, &output.writer, native_bytes.len, null, .{ .start = "a", .end = "z" });
    try output.writer.writeAll(native_bytes);
    const uninitialized_projection = try GroupStateSnapshotStream.init(output.written());
    try std.testing.expectEqualStrings("a", uninitialized_projection.byte_range.start);
    try std.testing.expectEqualStrings("z", uninitialized_projection.byte_range.end);
    output.clearRetainingCapacity();
    try std.testing.expectError(error.SnapshotRangeMismatch, writeNativeSnapshotPrefixTxn(&txn, alloc, 91, &output.writer, native_bytes.len, null, .{ .start = "b", .end = "z" }));
    try writeNativeSnapshotPrefixTxn(&txn, alloc, 91, &output.writer, native_bytes.len, null, .{ .start = "a", .end = "z" });
    const prefix_length = output.written().len;
    try output.writer.writeAll(native_bytes);
    const encoded = output.written();
    const decoded = try GroupStateSnapshotStream.init(encoded);
    try validateGroupStateSnapshotStream(alloc, 91, decoded);
    try std.testing.expectEqualStrings(native_bytes, decoded.native_primary.?);
    try std.testing.expectEqualStrings("a", decoded.byte_range.start);
    try std.testing.expectEqualStrings("z", decoded.byte_range.end);
    var entries = decoded.entries();
    try std.testing.expect((try entries.next()) == null);
    try std.testing.expectError(error.NativeSnapshotRequired, installSnapshotStreamIntoEmptyStore(&target, alloc, 91, decoded, &.{}));
    // Merely changing the version and dropping the native body cannot install
    // a protocol-10 source's control ledger without its primary checkpoint.
    const downgraded = try alloc.dupe(u8, encoded[0 .. prefix_length - 8]);
    defer alloc.free(downgraded);
    downgraded[group_snapshot_magic.len] = group_snapshot_version;
    const old = try GroupStateSnapshotStream.init(downgraded);
    try std.testing.expectError(error.InvalidGroupStateSnapshot, validateGroupStateSnapshotStream(alloc, 91, old));
    try std.testing.expectError(error.InvalidGroupStateSnapshot, installSnapshotStreamIntoEmptyStore(&target, alloc, 91, old, &.{}));
    try std.testing.expectError(error.InvalidGroupStateSnapshot, GroupStateSnapshotStream.init(encoded[0 .. encoded.len - 1]));
    const malformed = try alloc.dupe(u8, encoded);
    defer alloc.free(malformed);
    std.mem.writeInt(u64, malformed[prefix_length - 8 ..][0..8], std.math.maxInt(u64), .little);
    try std.testing.expectError(error.InvalidGroupStateSnapshot, GroupStateSnapshotStream.init(malformed));
    std.mem.writeInt(u64, malformed[prefix_length - 8 ..][0..8], 0, .little);
    try std.testing.expectError(error.InvalidGroupStateSnapshot, GroupStateSnapshotStream.init(malformed));
    const primary_key = try internal_keys.documentKeyAlloc(alloc, "b");
    defer alloc.free(primary_key);
    try primary.put(primary_key, "authoritative checkpoint row");
    try installNativeSnapshotStreamIntoEmptyStore(&target, alloc, 91, decoded, &primary, &.{});
    const rows = try groupState(&target, alloc, 91);
    defer freeGroupStateEntries(alloc, rows);
    try std.testing.expectEqual(@as(usize, 1), rows.len);
    try std.testing.expectEqualStrings("b", rows[0].key);
    try std.testing.expectEqualStrings("authoritative checkpoint row", rows[0].value);
    try std.testing.expectEqual(data_raft_protocol.batch_native_snapshot_protocol_version, try currentRaftBatchProtocolVersion(&target, alloc, 91));
}

test "shard state snapshot streams control spools within a fixed allocation budget" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try std.fmt.allocPrintSentinel(alloc, ".zig-cache/tmp/{s}/snapshot-stream-budget", .{tmp.sub_path}, 0);
    defer alloc.free(path);
    var store = try docstore.DocStore.open(alloc, path.ptr, .{});
    defer store.close();
    try replaceGroupSnapshot(&store, alloc, 91, .{ .start = "a", .end = "z" }, &.{});

    const payload = try alloc.alloc(u8, 1024 * 1024);
    defer alloc.free(payload);
    @memset(payload, 'x');
    // Only the transport framing is exercised here; slot semantic validation
    // has its own receiver/snapshot regressions. Keep all values large enough
    // that copying even one into the writer's allocator would fail the budget.
    for (0..16) |i| {
        var suffix: [5]u8 = undefined;
        suffix[0] = 'c';
        std.mem.writeInt(u32, suffix[1..5], @intCast(i), .big);
        const key = try groupMergeChunkKey(alloc, 91, &suffix);
        defer alloc.free(key);
        try store.put(key, payload);
    }
    var txn = try store.beginReadTxn();
    defer txn.abort();
    var scratch: [16 * 1024]u8 = undefined;
    var budget = std.heap.FixedBufferAllocator.init(&scratch);
    var output_buffer: [4096]u8 = undefined;
    var output = std.Io.Writer.Discarding.init(&output_buffer);
    try writeSnapshotTxn(&txn, budget.allocator(), 91, &output.writer, null);
    try std.testing.expect(output.fullCount() > 16 * 1024 * 1024);
    const encoded = try buildSnapshotTxn(&txn, alloc, 91);
    defer alloc.free(encoded);
    try std.testing.expectEqual(encoded.len, output.fullCount());
    const decoded = try GroupStateSnapshotStream.init(encoded);
    var controls = decoded.controls();
    var count: usize = 0;
    while (try controls.next()) |entry| {
        try std.testing.expectEqualStrings(payload, entry.value);
        count += 1;
    }
    try std.testing.expectEqual(@as(usize, 16), count);

    // Cancel between borrowed slots, before another large value is read.
    const CancellingSink = struct {
        cancelled: *std.atomic.Value(bool),
        count: usize = 0,

        fn append(self: *@This(), _: AppliedDataKV) !void {
            self.count += 1;
            if (self.count == 3) self.cancelled.store(true, .release);
        }
    };
    var cancelled = std.atomic.Value(bool).init(false);
    var sink = CancellingSink{ .cancelled = &cancelled };
    try std.testing.expectError(error.SnapshotBuildCancelled, visitGroupControlsTxn(&txn, alloc, 91, &cancelled, &sink));
    try std.testing.expectEqual(@as(usize, 3), sink.count);
    var cancelled_output = std.Io.Writer.Discarding.init(&output_buffer);
    try std.testing.expectError(error.SnapshotBuildCancelled, writeSnapshotTxn(&txn, budget.allocator(), 91, &cancelled_output.writer, &cancelled));
    try std.testing.expectEqual(@as(u64, 0), cancelled_output.fullCount());
}

test "shard state snapshot recovers the installed statement route after owner replacement" {
    var source_tmp = std.testing.tmpDir(.{});
    defer source_tmp.cleanup();
    const source_path = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/snapshot-source", .{source_tmp.sub_path});
    defer std.testing.allocator.free(source_path);
    const source_path_z = try std.testing.allocator.dupeSentinel(u8, source_path, 0);
    defer std.testing.allocator.free(source_path_z);
    var source = try docstore.DocStore.open(std.testing.allocator, source_path_z.ptr, .{});
    defer source.close();
    const a = std.testing.allocator;
    const realm: [32]u8 = @splat('a');
    const timeline = try @import("antfly_local_sources").common_topology_records.TableRecord.StatementTimeline.derive(realm, 7, 3);
    const bounds = @import("antfly_local_sources").storage_statement_read_fence.RankedRead.rangeDigest("", "");
    const intent = @import("../../metadata/storage/statement_activation.zig").Intent{
        .metadata_group = 1,
        .incarnation = realm,
        .table = 7,
        .generation = 2,
        .definition = @splat(5),
        .baseline = 9,
        .ranges = &.{.{
            .group = 91,
            .shard = 21,
            .range = 21,
            .bounds = bounds,
            .primary_root = 9,
            .placement = .{ .node = 1, .store = 1, .replica = 1, .version = 1, .root = 1 },
        }},
    };
    var route: statement_route.Record = .{
        .bounds = bounds,
        .installed = .{ .term = 1, .index = 30 },
        .logical_digest = intent.logicalDigest(),
        .table = "docs",
        .fence = .{ .metadata_group_id = 1, .metadata_incarnation = realm, .catalog_revision = 8, .table_id = 7, .topology_epoch = 5, .statement_timeline = timeline, .route = .{ .group_id = 91, .range_id = 21, .identity_namespace = .{ .table_id = 7, .shard_id = 21, .range_id = 21 } } },
        .descriptor = .{ .lsm_root_generation = 1, .identity = .{ .table_id = 7, .shard_id = 21, .range_id = 21 } },
    };
    {
        var writes: std.ArrayListUnmanaged(docstore.OwnedKVPair) = .empty;
        defer freeOwnedWrites(a, &writes);
        try std.testing.expectError(error.NativeSnapshotRequired, stageStatementRoute(&source, a, 91, &route, &writes));
        const protocol_key = try groupRaftBatchProtocolKeyAlloc(a, 91);
        defer a.free(protocol_key);
        var protocol: [2]u8 = undefined;
        std.mem.writeInt(u16, &protocol, data_raft_protocol.batch_native_snapshot_protocol_version, .little);
        try source.put(protocol_key, &protocol);
        // Native snapshots alone cannot support transaction control after
        // the drain fences later unwrapped protocol barriers.
        try std.testing.expectError(error.NativeSnapshotRequired, stageStatementDrain(&source, a, 91, route.logical_digest, &writes));
        try std.testing.expectEqual(0, writes.items.len);
        for ([_]u16{ data_raft_protocol.batch_split_destination_protocol_version, data_raft_protocol.batch_protocol_version, data_raft_protocol.raft_portable_native_snapshot_protocol_version }) |earlier| {
            std.mem.writeInt(u16, &protocol, earlier, .little);
            try source.put(protocol_key, &protocol);
            try std.testing.expectError(error.NativeSnapshotRequired, stageStatementDrain(&source, a, 91, route.logical_digest, &writes));
            try std.testing.expectError(error.NativeSnapshotRequired, stageStatementRoute(&source, a, 91, &route, &writes));
            try std.testing.expectEqual(0, writes.items.len);
        }
        std.mem.writeInt(u16, &protocol, data_raft_protocol.statement_version, .little);
        try source.put(protocol_key, &protocol);
        try std.testing.expectError(error.InvalidTimelineOwner, stageStatementRoute(&source, a, 91, &route, &writes));
        try stageStatementDrain(&source, a, 91, route.logical_digest, &writes);
        try stageStatementDrain(&source, a, 91, route.logical_digest, &writes);
        try std.testing.expectEqual(1, writes.items.len);
        try std.testing.expectError(error.InvalidTimelineOwner, stageStatementDrain(&source, a, 91, @splat(9), &writes));
        try putOwnedBatch(&source, a, writes.items, &.{});
    }
    {
        var output: std.Io.Writer.Allocating = .init(a);
        defer output.deinit();
        var txn = try source.beginReadTxn();
        defer txn.abort();
        try std.testing.expectEqualDeep(route.logical_digest, (try statementDrainTxn(&txn, 91)).?);
        try writeNativeSnapshotPrefixTxn(&txn, a, 91, &output.writer, 1, null, null);
        try output.writer.writeAll("x");
        const pending = try GroupStateSnapshotStream.init(output.written());
        try validateGroupStateSnapshotStream(a, 91, pending);
        try std.testing.expectEqualDeep(route.logical_digest, (try snapshotStatementDrain(91, pending)).?);
        try std.testing.expect(try snapshotStatementCut(a, 91, pending, 29) == null);
    }
    {
        var writes: std.ArrayListUnmanaged(docstore.OwnedKVPair) = .empty;
        defer freeOwnedWrites(a, &writes);
        try std.testing.expectError(error.InvalidTimelineOwner, requireRetainedStatementDrain(&source, 91, null));
        try std.testing.expectError(error.InvalidTimelineOwner, requireRetainedStatementDrain(&source, 91, @as([32]u8, @splat(9))));
        try std.testing.expectError(error.InvalidTimelineOwner, stageStatementDrain(&source, a, 91, @splat(9), &writes));
        try stageStatementDrain(&source, a, 91, route.logical_digest, &writes);
        try std.testing.expectEqual(0, writes.items.len);
        try stageStatementRoute(&source, a, 91, &route, &writes);
        try stageStatementRoute(&source, a, 91, &route, &writes);
        try std.testing.expectEqual(1, writes.items.len);
        try stageStatementEffect(a, 91, route.installed, &writes);
        try putOwnedBatch(&source, a, writes.items, &.{});
    }
    var output: std.Io.Writer.Allocating = .init(a);
    defer output.deinit();
    {
        var txn = try source.beginReadTxn();
        defer txn.abort();
        const native = "native checkpoint";
        try writeNativeSnapshotPrefixTxn(&txn, a, 91, &output.writer, native.len, null, null);
        try output.writer.writeAll(native);
    }
    const snapshot = output.written();
    var target_tmp = std.testing.tmpDir(.{});
    defer target_tmp.cleanup();
    const target_path = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/snapshot-target", .{target_tmp.sub_path});
    defer std.testing.allocator.free(target_path);
    const target_path_z = try std.testing.allocator.dupeSentinel(u8, target_path, 0);
    defer std.testing.allocator.free(target_path_z);
    var target = try docstore.DocStore.open(std.testing.allocator, target_path_z.ptr, .{});
    defer target.close();
    const stream = try GroupStateSnapshotStream.init(snapshot);
    // A raw split checkpoint or a protected snapshot capability cannot
    // authorize an installed statement route, even with a valid drain.
    {
        const bytes = try a.dupe(u8, snapshot);
        defer a.free(bytes);
        const stale = try GroupStateSnapshotStream.init(bytes);
        const protocol_key = try groupRaftBatchProtocolKeyAlloc(a, 91);
        defer a.free(protocol_key);
        var controls = stale.controls();
        while (try controls.next()) |control| {
            if (!std.mem.eql(u8, control.key, protocol_key)) continue;
            const offset = @intFromPtr(control.value.ptr) - @intFromPtr(bytes.ptr);
            for ([_]u16{ data_raft_protocol.batch_split_destination_protocol_version, data_raft_protocol.batch_protocol_version, data_raft_protocol.raft_portable_native_snapshot_protocol_version }) |earlier| {
                std.mem.writeInt(u16, bytes[offset..][0..2], earlier, .little);
                try std.testing.expectError(error.InvalidGroupStateSnapshot, validateGroupStateSnapshotStream(a, 91, stale));
            }
            break;
        } else return error.MissingBatchProtocol;
    }
    try std.testing.expectError(error.InvalidTimelinePosition, snapshotStatementRoute(a, 91, stream, 29));
    const incoming = try snapshotStatementRoute(a, 91, stream, 30);
    try requireRetainedStatementDrain(&source, 91, try snapshotStatementDrain(91, stream));
    try requireRetainedStatementRoute(&source, 91, incoming);
    try std.testing.expectError(error.InvalidTimelineOwner, requireRetainedStatementRoute(&source, 91, null));
    try std.testing.expectError(error.InvalidGroupStateSnapshot, validateGroupStateSnapshotStream(a, 92, stream));
    const native_path = try std.fmt.allocPrintSentinel(a, ".zig-cache/tmp/{s}/v4-native", .{target_tmp.sub_path}, 0);
    defer a.free(native_path);
    var primary = try docstore.DocStore.open(a, native_path.ptr, .{});
    defer primary.close();
    try std.testing.expectError(error.InvalidTimelinePosition, installNativeSnapshotStreamIntoEmptyStore(&target, a, 91, stream, &primary, &.{}));
    {
        const receipts = @import("antfly_local_sources").storage_db_apply_receipts;
        const binding_at_install = receipts.visibility.Binding{
            .root = 901,
            .namespace = .{ .table_id = 7, .shard_id = 21, .range_id = 21 },
        };
        var txn = try primary.beginWriteTxn();
        errdefer txn.abort();
        _ = try receipts.stageVisibility(&txn, .{
            .owner = .{ .lineage = timeline.lineage, .incarnation = binding_at_install.domain().? },
            .term = route.installed.term,
            .index = route.installed.index,
            .predecessor = 0,
        }, .{ .baseline = @fromBackingInt(1 << 89) });
        try txn.commit();
    }
    {
        // An unrelated database can have exactly the same Raft position.
        // Reject it before writing any controls into the empty target.
        const foreign_path = try std.fmt.allocPrintSentinel(a, ".zig-cache/tmp/{s}/other-lineage", .{target_tmp.sub_path}, 0);
        defer a.free(foreign_path);
        var foreign = try docstore.DocStore.open(a, foreign_path.ptr, .{});
        defer foreign.close();
        const receipts = @import("antfly_local_sources").storage_db_apply_receipts;
        {
            var txn = try foreign.beginWriteTxn();
            errdefer txn.abort();
            _ = try receipts.stageVisibility(&txn, .{
                .owner = .{ .lineage = @splat(8), .incarnation = @splat(7) },
                .term = route.installed.term,
                .index = route.installed.index,
                .predecessor = 0,
            }, .{ .baseline = @fromBackingInt(1 << 89) });
            try txn.commit();
        }
        try std.testing.expectError(error.InvalidTimelineOwner, installNativeSnapshotStreamIntoEmptyStore(&target, a, 91, stream, &foreign, &.{}));
    }
    try installNativeSnapshotStreamIntoEmptyStore(&target, a, 91, stream, &primary, &.{});
    var writes: std.ArrayListUnmanaged(docstore.OwnedKVPair) = .empty;
    defer freeOwnedWrites(a, &writes);
    try stageStatementRoute(&target, a, 91, &route, &writes);
    try std.testing.expectEqual(0, writes.items.len);
    route.descriptor.lsm_root_generation += 1;
    try std.testing.expectError(error.InvalidTimelineOwner, stageStatementRoute(&target, a, 91, &route, &writes));
    var recovered = blk: {
        var txn = try target.beginReadTxn();
        defer txn.abort();
        break :blk try statementRouteTxn(&txn, a, 91) orelse return error.InvalidTimelineOwner;
    };
    defer recovered.deinit();
    try std.testing.expectError(error.InvalidTimelinePosition, recovered.value.forEntry(91, route.installed));
    const binding = try recovered.value.forEntry(91, .{ .term = 2, .index = 32 });
    try std.testing.expectEqualStrings("docs", binding.table);
    try std.testing.expectEqual(1, binding.descriptor.lsm_root_generation);
    try std.testing.expectEqualDeep(timeline, binding.fence.statement_timeline.?);
    {
        var staged: std.ArrayListUnmanaged(docstore.OwnedKVPair) = .empty;
        defer freeOwnedWrites(a, &staged);
        var removed: std.ArrayListUnmanaged([]u8) = .empty;
        defer {
            for (removed.items) |key| a.free(key);
            removed.deinit(a);
        }
        const activation = @import("../../metadata/storage/statement_activation.zig");
        var destination = intent.ranges[0];
        destination.group = 92;
        destination.primary_root = 10;
        destination.bounds = @import("antfly_local_sources").storage_statement_read_fence.RankedRead.rangeDigest("doc:m", "");
        const split = activation.Split{ .fence_generation = intent.generation + 3, .prior_epoch = route.fence.topology_epoch, .next_epoch = 11, .source = 91, .transition = 7001, .attempt = 1, .destination = destination, .start = "", .boundary = "doc:m", .end = "" };
        const active = activation.Receipt.from(intent);
        const prepared = try split.prepare(a, active, intent);
        defer a.free(prepared.next.ranges);
        try std.testing.expectEqualDeep(timeline, try prepared.next.timeline());
        try std.testing.expect(!std.meta.eql(active.digest, prepared.next.logicalDigest()));
        try std.testing.expectError(error.InvalidTableTransitionFence, split.prepare(a, activation.Receipt.from(prepared.next), intent));
        var altered = split;
        altered.destination.shard += 1;
        try std.testing.expectError(error.InvalidTableTransitionFence, altered.prepare(a, active, intent));
        altered = split;
        altered.start = "doc:a";
        try std.testing.expectError(error.InvalidTableTransitionFence, altered.prepare(a, active, intent));
        altered = split;
        altered.attempt += 1;
        const retry = try altered.prepare(a, active, intent);
        defer a.free(retry.next.ranges);
        try std.testing.expect(!std.meta.eql(retry.plan, prepared.plan));
        {
            // The route epoch changes for the entire table. Carry a
            // surviving neighbor through the split without changing its
            // namespace, bounds or placement.
            const digest = @import("antfly_local_sources").storage_statement_read_fence.RankedRead.rangeDigest;
            var neighbor = destination;
            neighbor.group = 93;
            neighbor.shard = 23;
            neighbor.range = 23;
            neighbor.primary_root = 11;
            neighbor.bounds = digest("", "doc:a");
            var parent = intent.ranges[0];
            parent.bounds = digest("doc:a", "");
            var before = intent;
            before.ranges = &.{ neighbor, parent };
            var operation = split;
            operation.start = "doc:a";
            const result = try operation.prepare(a, activation.Receipt.from(before), before);
            defer a.free(result.next.ranges);
            try std.testing.expectEqualDeep(neighbor, result.next.ranges[0]);
            try std.testing.expectEqualDeep(digest("doc:a", "doc:m"), result.next.ranges[1].bounds);
            try std.testing.expectEqualDeep(destination, result.next.ranges[2]);
            try std.testing.expect(!std.meta.eql(prepared.plan, result.plan));
            operation.destination.group = neighbor.group;
            try std.testing.expectError(error.InvalidTableTransitionFence, operation.prepare(a, activation.Receipt.from(before), before));
        }
        const request = SplitSealRequest{
            .plan = prepared.plan,
            .prior_cut = recovered.value.logical_digest,
            .predecessor = recovered.value.installed,
            .ack = .{ .transition_id = 7001, .attempt_epoch = 1, .destination_group_id = 92, .delta_sequence = 0 },
            .destination_bounds = @import("antfly_local_sources").storage_statement_read_fence.RankedRead.rangeDigest("doc:m", ""),
        };
        try appendOperationEffects(&source, a, 91, &.{
            .{ .prepare_split = .{ .transition_id = 7001, .attempt_epoch = 1, .new_shard_id = 92, .split_key = @constCast("doc:m") } },
            .{ .start_split = .{ .transition_id = 7001, .attempt_epoch = 1, .new_shard_id = 92, .split_key = @constCast("doc:m") } },
            .{ .acknowledge_split = request.ack },
        }, &staged, &removed);
        try putOwnedBatch(&source, a, staged.items, removed.items);
        {
            var txn = try source.beginWriteTxn();
            defer txn.abort();
            try std.testing.expectError(error.ConflictingSplitTransition, prepareSplitSealTxn(&txn, a, 91, retry, request.predecessor, request.ack));
            var stale_epoch = split;
            stale_epoch.prior_epoch += 1;
            const other_route = try stale_epoch.prepare(a, active, intent);
            defer a.free(other_route.next.ranges);
            try std.testing.expectError(error.InvalidTableTransitionFence, prepareSplitSealTxn(&txn, a, 91, other_route, request.predecessor, request.ack));
            // The logical route and epoch can still match when a caller
            // substitutes a different physical signer after preparation.
            var drifted = prepared;
            var substituted = intent.ranges[0];
            substituted.placement.root += 1;
            drifted.prior.ranges = &.{substituted};
            try std.testing.expectEqual(active.digest, drifted.prior.logicalDigest());
            try std.testing.expectError(error.InvalidTableTransitionFence, prepareSplitSealTxn(&txn, a, 91, drifted, request.predecessor, request.ack));
            const seal = try prepareSplitSealTxn(&txn, a, 91, prepared, request.predecessor, request.ack);
            try std.testing.expectEqualDeep(bounds, seal.bounds);
            var stale = request;
            stale.predecessor.index += 1;
            try std.testing.expectError(error.InvalidTimelinePosition, splitSealTxn(&txn, a, 91, stale));
            stale = request;
            stale.destination_bounds = bounds;
            try std.testing.expectError(error.InvalidTimelineOwner, splitSealTxn(&txn, a, 91, stale));
            stale = request;
            stale.ack.attempt_epoch += 1;
            try std.testing.expectError(error.ConflictingSplitTransition, splitSealTxn(&txn, a, 91, stale));
            const seq_key = try groupSplitDeltaSeqKeyAlloc(a, 91);
            defer a.free(seq_key);
            var seq: [8]u8 = undefined;
            std.mem.writeInt(u64, &seq, 43, .little);
            try txn.put(seq_key, &seq);
            try std.testing.expectError(error.InvalidSplitDeltaSequence, splitSealTxn(&txn, a, 91, request));
            try txn.delete(seq_key);
            try std.testing.expectError(error.NotFound, splitSealTxn(&txn, a, 91, request));
        }
        try @import("apply_store.zig").checkStatementSeal(&source, &recovered.value, request);
        // The raw head now contains the split seal. The same ACK and
        // sequence required at apply must survive checkpoint transfer.
        const inspect = struct {
            fn check(txn: *docstore.DocStore.Txn, allocator: std.mem.Allocator) !void {
                var data: std.Io.Writer.Allocating = .init(allocator);
                defer data.deinit();
                try writeNativeSnapshotPrefixTxn(txn, allocator, 91, &data.writer, 1, null, null);
                try data.writer.writeAll("x");
                const checkpoint = try GroupStateSnapshotStream.init(data.written());
                try std.testing.expectEqualStrings("doc:m", checkpoint.byte_range.end);
                try std.testing.expectEqualStrings("", (try checkpoint.documentRange(91)).end);
                try validateGroupStateSnapshotStream(allocator, 91, checkpoint);
            }
        }.check;
        var frozen = try source.beginWriteTxn();
        defer frozen.abort();
        {
            // Keep the raw routing boundary on the left while restoring
            // documents needed for the in-flight right-hand copy.
            const checkpoint_path = try std.fmt.allocPrintSentinel(a, ".zig-cache/tmp/{s}/split-checkpoint", .{target_tmp.sub_path}, 0);
            defer a.free(checkpoint_path);
            var checkpoint = try docstore.DocStore.open(a, checkpoint_path.ptr, .{});
            defer checkpoint.close();
            const projection_path = try std.fmt.allocPrintSentinel(a, ".zig-cache/tmp/{s}/split-projection", .{target_tmp.sub_path}, 0);
            defer a.free(projection_path);
            var projection = try docstore.DocStore.open(a, projection_path.ptr, .{});
            defer projection.close();
            const receipts = @import("antfly_local_sources").storage_db_apply_receipts;
            const mounted = receipts.visibility.Binding{
                .root = intent.ranges[0].primary_root,
                .namespace = .{ .table_id = 7, .shard_id = 21, .range_id = 21 },
            };
            const owner = receipts.visibility.Owner{ .lineage = timeline.lineage, .incarnation = mounted.domain().? };
            {
                var txn = try checkpoint.beginWriteTxn();
                errdefer txn.abort();
                const key = try internal_keys.documentKeyAlloc(a, "doc:z");
                defer a.free(key);
                try txn.put(key, "retained");
                _ = try receipts.stageVisibility(&txn, .{
                    .owner = owner,
                    .term = 1,
                    .index = 30,
                    .predecessor = 0,
                }, .{ .baseline = @fromBackingInt(1 << 89) });
                try txn.commit();
            }
            var data: std.Io.Writer.Allocating = .init(a);
            defer data.deinit();
            try writeNativeSnapshotPrefixTxn(&frozen, a, 91, &data.writer, 1, null, null);
            try data.writer.writeAll("x");
            const incoming_split = try GroupStateSnapshotStream.init(data.written());
            const head = try statementHeadTxn(&frozen, 91);
            {
                var txn = try checkpoint.beginWriteTxn();
                errdefer txn.abort();
                _ = try receipts.stageSeal(&txn, .{ .owner = owner, .term = head.position.term, .index = head.position.index, .predecessor = 30 }, 1, .freeze, head.seal.?);
                try txn.commit();
            }
            {
                const path = try std.fmt.allocPrintSentinel(a, ".zig-cache/tmp/{s}/abort-projection", .{target_tmp.sub_path}, 0);
                defer a.free(path);
                var aborted = try docstore.DocStore.open(a, path.ptr, .{});
                defer aborted.close();
                try installNativeSnapshotStreamIntoEmptyStore(&aborted, a, 91, incoming_split, &checkpoint, &.{});
                var probe = std.heap.ArenaAllocator.init(a);
                defer probe.deinit();
                const scratch = probe.allocator();
                const abort_id = @import("../statement_entry.zig").SourceControl{ .transition = 7001, .attempt = 1, .destination = 92, .prior = request.prior_cut, .boundary = "doc:m" };
                {
                    var tx = try aborted.beginWriteTxn();
                    defer tx.abort();
                    try checkStatementRollbackTxn(&tx, scratch, 91, abort_id, recovered.value.bounds, false);
                    const key = try groupSplitStateKeyAlloc(scratch, 91);
                    var bad = try decodeSplitStateAlloc(scratch, try tx.get(key));
                    bad.original_range_end = "doc:z";
                    try tx.put(key, try encodeSplitStateAlloc(scratch, bad));
                    try std.testing.expectError(error.InvalidTimelineOwner, checkStatementRollbackTxn(&tx, scratch, 91, abort_id, recovered.value.bounds, false));
                }
                {
                    var tx = try aborted.beginWriteTxn();
                    defer tx.abort();
                    try tx.delete(try groupSplitStateKeyAlloc(scratch, 91));
                    try tx.delete(try groupSplitTerminalKeyAlloc(scratch, 91));
                    try tx.put(try groupRangeKeyAlloc(scratch, 91), try range_state.encodeRangeAlloc(scratch, .{ .start = "", .end = "" }));
                    try std.testing.expectError(error.ConflictingSplitTransition, checkStatementRollbackTxn(&tx, scratch, 91, abort_id, recovered.value.bounds, false));
                    var early = abort_id;
                    early.allow_unprepared = true;
                    try checkStatementRollbackTxn(&tx, scratch, 91, early, recovered.value.bounds, false);
                    try std.testing.expectError(error.ConflictingSplitTransition, checkStatementRollbackTxn(&tx, scratch, 91, early, recovered.value.bounds, true));
                }
                try @import("apply_store.zig").checkStatementRetirement(&aborted, &recovered.value, request);
                {
                    var tx = try aborted.beginWriteTxn();
                    defer tx.abort();
                    try tx.put(try groupRangeKeyAlloc(scratch, 91), try range_state.encodeRangeAlloc(scratch, .{ .start = "", .end = "doc:m" }));
                    try std.testing.expectError(error.InvalidTimelineOwner, checkStatementRollbackTxn(&tx, scratch, 91, abort_id, recovered.value.bounds, false));
                }
            }
            try installNativeSnapshotStreamIntoEmptyStore(&projection, a, 91, incoming_split, &checkpoint, &.{});
            {
                const point = blk: {
                    var read = try checkpoint.beginReadTxn();
                    defer read.abort();
                    break :blk try receipts.visibility.Progress.load(&read, owner);
                };
                const pair = try std.crypto.sign.Ed25519.KeyPair.generateDeterministic(@splat(9));
                const key = try activation.StatementSigner.fixture(.{
                    .seed = @splat(9),
                    .root_incarnation = 1,
                    .public_key = pair.public_key.toBytes(),
                });
                const Frozen = activation.Split.Frozen;
                const Seal = @import("../statement_entry.zig").SealCommand;
                const release_cmd = try Seal.forSplit(&prepared, 91, 0, point, .release);
                try std.testing.expectEqualDeep(head.seal.?, release_cmd.seal);
                try std.testing.expectError(error.InvalidTimelineOwner, Seal.forSplit(&prepared, 91, 1, point, .release));
                try std.testing.expectError(error.TimelineSealed, Seal.forSplit(&prepared, 91, 0, point, .freeze));
                var drained_point = point;
                drained_point.seal = null;
                drained_point.position = request.predecessor;
                const freeze_cmd = try Seal.forSplit(&prepared, 91, 0, drained_point, .freeze);
                try std.testing.expectEqualDeep(head.seal.?, freeze_cmd.seal);
                try std.testing.expectError(error.InvalidTimelineOwner, Seal.forSplit(&prepared, 92, 0, drained_point, .freeze));
                const proof = try Frozen.sign(&prepared, 0, intent.ranges[0].placement, point, head, 0, &key);
                const successor = activation.Split.successor;
                const left = try successor(&prepared, prepared.next.ranges[0], proof, key.pin(), 0, 0, .{ .term = 3, .index = 32 });
                try std.testing.expectEqualDeep(point, left.parent);
                try std.testing.expectEqual(point.position.index, left.entry.predecessor);
                try std.testing.expectEqualDeep(prepared.next.ranges[0].bounds, left.bounds);
                const floor = try receipts.visibility.successorFloor(left.entry.owner, &.{point});
                const accepted: receipts.visibility.InstalledBaseline = .{ .binding = mounted, .progress = .{
                    .owner = left.entry.owner,
                    .position = .{ .term = 3, .index = 32 },
                    .last = floor,
                    .closed = floor,
                } };
                const installed_left = try activation.Split.Installed.sign(&prepared, prepared.next.ranges[0], left, accepted, &key);
                try installed_left.verify(&prepared, 0, proof, key.pin(), 0, key.pin());
                try std.testing.expectError(error.InvalidTimelineOwner, installed_left.verify(&prepared, 1, proof, key.pin(), 0, key.pin()));
                // Start from independently restored raw and native stores.
                // An interrupted replacement can acknowledge only after the
                // native installation is durable at the same position.
                {
                    var successor_route = recovered.value;
                    successor_route.installed = accepted.progress.position;
                    successor_route.bounds = left.bounds;
                    successor_route.fence.topology_epoch = prepared.next_epoch;
                    successor_route.logical_digest = prepared.next.logicalDigest();
                    const binding_command = activation.Split.Decision{ .prior = intent, .split = split, .sequence = 0, .proofs = &.{proof} };
                    const committed_cut = try binding_command.encode(a);
                    defer a.free(committed_cut);
                    const successor_bytes = try statement_route.encodeSuccessor(a, committed_cut, key.pin(), null, successor_route.target(), 0);
                    defer a.free(successor_bytes);
                    try @import("apply_store.zig").checkStatementSuccessor(&projection, &successor_route, successor_bytes);
                    const handoff = try statement_route.decodeInstall(a, 91, successor_route.installed, successor_bytes);
                    defer handoff.deinit();
                    const verified = handoff.replacement.?;
                    try std.testing.expectEqualDeep(activation.Split.Publication.identity(committed_cut), handoff.authorization);
                    try std.testing.expectEqualDeep(successor_route, handoff.record);
                    try std.testing.expectError(error.InvalidTimelinePosition, statement_route.decodeInstall(a, 91, point.position, successor_bytes));
                    try std.testing.expectError(error.InvalidTimelineRecord, statement_route.decodeInstall(a, 92, successor_route.installed, successor_bytes));
                    // A durable activation at 137 does not select the new
                    // successor decoder. Pins must travel under its own tag.
                    const old_successor = try std.mem.replaceOwned(
                        u8,
                        a,
                        successor_bytes,
                        std.fmt.comptimePrint("\"decoder\":{d}", .{data_raft_protocol.statement_decoder_version}),
                        std.fmt.comptimePrint("\"decoder\":{d}", .{data_raft_protocol.statement_version}),
                    );
                    defer a.free(old_successor);
                    try std.testing.expect(!std.mem.eql(u8, successor_bytes, old_successor));
                    try std.testing.expectError(error.InvalidTimelineRecord, statement_route.decodeInstall(a, 91, successor_route.installed, old_successor));
                    const wrong_parent = try statement_route.encodeSuccessor(a, committed_cut, .{ .classical = @splat(2), .pq_id = key.pin().pq_id }, null, successor_route.target(), 0);
                    defer a.free(wrong_parent);
                    try std.testing.expectError(error.InvalidTimelineOwner, statement_route.decodeInstall(a, 91, successor_route.installed, wrong_parent));
                    var changes: std.ArrayListUnmanaged(docstore.OwnedKVPair) = .empty;
                    defer freeOwnedWrites(a, &changes);
                    {
                        var prior_tx = try projection.beginReadTxn();
                        defer prior_tx.abort();
                        var forged = proof;
                        forged.progress.position.index += 1;
                        try std.testing.expectError(error.InvalidTimelineOwner, stageOrderedSuccessor(&prior_tx, a, &prepared, &@import("../../metadata/storage/statement_activation.zig").Split.Parents.single(&forged, key.pin(), 0), &successor_route, &changes));
                        try std.testing.expectEqual(0, changes.items.len);
                        var swapped = handoff.record;
                        swapped.descriptor.lsm_root_generation += 1;
                        try std.testing.expectError(error.InvalidTimelineOwner, stageOrderedSuccessor(&prior_tx, a, &verified.plan, &verified.parents, &swapped, &changes));
                        try std.testing.expectEqual(0, changes.items.len);
                        try stageOrderedSuccessor(&prior_tx, a, &verified.plan, &verified.parents, &handoff.record, &changes);
                        try std.testing.expectEqual(4, changes.items.len);
                        try std.testing.expectError(error.InvalidTimelinePosition, stageOrderedSuccessor(&prior_tx, a, &prepared, &@import("../../metadata/storage/statement_activation.zig").Split.Parents.single(&proof, key.pin(), 0), &successor_route, &changes));
                    }
                    var finalized_writes: std.ArrayListUnmanaged(docstore.OwnedKVPair) = .empty;
                    defer freeOwnedWrites(a, &finalized_writes);
                    var finalized_deletes: std.ArrayListUnmanaged([]u8) = .empty;
                    defer {
                        for (finalized_deletes.items) |item| a.free(item);
                        finalized_deletes.deinit(a);
                    }
                    try appendStatementSuccessor(&projection, a, &handoff, &finalized_writes, &finalized_deletes);
                    // Staging alone leaves a crash-recoverable frozen copy.
                    {
                        const rows_before = try groupState(&projection, a, 91);
                        defer freeGroupStateEntries(a, rows_before);
                        try std.testing.expectEqual(1, rows_before.len);
                        try std.testing.expectEqualStrings("doc:z", rows_before[0].key);
                        try std.testing.expect(try currentSplitTerminal(&projection, a, 91) == null);
                    }
                    try putOwnedBatch(&projection, a, finalized_writes.items, finalized_deletes.items);
                    try std.testing.expect(try currentSplitState(&projection, a, 91) == null);
                    const terminal = (try currentSplitTerminal(&projection, a, 91)).?;
                    defer freeSplitTerminal(a, terminal);
                    try validateSplitTerminalIdentity(terminal, 7001, 1, 92, "doc:m");
                    try std.testing.expectEqual(SplitTerminalOutcome.finalized, terminal.outcome);
                    try std.testing.expectEqualDeep(request.ack, (try currentSplitAcknowledgement(&projection, a, 91)).?);
                    var raw_read = try projection.beginReadTxn();
                    defer raw_read.abort();
                    const installed_route = (try statementRouteTxn(&raw_read, a, 91)).?;
                    defer installed_route.deinit();
                    const reconstructed = try statement_route.encodeSuccessor(a, committed_cut, key.pin(), null, installed_route.value.target(), installed_route.value.copy_predecessor);
                    defer a.free(reconstructed);
                    try std.testing.expectEqualSlices(u8, successor_bytes, reconstructed);
                    const replaced = try statementHeadTxn(&raw_read, 91);
                    try std.testing.expectEqualDeep(accepted.progress.position, replaced.position);
                    try std.testing.expect(replaced.seal == null);
                    try std.testing.expectEqualDeep(successor_route.logical_digest, (try statementDrainTxn(&raw_read, 91)).?);
                    // A snapshot can skip the ordered split only with the
                    // same prior route and freeze. The new head has no seal.
                    var advanced: std.Io.Writer.Allocating = .init(a);
                    defer advanced.deinit();
                    try writeNativeSnapshotPrefixTxn(&raw_read, a, 91, &advanced.writer, 1, null, null);
                    try advanced.writer.writeAll("x");
                    const replacement_stream = try GroupStateSnapshotStream.init(advanced.written());
                    try validateGroupStateSnapshotStream(a, 91, replacement_stream);
                    try std.testing.expectEqualStrings("doc:m", (try replacement_stream.documentRange(91)).end);
                    const cut = (try snapshotStatementCut(a, 91, replacement_stream, 32)).?;
                    const drain = try snapshotStatementDrain(91, replacement_stream);
                    // Cold replay can start at the old install or freeze even
                    // when raw apply has already replaced the route. The native
                    // checkpoint is still at the exact predecessor here.
                    const historical = (try predecessorStatementCut(&projection, a, 91, 1, 30, cut.route)).?;
                    try std.testing.expectEqualDeep(point.position, historical.frozen);
                    try std.testing.expectEqualDeep(point.seal.?, historical.seal);
                    try std.testing.expectEqualDeep(incoming.?[0..32].*, historical.previous_digest);
                    try std.testing.expectEqualDeep(recovered.value.logical_digest, historical.previous_drain);
                    try std.testing.expectEqualDeep(historical.previous_digest, historical.entry_digest);
                    try std.testing.expectEqualDeep(historical, (try predecessorStatementCut(&projection, a, 91, point.position.term, 31, cut.route)).?);
                    try std.testing.expect(try predecessorStatementCut(&projection, a, 91, 3, 32, cut.route) == null);
                    try std.testing.expect(try predecessorStatementCut(&projection, a, 91, 4, 33, cut.route) == null);
                    try std.testing.expectError(error.InvalidTimelinePosition, predecessorStatementCut(&projection, a, 91, point.position.term + 1, 31, cut.route));
                    try std.testing.expectError(error.InvalidTimelinePosition, predecessorStatementCut(&projection, a, 91, 4, 32, cut.route));
                    try std.testing.expectError(error.InvalidTimelinePosition, predecessorStatementCut(&projection, a, 91, 2, 33, cut.route));
                    try std.testing.expectError(error.InvalidTimelineOwner, predecessorStatementCut(&target, a, 91, 1, 29, incoming.?));
                    try std.testing.expectError(error.InvalidTimelineOwner, predecessorStatementCut(&projection, a, 91, 1, 29, incoming.?));
                    {
                        // Prepend a synthetic retained edge with a no-op gap
                        // between freeze 27 and install 30. Only the final
                        // frozen parent can prove the mounted native head.
                        var history: [RouteLineage.size * 2]u8 = undefined;
                        const first = history[0..RouteLineage.size];
                        @memcpy(first, cut.edges);
                        @memcpy(history[RouteLineage.size..], cut.edges);
                        first[32..64].* = historical.previous_digest;
                        @memset(first[0..32], 7);
                        @memset(first[64..96], 8);
                        std.mem.writeInt(u64, first[96..104], 1, .little);
                        std.mem.writeInt(u64, first[104..112], 27, .little);
                        std.mem.writeInt(u64, first[208..216], 1, .little);
                        std.mem.writeInt(u64, first[216..224], 30, .little);
                        const earliest: StatementPosition = .{ .term = 1, .index = 26 };
                        const ancestor = (try RouteLineage.inspect(&history, cut.route, successor_route.installed, earliest)).?;
                        try std.testing.expectEqualDeep(first[0..32].*, ancestor.entry_digest);
                        try std.testing.expectEqualDeep(historical.frozen, ancestor.frozen);
                        try std.testing.expectEqualDeep(historical, (try RouteLineage.inspect(&history, cut.route, successor_route.installed, recovered.value.installed)).?);
                        try std.testing.expectError(error.InvalidTimelinePosition, RouteLineage.inspect(&history, cut.route, successor_route.installed, .{ .term = 1, .index = 28 }));
                        try std.testing.expectError(error.InvalidTimelinePosition, RouteLineage.inspect(&history, cut.route, successor_route.installed, .{ .term = 2, .index = 30 }));
                        // A matching early window cannot bypass a broken link.
                        history[RouteLineage.size] ^= 1;
                        try std.testing.expectError(error.InvalidTimelineOwner, RouteLineage.inspect(&history, cut.route, successor_route.installed, earliest));
                    }
                    try requireRetainedStatementCut(a, &source, 91, 31, drain, cut);
                    try requireRetainedStatementCut(a, &projection, 91, 32, drain, cut);
                    try std.testing.expectError(error.InvalidTimelinePosition, requireRetainedStatementCut(a, &source, 91, 32, drain, cut));
                    var broken = cut;
                    broken.edges = &.{};
                    try std.testing.expectError(error.InvalidTimelineOwner, requireRetainedStatementCut(a, &source, 91, 31, drain, broken));
                    try std.testing.expectError(error.InvalidTimelineOwner, requireRetainedStatementCut(a, &projection, 91, 32, drain, broken));
                    const damaged_lineage = try a.dupe(u8, cut.edges);
                    defer a.free(damaged_lineage);
                    broken.edges = damaged_lineage;
                    {
                        const cold_path = try std.fmt.allocPrintSentinel(a, ".zig-cache/tmp/{s}/cold-cut", .{target_tmp.sub_path}, 0);
                        defer a.free(cold_path);
                        var cold = try docstore.DocStore.open(a, cold_path.ptr, .{});
                        defer cold.close();
                        try requireRetainedStatementCut(a, &cold, 91, 0, drain, cut);
                        @memset(damaged_lineage[0..32], 0);
                        try std.testing.expectError(error.InvalidTimelineOwner, RouteLineage.validate(broken.edges, cut.route, successor_route.installed));
                        try std.testing.expectError(error.InvalidTimelineOwner, RouteLineage.inspect(broken.edges, cut.route, successor_route.installed, point.position));
                        try std.testing.expectError(error.InvalidTimelineOwner, requireRetainedStatementCut(a, &cold, 91, 0, drain, broken));
                        @memcpy(damaged_lineage[0..32], cut.edges[0..32]);
                    }
                    for ([_]usize{ 0, 32, 64, 112 }) |offset| {
                        damaged_lineage[offset] ^= 1;
                        try std.testing.expectError(error.InvalidTimelineOwner, requireRetainedStatementCut(a, &source, 91, 31, drain, broken));
                        damaged_lineage[offset] ^= 1;
                    }
                    const Native = struct {
                        store: *docstore.DocStore,
                        binding: receipts.visibility.Binding,
                        group: u64 = 91,
                        table: []const u8,
                        active_bounds: [32]u8,
                        observed_position: ?receipts.OrderedApplyReceipt = null,

                        pub fn replayHead(self: @This(), lineage: [16]u8, expected_bounds: [32]u8) !?receipts.visibility.Progress {
                            if (!std.meta.eql(expected_bounds, self.active_bounds)) return error.InvalidTimelineOwner;
                            var tx = try self.store.beginReadTxn();
                            defer tx.abort();
                            const effective = receipts.visibility.Owner{ .lineage = lineage, .incarnation = self.binding.domain() orelse return error.InvalidTimelineOwner };
                            const marker = try receipts.readOrderedApplyReceiptTxn(&tx) orelse return null;
                            try receipts.visibility.verifyHead(&tx, effective, marker);
                            var progress = try receipts.visibility.Progress.load(&tx, effective);
                            if (self.observed_position) |override| progress.position = override;
                            return progress;
                        }

                        pub fn applyOrderedTimelineBaseline(_: @This(), _: receipts.visibility.Entry, _: @FieldType(receipts.visibility.Progress, "closed"), _: [32]u8) !receipts.visibility.InstalledBaseline {
                            return error.UnexpectedInitialInstall;
                        }
                        pub fn applyOrderedTimelineSuccessor(self: @This(), entry: receipts.visibility.Entry, range_bounds: [32]u8, parents: []const receipts.visibility.Progress, receiver: receipts.visibility.Receiver) !receipts.visibility.InstalledBaseline {
                            {
                                var tx = try self.store.beginWriteTxn();
                                errdefer tx.abort();
                                _ = try receipts.stageSuccessor(&tx, entry, range_bounds, parents, receiver);
                                try tx.commit();
                            }
                            return self.verifyOrderedTimelineSuccessor(entry, range_bounds, parents, receiver);
                        }
                        pub fn verifyOrderedTimelineSuccessor(self: @This(), entry: receipts.visibility.Entry, range_bounds: [32]u8, parents: []const receipts.visibility.Progress, receiver: receipts.visibility.Receiver) !receipts.visibility.InstalledBaseline {
                            const marker = try receipts.visibility.successorRecord(entry, range_bounds, parents, receiver);
                            var tx = try self.store.beginReadTxn();
                            defer tx.abort();
                            try receipts.visibility.verifyInstall(&tx, entry, try receipts.visibility.successorFloor(entry.owner, parents), &marker);
                            return .{ .binding = self.binding, .progress = try receipts.visibility.Progress.load(&tx, entry.owner) };
                        }
                    };
                    var native_check = Native{ .store = &checkpoint, .binding = mounted, .table = successor_route.table, .active_bounds = historical.seal.bounds };
                    const claim: @import("../../storage/data_raft_projection_wire.zig").StatementPredecessor = .{
                        .current_route = cut.route[0..32].*,
                        .frozen_term = historical.frozen.term,
                        .frozen_index = historical.frozen.index,
                        .raw_term = historical.raw_head.term,
                        .raw_index = historical.raw_head.index,
                        .plan = historical.seal.plan,
                        .bounds = historical.seal.bounds,
                        .copy = historical.seal.copy,
                    };
                    try installed_route.value.requireNativeCoverage(native_check, claim);
                    var other_owner = native_check;
                    other_owner.binding.namespace.range_id += 1;
                    try std.testing.expectError(error.InvalidTimelineOwner, installed_route.value.requireNativeCoverage(other_owner, claim));
                    var stale_claim = claim;
                    stale_claim.frozen_index -= 1;
                    try std.testing.expectError(error.InvalidTimelineBaseline, installed_route.value.requireNativeCoverage(native_check, stale_claim));
                    stale_claim = claim;
                    stale_claim.copy[0] ^= 1;
                    try std.testing.expectError(error.InvalidTimelineBaseline, installed_route.value.requireNativeCoverage(native_check, stale_claim));
                    try std.testing.expectError(error.InvalidTimelineBaseline, activation.Split.Installed.recover(a, &prepared, prepared.next.ranges[0], proof, key.pin(), 0, &installed_route.value, native_check, &key));
                    try std.testing.expectEqualDeep(accepted, try handoff.applyReplica(a, prepared.next.ranges[0].placement, native_check));
                    try std.testing.expectError(error.InvalidTimelineOwner, installed_route.value.requireNativeCoverage(native_check, claim));
                    native_check.active_bounds = installed_route.value.bounds;
                    try installed_route.value.requireNativeCoverage(native_check, claim);
                    // The mounted prefix can trail the durable raw projection
                    // after a crash. It cannot overtake or contradict it.
                    var ahead = claim;
                    ahead.raw_index += 2;
                    var recovered_check = native_check;
                    recovered_check.observed_position = .{ .term = ahead.raw_term, .index = ahead.raw_index - 1 };
                    try installed_route.value.requireNativeCoverage(recovered_check, ahead);
                    recovered_check.observed_position = .{ .term = ahead.raw_term + 1, .index = ahead.raw_index };
                    try std.testing.expectError(error.InvalidTimelinePosition, installed_route.value.requireNativeCoverage(recovered_check, ahead));
                    recovered_check.observed_position = .{ .term = ahead.raw_term, .index = ahead.raw_index + 1 };
                    try std.testing.expectError(error.InvalidTimelinePosition, installed_route.value.requireNativeCoverage(recovered_check, ahead));
                    const confirmed = try activation.Split.Installed.recover(a, &prepared, prepared.next.ranges[0], proof, key.pin(), 0, &installed_route.value, native_check, &key);
                    try std.testing.expectEqualDeep(installed_left, confirmed);
                }
                var altered_ack = installed_left;
                altered_ack.ack.index += 1;
                try std.testing.expectError(error.InvalidTimelineBaseline, altered_ack.verify(&prepared, 0, proof, key.pin(), 0, key.pin()));
                var later = accepted;
                later.progress.position.index += 1;
                try std.testing.expectError(error.InvalidTimelineBaseline, activation.Split.Installed.sign(&prepared, prepared.next.ranges[0], left, later, &key));
                try std.testing.expectError(error.InvalidTimelineBaseline, installed_left.ack.verify(try prepared.next.digest(a), prepared.next.ranges[0], key.pin()));
                try std.testing.expectError(error.InvalidTimelinePosition, successor(&prepared, destination, proof, key.pin(), 0, 2, .{ .term = 1, .index = 2 }));
                const right = try successor(&prepared, destination, proof, key.pin(), 0, 1, .{ .term = 1, .index = 2 });
                try std.testing.expectEqualDeep(point, right.parent);
                try std.testing.expectEqual(1, right.entry.predecessor);
                {
                    // A destination checkpoint is a real ordered write. Its
                    // receipt survives independently of the raw copy.
                    const path = try std.fmt.allocPrintSentinel(a, ".zig-cache/tmp/{s}/daughter-receipt", .{target_tmp.sub_path}, 0);
                    defer a.free(path);
                    var daughter = try docstore.DocStore.open(a, path.ptr, .{});
                    defer daughter.close();
                    var marker: [receipts.ordered_apply_receipt_value_len]u8 = undefined;
                    try daughter.putBatch(&.{receipts.orderedApplyReceiptWrite(.{ .term = 1, .index = 1 }, &marker)}, &.{});
                    var write = try daughter.beginWriteTxn();
                    defer write.abort();
                    var skipped = right.entry;
                    skipped.predecessor = 0;
                    try std.testing.expectError(error.InvalidTimelinePosition, receipts.stageSuccessor(&write, skipped, right.bounds, &.{right.parent}, right.receiver));
                    try std.testing.expectEqual(receipts.OrderedApplyDisposition.apply, try receipts.stageSuccessor(&write, right.entry, right.bounds, &.{right.parent}, right.receiver));
                    try std.testing.expectEqual(receipts.OrderedApplyDisposition.already_applied, try receipts.stageSuccessor(&write, right.entry, right.bounds, &.{right.parent}, right.receiver));
                }
                try std.testing.expectEqual(92, right.receiver.split_destination.marker.destination_group_id);
                try std.testing.expectEqualDeep(point.owner.lineage, right.entry.owner.lineage);
                try std.testing.expect(!std.meta.eql(point.owner.incarnation, right.entry.owner.incarnation));
                try std.testing.expectError(error.InvalidTimelinePosition, successor(&prepared, prepared.next.ranges[0], proof, key.pin(), 0, 0, .{ .term = 1, .index = 2 }));
                var follower = prepared.next.ranges[0];
                follower.placement.replica += 1;
                follower.placement.node += 1;
                follower.placement.store += 1;
                follower.placement.root += 1;
                try std.testing.expectError(error.InvalidTimelineOwner, successor(&prepared, follower, proof, key.pin(), 0, 0, .{ .term = 3, .index = 32 }));
                var cloned_child = destination;
                cloned_child.placement = follower.placement;
                cloned_child.primary_root = intent.ranges[0].primary_root;
                try std.testing.expectError(error.InvalidTimelineOwner, successor(&prepared, cloned_child, proof, key.pin(), 0, 0, .{ .term = 1, .index = 2 }));
                follower.primary_root += 10;
                const replica = try successor(&prepared, follower, proof, key.pin(), 0, 0, .{ .term = 3, .index = 32 });
                try std.testing.expectEqualDeep(replica.entry.owner, replica.parent.owner);
                try std.testing.expect(!std.meta.eql(replica.parent.owner, point.owner));
                var translated = point;
                translated.owner = replica.entry.owner;
                try std.testing.expectEqualDeep(translated, replica.parent);
                try Frozen.verifyCover(&prepared, 0, &.{proof}, &.{key.pin()});
                try std.testing.expectError(error.InvalidTableTransitionFence, Frozen.verifyCover(&prepared, 0, &.{}, &.{}));
                try std.testing.expectError(error.InvalidTableTransitionFence, Frozen.verifyCover(&retry, 0, &.{proof}, &.{key.pin()}));
                try std.testing.expectError(error.InvalidTableTransitionFence, Frozen.verifyCover(&prepared, 1, &.{proof}, &.{key.pin()}));
                var changed = proof;
                changed.progress.position.index += 1;
                try std.testing.expectError(error.InvalidTimelineOwner, Frozen.verifyCover(&prepared, 0, &.{changed}, &.{key.pin()}));
                try std.testing.expectError(error.InvalidTimelineOwner, Frozen.sign(&prepared, 0, intent.ranges[0].placement, changed.progress, head, 0, &key));
            }
            {
                // A new merge can freeze the retained owner after a split.
                // Its old terminal and ACK are not an active split journal.
                const position = StatementPosition{ .term = 3, .index = 33 };
                const retained = prepared.next.ranges[0].bounds;
                const merge_seal = statement_visibility.SourceSeal{
                    .plan = @splat(7),
                    .bounds = retained,
                    .copy = try statement_visibility.SourceSeal.mergeCopy(7002, 2, 92, 91, destination.bounds, retained, bounds, 24, @splat(4)),
                };
                var frozen_writes: std.ArrayListUnmanaged(docstore.OwnedKVPair) = .empty;
                defer freeOwnedWrites(a, &frozen_writes);
                try stageStatementHead(a, 91, position, merge_seal, &frozen_writes);
                try putOwnedBatch(&projection, a, frozen_writes.items, &.{});
                var image: std.Io.Writer.Allocating = .init(a);
                defer image.deinit();
                {
                    var tx = try projection.beginReadTxn();
                    defer tx.abort();
                    try writeNativeSnapshotPrefixTxn(&tx, a, 91, &image.writer, 1, null, null);
                    try image.writer.writeAll("x");
                }
                const snapshot_merge = try GroupStateSnapshotStream.init(image.written());
                try validateGroupStateSnapshotStream(a, 91, snapshot_merge);
                var shortened = snapshot_merge;
                shortened.byte_range.end = "doc:l";
                try std.testing.expectError(error.InvalidGroupStateSnapshot, validateGroupStateSnapshotStream(a, 91, shortened));
                const path = try std.fmt.allocPrintSentinel(a, ".zig-cache/tmp/{s}/merge-projection", .{target_tmp.sub_path}, 0);
                defer a.free(path);
                {
                    var restored = try docstore.DocStore.open(a, path.ptr, .{});
                    defer restored.close();
                    try std.testing.expectError(error.InvalidTimelinePosition, installNativeSnapshotStreamIntoEmptyStore(&restored, a, 91, snapshot_merge, &checkpoint, &.{}));
                    {
                        var tx = try checkpoint.beginWriteTxn();
                        errdefer tx.abort();
                        _ = try receipts.stageSeal(&tx, .{ .owner = owner, .term = position.term, .index = position.index, .predecessor = 32 }, 3, .freeze, merge_seal);
                        try tx.commit();
                    }
                    try installNativeSnapshotStreamIntoEmptyStore(&restored, a, 91, snapshot_merge, &checkpoint, &.{});
                }
                var reopened = try docstore.DocStore.open(a, path.ptr, .{});
                defer reopened.close();
                var read = try reopened.beginReadTxn();
                defer read.abort();
                const restored_head = try statementHeadTxn(&read, 91);
                try std.testing.expectEqualDeep(position, restored_head.position);
                try std.testing.expectEqualDeep(merge_seal, restored_head.seal.?);
            }
            const rows = try groupState(&projection, a, 91);
            defer freeGroupStateEntries(a, rows);
            try std.testing.expectEqual(0, rows.len);
            const routed = try currentRange(&projection, a, 91);
            defer range_state.freeRange(a, routed);
            try std.testing.expectEqualStrings("doc:m", routed.end);
        }
        try inspect(&frozen, a);
        const seq = try groupSplitDeltaSeqKeyAlloc(a, 91);
        defer a.free(seq);
        var next: [8]u8 = undefined;
        std.mem.writeInt(u64, &next, 43, .little);
        try frozen.put(seq, &next);
        try std.testing.expectError(error.InvalidGroupStateSnapshot, inspect(&frozen, a));
        try frozen.put(seq, &@as([8]u8, @splat(0)));
        const ack_key = try groupSplitAcknowledgementKeyAlloc(a, 91);
        defer a.free(ack_key);
        try frozen.delete(ack_key);
        try std.testing.expectError(error.InvalidGroupStateSnapshot, inspect(&frozen, a));
    }
    try @import("apply_store.zig").checkStatementSuffix(&target, snapshot, &primary, &recovered.value, intent);
}

test "shard state snapshot suppresses only the rejected statement delta across reopen" {
    const a = std.testing.allocator;
    var temp = std.testing.tmpDir(.{});
    defer temp.cleanup();
    const path = try std.fmt.allocPrintSentinel(a, ".zig-cache/tmp/{s}/rejected", .{temp.sub_path}, 0);
    defer a.free(path);
    const proof = "proof";
    const key = try groupSplitDeltaKeyAlloc(a, 91, 38);
    defer a.free(key);
    const later = try groupSplitDeltaKeyAlloc(a, 91, 39);
    defer a.free(later);
    const rows = try shard_mod.encodeSplitDeltaAlloc(a, 0, &.{.{ .key = "doc:t", .value = "row" }}, &.{"doc:v"});
    defer a.free(rows);
    {
        var store = try docstore.DocStore.open(a, path.ptr, .{});
        defer store.close();
        try store.putBatch(&.{
            .{ .key = key, .value = rows },
            .{ .key = later, .value = rows },
            .{ .key = proof, .value = "trusted" },
        }, &.{});
        try rejectProjectedStatementRows(&store, a, 91, 38, proof);
    }
    var restored = try docstore.DocStore.open(a, path.ptr, .{});
    defer restored.close();
    try std.testing.expectError(error.NotFound, restored.get(a, proof));
    try rejectProjectedStatementRows(&restored, a, 91, 38, proof);
    try rejectProjectedStatementRows(&restored, a, 91, 37, proof);
    const deltas = try listDeltasAfter(&restored, a, 91, 0);
    defer {
        for (deltas) |*delta| shard_mod.freeDelta(a, delta);
        a.free(deltas);
    }
    try std.testing.expectEqual(2, deltas.len);
    try std.testing.expectEqual(38, deltas[0].sequence);
    try std.testing.expectEqual(0, deltas[0].writes.len + deltas[0].deletes.len);
    try std.testing.expectEqual(39, deltas[1].sequence);
    try std.testing.expectEqualStrings("row", deltas[1].writes[0].value);
    try std.testing.expectEqualStrings("doc:v", deltas[1].deletes[0]);
    try restored.put(proof, "repaired");
    try rejectProjectedStatementRows(&restored, a, 91, 40, proof);
    try std.testing.expectError(error.NotFound, restored.get(a, proof));
}

test "shard state snapshot validates large split delta controls without allocating" {
    const a = std.testing.allocator;
    const key = try groupSplitDeltaKeyAlloc(a, 91, 7);
    defer a.free(key);
    const value = try a.alloc(u8, 256 * 1024);
    defer a.free(value);
    @memset(value, 'x');
    const encoded = try shard_mod.encodeSplitDeltaAlloc(a, 123, &.{.{ .key = "row", .value = value }}, &.{"removed"});
    defer a.free(encoded);
    var empty = std.heap.FixedBufferAllocator.init(&.{});
    try validateGroupControlEntry(empty.allocator(), 91, .{ .key = key, .value = encoded });
    try std.testing.expectError(error.InvalidGroupStateSnapshot, validateGroupControlEntry(empty.allocator(), 91, .{
        .key = key,
        .value = encoded[0 .. encoded.len - 1],
    }));
}

test "shard state snapshot round trips split control state" {
    {
        var active = AppliedSplitState{ .phase = .splitting, .transition_id = 1, .attempt_epoch = 2, .split_key = "m", .new_shard_id = 92, .original_range_end = "z" };
        const left = AppliedDataRange{ .start = "a", .end = "m" };
        const full = AppliedDataRange{ .start = "a", .end = "z" };
        try std.testing.expectEqualDeep(full, try snapshotDocumentRange(91, left, active));
        try std.testing.expectError(error.InvalidGroupStateSnapshot, snapshotDocumentRange(92, left, active));
        try std.testing.expectError(error.InvalidGroupStateSnapshot, snapshotDocumentRange(91, full, active));
        active.split_key = "q";
        try std.testing.expectError(error.InvalidGroupStateSnapshot, snapshotDocumentRange(91, left, active));
        active.phase = .prepare;
        try std.testing.expectEqualDeep(full, try snapshotDocumentRange(91, full, active));
        try std.testing.expectError(error.InvalidGroupStateSnapshot, snapshotDocumentRange(91, left, active));
        active.split_key = "z";
        try std.testing.expectError(error.InvalidGroupStateSnapshot, snapshotDocumentRange(91, full, active));
    }
    var source_tmp = std.testing.tmpDir(.{});
    defer source_tmp.cleanup();
    const source_path = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/snapshot-source", .{source_tmp.sub_path});
    defer std.testing.allocator.free(source_path);
    const source_path_z = try std.testing.allocator.dupeSentinel(u8, source_path, 0);
    defer std.testing.allocator.free(source_path_z);
    var source = try docstore.DocStore.open(std.testing.allocator, source_path_z.ptr, .{});
    defer source.close();
    try replaceGroupSnapshot(&source, std.testing.allocator, 91, .{ .start = "doc:a", .end = "doc:z" }, &.{});

    var writes = std.ArrayListUnmanaged(docstore.OwnedKVPair).empty;
    defer freeOwnedWrites(std.testing.allocator, &writes);
    var deletes = std.ArrayListUnmanaged([]u8).empty;
    defer {
        for (deletes.items) |key| std.testing.allocator.free(key);
        deletes.deinit(std.testing.allocator);
    }
    const prepare_start = [_]DataOperation{
        .{ .prepare_split = .{ .transition_id = 7001, .attempt_epoch = 1, .new_shard_id = 92, .split_key = @constCast("doc:m") } },
        .{ .start_split = .{ .transition_id = 7001, .attempt_epoch = 1, .new_shard_id = 92, .split_key = @constCast("doc:m") } },
        .{ .acknowledge_split = .{ .transition_id = 7001, .attempt_epoch = 1, .destination_group_id = 92, .delta_sequence = 0 } },
    };
    try appendOperationEffects(&source, std.testing.allocator, 91, &prepare_start, &writes, &deletes);
    try putOwnedBatch(&source, std.testing.allocator, writes.items, deletes.items);
    freeOwnedWrites(std.testing.allocator, &writes);
    writes = .empty;
    for (deletes.items) |key| std.testing.allocator.free(key);
    deletes.clearRetainingCapacity();

    const split_write = [_]DataOperation{
        .{ .put = .{ .key = @constCast("doc:t"), .value = @constCast("right-1") } },
    };
    try appendOperationEffects(&source, std.testing.allocator, 91, &split_write, &writes, &deletes);
    try putOwnedBatch(&source, std.testing.allocator, writes.items, deletes.items);
    freeOwnedWrites(std.testing.allocator, &writes);
    writes = .empty;
    for (deletes.items) |key| std.testing.allocator.free(key);
    deletes.clearRetainingCapacity();
    try std.testing.expectEqual(@as(u64, 1), try currentSplitDeltaSequence(&source, std.testing.allocator, 91));

    const active_snapshot = try buildSnapshot(&source, std.testing.allocator, 91);
    defer std.testing.allocator.free(active_snapshot);
    var decoded = try decodeGroupStateSnapshotAlloc(std.testing.allocator, active_snapshot);
    defer decoded.deinit(std.testing.allocator);
    try std.testing.expectEqualStrings("doc:m", decoded.byte_range.end);
    try std.testing.expect(decoded.controls.len >= 3);
    const canonical = try encodeGroupStateSnapshot(std.testing.allocator, decoded.byte_range, decoded.entries, decoded.controls);
    defer std.testing.allocator.free(canonical);
    try std.testing.expectEqualSlices(u8, canonical, active_snapshot);

    var target_tmp = std.testing.tmpDir(.{});
    defer target_tmp.cleanup();
    const target_path = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/snapshot-target", .{target_tmp.sub_path});
    defer std.testing.allocator.free(target_path);
    const target_path_z = try std.testing.allocator.dupeSentinel(u8, target_path, 0);
    defer std.testing.allocator.free(target_path_z);
    var target = try docstore.DocStore.open(std.testing.allocator, target_path_z.ptr, .{});
    defer target.close();
    try installSnapshot(&target, std.testing.allocator, 91, active_snapshot);
    const active = (try currentSplitState(&target, std.testing.allocator, 91)) orelse return error.MissingSplitState;
    defer freeSplitState(std.testing.allocator, active);
    try std.testing.expectEqual(@as(u64, 1), active.attempt_epoch);
    const ack = (try currentSplitAcknowledgement(&target, std.testing.allocator, 91)) orelse return error.MissingSplitAcknowledgement;
    try std.testing.expectEqual(@as(u64, 1), ack.attempt_epoch);
    const restored_deltas = try listDeltasAfter(&target, std.testing.allocator, 91, 0);
    defer shard_mod.freeDeltas(std.testing.allocator, restored_deltas);
    try std.testing.expectEqual(@as(usize, 1), restored_deltas.len);

    const rollback = [_]DataOperation{
        .{ .rollback_split = .{ .transition_id = 7001, .attempt_epoch = 1, .new_shard_id = 92, .split_key = @constCast("doc:m") } },
    };
    try appendOperationEffects(&source, std.testing.allocator, 91, &rollback, &writes, &deletes);
    try putOwnedBatch(&source, std.testing.allocator, writes.items, deletes.items);
    freeOwnedWrites(std.testing.allocator, &writes);
    writes = .empty;
    for (deletes.items) |key| std.testing.allocator.free(key);
    deletes.clearRetainingCapacity();

    const terminal_snapshot = try buildSnapshot(&source, std.testing.allocator, 91);
    defer std.testing.allocator.free(terminal_snapshot);
    try installSnapshot(&target, std.testing.allocator, 91, terminal_snapshot);
    try std.testing.expect((try currentSplitState(&target, std.testing.allocator, 91)) == null);
    try std.testing.expect((try currentSplitAcknowledgement(&target, std.testing.allocator, 91)) == null);
    const terminal = (try currentSplitTerminal(&target, std.testing.allocator, 91)) orelse return error.MissingSplitTerminal;
    defer freeSplitTerminal(std.testing.allocator, terminal);
    try std.testing.expectEqual(@as(u64, 1), terminal.attempt_epoch);
    try std.testing.expectEqual(SplitTerminalOutcome.rolled_back, terminal.outcome);
}

test "shard state snapshot rejects duplicate and out-of-range documents" {
    var duplicate_entries = [_]AppliedDataKV{
        .{ .key = "doc:b", .value = "one" },
        .{ .key = "doc:b", .value = "two" },
    };
    try std.testing.expectError(error.InvalidGroupStateSnapshot, validateGroupStateSnapshot(
        std.testing.allocator,
        91,
        .{
            .byte_range = .{ .start = "doc:a", .end = "doc:m" },
            .entries = &duplicate_entries,
            .controls = &.{},
        },
    ));

    const encoded = try encodeGroupStateSnapshot(
        std.testing.allocator,
        .{ .start = "doc:a", .end = "doc:m" },
        &duplicate_entries,
        &.{},
    );
    defer std.testing.allocator.free(encoded);
    try std.testing.expectError(
        error.InvalidGroupStateSnapshot,
        GroupStateSnapshotStream.init(encoded),
    );

    var out_of_range_entries = [_]AppliedDataKV{
        .{ .key = "doc:z", .value = "outside" },
    };
    try std.testing.expectError(error.InvalidGroupStateSnapshot, validateGroupStateSnapshot(
        std.testing.allocator,
        91,
        .{
            .byte_range = .{ .start = "doc:a", .end = "doc:m" },
            .entries = &out_of_range_entries,
            .controls = &.{},
        },
    ));
    const encoded_out_of_range = try encodeGroupStateSnapshot(
        std.testing.allocator,
        .{ .start = "doc:a", .end = "doc:m" },
        &out_of_range_entries,
        &.{},
    );
    defer std.testing.allocator.free(encoded_out_of_range);
    const streamed_out_of_range = try GroupStateSnapshotStream.init(encoded_out_of_range);
    try std.testing.expectError(
        error.InvalidGroupStateSnapshot,
        validateGroupStateSnapshotStream(std.testing.allocator, 91, streamed_out_of_range),
    );
}

test "shard state store finalize split reclaims right-hand document range" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const path = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/shard-state-finalize", .{tmp.sub_path});
    defer std.testing.allocator.free(path);
    const path_z = try std.testing.allocator.dupeSentinel(u8, path, 0);
    defer std.testing.allocator.free(path_z);

    var store = try docstore.DocStore.open(std.testing.allocator, path_z.ptr, .{});
    defer store.close();

    var writes = std.ArrayListUnmanaged(docstore.OwnedKVPair).empty;
    defer freeOwnedWrites(std.testing.allocator, &writes);
    var deletes = std.ArrayListUnmanaged([]u8).empty;
    defer {
        for (deletes.items) |key| std.testing.allocator.free(key);
        deletes.deinit(std.testing.allocator);
    }

    const initial_ops = [_]DataOperation{
        .{ .set_range = .{ .start = @constCast("doc:a"), .end = @constCast("doc:z") } },
        .{ .put = .{ .key = @constCast("doc:c"), .value = @constCast("left") } },
        .{ .put = .{ .key = @constCast("doc:t"), .value = @constCast("right") } },
    };
    try appendOperationEffects(&store, std.testing.allocator, 31, &initial_ops, &writes, &deletes);
    try putOwnedBatch(&store, std.testing.allocator, writes.items, deletes.items);
    freeOwnedWrites(std.testing.allocator, &writes);
    writes = .empty;
    for (deletes.items) |key| std.testing.allocator.free(key);
    deletes.clearRetainingCapacity();

    const split_ops = [_]DataOperation{
        .{ .prepare_split = .{ .transition_id = 76, .attempt_epoch = 1, .new_shard_id = 77, .split_key = @constCast("doc:m") } },
        .{ .start_split = .{ .transition_id = 76, .attempt_epoch = 1, .new_shard_id = 77, .split_key = @constCast("doc:m") } },
        .{ .acknowledge_split = .{ .transition_id = 76, .attempt_epoch = 1, .destination_group_id = 77, .delta_sequence = 0 } },
        .{ .finalize_split = .{ .transition_id = 76, .attempt_epoch = 1, .new_shard_id = 77, .split_key = @constCast("doc:m") } },
        .{ .prepare_split = .{ .transition_id = 76, .attempt_epoch = 1, .new_shard_id = 77, .split_key = @constCast("doc:m") } },
    };
    try appendOperationEffects(&store, std.testing.allocator, 31, &split_ops, &writes, &deletes);
    try putOwnedBatch(&store, std.testing.allocator, writes.items, deletes.items);

    const state = try groupState(&store, std.testing.allocator, 31);
    defer {
        for (state) |entry| {
            std.testing.allocator.free(entry.key);
            std.testing.allocator.free(entry.value);
        }
        std.testing.allocator.free(state);
    }
    try std.testing.expectEqual(@as(usize, 1), state.len);
    try std.testing.expectEqualStrings("doc:c", state[0].key);
    try std.testing.expectEqualStrings("left", state[0].value);
    try std.testing.expect((try currentSplitState(&store, std.testing.allocator, 31)) == null);
    const finalized = (try currentSplitTerminal(&store, std.testing.allocator, 31)) orelse
        return error.MissingSplitTerminal;
    defer freeSplitTerminal(std.testing.allocator, finalized);
    try std.testing.expect(try currentSplitAcknowledgement(&store, std.testing.allocator, 31) != null);
    freeOwnedWrites(std.testing.allocator, &writes);
    writes = .empty;
    for (deletes.items) |key| std.testing.allocator.free(key);
    deletes.clearRetainingCapacity();
    const cancel = SplitTransition{ .transition_id = 78, .attempt_epoch = 2, .new_shard_id = 79, .split_key = @constCast("doc:f"), .allow_unprepared = true, .statement_cancel = true };
    try appendOperationEffects(&store, std.testing.allocator, 31, &.{ .{ .rollback_split = cancel }, .{ .rollback_split = cancel }, .{ .prepare_split = cancel } }, &writes, &deletes);
    try putOwnedBatch(&store, std.testing.allocator, writes.items, deletes.items);
    try std.testing.expect(try currentSplitAcknowledgement(&store, std.testing.allocator, 31) == null);
    const encoded = try buildSnapshot(&store, std.testing.allocator, 31);
    defer std.testing.allocator.free(encoded);
    try installSnapshot(&store, std.testing.allocator, 31, encoded);
    try std.testing.expect(try currentSplitState(&store, std.testing.allocator, 31) == null);
    const cancelled = (try currentSplitTerminal(&store, std.testing.allocator, 31)).?;
    defer freeSplitTerminal(std.testing.allocator, cancelled);
    try std.testing.expectEqual(SplitTerminalOutcome.rolled_back, cancelled.outcome);
    try std.testing.expectEqual(cancel.attempt_epoch, cancelled.attempt_epoch);
    try std.testing.expectEqual(SplitTerminalOutcome.finalized, finalized.outcome);
}

test "shard state store indexed document effects preserve ordered replacement and ownership" {
    const a = std.testing.allocator;
    var writes: [2]std.ArrayListUnmanaged(docstore.OwnedKVPair) = .{ .empty, .empty };
    var deletes: [2]std.ArrayListUnmanaged([]u8) = .{ .empty, .empty };
    defer for (&writes, &deletes) |*w, *d| {
        freeOwnedWrites(a, w);
        for (d.items) |key| a.free(key);
        d.deinit(a);
    };
    for (&writes, &deletes, 0..) |*w, *d, implementation| {
        var rows: DocumentEffects = .{ .alloc = a, .writes = w, .deletes = d };
        defer rows.index.deinit(a);
        for (0..7) |round| {
            rows.invalidate();
            rows.scan_only = implementation == 0;
            for (0..97) |i| {
                const ordinal: u8 = @intCast((i * 17 + round) % 97);
                const key = try a.dupe(u8, &.{ 0, 0xff, ordinal });
                try rows.stage(key, if ((ordinal + round) % 3 == 0) null else &.{@intCast(round)});
            }
            if (implementation == 1) try std.testing.expectEqual(97, rows.index.count());
        }
        // A pre-existing duplicate must be removed even when it occurs
        // across the two lists.
        rows.invalidate();
        const duplicate = w.items[0].key;
        try d.append(a, try a.dupe(u8, duplicate));
        try rows.stage(try a.dupe(u8, duplicate), null);
        try std.testing.expect(rows.scan_only);
        try std.testing.expectEqual(97, w.items.len + d.items.len);
    }
    try std.testing.expectEqualDeep(writes[0].items, writes[1].items);
    try std.testing.expectEqualDeep(deletes[0].items, deletes[1].items);
}

test "shard state store indexed document effects clean up partial split staging" {
    const Runner = struct {
        fn run(a: std.mem.Allocator) !void {
            var writes: std.ArrayListUnmanaged(docstore.OwnedKVPair) = .empty;
            defer freeOwnedWrites(a, &writes);
            var deletes: std.ArrayListUnmanaged([]u8) = .empty;
            defer {
                for (deletes.items) |key| a.free(key);
                deletes.deinit(a);
            }
            var rows: DocumentEffects = .{ .alloc = a, .writes = &writes, .deletes = &deletes };
            defer rows.index.deinit(a);
            for (0..DocumentEffects.scan_limit + 8) |i| {
                const key = try a.dupe(u8, &.{@intCast(i)});
                try rows.stage(key, if (i % 2 == 0) null else "value");
            }
            try rows.stage(try a.dupe(u8, &.{1}), null);
            try rows.stage(try a.dupe(u8, &.{0}), "changed");
        }
    };
    try std.testing.checkAllAllocationFailures(std.testing.allocator, Runner.run, .{});
}

test "shard state store records and replays split deltas" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const src_path = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/shard-state-deltas-src", .{tmp.sub_path});
    defer std.testing.allocator.free(src_path);
    const src_path_z = try std.testing.allocator.dupeSentinel(u8, src_path, 0);
    defer std.testing.allocator.free(src_path_z);
    var src = try docstore.DocStore.open(std.testing.allocator, src_path_z.ptr, .{});
    defer src.close();

    const dst_path = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/shard-state-deltas-dst", .{tmp.sub_path});
    defer std.testing.allocator.free(dst_path);
    const dst_path_z = try std.testing.allocator.dupeSentinel(u8, dst_path, 0);
    defer std.testing.allocator.free(dst_path_z);
    var dst = try docstore.DocStore.open(std.testing.allocator, dst_path_z.ptr, .{});
    defer dst.close();

    var writes = std.ArrayListUnmanaged(docstore.OwnedKVPair).empty;
    defer freeOwnedWrites(std.testing.allocator, &writes);
    var deletes = std.ArrayListUnmanaged([]u8).empty;
    defer {
        for (deletes.items) |key| std.testing.allocator.free(key);
        deletes.deinit(std.testing.allocator);
    }

    const setup_ops = [_]DataOperation{
        .{ .set_range = .{ .start = @constCast("doc:a"), .end = @constCast("doc:z") } },
        .{ .prepare_split = .{ .transition_id = 87, .attempt_epoch = 1, .new_shard_id = 88, .split_key = @constCast("doc:m") } },
        .{ .start_split = .{ .transition_id = 87, .attempt_epoch = 1, .new_shard_id = 88, .split_key = @constCast("doc:m") } },
    };
    try appendOperationEffects(&src, std.testing.allocator, 41, &setup_ops, &writes, &deletes);
    try putOwnedBatch(&src, std.testing.allocator, writes.items, deletes.items);
    freeOwnedWrites(std.testing.allocator, &writes);
    writes = .empty;
    for (deletes.items) |key| std.testing.allocator.free(key);
    deletes.clearRetainingCapacity();

    const delta_ops = [_]DataOperation{
        .{ .put = .{ .key = @constCast("doc:b"), .value = @constCast("left-1") } },
        .{ .delete = @constCast("doc:b") },
        .{ .put = .{ .key = @constCast("doc:c"), .value = @constCast("left-2") } },
    };
    try appendOperationEffects(&src, std.testing.allocator, 41, &delta_ops, &writes, &deletes);
    try putOwnedBatch(&src, std.testing.allocator, writes.items, deletes.items);
    freeOwnedWrites(std.testing.allocator, &writes);
    writes = .empty;
    for (deletes.items) |key| std.testing.allocator.free(key);
    deletes.clearRetainingCapacity();

    try std.testing.expectEqual(@as(u64, 1), try currentSplitDeltaSequence(&src, std.testing.allocator, 41));

    const deltas = try listDeltasAfter(&src, std.testing.allocator, 41, 0);
    defer shard_mod.freeDeltas(std.testing.allocator, deltas);
    try std.testing.expectEqual(@as(usize, 1), deltas.len);
    try std.testing.expectEqual(@as(usize, 1), deltas[0].writes.len);
    try std.testing.expectEqual(@as(usize, 1), deltas[0].deletes.len);

    try applyDeltas(&dst, std.testing.allocator, 41, deltas);

    const copied_state = try groupState(&dst, std.testing.allocator, 41);
    defer {
        for (copied_state) |entry| {
            std.testing.allocator.free(entry.key);
            std.testing.allocator.free(entry.value);
        }
        std.testing.allocator.free(copied_state);
    }
    try std.testing.expectEqual(@as(usize, 1), copied_state.len);
    try std.testing.expectEqualStrings("doc:c", copied_state[0].key);
    try std.testing.expectEqualStrings("left-2", copied_state[0].value);

    // A flush consumes one delta but leaves the raw overlay live. Reuse
    // every key in a different role after the boundary.
    var keys: [48][6]u8 = undefined;
    var bulk: [keys.len * 2 + 2]DataOperation = undefined;
    for (&keys, 0..) |*key, i| {
        key.* = "doc:d0".*;
        key[5] = @intCast(i);
        bulk[i] = .{ .put = .{ .key = key, .value = @constCast("first") } };
        bulk[keys.len + 1 + i] = .{ .delete = key };
    }
    bulk[keys.len] = .{ .flush_split_delta = 2 };
    bulk[bulk.len - 1] = .{ .flush_split_delta = 3 };
    try appendOperationEffects(&src, std.testing.allocator, 41, &bulk, &writes, &deletes);
    try putOwnedBatch(&src, std.testing.allocator, writes.items, deletes.items);
    const page = try listDeltasAfter(&src, std.testing.allocator, 41, 1);
    defer shard_mod.freeDeltas(std.testing.allocator, page);
    try std.testing.expectEqual(2, page.len);
    try std.testing.expectEqual(keys.len, page[0].writes.len);
    try std.testing.expectEqual(0, page[0].deletes.len);
    try std.testing.expectEqual(0, page[1].writes.len);
    try std.testing.expectEqual(keys.len, page[1].deletes.len);
    for (page[0].writes, page[1].deletes) |write, key|
        try std.testing.expectEqualStrings(write.key, key);
}

test "shard state store captures right-hand split handoff and filters delta catch-up" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const src_path = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/shard-state-handoff-src", .{tmp.sub_path});
    defer std.testing.allocator.free(src_path);
    const src_path_z = try std.testing.allocator.dupeSentinel(u8, src_path, 0);
    defer std.testing.allocator.free(src_path_z);
    var src = try docstore.DocStore.open(std.testing.allocator, src_path_z.ptr, .{});
    defer src.close();

    const dst_path = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/shard-state-handoff-dst", .{tmp.sub_path});
    defer std.testing.allocator.free(dst_path);
    const dst_path_z = try std.testing.allocator.dupeSentinel(u8, dst_path, 0);
    defer std.testing.allocator.free(dst_path_z);
    var dst = try docstore.DocStore.open(std.testing.allocator, dst_path_z.ptr, .{});
    defer dst.close();

    var writes = std.ArrayListUnmanaged(docstore.OwnedKVPair).empty;
    defer freeOwnedWrites(std.testing.allocator, &writes);
    var deletes = std.ArrayListUnmanaged([]u8).empty;
    defer {
        for (deletes.items) |key| std.testing.allocator.free(key);
        deletes.deinit(std.testing.allocator);
    }

    const setup_ops = [_]DataOperation{
        .{ .set_range = .{ .start = @constCast("doc:a"), .end = @constCast("doc:z") } },
        .{ .put = .{ .key = @constCast("doc:b"), .value = @constCast("left-0") } },
        .{ .put = .{ .key = @constCast("doc:t"), .value = @constCast("right-0") } },
        .{ .prepare_split = .{ .transition_id = 88, .attempt_epoch = 1, .new_shard_id = 89, .split_key = @constCast("doc:m") } },
        .{ .start_split = .{ .transition_id = 88, .attempt_epoch = 1, .new_shard_id = 89, .split_key = @constCast("doc:m") } },
        .{ .put = .{ .key = @constCast("doc:u"), .value = @constCast("right-1") } },
    };
    try appendOperationEffects(&src, std.testing.allocator, 51, &setup_ops, &writes, &deletes);
    try putOwnedBatch(&src, std.testing.allocator, writes.items, deletes.items);
    freeOwnedWrites(std.testing.allocator, &writes);
    writes = .empty;
    for (deletes.items) |key| std.testing.allocator.free(key);
    deletes.clearRetainingCapacity();

    const handoff = try captureSplitHandoff(&src, std.testing.allocator, 51);
    defer freeHandoff(std.testing.allocator, handoff);
    try std.testing.expectEqualStrings("doc:m", handoff.byte_range.start);
    try std.testing.expectEqualStrings("doc:z", handoff.byte_range.end);
    try std.testing.expectEqual(@as(u64, 1), handoff.base_delta_sequence);
    try std.testing.expectEqual(@as(usize, 2), handoff.entries.len);

    const metadata = try captureSplitHandoffMetadata(&src, std.testing.allocator, 51);
    defer freeHandoffMetadata(std.testing.allocator, metadata);
    var first_page = try groupStatePageInRange(
        &src,
        std.testing.allocator,
        51,
        metadata.byte_range,
        null,
        1,
        1,
    );
    defer first_page.deinit(std.testing.allocator);
    try std.testing.expectEqual(@as(usize, 1), first_page.entries.len);
    try std.testing.expect(!first_page.exhausted);
    var second_page = try groupStatePageInRange(
        &src,
        std.testing.allocator,
        51,
        metadata.byte_range,
        first_page.entries[0].key,
        1,
        1,
    );
    defer second_page.deinit(std.testing.allocator);
    try std.testing.expectEqual(@as(usize, 1), second_page.entries.len);
    try std.testing.expectEqualStrings("doc:u", second_page.entries[0].key);
    try applyHandoff(&dst, std.testing.allocator, 52, handoff);

    const initial_range = try currentRange(&dst, std.testing.allocator, 52);
    defer range_state.freeRange(std.testing.allocator, initial_range);
    try std.testing.expectEqualStrings("doc:m", initial_range.start);
    try std.testing.expectEqualStrings("doc:z", initial_range.end);

    const post_capture_ops = [_]DataOperation{
        .{ .put = .{ .key = @constCast("doc:c"), .value = @constCast("left-1") } },
        .{ .put = .{ .key = @constCast("doc:x"), .value = @constCast("right-2") } },
        .{ .delete = @constCast("doc:t") },
    };
    try appendOperationEffects(&src, std.testing.allocator, 51, &post_capture_ops, &writes, &deletes);
    try putOwnedBatch(&src, std.testing.allocator, writes.items, deletes.items);
    freeOwnedWrites(std.testing.allocator, &writes);
    writes = .empty;
    for (deletes.items) |key| std.testing.allocator.free(key);
    deletes.clearRetainingCapacity();

    const catchup = try listDeltasAfter(&src, std.testing.allocator, 51, handoff.base_delta_sequence);
    defer shard_mod.freeDeltas(std.testing.allocator, catchup);
    try std.testing.expectEqual(@as(usize, 1), catchup.len);
    const catchup_page = try listDeltasPage(
        &src,
        std.testing.allocator,
        51,
        handoff.base_delta_sequence,
        catchup[0].sequence,
        1,
        1,
    );
    defer shard_mod.freeDeltas(std.testing.allocator, catchup_page);
    try std.testing.expectEqual(@as(usize, 1), catchup_page.len);
    try std.testing.expectEqual(catchup[0].sequence, catchup_page[0].sequence);
    try applyDeltas(&dst, std.testing.allocator, 52, catchup);

    const dst_state = try groupState(&dst, std.testing.allocator, 52);
    defer freeGroupStateEntries(std.testing.allocator, dst_state);
    try std.testing.expectEqual(@as(usize, 2), dst_state.len);
    try std.testing.expectEqualStrings("doc:u", dst_state[0].key);
    try std.testing.expectEqualStrings("right-1", dst_state[0].value);
    try std.testing.expectEqualStrings("doc:x", dst_state[1].key);
    try std.testing.expectEqualStrings("right-2", dst_state[1].value);
}

test "graph transaction protocol replay requires durable serving floor and cold owners reject unsupported floors" {
    const a = std.testing.allocator;
    const required = data_raft_protocol.batch_graph_transaction_protocol_version;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try std.fmt.allocPrintSentinel(a, ".zig-cache/tmp/{s}/graph-txn-floor", .{tmp.sub_path}, 0);
    defer a.free(path);
    {
        var store = try docstore.DocStore.open(a, path.ptr, .{});
        defer store.close();
        var writes: std.ArrayListUnmanaged(docstore.OwnedKVPair) = .empty;
        defer freeOwnedWrites(a, &writes);
        var deletes: std.ArrayListUnmanaged([]u8) = .empty;
        defer {
            for (deletes.items) |key| a.free(key);
            deletes.deinit(a);
        }
        const missing = [_]DataOperation{ .{ .require_raft_batch_protocol = .{ .version = required } }, .{ .put = .{ .key = @constCast("a"), .value = @constCast("{}") } } };
        try std.testing.expectError(error.UnsupportedBatchProtocolVersion, appendOperationEffects(&store, a, 91, &missing, &writes, &deletes));
        try std.testing.expectEqual(@as(usize, 0), writes.items.len);
        const activate = [_]DataOperation{.{ .set_raft_batch_protocol = required }};
        if (data_raft_protocol.batch_protocol_version < required) {
            try std.testing.expectError(error.InvalidRaftBatchProtocolVersion, appendOperationEffects(&store, a, 91, &activate, &writes, &deletes));
            try std.testing.expectEqual(@as(usize, 0), writes.items.len);
            const key = try groupRaftBatchProtocolKeyAlloc(a, 91);
            defer a.free(key);
            var value: [2]u8 = undefined;
            // Deliberate stored future-version corruption exercises the real
            // cold reader; it grants no admitted activation or write success.
            std.mem.writeInt(u16, &value, required, .little);
            try store.put(key, &value);
        } else {
            try appendOperationEffects(&store, a, 91, &activate, &writes, &deletes);
            try putOwnedBatch(&store, a, writes.items, deletes.items);
            freeOwnedWrites(a, &writes);
            writes = .empty;
            try appendOperationEffects(&store, a, 91, &missing, &writes, &deletes);
            try putOwnedBatch(&store, a, writes.items, deletes.items);
            freeOwnedWrites(a, &writes);
            writes = .empty;
            // Ordered replay of the same retained effect is idempotent.
            try appendOperationEffects(&store, a, 91, &missing, &writes, &deletes);
            try putOwnedBatch(&store, a, writes.items, deletes.items);
        }
    }
    var cold = try docstore.DocStore.open(a, path.ptr, .{});
    defer cold.close();
    if (data_raft_protocol.batch_protocol_version < required) {
        try std.testing.expectError(error.InvalidRaftBatchProtocolVersion, currentRaftBatchProtocolVersion(&cold, a, 91));
    } else {
        try std.testing.expectEqual(required, try currentRaftBatchProtocolVersion(&cold, a, 91));
        const key = try groupDocumentStoreKeyAlloc(a, 91, "a");
        defer a.free(key);
        const value = try cold.get(a, key);
        defer a.free(value);
        try std.testing.expectEqualStrings("{}", value);
    }
}

test "ordinary projection coalesces repeated rows but preserves prior overlays" {
    const a = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try std.fmt.allocPrintSentinel(a, ".zig-cache/tmp/{s}/projection-rows", .{tmp.sub_path}, 0);
    defer a.free(path);
    var store = try docstore.DocStore.open(a, path.ptr, .{});
    defer store.close();
    var writes: std.ArrayListUnmanaged(docstore.OwnedKVPair) = .empty;
    defer freeOwnedWrites(a, &writes);
    var deletes: std.ArrayListUnmanaged([]u8) = .empty;
    defer {
        for (deletes.items) |key| a.free(key);
        deletes.deinit(a);
    }
    const put = DataOperation{ .put = .{ .key = @constCast("a"), .value = @constCast("old") } };
    var ops: [36]DataOperation = @splat(put);
    ops[31] = .{ .delete = @constCast("a") };
    ops[32] = .{ .put = .{ .key = @constCast("b"), .value = @constCast("ignored") } };
    ops[33] = .{ .put = .{ .key = @constCast("a"), .value = @constCast("last") } };
    ops[34] = .{ .delete = @constCast("b") };
    ops[35] = .{ .flush_split_delta = 7 };
    for (0..2) |_| {
        try appendOperationEffects(&store, a, 601, &ops, &writes, &deletes);
        try std.testing.expectEqual(@as(usize, 1), writes.items.len);
        try std.testing.expectEqualStrings("last", writes.items[0].value);
        try std.testing.expectEqual(@as(usize, 1), deletes.items.len);
        const expected = try groupDocumentStoreKeyAlloc(a, 601, "b");
        defer a.free(expected);
        try std.testing.expectEqualStrings(expected, deletes.items[0]);
    }
}
