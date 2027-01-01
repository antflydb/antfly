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

//! Storage-free consumer for the compiled data-Raft apply/projection owner.

const std = @import("std");
const record_reader = @import("antfly-json").records;
const snapshot_files = @import("snapshot_files.zig");
const application = @import("../replication/application.zig");
const checkpoint = @import("replication_checkpoint");
const file_snapshot_artifact = @import("../replication/file_snapshot_artifact.zig");
const native_snapshot_delegate = @import("../replication/native_snapshot_delegate.zig");
const abi = @import("kernel_owner_abi");
const error_identity = @import("kernel_error_identity");
pub const projection_wire = @import("data_raft_projection_wire.zig");
const raft = @import("raft_engine");
const return_outcome = @import("../replication/return_outcome.zig");

pub const RaftApplyStoreConfig = struct {
    root_dir: []const u8,
    create_if_missing: bool = true,
    wrapping_key_id: ?[]const u8 = null,
    no_sync: bool = false,
    read_only: bool = false,
    native_source_delegate: bool = false,
    context: ?*anyopaque = null,
};

pub const AppliedDataBatch = struct {
    commit_index: u64,
    entry_count: usize,
    normal_entry_count: usize,
    admin_entry_count: usize,
    last_entry_term: u64,
    last_entry_index: u64,
};

pub const RaftApplyStore = struct {
    native_snapshot_delegate: ?@import("../replication/native_snapshot_delegate.zig").Delegate = null,
    /// Retain the same immutable construction contract sent to the owner so
    /// the compiled projection adapter cannot lose its second-store requirement.
    native_source_delegate: bool = false,
    no_sync: bool = false,
    snapshot_transfer_configured: bool = false,
    handle: ?*anyopaque,

    fn openRequest(cfg: RaftApplyStoreConfig) abi.DataApplyOpenRequest {
        return .{
            .no_sync = @intFromBool(cfg.no_sync),
            .read_only = @intFromBool(cfg.read_only),
            .native_source_delegate = @intFromBool(cfg.native_source_delegate),
            .context = cfg.context,
            .root_dir = .fromSlice(cfg.root_dir),
        };
    }

    pub fn init(_: std.mem.Allocator, cfg: RaftApplyStoreConfig) !RaftApplyStore {
        if (!cfg.create_if_missing) return error.InvalidArgument;
        var handle: ?*anyopaque = null;
        try statusToError(abi.antfly_data_apply_store_open(&openRequest(cfg), &handle));
        return .{ .handle = handle orelse return error.StorageKernelFailure, .native_source_delegate = cfg.native_source_delegate, .no_sync = cfg.no_sync };
    }

    fn managedRequest(cfg: RaftApplyStoreConfig, group_id: u64, node_scope: [16]u8, keyring_path: []const u8) abi.ManagedDataApplyOpenRequest {
        return .{ .base = openRequest(cfg), .require_existing = @intFromBool(!cfg.create_if_missing), .group_id = group_id, .node_scope = node_scope, .keyring_path = .fromSlice(keyring_path), .wrapping_key_id = .fromSlice(cfg.wrapping_key_id orelse "") };
    }

    pub fn initManagedKeyring(_: std.mem.Allocator, cfg: RaftApplyStoreConfig, group_id: u64, node_scope: [16]u8, keyring_path: []const u8) !RaftApplyStore {
        var handle: ?*anyopaque = null;
        try statusToError(abi.antfly_data_apply_store_open_managed(&managedRequest(cfg, group_id, node_scope, keyring_path), &handle));
        return .{ .handle = handle orelse return error.StorageKernelFailure, .native_source_delegate = cfg.native_source_delegate, .no_sync = cfg.no_sync };
    }

    pub fn initManagedKeyringWithSnapshot(_: std.mem.Allocator, cfg: RaftApplyStoreConfig, group_id: u64, node_scope: [16]u8, keyring_path: []const u8, transfer: @import("antfly_local_sources").common_config.primary_key_policy.SnapshotKeyring) !RaftApplyStore {
        if (group_id == 0) return error.InvalidArgument;
        return initScoped(cfg, group_id, node_scope, keyring_path, transfer);
    }

    pub fn initNodeWithSnapshot(_: std.mem.Allocator, cfg: RaftApplyStoreConfig, keyring_path: ?[]const u8, transfer: @import("antfly_local_sources").common_config.primary_key_policy.SnapshotKeyring) !RaftApplyStore {
        return initScoped(cfg, 0, @splat(0), keyring_path orelse "", transfer);
    }

    fn initScoped(cfg: RaftApplyStoreConfig, group_id: u64, node_scope: [16]u8, keyring_path: []const u8, transfer: @import("antfly_local_sources").common_config.primary_key_policy.SnapshotKeyring) !RaftApplyStore {
        var handle: ?*anyopaque = null;
        try statusToError(abi.antfly_data_apply_store_open_scoped(&.{
            .managed = managedRequest(cfg, group_id, node_scope, keyring_path),
            .snapshot_scope = transfer.scope,
            .snapshot_keyring_path = .fromSlice(transfer.keyring_path),
        }, &handle));
        return .{
            .handle = handle orelse return error.StorageKernelFailure,
            .native_source_delegate = cfg.native_source_delegate,
            .no_sync = cfg.no_sync,
            .snapshot_transfer_configured = true,
        };
    }

    pub fn deinit(self: *RaftApplyStore) void {
        abi.antfly_data_apply_store_close(self.handle);
        self.* = undefined;
    }

    pub fn applyBatch(self: *RaftApplyStore, group_id: u64, commit_index: u64, entries: []const u8) !void {
        try statusToError(abi.antfly_data_apply_store_apply_batch(self.handle, &.{
            .group_id = group_id,
            .commit_index = commit_index,
            .entries = .fromSlice(entries),
        }));
    }

    pub fn inspectIdentifiedRows(self: *RaftApplyStore, group: u64, entry: raft.core.Entry) !return_outcome.RowDecision {
        const result = try self.identifiedRows(group, entry, null);
        const value: return_outcome.RowResult = .{ .bytes = result.result };
        _ = try value.rejection();
        return switch (result.decision) {
            0 => if (std.mem.eql(u8, &value.bytes, &return_outcome.RowResult.success.bytes)) .execute else error.InvalidProjectionWire,
            1 => .{ .replay = value },
            2 => .{ .durable = value },
            3 => .{ .reject = value },
            else => error.InvalidProjectionWire,
        };
    }

    pub fn completeIdentifiedRows(self: *RaftApplyStore, group: u64, entry: raft.core.Entry, result: return_outcome.RowResult) !void {
        _ = try self.identifiedRows(group, entry, result);
    }

    fn identifiedRows(self: *RaftApplyStore, group: u64, entry: raft.core.Entry, outcome: ?return_outcome.RowResult) !abi.DataApplyIdentifiedResult {
        if (entry.entry_type != .normal) return error.InvalidProjectionWire;
        var result: abi.DataApplyIdentifiedResult = .{};
        try statusToError(abi.antfly_data_apply_store_identified_entry(self.handle, &.{
            .operation = @intFromBool(outcome != null),
            .result = if (outcome) |value| value.bytes else @splat(0),
            .group_id = group,
            .term = entry.term,
            .index = entry.index,
            .entry = .fromSlice(entry.data),
        }, &result));
        if (result.version != abi.abi_version) return error.InvalidAbiVersion;
        if (!std.mem.allEqual(u8, &result._reserved, 0)) return error.InvalidProjectionWire;
        return result;
    }

    pub fn buildSnapshot(self: *RaftApplyStore, alloc: std.mem.Allocator, group_id: u64) ![]u8 {
        var owned: abi.OwnedBytes = .{};
        try statusToError(abi.antfly_data_apply_store_build_snapshot(self.handle, &.{
            .group_id = group_id,
        }, &owned));
        defer abi.antfly_storage_owner_buffer_destroy(&owned);
        return try alloc.dupe(u8, owned.slice());
    }

    pub fn installSnapshot(
        self: *RaftApplyStore,
        group_id: u64,
        commit_index: u64,
        snapshot: []const u8,
    ) !void {
        try statusToError(abi.antfly_data_apply_store_install_snapshot(self.handle, &.{
            .group_id = group_id,
            .commit_index = commit_index,
            .snapshot = .fromSlice(snapshot),
        }));
    }

    pub fn stageCohortProjection(self: *RaftApplyStore, _: std.mem.Allocator, group: u64, cut: @import("antfly_local_sources").storage_db_types.OrderedApplyReceipt, path: []const u8, bytes: u64, sha256: [32]u8) !void {
        try statusToError(abi.antfly_data_apply_store_stage_cohort(self.handle, &.{
            .group_id = group,
            .term = cut.term,
            .index = cut.index,
            .projection = .fromSlice(path),
            .projection_bytes = bytes,
            .projection_sha256 = sha256,
        }));
    }

    pub fn pinSnapshot(self: *RaftApplyStore, group_id: u64, applied_index: u64) !?PreparedSnapshot {
        return self.prepareSnapshotWithHistory(group_id, applied_index, .retain);
    }

    pub const SnapshotSourceHistory = enum { prune, retain, quepaxa };

    pub fn snapshotBuilderWithHistory(self: *RaftApplyStore, comptime history: SnapshotSourceHistory) application.SnapshotBuilder {
        return (DataApplySnapshotBuilder(history){ .store = self }).builder();
    }

    pub fn prepareSnapshot(self: *RaftApplyStore, group_id: u64, applied_index: u64) !?PreparedSnapshot {
        return self.prepareSnapshotWithHistory(group_id, applied_index, .prune);
    }

    pub fn prepareSnapshotWithHistory(self: *RaftApplyStore, group_id: u64, applied_index: u64, history: SnapshotSourceHistory) !?PreparedSnapshot {
        var handle: ?*anyopaque = null;
        try statusToError(abi.antfly_data_apply_store_prepare_snapshot(self.handle, &.{
            .flags = switch (history) {
                .prune => 0,
                .retain => abi.DataApplyPrepareSnapshotRequest.retain_source_history,
                .quepaxa => abi.DataApplyPrepareSnapshotRequest.retain_source_history | abi.DataApplyPrepareSnapshotRequest.quepaxa_portable_native,
            },
            .group_id = group_id,
            .applied_index = applied_index,
        }, &handle));
        return if (handle) |value| .{ .handle = value } else null;
    }

    pub fn snapshotCompacted(ptr: *anyopaque, group_id: u64, compact_index: u64, snapshot_index: u64) !void {
        const self: *RaftApplyStore = @ptrCast(@alignCast(ptr));
        var response = try self.projection(.{
            .kind = .compact_snapshot_history,
            .group_id = group_id,
            .after_sequence = compact_index,
            .through_sequence = snapshot_index,
        });
        defer abi.antfly_storage_owner_buffer_destroy(&response);
        if (response.len != 0) return error.StorageKernelFailure;
    }

    pub fn latestBatch(self: *RaftApplyStore, group_id: u64) !?AppliedDataBatch {
        var result: abi.DataApplyLatestResult = .{};
        try statusToError(abi.antfly_data_apply_store_latest(self.handle, &.{
            .group_id = group_id,
        }, &result));
        if (result.version != abi.abi_version) return error.InvalidAbiVersion;
        if (result.present == 0) return null;
        return .{
            .commit_index = result.commit_index,
            .entry_count = @intCast(result.entry_count),
            .normal_entry_count = @intCast(result.normal_entry_count),
            .admin_entry_count = @intCast(result.admin_entry_count),
            .last_entry_term = result.last_entry_term,
            .last_entry_index = result.last_entry_index,
        };
    }

    pub fn workAssignment(self: *RaftApplyStore, group_id: u64) !?@import("../data/quepaxa_work.zig").Assignment {
        var response = try self.projection(.{ .kind = .quepaxa_work_assignment, .group_id = group_id });
        defer abi.antfly_storage_owner_buffer_destroy(&response);
        if (response.len == 0) return null;
        return try @import("../data/quepaxa_work.zig").Assignment.decode(response.slice());
    }

    pub fn verifyNativeReturnCheckpoint(self: *RaftApplyStore, group: u64, cut: u64, digest: [32]u8, index: u64, term: u64, size: u64, manifest: []const u8, input: *std.Io.Reader, expected_receipts: [32]u8) !void {
        return self.verifyCheckpoint(.native_return, group, cut, digest, index, term, size, manifest, input, expected_receipts);
    }

    pub fn verifyDirectoryCheckpoint(self: *RaftApplyStore, group: u64, index: u64, term: u64, size: u64, manifest: []const u8, input: *std.Io.Reader) !void {
        return self.verifyCheckpoint(.directory, group, 0, @splat(0), index, term, size, manifest, input, @splat(0));
    }

    fn verifyCheckpoint(self: *RaftApplyStore, kind: abi.DataApplyCheckpointKind, group: u64, cut: u64, digest: [32]u8, index: u64, term: u64, size: u64, manifest: []const u8, input: *std.Io.Reader, expected_receipts: [32]u8) !void {
        if (!self.snapshot_transfer_configured) return error.UnsupportedRaftReturnHost;
        const Adapter = struct {
            fn read(raw: ?*anyopaque, destination: [*]u8, capacity: usize) callconv(.c) usize {
                const reader: *std.Io.Reader = @ptrCast(@alignCast(raw.?));
                return reader.readSliceShort(destination[0..capacity]) catch std.math.maxInt(usize);
            }
        };
        try statusToError(abi.antfly_data_apply_verify_return_checkpoint(self.handle, &.{
            .kind = kind,
            .group_id = group,
            .cut = cut,
            .plan = digest,
            .expected_receipts = expected_receipts,
            .index = index,
            .term = term,
            .payload_len = size,
            .manifest = .fromSlice(manifest),
            .context = input,
            .read = Adapter.read,
        }));
    }

    pub fn prepareNativeReturn(
        self: *RaftApplyStore,
        alloc: std.mem.Allocator,
        proof: @import("../data/native_raft_return.zig").TransferRequest,
        image: @import("../replication/return_image.zig").Image,
    ) !@import("../data/native_raft_return.zig").Prepared {
        if (!self.snapshot_transfer_configured or !proof.plan.protected_native) return error.UnsupportedRaftReturnHost;
        const metadata = try std.json.Stringify.valueAlloc(alloc, proof, .{});
        defer alloc.free(metadata);
        if (metadata.len > @TypeOf(proof).max_metadata) return error.HandoffSnapshotTooLarge;
        var response = try self.projection(.{
            .kind = .prepare_native_return,
            .group_id = proof.plan.target_group,
            .after_sequence = proof.plan.cut,
            .range_start = .fromSlice(image.bytes),
            .range_end = .fromSlice(image.manifest),
            .after_key = .fromSlice(metadata),
        });
        defer abi.antfly_storage_owner_buffer_destroy(&response);
        const prepared = try projection_wire.NativeReturn.decode(response.slice());
        const manifest = try alloc.dupe(u8, prepared.manifest);
        errdefer alloc.free(manifest);
        return .{ .term = prepared.term, .image = .{ .bytes = try alloc.dupe(u8, prepared.bytes), .manifest = manifest } };
    }

    pub fn verifyStagedNativeReturn(self: *RaftApplyStore, group: u64, cut: u64, term: u64, digest: [32]u8, image: @import("../replication/return_image.zig").Image, expected_receipts: [32]u8) !void {
        if (!self.snapshot_transfer_configured) return error.UnsupportedRaftReturnHost;
        const approval: projection_wire.ReturnVerification = .{ .plan = digest, .expected_receipts = expected_receipts };
        var buffer: [projection_wire.ReturnVerification.max_len]u8 = undefined;
        var response = try self.projection(.{
            .kind = .verify_staged_native_return,
            .group_id = group,
            .after_sequence = cut,
            .through_sequence = term,
            .range_start = .fromSlice(image.bytes),
            .range_end = .fromSlice(image.manifest),
            .after_key = .fromSlice(try approval.encode(true, &buffer)),
        });
        defer abi.antfly_storage_owner_buffer_destroy(&response);
        if (response.slice().len != 1) return error.InvalidProjectionWire;
        try projection_wire.ReturnStatus.check(response.slice()[0]);
    }

    pub fn verifyRaftReturnReceipts(self: *RaftApplyStore, group: u64, cut: u64, plan: [32]u8, applied: u64) !void {
        try self.verifyReturn(.verify_raft_return_receipts, group, cut, plan, applied, null);
    }

    pub fn verifyNativeRaftReturn(self: *RaftApplyStore, group: u64, cut: u64, plan: [32]u8, applied: u64, expected_receipts: ?[32]u8) !void {
        if (!self.native_source_delegate) return error.WrongHandoffApplication;
        try self.verifyReturn(.verify_native_raft_return, group, cut, plan, applied, expected_receipts);
    }

    pub fn verifyNativeRaftImport(self: *RaftApplyStore, group: u64, cut: u64, origin: [32]u8) !void {
        try self.verifyReturn(.verify_native_raft_import, group, cut, origin, 0, null);
    }

    fn verifyReturn(self: *RaftApplyStore, kind: abi.DataApplyProjectionKind, group: u64, cut: u64, plan: [32]u8, applied: u64, expected_receipts: ?[32]u8) !void {
        const protected = kind == .verify_native_raft_return and self.snapshot_transfer_configured;
        const approval: projection_wire.ReturnVerification = .{ .plan = plan, .expected_receipts = expected_receipts };
        var buffer: [projection_wire.ReturnVerification.max_len]u8 = undefined;
        var response = try self.projection(.{
            .kind = kind,
            .group_id = group,
            .after_sequence = cut,
            .through_sequence = applied,
            .after_key = .fromSlice(try approval.encode(protected, &buffer)),
        });
        defer abi.antfly_storage_owner_buffer_destroy(&response);
        const bytes = response.slice();
        if (bytes.len != 1) return error.InvalidProjectionWire;
        try projection_wire.ReturnStatus.check(bytes[0]);
    }

    pub fn raftReturnReceiptMatching(self: *RaftApplyStore, alloc: std.mem.Allocator, group: u64, plan: [32]u8, request: u128, match: projection_wire.ReturnReceiptMatch) !?ReturnReceipt {
        const lookup = (projection_wire.ReturnLookup{ .plan = plan, .request = request, .match = match }).encode();
        var response = try self.projection(.{
            .kind = .raft_return_receipt,
            .group_id = group,
            .after_key = .fromSlice(&lookup),
        });
        defer abi.antfly_storage_owner_buffer_destroy(&response);
        const receipt = (if (match == .history)
            try projection_wire.ReturnReceipt.decodeHistory(response.slice())
        else
            try projection_wire.ReturnReceipt.decode(response.slice())) orelse return null;
        return .{
            .index = receipt.index,
            .outcome_bytes = try alloc.dupe(u8, &receipt.outcome),
            .fingerprint = receipt.fingerprint,
        };
    }

    pub const ReturnReceipt = struct {
        index: u64,
        outcome_bytes: []u8,
        fingerprint: ?[32]u8,

        pub fn outcome(self: ReturnReceipt) []const u8 {
            return self.outcome_bytes;
        }

        pub fn deinit(self: ReturnReceipt, alloc: std.mem.Allocator) void {
            alloc.free(self.outcome_bytes);
        }
    };

    pub fn latestBatchForTransition(self: *RaftApplyStore, group_id: u64) !?AppliedDataBatch {
        var result: abi.DataApplyLatestResult = .{};
        try statusToError(abi.antfly_data_apply_store_latest_for_transition(self.handle, &.{
            .group_id = group_id,
        }, &result));
        return try decodeLatest(result);
    }

    pub fn installedStatementRoute(self: *RaftApplyStore, alloc: std.mem.Allocator, group_id: u64) !std.json.Parsed(@import("../data/statement_route.zig").Record) {
        var response = try self.projection(.{ .kind = .statement_baseline, .group_id = group_id });
        defer abi.antfly_storage_owner_buffer_destroy(&response);
        if (response.ptr == null) return error.MissingTimelineBaseline;
        return @import("../data/statement_route.zig").decode(alloc, group_id, response.slice());
    }

    pub fn checkStatementHandoff(self: *RaftApplyStore, _: std.mem.Allocator, group: u64, term: u64, index: u64, bytes: []const u8) !void {
        var response = try self.projection(.{ .kind = .check_statement_successor, .group_id = group, .after_sequence = index, .through_sequence = term, .after_key = .fromSlice(bytes) });
        defer abi.antfly_storage_owner_buffer_destroy(&response);
        if (response.ptr != null) return error.InvalidDataApplyBatch;
    }

    pub const EntryRoute = struct {
        route: std.json.Parsed(@import("../data/statement_route.zig").Record),
        predecessor: ?projection_wire.StatementPredecessor = null,
    };

    pub fn rejectStatementRows(self: *RaftApplyStore, group: u64, term: u64, index: u64, bytes: []const u8) !void {
        var response = try self.projection(.{ .kind = .reject_statement_rows, .group_id = group, .after_sequence = index, .through_sequence = term, .after_key = .fromSlice(bytes) });
        defer abi.antfly_storage_owner_buffer_destroy(&response);
        if (response.ptr != null) return error.InvalidDataApplyBatch;
    }

    pub fn statementRouteForEntry(self: *RaftApplyStore, alloc: std.mem.Allocator, group_id: u64, term: u64, index: u64, bytes: []const u8) !EntryRoute {
        var response = try self.projection(.{ .kind = .statement_route, .group_id = group_id, .after_sequence = index, .through_sequence = term, .after_key = .fromSlice(bytes) });
        defer abi.antfly_storage_owner_buffer_destroy(&response);
        if (response.ptr == null) return error.MissingTimelineBaseline;
        var parsed = try @import("../data/statement_route.zig").decode(alloc, group_id, response.slice());
        errdefer parsed.deinit();
        const install = @import("../data/statement_route.zig").changesRoute(bytes);
        errdefer {
            std.log.warn("statement replay rejected group={d} entry={d}/{d} installed={d}/{d} install={}", .{
                group_id, term, index, parsed.value.installed.term, parsed.value.installed.index, install,
            });
        }
        if (index < parsed.value.installed.index) {
            var prefix = try self.projection(.{ .kind = .statement_predecessor, .group_id = group_id, .after_sequence = index, .through_sequence = term, .after_key = .fromSlice(bytes) });
            defer abi.antfly_storage_owner_buffer_destroy(&prefix);
            if (prefix.ptr == null) return error.MissingTimelineBaseline;
            const prior = try projection_wire.StatementPredecessor.decode(prefix.slice());
            if (!std.mem.eql(u8, response.slice()[0..32], &prior.current_route)) return error.InvalidTimelineOwner;
            if (index > prior.frozen_index or prior.frozen_index >= parsed.value.installed.index or term > prior.frozen_term or
                prior.frozen_term > parsed.value.installed.term or (index == prior.frozen_index and term != prior.frozen_term))
                return error.InvalidTimelinePosition;
            return .{ .route = parsed, .predecessor = prior };
        }
        if (install) {
            if (parsed.value.installed.term != term or parsed.value.installed.index != index)
                return error.InvalidTimelinePosition;
        } else {
            _ = try parsed.value.forEntry(group_id, .{ .term = term, .index = index });
        }
        return .{ .route = parsed };
    }

    pub fn legacyBatchProtocolVersionForRequest(self: *RaftApplyStore, group_id: u64) !u16 {
        var version: u16 = 0;
        var admitted: u8 = 0;
        try statusToError(abi.antfly_data_apply_store_legacy_batch_admission(
            self.handle,
            &.{ .group_id = group_id },
            &version,
            &admitted,
        ));
        if (admitted != 1) return error.TopologyChanged;
        return version;
    }

    pub fn raftBatchProtocolVersionForRequest(self: *RaftApplyStore, group_id: u64) !u16 {
        var version: u16 = 0;
        try statusToError(abi.antfly_data_apply_store_raft_batch_protocol_version(
            self.handle,
            &.{ .group_id = group_id },
            &version,
        ));
        return version;
    }

    pub const CommittedEntry = struct {
        buffer: abi.OwnedBytes,
        pub fn bytes(self: *const @This()) []const u8 {
            return self.buffer.slice();
        }
        pub fn deinit(self: *@This()) void {
            abi.antfly_storage_owner_buffer_destroy(&self.buffer);
            self.* = undefined;
        }
    };

    /// Own the raw kernel buffer directly; no second large transport copy or
    /// JSON/base64 expansion. Control executors release it after preparation.
    pub fn committedNormalEntry(self: *RaftApplyStore, group_id: u64, term: u64, index: u64, max_bytes: usize) !CommittedEntry {
        if (group_id == 0 or term == 0 or index == 0 or max_bytes == 0 or max_bytes > projection_wire.max_committed_entry_bytes) return error.InvalidDataApplyBatch;
        var response = try self.projection(.{ .kind = .committed_normal_entry, .group_id = group_id, .after_sequence = index, .through_sequence = term, .max_bytes = max_bytes });
        errdefer abi.antfly_storage_owner_buffer_destroy(&response);
        if (response.len > max_bytes or (response.len != 0 and response.ptr == null)) return error.InvalidDataApplyBatch;
        return .{ .buffer = response };
    }

    pub fn observeSplitControl(
        self: *RaftApplyStore,
        alloc: std.mem.Allocator,
        group_id: u64,
    ) !projection_wire.SplitControlObservation {
        var response = try self.projection(.{ .kind = .observe_split_control, .group_id = group_id });
        defer abi.antfly_storage_owner_buffer_destroy(&response);
        return try projection_wire.decodeSplitControlAlloc(alloc, response.slice());
    }

    pub fn topologyRejection(self: *RaftApplyStore, alloc: std.mem.Allocator, group_id: u64, index: u64) !?projection_wire.TopologyRejection {
        var response = try self.projection(.{ .kind = .topology_rejection, .group_id = group_id, .after_sequence = index });
        defer abi.antfly_storage_owner_buffer_destroy(&response);
        return try record_reader.parseFromSliceLeaky(?projection_wire.TopologyRejection, alloc, response.slice(), .{});
    }

    pub fn currentMergeSourceState(self: *RaftApplyStore, alloc: std.mem.Allocator, group_id: u64) !?projection_wire.AppliedMergeSourceState {
        var response = try self.projection(.{ .kind = .current_merge_source, .group_id = group_id });
        defer abi.antfly_storage_owner_buffer_destroy(&response);
        return try record_reader.parseFromSliceLeaky(?projection_wire.AppliedMergeSourceState, alloc, response.slice(), .{ .allocate = .alloc_always });
    }

    pub fn observeBatchAdmission(self: *RaftApplyStore, alloc: std.mem.Allocator, group_id: u64) !projection_wire.BatchAdmission {
        var response = try self.projection(.{ .kind = .observe_batch_admission, .group_id = group_id });
        defer abi.antfly_storage_owner_buffer_destroy(&response);
        return try projection_wire.BatchAdmission.decode(alloc, response.slice());
    }

    pub fn observeMergeMembership(self: *RaftApplyStore, alloc: std.mem.Allocator, group_id: u64) !@import("../data/merge_membership_admission.zig").Observation {
        var response = try self.projection(.{ .kind = .merge_membership, .group_id = group_id });
        defer abi.antfly_storage_owner_buffer_destroy(&response);
        return record_reader.parseFromSliceLeaky(@import("../data/merge_membership_admission.zig").Observation, alloc, response.slice(), .{});
    }

    pub fn currentMergeReceiverState(self: *RaftApplyStore, alloc: std.mem.Allocator, group_id: u64) !?@import("antfly_local_sources").storage_db_merge_contract.State {
        var response = try self.projection(.{ .kind = .current_merge_receiver, .group_id = group_id });
        defer abi.antfly_storage_owner_buffer_destroy(&response);
        return try record_reader.parseFromSliceLeaky(?@import("antfly_local_sources").storage_db_merge_contract.State, alloc, response.slice(), .{ .allocate = .alloc_always });
    }

    pub fn currentSplitState(
        self: *RaftApplyStore,
        alloc: std.mem.Allocator,
        group_id: u64,
    ) !?projection_wire.SplitState {
        var observation = try self.observeSplitControl(alloc, group_id);
        defer observation.deinit(alloc);
        const state = observation.state;
        observation.state = null;
        return state;
    }

    pub fn currentSplitDeltaSequence(
        self: *RaftApplyStore,
        alloc: std.mem.Allocator,
        group_id: u64,
    ) !u64 {
        var observation = try self.observeSplitControl(alloc, group_id);
        defer observation.deinit(alloc);
        return observation.delta_sequence;
    }

    pub fn currentSplitAcknowledgement(
        self: *RaftApplyStore,
        alloc: std.mem.Allocator,
        group_id: u64,
    ) !?projection_wire.SplitAcknowledgement {
        var observation = try self.observeSplitControl(alloc, group_id);
        defer observation.deinit(alloc);
        return observation.acknowledgement;
    }

    pub fn currentRange(
        self: *RaftApplyStore,
        alloc: std.mem.Allocator,
        group_id: u64,
    ) !projection_wire.ByteRange {
        var response = try self.projection(.{ .kind = .current_range, .group_id = group_id });
        defer abi.antfly_storage_owner_buffer_destroy(&response);
        return try projection_wire.decodeRangeAlloc(alloc, response.slice());
    }

    pub fn groupStatePageInRange(
        self: *RaftApplyStore,
        alloc: std.mem.Allocator,
        group_id: u64,
        byte_range: anytype,
        after_key: ?[]const u8,
        max_entries: usize,
        max_bytes: usize,
    ) !projection_wire.GroupStatePage {
        var response = try self.projection(.{
            .kind = .group_state_page,
            .group_id = group_id,
            .max_entries = @intCast(max_entries),
            .max_bytes = @intCast(max_bytes),
            .range_start = .fromSlice(byte_range.start),
            .range_end = .fromSlice(byte_range.end),
            .after_key = .fromSlice(after_key orelse ""),
        });
        defer abi.antfly_storage_owner_buffer_destroy(&response);
        return try projection_wire.decodeGroupStatePageAlloc(alloc, response.slice());
    }

    pub fn groupStateKeysPageInRange(
        self: *RaftApplyStore,
        alloc: std.mem.Allocator,
        group_id: u64,
        byte_range: anytype,
        after_key: ?[]const u8,
        max_entries: usize,
        max_bytes: usize,
    ) !projection_wire.GroupStatePage {
        var response = try self.projection(.{
            .kind = .group_state_keys_page,
            .group_id = group_id,
            .max_entries = @intCast(max_entries),
            .max_bytes = @intCast(max_bytes),
            .range_start = .fromSlice(byte_range.start),
            .range_end = .fromSlice(byte_range.end),
            .after_key = .fromSlice(after_key orelse ""),
        });
        defer abi.antfly_storage_owner_buffer_destroy(&response);
        return try projection_wire.decodeGroupStatePageAlloc(alloc, response.slice());
    }

    pub fn listSplitDeltasPage(
        self: *RaftApplyStore,
        alloc: std.mem.Allocator,
        group_id: u64,
        after_sequence: u64,
        through_sequence: u64,
        max_entries: usize,
        max_bytes: usize,
    ) !projection_wire.SplitDeltas {
        var response = try self.projection(.{
            .kind = .split_deltas_page,
            .group_id = group_id,
            .after_sequence = after_sequence,
            .through_sequence = through_sequence,
            .max_entries = @intCast(max_entries),
            .max_bytes = @intCast(max_bytes),
        });
        defer abi.antfly_storage_owner_buffer_destroy(&response);
        return try projection_wire.decodeSplitDeltasAlloc(alloc, response.slice());
    }

    pub fn captureVerifiedSplitHandoffMetadataAtRootIncarnation(
        self: *RaftApplyStore,
        alloc: std.mem.Allocator,
        group_id: u64,
        expected: AppliedDataBatch,
        root_incarnation: u128,
    ) !?projection_wire.SplitHandoffMetadata {
        var request = abi.DataApplyProjectionRequest{
            .kind = .capture_verified_handoff_metadata,
            .group_id = group_id,
            .expected = encodeLatest(expected),
        };
        std.mem.writeInt(u128, &request.root_incarnation_le, root_incarnation, .little);
        var response = self.projection(request) catch |err| switch (err) {
            error.NotFound => return null,
            else => return err,
        };
        defer abi.antfly_storage_owner_buffer_destroy(&response);
        return try projection_wire.decodeHandoffMetadataAlloc(alloc, response.slice());
    }

    pub const ReconcileResult = union(enum) {
        advanced,
        reconciled,
        handoff: projection_wire.SplitHandoffMetadata,

        pub fn deinit(self: *@This(), alloc: std.mem.Allocator) void {
            switch (self.*) {
                .handoff => |*value| value.deinit(alloc),
                else => {},
            }
            self.* = undefined;
        }
    };

    /// Reconciles against an opaque resident table owner. The owner handle is
    /// borrowed only for this synchronous, page-bounded kernel operation.
    pub fn reconcileAuthoritativeOwner(
        self: *RaftApplyStore,
        alloc: std.mem.Allocator,
        owner_handle: ?*anyopaque,
        group_id: u64,
        expected: ?AppliedDataBatch,
        capture_handoff: bool,
        max_page_entries: usize,
        max_page_bytes: usize,
    ) !ReconcileResult {
        var result: abi.DataApplyReconcileResult = .{};
        try statusToError(abi.antfly_data_apply_store_reconcile_owner(
            self.handle,
            owner_handle,
            &.{
                .capture_handoff = @intFromBool(capture_handoff),
                .group_id = group_id,
                .max_page_entries = @intCast(max_page_entries),
                .max_page_bytes = @intCast(max_page_bytes),
                .expected = if (expected) |value| encodeLatest(value) else .{},
            },
            &result,
        ));
        defer abi.antfly_storage_owner_buffer_destroy(&result.handoff_metadata);
        if (result.version != abi.abi_version) return error.InvalidAbiVersion;
        return switch (result.state) {
            .advanced => .advanced,
            .reconciled => .reconciled,
            .handoff => .{ .handoff = try projection_wire.decodeHandoffMetadataAlloc(
                alloc,
                result.handoff_metadata.slice(),
            ) },
        };
    }

    fn projection(
        self: *RaftApplyStore,
        request: abi.DataApplyProjectionRequest,
    ) !abi.OwnedBytes {
        var result: abi.OwnedBytes = .{};
        try statusToError(abi.antfly_data_apply_store_projection(self.handle, &request, &result));
        return result;
    }

    pub fn retainActiveGroups(self: *RaftApplyStore, group_ids: []const u64) !void {
        const request = groupsRequest(group_ids);
        try statusToError(abi.antfly_data_apply_store_retain_groups(self.handle, &request));
    }

    pub fn beginActiveGroupTransition(self: *RaftApplyStore, group_ids: []const u64) !ActiveGroupTransition {
        var handle: ?*anyopaque = null;
        const request = groupsRequest(group_ids);
        try statusToError(abi.antfly_data_apply_store_begin_group_transition(
            self.handle,
            &request,
            &handle,
        ));
        return .{ .handle = handle orelse return error.StorageKernelFailure };
    }

    pub const ActiveGroupTransition = struct {
        handle: ?*anyopaque,
        active: bool = true,

        pub fn commit(self: *@This()) void {
            std.debug.assert(self.active);
            const status = abi.antfly_data_apply_store_commit_group_transition(self.handle);
            std.debug.assert(status == .ok);
            self.active = false;
        }

        pub fn abort(self: *@This()) void {
            if (!self.active) return;
            const status = abi.antfly_data_apply_store_abort_group_transition(self.handle);
            std.debug.assert(status == .ok);
            self.active = false;
        }

        pub fn deinit(self: *@This()) void {
            if (self.active) self.abort();
            abi.antfly_data_apply_store_destroy_group_transition(self.handle);
            self.* = undefined;
        }
    };

    pub fn beginStagedGroup(self: *RaftApplyStore, group: u64) !ActiveGroupTransition {
        var handle: ?*anyopaque = null;
        const request: abi.DataApplyGroupRequest = .{ .group_id = group };
        try statusToError(abi.antfly_data_apply_store_begin_staged_group(self.handle, &request, &handle));
        return .{ .handle = handle orelse return error.StorageKernelFailure };
    }

    pub const PreparedSnapshot = struct {
        handle: ?*anyopaque,

        pub fn requiresNative(self: *const PreparedSnapshot) bool {
            return abi.antfly_data_apply_prepared_snapshot_requires_native(self.handle);
        }

        /// The capture handle is consumed only on success.
        pub fn attachNative(self: *PreparedSnapshot, capture: *anyopaque) !void {
            try statusToError(abi.antfly_data_apply_prepared_snapshot_attach_native(self.handle, capture));
        }

        pub const MaterializedFile = struct {
            path: []u8,
            size: u64,
            application_manifest: []u8 = &.{},

            pub fn deinit(self: *@This(), alloc: std.mem.Allocator) void {
                snapshot_files.discardFile(std.Options.debug_io, .cwd(), self.path);
                alloc.free(self.path);
                alloc.free(self.application_manifest);
                self.* = undefined;
            }
        };

        pub fn materializeFile(self: *PreparedSnapshot, alloc: std.mem.Allocator) !MaterializedFile {
            var result: abi.DataApplyPreparedSnapshotResult = .{};
            try statusToError(abi.antfly_data_apply_prepared_snapshot_materialize(self.handle, &result));
            defer abi.antfly_storage_owner_buffer_destroy(&result.path);
            defer abi.antfly_storage_owner_buffer_destroy(&result.application_manifest);
            if (result.version != abi.abi_version) return error.InvalidAbiVersion;
            if (result.application_manifest.len > checkpoint.Artifact.max_application_manifest_bytes or
                (result.application_manifest.len != 0 and result.application_manifest.ptr == null)) return error.InvalidSnapshot;
            const path = alloc.dupe(u8, result.path.slice()) catch |err| {
                snapshot_files.discardFile(std.Options.debug_io, .cwd(), result.path.slice());
                return err;
            };
            errdefer alloc.free(path);
            const manifest = alloc.dupe(u8, result.application_manifest.slice()) catch |err| {
                snapshot_files.discardFile(std.Options.debug_io, .cwd(), result.path.slice());
                return err;
            };
            return .{ .path = path, .size = result.size, .application_manifest = manifest };
        }

        pub fn cancel(self: *PreparedSnapshot) void {
            const status = abi.antfly_data_apply_prepared_snapshot_cancel(self.handle);
            std.debug.assert(status == .ok);
        }

        pub fn deinit(self: *PreparedSnapshot) void {
            abi.antfly_data_apply_prepared_snapshot_destroy(self.handle);
            self.* = undefined;
        }
    };
};

fn DataApplySnapshotBuilder(comptime history: RaftApplyStore.SnapshotSourceHistory) type {
    return struct {
        store: *RaftApplyStore,

        fn builder(self: @This()) application.SnapshotBuilder {
            return .{
                .ptr = self.store,
                .vtable = &.{
                    .build_snapshot = buildSnapshot,
                    .prepare_snapshot = prepareSnapshot,
                    .snapshot_compacted = if (history == .prune) RaftApplyStore.snapshotCompacted else null,
                    .install_snapshot = installSnapshot,
                    .apply_batch = applyBatch,
                    .requires_apply_delegate = requiresApplyDelegate,
                },
            };
        }

        fn requiresApplyDelegate(ptr: *anyopaque) bool {
            const store: *RaftApplyStore = @ptrCast(@alignCast(ptr));
            return store.native_source_delegate;
        }

        fn buildSnapshot(ptr: *anyopaque, alloc: std.mem.Allocator, group_id: u64) ![]u8 {
            const store: *RaftApplyStore = @ptrCast(@alignCast(ptr));
            return try store.buildSnapshot(alloc, group_id);
        }

        fn prepareSnapshot(
            ptr: *anyopaque,
            group_id: u64,
            applied_index: u64,
        ) !?checkpoint.Pin {
            const store: *RaftApplyStore = @ptrCast(@alignCast(ptr));
            var prepared = (try store.prepareSnapshotWithHistory(group_id, applied_index, history)) orelse return null;
            errdefer prepared.deinit();
            if (prepared.requiresNative()) {
                const delegate = store.native_snapshot_delegate orelse return error.NativeSnapshotRequired;
                const capture = try delegate.capture(delegate.ptr, group_id, applied_index);
                errdefer abi.antfly_storage_snapshot_capture_destroy(capture);
                try prepared.attachNative(capture);
            }
            const source = try std.heap.page_allocator.create(DataApplyPreparedSnapshotSource);
            source.* = .{ .prepared = prepared };
            return source.source();
        }

        fn installSnapshot(
            ptr: *anyopaque,
            alloc: std.mem.Allocator,
            group_id: u64,
            commit_index: u64,
            snapshot: []const u8,
        ) !void {
            const store: *RaftApplyStore = @ptrCast(@alignCast(ptr));
            if (native_snapshot_delegate.isNative(snapshot) or
                (history == .prune and @import("../replication/return_image.zig").Transfer.framed(snapshot)))
            {
                const delegate = store.native_snapshot_delegate orelse return error.NativeSnapshotRequired;
                const install = if (history == .retain) delegate.install_quepaxa orelse delegate.install else delegate.install;
                return install(delegate.ptr, alloc, store.handle.?, group_id, commit_index, snapshot);
            }
            try store.installSnapshot(group_id, commit_index, snapshot);
        }

        fn applyBatch(ptr: *anyopaque, batch: application.ApplyBatch) !void {
            const store: *RaftApplyStore = @ptrCast(@alignCast(ptr));
            try store.applyBatch(batch.group_id, batch.commit_index, batch.entries_bytes);
        }
    };
}

const DataApplyPreparedSnapshotSource = struct {
    prepared: RaftApplyStore.PreparedSnapshot,

    fn source(self: *@This()) checkpoint.Pin {
        return .{
            .ptr = self,
            .vtable = &.{
                .materialize = materialize,
                .cancel = cancel,
                .deinit = deinit,
            },
        };
    }

    fn materialize(
        ptr: *anyopaque,
        alloc: std.mem.Allocator,
    ) !checkpoint.Materialization {
        const self: *@This() = @ptrCast(@alignCast(ptr));
        var file = try self.prepared.materializeFile(alloc);
        errdefer file.deinit(alloc);
        const artifact = try file_snapshot_artifact.FileSnapshotArtifact.createWithApplicationManifest(
            alloc,
            std.Options.debug_io,
            file.path,
            file.size,
            file.application_manifest,
        );
        // The artifact duplicated the path and now owns deletion of the file.
        alloc.free(file.path);
        alloc.free(file.application_manifest);
        file = undefined;
        return .{ .artifact = artifact };
    }

    fn cancel(ptr: *anyopaque) void {
        const self: *@This() = @ptrCast(@alignCast(ptr));
        self.prepared.cancel();
    }

    pub fn deinit(ptr: *anyopaque) void {
        const self: *@This() = @ptrCast(@alignCast(ptr));
        self.prepared.deinit();
        std.heap.page_allocator.destroy(self);
    }
};

fn decodeLatest(result: abi.DataApplyLatestResult) !?AppliedDataBatch {
    if (result.version != abi.abi_version) return error.InvalidAbiVersion;
    if (result.present == 0) return null;
    return .{
        .commit_index = result.commit_index,
        .entry_count = std.math.cast(usize, result.entry_count) orelse return error.InvalidArgument,
        .normal_entry_count = std.math.cast(usize, result.normal_entry_count) orelse return error.InvalidArgument,
        .admin_entry_count = std.math.cast(usize, result.admin_entry_count) orelse return error.InvalidArgument,
        .last_entry_term = result.last_entry_term,
        .last_entry_index = result.last_entry_index,
    };
}

fn encodeLatest(value: AppliedDataBatch) abi.DataApplyLatestResult {
    return .{
        .present = 1,
        .commit_index = value.commit_index,
        .entry_count = @intCast(value.entry_count),
        .normal_entry_count = @intCast(value.normal_entry_count),
        .admin_entry_count = @intCast(value.admin_entry_count),
        .last_entry_term = value.last_entry_term,
        .last_entry_index = value.last_entry_index,
    };
}

fn groupsRequest(group_ids: []const u64) abi.DataApplyGroupsRequest {
    return .{
        .group_ids = if (group_ids.len == 0) null else group_ids.ptr,
        .group_count = @intCast(group_ids.len),
    };
}

fn statusToError(status: abi.Status) !void {
    return error_identity.statusToError(status);
}
