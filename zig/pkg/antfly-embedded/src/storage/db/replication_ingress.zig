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

//! Decodes committed mutation envelopes for an engine owner. This ingress
//! owns temporary payload allocations; DB methods only execute typed mutations.
const DB = @import("antfly_source_root").antfly_sources.physical_db.DB;
const record_mod = @import("replication_record.zig");
const effects = @import("replication_effects.zig");

pub fn applyRecord(db: *DB, record: record_mod.RecordView) !void {
    if (try db.replicationMutationAlreadyApplied(record.lsn)) {
        if (record.kind == .batch_mutation and try db.recoverReplicatedBatchCut(record.lsn)) {
            if (try effects.decodeRestoreFinishForReplay(db.alloc, record)) |finish|
                try db.recoverReplicatedRestoreFinish(finish);
        }
        return;
    }
    switch (record.kind) {
        .batch_mutation => {
            var decoded = try effects.decodeBatchMutationRequest(db.alloc, record);
            defer decoded.deinit();
            const mutation = try normalizeBatch(decoded.value);
            if (mutation.receipt == .ordered and (mutation.request.online_source != null or mutation.request.merge_checkpoint != null))
                try db.reconcileReplicatedArtifactAdmission(mutation.request, mutation.receipt.ordered);
            try db.applyReplicatedBatch(mutation, record.lsn);
        },
        .metadata_mutation => {
            if (record.payload_codec == .binary) {
                try db.applyReplicatedSchemaOwnerControl(record);
                return;
            }
            var metadata = try effects.decodeMetadataMutation(db.alloc, record);
            defer metadata.deinit();
            switch (metadata.value.kind) {
                .schema => {
                    var schema = try effects.decodeSchemaMetadataMutation(db.alloc, record);
                    defer schema.deinit();
                    try db.applyReplicatedSchema(schema.view(), record.lsn);
                },
                .row_policy => try db.applyReplicatedRowPolicy(.{
                    .bundle = metadata.value.row_policy_bundle orelse return error.InvalidMetadataMutationPayload,
                    .request = metadata.value.row_policy_request orelse return error.InvalidMetadataMutationPayload,
                    .entry = metadata.value.row_policy_raft_entry orelse return error.InvalidMetadataMutationPayload,
                }, record.lsn),
            }
        },
        .derived_effect => {
            _ = try applyDerivedRecord(db, record);
            try db.recordReplicationApplied(record.lsn);
        },
        .backup_start, .backup_end, .checkpoint, .manifest, .truncate, .timeline_switch => try db.recordReplicationApplied(record.lsn),
        _ => return error.HAReplicationRecordApplyUnsupported,
    }
}

pub fn applyDerivedRecord(db: *DB, record: record_mod.RecordView) !u64 {
    // Keep duplicate delivery allocation-free, including direct derived replay.
    if (try db.replicationMutationAlreadyApplied(record.lsn)) return 0;
    var primary = if (effects.primary_effect.isPrimaryEffect(record.payload)) (effects.primary_effect.decode(db.alloc, record.payload) catch |err| {
        if (try db.replicationMutationAlreadyApplied(record.lsn)) return 0;
        return err;
    }) else null;
    defer if (primary) |*effect| effect.deinit();
    var decoded = effects.decodeDerivedChangeRecord(db.alloc, record) catch |err| {
        // Another delivery can commit while this envelope is being decoded.
        if (try db.replicationMutationAlreadyApplied(record.lsn)) return 0;
        return err;
    };
    defer decoded.deinit();
    return try db.applyReplicatedDerivedEffect(decoded.record, if (primary) |*effect| effect.view() else null, record.lsn);
}

pub fn applyCallback(ctx: *anyopaque, record: record_mod.RecordView) !void {
    const db: *DB = @ptrCast(@alignCast(ctx));
    try applyRecord(db, record);
}

/// Preserve envelope provenance precedence after version-specific validation.
/// DB receives one receipt rather than interpreting the wire's optional fields.
pub fn normalizeBatch(payload: effects.BatchMutationPayload) !@import("replicated_mutation.zig").Batch {
    if (payload.client_receipt) |receipt| {
        try effects.validateClientReceiptPayload(&payload);
        return .{
            .request = payload.request,
            .client_receipt = receipt,
            .receipt = if (payload.ordinary_raft_entry) |entry| .{ .ordered = entry } else .none,
        };
    }
    if (payload.dag_authority_activation) |frame| return .{ .request = .{}, .dag_authority_activation = frame };
    if (payload.dag_authority_terminal) |frame| return .{ .request = .{}, .dag_authority_terminal = frame };
    if (payload.dag_receipt_release) |frame| return .{ .request = .{}, .dag_receipt_release = frame };
    if (payload.dag_authority_vote) |frame| return .{ .request = .{}, .dag_authority_vote = frame };
    if (payload.dag_publication_preseal_abort) |frame| return .{ .request = .{}, .dag_publication_preseal_abort = frame };
    if (payload.dag_publication_resolution) |frame| return .{ .request = .{}, .dag_publication_resolution = frame };
    if (payload.dag_publication_activation) |frame| return .{ .request = .{}, .dag_publication_activation = frame };
    if (payload.dag_publication_seal) |frame| return .{ .request = .{}, .dag_publication_seal = frame };
    if (payload.context_dependency_effects) |frame| {
        return .{ .request = .{}, .context_dependency_effects = frame };
    }
    if (payload.index_owner_control) |frame| {
        try effects.validateIndexOwnerPayload(payload);
        return .{ .request = .{}, .index_owner_control = frame, .receipt = .{ .native = frame.position } };
    }
    return .{ .request = payload.request, .journaled_finalize_outcome = payload.journaled_finalize_outcome, .accepted_inherited_publication = payload.accepted_inherited_publication != null, .receipt = if (payload.native_topology_position) |position|
        .{ .native = position }
    else if (payload.ordinary_raft_entry orelse payload.artifact_publication_raft_entry orelse payload.artifact_publication_transport_raft_entry orelse payload.merge_proof_adoption_raft_entry orelse payload.artifact_catalog_raft_entry orelse payload.initial_child_raft_entry orelse payload.graph_retirement_raft_entry orelse payload.restore_generation_admission_raft_entry orelse payload.dag_source_fence_raft_entry) |entry|
        .{ .ordered = entry }
    else if (payload.request.online_source != null)
        .{ .online_source = payload.online_source_applied_index orelse return error.InvalidOnlineSourceCommand }
    else
        .none };
}

test "storage.hot_standby normalizes client receipts independently of ordered progress" {
    const t = @import("std").testing;
    const types = @import("types.zig");
    const client: types.ClientReceipt = .{ .key = @splat(5), .digest = @splat(9) };
    const ordinary = try normalizeBatch(.{ .client_receipt = client, .request = .{} });
    try t.expectEqualDeep(client, ordinary.client_receipt.?);
    try t.expect(ordinary.receipt == .none);
    const position: types.OrderedApplyReceipt = .{ .term = 4, .index = 21 };
    const ordered = try normalizeBatch(.{ .client_receipt = client, .request = .{}, .ordinary_raft_entry = position, .schema_version = 15 });
    try t.expectEqualDeep(client, ordered.client_receipt.?);
    try t.expectEqual(position, ordered.receipt.ordered);
    try t.expectError(error.InvalidBatchRequest, normalizeBatch(.{ .client_receipt = client, .request = .{}, .artifact_catalog_raft_entry = position }));
}

test "normalizes every ordered provenance field" {
    const std = @import("std");
    inline for (.{ "ordinary_raft_entry", "artifact_publication_raft_entry", "artifact_publication_transport_raft_entry", "merge_proof_adoption_raft_entry", "artifact_catalog_raft_entry", "initial_child_raft_entry", "graph_retirement_raft_entry", "restore_generation_admission_raft_entry" }) |field| {
        var payload: effects.BatchMutationPayload = .{ .request = .{} };
        @field(payload, field) = .{ .term = 7, .index = 19 };
        const normalized = try normalizeBatch(payload);
        try std.testing.expect(normalized.receipt == .ordered);
        try std.testing.expectEqual(@as(u64, 7), normalized.receipt.ordered.term);
        try std.testing.expectEqual(@as(u64, 19), normalized.receipt.ordered.index);
    }
    const ordinary = try normalizeBatch(.{ .request = .{} });
    try std.testing.expect(ordinary.receipt == .none);
    const native = try normalizeBatch(.{
        .request = .{},
        .native_topology_position = .{ .namespace = .{ .table_id = 1, .shard_id = 2, .range_id = 3 }, .sequence = 23 },
        .ordinary_raft_entry = .{ .term = 7, .index = 19 },
    });
    try std.testing.expect(native.receipt == .native);
    try std.testing.expectEqual(@as(u64, 23), native.receipt.native.sequence);
}
