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

//! Coarse owner-private online merge reads. Donor and receiver operations have
//! different authority: a receiver must never inherit a donor's source ledger.
const std = @import("std");
const source = @import("online_source_contract.zig");
const pages = @import("merge_page_contract.zig");
pub const Side = enum { donor, receiver };
// Relative budgets cross hosts; monotonic timestamps do not. Leave time for
// the owner to return its bounded observation before the caller abandons it.
pub const remaining_ms_header = "X-Antfly-Online-Merge-Remaining-Ms";
pub const server_response_reserve_ms: u32 = 50;
pub const max_server_budget_ms: u32 = 5_000;
pub fn serverBudgetMs(transport_timeout_ms: u32) !u32 {
    if (transport_timeout_ms <= server_response_reserve_ms) return error.DeadlineExceeded;
    return @min(transport_timeout_ms - server_response_reserve_ms, max_server_budget_ms);
}

pub const max_request_bytes = 8 * 1024 * 1024;
pub const max_response_bytes = 32 * 1024 * 1024;
pub const SnapshotRequest = struct { receipt: pages.Progress, certificate: @import("../source_snapshot.zig").Certificate };
const DagHandoff = @import("../../graph/dag_authority.zig").AuthorityHandoff;

pub const DagHandoffExport = struct {
    pub const max_bytes = 512 * 1024;
    pub const Page = struct {
        activation_certificate: [33]u8,
        rows: []const DagHandoff.Page.Row,
        next: ?DagHandoff.Cursor,
        oversized: ?DagHandoff.OversizedRow,
    };

    seal: source.SealDagHandoff,
    domain_index: u8,
    offset: union(enum) {
        page: ?DagHandoff.Cursor,
        row: struct { cursor: DagHandoff.Cursor, offset: usize },
    },
    max_bytes_per_reply: usize = max_bytes,

    fn validate(self: DagHandoffExport, scope: source.Scope) !void {
        if (!std.meta.eql(scope, self.seal.scope) or self.domain_index >= self.seal.cuts.len)
            return error.OnlineSourceScopeChanged;
        if (self.max_bytes_per_reply == 0 or self.max_bytes_per_reply > max_bytes)
            return error.GraphConstraintCapacity;
        const cursor = switch (self.offset) {
            .page => |cursor| cursor,
            .row => |row| row.cursor,
        };
        if (cursor) |position| if (position.after.len > max_bytes) return error.GraphConstraintCapacity;
        _ = try self.seal.receipt();
    }
};

pub const Request = struct {
    scope: source.Scope,
    operation: union(enum) {
        admission: Side,
        artifact_catalog: Side,
        source_catalog: void,
        dag_handoff_export: DagHandoffExport,
        dag_handoff_plan: struct { catalog_incarnation: [32]u8, final_cut_digest: [32]u8 },
        dag_handoff_scan: struct { seal: source.SealDagHandoff, domain_index: u8 },
        dag_handoff_import_status: struct { publication: DagHandoff.Publication, final_cut_digest: [32]u8 },
        dag_handoff_publication_status: struct {
            group_id: u64,
            namespace: @import("doc_identity_namespace.zig").Namespace,
            publication: DagHandoff.Publication,
            final_cut_digest: [32]u8,
        },
        status: Side,
        tail: pages.Progress,
        snapshot: SnapshotRequest,
        integrity: SnapshotRequest,
        cleanup: pages.Progress,
        proof_adoption: struct { receipt: pages.Progress, finish: pages.Tail.Finish },
        checkpoint: @import("types.zig").MergeReplicationCheckpoint,
        publication: void,
        revoke: void,
        artifact: @import("source_artifact_transfer.zig").Request,
        rewrite_tail: struct { after: u64, offset: u32 = 0, max_bytes: u32 = 64 * 1024 },
    },

    pub fn ownerGroup(self: Request) u64 {
        return switch (self.operation) {
            .admission, .artifact_catalog, .status => |side| if (side == .donor) self.scope.fence.owner_group_id else self.scope.fence.peer_group_id,
            .tail, .snapshot, .integrity, .publication, .artifact, .revoke, .rewrite_tail, .source_catalog, .dag_handoff_export, .dag_handoff_plan, .dag_handoff_scan => self.scope.fence.owner_group_id,
            .cleanup, .checkpoint, .proof_adoption, .dag_handoff_import_status => self.scope.fence.peer_group_id,
            .dag_handoff_publication_status => |query| query.group_id,
        };
    }
    pub fn validate(self: Request) !void {
        if (self.scope.fence.role == .rewrite_source) {
            // Reuse authenticated donor transport, never merge's receiver or
            // membership state machine. Rewrite effects use restore staging.
            switch (self.operation) {
                .admission, .status => |side| if (side != .donor) return error.InvalidOnlineSourceCommand,
                .publication, .artifact, .revoke, .rewrite_tail => {},
                else => return error.InvalidOnlineSourceCommand,
            }
        } else if (self.scope.fence.role != .merge_source or self.operation == .rewrite_tail) return error.InvalidOnlineSourceCommand;
        if (self.operation == .rewrite_tail) {
            const page = self.operation.rewrite_tail;
            if (page.max_bytes == 0 or page.max_bytes > 64 * 1024 or page.offset > @import("../retained_frame.zig").max_logical_bytes) return error.InvalidOnlineSourceCommand;
        }
        if (self.operation == .admission or self.operation == .artifact_catalog) {
            // This is an identity-scoped observation, never a mutation grant.
            // Requiring explicit unbound fields prevents reuse as admission.
            if (self.scope.consumer_epoch != 0 or self.scope.copy_attempt.donor_term != 0 or self.scope.copy_attempt.sequence != 0 or
                self.scope.fence.attempt != 0 or self.scope.fence.admission_epoch != 0 or !std.mem.allEqual(u8, &self.scope.fence.catalog_digest, 0)) return error.InvalidOnlineSourceCommand;
            var identity_only = self.scope;
            identity_only.consumer_epoch = 1;
            identity_only.copy_attempt = .{ .donor_term = if (identity_only.authority == .raft) 1 else 0, .sequence = 1 };
            identity_only.fence.attempt = 1;
            identity_only.fence.admission_epoch = 1;
            return identity_only.validate();
        }
        try self.scope.validate();
        if (self.operation == .dag_handoff_export) try self.operation.dag_handoff_export.validate(self.scope);
        if (self.operation == .dag_handoff_plan) {
            const query = self.operation.dag_handoff_plan;
            if (self.scope.authority != .raft or std.mem.allEqual(u8, &query.catalog_incarnation, 0) or
                std.mem.allEqual(u8, &query.final_cut_digest, 0)) return error.OnlineSourceScopeChanged;
        }
        if (self.operation == .dag_handoff_scan) {
            const scan = self.operation.dag_handoff_scan;
            if (!std.meta.eql(scan.seal.scope, self.scope) or scan.domain_index >= scan.seal.cuts.len)
                return error.OnlineSourceScopeChanged;
            _ = try scan.seal.receipt();
        }
        if (self.operation == .dag_handoff_import_status) {
            const status = self.operation.dag_handoff_import_status;
            _ = try status.publication.fence();
            const cut = status.publication.manifests[0].cut;
            if (self.scope.authority != .raft or cut.transition != self.scope.fence.transition_id or
                !std.meta.eql(cut.donor, self.scope.namespace()) or
                !std.meta.eql(cut.receiver, source.namespaceBytes(self.scope.receiver_namespace)) or
                std.mem.allEqual(u8, &status.final_cut_digest, 0)) return error.OnlineSourceScopeChanged;
        }
        if (self.operation == .dag_handoff_publication_status) {
            const query = self.operation.dag_handoff_publication_status;
            const fence = try query.publication.fence();
            const cut = query.publication.manifests[0].cut;
            if (self.scope.authority != .raft or cut.transition != self.scope.fence.transition_id or
                !std.meta.eql(cut.donor, self.scope.namespace()) or
                !std.meta.eql(cut.receiver, source.namespaceBytes(self.scope.receiver_namespace)) or
                query.group_id == 0 or query.group_id == self.scope.fence.owner_group_id or
                (query.group_id == self.scope.fence.peer_group_id) != query.namespace.eql(self.scope.receiver_namespace) or
                std.mem.allEqual(u8, &query.final_cut_digest, 0)) return error.OnlineSourceScopeChanged;
            try query.publication.validateSource(source.namespaceBytes(query.namespace), fence);
        }
        if (self.operation == .artifact and !std.meta.eql(self.scope, self.operation.artifact.scope())) return error.OnlineSourceScopeChanged;
        if (self.operation == .checkpoint) {
            const checkpoint = self.operation.checkpoint;
            if (checkpoint.transition_id != self.scope.fence.transition_id or checkpoint.donor_group_id != self.scope.fence.owner_group_id or checkpoint.receiver_group_id != self.scope.fence.peer_group_id or
                (checkpoint.kind != .accept and !std.meta.eql(checkpoint.copy_attempt, self.scope.copy_attempt)) or checkpoint.allow_doc_identity_reassignment or checkpoint.receiver_identity_reassignment_namespace != null) return error.MergeCopyFenced;
            for ([_][]const u8{ checkpoint.receiver_base_start, checkpoint.receiver_base_end, checkpoint.merged_start, checkpoint.merged_end }) |bound| if (bound.len > pages.max_cursor_bytes) return error.InvalidMergePage;
        }
        if (self.operation == .tail or self.operation == .snapshot or self.operation == .integrity or self.operation == .cleanup or self.operation == .proof_adoption) {
            const receipt = switch (self.operation) {
                .tail, .cleanup => |value| value,
                .proof_adoption => |value| value.receipt,
                .snapshot, .integrity => |value| value.receipt,
                else => unreachable,
            };
            try validateReceiptScope(self.scope, receipt);
            if (self.operation == .tail and (receipt.phase != .tail or receipt.cursor.len != 0)) return error.InvalidMergePage;
            if (self.operation == .proof_adoption) {
                const finish = self.operation.proof_adoption.finish;
                if (receipt.phase != .tail or receipt.tail_offset != 0 or receipt.assembly != null or !receipt.provenance_pending or
                    finish.through_sequence != receipt.tail_sequence or finish.applied_index < receipt.source.applied_index or
                    finish.adoption_end != null or !std.mem.eql(u8, &finish.cut_digest, &source.finalCutDigest(self.scope, finish.through_sequence, finish.applied_index)))
                    return error.InvalidMergePage;
            }
            if (self.operation == .cleanup and ((receipt.phase != .cleanup and receipt.phase != .cleanup_integrity) or receipt.assembly != null)) return error.InvalidMergePage;
            if (self.operation == .snapshot or self.operation == .integrity) {
                const certificate = if (self.operation == .snapshot) self.operation.snapshot.certificate else self.operation.integrity.certificate;
                if (receipt.phase != .rows and receipt.phase != .artifacts) return error.InvalidMergePage;
                if (self.operation == .integrity and (receipt.phase != .artifacts or receipt.source.integrity == null)) return error.InvalidMergePage;
                if (self.operation == .snapshot and receipt.phase == .artifacts and receipt.source.integrity != null) return error.InvalidMergePage;
                if (!certificate.cut.namespace.eql(self.scope.fence.namespace) or certificate.cut.applied_index != receipt.source.applied_index or
                    !std.meta.eql(certificate.integrity, receipt.source.integrity) or
                    certificate.cut.retained_start != receipt.source.retention.?.after_sequence or !std.mem.eql(u8, &try certificate.digest(), &receipt.source.pin_digest)) return error.SourceSnapshotCutMismatch;
            }
        }
    }
    pub fn jsonStringify(self: Request, stream: anytype) !void {
        try @import("relational/integrity/json.zig").write(self, stream);
    }
};

/// Validate the actual durable phase, then bind its complete source/receiver
/// identity. Status must not manufacture another phase merely to reuse an RPC.
pub fn validateReceiptScope(scope: source.Scope, receipt: pages.Progress) !void {
    try scope.validate();
    if (scope.fence.role != .merge_source) return error.InvalidMergePage;
    try receipt.validate();
    if (!receipt.matches(.{ .transition_id = scope.fence.transition_id, .donor_group_id = scope.fence.owner_group_id, .receiver_group_id = scope.fence.peer_group_id, .identity_namespace = scope.receiver_namespace, .copy_attempt = scope.copy_attempt }) or
        !receipt.source.namespace.eql(scope.fence.namespace) or receipt.source.retention == null or receipt.source.retention.?.epoch != scope.consumer_epoch)
        return error.InvalidMergePage;
}

pub const AdmissionFacts = struct {
    guarded_vectors: bool = false,
    artifact_catalog: ?@import("artifact_inventory.zig").Binding = null,
    authority: source.Authority = .raft,
    /// Rewrite-only immutable public mappings for every durable native epoch.
    /// The caller owns the decoded response, not a borrowed native DB view.
    source_schemas: []const []const u8 = &.{},
    /// Rewrite-only bounded live admissions and constant-work retirement root
    /// from the same immutable observation as the historical schema manifest.
    generation_handoff: ?@import("empty_generation_handoff.zig").Summary = null,
    namespace: @import("doc_identity_namespace.zig").Namespace,
    eligible: bool,
    catalog_digest: [32]u8,
    integrity: ?pages.IntegrityBinding = null,
    next_topology_epoch: u64,
    next_consumer_epoch: u64,
    /// Native marker term is only a lower bound. The leader-fenced service
    /// replaces this with its current Raft term, including an empty owner.
    donor_term: u64,
    next_copy_sequence: u64,

    /// Candidate evidence for retaining cycle authority on the receiver.
    /// Admission requires matching evidence and eligibility on both owners.
    dag_enrollment: ?@import("artifact_inventory.zig").DagMergeEnrollment = null,

    pub fn jsonStringify(self: AdmissionFacts, stream: anytype) @TypeOf(stream.*).Error!void {
        try stream.beginObject();
        inline for (@typeInfo(AdmissionFacts).@"struct".field_names) |name| {
            if (((comptime !std.mem.eql(u8, name, "dag_enrollment")) or self.dag_enrollment != null) and
                ((comptime !std.mem.eql(u8, name, "guarded_vectors")) or self.guarded_vectors))
            {
                try stream.objectField(name);
                try stream.write(@field(self, name));
            }
        }
        try stream.endObject();
    }
};

pub const SourceStatus = struct {
    ordinary_conflict: bool = false,
    ordinary_scope_conflict: bool = false,
    scope: source.Scope,
    certificate: ?@import("../source_snapshot.zig").Certificate = null,
    progress: ?@import("online_source.zig").Progress,
    retained_head: u64,
    retained_reclaimed: u64 = 0,
    retained_reclaimable: u64 = 0,
    fence: ?@import("relational/integrity/topology_contract.zig").Fence,
    next_epoch: u64,
    drained: bool,
    /// REF3 captures rows/timestamps/integrity, not independently authored
    /// graph/vector artifacts. A false value prevents online admission.
    row_derived_indexes: bool,
};
pub const ReceiverStatus = struct {
    scope: source.Scope,
    progress: ?pages.Progress,
    state: ?@import("merge_contract.zig").State,
};

pub const Prepared = struct {
    scope: source.Scope,
    /// Null means bounded recovery work remains (e.g. seeking a frame after
    /// failover), not end-of-stream and never permission to skip a receipt.
    request: ?@import("types.zig").BatchRequest = null,
};

test "relational index system online IO inline receipts enforce durable decode bounds" {
    const scope: source.Scope = .{
        .fence = .{ .transition_id = 9, .attempt = 1, .owner_group_id = 2, .peer_group_id = 3, .role = .merge_source, .namespace = .{ .table_id = 1, .shard_id = 2, .range_id = 4 }, .catalog_digest = @splat(7) },
        .receiver_namespace = .{ .table_id = 1, .shard_id = 3, .range_id = 5 },
        .consumer_epoch = 6,
        .copy_attempt = .{ .donor_term = 8, .sequence = 1 },
    };
    const valid: pages.Progress = .{ .version = 2, .transition_id = 9, .donor_group_id = 2, .receiver_group_id = 3, .receiver_namespace = scope.receiver_namespace, .attempt = scope.copy_attempt, .source = .{ .namespace = scope.fence.namespace, .pin_digest = @splat(1), .applied_index = 19, .retention = .{ .epoch = 6, .after_sequence = 11 } }, .phase = .cleanup, .tail_sequence = 11 };
    try (Request{ .scope = scope, .operation = .{ .cleanup = valid } }).validate();
    const oversized = try std.testing.allocator.alloc(u8, pages.max_cursor_bytes + 1);
    defer std.testing.allocator.free(oversized);
    @memset(oversized, 'x');
    var invalid = valid;
    invalid.cursor = oversized;
    try std.testing.expectError(error.InvalidMergePage, (Request{ .scope = scope, .operation = .{ .cleanup = invalid } }).validate());
    invalid = valid;
    invalid.version = 99;
    try std.testing.expectError(error.InvalidMergePage, (Request{ .scope = scope, .operation = .{ .cleanup = invalid } }).validate());
    invalid = valid;
    invalid.phase = .tail;
    invalid.version = 4;
    invalid.assembly = .{ .transfer_digest = @splat(1), .last_digest = @splat(2), .next_offset = 1 };
    try std.testing.expectError(error.InvalidMergePage, (Request{ .scope = scope, .operation = .{ .tail = invalid } }).validate());
    invalid.assembly = .{ .transfer_digest = @splat(1), .last_digest = @splat(2), .next_offset = pages.chunk_bytes };
    try (Request{ .scope = scope, .operation = .{ .tail = invalid } }).validate();
    invalid.snapshot_position = .{ .object = 0, .offset = 4, .remaining = 0 };
    try std.testing.expectError(error.InvalidMergePage, (Request{ .scope = scope, .operation = .{ .tail = invalid } }).validate());
}

test "online merge transport budgets reserve response time and reject exhausted turns" {
    try std.testing.expectEqual(@as(u32, 950), try serverBudgetMs(1000));
    try std.testing.expectEqual(@as(u32, 5000), try serverBudgetMs(30000));
    try std.testing.expectEqual(@as(u32, 1), try serverBudgetMs(51));
    for ([_]u32{ 0, 1, 49, 50 }) |budget| try std.testing.expectError(error.DeadlineExceeded, serverBudgetMs(budget));
}
