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
const filter_predicate = @import("query/predicate.zig");
const Allocator = std.mem.Allocator;
/// Shared transient/permanent classification and operator hints for
/// enrichment and repair failures.
pub const mutation_admission = @import("mutation_admission.zig");
pub const ClientReceipt = mutation_admission.ClientReceipt;
pub const repair_failure = @import("repair_failure.zig");
pub const SparseOrdinalSelection = @import("../../sparse/ordinal_lookup.zig").Selection;
pub const SparseOrdinalWorkBudget = @import("../../sparse/ordinal_lookup.zig").WorkBudget;
pub const SparseOrdinalKeyFilter = @import("../../sparse/ordinal_lookup.zig").KeyFilter;
pub const SparseOrdinalLookup = @import("../../sparse/ordinal_lookup.zig").Lookup;
const graph_mod = @import("../../graph/graph.zig");
const traversal_mod = @import("../../graph/traversal.zig");
const paths_mod = @import("../../graph/paths.zig");
const graph_query_mod = @import("../../graph/query.zig");
const graph_node_identity = @import("../../graph/node_identity.zig");
const fusion_mod = @import("../../search/fusion.zig");
const distributed_stats_mod = @import("../../search/distributed_stats.zig");
const docstore_mod = @import("../docstore.zig");
const shard_mod = @import("../shard.zig");
const transactions_mod = @import("../transactions.zig");
const reranking_mod = @import("antfly_reranking");
const doc_identity_mod = @import("doc_identity.zig");
const enrichment_neighbor_context = @import("enrichment/neighbor_context.zig");
const graph_edge_types = @import("graph_edge_types.zig");
const resource_manager_mod = @import("../resource_manager.zig");
const index_repair_status = @import("../../common/index_repair_status.zig");
const dense_native_storage_phase = @import("../../common/dense_native_storage_phase.zig");
const document_content_hash = @import("document_content_hash.zig");
pub const CancellationToken = @import("antfly_cancellation").CancellationToken;
pub const IndexRepairStatus = index_repair_status.IndexRepairStatus;
pub const DenseNativeStoragePhase = dense_native_storage_phase.DenseNativeStoragePhase;
pub const DocumentContentHash = document_content_hash.Digest;

pub const GeoPoint = struct {
    lon: f64,
    lat: f64,
};

pub const GeoShapeRelation = enum {
    intersects,
    within,
    contains,
};

pub const SyncLevel = @import("mutation_values.zig").SyncLevel;
pub const CommitRequires = @import("mutation_values.zig").CommitRequires;
pub const parseCommitRequires = @import("mutation_values.zig").parseCommitRequires;
pub const parsePublicSyncLevelText = @import("mutation_values.zig").parsePublicSyncLevelText;
pub const parsePublicSyncLevelJson = @import("mutation_values.zig").parsePublicSyncLevelJson;
pub const publicSyncLevelText = @import("mutation_values.zig").publicSyncLevelText;

test "public sync level text accepts full_index and rejects removed aknn alias" {
    try std.testing.expectEqual(SyncLevel.full_text, parsePublicSyncLevelText("query").?);
    try std.testing.expectEqual(SyncLevel.full_text, parsePublicSyncLevelText("full_text").?);
    try std.testing.expect(parsePublicSyncLevelText("aknn") == null);
    try std.testing.expectEqual(SyncLevel.full_index, parsePublicSyncLevelText("full_index").?);
    try std.testing.expectEqualStrings("full_index", publicSyncLevelText(.full_index));
}

pub const write_stall_trace = @import("write_stall_trace.zig");
pub const BatchWrite = @import("mutation_values.zig").BatchWrite;
pub const cloneJsonNullFields = @import("mutation_values.zig").cloneJsonNullFields;
pub const TransformOpType = @import("mutation_values.zig").TransformOpType;
pub const transformOpText = @import("mutation_values.zig").transformOpText;
pub const TransformOp = @import("mutation_values.zig").TransformOp;
pub const DocumentTransform = @import("mutation_values.zig").DocumentTransform;

pub const SplitReplicationCheckpoint = struct {
    pub const Kind = enum {
        destination_begin,
        destination_complete,
        source_ack,
    };

    kind: Kind,
    transition_id: u64,
    attempt_epoch: u64,
    source_group_id: u64,
    destination_group_id: u64,
    range_start: []const u8 = "",
    range_end: []const u8 = "",
    delta_sequence: u64,
    history_policy: ?@import("../committed_history.zig").Policy = null,
};

/// Identity inherited by an unpublished split destination. Every replicated
/// destination batch carries this context so all replicas create the physical
/// DB with the same namespace before the destination range is catalog-visible.
pub const SplitReplicationContext = struct {
    pub const embeddings = @import("split_embeddings.zig");
    pub const Operation = enum {
        bootstrap_chunk,
        delta,
        checkpoint,
        // A distinct tag makes old readers reject the batch rather than
        // silently applying documents without their bound candidates.
        bootstrap_vectors,
        // An old decoder must never acknowledge a completed bootstrap
        // while silently dropping its constraint roster.
        dag_checkpoint,
    };

    pub const DagBindings = @import("../../graph/dag_authority.zig").SourceFenceCommand.RemoteBindings;
    pub const max_dag_bytes = 1024 * 1024;

    /// The materialized rows already participate in the parent's ledger.
    /// Keep the child private until its ordered successor installs this
    /// exact producer set. A delta checkpoint cannot change the binding.
    dag_bindings: ?DagBindings = null,

    transition_id: u64,
    attempt_epoch: u64,
    source_group_id: u64,
    destination_group_id: u64,
    identity_namespace: doc_identity_mod.Namespace,
    /// Present only while streaming a baseline bootstrap. Catch-up deltas use
    /// null and are fenced by the completed destination marker.
    bootstrap_sequence: ?u64 = null,
    operation: Operation = .bootstrap_chunk,
    vectors: []const embeddings.Row = &.{},
    /// Source split-delta sequence. Zero for bootstrap chunks.
    sequence: u64 = 0,
    /// Exact destination watermark that must precede this delta. Source
    /// watermarks are Raft indexes and may be sparse when intervening entries
    /// do not mutate the split range. Null preserves the legacy consecutive-
    /// sequence contract for already persisted requests.
    previous_sequence: ?u64 = null,

    pub fn validateDagCheckpoint(self: @This(), checkpoint: ?SplitReplicationCheckpoint) !void {
        if ((self.operation == .dag_checkpoint) != (self.dag_bindings != null)) return error.InvalidBatchRequest;
        const roster = self.dag_bindings orelse return;
        const marker = checkpoint orelse return error.InvalidBatchRequest;
        if (marker.kind != .destination_complete or self.bootstrap_sequence != self.sequence or self.previous_sequence != null or
            self.transition_id == 0 or self.attempt_epoch == 0 or self.source_group_id == 0 or self.destination_group_id == 0 or
            self.source_group_id == self.destination_group_id or self.vectors.len != 0 or
            marker.transition_id != self.transition_id or marker.attempt_epoch != self.attempt_epoch or
            marker.source_group_id != self.source_group_id or marker.destination_group_id != self.destination_group_id or
            marker.delta_sequence != self.sequence) return error.InvalidBatchRequest;
        const source = @import("../../graph/dag_authority.zig").SourceIdentity;
        const namespace = @import("online_source_contract.zig").namespaceBytes(self.identity_namespace);
        if (roster.source_group != source.override(namespace, self.destination_group_id) or
            !std.mem.eql(u8, namespace[0..8], roster.authority_namespace[0..8]) or
            std.mem.readInt(u64, roster.authority_namespace[8..16], .big) == 0 or
            std.mem.readInt(u64, roster.authority_namespace[16..24], .big) == 0 or
            std.mem.readInt(u64, roster.authority_namespace[8..16], .big) == self.destination_group_id)
            return error.IdentityNamespaceMismatch;
        if (roster.producers.len == 0 or roster.producers.len > 64) return error.InvalidBatchRequest;
        var count: usize = 0;
        for (roster.producers, 0..) |producer, i| {
            if (producer.generation == 0 or producer.name.len == 0 or
                (producer.config_json orelse return error.InvalidBatchRequest).len == 0 or
                !std.meta.eql(producer.table_identity, roster.producers[0].table_identity) or
                producer.edge_types.len == 0) return error.InvalidBatchRequest;
            for (roster.producers[0..i]) |prior| if (std.mem.eql(u8, producer.name, prior.name)) return error.InvalidBatchRequest;
            count += producer.edge_types.len;
            if (count > 64) return error.GraphConstraintCapacity;
            try @TypeOf(producer).requireDomains(producer.edge_types, producer.fields);
        }
        // Apply stores this exact value. A roster above the durable limit
        // must fail before agreement, while the child is still private.
        var buf: [1024]u8 = undefined;
        var size = std.Io.Writer.Discarding.init(&buf);
        std.json.Stringify.value(self, .{ .emit_strings_as_arrays = true }, &size.writer) catch unreachable;
        if (size.fullCount() > max_dag_bytes) return error.GraphConstraintCapacity;
    }

    // Omit unused sidecars on ordinary document imports.
    pub fn nativeJsonSkipField(self: @This(), comptime name: []const u8) bool {
        return (std.mem.eql(u8, name, "vectors") and self.vectors.len == 0) or
            (std.mem.eql(u8, name, "dag_bindings") and self.dag_bindings == null);
    }

    pub fn jsonStringify(self: @This(), writer: anytype) !void {
        try writer.beginObject();
        inline for (@typeInfo(@This()).@"struct".field_names) |name| {
            if (!self.nativeJsonSkipField(name)) {
                try writer.objectField(name);
                try writer.write(@field(self, name));
            }
        }
        try writer.endObject();
    }
};

test "split bootstrap vectors preserve released document-only import envelopes" {
    const a = std.testing.allocator;
    const Released = struct {
        transition_id: u64,
        attempt_epoch: u64,
        source_group_id: u64,
        destination_group_id: u64,
        identity_namespace: doc_identity_mod.Namespace,
        bootstrap_sequence: ?u64,
        operation: enum { bootstrap_chunk, delta, checkpoint },
        sequence: u64,
        previous_sequence: ?u64,
    };
    var current: SplitReplicationContext = .{
        .transition_id = 3,
        .attempt_epoch = 2,
        .source_group_id = 4,
        .destination_group_id = 5,
        .identity_namespace = .{ .table_id = 1, .shard_id = 2, .range_id = 3 },
        .bootstrap_sequence = 0,
    };
    for ([_]SplitReplicationContext.Operation{ .bootstrap_chunk, .delta, .checkpoint }) |operation| {
        current.operation = operation;
        const encoded = try std.json.Stringify.valueAlloc(a, current, .{});
        defer a.free(encoded);
        const legacy = try std.json.parseFromSlice(Released, a, encoded, .{});
        defer legacy.deinit();
        const old_bytes = try std.json.Stringify.valueAlloc(a, legacy.value, .{});
        defer a.free(old_bytes);
        try std.testing.expectEqualSlices(u8, encoded, old_bytes);
        const reopened = try std.json.parseFromSlice(SplitReplicationContext, a, old_bytes, .{});
        defer reopened.deinit();
        try std.testing.expectEqual(operation, reopened.value.operation);
        try std.testing.expectEqual(@as(usize, 0), reopened.value.vectors.len);
    }
    current.operation = .bootstrap_vectors;
    current.vectors = &.{.{ .key = "key", .source = @splat(4), .value = &.{ 0, 128, 255 } }};
    const encoded = try std.json.Stringify.valueAlloc(a, current, .{});
    defer a.free(encoded);
    const reopened = try std.json.parseFromSlice(SplitReplicationContext, a, encoded, .{});
    defer reopened.deinit();
    try std.testing.expectEqualSlices(u8, current.vectors[0].value, reopened.value.vectors[0].value);
}

pub const SplitTransitionMutation = struct {
    pub const Kind = enum {
        prepare,
        start,
        finalize,
        rollback,
        cancel,
    };

    kind: Kind,
    transition_id: u64,
    attempt_epoch: u64,
    destination_group_id: u64,
    split_key: []const u8 = "",
};

/// Private donor-side merge lifecycle mutation. The command is ordered with
/// ordinary data writes in the donor Raft log. A finalized donor is a durable
/// write fence; rollback permits a later transition to start.
pub const MergeSourceTransitionMutation = struct {
    pub const Kind = enum {
        prepare,
        finalize,
        rollback,
    };

    kind: Kind,
    transition_id: u64,
    receiver_group_id: u64,
};

/// Receiver-persisted fencing identity for one copy, ordered by the donor's
/// elected Raft term and then its per-process attempt sequence.
pub const MergeCopyAttempt = @import("relational/integrity/handoff_contract.zig").MergeCopyAttempt;

/// Replay identity for receiver-side merge copy batches. Unlike an ordinary
/// write, these entries must reopen the already-provisioned receiver from its
/// local manifest even while metadata publication is synchronously waiting on
/// the merge. Carrying the identity in every command keeps follower and
/// restart replay independent of the catalog.
pub const MergeReplicationContext = struct {
    transition_id: u64,
    donor_group_id: u64,
    receiver_group_id: u64,
    identity_namespace: doc_identity_mod.Namespace,
    copy_attempt: MergeCopyAttempt = .{},
};

/// Private receiver-side data-Raft checkpoint for a range merge. Document
/// transfer batches are ordinary replicated writes; this record makes the
/// structural phase, receiver range, and donor watermark durable on every
/// receiver replica in the same log order.
pub const MergeReplicationCheckpoint = struct {
    pub const Kind = enum {
        accept,
        begin_copy,
        bootstrap_complete,
        finalize,
        rollback,
        qualify_cutover,
    };

    kind: Kind,
    transition_id: u64,
    donor_group_id: u64,
    receiver_group_id: u64,
    receiver_base_start: []const u8,
    receiver_base_end: []const u8,
    merged_start: []const u8,
    merged_end: []const u8,
    bootstrap_applied_index: u64 = 0,
    copy_attempt: MergeCopyAttempt = .{},
    allow_doc_identity_reassignment: bool = false,
    receiver_identity_reassignment_namespace: ?doc_identity_mod.Namespace = null,
    /// Opt-in immutable source binding for atomic, resumable receiver pages.
    /// Installed by begin_copy or artifact/integrity-aware acceptance;
    /// ordinary checkpoint payloads stay empty.
    page_source: ?@import("merge_page_contract.zig").Source = null,
    page_receiver_namespace: ?doc_identity_mod.Namespace = null,
    /// Exact source layouts installed once with the protocol-15 copy receipt.
    page_source_catalogs: ?@import("artifact_inventory.zig").Catalogs = null,
    /// Statement copies carry the frozen allocator even if no row survives.
    timeline_version_floor: u64 = 0,
    /// Split siblings share an ordinal namespace. Bind the copy to the
    /// other physical owner certified by the frozen donor receipt.
    timeline_sibling_domain: ?[16]u8 = null,
    /// Private, ordered bootstrap step. Never supplied by the batch API.
    timeline_dag_page: ?[]const u8 = null,

    pub fn nativeJsonSkipField(self: @This(), comptime field: []const u8) bool {
        if (std.mem.eql(u8, field, "timeline_sibling_domain")) return self.timeline_sibling_domain == null;
        if (std.mem.eql(u8, field, "timeline_dag_page")) return self.timeline_dag_page == null;
        return std.mem.eql(u8, field, "timeline_version_floor") and self.timeline_version_floor == 0;
    }
};

/// Private data-Raft command used by the distributed transaction protocol.
/// Every value that can affect durable state is carried in the command so
/// replay is deterministic on followers and after restart.
pub const DagDomainPrepare = transactions_mod.DagDomainPrepare;

pub const TransactionMutation = union(enum) {
    /// Retained history coordinates these commands. An external registry
    /// can also retain history, but remains the decision owner in that case.
    pub fn retainedOwner(self: *const TransactionMutation) ?@import("../transaction_completion.zig").RoutedOwner {
        if (self.externalOwner() != null) return null;
        return self.completionOwner();
    }

    pub fn completionOwner(self: *const TransactionMutation) ?@import("../transaction_completion.zig").RoutedOwner {
        return switch (self.*) {
            inline .begin, .prepare, .resolve, .acknowledge_many => |op| op.completion_owner,
            .publish_completion => |op| op.completion_owner,
            .acknowledge, .cleanup => null,
        };
    }

    /// Check the current route for recovery without changing the identity
    /// in the command. Ordered apply verifies the original frozen owner.
    pub fn completionRoutingOwner(self: *const TransactionMutation, epoch: u64) !@import("../transaction_completion.zig").RoutedOwner {
        var owner = self.completionOwner() orelse return error.InvalidHistoryAdmission;
        switch (self.*) {
            .publish_completion, .acknowledge_many => owner.topology_epoch = epoch,
            .resolve => |op| if (op.status == .aborted and op.source_scope != null) {
                owner.topology_epoch = epoch;
            },
            else => {},
        }
        return owner;
    }

    pub fn externalOwner(self: *const TransactionMutation) ?@import("../transactions.zig").ExternalDecisionOwner {
        return switch (self.*) {
            inline .begin, .prepare, .resolve, .acknowledge, .acknowledge_many => |op| op.external_decision_owner,
            .cleanup, .publish_completion => null,
        };
    }

    begin: struct {
        document_revision_scope: ?@import("../document_revision_reservation.zig").Scope = null,
        sql_locks: ?@import("../pessimistic_lock/transaction.zig").Ref = null,
        external_decision_owner: ?@import("../transactions.zig").ExternalDecisionOwner = null,
        ordinary_producer: bool = false,
        legacy_producer: bool = false,
        txn_id: TxnId,
        begin_timestamp: u64,
        created_at_ns: u64,
        topology_epoch: u64,
        /// Long-lived, externally addressable transaction sessions retain a
        /// terminal decision for their full retry window. Anonymous commits
        /// use the shorter ordinary recovery retention.
        retain_terminal: bool = false,
        participants: []const []const u8,
        /// Exact checksummed frozen plan; encoded only as begin_completion_v1.
        completion_admission: ?[]const u8 = null,
        completion_owner: ?@import("../transaction_completion.zig").RoutedOwner = null,
        source_purpose: ?[32]u8 = null,
        source_scope: ?@import("../source_scope.zig").Reference = null,
        source_checkpoint: bool = false,
        source_checkpoint_receipts: bool = false,
    },
    prepare: struct {
        dag_authority_journal: bool = false,
        dag_source_seal_version: ?u64 = null,
        dag_publication_upload: ?@import("artifact_publication_transport.zig").DagSeal = null,
        dag_source_provisional: bool = false,
        replication_source_permit: ?@import("../../api/replication_source_apply.zig").Permit = null,
        document_revision_handoff: ?@import("../document_revision_reservation.zig").Handoff = null,
        publication_capture: ?@import("../../system_catalog/logical_replication_capture.zig").Demand = null,
        txn_id: TxnId,
        topology_epoch: u64,
        dag_domains: []const DagDomainPrepare = &.{},
        external_decision_owner: ?@import("../transactions.zig").ExternalDecisionOwner = null,
        external_activation: bool = false,
        external_vote_admitted_at_ns: u64 = 0,
        ordinary_producer: bool = false,
        legacy_producer: bool = false,
        completion_owner: ?@import("../transaction_completion.zig").RoutedOwner = null,
        source_purpose: ?[32]u8 = null,
        source_scope: ?@import("../source_scope.zig").Reference = null,
        source_checkpoint: ?@import("../source_checkpoint.zig").Command = null,
    },
    resolve: struct {
        statement_abort_group: u64 = 0,
        /// Exact registry decision on a marked participant. Independent of the external version.
        statement_time: ?[16]u8 = null,
        // Coordinator first, then frozen admission order. Followers
        // receive only the time from the retained terminal decision.
        completion_votes: []const [16]u8 = &.{},
        dag_source_acceptances: []const DagSourceAcceptance = &.{},
        dag_authority_terminal_journal: bool = false,
        dag_abort_upload: ?@import("artifact_publication_transport.zig").DagCustody = null,
        dag_publication_cycle: bool = false,
        replication_source_permit: ?@import("../../api/replication_source_apply.zig").Permit = null,
        completion_owner: ?@import("../transaction_completion.zig").RoutedOwner = null,
        source_purpose: ?[32]u8 = null,
        source_scope: ?@import("../source_scope.zig").Reference = null,
        txn_id: TxnId,
        status: TxnStatus,
        commit_version: u64,
        external_decision_owner: ?@import("../transactions.zig").ExternalDecisionOwner = null,
    },
    /// Private completion controls, isolated from row effects.
    publish_completion: struct {
        txn_id: TxnId,
        completion_owner: @import("../transaction_completion.zig").RoutedOwner,
        certificate: []const u8 = "",
        release: ?CompletionRelease = null,
        ordinary_release: ?@import("../transaction_completion.zig").OrdinaryRelease = null,
    },
    /// Coordinator-side acknowledgement that one participant has durably
    /// learned the terminal decision. This must be ordered by coordinator
    /// Raft rather than written by a replica-local recovery worker.
    acknowledge: struct {
        external_decision_owner: ?@import("../transactions.zig").ExternalDecisionOwner = null,
        txn_id: TxnId,
        participant: []const u8,
    },
    /// A bounded coordinator acknowledgement set, replicated atomically after
    /// each member has independently proved terminal resolution.
    acknowledge_many: struct {
        completion_owner: ?@import("../transaction_completion.zig").RoutedOwner = null,
        dag_receipt_release: ?DagReceiptReleaseControl = null,
        replication_source_ack: ?@import("../../api/replication_source_apply.zig").AckCompletion = null,
        external_decision_owner: ?@import("../transactions.zig").ExternalDecisionOwner = null,
        txn_id: TxnId,
        participants: []const []const u8,
    },
    /// Deterministic coordinator/participant metadata cleanup. The cutoff is
    /// carried in the command so every replica evaluates the same predicate.
    cleanup: struct {
        txn_id: TxnId,
        cutoff_timestamp: u64,
        retained_cutoff_timestamp: u64,
    },
};

pub const DagReceiptReleaseControl = struct {
    commit_version: u64,
    upload: ?@import("artifact_publication_transport.zig").DagCustody,

    pub fn validate(self: DagReceiptReleaseControl, id: TxnId) !void {
        if (self.commit_version == 0) return error.InvalidBatchRequest;
        if (self.upload) |upload| {
            if (upload.created_index == 0 or !std.mem.eql(u8, &upload.transactionId(), &id)) return error.InvalidBatchRequest;
        }
    }
};

/// The ordered command owns version semantics, including during WAL/Raft
/// replay. `admit_current` is local ingress only; absent private wire fields
/// decode as legacy. The admission timestamp is separate from the revision.
pub const DocumentVersionScheme = enum { legacy, revision_v1, admit_current };

/// Process-local receiver of a write's per-item seed outcomes (#1791). The
/// proposing Raft leader reports the outcomes of its seed preparation packet
/// (`{"seeds":[...]}` items, as JSON) through it, and a forwarding receiver
/// relays them. Borrowed for the synchronous call: never serialized (it
/// encodes as null and refuses a non-null decode).
pub const SeedReportSink = struct {
    ptr: *anyopaque,
    report: *const fn (ptr: *anyopaque, seeds_json: []const u8) void,

    pub fn jsonStringify(_: @This(), jw: anytype) !void {
        try jw.write(null);
    }
    pub fn jsonParse(_: std.mem.Allocator, source: anytype, _: std.json.ParseOptions) !@This() {
        try source.skipValue();
        return error.UnexpectedToken;
    }
    pub fn jsonParseFromValue(_: std.mem.Allocator, _: std.json.Value, _: std.json.ParseOptions) !@This() {
        return error.UnexpectedToken;
    }
};

pub const BatchRequest = struct {
    // The default struct parser reserves temporaries for every control in
    // one stack frame. Decode a single field per call so a small replay
    // packet also fits on a normal storage-worker stack in checked builds.
    pub fn jsonParse(alloc: std.mem.Allocator, source: anytype, options: std.json.ParseOptions) !BatchRequest {
        if (try source.next() != .object_begin) return error.UnexpectedToken;
        var result: BatchRequest = .{};
        const Field = std.meta.FieldEnum(BatchRequest);
        var seen: std.EnumSet(Field) = .{};
        while (true) {
            const token = try @import("antfly-json").internal.nextKey(source, alloc, options.max_value_len.?);
            const name = switch (token) {
                .object_end => return result,
                inline .string, .allocated_string => |s| s,
                else => return error.UnexpectedToken,
            };
            const field = std.meta.stringToEnum(Field, name);
            if (token == .allocated_string) alloc.free(token.allocated_string);
            if (field) |key| {
                const duplicate = seen.contains(key);
                if (duplicate and options.duplicate_field_behavior == .@"error") return error.DuplicateField;
                switch (key) {
                    inline else => |tag| try parseField(@tagName(tag), &result, alloc, source, options, !duplicate or options.duplicate_field_behavior == .use_last),
                }
                seen.insert(key);
            } else if (options.ignore_unknown_fields) {
                try source.skipValue();
            } else return error.UnknownField;
        }
    }

    noinline fn parseField(comptime name: []const u8, result: *BatchRequest, alloc: std.mem.Allocator, source: anytype, options: std.json.ParseOptions, keep: bool) !void {
        const value = try @import("antfly-json").internal.innerParse(@FieldType(BatchRequest, name), alloc, source, options);
        if (keep) @field(result, name) = value;
    }

    /// See `SeedReportSink`; set only on a single-group public write.
    seed_report: ?SeedReportSink = null,
    graph_preparation: ?@import("prepared_graph_effects.zig").Admission = null,
    /// Private owner-leader checked lock control; never public batch JSON.
    sql_lock: ?@import("../pessimistic_lock/control.zig").Command = null,
    /// Trusted origin carried by a separate private versioned envelope.
    /// Public mutation promotion and older transport preserve unlabelled.
    source_producer: @import("../source_producer_policy.zig").Producer = .unlabelled,
    /// Private ordered curator decision; never accepted from public batch JSON.
    resolver_review: ?@import("resolver_review.zig").Command = null,
    /// Trusted ingress attaches a signed write principal and the admission
    /// instant after authenticating the live request. Replicas verify against
    /// that committed instant so delayed Raft replay is deterministic.
    /// Public batch JSON never accepts these fields.
    row_policy_principal_proof: []const u8 = "",
    row_policy_database: []const u8 = "",
    row_policy_admitted_at_seconds: i64 = 0,
    /// Private statement-produced effects and independently signed native
    /// preparation grant. Public mutation JSON cannot populate these fields.
    trigger_receipts: []const @import("../../sql/trigger_handoff.zig").Receipt = &.{},
    trigger_preparation_proof: []const u8 = "",
    trigger_preparation_group_id: u64 = 0,
    trigger_preparation_command_digest: ?[32]u8 = null,
    trigger_preparation_admitted_at_seconds: i64 = 0,

    normalized_graph_rows: bool = false,
    /// Exact metadata read-index snapshot fetched and validated by the owner
    /// leader before proposal. Followers consume these committed bytes locally;
    /// they must never perform metadata IO from deterministic Raft apply.
    row_policy_install_bundle: []const u8 = "",
    range_guards: []const @import("../range_protection.zig").Proof = &.{},
    /// Internal replicated capability activation. Never accepted by public JSON.
    activate_range_tracking: bool = false,
    /// Internal schema epoch fence shared by document and relational writes.
    /// Never accepted from public batch JSON.
    schema_version: ?u32 = null,
    /// Private, replicated source-retention lifecycle. Never accepted by public JSON.
    online_source: ?@import("online_source_contract.zig").Command = null,
    /// Ordered complete artifact catalog; accepted only by private Raft ingress.
    artifact_catalog: ?@import("artifact_inventory.zig").Command = null,
    dag_source_fence: ?@import("../../graph/dag_authority.zig").SourceFenceCommand = null,
    /// Leader-planned context-dependency effects or delivered change notices
    /// (see enrichment/context_dependency_command.zig). Private Raft ingress
    /// only; replicas validate the read set and apply verbatim.
    context_dependency: ?@import("enrichment/context_dependency_command.zig").Command = null,
    /// Private grouped-source control; public batch JSON cannot populate it.
    group_source: ?@import("group_source_contract.zig").Command = null,
    /// Exact producer result; only authenticated owner-leader Raft ingress.
    artifact_publication: ?@import("artifact_publication.zig").Command = null,
    /// Bounded authenticated upload stages for a large ordered publication.
    /// Only the owner leader proposes these private controls.
    artifact_publication_transport: ?@import("artifact_publication_transport.zig").Request = null,
    /// Ordered publication semantics selected after data-Raft activation.
    bind_context_artifact_output: bool = false,
    record_context_artifact_audience: bool = false,
    /// Leader-planned LEANN graph record (see storage/leann_replica.zig).
    /// Only the owner leader proposes it; replicas persist the committed
    /// bytes and apply them verbatim in log order. Never public JSON.
    leann_record: ?LeannRecordCommand = null,
    /// Private replicated hidden-owner lifecycle; public JSON cannot set it.
    restore_staging: ?@import("restore_staging_contract.zig").Control = null,
    restore_staging_scope: ?[32]u8 = null,
    /// Private metadata lookup identity, authenticated together with the scope.
    restore_staging_plan_id: ?[16]u8 = null,
    /// Authenticated owner lifecycle control; never populated by public JSON.
    relational_topology: ?@import("relational/integrity/topology_contract.zig").Command = null,
    /// Bounded, exact-CAS inverse-reference cleanup after generation retirement.
    /// Only the current owner leader may propose this private Raft command.
    relational_generation_gc: ?@import("relational/integrity/generation_retirement.zig").GcCommand = null,
    /// Metadata-authorized policy generation identifier. The Raft payload
    /// never contains caller-supplied policy expressions or role claims.
    row_policy_publication: ?@import("../../system_catalog/policies.zig").InstallRequest = null,
    relational_schema_version: ?u32 = null,
    /// Internal coordinator evidence; never populated from public request JSON.
    relational_integrity_generation_set: ?[32]u8 = null,
    /// Authenticated administrative repair, still subject to integrity checks.
    relational_repair: bool = false,
    writes: []const BatchWrite = &.{},
    deletes: []const []const u8 = &.{},
    transforms: []const DocumentTransform = &.{},
    /// Private owner-leader maintenance: one bounded durable endpoint page.
    graph_endpoint_cleanup: bool = false,
    /// Exact leader-selected effects; replicas must never replan this page.
    graph_endpoint_cleanup_planned: bool = false,
    graph_endpoint_cleanup_guards: []const @import("../graph_cleanup_contract.zig").Guard = &.{},
    graph_writes: []const GraphEdgeWrite = &.{},
    graph_deletes: []const GraphEdgeDelete = &.{},
    predicates: []const TransactionVersionPredicate = &.{},
    /// Internal transaction-only effects; never accepted from public batch JSON.
    integrity: []const TransactionIntegrityOperation = &.{},
    integrity_commands: []const @import("relational/integrity/contract.zig").Command = &.{},
    relational_activation: ?@import("relational/integrity/activation_contract.zig").Command = null,
    relational_retirement: ?@import("relational/integrity/retirement_contract.zig").Command = null,
    relational_index_maintenance: ?@import("relational/indexes/maintenance_contract.zig").Command = null,
    /// Private ordered owner control. Never admitted from public batch JSON.
    relational_index_owner_control: ?@import("relational/indexes/raft_contract.zig").Command = null,
    timestamp_ns: u64 = 0,
    /// `admit_current` is local admission only. Persisted commands explicitly
    /// select revision_v1; an absent wire field always decodes as legacy.
    document_version_scheme: DocumentVersionScheme = .admit_current,
    sync_level: SyncLevel = .write,
    commit_requires: ?CommitRequires = null,
    /// Private immutable producer effects. Never accepted by public codecs.
    prepared_enrichments_json: ?[]const u8 = null,
    /// Internal single-participant transaction contract. Transform expansion
    /// still runs under the DB apply lock, but the batch is rejected before
    /// mutation if it would emit graph projection deltas that the distributed
    /// transaction intent format cannot represent.
    reject_graph_transform_projections: bool = false,
    /// Internal data-Raft transition state. Public batch parsing never sets it.
    split_checkpoint: ?SplitReplicationCheckpoint = null,
    /// Internal identity context for writes to an unpublished split destination.
    split_replication: ?SplitReplicationContext = null,
    /// Internal source lifecycle mutation. It must be ordered with data writes.
    split_transition: ?SplitTransitionMutation = null,
    /// Internal merge-donor lifecycle mutation. It must be ordered with data
    /// writes so finalize creates an exact replicated source fence.
    merge_source_transition: ?MergeSourceTransitionMutation = null,
    /// Internal receiver merge lifecycle. Public batch parsing never sets it.
    merge_checkpoint: ?MergeReplicationCheckpoint = null,
    /// Internal identity context for receiver-side merge copy and rollback
    /// batches. Public batch parsing never sets it.
    merge_replication: ?MergeReplicationContext = null,
    /// One exact timestamp (or explicit absence) per ordered merge write.
    /// Only the typed merge envelope can populate these during replay.
    timeline_merge_timestamps: []const ?@import("merge_contract.zig").TimelineTimestamp = &.{},
    /// Optional parallel array, one complete set per ordered merge write.
    /// Generic ingress and publication channels never populate this field.
    timeline_merge_vectors: []const []const @import("merge_contract.zig").TimelineVector = &.{},
    /// Separate effect-bearing command; never combined with a checkpoint.
    merge_page: ?@import("merge_page_contract.zig").Command = null,
    /// Private ordered receiver-local certification of one imported proof.
    /// Public batch JSON never accepts this control.
    merge_proof_adoption: ?@import("merge_proof_adoption.zig").Command = null,
    /// Authoritative document-scoped store rows, not original write inputs.
    /// Ordered after primary copy and before the receiver completion checkpoint.
    merge_artifacts: []const BatchWrite = &.{},
    /// Internal 2PC phase. Public batch parsing never accepts this field.
    transaction: ?TransactionMutation = null,
    logical_publication_control: ?@import("../../system_catalog/logical_replication_capture.zig").Control = null,
    logical_publication_gc: ?@import("../../system_catalog/logical_replication_publisher.zig").GcPermission = null,

    /// Producer classification is independent of write options such as
    /// direct enrichment. An additional option never removes row authority.
    pub fn containsOrdinaryRows(self: *const @This()) bool {
        return (self.source_producer == .ordinary or self.source_producer == .unlabelled) and
            (self.writes.len != 0 or self.deletes.len != 0 or self.transforms.len != 0);
    }

    /// Restrict application decisions that cover only the ordinary document
    /// mutation. Private control or effect fields must use their own path.
    /// An identified client may require the owner to freeze a direct
    /// enrichment packet. The packet itself and every internal effect
    /// remain owner-only. Keep the requirement in the request fingerprint.
    pub fn hasOnlyIdentifiedDocumentEffects(self: @This()) bool {
        var rows = self;
        if (rows.commit_requires == .direct_enrichments) rows.commit_requires = null;
        return rows.hasOnlyOrdinaryDocumentEffects();
    }

    pub fn hasOnlyOrdinaryDocumentEffects(self: @This()) bool {
        if (!self.containsOrdinaryRows()) return false;
        const rows: @This() = .{
            .writes = self.writes,
            .deletes = self.deletes,
            .transforms = self.transforms,
            .source_producer = self.source_producer,
            .timestamp_ns = self.timestamp_ns,
            .sync_level = self.sync_level,
            .document_version_scheme = self.document_version_scheme,
        };
        inline for (@typeInfo(@This()).@"struct".field_names) |name| {
            const actual = @field(self, name);
            const expected = @field(rows, name);
            if (comptime @typeInfo(@TypeOf(actual)) == .pointer and @typeInfo(@TypeOf(actual)).pointer.size == .slice) {
                if (actual.len != expected.len) return false;
            } else if (!std.meta.eql(actual, expected)) return false;
        }
        return true;
    }

    /// Freeze an ingress default only when the request carries row effects.
    /// Explicit replay/import schemes retain their original contract, while
    /// effect-free controls never acquire a document revision envelope.
    pub fn admittedDocumentVersionScheme(self: @This(), revisions_supported: bool) DocumentVersionScheme {
        if (self.document_version_scheme != .admit_current) return self.document_version_scheme;
        // Logical replication grants bind the original prepare, including
        // its document-version scheme.
        if (self.transaction) |command| if (command == .prepare and
            (command.prepare.publication_capture != null or command.prepare.replication_source_permit != null))
            return self.document_version_scheme;
        // Planned graph cleanup carries only independently guarded internal
        // retirement keys. Its hint never authorizes user row deletion.
        const row_effects = !self.graph_endpoint_cleanup and (self.writes.len != 0 or self.deletes.len != 0 or self.transforms.len != 0);
        return if (revisions_supported and row_effects) .revision_v1 else .legacy;
    }

    /// Phase-two activation may use the already admitted external owner only
    /// when it carries no new effects. Check every field so newly introduced
    /// mutation channels cannot accidentally inherit this control authority.
    pub fn replicationSourcePermit(self: @This()) ?@import("../../api/replication_source_apply.zig").Permit {
        return switch (self.transaction orelse return null) {
            .prepare => |command| command.replication_source_permit,
            .resolve => |command| command.replication_source_permit,
            .acknowledge_many => |command| if (command.replication_source_ack) |ack| ack.permit else null,
            else => null,
        };
    }

    pub fn externalActivationOwner(self: @This()) ?@import("../transactions.zig").ExternalDecisionOwner {
        const transaction = self.transaction orelse return null;
        if (transaction != .prepare or !transaction.prepare.external_activation or transaction.prepare.document_revision_handoff != null) return null;
        const owner = transaction.prepare.external_decision_owner orelse return null;
        if (!self.hasNoExternalControlEffects()) return null;
        return owner;
    }

    pub fn externalDecisionControlOwner(self: @This()) ?@import("../transactions.zig").ExternalDecisionOwner {
        const transaction = self.transaction orelse return null;
        const owner = switch (transaction) {
            .prepare => return self.externalActivationOwner(),
            .resolve => |value| value.external_decision_owner,
            .acknowledge => |value| value.external_decision_owner,
            .acknowledge_many => |value| value.external_decision_owner,
            else => null,
        } orelse return null;
        if (!self.hasNoExternalControlEffects()) return null;
        return owner;
    }

    pub fn timelineDocument(self: *const @This(), i: usize) @import("merge_contract.zig").TimelineDocument {
        return .{
            .key = self.writes[i].key,
            .value = self.writes[i].value,
            .timestamp = self.timeline_merge_timestamps[i],
            .vectors = if (self.timeline_merge_vectors.len == 0) &.{} else self.timeline_merge_vectors[i],
        };
    }

    /// An ordered range copy is not an ordinary document write. Permit only
    /// a checkpoint or one kind of raw page under the explicit copy fence.
    pub fn requireTimelineMerge(self: @This()) !void {
        const context = self.merge_replication orelse return error.InvalidBatchRequest;
        if (self.timestamp_ns == 0 or self.sync_level != .write or self.transaction != null or
            context.transition_id == 0 or context.donor_group_id == 0 or context.receiver_group_id == 0 or
            context.donor_group_id == context.receiver_group_id or context.copy_attempt.sequence == 0 or
            context.copy_attempt.donor_term == 0) return error.InvalidBatchRequest;
        var rest = self;
        rest.merge_checkpoint = null;
        rest.merge_replication = null;
        if (self.timeline_merge_timestamps.len != self.writes.len) return error.InvalidBatchRequest;
        rest.timeline_merge_timestamps = &.{};
        if (self.timeline_merge_vectors.len != 0 and self.timeline_merge_vectors.len != self.writes.len) return error.InvalidBatchRequest;
        rest.timeline_merge_vectors = &.{};
        rest.writes = &.{};
        rest.deletes = &.{};
        if (rest.source_producer == .ordinary) rest.source_producer = .unlabelled;
        if (!rest.hasNoExternalControlEffects()) return error.InvalidBatchRequest;
        if (self.merge_checkpoint) |checkpoint| {
            if (self.writes.len != 0 or self.deletes.len != 0) return error.InvalidBatchRequest;
            _ = try @import("merge_contract.zig").TimelineCopy.fromCheckpoint(checkpoint, context, .{
                .start = checkpoint.receiver_base_start,
                .end = checkpoint.receiver_base_end,
            });
            return;
        }
        if ((self.writes.len == 0) == (self.deletes.len == 0)) return error.InvalidBatchRequest;
        const keys = @import("../internal_keys.zig");
        const limits = @import("merge_contract.zig").TimelineDocument;
        if (self.writes.len > limits.max_rows or self.deletes.len > limits.max_rows) return error.InvalidBatchRequest;
        for (self.deletes, 0..) |document, i| {
            if (document.len == 0 or document.len > limits.max_cursor_bytes or
                keys.isMutationMetadataKey(document) or keys.isControlRecordKey(document) or
                (i != 0 and !std.mem.lessThan(u8, self.deletes[i - 1], document))) return error.InvalidBatchRequest;
        }
        var vector_count: usize = 0;
        var bytes: usize = 0;
        for (self.writes, 0..) |row, i| {
            const document = self.timelineDocument(i);
            vector_count +|= document.vectors.len;
            if (vector_count > limits.max_vectors) return error.InvalidBatchRequest;
            bytes +|= document.transferSize();
            if (bytes > limits.max_row_bytes or (self.writes.len > 1 and bytes > limits.max_bytes)) return error.InvalidBatchRequest;
            if (row.key.len == 0 or row.key.len > limits.max_cursor_bytes or
                keys.isMutationMetadataKey(row.key) or keys.isControlRecordKey(row.key) or
                row.prepared_domain != null or row.json_null_fields.len != 0 or
                (i != 0 and !std.mem.lessThan(u8, self.writes[i - 1].key, row.key))) return error.InvalidBatchRequest;
        }
        if (self.timeline_merge_vectors.len != 0 and vector_count == 0) return error.InvalidBatchRequest;
    }

    /// Only an ordinary participant ACK can enter the local transaction
    /// dispatcher without a route or an ordered apply receipt. A restore
    /// uses its own descriptor and plan checks.
    pub fn validateLocalParticipantAcknowledgement(self: @This()) !bool {
        if (self.restore_staging_scope != null) return false;
        switch (self.transaction orelse return false) {
            .acknowledge => |ack| if (ack.external_decision_owner != null) return error.InvalidTxnRequest,
            .acknowledge_many => |ack| if (ack.external_decision_owner != null or ack.completion_owner != null or
                ack.replication_source_ack != null or ack.dag_receipt_release != null or
                ack.participants.len == 0 or ack.participants.len > 64) return error.InvalidTxnRequest,
            else => return false,
        }
        if (!self.hasNoExternalControlEffects()) return error.InvalidTxnRequest;
        return true;
    }

    pub fn validateMergeCutoverReceipt(self: @This()) !bool {
        const checkpoint = self.merge_checkpoint orelse return false;
        if (checkpoint.kind != .qualify_cutover) return false;
        var rest = self;
        rest.merge_checkpoint = null;
        rest.merge_replication = null;
        if (self.transaction != null or !rest.hasNoExternalControlEffects() or
            checkpoint.page_source != null or checkpoint.page_receiver_namespace != null or
            checkpoint.page_source_catalogs != null)
            return error.InvalidBatchRequest;
        return true;
    }

    fn hasNoExternalControlEffects(self: @This()) bool {
        if (self.source_producer != .unlabelled) return false;
        inline for (@typeInfo(@This()).@"struct".field_names) |name| {
            // The scheme only interprets row effects, all of which this guard
            // independently rejects. Control-only retries cannot change the
            // revision mode frozen by the original prepare.
            if (comptime std.mem.eql(u8, name, "document_version_scheme")) continue;
            if (comptime std.mem.eql(u8, name, "transaction") or
                std.mem.eql(u8, name, "timestamp_ns") or std.mem.eql(u8, name, "sync_level")) continue;
            if (comptime std.mem.eql(u8, name, "source_producer")) continue;
            const value = @field(self, name);
            switch (@typeInfo(@TypeOf(value))) {
                .optional => if (value != null) return false,
                .pointer => |info| {
                    if (comptime info.size != .slice) @compileError("activation must classify new batch field: " ++ name);
                    if (value.len != 0) return false;
                },
                .bool => if (value) return false,
                .int => if (value != 0) return false,
                else => @compileError("activation must classify new batch field: " ++ name),
            }
        }
        return true;
    }

    pub fn requireAtomicIntentShape(self: @This()) !void {
        if (!self.reject_graph_transform_projections or self.restore_staging_scope != null or self.restore_staging_plan_id != null) return error.InvalidBatchRequest;
        if (self.source_producer != .unlabelled and self.source_producer != .ordinary) return error.InvalidBatchRequest;
        inline for (@typeInfo(@This()).@"struct".field_names) |name| {
            if (comptime @hasField(TransactionIntentRequest, name) or std.mem.eql(u8, name, "sync_level") or std.mem.eql(u8, name, "reject_graph_transform_projections")) continue;
            // The caller owns the synchronous reply sink. It carries no intent
            // fields and is omitted from both the owner wire and transaction state.
            if (comptime std.mem.eql(u8, name, "source_producer") or std.mem.eql(u8, name, "seed_report")) continue;
            const value = @field(self, name);
            switch (@typeInfo(@TypeOf(value))) {
                .optional => if (value != null) return error.InvalidBatchRequest,
                .pointer => |info| {
                    if (comptime info.size != .slice) @compileError("atomic endpoint must classify batch field: " ++ name);
                    if (value.len != 0) return error.InvalidBatchRequest;
                },
                .bool => if (value) return error.InvalidBatchRequest,
                .int => if (value != 0) return error.InvalidBatchRequest,
                else => @compileError("atomic endpoint must classify batch field: " ++ name),
            }
        }
    }

    pub fn jsonStringify(self: @This(), jw: anytype) !void {
        @setEvalBranchQuota(2000);
        try jw.beginObject();
        inline for (comptime std.meta.fieldNames(@This())) |reflected_name| {
            // Process-local; the wire carries no field for it.
            if (comptime std.mem.eql(u8, reflected_name, "seed_report")) continue;
            if (comptime std.mem.eql(u8, reflected_name, "timeline_merge_timestamps") or std.mem.eql(u8, reflected_name, "timeline_merge_vectors")) {
                if (@field(self, reflected_name).len != 0) {
                    try jw.objectField(reflected_name);
                    try jw.write(@field(self, reflected_name));
                }
                continue;
            }
            // Old typed readers expect this field to be absent from legacy
            // batches. The versioned envelopes carry it only when selected.
            if (comptime std.mem.eql(u8, reflected_name, "bind_context_artifact_output") or
                std.mem.eql(u8, reflected_name, "record_context_artifact_audience"))
            {
                if (@field(self, reflected_name)) {
                    try jw.objectField(reflected_name);
                    try jw.write(true);
                }
                continue;
            }
            try jw.objectField(reflected_name);
            if (comptime std.mem.eql(u8, reflected_name, "relational_integrity_generation_set") or std.mem.eql(u8, reflected_name, "restore_staging_scope") or std.mem.eql(u8, reflected_name, "restore_staging_plan_id")) {
                if (@field(self, reflected_name)) |digest| {
                    try jw.beginArray();
                    for (digest) |byte| try jw.write(byte);
                    try jw.endArray();
                } else try jw.write(null);
            } else if (comptime std.mem.eql(u8, reflected_name, "merge_page")) {
                // The same bounded chunk encoding crosses HTTP, native replay
                // and projection storage; never expand payload bytes to nodes.
                try jw.write(self.merge_page);
            } else if (comptime std.mem.eql(u8, reflected_name, "split_checkpoint") or
                std.mem.eql(u8, reflected_name, "split_transition") or
                std.mem.eql(u8, reflected_name, "merge_checkpoint") or
                std.mem.eql(u8, reflected_name, "merge_artifacts"))
            {
                // Lifecycle ranges and physical artifacts are opaque bytes,
                // including when replayed through the native HA envelope.
                try @import("relational/integrity/json.zig").write(@field(self, reflected_name), jw);
            } else if (comptime std.mem.eql(u8, reflected_name, "writes") or std.mem.eql(u8, reflected_name, "deletes")) {
                // Final transaction effects can contain binary private keys
                // and values in live HA as well as staged restore. Preserve
                // those bytes without expanding ordinary JSON primary rows.
                try jw.beginArray();
                for (@field(self, reflected_name)) |item| {
                    const key = if (comptime std.mem.eql(u8, reflected_name, "writes")) item.key else item;
                    if (std.mem.startsWith(u8, key, "\x00\x00__metadata__:"))
                        try @import("relational/integrity/json.zig").write(item, jw)
                    else
                        try jw.write(item);
                }
                try jw.endArray();
            } else if (@TypeOf(jw) == *std.json.Stringify) {
                try @import("antfly-json").internal.write(jw, &@field(self, reflected_name));
            } else try jw.write(@field(self, reflected_name));
        }
        try jw.endObject();
    }
};

/// Promote a borrowed public view without copying or granting private authority.
/// The caller retains every buffer through the synchronous mutation call.
pub fn fromPublicMutation(req: @import("mutation_values.zig").PublicBatchRequest) BatchRequest {
    return .{ .writes = req.writes, .deletes = req.deletes, .transforms = req.transforms, .graph_writes = req.graph_writes, .graph_deletes = req.graph_deletes, .sync_level = req.sync_level, .commit_requires = req.commit_requires };
}

pub fn validateMergeArtifacts(req: BatchRequest) !void {
    if (req.merge_artifacts.len == 0) return;
    if (req.graph_endpoint_cleanup) return validateGraphEndpointCleanupCommand(req);
    if (req.merge_replication == null or req.merge_checkpoint != null or
        req.split_checkpoint != null or req.split_replication != null or
        req.split_transition != null or req.merge_source_transition != null or
        req.writes.len != 0 or req.deletes.len != 0 or req.transaction != null or
        req.transforms.len != 0 or req.predicates.len != 0 or
        req.graph_writes.len != 0 or req.graph_deletes.len != 0)
        return error.InvalidBatchRequest;
    const keys = @import("../internal_keys.zig");
    for (req.merge_artifacts) |row| {
        if (!keys.isGraphEdgeArtifactKey(row.key) and !keys.isEmbeddingArtifactKey(row.key) and
            !keys.isDerivedEmbeddingArtifactKey(row.key) and !keys.isAssetArtifactKey(row.key) and
            !keys.isGraphRetirementKey(row.key) and !keys.isGraphGlobalEdgeContenderKey(row.key) and
            !keys.isGraphEdgeTtlLifetimeKey(row.key) and !keys.isGraphEdgeTtlTombstoneKey(row.key))
            return error.InvalidBatchRequest;
        if (keys.isGraphRetirementKey(row.key)) _ = @import("../graph_cleanup_contract.zig").retirementGeneration(row.value) catch return error.InvalidBatchRequest;
    }
}

pub const GraphEdgeWrite = graph_edge_types.GraphEdgeWrite;
pub const GraphEdgeDelete = graph_edge_types.GraphEdgeDelete;

pub const IndexKind = enum {
    full_text,
    dense_vector,
    sparse_vector,
    graph,
    algebraic,
};

pub const IndexPublicationPolicy = enum {
    progressive,
    atomic,
};

pub fn indexPublicationPolicy(alloc: Allocator, cfg: IndexConfig) !IndexPublicationPolicy {
    if (cfg.kind != .dense_vector and cfg.kind != .sparse_vector) return .atomic;
    const Parsed = struct {
        publication_policy: ?IndexPublicationPolicy = null,
    };
    var parsed = try record_reader.parseFromSlice(Parsed, alloc, cfg.config_json, .{
        .ignore_unknown_fields = true,
    });
    defer parsed.deinit();
    return parsed.value.publication_policy orelse .progressive;
}

test "embeddings publication policy defaults progressive and preserves atomic" {
    const progressive = IndexConfig{
        .name = "progressive",
        .kind = .dense_vector,
        .config_json = "{\"field\":\"embedding\",\"dims\":3}",
    };
    try std.testing.expectEqual(IndexPublicationPolicy.progressive, try indexPublicationPolicy(std.testing.allocator, progressive));

    var atomic = progressive;
    atomic.config_json = "{\"field\":\"embedding\",\"dims\":3,\"publication_policy\":\"atomic\"}";
    try std.testing.expectEqual(IndexPublicationPolicy.atomic, try indexPublicationPolicy(std.testing.allocator, atomic));
}

pub const IndexConfig = struct {
    name: []const u8,
    kind: IndexKind,
    config_json: []const u8,
    coverage_generation: u64 = 0,
    // Internal semantic identity, validated and computed once when the config
    // enters the catalog. It is derived metadata and is not serialized.
    coverage_config_fingerprint: ?u64 = null,

    pub fn clone(alloc: Allocator, cfg: IndexConfig) !IndexConfig {
        const name = try alloc.dupe(u8, cfg.name);
        errdefer alloc.free(name);
        return .{
            .name = name,
            .kind = cfg.kind,
            .config_json = try alloc.dupe(u8, cfg.config_json),
            .coverage_generation = cfg.coverage_generation,
            .coverage_config_fingerprint = cfg.coverage_config_fingerprint,
        };
    }

    pub fn deinit(self: *IndexConfig, alloc: Allocator) void {
        alloc.free(self.name);
        alloc.free(self.config_json);
        self.* = undefined;
    }
};

pub const PublicIndexConfig = struct {
    name: []const u8,
    kind: IndexKind,
    config_json: []const u8,
};

pub fn publicIndexConfigsAlloc(alloc: Allocator, configs: []const IndexConfig) ![]PublicIndexConfig {
    const public_configs = try alloc.alloc(PublicIndexConfig, configs.len);
    for (configs, 0..) |cfg, i| {
        public_configs[i] = .{
            .name = cfg.name,
            .kind = cfg.kind,
            .config_json = cfg.config_json,
        };
    }
    return public_configs;
}

pub fn indexConfigHash(cfg: IndexConfig) u64 {
    var hasher = std.hash.Wyhash.init(0x41504a4346470001);
    hashLengthPrefixedBytes(&hasher, cfg.name);
    hashLengthPrefixedBytes(&hasher, @tagName(cfg.kind));
    hashLengthPrefixedBytes(&hasher, cfg.config_json);
    return hasher.final();
}

fn hashLengthPrefixedBytes(hasher: *std.hash.Wyhash, bytes: []const u8) void {
    var len_buf: [8]u8 = undefined;
    std.mem.writeInt(u64, &len_buf, bytes.len, .little);
    hasher.update(&len_buf);
    hasher.update(bytes);
}

pub fn freeIndexConfigs(alloc: Allocator, configs: []IndexConfig) void {
    for (configs) |*cfg| cfg.deinit(alloc);
    if (configs.len > 0) alloc.free(configs);
}

pub const EnrichmentKind = enum {
    chunk,
    asset,
    embedding,
    group,
};

pub const ArtifactKind = enum {
    chunk,
    asset,
    embedding,
};

pub const ArtifactSourceRef = struct {
    kind: ArtifactKind,
    name: []u8,
    chunk_id: ?u32 = null,
    window_index: ?u32 = null,
    unit_id: ?[]u8 = null,

    pub fn clone(self: ArtifactSourceRef, alloc: Allocator) !ArtifactSourceRef {
        const name = try alloc.dupe(u8, self.name);
        errdefer alloc.free(name);
        return .{
            .kind = self.kind,
            .name = name,
            .chunk_id = self.chunk_id,
            .window_index = self.window_index,
            .unit_id = if (self.unit_id) |unit_id| try alloc.dupe(u8, unit_id) else null,
        };
    }

    pub fn deinit(self: *ArtifactSourceRef, alloc: Allocator) void {
        alloc.free(self.name);
        if (self.unit_id) |unit_id| alloc.free(unit_id);
        self.* = undefined;
    }
};

pub const ArtifactRef = struct {
    document_id: []u8,
    name: []u8,
    kind: ArtifactKind,
    chunk_id: ?u32 = null,
    window_index: ?u32 = null,
    unit_id: ?[]u8 = null,
    source: ?ArtifactSourceRef = null,
    revision: ?[]u8 = null,
    derivation_revision: ?[]u8 = null,

    pub fn clone(self: ArtifactRef, alloc: Allocator) !ArtifactRef {
        const document_id = try alloc.dupe(u8, self.document_id);
        errdefer alloc.free(document_id);
        const name = try alloc.dupe(u8, self.name);
        errdefer alloc.free(name);
        const unit_id = if (self.unit_id) |id| try alloc.dupe(u8, id) else null;
        errdefer if (unit_id) |id| alloc.free(id);
        const revision = if (self.revision) |value| try alloc.dupe(u8, value) else null;
        errdefer if (revision) |value| alloc.free(value);
        const derivation_revision = if (self.derivation_revision) |value| try alloc.dupe(u8, value) else null;
        errdefer if (derivation_revision) |value| alloc.free(value);
        return .{
            .revision = revision,
            .derivation_revision = derivation_revision,
            .document_id = document_id,
            .name = name,
            .kind = self.kind,
            .chunk_id = self.chunk_id,
            .window_index = self.window_index,
            .unit_id = unit_id,
            .source = if (self.source) |source| try source.clone(alloc) else null,
        };
    }

    pub fn deinit(self: *ArtifactRef, alloc: Allocator) void {
        alloc.free(self.document_id);
        alloc.free(self.name);
        if (self.revision) |value| alloc.free(value);
        if (self.derivation_revision) |value| alloc.free(value);
        if (self.unit_id) |unit_id| alloc.free(unit_id);
        if (self.source) |*source| source.deinit(alloc);
        self.* = undefined;
    }
};

pub const EnrichmentConfig = struct {
    name: []const u8,
    kind: EnrichmentKind,
    source: ?@import("group_sources.zig").Config = null,
    prior_context: ?@import("group_sources.zig").PriorContext = null,
    field: []const u8 = "",
    template: []const u8 = "",
    source_artifact_name: []const u8 = "",
    embedding_input: @import("enrichment/enrichment_types.zig").EmbeddingInput = .text,
    expected_dims: u32 = 0,
    vector_space: []const u8 = "",
    chunk_size: u32 = 0,
    chunk_overlap: u32 = 0,
    chunker_json: []const u8 = "",
    full_text_index: bool = false,
    content_type: []const u8 = "",
    producer_json: []const u8 = "",
    neighbor_context: ?EnrichmentNeighborContextConfig = null,
    /// Canonical context-source declaration (see
    /// `enrichment/context_sources.zig`); public `context_sources`/`refresh`
    /// objects are canonicalized into this form at the API edge.
    context_sources_json: []const u8 = "",
    execution: ?EnrichmentExecutionConfig = null,
    /// Canonical artifact seed field mapping (`artifact_seeds.Mapping`); the
    /// public `seed` object is canonicalized into this form at the API edge.
    seed_json: []const u8 = "",

    pub fn clone(alloc: Allocator, cfg: EnrichmentConfig) !EnrichmentConfig {
        var out = cfg;
        inline for (.{ "name", "field", "template", "source_artifact_name", "vector_space", "chunker_json", "content_type", "producer_json", "context_sources_json", "seed_json" }) |field| @field(out, field) = "";
        out.source = null;
        out.prior_context = null;
        out.neighbor_context = null;
        errdefer out.deinit(alloc);
        inline for (.{ "name", "field", "template", "source_artifact_name", "vector_space", "chunker_json", "content_type", "producer_json", "context_sources_json", "seed_json" }) |field| {
            const value = @field(cfg, field);
            if (value.len > 0) @field(out, field) = try alloc.dupe(u8, value);
        }
        if (cfg.source) |source| out.source = try source.clone(alloc);
        if (cfg.prior_context) |context| out.prior_context = try context.clone(alloc);
        if (cfg.neighbor_context) |context| out.neighbor_context = try EnrichmentNeighborContextConfig.clone(alloc, context);
        return out;
    }

    pub fn deinit(self: *EnrichmentConfig, alloc: Allocator) void {
        if (self.source) |*source| source.deinit(alloc);
        if (self.prior_context) |*context| context.deinit(alloc);
        alloc.free(self.name);
        if (self.field.len > 0) alloc.free(self.field);
        if (self.template.len > 0) alloc.free(self.template);
        if (self.source_artifact_name.len > 0) alloc.free(self.source_artifact_name);
        if (self.vector_space.len > 0) alloc.free(self.vector_space);
        if (self.chunker_json.len > 0) alloc.free(self.chunker_json);
        if (self.content_type.len > 0) alloc.free(self.content_type);
        if (self.producer_json.len > 0) alloc.free(self.producer_json);
        if (self.context_sources_json.len > 0) alloc.free(self.context_sources_json);
        if (self.seed_json.len > 0) alloc.free(self.seed_json);
        if (self.neighbor_context) |*context| context.deinit(alloc);
        self.* = undefined;
    }
};

/// Bounded same-shard graph adjacency sampled into an asset producer's
/// rendered input. Only valid on asset enrichments whose producer consumes
/// rendered text; bounds and the graph index reference are enforced at
/// admission while a missing runtime state fails open with empty neighbors.
pub const EnrichmentNeighborContextConfig = struct {
    graph_index: []const u8 = "",
    edge_types: []const []const u8 = &.{},
    direction: enrichment_neighbor_context.Direction = .both,
    limit: u32 = enrichment_neighbor_context.default_limit,

    pub fn clone(alloc: Allocator, cfg: EnrichmentNeighborContextConfig) !EnrichmentNeighborContextConfig {
        const graph_index = if (cfg.graph_index.len > 0) try alloc.dupe(u8, cfg.graph_index) else "";
        errdefer if (graph_index.len > 0) alloc.free(graph_index);
        const edge_types = try alloc.alloc([]const u8, cfg.edge_types.len);
        var initialized: usize = 0;
        errdefer {
            for (edge_types[0..initialized]) |edge_type| alloc.free(edge_type);
            alloc.free(edge_types);
        }
        for (cfg.edge_types, 0..) |edge_type, i| {
            edge_types[i] = try alloc.dupe(u8, edge_type);
            initialized += 1;
        }
        return .{
            .graph_index = graph_index,
            .edge_types = edge_types,
            .direction = cfg.direction,
            .limit = cfg.limit,
        };
    }

    pub fn deinit(self: *EnrichmentNeighborContextConfig, alloc: Allocator) void {
        if (self.graph_index.len > 0) alloc.free(self.graph_index);
        for (self.edge_types) |edge_type| alloc.free(edge_type);
        if (self.edge_types.len > 0) alloc.free(self.edge_types);
        self.* = undefined;
    }
};

/// Invocation bindings are copied into the catalog and may outlive a parsed request.
pub const ExecutionModelName = InlineStatusText(256);

pub const EnrichmentExecutionConfig = struct {
    ocr_reader_model: ?ExecutionModelName = null,
    ocr_recovery_model: ?ExecutionModelName = null,
    ocr_detector_model: ?ExecutionModelName = null,
    invocation_model: ?ExecutionModelName = null,
    model_generation: ?u64 = null,
    max_encoded_bytes_per_attachment: ?u64 = null,
    max_ocr_recovery_regions: ?u8 = null,
    max_output_tokens_per_item: ?u32 = null,
    batch_items: ?u32 = null,
    batch_bytes: ?u64 = null,
    max_document_pages: ?u32 = null,

    pub fn jsonStringify(self: @This(), jw: anytype) !void {
        try jw.beginObject();
        inline for (comptime std.meta.fieldNames(@This())) |field| {
            const value = @field(self, field);
            const binding = comptime std.mem.endsWith(u8, field, "_model") or std.mem.eql(u8, field, "model_generation");
            if (value != null or !binding) {
                try jw.objectField(field);
                try jw.write(value);
            }
        }
        try jw.endObject();
    }
};

pub fn enrichmentConfigHash(cfg: EnrichmentConfig) u64 {
    var hasher = std.hash.Wyhash.init(0x41454a4346470001);
    hashLengthPrefixedBytes(&hasher, cfg.name);
    hashLengthPrefixedBytes(&hasher, @tagName(cfg.kind));
    if (cfg.source) |source| hasher.update(&source.semanticDigest());
    if (cfg.prior_context) |context| {
        hashLengthPrefixedBytes(&hasher, context.artifact);
        hashLengthPrefixedBytes(&hasher, context.render);
        hashU32(&hasher, context.max_items);
        hashU32(&hasher, context.max_bytes);
        hashU32(&hasher, context.horizon_segments);
    }
    hashLengthPrefixedBytes(&hasher, cfg.field);
    hashLengthPrefixedBytes(&hasher, cfg.template);
    hashLengthPrefixedBytes(&hasher, cfg.source_artifact_name);
    hashU32(&hasher, cfg.expected_dims);
    hashLengthPrefixedBytes(&hasher, cfg.vector_space);
    hashU32(&hasher, cfg.chunk_size);
    hashU32(&hasher, cfg.chunk_overlap);
    hashLengthPrefixedBytes(&hasher, cfg.chunker_json);
    hashBool(&hasher, cfg.full_text_index);
    hashLengthPrefixedBytes(&hasher, cfg.content_type);
    hashLengthPrefixedBytes(&hasher, cfg.producer_json);
    if (cfg.neighbor_context) |context| {
        hashLengthPrefixedBytes(&hasher, context.graph_index);
        for (context.edge_types) |edge_type| hashLengthPrefixedBytes(&hasher, edge_type);
        hashLengthPrefixedBytes(&hasher, @tagName(context.direction));
        hashU32(&hasher, context.limit);
    }
    if (cfg.context_sources_json.len != 0) hashLengthPrefixedBytes(&hasher, cfg.context_sources_json);
    return hasher.final();
}

fn hashU32(hasher: *std.hash.Wyhash, value: u32) void {
    var buf: [4]u8 = undefined;
    std.mem.writeInt(u32, &buf, value, .little);
    hasher.update(&buf);
}

fn hashBool(hasher: *std.hash.Wyhash, value: bool) void {
    hasher.update(if (value) "\x01" else "\x00");
}

pub fn freeEnrichmentConfigs(alloc: Allocator, configs: []EnrichmentConfig) void {
    for (configs) |*cfg| cfg.deinit(alloc);
    if (configs.len > 0) alloc.free(configs);
}

pub const EnrichmentDenseEmbeddingWrite = struct {
    index_name: []u8,
    doc_key: []u8,
    artifact_id: ?[]u8 = null,
    artifact_ref: ?ArtifactRef = null,
    vector: []f32,

    pub fn deinit(self: *EnrichmentDenseEmbeddingWrite, alloc: Allocator) void {
        alloc.free(self.index_name);
        alloc.free(self.doc_key);
        if (self.artifact_id) |artifact_id| alloc.free(artifact_id);
        if (self.artifact_ref) |*artifact_ref| artifact_ref.deinit(alloc);
        alloc.free(self.vector);
        self.* = undefined;
    }
};

pub const EnrichmentSparseEmbeddingWrite = struct {
    index_name: []u8,
    doc_key: []u8,
    indices: []u32,
    values: []f32,

    pub fn deinit(self: *EnrichmentSparseEmbeddingWrite, alloc: Allocator) void {
        alloc.free(self.index_name);
        alloc.free(self.doc_key);
        alloc.free(self.indices);
        alloc.free(self.values);
        self.* = undefined;
    }
};

pub const EnrichmentDocumentWrite = struct {
    key: []u8,
    value: []u8,
    target_index_names: [][]u8 = &.{},

    pub fn deinit(self: *EnrichmentDocumentWrite, alloc: Allocator) void {
        alloc.free(self.key);
        alloc.free(self.value);
        for (self.target_index_names) |name| alloc.free(name);
        if (self.target_index_names.len > 0) alloc.free(self.target_index_names);
        self.* = undefined;
    }
};

pub const ExtractEnrichmentsResult = struct {
    cleaned_writes: []BatchWrite = &.{},
    dense_embeddings: []EnrichmentDenseEmbeddingWrite = &.{},
    sparse_embeddings: []EnrichmentSparseEmbeddingWrite = &.{},
    graph_writes: []GraphEdgeWrite = &.{},

    pub fn deinit(self: *ExtractEnrichmentsResult, alloc: Allocator) void {
        for (self.cleaned_writes) |write| {
            alloc.free(@constCast(write.key));
            alloc.free(@constCast(write.value));
        }
        if (self.cleaned_writes.len > 0) alloc.free(self.cleaned_writes);

        for (self.dense_embeddings) |*embedding| embedding.deinit(alloc);
        if (self.dense_embeddings.len > 0) alloc.free(self.dense_embeddings);

        for (self.sparse_embeddings) |*embedding| embedding.deinit(alloc);
        if (self.sparse_embeddings.len > 0) alloc.free(self.sparse_embeddings);

        for (self.graph_writes) |*write| write.deinit(alloc);
        if (self.graph_writes.len > 0) alloc.free(self.graph_writes);

        self.* = undefined;
    }
};

pub const ComputeEnrichmentsResult = struct {
    artifact_writes: []ArtifactWrite = &.{},
    documents: []EnrichmentDocumentWrite = &.{},
    dense_embeddings: []EnrichmentDenseEmbeddingWrite = &.{},
    failed_keys: [][]u8 = &.{},

    pub fn deinit(self: *ComputeEnrichmentsResult, alloc: Allocator) void {
        for (self.artifact_writes) |*write| write.deinit(alloc);
        if (self.artifact_writes.len > 0) alloc.free(self.artifact_writes);

        for (self.documents) |*doc| doc.deinit(alloc);
        if (self.documents.len > 0) alloc.free(self.documents);

        for (self.dense_embeddings) |*embedding| embedding.deinit(alloc);
        if (self.dense_embeddings.len > 0) alloc.free(self.dense_embeddings);

        for (self.failed_keys) |key| alloc.free(key);
        if (self.failed_keys.len > 0) alloc.free(self.failed_keys);

        self.* = undefined;
    }
};

pub const ArtifactWrite = struct {
    id: []u8,
    value: []u8,
    artifact_ref: ArtifactRef,

    pub fn deinit(self: *ArtifactWrite, alloc: Allocator) void {
        alloc.free(self.id);
        alloc.free(self.value);
        self.artifact_ref.deinit(alloc);
        self.* = undefined;
    }
};

pub const ArtifactRecord = ArtifactWrite;

pub const DocumentArtifactChildRange = struct {
    range_id: []u8,
    range_kind: []u8,
    artifact_name: []u8,
    split_boundary: []u8,
    placement: []u8,
    owner_group_id: ?u64 = null,
    placement_generation: ?u64 = null,
    route_status: ?[]u8 = null,
    split_eligible: ?bool = null,
    start_key: []u8,
    end_key_exclusive: []u8,
    last_key: []u8,
    child_count: usize = 0,
    text_bytes: ?usize = null,

    pub fn deinit(self: *DocumentArtifactChildRange, alloc: Allocator) void {
        alloc.free(self.range_id);
        alloc.free(self.range_kind);
        alloc.free(self.artifact_name);
        alloc.free(self.split_boundary);
        alloc.free(self.placement);
        if (self.route_status) |value| alloc.free(value);
        alloc.free(self.start_key);
        alloc.free(self.end_key_exclusive);
        alloc.free(self.last_key);
        self.* = undefined;
    }
};

pub const DocumentArtifactChildRangePlacementUpdate = struct {
    range_id: []const u8,
    placement: []const u8,
    owner_group_id: ?u64 = null,
    placement_generation: ?u64 = null,
    route_status: ?[]const u8 = null,
    split_eligible: ?bool = null,
};

/// Durable intent read alongside the currently published artifact. Worker
/// progress is scoped to the owning shard and is sampled independently.
pub const DocumentArtifactReprocessAcceptance = struct {
    handled: bool,
    accepted_sequence: ?u64 = null,
};

pub const DocumentArtifactReprocessStatus = struct {
    pub const AdmissionBlock = enum { document_workset, backlog_ticket_limit, backlog_byte_limit };

    pub const Backlog = struct {
        active_tickets: u32 = 0,
        sleeping_tickets: u32 = 0,
        oldest_unresolved_sequence: ?u64 = null,
        admission_blocked_by: ?AdmissionBlock = null,
    };

    pub const Worker = struct {
        scanned_sequence: u64,
        applied_sequence: u64,
        target_sequence: u64,
        retry_queue_full: bool,
        backlog: ?Backlog = null,
        retrying: bool,
        next_retry_at_ms: ?u64 = null,
        failed: bool,
        last_error_code: ?RuntimeErrorName = null,
        last_progress_at_ms: ?u64 = null,
        background_running: bool,
    };

    requested_generation: u64,
    accepted_sequence: ?u64 = null,
    status: enum { pending, published, superseded, unverified, failed },
    error_code: ?@import("artifact_reprocess_intent.zig").RetryErrorCode = null,
    worker: ?Worker = null,
    last_retry: ?@import("artifact_reprocess_intent.zig").RetryObservation = null,
};

pub const DocumentArtifactManifest = struct {
    document_id: []u8,
    artifact_name: []u8,
    artifact_id: []u8,
    manifest_json: []u8,
    state_json: ?[]u8 = null,
    manifest_version: u64 = 0,
    generation: u64 = 0,
    source_url: []u8 = "",
    source_fingerprint: []u8 = "",
    content_type: []u8 = "",
    route_type: []u8 = "",
    unsupported_reason: ?[]u8 = null,
    unit_count: usize = 0,
    chunk_count: usize = 0,
    quality_counts: ?QualitySummary = null,
    ocr_attempted_count: usize = 0,
    ocr_selected_count: usize = 0,
    ocr_retained_embedded_count: usize = 0,
    ocr_failed_count: usize = 0,
    ocr_failed_page_numbers: []i64 = &.{},
    ocr_failed_pages_truncated: bool = false,
    child_ranges: []DocumentArtifactChildRange = &.{},
    child_range_count: usize = 0,
    merge_status: []u8 = "",
    merge_from_generation: u64 = 0,
    merge_to_generation: u64 = 0,
    merge_operation_granularity: []u8 = "",
    merge_operation_count: usize = 0,
    last_error_code: ?[]u8 = null,
    last_error_message: ?[]u8 = null,

    reprocess: ?DocumentArtifactReprocessStatus = null,

    pub fn deinit(self: *DocumentArtifactManifest, alloc: Allocator) void {
        alloc.free(self.document_id);
        alloc.free(self.artifact_name);
        alloc.free(self.artifact_id);
        alloc.free(self.manifest_json);
        if (self.state_json) |state_json| alloc.free(state_json);
        if (self.source_url.len > 0) alloc.free(self.source_url);
        if (self.source_fingerprint.len > 0) alloc.free(self.source_fingerprint);
        if (self.content_type.len > 0) alloc.free(self.content_type);
        if (self.route_type.len > 0) alloc.free(self.route_type);
        if (self.unsupported_reason) |unsupported_reason| alloc.free(unsupported_reason);
        if (self.ocr_failed_page_numbers.len > 0) alloc.free(self.ocr_failed_page_numbers);
        for (self.child_ranges) |*child_range| child_range.deinit(alloc);
        if (self.child_ranges.len > 0) alloc.free(self.child_ranges);
        if (self.merge_status.len > 0) alloc.free(self.merge_status);
        if (self.merge_operation_granularity.len > 0) alloc.free(self.merge_operation_granularity);
        if (self.last_error_code) |value| alloc.free(value);
        if (self.last_error_message) |value| alloc.free(value);
        self.* = undefined;
    }
};

pub const DocumentArtifactManifestList = struct {
    document_id: []u8,
    artifacts: []DocumentArtifactManifest,

    pub fn deinit(self: *DocumentArtifactManifestList, alloc: Allocator) void {
        alloc.free(self.document_id);
        for (self.artifacts) |*artifact| artifact.deinit(alloc);
        alloc.free(self.artifacts);
        self.* = undefined;
    }
};

pub const TextBoolQuery = struct {
    /// Retains query-string semantics through worker transport.
    query_string: ?struct { text: []const u8, boost: f32 } = null,
    must: []const TextQuery = &.{},
    should: []const TextQuery = &.{},
    must_not: []const TextQuery = &.{},
    min_should: u32 = 0,
    /// Distinguishes an explicitly optional pure-`should` query from the
    /// conventional pure disjunction whose implicit minimum is one.
    pure_should_optional: bool = false,
    boost: f32 = 1.0,
};

pub const TextMultiMatchField = struct {
    field: []const u8,
    boost: f32 = 1.0,
};

pub const TextQuery = union(enum) {
    value: @import("../../search/value_query.zig").Spec,
    autocomplete: struct { field: []const u8, text: []const u8, boost: f32 = 1.0 },
    match_none: void,
    match_all: void,
    phrase: struct {
        field: []const u8,
        terms: []const []const u8,
        max_edits: u8 = 0,
        auto_fuzzy: bool = false,
        boost: f32 = 1.0,
    },
    multi_phrase: struct {
        field: []const u8,
        terms: []const []const []const u8,
        max_edits: u8 = 0,
        auto_fuzzy: bool = false,
        boost: f32 = 1.0,
    },
    term: struct {
        field: []const u8,
        term: []const u8,
        boost: f32 = 1.0,
    },
    match: struct {
        field: []const u8,
        text: []const u8,
        analyzer: ?[]const u8 = null,
        boost: f32 = 1.0,
    },
    multi_match_bool_prefix: struct {
        query: []const u8,
        fields: []const TextMultiMatchField,
        boost: f32 = 1.0,
    },
    match_phrase: struct {
        field: []const u8,
        text: []const u8,
        analyzer: ?[]const u8 = null,
        max_edits: u8 = 0,
        auto_fuzzy: bool = false,
        boost: f32 = 1.0,
    },
    fuzzy: struct {
        field: []const u8,
        term: []const u8,
        max_edits: u8 = 1,
        prefix_len: u8 = 0,
        auto_fuzzy: bool = false,
        boost: f32 = 1.0,
    },
    numeric_range: struct {
        field: []const u8,
        min: ?f64 = null,
        max: ?f64 = null,
        inclusive_min: bool = true,
        inclusive_max: bool = false,
        boost: f32 = 1.0,
    },
    date_range: struct {
        field: []const u8,
        start_ns: ?i128 = null,
        end_ns: ?i128 = null,
        inclusive_start: bool = true,
        inclusive_end: bool = false,
        boost: f32 = 1.0,
    },
    doc_id: struct {
        ids: []const []const u8,
        boost: f32 = 1.0,
    },
    bool_field: struct {
        field: []const u8,
        value: bool,
        boost: f32 = 1.0,
    },
    geo_distance: struct {
        field: []const u8,
        lon: f64,
        lat: f64,
        radius_meters: f64,
        boost: f32 = 1.0,
    },
    geo_bbox: struct {
        field: []const u8,
        min_lat: f64,
        min_lon: f64,
        max_lat: f64,
        max_lon: f64,
        boost: f32 = 1.0,
    },
    prefix: struct {
        field: []const u8,
        prefix: []const u8,
        boost: f32 = 1.0,
    },
    wildcard: struct {
        field: []const u8,
        pattern: []const u8,
        boost: f32 = 1.0,
    },
    regexp: struct {
        field: []const u8,
        pattern: []const u8,
        boost: f32 = 1.0,
    },
    term_range: struct {
        field: []const u8,
        min: ?[]const u8 = null,
        max: ?[]const u8 = null,
        inclusive_min: bool = true,
        inclusive_max: bool = false,
        boost: f32 = 1.0,
    },
    ip_range: struct {
        field: []const u8,
        cidr: []const u8,
        boost: f32 = 1.0,
    },
    geo_shape: struct {
        field: []const u8,
        relation: GeoShapeRelation = .intersects,
        polygons: []const []const GeoPoint,
        boost: f32 = 1.0,
    },
    bool_query: TextBoolQuery,

    pub fn deinit(self: *TextQuery, alloc: Allocator) void {
        switch (self.*) {
            .value => |v| {
                alloc.free(v.field);
                alloc.free(v.text);
            },
            .autocomplete => |v| {
                alloc.free(v.field);
                alloc.free(v.text);
            },
            .match_none, .match_all => {},
            .phrase => |phrase| {
                alloc.free(phrase.field);
                for (phrase.terms) |term| alloc.free(term);
                if (phrase.terms.len > 0) alloc.free(phrase.terms);
            },
            .multi_phrase => |multi| {
                alloc.free(multi.field);
                for (multi.terms) |group| {
                    for (group) |term| alloc.free(term);
                    if (group.len > 0) alloc.free(group);
                }
                if (multi.terms.len > 0) alloc.free(multi.terms);
            },
            .term => |term| {
                alloc.free(term.field);
                alloc.free(term.term);
            },
            .match => |match| {
                alloc.free(match.field);
                alloc.free(match.text);
                if (match.analyzer) |analyzer| alloc.free(analyzer);
            },
            .multi_match_bool_prefix => |multi_match| {
                alloc.free(multi_match.query);
                for (multi_match.fields) |field| alloc.free(field.field);
                if (multi_match.fields.len > 0) alloc.free(multi_match.fields);
            },
            .match_phrase => |phrase| {
                alloc.free(phrase.field);
                alloc.free(phrase.text);
                if (phrase.analyzer) |analyzer| alloc.free(analyzer);
            },
            .fuzzy => |fuzzy| {
                alloc.free(fuzzy.field);
                alloc.free(fuzzy.term);
            },
            .numeric_range => |range| alloc.free(range.field),
            .date_range => |range| alloc.free(range.field),
            .geo_distance => |range| alloc.free(range.field),
            .geo_bbox => |range| alloc.free(range.field),
            .doc_id => |doc_id| {
                for (doc_id.ids) |id| alloc.free(id);
                if (doc_id.ids.len > 0) alloc.free(doc_id.ids);
            },
            .bool_field => |field| alloc.free(field.field),
            .prefix => |prefix| {
                alloc.free(prefix.field);
                alloc.free(prefix.prefix);
            },
            .wildcard => |wildcard| {
                alloc.free(wildcard.field);
                alloc.free(wildcard.pattern);
            },
            .regexp => |regexp| {
                alloc.free(regexp.field);
                alloc.free(regexp.pattern);
            },
            .term_range => |range| {
                alloc.free(range.field);
                if (range.min) |min| alloc.free(min);
                if (range.max) |max| alloc.free(max);
            },
            .ip_range => |range| {
                alloc.free(range.field);
                alloc.free(range.cidr);
            },
            .geo_shape => |shape| {
                alloc.free(shape.field);
                for (shape.polygons) |polygon| {
                    if (polygon.len > 0) alloc.free(polygon);
                }
                if (shape.polygons.len > 0) alloc.free(shape.polygons);
            },
            .bool_query => |bool_query| {
                if (bool_query.query_string) |source| alloc.free(source.text);
                for (bool_query.must) |*query| {
                    var owned = query.*;
                    owned.deinit(alloc);
                }
                if (bool_query.must.len > 0) alloc.free(bool_query.must);
                for (bool_query.should) |*query| {
                    var owned = query.*;
                    owned.deinit(alloc);
                }
                if (bool_query.should.len > 0) alloc.free(bool_query.should);
                for (bool_query.must_not) |*query| {
                    var owned = query.*;
                    owned.deinit(alloc);
                }
                if (bool_query.must_not.len > 0) alloc.free(bool_query.must_not);
            },
        }
        self.* = undefined;
    }
};

pub const DenseKnnQuery = struct {
    vector: []const f32,
    k: u32 = 10,
    /// Exclusive native distances for this list. Null inherits the legacy
    /// request-wide option, which public callers cannot mix with local bounds.
    min_distance: ?f32 = null,
    max_distance: ?f32 = null,
};

pub const SparseKnnQuery = struct {
    indices: []const u32,
    values: []const f32,
    k: u32 = 10,
};

pub const Query = union(enum) {
    match_none: void,
    match_all: void,
    phrase: struct {
        field: []const u8,
        terms: []const []const u8,
        max_edits: u8 = 0,
        auto_fuzzy: bool = false,
        boost: f32 = 1.0,
    },
    multi_phrase: struct {
        field: []const u8,
        terms: []const []const []const u8,
        max_edits: u8 = 0,
        auto_fuzzy: bool = false,
        boost: f32 = 1.0,
    },
    term: struct {
        field: []const u8,
        term: []const u8,
        boost: f32 = 1.0,
    },
    match: struct {
        field: []const u8,
        text: []const u8,
        analyzer: ?[]const u8 = null,
        boost: f32 = 1.0,
    },
    match_phrase: struct {
        field: []const u8,
        text: []const u8,
        analyzer: ?[]const u8 = null,
        max_edits: u8 = 0,
        auto_fuzzy: bool = false,
        boost: f32 = 1.0,
    },
    fuzzy: struct {
        field: []const u8,
        term: []const u8,
        max_edits: u8 = 1,
        prefix_len: u8 = 0,
        auto_fuzzy: bool = false,
        boost: f32 = 1.0,
    },
    numeric_range: struct {
        field: []const u8,
        min: ?f64 = null,
        max: ?f64 = null,
        inclusive_min: bool = true,
        inclusive_max: bool = false,
        boost: f32 = 1.0,
    },
    date_range: struct {
        field: []const u8,
        start_ns: ?i128 = null,
        end_ns: ?i128 = null,
        inclusive_start: bool = true,
        inclusive_end: bool = false,
        boost: f32 = 1.0,
    },
    doc_id: struct {
        ids: []const []const u8,
        boost: f32 = 1.0,
    },
    bool_field: struct {
        field: []const u8,
        value: bool,
        boost: f32 = 1.0,
    },
    geo_distance: struct {
        field: []const u8,
        lon: f64,
        lat: f64,
        radius_meters: f64,
        boost: f32 = 1.0,
    },
    geo_bbox: struct {
        field: []const u8,
        min_lat: f64,
        min_lon: f64,
        max_lat: f64,
        max_lon: f64,
        boost: f32 = 1.0,
    },
    prefix: struct {
        field: []const u8,
        prefix: []const u8,
        boost: f32 = 1.0,
    },
    wildcard: struct {
        field: []const u8,
        pattern: []const u8,
        boost: f32 = 1.0,
    },
    regexp: struct {
        field: []const u8,
        pattern: []const u8,
        boost: f32 = 1.0,
    },
    term_range: struct {
        field: []const u8,
        min: ?[]const u8 = null,
        max: ?[]const u8 = null,
        inclusive_min: bool = true,
        inclusive_max: bool = false,
        boost: f32 = 1.0,
    },
    ip_range: struct {
        field: []const u8,
        cidr: []const u8,
        boost: f32 = 1.0,
    },
    geo_shape: struct {
        field: []const u8,
        relation: GeoShapeRelation = .intersects,
        polygons: []const []const GeoPoint,
        boost: f32 = 1.0,
    },
    dense_knn: DenseKnnQuery,
    sparse_knn: SparseKnnQuery,
    graph: graph_query_mod.GraphQuery,
};

/// A scoped integrity proof may authorize full-primary observations directly
/// or inside a bounded integrity-job batch. Transport still requires explicit
/// service authentication; native row reads verify the signed owner/purpose.
pub fn supportsIntegrityReadProof(include_primary_digest: bool, jobs_json: []const u8) bool {
    return include_primary_digest or jobs_json.len != 0;
}

/// Credential filters authorize document reads only. Control lookups can
/// return before a document exists, so they cannot acknowledge filtering.
pub fn supportsCredentialFilter(opts: anytype) bool {
    if (@hasField(@TypeOf(opts), "row_policy_receipt")) {
        if (opts.row_policy_receipt != null or opts.cypher_prepare or opts.fk_generation_source_control) return false;
    }
    return !opts.privacy_original and opts.seed_plan_json.len == 0 and
        opts.restore_staging_scope == null and opts.restore_staging_plan_id == null and
        !opts.relational_integrity_catalog and !opts.relational_integrity_action and
        opts.relational_integrity_jobs_json.len == 0 and opts.relational_activation_json.len == 0 and
        opts.relational_index_status_json.len == 0 and opts.relational_topology_json.len == 0 and
        opts.group_source_query_json.len == 0 and opts.sql_lock_query_json.len == 0;
}

/// Rendering of reserved artifact fields on reads. `seed` emits exactly the
/// `_artifacts`/`_chunks` write shapes (`artifact_seed_view.zig`).
pub const ArtifactView = enum {
    descriptive,
    seed,

    pub fn parse(text: []const u8) ?ArtifactView {
        return std.meta.stringToEnum(ArtifactView, text);
    }
};

pub const LookupOptions = struct {
    /// Borrowed trusted preparation authority. Routing binds it to the exact
    /// captured native descriptor; it is never serialized on lookup wires.
    relation_owner_minter: ?@import("../../common/relation_owner_authority.zig").Minter = null,
    /// Private compiler-certified nullness projection; authorization uses original rows.
    cypher_presence_fields: []const []const u8 = &.{},
    cypher_projection_json: []const u8 = "",
    /// Private read-index preparation for a later fenced graph snapshot.
    /// Public lookup decoders never populate this maintenance-only flag.
    cypher_prepare: bool = false,
    /// Private authoritative metadata assertion. Zero means no active masking;
    /// a nonzero value must match the installed policy before reading data.
    privacy_policy_version: ?[64]u8 = null,
    /// Private table-admin privacy inspection. Never accepted by public parsers.
    privacy_original: bool = false,
    /// Local output allocation policy; never parsed from public requests.
    /// Raw copies and flat native projections already allocate exact bodies.
    output_exact: bool = false,
    /// Preserve stored number tokens when projecting a typed SQL value.
    preserve_json_numbers: bool = false,
    row_policy_principal_proof: []const u8 = "",
    row_policy_database: []const u8 = "",
    /// Private metadata-coordinator probe. Public HTTP lookup parsing must
    /// never populate this field; it exposes no row data.
    row_policy_receipt: ?RowPolicyReceipt = null,
    /// Resolved credential filter; evaluated on the full visible document before field projection.
    credential_filter_json: []const u8 = "",
    /// Permit another active voter to serve the same ReadIndex lookup when
    /// the preferred replica is unavailable. Local coordinator option only.
    /// Never set on mutation, lock or maintenance requests.
    retry_remote_read_index: bool = false,
    /// The coordinator chose a group from a pinned catalog cut. Resolve its
    /// owner once for a private control read. This flag is never on the wire.
    route_captured_group: bool = false,
    /// Private optimistic observation: captures version and SHA256 of the
    /// exact primary bytes from one snapshot, regardless of JSON projection.
    include_primary_digest: bool = false,
    /// Private copy-path observation of the physical row and its version.
    /// Use the same snapshot as the digest path without hashing the row.
    include_primary_version: bool = false,
    /// Internal managed SQL reads use the persisted optimistic version,
    /// which can differ from the relational row's source clock.
    prefer_stored_relational_version: bool = false,
    /// Internal typed observation only; the outer owner job carries provenance in its bounded body.
    include_json_null_fields: bool = false,
    restore_staging_scope: ?[32]u8 = null,
    restore_staging_plan_id: ?[16]u8 = null,
    /// Authenticated group-local control read; never accepted by public lookup parsing.
    relational_integrity_catalog: bool = false,
    relational_integrity_action: bool = false,
    relational_integrity_jobs_json: []const u8 = "",
    relational_activation_json: []const u8 = "",
    relational_index_status_json: []const u8 = "",
    /// Authenticated private grouped-source control read.
    group_source_query_json: []const u8 = "",
    /// Authenticated native lock observation, never accepted by public lookup.
    sql_lock_query_json: []const u8 = "",
    relational_topology_json: []const u8 = "",
    /// Local FK source-control capability. Never parsed from HTTP or encoded
    /// on the lookup wire; only the authenticated owner receiver sets it.
    fk_generation_source_control: bool = false,
    /// Set only by the local read wrapper after its strict Raft read-index
    /// barrier, before entering structural read admission. Not on any wire.
    fk_generation_source_read_index_certified: bool = false,
    /// Process-local proof of a completed strict lock-control read index.
    sql_lock_read_index_certified: bool = false,
    /// The published handoff receipt's read-index was completed by the local
    /// read wrapper before it entered structural admission. This proof is
    /// never parsed or serialized on either HTTP or storage-kernel wires.
    generation_handoff_install_read_index_certified: bool = false,
    fields: []const []const u8 = &.{},
    include_all_fields: bool = true,
    /// How selected `_artifacts`/`_chunks` render: descriptive metadata, or
    /// the seed write shapes (vectors included) that round-trip as a write.
    artifact_view: ArtifactView = .descriptive,
    /// Private seed planning request (`artifact_seed_plan.zig`): the owner
    /// plans the batch subset and answers with per-seed outcomes instead of a
    /// document. Public lookup parsers never populate it.
    seed_plan_json: []const u8 = "",
    /// Internal, absolute monotonic deadline used by routed lookups. It is not
    /// part of the public lookup projection contract and is never serialized.
    execution_deadline_ns: ?u64 = null,
    execution_io: ?@import("antfly_runtime_abi").io_abi.Borrow = null,
    /// Borrowed request cancellation source. Callers must keep it alive for
    /// the synchronous lookup call.
    cancellation: ?CancellationToken = null,

    // Native layout fingerprints include field type names. Give this payload
    // a stable nominal identity across independently compiled owner archives.
    pub const RowPolicyReceipt = struct {
        generation: u64,
        phase: @import("../../system_catalog/policies.zig").Publication.Phase,
    };

    pub fn executionNowNs(self: LookupOptions) u64 {
        const borrow = self.execution_io orelse return @import("antfly_platform").time.monotonicNs();
        var receiver = borrow.receive() catch @panic("incompatible lookup clock ABI");
        return @intCast(@max(0, std.Io.Clock.now(.awake, receiver.io()).nanoseconds));
    }
};

pub const LookupResult = struct {
    json: []u8,
    version: ?u64 = null,
    expected_content_digest: ?[32]u8 = null,
    json_null_fields: []const []const u8 = &.{},

    pub fn deinit(self: *LookupResult, alloc: Allocator) void {
        alloc.free(self.json);
        for (self.json_null_fields) |name| alloc.free(name);
        if (self.json_null_fields.len != 0) alloc.free(self.json_null_fields);
        self.* = undefined;
    }
};

pub const ColumnarScanStats = struct {
    scan_plans_built: u64 = 0,
    scan_plan_hits: u64 = 0,
    selection_reused_rows: u64 = 0,
    primary_predicate_rows: u64 = 0,
    late_materialized_rows: u64 = 0,
    late_materialized_bytes: u64 = 0,
    column_view_bytes: u64 = 0,
    logical_slots_initialized: u64 = 0,
    decoded_cache_hits: u64 = 0,
    decoded_cache_misses: u64 = 0,
    decoded_cache_admissions: u64 = 0,
    decoded_cache_evictions: u64 = 0,
    decoded_cache_bypasses: u64 = 0,
    decoded_cache_peak_bytes: u64 = 0,
    overlay_tombstones_skipped: u64 = 0,
    cell_slots_initialized: u64 = 0,
    cell_cache_hits: u64 = 0,
    payload_pages_read: u64 = 0,
    primary_owners_examined: u64 = 0,
    used: bool = false,
    blocks_read: u64 = 0,
    blocks_pruned: u64 = 0,
    columns_read: u64 = 0,
    encoded_bytes_read: u64 = 0,
    metadata_bytes_read: u64 = 0,
    column_metadata_reads: u64 = 0,
    overlay_rows_read: u64 = 0,
    dense_delta_scans: u64 = 0,
    costed_dirty_records: u64 = 0,
    estimated_overlay_bytes: u64 = 0,
    estimated_primary_bytes: u64 = 0,
    uncovered_ranges_read: u64 = 0,
    payload_bytes_read: u64 = 0,
    rows_selected: u64 = 0,
    values_materialized: u64 = 0,
    dirty_ranges_read: u64 = 0,
    primary_rows_read: u64 = 0,
};

/// Projections that have to be frozen under the primary statement fence.
/// Text selection uses the table's primary document index and its analyzers.
pub const StatementIndexes = struct {
    graphs: []const []const u8 = &.{},
    text: bool = false,
    deadline_ns: ?u64 = null,
    cancellation: ?CancellationToken = null,

    pub fn empty(self: @This()) bool {
        return self.graphs.len == 0 and !self.text;
    }
};

/// Borrowed typed request for native callers. Encoded only at an archive or
/// network boundary; fields and JSON operands must outlive the synchronous scan.
pub const RelationalRowQuery = struct {
    // Internal admission for a scoped, approximate document candidate page.
    // The prefix is derived by the owner from the signed tenant claim.
    pub const TenantVector = struct {
        index: []const u8,
        vector: []const f32,
        k: u16,

        pub fn digest(self: TenantVector) [32]u8 {
            var h = std.crypto.hash.sha2.Sha256.init(.{});
            h.update("antfly/tenant-vector/1");
            var raw: [4]u8 = undefined;
            std.mem.writeInt(u32, &raw, @intCast(self.index.len), .big);
            h.update(&raw);
            h.update(self.index);
            std.mem.writeInt(u32, &raw, self.k, .big);
            h.update(&raw);
            for (self.vector) |v| {
                std.mem.writeInt(u32, &raw, @bitCast(v), .big);
                h.update(&raw);
            }
            return h.finalResult();
        }
    };
    pub const ExpressionEquality = @import("../relational_index.zig").ExpressionEqualityHint;
    pub const Bound = struct { values: []const std.json.Value, inclusive: bool = true };
    pub const Condition = struct {
        column: []const u8,
        op: @import("../relational_index.zig").RelationalCheckOp,
        value: ?std.json.Value = null,
        collation: ?[]const u8 = null,
    };
    /// Exact, unranked SQL predicate. Every owner must understand this field;
    /// retained-read admission requires an explicit predicate digest from
    /// every owner before rows. No LIMIT/top-K bound is part of membership.
    pub const TextFilter = struct {
        query: []const u8,
        format: enum { query_string, statement_pattern } = .query_string,

        index: ?[]const u8 = null,
        config_hash: ?u64 = null,
        memory_bytes: usize = 32 * 1024 * 1024,

        pub fn digest(self: @This()) [32]u8 {
            var hash = std.crypto.hash.sha2.Sha256.init(.{});
            if (self.format == .statement_pattern) hash.update("antfly:statement-pattern:v1\x00");
            hash.update(self.query);
            return hash.finalResult();
        }
    };
    text_filter: ?TextFilter = null,
    tenant_vector: ?TenantVector = null,
    /// Private mutation preparation: exposed RETURNING postimages must pass
    /// the same owner-side SELECT policy and mandatory filter as a read.
    /// Ordinary write normalization deliberately does not require visibility.
    require_normalized_visibility: bool = false,
    /// Internal normalization context captured by the SQL transaction owner.
    /// Never replaces read authority, schema fences or the authenticated policy.
    normalization_transaction_micros: ?i64 = null,
    /// Retained typed readers bound bytes as well as rows. Transported with
    /// the query so every owner uses the same requested page envelope.
    /// Private compiler-certified nullness projection; authorization uses original rows.
    cypher_presence_fields: []const []const u8 = &.{},
    cypher_projection_json: []const u8 = "",
    page_bytes: usize = 16 * 1024 * 1024,
    fields: []const []const u8,
    index: ?[]const u8 = null,
    /// Let the storage reader choose a READY covering/key index from the
    /// pinned catalog snapshot. This is deliberately a hint: no usable index
    /// is a correct primary-key fallback.
    auto_index: bool = false,
    reverse: bool = false,
    after: ?[]const u8 = null,
    lower: ?Bound = null,
    upper: ?Bound = null,
    conditions: []const Condition = &.{},
    /// Internal access hints, not filters. The caller must retain the logical
    /// predicate, including when no READY matching index exists. Ignoring a
    /// hint always leaves a correct primary scan with that residual predicate.
    expression_equalities: []const ExpressionEquality = &.{},
    schema_version: ?u32 = null,
};

pub const sql_view_index_requirements = @import("../../common/sql_view_index_requirement.zig");

pub const ScanOptions = struct {
    /// Internal acquisition hint. This fence cannot open scans or snapshots.
    ranked_fence_only: bool = false,
    /// Internal single-statement admission. Never valid for SQL snapshots.
    published_statement: bool = false,
    /// Trusted owner input for a definition-bound SQL document view.
    required_sql_indexes: []const @import("../../common/sql_view_index_requirement.zig").Requirement = &.{},
    /// Trusted local authority capsule; transport serializers never emit it.
    relation_owner_minter: ?@import("../../common/relation_owner_authority.zig").Minter = null,
    /// Private compiler-certified nullness projection; authorization uses original rows.
    cypher_presence_fields: []const []const u8 = &.{},
    cypher_projection_json: []const u8 = "",
    /// Private authoritative metadata assertion. Zero means no active masking;
    /// a nonzero value must match the installed policy before reading data.
    privacy_policy_version: ?[64]u8 = null,
    /// Private table-admin privacy inspection. Never accepted by public parsers.
    privacy_original: bool = false,
    /// Private administration census; emits value-free inspection status.
    privacy_status: bool = false,
    /// Retain the full document only for a version-fenced SQL mutation.
    sql_document_preimage: bool = false,
    /// Collect durable logical range guards only for explicitly guarded SQL.
    include_range_proofs: bool = false,
    relational_query: ?RelationalRowQuery = null,
    /// Internal storage owner constraint. Never populated by query wire decoders.
    relational_index_access: ?struct {
        names: []const []const u8,
        /// A fixed equality posting may replace a primary scan only if
        /// it preserves key order and both bounds of the admitted span.
        ordered_equality: bool,
    } = null,
    /// Schema-bound typed row query carried by the routed scan transport. It
    /// is never interpreted as a search DSL or permitted to replace RLS filters.
    relational_query_json: []const u8 = "",
    /// Opaque authenticated principal proof for one policy epoch. External
    /// callers cannot assert roles directly; the native owner verifies it.
    row_policy_principal_proof: []const u8 = "",
    row_policy_database: []const u8 = "",
    /// Internal differential-testing and benchmark baseline; never serialized.
    disable_columnar_scan: bool = false,
    /// Internal request-local decoded payload reuse budget. Includes retained
    /// payload allocations and cache metadata; excludes active block workspace.
    /// Zero disables cross-block reuse. Never serialized on the wire.
    columnar_decoded_cache_bytes: usize = 1024 * 1024,
    /// Optional request-local instrumentation; never part of the wire format.
    columnar_stats: ?*ColumnarScanStats = null,
    inclusive_from: bool = false,
    exclusive_to: bool = false,
    include_documents: bool = false,
    limit: u32 = 0,
    fields: []const []const u8 = &.{},
    include_all_fields: bool = true,
    artifact_view: ArtifactView = .descriptive,
    filter_query_json: []const u8 = "",
    /// Internal Cypher visitation only. Reserved document identities consume
    /// progress but must not be decoded by a user row filter. Never serialized.
    cypher_node_keys_only: bool = false,
    /// Internal-only response mode used by linear merge. Public scans leave
    /// this false and retain their existing NDJSON shape.
    include_content_hashes: bool = false,
    /// Internal request lifetime controls. These are deliberately omitted from
    /// the scan wire body: each transport hop derives its own remaining budget
    /// and borrows the caller's cancellation source only for the synchronous
    /// scan lifetime.
    execution_deadline_ns: ?u64 = null,
    cancellation: ?CancellationToken = null,

    /// Private maintenance continuation: exclude from_key even when empty.
    /// Only trusted internal transports preserve this marker.
    resume_from_key: bool = false,

    pub fn excludesFromKey(self: *const ScanOptions, from: []const u8, key: []const u8) bool {
        return (self.resume_from_key or (from.len != 0 and !self.inclusive_from)) and std.mem.eql(u8, from, key);
    }

    pub fn isRelational(self: ScanOptions) bool {
        return self.relational_query != null or self.relational_query_json.len != 0;
    }
};

pub const ScanDocument = struct {
    id: []u8,
    json: []u8,

    pub fn deinit(self: *ScanDocument, alloc: Allocator) void {
        alloc.free(self.id);
        alloc.free(self.json);
        self.* = undefined;
    }
};

pub const ScanHash = struct {
    id: []u8,
    hash: u64,
    content_hash: ?DocumentContentHash = null,
    relational_schema_version: ?u32 = null,
    relational_cursor: ?[]u8 = null,
    json_null_fields: []const []const u8 = &.{},

    pub fn deinit(self: *ScanHash, alloc: Allocator) void {
        alloc.free(self.id);
        if (self.relational_cursor) |cursor| alloc.free(cursor);
        for (self.json_null_fields) |field| alloc.free(field);
        alloc.free(self.json_null_fields);
        self.* = undefined;
    }
};

/// One row yielded by a snapshot-consistent scan. Slices are borrowed for the
/// duration of the callback; consumers that retain them must copy them.
pub const BorrowedScanDocument = @import("../scan_document.zig").Borrowed;
pub const ScanVisitEntry = struct {
    id: []const u8,
    hash: u64,
    content_hash: ?DocumentContentHash = null,
    relational_schema_version: ?u32 = null,
    relational_cursor: ?[]const u8 = null,
    json_null_fields: []const []const u8 = &.{},
    document_json: ?[]const u8 = null,
    document_stream: ?BorrowedScanDocument = null,
};

pub const ScanVisitor = struct {
    /// Opt in only when the callback consumes document_stream synchronously.
    /// Ordinary collectors retain their existing document_json contract.
    borrow_documents: bool = false,
    context: ?*anyopaque,
    visit: *const fn (context: ?*anyopaque, entry: ScanVisitEntry) anyerror!void,
    /// Optional physical-candidate accounting, before visibility/predicate work.
    /// Owner count readers report rejected candidates as well as emitted rows.
    progress: ?*const fn (context: ?*anyopaque, examined: usize) anyerror!void = null,
    callback_dispatch: @import("../named_callback.zig").Dispatch = NativeBoundary.local_dispatch,

    const NativeCallbacks = struct {
        visit: @FieldType(ScanVisitor, "visit"),
        progress: @typeInfo(@FieldType(ScanVisitor, "progress")).optional.child,
    };
    const NativeBoundary = @import("../named_callback.zig").Boundary(NativeCallbacks);

    pub fn reportProgress(self: ScanVisitor, examined: usize) anyerror!void {
        const callback = self.progress orelse return;
        return NativeBoundary.call("progress", self.callback_dispatch, callback, .{ self.context, examined });
    }
    pub fn visitEntry(self: ScanVisitor, entry: ScanVisitEntry) anyerror!void {
        return NativeBoundary.call("visit", self.callback_dispatch, self.visit, .{ self.context, entry });
    }
};

pub const ScanResult = struct {
    hashes: []ScanHash = &.{},
    documents: []ScanDocument = &.{},

    pub fn deinit(self: *ScanResult, alloc: Allocator) void {
        for (self.hashes) |*entry| entry.deinit(alloc);
        if (self.hashes.len > 0) alloc.free(self.hashes);
        for (self.documents) |*doc| doc.deinit(alloc);
        if (self.documents.len > 0) alloc.free(self.documents);
        self.* = undefined;
    }
};

pub const DocumentArtifactReprocessShardResume = struct {
    /// A job deferred before the first admitted page. Preserve the original
    /// scan semantics even when the bound is the empty identifier.
    initial_bound: ?bool = null,
    group_id: ?u64 = null,
    next_key: []const u8,
    limit: u32 = 0,

    /// Accept the documented response cursor verbatim as well as the
    /// original short form. Counts describe the last page only and cannot
    /// influence scheduling or cumulative job accounting.
    pub fn fromCursor(cursor: DocumentArtifactReprocessShardCursor) @This() {
        return .{ .initial_bound = cursor.initial_bound, .group_id = cursor.group_id, .next_key = cursor.next_key, .limit = cursor.limit };
    }

    pub fn jsonParse(alloc: Allocator, source: anytype, options: std.json.ParseOptions) !@This() {
        return fromCursor(try record_reader.innerParse(DocumentArtifactReprocessShardCursor, alloc, source, options));
    }

    pub fn jsonParseFromValue(alloc: Allocator, value: std.json.Value, options: std.json.ParseOptions) !@This() {
        return fromCursor(try record_reader.innerParseFromValue(DocumentArtifactReprocessShardCursor, alloc, value, options));
    }
};

pub const ReviewReason = enum(u3) {
    footer_only,
    uncovered_text_regions,
    identifier_disagreement,
    identifier_unverified,
    low_confidence,
    garbled_text,
    redaction_marker,
    table_fragment,
    pub fn mask(items: []const ReviewReason) u8 {
        var result: u8 = 0;
        for (items) |item| result |= @as(u8, 1) << @backingInt(item);
        return result;
    }
    pub fn matches(reason: ReviewReason, bits: u8) bool {
        return bits == 0 or bits & (@as(u8, 1) << @backingInt(reason)) != 0;
    }
};
pub const QualitySummary = struct {
    version: u8 = 1,
    accepted: usize = 0,
    recovered: usize = 0,
    needs_review: usize = 0,
    unresolved: usize = 0,
    failed: usize = 0,
    unknown: usize = 0,
    retryable_pages: usize = 0,
    partial_reviews: usize = 0,
    by_reason: [8]usize = @splat(0),
    pub fn selected(self: @This(), bits: u8) usize {
        if (self.version != 1) return 0;
        if (bits == 0) return self.retryable_pages;
        var n: usize = 0;
        for (self.by_reason, 0..) |count, i| if (ReviewReason.matches(@fromBackingInt(@intCast(i)), bits)) {
            n +|= count;
        };
        return n;
    }
};
/// Immutable selection for a single replacement. Bytes 1..33 identify
/// outgoing evidence. The rest bind the job to the admitted recipe and
/// all active overrides, including the deployment that selected them.
/// A rollback can restore the same model names but never an older job.
pub const ModelRotation = struct {
    pub const Binding = [73]u8;
    pub const InvocationTarget = struct {
        digest: [32]u8,
        generation: u64,
        epoch: u64,
        catalog_revision: u64 = 0,

        pub fn current(self: *const InvocationTarget, installed: u64, authority: u64, observed: u64) !bool {
            if (self.epoch != authority) return false;
            return switch (compareGeneration(self.generation, installed, self.catalog_revision, observed)) {
                .pending => error.ArtifactPublicationPending,
                .current => true,
                .superseded => false,
            };
        }
    };

    // Execution generations identify a deployment, but only order edits
    // within one recipe lifetime. Delete/recreate can reset the generation
    // without changing the ordered recipe or even its authority epoch.
    // A lagging replica must retain a replay it might need as leader.
    pub fn compareGeneration(required: u64, installed: u64, selected: u64, observed: u64) Deployment {
        if (required == installed) return .current;
        if (selected != 0) return if (observed > selected) .superseded else .pending;
        // Local selections and legacy journals lack a catalog revision.
        return if (installed < required) .pending else .superseded;
    }

    // Before admission, let the coordinator check supersession against
    // metadata on the next pass. The shard may still have an older recipe.
    pub fn admission(binding: *const Binding, producer: []const u8, policy: anytype, ordered: bool) Deployment {
        if (ordered and binding[0] <= invocation and generation(binding) != (policy.model_generation orelse 0)) return .pending;
        return deployment(binding, producer, policy);
    }

    pub fn withGeneration(binding: Binding, number: u64) Binding {
        var updated = binding;
        std.mem.writeInt(u64, updated[65..], number, .little);
        return updated;
    }

    pub fn generation(binding: *const Binding) u64 {
        return std.mem.readInt(u64, binding[65..], .little);
    }

    pub fn bind(recovery: bool, previous: []const u8, producer: []const u8, reader: []const u8, fallback: []const u8) Binding {
        return bindRole(@intFromBool(recovery), previous, producer, reader, fallback, "", "");
    }

    pub const detector: u8 = 2;
    pub const invocation: u8 = 3;

    pub fn bindRole(role: u8, previous: []const u8, producer: []const u8, reader: []const u8, fallback: []const u8, detection: []const u8, direct: []const u8) Binding {
        var result: Binding = @splat(0);
        result[0] = role;
        std.crypto.hash.sha2.Sha256.hash(previous, result[1..33], .{});
        var h = std.crypto.hash.sha2.Sha256.init(.{});
        h.update(producer);
        h.update("\x00");
        h.update(reader);
        h.update("\x00");
        h.update(fallback);
        if (detection.len != 0 or direct.len != 0) {
            h.update("\x00");
            h.update(detection);
            h.update("\x00");
            h.update(direct);
        }
        h.final(result[33..65]);
        return result;
    }

    pub fn activeBinding(role: u8, producer: []const u8, policy: anytype) Binding {
        const binding = bindRole(role, "", producer, if (policy.ocr_reader_model) |*v| v.slice() else "", if (policy.ocr_recovery_model) |*v| v.slice() else "", if (policy.ocr_detector_model) |*v| v.slice() else "", if (policy.invocation_model) |*v| v.slice() else "");
        return withGeneration(binding, policy.model_generation orelse 0);
    }

    pub const Deployment = enum { pending, current, superseded };

    pub fn deployment(binding: *const Binding, producer: []const u8, policy: anytype) Deployment {
        return deploymentAt(binding, producer, policy, 0, 0);
    }

    pub fn deploymentAt(binding: *const Binding, producer: []const u8, policy: anytype, selected: u64, observed: u64) Deployment {
        if (binding[0] > invocation) return .superseded;
        const installed = policy.model_generation orelse 0;
        const required = generation(binding);
        const state = compareGeneration(required, installed, selected, observed);
        if (state != .current) return state;
        const active = activeBinding(binding[0], producer, policy);
        return if (std.mem.eql(u8, binding[33..65], active[33..65])) .current else .superseded;
    }
};

pub const ArtifactReprocessSelection = enum { all, incomplete, needs_review, preview_review, page_digests, previous_model };

/// Recheck the job binding against the acquired physical writer. A lease
/// can be released between a scan, an extraction and its observation.
pub fn requireArtifactTableOwner(owner_table_id: ?u64, physical_table_id: u64) error{NotFound}!void {
    if (owner_table_id) |owner| if (owner != physical_table_id) return error.NotFound;
}

/// Owner request for one selected document. Model replay crosses a
/// lease boundary, so its binding and scan witness travel together.
pub const DocumentArtifactReplayRequest = struct {
    owner_table_id: ?u64 = null,
    observe_extraction: ?[32]u8 = null,
    only_incomplete: bool = false,
    review_mask: ?u8 = null,
    digest_only: bool = false,
    doc_key: []const u8,
    artifact_name: []const u8,
    model: ?struct {
        binding: ModelRotation.Binding,
        target: [32]u8,
        previous_model: bool,
    } = null,

    pub fn selective(self: *const @This()) bool {
        return self.only_incomplete or self.review_mask != null or self.digest_only or self.model != null;
    }

    pub fn selection(self: *const @This()) !ArtifactReprocessSelection {
        if (self.observe_extraction != null) return error.InvalidArgument;
        if (self.only_incomplete and self.review_mask != null) return error.InvalidArgument;
        if (self.digest_only) {
            if (self.only_incomplete or self.review_mask != null or self.model != null) return error.InvalidArgument;
            return .page_digests;
        }
        if (self.model) |*model| if (model.previous_model) {
            if (self.only_incomplete or self.review_mask != null) return error.InvalidArgument;
            return .previous_model;
        };
        if (self.review_mask != null) return .needs_review;
        return if (self.only_incomplete) .incomplete else .all;
    }

    pub fn extractionProbe(self: *const @This(), digest: [32]u8) @This() {
        return .{
            .owner_table_id = self.owner_table_id,
            .doc_key = self.doc_key,
            .artifact_name = self.artifact_name,
            .observe_extraction = digest,
        };
    }

    // Older owners parse strictly. Only bound jobs and model replay
    // require the additional fields on the owner wire.
    pub fn jsonStringify(self: @This(), writer: anytype) !void {
        try writer.beginObject();
        inline for (comptime std.meta.fieldNames(@This())) |name| {
            const emit = if (comptime std.mem.eql(u8, name, "owner_table_id"))
                self.owner_table_id != null
            else
                self.model != null or !std.mem.eql(u8, name, "model");
            if (emit) {
                try writer.objectField(name);
                try writer.write(@field(self, name));
            }
        }
        try writer.endObject();
    }
};

pub const DocumentArtifactTableReprocessRequest = struct {
    model_binding: ?ModelRotation.Binding = null,
    /// Private job binding. Each group must still serve this physical
    /// table when the page or a later replay observation reaches it.
    owner_table_id: ?u64 = null,
    /// Coordinator only. A job can persist unadmitted shards for another pass.
    defer_unassigned: bool = false,
    // Internal owner-wire flag. Both bounds carry the same nonempty ID so
    // dropping the flag can only narrow the selection to an empty range.
    exact: bool = false,
    selection: ArtifactReprocessSelection = .all,
    reasons: []const ReviewReason = &.{},
    from_key: []const u8 = "",
    to_key: []const u8 = "",
    limit: u32 = 100,
    shard_cursors: []const DocumentArtifactReprocessShardResume = &.{},
    /// Private continuation marker: from_key is the last admitted identifier,
    /// even when empty. Keep the identifier in one place on the owner wire.
    resume_from_key: bool = false,

    fn emitField(self: *const @This(), comptime name: []const u8) bool {
        if (std.mem.eql(u8, name, "owner_table_id")) return self.owner_table_id != null;
        if (std.mem.eql(u8, name, "model_binding")) return self.model_binding != null;
        if (std.mem.eql(u8, name, "exact")) return self.exact;
        if (std.mem.eql(u8, name, "resume_from_key")) return self.resume_from_key;
        if (std.mem.eql(u8, name, "selection")) return self.selection != .all;
        if (std.mem.eql(u8, name, "reasons")) return self.reasons.len != 0;
        return true;
    }

    pub fn jsonStringify(self: @This(), writer: anytype) !void {
        try writer.beginObject();
        // Preserve the legacy initial-request envelope. Only actual resumes
        // add the marker; an empty cursor remains distinct from an open bound.
        inline for (comptime std.meta.fieldNames(@This())) |name| {
            if (comptime std.mem.eql(u8, name, "defer_unassigned")) continue;
            if (self.emitField(name)) {
                try writer.objectField(name);
                try writer.write(@field(self, name));
            }
        }
        try writer.endObject();
    }
};

pub const DocumentArtifactReprocessFailure = struct {
    key: []u8,
    error_code: []u8,

    pub fn deinit(self: *DocumentArtifactReprocessFailure, alloc: Allocator) void {
        alloc.free(self.key);
        alloc.free(self.error_code);
        self.* = undefined;
    }
};

pub const DocumentArtifactReprocessShardCursor = struct {
    /// A job deferred before the first admitted page. Preserve the original
    /// scan semantics even when the bound is the empty identifier.
    initial_bound: ?bool = null,
    group_id: ?u64 = null,
    next_key: []u8,
    scanned: usize = 0,
    reprocessed: usize = 0,
    skipped: usize = 0,
    failed: usize = 0,
    limit: u32 = 0,

    pub fn deinit(self: *DocumentArtifactReprocessShardCursor, alloc: Allocator) void {
        alloc.free(self.next_key);
        self.* = undefined;
    }
};

pub const ReviewPreview = struct {
    documents: usize = 0,
    pages: usize = 0,
    reused_ocr_pages: usize = 0,
    unknown_documents: usize = 0,
};
pub const DocumentArtifactTableReprocessResult = struct {
    review_preview: ?ReviewPreview = null,
    scanned: usize = 0,
    reprocessed: usize = 0,
    skipped: usize = 0,
    failed: usize = 0,
    limit: u32 = 0,
    next_key: ?[]u8 = null,
    failures: []DocumentArtifactReprocessFailure = &.{},
    shard_cursors: []DocumentArtifactReprocessShardCursor = &.{},

    pub fn deinit(self: *DocumentArtifactTableReprocessResult, alloc: Allocator) void {
        if (self.next_key) |value| alloc.free(value);
        for (self.failures) |*failure| failure.deinit(alloc);
        if (self.failures.len > 0) alloc.free(self.failures);
        for (self.shard_cursors) |*cursor| cursor.deinit(alloc);
        if (self.shard_cursors.len > 0) alloc.free(self.shard_cursors);
        self.* = undefined;
    }
};

pub const TxnId = transactions_mod.TxnId;
pub const TxnStatus = transactions_mod.TxnStatus;
pub const TxnRecoveryStats = transactions_mod.RecoveryStats;
pub const ByteRange = @import("../byte_range.zig").ByteRange;
pub const SplitPhase = shard_mod.SplitPhase;
pub const GraphEdge = graph_mod.Edge;
pub const GraphEdgeDirection = graph_mod.EdgeDirection;
pub const GraphTraversalRules = traversal_mod.TraversalRules;
pub const GraphTraversalResult = traversal_mod.TraversalResult;
pub const GraphPathWeightMode = paths_mod.PathWeightMode;
pub const GraphPath = paths_mod.Path;

/// Transactions and batches share one authored write value and planner.
pub const TransactionWrite = BatchWrite;

pub const TransactionVersionPredicate = struct {
    /// Private SQL command provenance; public batch parsers never populate it.
    row_policy_requirement: @import("../../usermgr/row_policy_authority.zig").MutationRequirement = .native,
    key: []const u8,
    expected_version: u64,
    /// Internal observation guard. TTL timestamps need not change on updates.
    /// SHA-256 binds the exact primary row read before planning FK actions.
    expected_content_digest: ?[32]u8 = null,
    /// Exact primary mutation identity for a historical row's write witness.
    expected_mutation_revision: ?u64 = null,
    /// A server-authored INSERT identity constraint, rather than an observed read.
    unique_absence: bool = false,

    pub fn jsonStringify(self: @This(), writer: anytype) !void {
        try writer.beginObject();
        inline for (@typeInfo(@This()).@"struct".field_names) |field| {
            const omit = (comptime std.mem.eql(u8, field, "expected_mutation_revision")) and self.expected_mutation_revision == null;
            if (!omit) {
                try writer.objectField(field);
                try writer.write(@field(self, field));
            }
        }
        try writer.endObject();
    }
};

/// Server-compiled integrity effects. The logical routing key is separate from
/// the protected physical key: routing a metadata prefix would concentrate all
/// claims on the first shard. Public mutation parsers must never populate this
/// envelope directly. Participants validate its namespace before admission.
pub const TransactionIntegrityOperation = @import("relational/integrity/contract.zig").Operation;

pub const TransactionIntentRequest = struct {
    dag_authority_journal: bool = false,
    dag_source_provisional: bool = false,
    dag_domains: []const DagDomainPrepare = &.{},
    replication_source_permit: ?@import("../../api/replication_source_apply.zig").Permit = null,
    document_revision_handoff: ?@import("../document_revision_reservation.zig").Handoff = null,
    publication_capture: ?@import("../../system_catalog/logical_replication_capture.zig").Demand = null,
    graph_preparation: ?@import("prepared_graph_effects.zig").Admission = null,
    /// Leader-materialized time for deterministic new-vote admission.
    timestamp_ns: u64 = 0,
    external_decision_owner: ?@import("../transactions.zig").ExternalDecisionOwner = null,
    external_activation: bool = false,
    external_vote_admitted_at_ns: u64 = 0,
    /// Trusted private origin. Missing labels on older requests stay absent.
    completion_ordinary_producer: bool = false,
    completion_legacy_producer: bool = false,
    completion_owner: ?@import("../transaction_completion.zig").RoutedOwner = null,
    /// Trusted digest computed from canonical private PREPARE before native
    /// materialization. A frozen v2 plan rejects omission or substitution.
    completion_input_digest: ?[32]u8 = null,
    /// Whole-source ownership only; root-local checkpoint admission stays separate.
    completion_source_purpose: ?[32]u8 = null,
    completion_source_scope: ?@import("../source_scope.zig").Reference = null,
    completion_source_checkpoint: ?@import("../source_checkpoint.zig").Command = null,
    /// Trusted source transaction metadata; public mutation JSON never sets it.
    source_admission: ?@import("../source_admission.zig").Command = null,
    commit_requires: ?CommitRequires = null,
    prepared_enrichments_json: ?[]const u8 = null,
    document_version_scheme: DocumentVersionScheme = .admit_current,
    row_policy_principal_proof: []const u8 = "",
    row_policy_database: []const u8 = "",
    row_policy_admitted_at_seconds: i64 = 0,
    /// Private statement-produced effects and independently signed native
    /// preparation grant. Public mutation JSON cannot populate these fields.
    trigger_receipts: []const @import("../../sql/trigger_handoff.zig").Receipt = &.{},
    trigger_preparation_proof: []const u8 = "",
    trigger_preparation_group_id: u64 = 0,
    trigger_preparation_command_digest: ?[32]u8 = null,
    trigger_preparation_admitted_at_seconds: i64 = 0,

    normalized_graph_rows: bool = false,
    range_guards: []const @import("../range_protection.zig").Proof = &.{},
    schema_version: ?u32 = null,
    relational_index_maintenance: ?@import("relational/indexes/maintenance_contract.zig").Command = null,
    restore_staging_scope: ?[32]u8 = null,
    restore_staging_plan_id: ?[16]u8 = null,
    relational_activation: ?@import("relational/integrity/activation_contract.zig").Command = null,
    relational_retirement: ?@import("relational/integrity/retirement_contract.zig").Command = null,
    relational_schema_version: ?u32 = null,
    relational_integrity_generation_set: ?[32]u8 = null,
    relational_repair: bool = false,
    writes: []const TransactionWrite = &.{},
    deletes: []const []const u8 = &.{},
    transforms: []const DocumentTransform = &.{},
    graph_writes: []const GraphEdgeWrite = &.{},
    graph_deletes: []const GraphEdgeDelete = &.{},
    predicates: []const TransactionVersionPredicate = &.{},
    integrity: []const TransactionIntegrityOperation = &.{},
    integrity_commands: []const @import("relational/integrity/contract.zig").Command = &.{},

    /// Borrow the complete prepared contract without allocating or reparsing.
    /// Every added intent field must have a transport mapping at compile time.
    /// A stateless, single-owner commit has no transaction decision controls.
    /// Keep the complete checked intent contract and fail compilation when a
    pub fn jsonStringify(self: @This(), writer: anytype) !void {
        try writer.beginObject();
        inline for (@typeInfo(@This()).@"struct".field_names) |name| {
            const present = if (comptime std.mem.eql(u8, name, "dag_authority_journal"))
                self.dag_authority_journal
            else
                !(comptime std.mem.eql(u8, name, "replication_source_permit")) or self.replication_source_permit != null;
            if (present) {
                try writer.objectField(name);
                try writer.write(@field(self, name));
            }
        }
        try writer.endObject();
    }

    /// new field lacks a mapping, exactly as the prepare transport does.
    pub fn asAtomicBatch(self: @This()) !BatchRequest {
        if (self.dag_authority_journal or self.replication_source_permit != null or self.document_revision_handoff != null or self.external_decision_owner != null or self.external_activation or self.external_vote_admitted_at_ns != 0 or self.publication_capture != null or self.completion_owner != null or self.completion_ordinary_producer or self.completion_legacy_producer or self.completion_source_purpose != null or self.completion_source_scope != null or self.completion_source_checkpoint != null or self.source_admission != null or self.completion_input_digest != null) return error.InvalidTxnRequest;
        var batch: BatchRequest = .{};
        @setEvalBranchQuota(2000);
        inline for (@typeInfo(@This()).@"struct".field_names) |name| {
            if (comptime std.mem.eql(u8, name, "dag_authority_journal") or std.mem.eql(u8, name, "dag_domains") or std.mem.eql(u8, name, "dag_source_provisional") or std.mem.eql(u8, name, "replication_source_permit") or std.mem.eql(u8, name, "external_decision_owner") or std.mem.eql(u8, name, "external_activation") or std.mem.eql(u8, name, "external_vote_admitted_at_ns") or std.mem.eql(u8, name, "document_revision_handoff") or std.mem.eql(u8, name, "publication_capture") or std.mem.eql(u8, name, "completion_owner") or std.mem.eql(u8, name, "completion_ordinary_producer") or std.mem.eql(u8, name, "completion_legacy_producer") or std.mem.eql(u8, name, "completion_source_purpose") or std.mem.eql(u8, name, "completion_source_scope") or std.mem.eql(u8, name, "completion_source_checkpoint") or std.mem.eql(u8, name, "source_admission") or std.mem.eql(u8, name, "completion_input_digest")) continue;
            if (!@hasField(BatchRequest, name)) @compileError("atomic intent field requires batch transport: " ++ name);
            @field(batch, name) = @field(self, name);
        }
        batch.reject_graph_transform_projections = true;
        return batch;
    }

    pub fn fromAtomicBatch(batch: BatchRequest) !@This() {
        try batch.requireAtomicIntentShape();
        var request: @This() = .{};
        @setEvalBranchQuota(2000);
        inline for (@typeInfo(@This()).@"struct".field_names) |name| {
            if (comptime std.mem.eql(u8, name, "dag_authority_journal") or std.mem.eql(u8, name, "dag_domains") or std.mem.eql(u8, name, "dag_source_provisional") or std.mem.eql(u8, name, "replication_source_permit") or std.mem.eql(u8, name, "external_decision_owner") or std.mem.eql(u8, name, "external_activation") or std.mem.eql(u8, name, "external_vote_admitted_at_ns") or std.mem.eql(u8, name, "document_revision_handoff") or std.mem.eql(u8, name, "publication_capture") or std.mem.eql(u8, name, "completion_owner") or std.mem.eql(u8, name, "completion_ordinary_producer") or std.mem.eql(u8, name, "completion_legacy_producer") or std.mem.eql(u8, name, "completion_source_purpose") or std.mem.eql(u8, name, "completion_source_scope") or std.mem.eql(u8, name, "completion_source_checkpoint") or std.mem.eql(u8, name, "source_admission") or std.mem.eql(u8, name, "completion_input_digest")) continue;
            if (!@hasField(BatchRequest, name)) @compileError("atomic intent field requires batch transport: " ++ name);
            @field(request, name) = @field(batch, name);
        }
        return request;
    }

    pub fn asBatch(self: @This(), txn_id: TxnId, topology_epoch: u64) BatchRequest {
        var batch: BatchRequest = .{ .transaction = .{ .prepare = .{ .dag_authority_journal = self.dag_authority_journal, .dag_domains = self.dag_domains, .dag_source_provisional = self.dag_source_provisional, .replication_source_permit = self.replication_source_permit, .txn_id = txn_id, .topology_epoch = topology_epoch, .external_decision_owner = self.external_decision_owner, .external_activation = self.external_activation, .external_vote_admitted_at_ns = self.external_vote_admitted_at_ns, .document_revision_handoff = self.document_revision_handoff, .publication_capture = self.publication_capture, .completion_owner = self.completion_owner, .ordinary_producer = self.completion_ordinary_producer, .legacy_producer = self.completion_legacy_producer, .source_purpose = self.completion_source_purpose, .source_scope = self.completion_source_scope, .source_checkpoint = self.completion_source_checkpoint } } };
        @setEvalBranchQuota(2000);
        inline for (@typeInfo(@This()).@"struct".field_names) |name| {
            if (comptime std.mem.eql(u8, name, "dag_authority_journal") or std.mem.eql(u8, name, "dag_domains") or std.mem.eql(u8, name, "dag_source_provisional") or std.mem.eql(u8, name, "replication_source_permit") or std.mem.eql(u8, name, "external_decision_owner") or std.mem.eql(u8, name, "external_activation") or std.mem.eql(u8, name, "external_vote_admitted_at_ns") or std.mem.eql(u8, name, "document_revision_handoff") or std.mem.eql(u8, name, "publication_capture") or std.mem.eql(u8, name, "completion_owner") or std.mem.eql(u8, name, "completion_ordinary_producer") or std.mem.eql(u8, name, "completion_legacy_producer") or std.mem.eql(u8, name, "completion_source_purpose") or std.mem.eql(u8, name, "completion_source_scope") or std.mem.eql(u8, name, "completion_source_checkpoint") or std.mem.eql(u8, name, "source_admission") or std.mem.eql(u8, name, "completion_input_digest")) continue;
            if (!@hasField(BatchRequest, name)) @compileError("transaction intent field requires batch transport: " ++ name);
            @field(batch, name) = @field(self, name);
        }
        return batch;
    }

    pub fn fromBatch(batch: BatchRequest) !@This() {
        const transaction = batch.transaction orelse return error.InvalidBatchRequest;
        if (transaction != .prepare) return error.InvalidBatchRequest;
        var request: @This() = .{ .dag_authority_journal = transaction.prepare.dag_authority_journal, .dag_domains = transaction.prepare.dag_domains, .dag_source_provisional = transaction.prepare.dag_source_provisional, .replication_source_permit = transaction.prepare.replication_source_permit, .external_decision_owner = transaction.prepare.external_decision_owner, .external_activation = transaction.prepare.external_activation, .external_vote_admitted_at_ns = transaction.prepare.external_vote_admitted_at_ns, .document_revision_handoff = transaction.prepare.document_revision_handoff, .publication_capture = transaction.prepare.publication_capture, .completion_owner = transaction.prepare.completion_owner, .completion_ordinary_producer = transaction.prepare.ordinary_producer, .completion_legacy_producer = transaction.prepare.legacy_producer, .completion_source_purpose = transaction.prepare.source_purpose, .completion_source_scope = transaction.prepare.source_scope, .completion_source_checkpoint = transaction.prepare.source_checkpoint };
        @setEvalBranchQuota(2000);
        inline for (@typeInfo(@This()).@"struct".field_names) |name| {
            if (comptime std.mem.eql(u8, name, "dag_authority_journal") or std.mem.eql(u8, name, "dag_domains") or std.mem.eql(u8, name, "dag_source_provisional") or std.mem.eql(u8, name, "replication_source_permit") or std.mem.eql(u8, name, "external_decision_owner") or std.mem.eql(u8, name, "external_activation") or std.mem.eql(u8, name, "external_vote_admitted_at_ns") or std.mem.eql(u8, name, "document_revision_handoff") or std.mem.eql(u8, name, "publication_capture") or std.mem.eql(u8, name, "completion_owner") or std.mem.eql(u8, name, "completion_ordinary_producer") or std.mem.eql(u8, name, "completion_legacy_producer") or std.mem.eql(u8, name, "completion_source_purpose") or std.mem.eql(u8, name, "completion_source_scope") or std.mem.eql(u8, name, "completion_source_checkpoint") or std.mem.eql(u8, name, "source_admission") or std.mem.eql(u8, name, "completion_input_digest")) continue;
            if (!@hasField(BatchRequest, name)) @compileError("transaction intent field requires batch transport: " ++ name);
            @field(request, name) = @field(batch, name);
        }
        return request;
    }

    pub fn sourcePurpose(self: @This()) !?[32]u8 {
        if ((self.completion_ordinary_producer and self.completion_legacy_producer) or ((self.completion_ordinary_producer or self.completion_legacy_producer) and (self.completion_source_purpose != null or self.completion_source_scope != null or self.completion_source_checkpoint != null or self.source_admission != null))) return error.SourceTransactionIdentityConflict;
        if (self.completion_source_scope) |scope| {
            try scope.validate();
            if (self.completion_source_purpose == null or self.completion_owner == null or self.source_admission != null) return error.InvalidSourceAdmission;
            if (self.completion_source_checkpoint) |checkpoint| {
                if (checkpoint.receipt_window == 0 or !std.mem.eql(u8, &scope.binding, &checkpoint.binding) or scope.sequence != checkpoint.sequence) return error.SourceTransactionIdentityConflict;
            }
        }
        if (self.completion_source_checkpoint) |checkpoint| {
            try checkpoint.validate();
            const purpose = self.completion_source_purpose orelse return error.InvalidSourceAdmission;
            if (!std.mem.eql(u8, &checkpoint.purpose, &purpose)) return error.SourceTransactionIdentityConflict;
        }
        if (self.completion_source_purpose) |purpose| {
            if (self.source_admission != null or self.completion_owner == null or std.mem.allEqual(u8, &purpose, 0)) return error.InvalidSourceAdmission;
            return purpose;
        }
        return if (self.source_admission) |command| command.fingerprint() else null;
    }

    /// Compile the complete authenticated intent before freezing its input
    /// digest. A source command requires its global checkpoint participant;
    /// dropping it into a root-local PREPARE would lose acknowledgement safety.
    pub fn completionBatch(self: @This(), txn_id: TxnId, begin_timestamp: u64, topology_epoch: u64) !BatchRequest {
        if (self.source_admission != null) return error.UnsupportedOperation;
        _ = try self.sourcePurpose();
        if (self.completion_input_digest != null) return error.InvalidBatchRequest;
        if (self.restore_staging_scope != null or self.restore_staging_plan_id != null or self.external_decision_owner != null or self.external_activation) return error.UnsupportedOperation;
        const owner = self.completion_owner orelse return error.InvalidBatchRequest;
        try owner.validate();
        if (begin_timestamp == 0 or topology_epoch != owner.topology_epoch) return error.TopologyChanged;
        var request = self.asBatch(txn_id, topology_epoch);
        request.timestamp_ns = begin_timestamp;
        request.sync_level = .write;
        request.document_version_scheme = .revision_v1;
        return request;
    }
};

pub const SplitState = struct {
    phase: SplitPhase,
    split_key: []u8,
    new_shard_id: u64,
    started_at: u64,
    original_range_end: []u8,

    pub fn deinit(self: *SplitState, alloc: Allocator) void {
        alloc.free(self.split_key);
        alloc.free(self.original_range_end);
        self.* = undefined;
    }
};

pub fn freeSplitState(alloc: Allocator, state: ?SplitState) void {
    if (state) |owned| {
        var mutable = owned;
        mutable.deinit(alloc);
    }
}

pub const SplitDeltaEntry = struct {
    sequence: u64,
    timestamp: u64,
    writes: []BatchWrite,
    deletes: [][]u8,

    pub fn deinit(self: *SplitDeltaEntry, alloc: Allocator) void {
        for (self.writes) |write| {
            alloc.free(@constCast(write.key));
            alloc.free(@constCast(write.value));
        }
        if (self.writes.len > 0) alloc.free(self.writes);
        for (self.deletes) |key| alloc.free(key);
        if (self.deletes.len > 0) alloc.free(self.deletes);
        self.* = undefined;
    }
};

pub fn freeSplitDeltaEntries(alloc: Allocator, entries: []SplitDeltaEntry) void {
    for (entries) |*entry| entry.deinit(alloc);
    if (entries.len > 0) alloc.free(entries);
}

pub fn freeParticipantIds(alloc: Allocator, items: [][]u8) void {
    transactions_mod.freeParticipantList(alloc, items);
}

pub const ExecutionContext = struct {
    io: ?std.Io = null,
    max_parallelism: ?usize = null,
};

/// API transport metadata retained alongside the canonical graph execution
/// plan. Compatibility is deliberately represented only at this wire boundary;
/// graph executors continue to consume `NamedGraphQuery` exclusively.
pub const GraphQueryTransport = struct {
    /// Owned, normalized JSON object containing only the admitted named graph
    /// operations. It is safe to embed directly after a JSON field name.
    operations_json: []const u8,
    /// Borrowed identity of the immutable canonical operation slice produced by
    /// public admission. Derived requests may retain the complete admitted plan
    /// or clear it, but replacing the operations requires re-admission. This
    /// pointer is compared by identity only and is never dereferenced.
    admitted_operations_ptr: *const anyopaque,
    admitted_operations_len: usize,

    pub fn matchesOperations(self: GraphQueryTransport, operations: []const NamedGraphQuery) bool {
        return self.admitted_operations_len == operations.len and
            self.admitted_operations_ptr == @as(*const anyopaque, @ptrCast(operations.ptr));
    }

    pub fn deinit(self: *GraphQueryTransport, alloc: Allocator) void {
        alloc.free(@constCast(self.operations_json));
        self.* = undefined;
    }
};

pub const document_authority = @import("query/document_authority.zig");
/// Exact query-owned native IDs for a pinned dense index. Empty include is an
/// empty result; null include is unconstrained. Partial plans retain residuals.
pub const DenseIdSelection = struct {
    include: ?[]const u64 = null,
    exclude: []const u64 = &.{},
    residual: bool = true,
    pub fn deinit(self: @This(), a: Allocator) void {
        if (self.include) |ids| a.free(ids);
        a.free(self.exclude);
    }
};
pub const NativeKeyPredicate = struct {
    callback_dispatch: @import("../named_callback.zig").Dispatch = NativeBoundary.local_dispatch,

    ptr: *anyopaque,
    allows: *const fn (*anyopaque, []const u8) anyerror!bool,
    allows_many: ?*const fn (*anyopaque, []const []const u8, []bool) anyerror!void = null,
    select_dense: ?*const fn (*anyopaque, Allocator) anyerror!?DenseIdSelection = null,
    /// Changes only when exact query-owned constraints become materialized.
    constraint_revision: ?*const fn (*anyopaque) u64 = null,
    select_constraints: ?*const fn (*anyopaque, Allocator, SparseOrdinalLookup) anyerror!?SparseOrdinalSelection = null,
    select_range: ?*const fn (*anyopaque, Allocator, SparseOrdinalLookup, u32, u32) anyerror!?SparseOrdinalSelection = null,
    select_ordinals: ?*const fn (*anyopaque, Allocator, SparseOrdinalLookup) anyerror!?@import("../../encoding/roaring.zig").RoaringBitmap = null,
    const NativeCallbacks = struct { allows_many: @FieldType(NativeKeyPredicate, "allows_many"), allows: @FieldType(NativeKeyPredicate, "allows"), select_dense: @FieldType(NativeKeyPredicate, "select_dense"), select_constraints: @FieldType(NativeKeyPredicate, "select_constraints"), select_range: @FieldType(NativeKeyPredicate, "select_range"), select_ordinals: @FieldType(NativeKeyPredicate, "select_ordinals") };
    const NativeBoundary = @import("../named_callback.zig").Boundary(NativeCallbacks);
    /// The proxy is synchronous and must never escape the storage call.
    pub fn receiver(self: *const NativeKeyPredicate) NativeKeyPredicate {
        return .{ .ptr = @ptrCast(@constCast(self)), .allows = receivedAllows, .allows_many = if (self.allows_many != null) receivedMany else null, .select_dense = if (self.select_dense != null) receivedDense else null, .constraint_revision = if (self.constraint_revision != null) receivedRevision else null, .select_constraints = if (self.select_constraints != null) receivedConstraints else null, .select_range = if (self.select_range != null) receivedRange else null, .select_ordinals = if (self.select_ordinals != null) receivedOrdinals else null };
    }
    fn source(ptr: *anyopaque) *const NativeKeyPredicate {
        return @ptrCast(@alignCast(ptr));
    }
    fn receivedAllows(ptr: *anyopaque, key: []const u8) anyerror!bool {
        const self = source(ptr);
        return NativeBoundary.call("allows", self.callback_dispatch, self.allows, .{ self.ptr, key });
    }
    fn receivedMany(ptr: *anyopaque, keys: []const []const u8, output: []bool) anyerror!void {
        const self = source(ptr);
        return NativeBoundary.call("allows_many", self.callback_dispatch, self.allows_many.?, .{ self.ptr, keys, output });
    }
    fn receivedDense(ptr: *anyopaque, alloc: Allocator) anyerror!?DenseIdSelection {
        const self = source(ptr);
        return NativeBoundary.call("select_dense", self.callback_dispatch, self.select_dense.?, .{ self.ptr, alloc });
    }
    fn receivedRevision(ptr: *anyopaque) u64 {
        const self = source(ptr);
        return self.constraint_revision.?(self.ptr);
    }
    fn receivedConstraints(ptr: *anyopaque, alloc: Allocator, lookup: SparseOrdinalLookup) anyerror!?SparseOrdinalSelection {
        const self = source(ptr);
        return NativeBoundary.call("select_constraints", self.callback_dispatch, self.select_constraints.?, .{ self.ptr, alloc, lookup });
    }
    fn receivedRange(ptr: *anyopaque, alloc: Allocator, lookup: SparseOrdinalLookup, first: u32, last: u32) anyerror!?SparseOrdinalSelection {
        const self = source(ptr);
        return NativeBoundary.call("select_range", self.callback_dispatch, self.select_range.?, .{ self.ptr, alloc, lookup, first, last });
    }
    fn receivedOrdinals(ptr: *anyopaque, alloc: Allocator, lookup: SparseOrdinalLookup) anyerror!?@import("../../encoding/roaring.zig").RoaringBitmap {
        const self = source(ptr);
        return NativeBoundary.call("select_ordinals", self.callback_dispatch, self.select_ordinals.?, .{ self.ptr, alloc, lookup });
    }
};

/// Borrowed request-owned diagnostics. The callback crosses native runtime
/// archives without depending on their independent thread-local bindings.
/// Execution must finish before the request releases the callback context.
pub const GraphQueryDiagnosticSink = struct {
    ptr: *anyopaque,
    record_fn: *const fn (*anyopaque, []const u8, []const u8, []const u8) void,
};

pub const IndexAliasFence = struct {
    name: []const u8,
    incarnation: u64,
    // Aliases bind an incarnation. Plans built against a specific producer
    // definition also bind its physical configuration.
    config_hash: ?u64 = null,

    pub fn matches(self: @This(), generation: u64, fingerprint: ?u64) bool {
        if (self.incarnation != generation) return false;
        const expected = self.config_hash orelse return true;
        return expected != 0 and fingerprint == expected;
    }
};
pub const RecordedContextAudience = struct {
    pub const wire_field = "_recorded_context_audience";

    /// A wildcard needs the entire durable membership, including retired producers.
    all_artifacts: bool = false,
    artifacts: []const []const u8,
    /// Immutable source identities the coordinator has authorized for an
    /// unrestricted read, in strictly increasing byte order.
    allowed_source_ids: []const []const u8,

    pub fn jsonStringify(self: @This(), writer: anytype) !void {
        // Keep the named wire shape readable during rolling upgrades.
        if (!self.all_artifacts) return writer.write(.{ .artifacts = self.artifacts, .allowed_source_ids = self.allowed_source_ids });
        try writer.write(.{ .all_artifacts = true, .artifacts = self.artifacts, .allowed_source_ids = self.allowed_source_ids });
    }

    pub fn validate(self: @This()) !void {
        if (self.all_artifacts != (self.artifacts.len == 0)) return error.InvalidQueryRequest;
        for (self.artifacts) |artifact| if (artifact.len == 0) return error.InvalidQueryRequest;
        for (self.allowed_source_ids, 0..) |id, i| {
            if (i != 0 and std.mem.order(u8, self.allowed_source_ids[i - 1], id) != .lt)
                return error.InvalidQueryRequest;
        }
    }
};

pub const QueryInferenceBinding = struct {
    connections: *const @import("../../common/config.zig").Config.ConnectionsConfig,
    principal: ?[]const u8 = null,
    metadata_json: []const u8 = "",
};

/// A failed dispatch can already own retained cuts on a subset of shards.
pub const QueryReadiness = struct {
    captured: bool = false,

    pub fn canRetry(self: QueryReadiness, timeout_ns: u64) bool {
        return timeout_ns != 0 and !self.captured;
    }
};

pub const ReadMode = enum { published, at_least, snapshot };

/// Replica-independent floor issued only for an authoritative table timeline.
pub const StatementMinimum = struct {
    table_id: u64,
    lineage: [16]u8,
    instant: u128,
};

/// Per-group lower bounds, sorted once at admission. The caller does
/// not certify a cut. Only the storage cohort can establish one.
pub const ShardMinimum = struct {
    revision_domain: ?[16]u8 = null,
    table_id: u64 = 0,
    group_id: u64,
    read_revision: u64,

    pub fn less(_: void, left: ShardMinimum, right: ShardMinimum) bool {
        return left.group_id < right.group_id;
    }

    pub fn lookup(bounds: []const ShardMinimum, group: u64) !u64 {
        var lo: usize = 0;
        var hi = bounds.len;
        while (lo < hi) {
            const mid = lo + (hi - lo) / 2;
            const item = bounds[mid];
            if (item.group_id == group) return item.read_revision;
            if (item.group_id < group) lo = mid + 1 else hi = mid;
        }
        return error.InvalidQueryRequest;
    }
};
pub const max_statement_lag: u64 = 1024;

pub const SearchRequest = struct {
    /// Validate token lineage before comparing engine-local positions.
    /// Numeric minima are local to the addressed database.
    pub fn validateScalarDomain(self: *const SearchRequest, domain: ?[16]u8) !void {
        if (self.minimum_revision_token == null or self.minimum_revision == null) return;
        if (domain == null or !std.meta.eql(self.minimum_revision_domain, domain)) return error.InvalidQueryRequest;
    }

    /// The current group routes the call. Its owner runs over every
    /// original range in the authenticated cover, including aggregates.
    pub fn usesRetainedQueryCarrier(req: SearchRequest) bool {
        const cut = req.native_query_cut orelse return false;
        return !cut.create and cut.cover.len != 0;
    }

    pub fn hasDistributedFloor(self: *const SearchRequest) bool {
        return self.minimum_statement != null or self.minimum_shard_revisions.len != 0;
    }

    pub fn usesInferenceBinding(self: @This()) bool {
        if (self.evaluation_limit > 0) return true;
        const reranker = self.reranker orelse return false;
        return std.mem.startsWith(u8, reranker.model, "connections/");
    }

    /// Aggregations consume private rows even when the result contains
    /// only IDs and sort keys. Keep that requirement through planning.
    pub fn maskedAggregateInput(self: *const SearchRequest) bool {
        return !self.include_all_fields and self.fields.len == 0 and
            (self.aggregations_json.len != 0 or self.relation_aggregations_json.len != 0) and
            (self.order_by.len != 0 or self.remote_snapshot != null);
    }

    pub fn hasHitEvaluation(self: @This()) bool {
        return self.evaluation_limit > 0 and !self.evaluation_graph;
    }

    /// A worker reads the window selected by the coordinator. It must
    /// neither shrink it again nor invoke an evaluator for a second time.
    /// Owner-local graph scoring has a separate, explicitly bounded window.
    pub fn clearCoordinatorScoring(self: *SearchRequest) void {
        self.reranker = null;
        self.reranker_query_text = "";
        self.inference_binding = null;
        self.pruner = null;
        self.evaluation_json = "";
        self.evaluation_limit = 0;
        self.evaluation_matches = false;
        self.evaluation_graph = false;
    }

    pub fn clearRelationAggregations(self: *SearchRequest) void {
        self.relation_aggregations_json = "";
        self.relation_aggregation_sources = .{};
        self.captured_relations = &.{};
    }

    pub fn relationAggregationsNeedWindow(self: @This()) bool {
        return self.relation_aggregation_sources.candidates or self.relation_aggregation_sources.fused;
    }

    pub fn relationAggregationsNeedLists(self: @This()) bool {
        return self.relation_aggregation_sources.retrievers;
    }

    /// Private authoritative metadata assertion. Zero means no active masking;
    /// a nonzero value must match the installed policy before reading data.
    index_alias_fences: []const IndexAliasFence = &.{},
    /// Borrowed coordinator authority. Checked against the primary alongside
    /// index incarnation checks. No completeness claim about legacy artifacts.
    recorded_context_audience: ?RecordedContextAudience = null,
    privacy_policy_version: ?[64]u8 = null,
    // Borrowed from the trusted query coordinator. Never serialized.
    inference_binding: ?QueryInferenceBinding = null,
    /// Borrowed by synchronous coordinator stages only. Never serialize or
    /// retain this callback beyond the public query that owns the grant.
    derived_release: ?DerivedRelease = null,
    /// Trusted graph admission workspace; never part of the public wire DSL.
    graph_work_budget: ?*@import("../../graph/work_budget.zig").WorkBudget = null,
    /// Trusted request-local preparation, never decoded from public input.
    value_search_execution: @import("../../search/value_query.zig").Policy = .{},
    /// Borrowed, request-local proof of an already selected bounded key set.
    /// Retained after native filters are consumed; never encoded on the wire.
    value_search_candidate_keys: []const []const u8 = &.{},
    value_search_work: ?*@import("../../search/value_query.zig").Work = null,
    /// Selected under the read lease. Never trust a caller-supplied plan.
    primary_value_scan: bool = false,
    value_search_scope: ?@import("../../search/value_membership.zig").Scope = null,
    native_text_tie_rank: ?@import("../../search/scorer.zig").TieRank = null,
    text_navigation_plan: ?*const @import("../../search/search.zig").TextNavigationPlan = null,
    text_pattern_programs: ?*@import("../../search/query.zig").PatternPrograms = null,
    text_pattern_membership: ?*@import("../../search/query.zig").PatternMembership = null,
    /// Authenticated internal two-phase hydration, never set by public parsing.
    document_authority_mode: document_authority.Mode = .none,
    document_authority_group: u64 = 0,
    /// Synchronous native hydration output owner. Never serialized or parsed.
    /// Keep it alive until the returned bodies are moved or the result retires.
    document_output_allocator: ?Allocator = null,
    /// Allocation policy captured before synchronization obscures the owner.
    /// Exact bodies use reclaimable encoding scratch; never serialized.
    document_output_exact: bool = false,
    /// Embedded SQL reads projected JSONB at its stored precision and scale.
    preserve_json_numbers: bool = false,
    /// Immutable local projection borrowed until synchronous search completion.
    /// Never serialized or populated by a public request.
    document_projection_plan: ?@import("document_query.zig").BorrowedSpanProjection = null,
    /// Normalized final projection, owning selected source paths, expressions
    /// and data parameters. Pure output does not affect retrieval membership.
    field_projection_json: []const u8 = "",
    /// Request-owned immutable IR, borrowed only while its exact input remains
    /// live. Never serialized; created locally after expression validation.
    field_projection_plan: ?@import("../../api/field_projection.zig").BorrowedPlan = null,
    /// Trusted private worker delivery, never accepted at public ingress.
    field_projection_transport: bool = false,
    evaluation_json: []const u8 = "",
    evaluation_limit: u32 = 0,
    evaluation_matches: bool = false,
    /// Graph evaluation owns a separate collection window; base hit paging is unchanged.
    evaluation_graph: bool = false,
    /// Set only after catalog schema/index preparation; never populated by public JSON.
    prepared_read_table_id: u64 = 0,
    /// Request-owned routing map parallel to filter_doc_ids; never serialized.
    document_lookup_groups: []const u64 = &.{},
    /// Borrowed coordinator label; routing and storage continue using immutable identities.
    response_table_name: ?[]const u8 = null,
    /// Trusted coordinator response annotation. Never accepted from public JSON.
    read_mode: ?ReadMode = null,
    /// Public query default. A native timeline can satisfy this request at a
    /// published cut. Legacy and non-statement execution retain their barrier.
    prefer_published_statement: bool = false,
    minimum_revision: ?u64 = null,
    minimum_revision_token: ?[]const u8 = null,
    minimum_revision_domain: ?[16]u8 = null,
    minimum_statement: ?StatementMinimum = null,
    minimum_shard_revisions: []const ShardMinimum = &.{},
    response_live_read: bool = false,
    /// A peer with the v0.3.0 strict query decoder requires the original reply shape.
    omit_resolved_indexes: bool = false,
    /// Borrowed physical name of the queried table, set by the API read
    /// source together with `graph_index_complete_snapshot`. Graph executors
    /// canonicalize a `target_table` tag naming this table to the local
    /// (null) identity, mirroring the distributed coordinator's
    /// canonicalGraphNodeTable, so a self-table tag never stops expansion or
    /// splits node identity. Never populated by public JSON.
    graph_owning_table: []const u8 = "",
    /// True when the executing snapshot holds the graph index's COMPLETE
    /// row set: the table has exactly one group and the query was admitted
    /// for local (non-coordinated) graph execution. Local graph executors
    /// may then expand THROUGH cross-table tagged nodes — entity-sourced
    /// edges are document-owned rows in this same index, so the walk is a
    /// same-snapshot single-index read (the embedded DBCore entry points'
    /// justification). Never populated by public JSON.
    graph_index_complete_snapshot: bool = false,
    /// Trusted coordinator-selected wall time for graph contribution TTL.
    /// Zero asks a standalone local executor to capture the time itself.
    graph_ttl_now_ns: u64 = 0,
    query: Query = .{ .match_all = {} },
    index_name: ?[]const u8 = null,
    primary_text_index_name: ?[]const u8 = null,
    remote_snapshot: ?[]const u8 = null,
    /// Borrowed, trusted coordinator control; never accepted from public JSON.
    native_query_cut: ?@import("native_query_cut_contract.zig").Request = null,
    /// Trusted lower bound from already retained publication-wide winners.
    /// Strict score pruning only: equal scores retain their global tie chance.
    /// Never populated from public JSON or forwarded to count-only execution.
    minimum_competitive_score: ?f32 = null,
    /// Borrowed coordinator winners in this request's sort domain. Native
    /// ordered producers prune strictly worse primary tuples, retaining public
    /// identity ties and exact bitmap totals. Never accepted from public JSON.
    competitive_sort_boundary: []const std.json.Value = &.{},
    lake_read: ?struct {
        visibility: enum { accepted, published } = .accepted,
        through: ?struct { table_id: u64, object_generation: u64, wal_lsn: u64 } = null,
    } = null,
    aggregations_json: []const u8 = "",
    /// Aggregations a caller will compute over this result's hits. When each
    /// field they read is a typed doc-value column, hits carry those values
    /// as their stored body instead of the stored document
    /// (`aggregation_doc_values.zig`); otherwise stored documents load as usual.
    doc_value_aggregations_json: []const u8 = "",
    /// Set by the local storage owner after selecting a column-backed
    /// aggregation plan. Derived membership may then rely on live identity.
    aggregation_doc_value_scan: bool = false,
    count_only: bool = false,
    profile: bool = false,
    full_text: ?TextQuery = null,
    /// Text-native positive filter. Unlike `full_text`, this constrains every
    /// retrieval source without contributing a score.
    filter_text: ?TextQuery = null,
    /// Text-native negative filter. Matches are removed from every retrieval
    /// source without contributing a score.
    exclusion_text: ?TextQuery = null,
    filter_query_json: []const u8 = "",
    exclusion_query_json: []const u8 = "",
    /// Parse-once views of the two filter strings (`query/predicate.zig`),
    /// set by admission and shard decode and borrowed like the strings.
    /// Each serves only the exact string it was parsed from.
    parsed_filter: ?*const filter_predicate.Parsed = null,
    parsed_exclusion: ?*const filter_predicate.Parsed = null,
    /// The request's other filters (per-list, bindings, graph node filters),
    /// parsed once and found by content.
    parsed_filters: ?*const filter_predicate.ParsedSet = null,
    /// Trusted request-local row authorization predicate. Public request
    /// parsing never populates this field. The HTTP authorization boundary
    /// records it separately from retrieval filters so canonical graph MATCH
    /// can enumerate the complete authorized source relation without
    /// inheriting unrelated retrieval shaping. It is never serialized to a
    /// shard; ordinary retrieval still receives the conjoined predicate in
    /// `filter_query_json`.
    authorization_filter_query_json: []const u8 = "",
    full_text_queries: []const NamedFullTextQuery = &.{},
    doc_filter_bindings: []const NamedDocFilterBinding = &.{},
    dense: ?DenseKnnQuery = null,
    sparse: ?SparseKnnQuery = null,
    dense_queries: []const NamedDenseQuery = &.{},
    sparse_queries: []const NamedSparseQuery = &.{},
    graph_queries: []const NamedGraphQuery = &.{},
    /// Ranked traversals fused with the other retrieval lists, and their
    /// `_graph_retrievers` wire form, forwarded verbatim to shards.
    graph_retrievers: []const NamedGraphRetriever = &.{},
    graph_retrievers_json: []const u8 = "",
    list_filters: []const ListFilter = &.{},
    graph_metric_queries: []const NamedGraphMetricQuery = &.{},
    graph_metric_rerank: ?GraphMetricRerank = null,
    /// Trusted operator-owned graph admission ceilings. Public request parsing
    /// never reads these from JSON, and shard transport must not serialize them.
    graph_execution_limits: @import("../../graph/work_budget.zig").Limits = .{},
    /// Internal synchronous observer for physical adjacency work. A shard
    /// expansion RPC uses it to report rows hidden by graph TTL to its
    /// coordinator. It is never serialized or retained beyond search().
    graph_physical_scan_observation: ?*usize = null,
    /// Owned, validated API wire sidecar. Execution never inspects it; it is
    /// retained only for allocation-light owner proxying and response shaping.
    graph_query_transport: ?GraphQueryTransport = null,
    merge_config: ?MergeConfig = null,
    reranker: ?reranking_mod.Config = null,
    reranker_query_text: []const u8 = "",
    /// Order of the coordinator rerank stages, from the request's `rerank`
    /// list. Matters only when both a `reranker` and an `evaluate` stage run.
    rerank_order: RerankOrder = .{},
    /// Internal: a shard returns its fused union with per-list scores so the
    /// coordinator can fuse every shard's lists once (`_fusion_union`).
    fusion_union: bool = false,
    /// Coordinator only, never on the shard wire: aggregations over a named
    /// relation (`aggregations.<name>.from`), as the `_relation_aggregations`
    /// object `{name: {"from": <result set>, "aggregation": {...}}}`.
    relation_aggregations_json: []const u8 = "",
    relation_aggregation_sources: RelationAggregationSources = .{},
    /// Coordinator only: every relation beyond the page an aggregation `from`
    /// or a graph `result_ref` reads, by result set name.
    captured_relations: []const []const u8 = &.{},
    pruner: ?fusion_mod.Pruner = null,
    return_mode: ReturnMode = .parent,
    max_chunks_per_parent: u32 = 0,
    hierarchy_include_source: bool = false,
    hierarchy_include_unit: bool = false,
    hierarchy_omit_implicit_source_ancestor_document: bool = false,
    hierarchy_match_fields: []const []const u8 = &.{},
    hierarchy_match_include_all_fields: bool = true,
    hierarchy_grouped_matches: bool = false,
    /// Sorted physical unit keys for the expansion of a selected page.
    /// These constrain members independently of predicates on their source.
    hierarchy_unit_keys: []const []const u8 = &.{},
    hierarchy_group_level: HierarchyGroupLevel = .source,
    hierarchy_children: ?HierarchyChildrenRequest = null,
    /// Internal distributed-planning control. Parent-owned navigation and
    /// globally merged unit groups may return identity-only hits for payloads
    /// routed elsewhere; direct callers fail closed when payload is absent.
    /// Private coordinator proof: source predicates were evaluated on the
    /// same retained table cut before fanout to independent member owners.
    hierarchy_parent_admitted: bool = false,
    /// Process-local continuation within a SQL cursor's still-held QueryReadLease.
    hierarchy_lease_continuation: bool = false,
    defer_hierarchy_child_hydration: bool = false,
    hierarchy_source_fields: []const []const u8 = &.{},
    hierarchy_source_include_all_fields: bool = true,
    hierarchy_unit_fields: []const []const u8 = &.{},
    hierarchy_unit_include_all_fields: bool = true,
    fields: []const []const u8 = &.{},
    /// Highlighting options; null leaves `_highlights` out of every hit.
    highlight: ?HighlightRequest = null,
    order_by: []const SortField = &.{},
    search_after: []const std.json.Value = &.{},
    search_before: []const std.json.Value = &.{},
    include_all_fields: bool = true,
    defer_stored_projection: bool = false,
    limit: u32 = 10,
    offset: u32 = 0,
    include_stored: bool = true,
    search_effort: ?f32 = null,
    filter_prefix: []const u8 = "",
    distance_over: ?f32 = null,
    distance_under: ?f32 = null,
    filter_ids: []const u64 = &.{},
    exclude_ids: []const u64 = &.{},
    filter_doc_ids: []const []const u8 = &.{},
    filter_doc_ids_positive: bool = false,
    exclude_doc_ids: []const []const u8 = &.{},
    // Internal execution hook. Public callers should use raw document IDs,
    // filter JSON, or named bindings instead of constructing this pointer.
    resolved_doc_filter: ?*const anyopaque = null,
    // Internal text-index execution hook. This is request-local state used to
    // avoid converting text-native doc nums through shard ordinals and back.
    resolved_text_doc_filter: ?*const anyopaque = null,
    /// Request-local native metadata membership, never serialized to workers.
    native_key_predicate: ?NativeKeyPredicate = null,
    resolved_doc_filter_owned: bool = false,
    resolved_doc_filter_wire_context: ?ResolvedDocFilterWireContext = null,
    /// Request-local authorization hook used only by the distributed graph
    /// coordinator when an edge names a document in another table. The hook is
    /// never serialized to a shard worker; it resolves the target table to a
    /// trusted internal row predicate before owner-routed admission.
    graph_table_read_authorizer: ?GraphTableReadAuthorizer = null,
    /// Local-only, never serialized to remote shard workers.
    graph_query_diagnostic_sink: ?GraphQueryDiagnosticSink = null,
    identity_read_generation: ?u64 = null,
    execution_deadline_ns: ?u64 = null,
    /// Local coordinator clock, used to include query planning in response timing.
    public_query_started_ns: ?u64 = null,
    /// Internal diagnostics only. Never parsed from public query JSON.
    telemetry_statement_id: u128 = 0,
    /// Local values only. Omitted from forwarded requests and cache keys.
    telemetry_preparation: @import("operation_trace.zig").Preparation = .{},
    /// Borrowed for the synchronous coordinator call, including local encoding.
    public_query_clock: ?*const @import("antfly_runtime_abi").io_abi.Borrow = null,
    /// Borrowed listener lifecycle signal. It is request-local and must never
    /// be retained by asynchronous work after query execution returns.
    cancellation: ?CancellationToken = null,
    require_algebraic_filter_resolution: bool = false,
    distributed_text_stats: []const distributed_stats_mod.TextFieldStats = &.{},

    /// Remove both representations of the admitted graph plan. Keeping this
    /// operation centralized prevents derived requests from retaining proxy
    /// wire state after graph execution has been disabled.
    pub fn clearGraphQueries(self: *SearchRequest) void {
        self.graph_queries = &.{};
        self.graph_query_transport = null;
    }

    pub const DerivedRelease = struct {
        const errors = @import("antfly_runtime_abi").error_abi;

        ptr: *anyopaque,
        check: *const fn (*anyopaque) callconv(.c) errors.Status,

        // A query can invoke its HTTP owner's grant from a separately
        // compiled execution library. Zig error numbers are local to each
        // compilation, so translate at both ends of the callback.
        pub fn init(context: *anyopaque, comptime validate: *const fn (*anyopaque) anyerror!void) DerivedRelease {
            const Bridge = struct {
                fn run(raw: *anyopaque) callconv(.c) errors.Status {
                    validate(raw) catch |err| return errors.statusFromError(err);
                    return .ok;
                }
            };
            return .{ .ptr = context, .check = Bridge.run };
        }

        pub fn revalidate(self: DerivedRelease) !void {
            const status = self.check(self.ptr);
            if (!status.isOk()) return errors.errorFromStatus(status);
        }
    };
};

pub const max_canonical_hierarchy_groups: u32 = 100;
pub const max_canonical_hierarchy_matches_per_group: u32 = 100;
pub const max_canonical_hierarchy_total_matches: u32 = 1000;

// Every SearchRequest field must be deliberately classified for child
// traversal. The compile-time audit prevents newly added retrieval controls
// from becoming silently accepted no-ops at this storage boundary.
const hierarchy_children_validated_fields = [_][]const u8{
    "return_mode",
    "hierarchy_grouped_matches",
    "hierarchy_children",
    "fields",
    "order_by",
    "search_after",
    "include_all_fields",
    "limit",
    "offset",
    "include_stored",
};

const hierarchy_children_supported_internal_fields = [_][]const u8{
    "index_alias_fences",
    "recorded_context_audience",
    "privacy_policy_version",
    "graph_work_budget",
    // Conditional delivery runs after child authorization and retrieval.
    "field_projection_json",
    "field_projection_plan",
    "field_projection_transport",
    "value_search_candidate_keys",
    "value_search_work",
    "primary_value_scan",
    "value_search_scope",
    "document_authority_mode",
    "document_authority_group",
    "document_output_allocator",
    "document_output_exact",
    "preserve_json_numbers",
    "document_projection_plan",
    "response_table_name",
    "response_live_read",
    "read_mode",
    "prefer_published_statement",
    "minimum_revision",
    "minimum_revision_token",
    "minimum_revision_domain",
    "minimum_statement",
    "minimum_shard_revisions",
    "omit_resolved_indexes",
    "prepared_read_table_id",
    "native_query_cut",
    // The public retained capability accompanies the authenticated physical cut.
    "remote_snapshot",
    "document_lookup_groups",
    "filter_query_json",
    "exclusion_query_json",
    "parsed_filter",
    "parsed_exclusion",
    "parsed_filters",
    "authorization_filter_query_json",
    "hierarchy_parent_admitted",
    "hierarchy_lease_continuation",
    "defer_hierarchy_child_hydration",
    "defer_stored_projection",
    "filter_doc_ids",
    "filter_doc_ids_positive",
    "exclude_doc_ids",
    "resolved_doc_filter",
    "resolved_doc_filter_owned",
    "resolved_doc_filter_wire_context",
    "identity_read_generation",
    "derived_release",
    "execution_deadline_ns",
    "public_query_started_ns",
    "telemetry_statement_id",
    "telemetry_preparation",
    "public_query_clock",
    "cancellation",
    "graph_query_diagnostic_sink",
    "graph_execution_limits",
    "graph_physical_scan_observation",
    "graph_owning_table",
    "graph_index_complete_snapshot",
    "graph_ttl_now_ns",
};

const hierarchy_children_rejected_fields = [_][]const u8{
    "value_search_execution",
    "evaluation_json",
    "evaluation_limit",
    "evaluation_matches",
    "evaluation_graph",
    "query",
    "index_name",
    "primary_text_index_name",
    "lake_read",
    "aggregations_json",
    "doc_value_aggregations_json",
    "aggregation_doc_value_scan",
    "count_only",
    "profile",
    "full_text",
    "filter_text",
    "exclusion_text",
    "full_text_queries",
    "doc_filter_bindings",
    "dense",
    "sparse",
    "dense_queries",
    "sparse_queries",
    "graph_queries",
    "graph_metric_queries",
    "graph_metric_rerank",
    "graph_query_transport",
    "graph_retrievers",
    "graph_retrievers_json",
    "list_filters",
    "merge_config",
    "reranker",
    "rerank_order",
    "fusion_union",
    "relation_aggregations_json",
    "relation_aggregation_sources",
    "captured_relations",
    "reranker_query_text",
    "inference_binding",
    "pruner",
    "max_chunks_per_parent",
    "hierarchy_include_source",
    "hierarchy_include_unit",
    "hierarchy_omit_implicit_source_ancestor_document",
    "hierarchy_match_fields",
    "hierarchy_unit_keys",
    "hierarchy_match_include_all_fields",
    "hierarchy_group_level",
    "hierarchy_source_fields",
    "hierarchy_source_include_all_fields",
    "hierarchy_unit_fields",
    "hierarchy_unit_include_all_fields",
    "search_before",
    "highlight",
    "search_effort",
    "filter_prefix",
    "distance_over",
    "distance_under",
    "filter_ids",
    "exclude_ids",
    "resolved_text_doc_filter",
    "native_key_predicate",
    "graph_table_read_authorizer",
    "require_algebraic_filter_resolution",
    "distributed_text_stats",
    "minimum_competitive_score",
    "competitive_sort_boundary",
    "text_navigation_plan",
    "text_pattern_programs",
    "text_pattern_membership",
    "native_text_tie_rank",
};

fn auditHierarchyChildrenSearchRequestFields() void {
    @setEvalBranchQuota(10_000);
    inline for (comptime std.meta.fieldNames(SearchRequest)) |reflected_name| {
        comptime var classifications: usize = 0;
        inline for (hierarchy_children_validated_fields) |name| {
            if (std.mem.eql(u8, reflected_name, name)) classifications += 1;
        }
        inline for (hierarchy_children_supported_internal_fields) |name| {
            if (std.mem.eql(u8, reflected_name, name)) classifications += 1;
        }
        inline for (hierarchy_children_rejected_fields) |name| {
            if (std.mem.eql(u8, reflected_name, name)) classifications += 1;
        }
        if (classifications != 1) {
            @compileError("SearchRequest field must have exactly one hierarchy-children policy: " ++ reflected_name);
        }
    }
}

/// Validate the fully normalized storage contract for sequential hierarchy
/// traversal. Public parsers enforce the same shape, but typed and internal
/// callers also cross this boundary and must never be able to trigger unchecked
/// cursor indexing or accidentally request unbounded materialization.
pub fn canonicalHierarchyChildrenRequestIsValid(req: SearchRequest) bool {
    @setEvalBranchQuota(100_000);
    comptime auditHierarchyChildrenSearchRequestFields();
    const children = req.hierarchy_children orelse return !req.hierarchy_parent_admitted;
    if (children.unit_artifact_name) |name| if (name.len == 0 or children.artifact_name != null) return false;
    if (children.literal_hint) |hint| if (children.artifact_name == null or !hint.valid()) return false;
    if (req.hierarchy_parent_admitted and children.artifact_name == null) return false;
    if (children.parent_level != .source or children.level != .unit) return false;
    if (children.parent_ids.len != 0) {
        if (children.parent_id.len != 0 or children.artifact_name == null or children.parent_ids.len > 100) return false;
        for (children.parent_ids, 0..) |id, i| {
            if (id.len == 0) return false;
            for (children.parent_ids[0..i]) |prior| if (std.mem.eql(u8, id, prior)) return false;
        }
    } else if (children.parent_id.len == 0) return false;
    if (req.return_mode != (if (children.artifact_name != null) ReturnMode.member else ReturnMode.unit) or req.hierarchy_grouped_matches or req.max_chunks_per_parent != 0) return false;
    // Traversal is deliberately not a retrieval operation. Reject every
    // scoring, ranking, or transform control at this final typed boundary so
    // embedded callers and worker envelopes cannot receive plausible-looking
    // results for options that navigation would otherwise ignore. Internal
    // authorization constraints and lifecycle controls remain supported.
    const defaults = SearchRequest{};
    inline for (hierarchy_children_rejected_fields) |field_name| {
        const value = @field(req, field_name);
        const info = @typeInfo(@TypeOf(value));
        if (comptime info == .pointer and info.pointer.size == .slice) {
            // std.meta.eql compares slice addresses. Empty controls can come
            // from another compiled owner or an allocator's empty sentinel;
            // neither changes the request. Nonempty controls remain rejected.
            comptime std.debug.assert(@field(defaults, field_name).len == 0);
            if (value.len != 0) return false;
        } else if (!std.meta.eql(value, @field(defaults, field_name))) return false;
    }
    if (req.limit == 0 or req.limit > max_canonical_hierarchy_groups) return false;
    if (req.offset != 0 or req.count_only or req.aggregations_json.len > 0) return false;
    if (req.search_before.len > 0 or (req.include_all_fields and children.artifact_name == null)) return false;
    if (req.order_by.len != 2 or
        !std.mem.eql(u8, req.order_by[0].field, "_hierarchy.position") or
        req.order_by[0].desc or
        !std.mem.eql(u8, req.order_by[1].field, "_id") or
        req.order_by[1].desc)
    {
        return false;
    }
    if (req.search_after.len == 0) return true;
    return req.search_after.len == 2 and
        req.search_after[0] == .string and
        req.search_after[1] == .string;
}

test "db canonical hierarchy traversal rejects typed retrieval controls with distinct empty owners" {
    const order = [_]SortField{ .{ .field = "_hierarchy.position" }, .{ .field = "_id" } };
    const base: SearchRequest = .{
        .hierarchy_children = .{ .parent_id = "source" },
        .return_mode = .unit,
        .order_by = &order,
        .include_all_fields = false,
        .fields = &.{"text"},
        .limit = 1,
    };
    try std.testing.expect(canonicalHierarchyExecutionWithinBudget(base));
    inline for (hierarchy_children_rejected_fields) |name| {
        const info = @typeInfo(@FieldType(SearchRequest, name));
        if (comptime info == .pointer and info.pointer.size == .slice) {
            // Deliberately give each empty control a real backing address,
            // rather than the validator owner's default literal/sentinel.
            var backing: [1]info.pointer.child = undefined;
            var req = base;
            @field(req, name) = backing[0..0];
            try std.testing.expect(canonicalHierarchyExecutionWithinBudget(req));
            @field(req, name) = &backing;
            try std.testing.expect(!canonicalHierarchyExecutionWithinBudget(req));
        }
    }
}

pub fn canonicalHierarchyExecutionWithinBudget(req: SearchRequest) bool {
    if (!canonicalHierarchyChildrenRequestIsValid(req)) return false;
    if (!req.hierarchy_grouped_matches) return true;
    if (req.limit == 0 or req.limit > max_canonical_hierarchy_groups) return false;
    if (req.max_chunks_per_parent == 0 or
        req.max_chunks_per_parent > max_canonical_hierarchy_matches_per_group)
    {
        return false;
    }
    return @as(u64, req.limit) * @as(u64, req.max_chunks_per_parent) <=
        max_canonical_hierarchy_total_matches;
}

/// Return the first phase of a canonical grouped hierarchy query. Distributed
/// coordinators use this request on every shard, merge the global group page,
/// and only then issue one bounded expansion for those selected groups.
pub fn canonicalGroupedMatchSelectionRequest(req: SearchRequest) SearchRequest {
    if (!req.hierarchy_grouped_matches or
        (req.return_mode != .parent_with_chunks and req.return_mode != .unit_with_chunks) or
        req.max_chunks_per_parent == 0)
    {
        return req;
    }
    var selection = req;
    selection.return_mode = switch (req.hierarchy_group_level) {
        .source => .parent,
        .unit => .unit,
    };
    selection.max_chunks_per_parent = 0;
    selection.hierarchy_grouped_matches = false;
    return selection;
}

pub fn projectsPassageText(req: SearchRequest) bool {
    const options = req.highlight orelse return false;
    if (!req.hierarchy_grouped_matches) return false;
    if (options.fields.len > 0 and !hasPassageField(options.fields)) return false;
    if (req.hierarchy_match_include_all_fields) return !req.defer_stored_projection or req.include_all_fields or hasPassageField(req.fields);
    return hasPassageField(req.hierarchy_match_fields);
}
fn hasPassageField(fields: []const []const u8) bool {
    for (fields) |field| if (std.mem.eql(u8, field, "text")) return true;
    return false;
}

/// Build a bounded grouped-match request. `parent_filter` may contain one
/// source for local expansion or the complete globally selected page for a
/// distributed batch expansion.
pub fn canonicalGroupedMatchExpansionRequest(
    req: SearchRequest,
    parent_filter: []const []const u8,
) SearchRequest {
    var match_req = req;
    match_req.offset = 0;
    match_req.limit = @intCast(parent_filter.len);
    // Top-level cursors page source groups. They must never be applied to the
    // independently ranked descendants within the selected groups.
    match_req.search_after = &.{};
    match_req.search_before = &.{};
    match_req.filter_doc_ids = parent_filter;
    match_req.filter_doc_ids_positive = true;
    match_req.clearGraphQueries();
    match_req.aggregations_json = "";
    match_req.count_only = false;
    match_req.profile = false;
    return match_req;
}

/// Build the exact per-source descendant query used by a storage shard after
/// its source groups have been selected.
pub fn canonicalGroupedMatchDescendantRequest(
    req: SearchRequest,
    parent_filter: []const []const u8,
) SearchRequest {
    var match_req = canonicalGroupedMatchExpansionRequest(req, parent_filter);
    // Compute positional evidence once, on the final projected passages.
    match_req.highlight = null;
    match_req.return_mode = .chunk;
    match_req.max_chunks_per_parent = 0;
    match_req.hierarchy_grouped_matches = false;
    match_req.limit = req.max_chunks_per_parent;
    match_req.fields = req.hierarchy_match_fields;
    match_req.include_all_fields = req.hierarchy_match_include_all_fields;
    match_req.include_stored = match_req.include_all_fields or
        match_req.fields.len > 0 or
        match_req.reranker != null;
    return match_req;
}

pub const GraphTableReadAuthorization = struct {
    allowed: bool,
    /// Binding alone does not require a document-existence or predicate read.
    requires_document_admission: bool = true,
    /// Owned physical routing name; authorization remains against the logical target.
    physical_table_name: ?[]u8 = null,
    /// Owned by this value when non-null.
    filter_query_json: ?[]u8 = null,

    pub fn deinit(self: *GraphTableReadAuthorization, alloc: std.mem.Allocator) void {
        if (self.physical_table_name) |value| alloc.free(value);
        if (self.filter_query_json) |value| alloc.free(value);
        self.* = undefined;
    }
};

pub const GraphTableReadAuthorizer = struct {
    const NativeCallbacks = struct {
        authorize_table: @FieldType(GraphTableReadAuthorizer, "authorize_table"),
        authorize_projection: @FieldType(GraphTableReadAuthorizer, "authorize_projection"),
    };
    const NativeBoundary = @import("../named_callback.zig").Boundary(NativeCallbacks);
    response_names: ?*const std.StringHashMapUnmanaged([]const u8) = null,
    callback_dispatch: @import("../named_callback.zig").Dispatch = NativeBoundary.local_dispatch,

    ctx: ?*const anyopaque,
    authorize_table: *const fn (
        ctx: ?*const anyopaque,
        alloc: std.mem.Allocator,
        table_name: []const u8,
    ) anyerror!GraphTableReadAuthorization,

    /// The physical target has already passed table admission. The returned
    /// audience borrows the coordinator's request arena until hydration ends.
    authorize_projection: ?*const fn (
        ctx: ?*const anyopaque,
        physical_name: []const u8,
        fields: []const []const u8,
    ) anyerror!RecordedContextAudience = null,

    pub fn authorizeProjection(
        self: GraphTableReadAuthorizer,
        physical_name: []const u8,
        fields: []const []const u8,
    ) !RecordedContextAudience {
        const callback = self.authorize_projection orelse return error.UnsupportedQueryRequest;
        const audience = try NativeBoundary.call("authorize_projection", self.callback_dispatch, callback, .{ self.ctx, physical_name, fields });
        try audience.validate();
        return audience;
    }

    pub fn authorize(
        self: GraphTableReadAuthorizer,
        alloc: std.mem.Allocator,
        table_name: []const u8,
    ) !GraphTableReadAuthorization {
        return try NativeBoundary.call("authorize_table", self.callback_dispatch, self.authorize_table, .{ self.ctx, alloc, table_name });
    }
};

pub const SortField = struct {
    field: []const u8,
    desc: bool = false,
};

/// A literal document and a generated member can have identical public IDs.
/// Keep the normal tuple (including the exact public ID) for artifacts. On a
/// mixed text index only, tag literal documents in the artifact namespace.
/// This must be decided per hit, even when the other hit is on another shard.
pub const SortTuple = struct {
    pub fn literalDocument(hit: *const SearchHit) bool {
        return hit.artifact_ref == null and @import("artifact_ids.zig").isPublicArtifactId(hit.id);
    }

    /// The HTTP decoder checks the shape before it binds hierarchy controls.
    pub fn validWidth(values: []const std.json.Value, fields: usize) bool {
        if (values.len == fields) return true;
        if (fields == 0 or values.len != fields + 1) return false;
        return values[fields] == .bool and values[fields].bool and
            values[fields - 1] == .string and @import("artifact_ids.zig").isPublicArtifactId(values[fields - 1].string);
    }

    pub fn validCursor(req: *const SearchRequest, values: []const std.json.Value, fields: usize) bool {
        return values.len == fields or (req.hierarchy_children == null and
            (req.return_mode == .member or req.return_mode == .chunk) and validWidth(values, fields));
    }

    pub fn validHit(req: *const SearchRequest, hit: *const SearchHit, fields: usize) bool {
        return hit.sort_values.len == fields or (literalDocument(hit) and validCursor(req, hit.sort_values, fields));
    }

    /// Compare only after an equal public ID. A tagged literal sorts first.
    /// Partial native keys may omit JSON values. Check for the tag explicitly.
    pub fn compareNamespace(left: []const std.json.Value, right: []const std.json.Value, fields: usize) std.math.Order {
        if (left.len == right.len) return .eq;
        const lhs = left.len > fields and validWidth(left, fields);
        const rhs = right.len > fields and validWidth(right, fields);
        return std.math.order(@intFromBool(rhs), @intFromBool(lhs));
    }
};

pub const ResolvedDocFilterWireContext = struct {
    namespace: doc_identity_mod.Namespace,
    identity_read_generation: u64,
};

pub const NamedDocFilterBinding = struct {
    name: []const u8,
    filter_query_json: []const u8,
};

pub const NamedGraphInputSet = struct {
    name: []const u8,
    hit_ids: []const []const u8 = &.{},
    total_hits: u32 = 0,
};

pub const ReturnMode = enum {
    parent,
    /// Compatibility spelling for raw chunk/member results.
    chunk,
    parent_with_chunks,
    unit,
    unit_with_chunks,
    /// Return each indexed source member without hierarchy grouping. This is
    /// the precise name for raw results from heterogeneous artifact unions.
    /// Appended to preserve the numeric ABI of the established modes.
    member,
};

pub const HierarchyGroupLevel = enum {
    source,
    unit,
};

pub const MemberLiteralHint = struct {
    index: []const u8,
    field: []const u8,
    contains: []const u8,

    pub fn valid(self: @This()) bool {
        return validLength(self.index, 1, 256) and validLength(self.field, 1, 256) and validLength(self.contains, 3, 4096);
    }

    fn validLength(value: []const u8, min: usize, max: usize) bool {
        if (value.len < min or value.len > max * 4) return false;
        const length = std.unicode.utf8CountCodepoints(value) catch return false;
        return length >= min and length <= max;
    }
};
pub const HierarchyChildrenRequest = struct {
    /// Optional scope for ordered extraction units. artifact_name selects
    /// the distinct member scan with its own cursor and admission rules.
    unit_artifact_name: ?[]const u8 = null,
    literal_hint: ?MemberLiteralHint = null,
    artifact_name: ?[]const u8 = null,
    parent_id: []const u8 = "",
    parent_ids: []const []const u8 = &.{},
    parent_level: HierarchyGroupLevel = .source,
    level: HierarchyGroupLevel = .unit,
};

pub const RerankStage = enum { graph_metric, model, evaluate };

/// The order of the rerank stages, from the request's `rerank` list. The
/// graph metric blend runs inside retrieval when it precedes every other
/// stage present; otherwise the coordinator applies it at its position.
pub const RerankOrder = struct {
    stages: [3]RerankStage = .{ .graph_metric, .model, .evaluate },
    /// Coordinator only, never on the wire: retrieval fused globally, so a
    /// leading graph metric blend runs after fusion at the coordinator
    /// instead of inside each shard's retrieval.
    graph_metric_at_coordinator: bool = false,

    pub fn isDefault(self: RerankOrder) bool {
        return std.meta.eql(self.stages, (RerankOrder{}).stages);
    }

    /// Parses a comma-separated stage list ("evaluate,model"); stages left
    /// out follow in the default order.
    pub fn parse(text: []const u8) ?RerankOrder {
        var out: RerankOrder = .{};
        var count: usize = 0;
        var seen: [3]bool = @splat(false);
        var it = std.mem.splitScalar(u8, text, ',');
        while (it.next()) |name| {
            const stage = std.meta.stringToEnum(RerankStage, name) orelse return null;
            if (seen[@backingInt(stage)] or count == 3) return null;
            seen[@backingInt(stage)] = true;
            out.stages[count] = stage;
            count += 1;
        }
        for (RerankOrder.default_stages) |stage| if (!seen[@backingInt(stage)]) {
            out.stages[count] = stage;
            count += 1;
        };
        return out;
    }

    const default_stages = [_]RerankStage{ .graph_metric, .model, .evaluate };

    pub fn writeAlloc(self: RerankOrder, alloc: Allocator) ![]u8 {
        return std.fmt.allocPrint(alloc, "{s},{s},{s}", .{ @tagName(self.stages[0]), @tagName(self.stages[1]), @tagName(self.stages[2]) });
    }

    /// The present stages, in order.
    pub fn present(self: RerankOrder, req: anytype, out: *[3]RerankStage) []const RerankStage {
        var n: usize = 0;
        for (self.stages) |stage| {
            const has = switch (stage) {
                .graph_metric => req.graph_metric_rerank != null,
                .model => req.reranker != null,
                .evaluate => req.evaluation_limit > 0,
            };
            if (has) {
                out[n] = stage;
                n += 1;
            }
        }
        return out[0..n];
    }

    /// Each present stage's window: how many of its input it reranks. The
    /// first stage's window is the retrieval window, and each later stage
    /// reranks the top of its predecessor's output. A first stage without a
    /// `candidate_count` covers what the stages after it need (so a model
    /// reranker before `evaluate` orders every evaluated candidate); a later
    /// one reranks everything its predecessor kept.
    pub fn windows(self: RerankOrder, req: anytype, out: *[3]u32) []const u32 {
        var stage_buf: [3]RerankStage = undefined;
        const stages = self.present(req, &stage_buf);
        var specs: [3]Window = undefined;
        for (stages, 0..) |stage, i| specs[i] = .{
            .explicit = explicitStageWindow(req, stage),
            .fallback = defaultStageWindow(req, stage),
        };
        return resolveWindows(specs[0..stages.len], out);
    }

    pub fn retrievalWindow(self: RerankOrder, req: SearchRequest) ?u32 {
        var staged = req;
        if (req.evaluation_graph) staged.evaluation_limit = 0;
        var buf: [3]u32 = undefined;
        const counts = self.windows(staged, &buf);
        return if (counts.len > 0) counts[0] else null;
    }

    pub const Window = struct { explicit: ?u32, fallback: u32 };

    pub fn resolveWindows(specs: []const Window, out: *[3]u32) []const u32 {
        var i = specs.len;
        while (i > 0) {
            i -= 1;
            const later = if (i + 1 < specs.len) out[i + 1] else 0;
            out[i] = specs[i].explicit orelse @max(specs[i].fallback, later);
        }
        for (specs, 0..) |spec, j| {
            if (j > 0 and spec.explicit == null) out[j] = out[j - 1];
        }
        return out[0..specs.len];
    }

    /// A later stage cannot rerank candidates an earlier stage dropped.
    pub fn validateWindows(self: RerankOrder, req: anytype) !void {
        var stage_buf: [3]RerankStage = undefined;
        const stages = self.present(req, &stage_buf);
        var window_buf: [3]u32 = undefined;
        const counts = self.windows(req, &window_buf);
        if (stages.len > 1) for (stages[1..], 1..) |stage, j| {
            if (explicitStageWindow(req, stage)) |count| if (count > counts[j - 1]) return error.InvalidQueryRequest;
        };
    }

    fn explicitStageWindow(req: anytype, stage: RerankStage) ?u32 {
        return switch (stage) {
            .graph_metric => req.graph_metric_rerank.?.candidate_count,
            .model => if (req.reranker.?.candidate_count) |count| std.math.cast(u32, count) orelse std.math.maxInt(u32) else null,
            .evaluate => req.evaluation_limit,
        };
    }

    fn defaultStageWindow(req: anytype, stage: RerankStage) u32 {
        return switch (stage) {
            .graph_metric => graphMetricRerankCandidateCount(req.graph_metric_rerank.?, req.offset, req.limit),
            .model, .evaluate => req.offset +| req.limit,
        };
    }

    /// Whether retrieval applies the graph metric blend (it is first).
    pub fn graphMetricInRetrieval(self: RerankOrder, req: anytype) bool {
        if (self.graph_metric_at_coordinator) return false;
        var buf: [3]RerankStage = undefined;
        const stages = self.present(req, &buf);
        return stages.len == 0 or stages[0] == .graph_metric;
    }
};

pub const NamedGraphQuery = struct {
    name: []const u8,
    query: graph_query_mod.GraphQuery,
};

/// A structured filter that applies to one retrieval list only, on top of the
/// request's shared filter. `list` is a named text list or `$full_text_results`
/// for text, and the index name for dense and sparse lists.
pub const ListFilter = struct {
    list: []const u8,
    filter_query_json: []const u8,
};

/// A traversal that ranks: it starts from another retrieval list, and each
/// reached node scores 1 / (1 + path distance) (hop count when unweighted),
/// so the list fuses with text and vector lists.
pub const NamedGraphRetriever = struct {
    name: []const u8,
    /// Executor name of the ranked list the traversal starts from.
    start_set: []const u8,
    query: graph_query_mod.GraphQuery,
    /// The retriever's `score` as JSON (`api/traverse_score.zig`); empty
    /// for the default `path_cost`.
    score_json: []const u8 = "",
};

pub const GraphMetricFreshness = enum {
    published,
    fresh,
};

pub const GraphMetricDirection = enum { out, in, both };

pub const GraphMetricQuery = struct {
    index_name: []const u8,
    metric_name: []const u8,
    top_k: u32 = 10,
    freshness: GraphMetricFreshness = .published,
    /// Query-seeded personalized PageRank: teleport mass restricted to these
    /// node keys. The ranking is computed at query time from the current edge
    /// snapshot, so seeds require freshness=fresh; published generations are
    /// global-only. Seed keys absent from the graph are skipped, not errors.
    seed_nodes: []const []const u8 = &.{},
    /// Damping override for personalized reads. Null keeps the metric's
    /// configured damping. Only valid together with seed_nodes.
    damping: ?f64 = null,
    direction: GraphMetricDirection = .out,
};

pub const NamedGraphMetricQuery = struct {
    name: []const u8,
    query: GraphMetricQuery,
};

pub const GraphMetricRerank = struct {
    index_name: []const u8,
    metric_name: []const u8,
    freshness: GraphMetricFreshness = .published,
    candidate_count: ?u32 = null,
    base_weight: f64 = 1.0,
    weight: f64 = 1.0,
    missing_score: f64 = 0.0,
    /// Query-seeded personalized PageRank blend: metric feature scores are
    /// computed at query time with teleport mass restricted to these node
    /// keys. Requires freshness=fresh; published generations are global-only.
    seed_nodes: []const []const u8 = &.{},
    /// Damping override for personalized blends. Only valid with seed_nodes.
    damping: ?f64 = null,
    direction: GraphMetricDirection = .out,
};

pub const graph_metric_rerank_max_candidates: u32 = 10_000;
pub const graph_metric_rerank_default_oversample: u32 = 4;

pub fn graphMetricRerankCandidateCount(rerank: GraphMetricRerank, offset: u32, limit: u32) u32 {
    if (rerank.candidate_count) |count| return count;
    return defaultGraphMetricWindow(offset, limit);
}

pub fn defaultGraphMetricWindow(offset: u32, limit: u32) u32 {
    const page_boundary = offset +| limit;
    const adaptive = offset +| (limit *| graph_metric_rerank_default_oversample);
    return @min(graph_metric_rerank_max_candidates, @max(page_boundary, adaptive));
}

pub fn validateGraphMetricRerankWindow(rerank: GraphMetricRerank, offset: u32, limit: u32) !void {
    const page_boundary = offset +| limit;
    if (page_boundary > graph_metric_rerank_max_candidates) return error.QueryCandidateBudgetExceeded;
    if (rerank.candidate_count) |count| {
        if (count == 0 or count > graph_metric_rerank_max_candidates or count < page_boundary)
            return error.InvalidQueryRequest;
    }
}

pub const NamedFullTextQuery = struct {
    name: []const u8,
    index_name: []const u8,
    query: TextQuery,
};

pub const NamedDenseQuery = struct {
    name: []const u8,
    index_name: []const u8,
    query: DenseKnnQuery,
};

pub const NamedSparseQuery = struct {
    name: []const u8,
    index_name: []const u8,
    query: SparseKnnQuery,
};

pub const MergeConfig = struct {
    strategy: fusion_mod.FusionStrategy = .rrf,
    rank_constant: f64 = 60.0,
    window_size: u32 = 0,
    weights: []const fusion_mod.NamedWeight = &.{},
};

/// Request-side highlighting options. See `QueryHighlight` in the public
/// spec; fragments are computed on the node that owns the stored documents.
pub const HighlightRequest = struct {
    /// Source fields to highlight. Empty means every root field the full-text
    /// query references.
    fields: []const []const u8 = &.{},
    fragment_size: u32 = 150,
    max_fragments: u32 = 3,
};

pub const HighlightSpan = struct {
    start: u32,
    end: u32,
};

pub const HighlightFragment = struct {
    text: []u8,
    offset: u32,
    /// Array index for one array; flattened value ordinal for paths through multiple arrays.
    item: ?u32 = null,
    spans: []HighlightSpan,
};

pub const HighlightedField = struct {
    field: []u8,
    fragments: []HighlightFragment,
};

pub fn freeHighlightFragment(alloc: Allocator, fragment: *HighlightFragment) void {
    alloc.free(fragment.text);
    if (fragment.spans.len > 0) alloc.free(fragment.spans);
    fragment.* = undefined;
}

pub fn freeHighlightedField(alloc: Allocator, field: *HighlightedField) void {
    alloc.free(field.field);
    for (field.fragments) |*fragment| freeHighlightFragment(alloc, fragment);
    if (field.fragments.len > 0) alloc.free(field.fragments);
    field.* = undefined;
}

pub fn freeHighlights(alloc: Allocator, items: []HighlightedField) void {
    for (items) |*item| freeHighlightedField(alloc, item);
    if (items.len > 0) alloc.free(items);
}

pub fn cloneHighlights(alloc: Allocator, items: []const HighlightedField) ![]HighlightedField {
    if (items.len == 0) return &.{};
    const cloned = try alloc.alloc(HighlightedField, items.len);
    var initialized: usize = 0;
    errdefer {
        for (cloned[0..initialized]) |*field| freeHighlightedField(alloc, field);
        alloc.free(cloned);
    }
    for (items, 0..) |item, i| {
        const field = try alloc.dupe(u8, item.field);
        errdefer alloc.free(field);
        const fragments = try alloc.alloc(HighlightFragment, item.fragments.len);
        var fragments_initialized: usize = 0;
        errdefer {
            for (fragments[0..fragments_initialized]) |*fragment| freeHighlightFragment(alloc, fragment);
            alloc.free(fragments);
        }
        for (item.fragments, 0..) |fragment, j| {
            const text = try alloc.dupe(u8, fragment.text);
            errdefer alloc.free(text);
            fragments[j] = .{
                .text = text,
                .offset = fragment.offset,
                .item = fragment.item,
                .spans = try alloc.dupe(HighlightSpan, fragment.spans),
            };
            fragments_initialized += 1;
        }
        cloned[i] = .{ .field = field, .fragments = fragments };
        initialized += 1;
    }
    return cloned;
}

pub const GraphMetricRerankScoreDetails = struct {
    index_name: []u8,
    metric_name: []u8,
    base_score: f64 = 0.0,
    base_weight: f64 = 1.0,
    metric_score: ?f64 = null,
    metric_score_used: f64 = 0.0,
    metric_weight: f64 = 1.0,
    missing_score_used: bool = false,
    final_score: f64 = 0.0,
    published_generation: u64 = 0,

    pub fn clone(self: GraphMetricRerankScoreDetails, alloc: Allocator) !GraphMetricRerankScoreDetails {
        const index_name = try alloc.dupe(u8, self.index_name);
        errdefer alloc.free(index_name);
        const metric_name = try alloc.dupe(u8, self.metric_name);
        errdefer alloc.free(metric_name);
        return .{
            .index_name = index_name,
            .metric_name = metric_name,
            .base_score = self.base_score,
            .base_weight = self.base_weight,
            .metric_score = self.metric_score,
            .metric_score_used = self.metric_score_used,
            .metric_weight = self.metric_weight,
            .missing_score_used = self.missing_score_used,
            .final_score = self.final_score,
            .published_generation = self.published_generation,
        };
    }

    pub fn deinit(self: *GraphMetricRerankScoreDetails, alloc: Allocator) void {
        alloc.free(self.index_name);
        alloc.free(self.metric_name);
        self.* = undefined;
    }
};

pub const ColumnSource = @import("column_source.zig").Row;
pub const ColumnSourcePage = @import("column_source.zig").Page;

/// Producer receipt for normalized, publicly projected JSON. This is local
/// execution evidence, never a document-access grant or a wire input. Its bytes
/// remain owned by SearchHit; replacement or transport serialization retires it.
pub const FinalizedSource = struct {
    bytes: []const u8,
    pub fn matches(self: @This(), bytes: []const u8) bool {
        return self.bytes.ptr == bytes.ptr and self.bytes.len == bytes.len;
    }
};

/// Hierarchy fields, unlike deferred top-level fields, travel to the
/// worker unchanged. An ancestor decoded from its response already has
/// that request's mask. Track the two bodies independently because the
/// coordinator may hydrate either one after selecting groups.
pub const ProjectedAncestors = packed struct {
    source: bool = false,
    unit: bool = false,

    pub fn markWorkerOutput(req: SearchRequest, hits: []SearchHit) void {
        if (!req.hierarchy_include_source and !req.hierarchy_include_unit and !req.hierarchy_grouped_matches) return;
        for (hits) |*hit| {
            hit.projected_ancestors = fromHit(&req, hit);
            for (hit.chunk_hits) |*match| {
                match.projected_ancestors = fromHit(&req, match);
                match.projected_match = req.hierarchy_grouped_matches and !req.hierarchy_match_include_all_fields and match.stored_data != null;
            }
        }
    }

    fn fromHit(req: *const SearchRequest, hit: anytype) @This() {
        return .{
            .source = req.hierarchy_include_source and hit.ancestor_source_data != null,
            .unit = req.hierarchy_include_unit and hit.ancestor_unit_data != null,
        };
    }
};

pub const SearchHit = struct {
    /// Owned internal selection proof; absent on ordinary/public results.
    document_authority: ?*const @import("query/document_authority.zig").Authority = null,
    computed_json: ?[]u8 = null,
    computed_receipt: ?*@import("../../api/field_projection.zig").Receipt = null,
    id: []u8,
    /// Internal graph-hydration namespace. Null means the query's source
    /// table. This is not serialized as part of the public search-hit shape.
    source_table: ?[]u8 = null,
    doc_ordinal: ?u32 = null,
    native_text_doc_id: ?u32 = null,
    /// Higher-is-better relevance score used by every public query path.
    score: ?f32 = null,
    score_details: ?GraphMetricRerankScoreDetails = null,
    /// Metric-native dense-vector distance. Lower values are better. This is
    /// retained separately so score ordering never depends on the metric.
    distance: ?f32 = null,
    index_scores: []fusion_mod.IndexScore = &.{},
    sort_values: []std.json.Value = &.{},
    stored_data: ?[]u8 = null,
    /// Storage-certified final source extent; owned and never caller metadata.
    finalized_source: ?FinalizedSource = null,
    /// Owned typed source for providers that hydrate after source-dependent
    /// ranking/filtering. Highlighting and public projection consume this
    /// directly; encoding happens once at the response boundary. Providers
    /// populate one of this, stored_data, or column_source.
    source_value: ?std.json.Value = null,
    /// Shared immutable vectors hydrated only after final ranking and movement.
    column_source: ?ColumnSource = null,
    ancestor_source_data: ?[]u8 = null,
    ancestor_unit_data: ?[]u8 = null,
    /// Public unit metadata from a projected shard response. The projected
    /// passage may no longer contain the fields needed to reconstruct it.
    unit_metadata_json: []const u8 = "",
    projected_ancestors: ProjectedAncestors = .{},
    artifact_ref: ?ArtifactRef = null,
    chunk_hits: []ChunkHit = &.{},
    /// Highlighted fragments keyed by source field, present only when the
    /// request asked for highlighting and the hit carried stored source.
    highlights: []HighlightedField = &.{},

    pub fn clone(self: SearchHit, alloc: Allocator) !SearchHit {
        var cloned = SearchHit{ .id = try alloc.dupe(u8, self.id) };
        errdefer {
            alloc.free(cloned.id);
            if (cloned.document_authority) |proof| alloc.destroy(proof);
            if (cloned.computed_json) |data| alloc.free(data);
            if (cloned.computed_receipt) |receipt| alloc.destroy(receipt);
            if (cloned.source_table) |table| alloc.free(table);
            if (cloned.score_details) |*details| details.deinit(alloc);
            freeIndexScores(alloc, cloned.index_scores);
            freeJsonValues(alloc, cloned.sort_values);
            if (cloned.stored_data) |data| alloc.free(data);
            if (cloned.source_value) |*value| deinitJsonValue(alloc, value);
            if (cloned.column_source) |source| source.deinit();
            if (cloned.ancestor_source_data) |data| alloc.free(data);
            if (cloned.ancestor_unit_data) |data| alloc.free(data);
            alloc.free(cloned.unit_metadata_json);
            if (cloned.artifact_ref) |*artifact_ref| artifact_ref.deinit(alloc);
            freeHighlights(alloc, cloned.highlights);
        }
        if (self.document_authority) |proof| {
            const owned = try alloc.create(@import("query/document_authority.zig").Authority);
            owned.* = proof.*;
            cloned.document_authority = owned;
        }
        cloned.computed_json = if (self.computed_json) |data| try alloc.dupe(u8, data) else null;
        if (self.computed_receipt) |receipt| if (self.computed_json) |previous| {
            if (cloned.computed_json) |bytes| if (receipt.afterCopy(previous, bytes)) |value| {
                const owned = try alloc.create(@import("../../api/field_projection.zig").Receipt);
                owned.* = value;
                cloned.computed_receipt = owned;
            };
        };
        cloned.source_table = if (self.source_table) |table| try alloc.dupe(u8, table) else null;
        cloned.doc_ordinal = self.doc_ordinal;
        cloned.native_text_doc_id = self.native_text_doc_id;
        cloned.score = self.score;
        cloned.score_details = if (self.score_details) |details| try details.clone(alloc) else null;
        cloned.distance = self.distance;
        cloned.index_scores = try cloneIndexScores(alloc, self.index_scores);
        cloned.sort_values = try cloneJsonValues(alloc, self.sort_values);
        cloned.stored_data = if (self.stored_data) |data| try alloc.dupe(u8, data) else null;
        if (self.finalized_source) |receipt| if (self.stored_data) |previous| {
            if (receipt.matches(previous)) {
                if (cloned.stored_data) |bytes| cloned.finalized_source = .{ .bytes = bytes };
            }
        };
        cloned.source_value = if (self.source_value) |value| try cloneJsonValue(alloc, value) else null;
        cloned.column_source = if (self.column_source) |source| try source.cloneInto(alloc) else null;
        cloned.ancestor_source_data = if (self.ancestor_source_data) |data| try alloc.dupe(u8, data) else null;
        cloned.ancestor_unit_data = if (self.ancestor_unit_data) |data| try alloc.dupe(u8, data) else null;
        cloned.unit_metadata_json = try alloc.dupe(u8, self.unit_metadata_json);
        cloned.projected_ancestors = self.projected_ancestors;
        cloned.artifact_ref = if (self.artifact_ref) |artifact_ref| try artifact_ref.clone(alloc) else null;
        cloned.highlights = try cloneHighlights(alloc, self.highlights);

        if (self.chunk_hits.len == 0) return cloned;

        const chunk_hits = try alloc.alloc(ChunkHit, self.chunk_hits.len);
        var initialized: usize = 0;
        errdefer {
            for (chunk_hits[0..initialized]) |*chunk| chunk.deinit(alloc);
            alloc.free(chunk_hits);
        }
        for (self.chunk_hits, 0..) |chunk, i| {
            chunk_hits[i] = try chunk.clone(alloc);
            initialized += 1;
        }
        cloned.chunk_hits = chunk_hits;
        return cloned;
    }

    pub fn clearSource(self: *SearchHit, alloc: Allocator) void {
        if (self.stored_data) |data| alloc.free(data);
        if (self.source_value) |*value| deinitJsonValue(alloc, value);
        if (self.column_source) |source| source.deinit();
        self.stored_data = null;
        self.finalized_source = null;
        self.source_value = null;
        self.column_source = null;
    }

    pub fn deinit(self: *SearchHit, alloc: Allocator) void {
        alloc.free(self.id);
        if (self.document_authority) |proof| alloc.destroy(proof);
        if (self.computed_json) |data| alloc.free(data);
        if (self.computed_receipt) |receipt| alloc.destroy(receipt);
        if (self.source_table) |table| alloc.free(table);
        if (self.score_details) |*details| details.deinit(alloc);
        freeIndexScores(alloc, self.index_scores);
        freeJsonValues(alloc, self.sort_values);
        if (self.stored_data) |data| alloc.free(data);
        if (self.source_value) |*value| deinitJsonValue(alloc, value);
        if (self.column_source) |source| source.deinit();
        if (self.ancestor_source_data) |data| alloc.free(data);
        if (self.ancestor_unit_data) |data| alloc.free(data);
        alloc.free(self.unit_metadata_json);
        if (self.artifact_ref) |*artifact_ref| artifact_ref.deinit(alloc);
        for (self.chunk_hits) |*chunk| chunk.deinit(alloc);
        if (self.chunk_hits.len > 0) alloc.free(self.chunk_hits);
        freeHighlights(alloc, self.highlights);
        self.* = undefined;
    }
};

pub fn cloneOwnedByteSlices(alloc: Allocator, values: []const []const u8) ![]const []u8 {
    if (values.len == 0) return &.{};
    const cloned = try alloc.alloc([]u8, values.len);
    var initialized: usize = 0;
    errdefer {
        for (cloned[0..initialized]) |value| alloc.free(value);
        alloc.free(cloned);
    }
    for (values, 0..) |value, i| {
        cloned[i] = try alloc.dupe(u8, value);
        initialized += 1;
    }
    return cloned;
}

pub fn freeOwnedByteSlices(alloc: Allocator, values: []const []u8) void {
    for (values) |value| alloc.free(value);
    if (values.len > 0) alloc.free(values);
}

pub fn cloneJsonValue(alloc: Allocator, value: std.json.Value) !std.json.Value {
    return switch (value) {
        .null, .bool, .integer, .float => value,
        .number_string => |text| .{ .number_string = try alloc.dupe(u8, text) },
        .string => |text| .{ .string = try alloc.dupe(u8, text) },
        .array => |arr| blk: {
            var cloned = std.json.Array.init(alloc);
            errdefer {
                for (cloned.items) |*item| deinitJsonValue(alloc, item);
                cloned.deinit();
            }
            for (arr.items) |item| {
                var cloned_item = try cloneJsonValue(alloc, item);
                errdefer deinitJsonValue(alloc, &cloned_item);
                try cloned.append(cloned_item);
            }
            break :blk .{ .array = cloned };
        },
        .object => |obj| blk: {
            var cloned = std.json.ObjectMap.empty;
            errdefer {
                var it = cloned.iterator();
                while (it.next()) |entry| {
                    alloc.free(@constCast(entry.key_ptr.*));
                    deinitJsonValue(alloc, entry.value_ptr);
                }
                cloned.deinit(alloc);
            }
            var it = obj.iterator();
            while (it.next()) |entry| {
                const key = try alloc.dupe(u8, entry.key_ptr.*);
                errdefer alloc.free(key);
                var cloned_value = try cloneJsonValue(alloc, entry.value_ptr.*);
                errdefer deinitJsonValue(alloc, &cloned_value);
                try cloned.put(alloc, key, cloned_value);
            }
            break :blk .{ .object = cloned };
        },
    };
}

pub fn deinitJsonValue(alloc: Allocator, value: *std.json.Value) void {
    switch (value.*) {
        .string, .number_string => |text| alloc.free(text),
        .array => |*arr| {
            for (arr.items) |*item| deinitJsonValue(alloc, item);
            arr.deinit();
        },
        .object => |*obj| {
            var it = obj.iterator();
            while (it.next()) |entry| {
                alloc.free(@constCast(entry.key_ptr.*));
                deinitJsonValue(alloc, entry.value_ptr);
            }
            obj.deinit(alloc);
        },
        else => {},
    }
    value.* = .null;
}

pub fn cloneJsonValues(alloc: Allocator, values: []const std.json.Value) ![]std.json.Value {
    if (values.len == 0) return &.{};
    const cloned = try alloc.alloc(std.json.Value, values.len);
    var initialized: usize = 0;
    errdefer {
        for (cloned[0..initialized]) |*value| deinitJsonValue(alloc, value);
        alloc.free(cloned);
    }
    for (values, 0..) |value, i| {
        cloned[i] = try cloneJsonValue(alloc, value);
        initialized += 1;
    }
    return cloned;
}

pub fn freeJsonValues(alloc: Allocator, values: []std.json.Value) void {
    for (values) |*value| deinitJsonValue(alloc, value);
    if (values.len > 0) alloc.free(values);
}

pub fn cloneIndexScores(alloc: Allocator, scores: []const fusion_mod.IndexScore) ![]fusion_mod.IndexScore {
    if (scores.len == 0) return &.{};
    const cloned = try alloc.alloc(fusion_mod.IndexScore, scores.len);
    var initialized: usize = 0;
    errdefer {
        for (cloned[0..initialized]) |score| alloc.free(score.index_name);
        alloc.free(cloned);
    }
    for (scores, 0..) |score, i| {
        cloned[i] = score;
        cloned[i].index_name = try alloc.dupe(u8, score.index_name);
        initialized += 1;
    }
    return cloned;
}

pub fn freeIndexScores(alloc: Allocator, scores: []fusion_mod.IndexScore) void {
    for (scores) |score| alloc.free(score.index_name);
    if (scores.len > 0) alloc.free(scores);
}

pub const ChunkHit = struct {
    highlights: []HighlightedField = &.{},
    id: []u8,
    score: ?f32 = null,
    distance: ?f32 = null,
    stored_data: ?[]u8 = null,
    ancestor_source_data: ?[]u8 = null,
    ancestor_unit_data: ?[]u8 = null,
    /// Public unit metadata from a projected shard response. The projected
    /// passage may no longer contain the fields needed to reconstruct it.
    unit_metadata_json: []const u8 = "",
    projected_ancestors: ProjectedAncestors = .{},
    artifact_ref: ?ArtifactRef = null,

    projected_match: bool = false,

    pub fn clone(self: ChunkHit, alloc: Allocator) !ChunkHit {
        var cloned: ChunkHit = .{ .id = try alloc.dupe(u8, self.id) };
        errdefer cloned.deinit(alloc);
        cloned.highlights = try cloneHighlights(alloc, self.highlights);
        cloned.score = self.score;
        cloned.distance = self.distance;
        cloned.stored_data = if (self.stored_data) |data| try alloc.dupe(u8, data) else null;
        cloned.ancestor_source_data = if (self.ancestor_source_data) |data| try alloc.dupe(u8, data) else null;
        cloned.ancestor_unit_data = if (self.ancestor_unit_data) |data| try alloc.dupe(u8, data) else null;
        cloned.unit_metadata_json = try alloc.dupe(u8, self.unit_metadata_json);
        cloned.projected_ancestors = self.projected_ancestors;
        cloned.projected_match = self.projected_match;
        cloned.artifact_ref = if (self.artifact_ref) |artifact_ref| try artifact_ref.clone(alloc) else null;
        return cloned;
    }

    pub fn deinit(self: *ChunkHit, alloc: Allocator) void {
        freeHighlights(alloc, self.highlights);
        alloc.free(self.id);
        if (self.stored_data) |data| alloc.free(data);
        if (self.ancestor_source_data) |data| alloc.free(data);
        if (self.ancestor_unit_data) |data| alloc.free(data);
        alloc.free(self.unit_metadata_json);
        if (self.artifact_ref) |*artifact_ref| artifact_ref.deinit(alloc);
        self.* = undefined;
    }
};

pub const TotalHitsRelation = enum {
    exact,
    gte,
};

pub const SortProfileField = struct {
    bytes: [256]u8 = undefined,
    len: u16 = 0,

    pub fn init(value: []const u8) SortProfileField {
        var out = SortProfileField{};
        out.set(value);
        return out;
    }

    pub fn set(self: *SortProfileField, value: []const u8) void {
        const value_len = @min(value.len, self.bytes.len);
        if (value_len > 0) @memcpy(self.bytes[0..value_len], value[0..value_len]);
        self.len = @intCast(value_len);
    }

    pub fn slice(self: *const SortProfileField) []const u8 {
        return self.bytes[0..self.len];
    }
};

pub const SortProfile = struct {
    text_ranking_passes: u32 = 0,
    plan: []const u8 = "",
    exactness: []const u8 = "",
    source: []const u8 = "",
    candidate_source: []const u8 = "none",
    cursor_support: []const u8 = "",
    source_load: []const u8 = "",
    distributed_behavior: []const u8 = "",
    selection_reason: []const u8 = "",
    require_native: bool = false,
    native_loader: bool = false,
    sort_lifecycle_state: []const u8 = "",
    native_filter_mode: []const u8 = "none",
    native_filter_candidate_count: u64 = 0,
    native_filter_exclusion_count: u64 = 0,
    selective_filter_doc_values_preferred: bool = false,
    cost_model_live_docs: u64 = 0,
    cost_model_candidate_count: u64 = 0,
    cost_model_selective_limit: u64 = 0,
    native_doc_values_coverage: []const u8 = "",
    index_sort_coverage: []const u8 = "",
    index_sort_match: bool = false,
    sorted_segment_executor_available: bool = false,
    sorted_segment_bounds_available: bool = false,
    sorted_segment_scanned_count: u64 = 0,
    sorted_segment_scan_budget: u64 = 0,
    candidate_count: u64 = 0,
    ordered_scanned_count: u64 = 0,
    cursor_rejected_count: u64 = 0,
    admitted_count: u64 = 0,
    replaced_count: u64 = 0,
    discarded_count: u64 = 0,
    selected_count: u64 = 0,
    decorate_us: u64 = 0,
    native_doc_value_load_us: u64 = 0,
    native_doc_value_hit_count: u64 = 0,
    native_doc_value_miss_count: u64 = 0,
    stored_json_load_us: u64 = 0,
    stored_json_load_count: u64 = 0,
    projected_source_load_us: u64 = 0,
    projected_source_load_count: u64 = 0,
    final_sort_us: u64 = 0,
    total_us: u64 = 0,
    window_capacity: usize = 0,
    window_len: usize = 0,
    collector_heap_peak: usize = 0,
    distributed_shard_count: usize = 0,
    distributed_shard_window: usize = 0,
    budget_rejection_reason: []const u8 = "",
    sort_rejection_reason: []const u8 = "",
    sort_rejection_detail: []const u8 = "",
    sort_rejection_field: SortProfileField = .{},
};

pub const ShardIdentityReadGeneration = struct {
    group_id: u64,
    generation: u64,
};

pub const SearchResult = struct {
    // Assigned only by the storage owner. Never decoded from request JSON.
    read_revision: ?u64 = null,
    read_domain: ?[16]u8 = null,
    target_revision: ?u64 = null,
    read_projection: ?[]u8 = null,
    /// Owned complete-domain buckets produced before the statement releases
    /// its readers. Local response encoders take ownership once.
    statement_aggregations: []@import("aggregations_contract.zig").SearchAggregationResult = &.{},
    /// The complete, already-folded aggregation map returned by a query
    /// owner. Only a retained cover may forward it through finalization.
    owner_aggregations_json: ?[]u8 = null,
    value_search_profile_json: ?[]u8 = null,
    /// Only private hydration results may split body ownership from metadata.
    /// Move bodies into the destination before retiring worker scratch.
    stored_data_allocator: ?Allocator = null,
    document_authority_version: u32 = 0,
    /// Internal only. Consumed by the first-page coordinator before handoff.
    retained_capture: ?@import("native_query_cut_contract.zig").Capture = null,
    alloc: Allocator,
    hits: []SearchHit,
    total_hits: u32,
    total_hits_relation: TotalHitsRelation = .exact,
    /// Trusted in-process proof that the native exact sorter exhausted this
    /// cursor window or filled its requested limit. Corpus totals alone cannot
    /// prove exhaustion after search_after/search_before. Not a public wire flag.
    ordered_window_complete: bool = false,
    identity_read_generation: ?u64 = null,
    /// Snapshot vector for a distributed result. Shard generations are
    /// independent, so a multi-shard replay must use these tokens rather than
    /// relying on `identity_read_generation` being globally common.
    shard_identity_read_generations: []ShardIdentityReadGeneration = &.{},
    sort_profile: ?SortProfile = null,
    /// Decoded profiles own their strings here. Native profiles borrow static
    /// labels; both representations follow the SearchResult's move lifetime.
    sort_profile_storage: ?[]u8 = null,
    graph_results: []GraphSearchResult = &.{},
    graph_metric_results: []GraphMetricResult = &.{},
    graph_metric_rerank_status: ?GraphMetricStatus = null,
    /// Coordinator only: the members of relations that aggregations read
    /// (`SearchRequest.relation_aggregations_json`), captured where each
    /// relation exists, before later stages narrow the hits.
    relation_members: []RelationMembers = &.{},

    pub fn relationMembers(self: *const SearchResult, name: []const u8) ?[]const []const u8 {
        for (self.relation_members) |members| if (std.mem.eql(u8, members.name, name)) return members.ids;
        return null;
    }

    /// Records a relation's member ids once; the first capture wins.
    pub fn recordRelationMembers(self: *SearchResult, name: []const u8, hits: []const SearchHit) !void {
        if (self.relationMembers(name) != null) return;
        const ids = try self.alloc.alloc([]u8, hits.len);
        var initialized: usize = 0;
        errdefer {
            for (ids[0..initialized]) |id| self.alloc.free(id);
            self.alloc.free(ids);
        }
        for (hits, ids) |hit, *id| {
            id.* = try self.alloc.dupe(u8, hit.id);
            initialized += 1;
        }
        const owned_name = try self.alloc.dupe(u8, name);
        errdefer self.alloc.free(owned_name);
        const artifacts = try RelationMembers.artifactMask(self.alloc, hits);
        errdefer if (artifacts.len != 0) self.alloc.free(artifacts);
        const grown = try self.alloc.realloc(self.relation_members, self.relation_members.len + 1);
        grown[grown.len - 1] = .{ .name = owned_name, .ids = ids, .artifacts = artifacts };
        self.relation_members = grown;
    }

    /// Clone all profile strings in one allocation. Reflection keeps future
    /// string fields in the ownership contract without a second field list.
    pub fn setOwnedSortProfile(self: *SearchResult, profile: SortProfile) !void {
        var length: usize = 0;
        inline for (@typeInfo(SortProfile).@"struct".field_names, @typeInfo(SortProfile).@"struct".field_types) |reflected_name, field_type| {
            if (field_type == []const u8) length = try std.math.add(usize, length, @field(profile, reflected_name).len);
        }
        const storage = try self.alloc.alloc(u8, length);
        var owned = profile;
        var offset: usize = 0;
        inline for (@typeInfo(SortProfile).@"struct".field_names, @typeInfo(SortProfile).@"struct".field_types) |reflected_name, field_type| {
            if (field_type == []const u8) {
                const value = @field(profile, reflected_name);
                @memcpy(storage[offset..][0..value.len], value);
                @field(owned, reflected_name) = storage[offset..][0..value.len];
                offset += value.len;
            }
        }
        if (self.sort_profile_storage) |previous| self.alloc.free(previous);
        self.sort_profile_storage = storage;
        self.sort_profile = owned;
    }

    /// A hydration worker can hand off bodies independently of its metadata.
    pub fn deinitHit(self: *const SearchResult, hit: *SearchHit) void {
        if (self.stored_data_allocator) |body_allocator| {
            if (hit.stored_data) |body| body_allocator.free(body);
            hit.stored_data = null;
        }
        hit.deinit(self.alloc);
    }

    pub fn deinit(self: *SearchResult) void {
        @import("aggregations_contract.zig").deinitResults(self.alloc, self.statement_aggregations);
        if (self.read_projection) |projection| self.alloc.free(projection);
        if (self.owner_aggregations_json) |json| self.alloc.free(json);
        if (self.value_search_profile_json) |json| self.alloc.free(json);
        if (self.sort_profile_storage) |storage| self.alloc.free(storage);
        for (self.hits) |*hit| self.deinitHit(hit);
        if (self.hits.len > 0) self.alloc.free(self.hits);
        for (self.graph_results) |*graph_result| graph_result.deinit(self.alloc);
        if (self.graph_results.len > 0) self.alloc.free(self.graph_results);
        for (self.graph_metric_results) |*metric_result| metric_result.deinit(self.alloc);
        if (self.graph_metric_results.len > 0) self.alloc.free(self.graph_metric_results);
        if (self.graph_metric_rerank_status) |*status| status.deinit(self.alloc);
        if (self.shard_identity_read_generations.len > 0) self.alloc.free(self.shard_identity_read_generations);
        for (self.relation_members) |members| members.deinit(self.alloc);
        if (self.relation_members.len > 0) self.alloc.free(self.relation_members);
        self.* = undefined;
    }
};

pub const RelationAggregationSources = packed struct {
    candidates: bool = false,
    fused: bool = false,
    retrievers: bool = false,
};

/// A retriever's list: `$full_text_results[.name]`, `$embeddings_results`,
/// `$aknn_results.<index>` or `$retriever_results.<name>`.
pub fn isRetrieverListRelation(name: []const u8) bool {
    return std.mem.eql(u8, name, "$full_text_results") or std.mem.eql(u8, name, "$embeddings_results") or
        std.mem.startsWith(u8, name, "$full_text_results.") or std.mem.startsWith(u8, name, "$aknn_results.") or
        std.mem.startsWith(u8, name, "$retriever_results.");
}

/// Relations the coordinator captures for later readers: retriever lists,
/// the fused window and the candidate window.
pub fn isCapturedRelationName(name: []const u8) bool {
    return isRetrieverListRelation(name) or std.mem.eql(u8, name, "$fused_results") or std.mem.eql(u8, name, "$candidates");
}

pub const RelationMembers = struct {
    name: []u8,
    ids: [][]u8,

    // A literal document can share a public ID with a generated member.
    // Capture the namespace before a later stage discards either hit.
    // Document-only relations need no additional allocation.
    artifacts: []bool = &.{},

    pub const View = struct {
        ids: []const []const u8,
        artifacts: []const bool = &.{},
    };

    pub fn artifactMask(alloc: Allocator, hits: []const SearchHit) ![]bool {
        for (hits, 0..) |*hit, i| if (hit.artifact_ref != null) {
            const mask = try alloc.alloc(bool, hits.len);
            @memset(mask[0..i], false);
            for (hits[i..], mask[i..]) |*row, *member| member.* = row.artifact_ref != null;
            return mask;
        };
        return &.{};
    }

    pub fn deinit(self: RelationMembers, alloc: Allocator) void {
        alloc.free(self.name);
        if (self.artifacts.len != 0) alloc.free(self.artifacts);
        for (self.ids) |id| alloc.free(id);
        alloc.free(self.ids);
    }
};

pub const GraphMetricScore = struct {
    node: []u8,
    score: f64,

    pub fn deinit(self: *GraphMetricScore, alloc: Allocator) void {
        alloc.free(self.node);
        self.* = undefined;
    }
};

pub const GraphMetricResult = struct {
    name: []u8,
    index_name: []u8,
    metric_name: []u8,
    scores: []GraphMetricScore,
    status: GraphMetricStatus,

    pub fn deinit(self: *GraphMetricResult, alloc: Allocator) void {
        alloc.free(self.name);
        alloc.free(self.index_name);
        alloc.free(self.metric_name);
        for (self.scores) |*score| score.deinit(alloc);
        if (self.scores.len > 0) alloc.free(self.scores);
        self.status.deinit(alloc);
        self.* = undefined;
    }
};

pub const GraphSearchResult = struct {
    name: []u8,
    nodes: []graph_query_mod.GraphResultNode = &.{},
    metric_columns: ?*graph_query_mod.GraphMetricColumns = null,
    metric_values_slab: []graph_query_mod.GraphMetricValue = &.{},
    metric_value_names: [][]u8 = &.{},
    metric_owners: []graph_query_mod.GraphMetricOwner = &.{},
    paths: []GraphPath = &.{},
    matches: []GraphPatternMatch = &.{},
    aggregates: []GraphAggregateResult = &.{},
    hits: []SearchHit,
    total_hits: u32,
    metric_status: []GraphMetricStatus = &.{},
    truncated: bool = false,

    /// Borrowed dependency view: inference collection must not enlarge the
    /// graph relation seen by subsequent named operations. Only the slice
    /// containers belong to scratch; never deinit this view as an owned result.
    pub fn dependencyView(self: GraphSearchResult, scratch: Allocator, limit: ?u32, source_table: []const u8) !GraphSearchResult {
        const maximum = limit orelse return self;
        if (self.matches.len <= maximum) return self;
        var view = self;
        view.matches = self.matches[0..maximum];
        view.truncated = true;
        var hits: std.ArrayList(SearchHit) = .empty;
        for (self.hits) |hit| {
            var included = false;
            for (view.matches) |match| for (match.bindings) |binding| {
                if (std.mem.eql(u8, hit.id, binding.node.key) and std.mem.eql(u8, hit.source_table orelse source_table, binding.node.table orelse source_table)) included = true;
            };
            if (included) try hits.append(scratch, hit);
        }
        view.hits = hits.items;
        return view;
    }

    /// Detach request-scoped retained-state release hooks at the result
    /// ownership boundary. The request budget remains consumptively charged,
    /// while result deinit continues to own and free the allocations.
    pub fn consumeRetainedState(self: *GraphSearchResult) void {
        for (self.paths) |*path| path.consumeRetainedState();
    }

    pub fn deinit(self: *GraphSearchResult, alloc: Allocator) void {
        alloc.free(self.name);
        for (self.nodes) |*node| node.deinit(alloc);
        if (self.nodes.len > 0) alloc.free(self.nodes);
        if (self.metric_columns) |columns| columns.deinit(alloc);
        if (self.metric_values_slab.len > 0) alloc.free(self.metric_values_slab);
        for (self.metric_value_names) |name| alloc.free(name);
        if (self.metric_value_names.len > 0) alloc.free(self.metric_value_names);
        for (self.metric_owners) |*owner| owner.deinit(alloc);
        alloc.free(self.metric_owners);
        for (self.paths) |path| paths_mod.freePath(alloc, path);
        if (self.paths.len > 0) alloc.free(self.paths);
        for (self.matches) |*match| match.deinit(alloc);
        if (self.matches.len > 0) alloc.free(self.matches);
        for (self.aggregates) |*aggregate| aggregate.deinit(alloc);
        if (self.aggregates.len > 0) alloc.free(self.aggregates);
        for (self.hits) |*hit| hit.deinit(alloc);
        if (self.hits.len > 0) alloc.free(self.hits);
        freeGraphMetricStatuses(alloc, self.metric_status);
        self.* = undefined;
    }
};

/// A table-catalog decision, fenced by the physical index incarnation.
pub const GraphMetricControl = struct {
    incarnation: u64,
    revision: u64,
    paused: bool,
};

pub const GraphMetricStatus = struct {
    name: []u8,
    state: graph_mod.GraphIndex.GraphMetricState = .not_ready,
    phase: graph_mod.GraphIndex.GraphMetricBuildPhase = .idle,
    edge_filter: graph_mod.GraphMetricEdgeFilter = .{},
    metadata_version: u32 = 0,
    config_fingerprint: u64 = 0,
    maintenance_paused: bool = false,
    build_queued: bool = false,
    published_generation: u64 = 0,
    edge_generation: u64 = 0,
    target_edge_generation: u64 = 0,
    queued_generation: u64 = 0,
    building_generation: u64 = 0,
    build_job_id: u64 = 0,
    build_started_at_ms: u64 = 0,
    build_iteration: u32 = 0,
    build_lease_expires_at_ms: u64 = 0,
    build_worker_id: []const u8 = "",
    build_cursor: []const u8 = "",
    build_completed_units: u64 = 0,
    build_total_units: u64 = 0,
    build_pages: []GraphMetricBuildPageStatus = &.{},
    build_pages_truncated: bool = false,
    retry_count: u64 = 0,
    last_error: []const u8 = "",
    progress: f64 = 0.0,
    converged: bool = false,
    iterations_completed: u32 = 0,
    delta: f64 = 0.0,
    computed_at_ms: u64 = 0,
    last_event: ?graph_mod.GraphIndex.GraphMetricEvent = null,
    recent_events: []graph_mod.GraphIndex.GraphMetricEvent = &.{},

    pub fn cloneAlloc(self: GraphMetricStatus, alloc: Allocator) !GraphMetricStatus {
        var out = self;
        out.name = try alloc.dupe(u8, self.name);
        out.edge_filter = .{};
        out.build_worker_id = "";
        out.build_cursor = "";
        out.build_pages = &.{};
        out.last_error = "";
        out.recent_events = &.{};
        errdefer out.deinit(alloc);
        out.edge_filter = try self.edge_filter.cloneAlloc(alloc);
        out.build_worker_id = try alloc.dupe(u8, self.build_worker_id);
        out.build_cursor = try alloc.dupe(u8, self.build_cursor);
        out.last_error = try alloc.dupe(u8, self.last_error);
        out.recent_events = try alloc.dupe(graph_mod.GraphIndex.GraphMetricEvent, self.recent_events);
        out.build_pages = try cloneGraphMetricBuildPageStatuses(alloc, self.build_pages);
        return out;
    }

    pub fn deinit(self: *GraphMetricStatus, alloc: Allocator) void {
        alloc.free(self.name);
        self.edge_filter.deinit(alloc);
        if (self.build_worker_id.len > 0) alloc.free(self.build_worker_id);
        if (self.build_cursor.len > 0) alloc.free(self.build_cursor);
        for (self.build_pages) |*page| page.deinit(alloc);
        if (self.build_pages.len > 0) alloc.free(self.build_pages);
        if (self.last_error.len > 0) alloc.free(self.last_error);
        if (self.recent_events.len > 0) alloc.free(self.recent_events);
        self.* = undefined;
    }
};

pub const GraphMetricBuildPageStatus = struct {
    phase: graph_mod.GraphIndex.GraphMetricBuildPhase = .idle,
    iteration: u32 = 0,
    page_id: u64 = 0,
    state: graph_mod.GraphIndex.GraphMetricBuildPageState = .pending,
    range_kind: graph_mod.GraphIndex.GraphMetricBuildPageRangeKind = .full,
    worker_id: []const u8 = "",
    lease_expires_at_ms: u64 = 0,
    attempt: u64 = 0,
    cursor: []const u8 = "",
    completed_units: u64 = 0,
    total_units: u64 = 0,
    last_error: []const u8 = "",

    pub fn deinit(self: *GraphMetricBuildPageStatus, alloc: Allocator) void {
        if (self.worker_id.len > 0) alloc.free(self.worker_id);
        if (self.cursor.len > 0) alloc.free(self.cursor);
        if (self.last_error.len > 0) alloc.free(self.last_error);
        self.* = undefined;
    }
};

pub fn freeGraphMetricStatuses(alloc: Allocator, statuses: []GraphMetricStatus) void {
    for (statuses) |*status| status.deinit(alloc);
    if (statuses.len > 0) alloc.free(statuses);
}

pub fn cloneGraphMetricStatuses(alloc: Allocator, statuses: []const GraphMetricStatus) ![]GraphMetricStatus {
    const out = try alloc.alloc(GraphMetricStatus, statuses.len);
    var initialized: usize = 0;
    errdefer {
        for (out[0..initialized]) |*status| status.deinit(alloc);
        alloc.free(out);
    }
    for (statuses, 0..) |status, i| {
        out[i] = try status.cloneAlloc(alloc);
        initialized += 1;
    }
    return out;
}

pub fn cloneGraphMetricBuildPageStatuses(alloc: Allocator, source: []const GraphMetricBuildPageStatus) ![]GraphMetricBuildPageStatus {
    const out = try alloc.alloc(GraphMetricBuildPageStatus, source.len);
    for (out) |*page| page.* = .{};
    errdefer {
        for (out) |*page| page.deinit(alloc);
        alloc.free(out);
    }
    for (source, out) |original, *page| {
        page.* = original;
        page.worker_id = "";
        page.cursor = "";
        page.last_error = "";
        page.worker_id = try alloc.dupe(u8, original.worker_id);
        page.cursor = try alloc.dupe(u8, original.cursor);
        page.last_error = try alloc.dupe(u8, original.last_error);
    }
    return out;
}
pub const GraphAggregateResult = struct {
    name: []u8,
    value: u128,
    exact: bool = true,
    /// Exact shard-merge payload for count(distinct alias). This is internal
    /// execution data and is never exposed by the public response contract.
    distinct_values: []graph_node_identity.Ref = &.{},
    /// Duplicate named aggregates may share one immutable merge payload inside
    /// a result. Exactly one aggregate owns that allocation.
    distinct_values_owned: bool = true,

    pub fn deinit(self: *GraphAggregateResult, alloc: Allocator) void {
        alloc.free(self.name);
        if (self.distinct_values_owned) {
            for (self.distinct_values) |value| {
                if (value.table) |table| alloc.free(table);
                alloc.free(value.key);
            }
            if (self.distinct_values.len > 0) alloc.free(self.distinct_values);
        }
        self.* = undefined;
    }
};

pub const GraphPatternBinding = struct {
    alias: []u8,
    node: graph_query_mod.GraphResultNode,

    pub fn deinit(self: *GraphPatternBinding, alloc: Allocator) void {
        alloc.free(self.alias);
        self.node.deinit(alloc);
        self.* = undefined;
    }
};

pub const GraphPatternMatch = struct {
    computed_json: ?[]u8 = null,
    bindings: []GraphPatternBinding,
    path: []graph_query_mod.PathEdgeInfo,
    null_aliases: [][]u8 = &.{},

    pub fn deinit(self: *GraphPatternMatch, alloc: Allocator) void {
        if (self.computed_json) |bytes| alloc.free(bytes);
        for (self.bindings) |*binding| binding.deinit(alloc);
        if (self.bindings.len > 0) alloc.free(self.bindings);
        for (self.path) |edge| {
            alloc.free(edge.source);
            alloc.free(edge.target);
            alloc.free(edge.edge_type);
            if (edge.metadata.len > 0) alloc.free(edge.metadata);
        }
        if (self.path.len > 0) alloc.free(self.path);
        for (self.null_aliases) |alias| alloc.free(alias);
        if (self.null_aliases.len > 0) alloc.free(self.null_aliases);
        self.* = undefined;
    }
};

pub const TTLCleanupStats = struct {
    enabled: bool = false,
    lease_owned: bool = false,
    has_lease: bool = false,
    acquisition_count: u64 = 0,
    runs: u64 = 0,
    scanned_timestamps: u64 = 0,
    deleted_docs: u64 = 0,
    scanned_graph_candidates: u64 = 0,
    expired_graph_sources: u64 = 0,
    expired_graph_artifacts: u64 = 0,
    last_run_ns: u64 = 0,
    error_count: u64 = 0,
    lease_acquire_failures: u64 = 0,
    lost_leases: u64 = 0,
    last_acquired_ms: u64 = 0,
};

pub fn InlineStatusText(comptime capacity: usize) type {
    return struct {
        bytes: [capacity]u8 = @as([capacity]u8, @splat(0)),
        len: u16 = 0,

        pub fn init(value: []const u8) @This() {
            var result: @This() = .{};
            const copy_len = @min(value.len, capacity);
            @memcpy(result.bytes[0..copy_len], value[0..copy_len]);
            result.len = @intCast(copy_len);
            return result;
        }

        pub fn slice(self: *const @This()) []const u8 {
            return self.bytes[0..self.len];
        }

        pub fn jsonStringify(self: @This(), jw: anytype) !void {
            try jw.write(self.slice());
        }

        pub fn jsonParse(alloc: Allocator, source: anytype, options: std.json.ParseOptions) !@This() {
            const value = try std.json.innerParse([]const u8, alloc, source, options);
            if (value.len > capacity) return error.Overflow;
            return init(value);
        }

        pub fn jsonParseFromValue(_: Allocator, raw: std.json.Value, _: std.json.ParseOptions) !@This() {
            if (raw != .string) return error.UnexpectedToken;
            if (raw.string.len > capacity) return error.Overflow;
            return init(raw.string);
        }
    };
}

pub const EnrichmentActiveModel = InlineStatusText(256);
pub const EnrichmentActiveBackend = InlineStatusText(32);

pub const EnrichmentStats = struct {
    output_counts: @import("enrichment/media_output_counts.zig").Counts = .{},
    output_counts_available: bool = true,
    last_error_code: RuntimeErrorName = .{},
    enabled: bool = false,
    lease_owned: bool = true,
    has_lease: bool = false,
    acquisition_count: u64 = 0,
    lease_acquire_failures: u64 = 0,
    lost_leases: u64 = 0,
    last_acquired_ms: u64 = 0,
    target_sequence: u64 = 0,
    applied_sequence: u64 = 0,
    projection_checkpoint_status: []const u8 = "clean",
    projection_checkpoint_applied_sequence: u64 = 0,
    projection_checkpoint_generation: u64 = 0,
    projection_checkpoint_config_hash: u64 = 0,
    projection_checkpoint_identity_consistent: bool = true,
    checkpoint_replay_tail_sequence_count: u64 = 0,
    processed_requests: u64 = 0,
    error_count: u64 = 0,
    retryable_error_count: u64 = 0,
    /// Durable count of requests parked with a terminal (non-retryable)
    /// disposition plus fatal worker failures — despite the name, this is
    /// NOT only worker deaths. A terminally parked request never returns to
    /// pending; per-document terminal state lives in the derived-coverage
    /// counters (DBIndexStats.coverage_terminal_failed_count) and the
    /// artifact repair ledger.
    fatal_error_count: u64 = 0,
    consecutive_retry_count: u32 = 0,
    next_retry_at_ms: u64 = 0,
    retrying: bool = false,
    worker_failed: bool = false,
    worker_started: bool = false,
    stalled: bool = false,
    stall_reason: []const u8 = "",
    active_phase: []const u8 = "idle",
    active_model: EnrichmentActiveModel = .{},
    active_backend: EnrichmentActiveBackend = .{},
    active_deadline_ms: u64 = 0,
    last_progress_ms: u64 = 0,
    active_progress_completed: u64 = 0,
    active_progress_total: u64 = 0,
    inference_timeout_count: u64 = 0,
    inference_cancel_count: u64 = 0,
    skip_by_hash_count: u64 = 0,
    skipped_source_count: u64 = 0,
    codec_decode_failures: u64 = 0,
    embed_batches_started: u64 = 0,
    embed_batches_completed: u64 = 0,
    embed_items_started: u64 = 0,
    embed_items_completed: u64 = 0,
    active_embed_batch_items: u64 = 0,
    active_embed_batch_bytes: u64 = 0,
    active_embed_batch_max_bytes: u64 = 0,
    active_embed_batch_started_ms: u64 = 0,
    last_embed_batch_items: u64 = 0,
    last_embed_batch_bytes: u64 = 0,
    last_embed_batch_max_bytes: u64 = 0,
    last_embed_batch_completed_ms: u64 = 0,
    last_embed_batch_ns: u64 = 0,
    total_embed_ns: u64 = 0,
    dense_artifact_bytes_written: u64 = 0,
    sparse_artifact_bytes_written: u64 = 0,
    chunk_artifact_bytes_written: u64 = 0,
    artifact_bytes_written: u64 = 0,
};

/// Volatile, incarnation-scoped work counters for one embeddings index. These
/// counters never participate in readiness; they let status clients explain
/// active generation between durable publication checkpoints. `epoch` changes
/// whenever the owning enrichment runtime is recreated.
pub const EmbeddingActivityPhase = enum {
    idle,
    preparing,
    embedding,
    publishing,
    waiting_retry,
};

/// Owner activity is emitted every 30 seconds while idle. Retain two missed
/// heartbeats plus scheduling jitter so a contended best-effort status read
/// does not turn a live worker into `unavailable`.
pub const embedding_activity_retention_ms: u64 = 90 * std.time.ms_per_s;

pub const EmbeddingActivityStats = struct {
    epoch: u64 = 0,
    // Monotonic within `epoch` and incremented for every phase/counter change.
    // This orders volatile samples independently from durable status snapshots.
    sample_sequence: u64 = 0,
    // Internal incarnation fence. API encoders omit internal fence fields.
    index_generation: u64 = 0,
    // Internal ownership fence. A failed supervised provider batch records
    // its exact failure identity here; only the worker supervisor may promote
    // that candidate to the public `retrying` state.
    retry_fingerprint: u64 = 0,
    // Exact, component-owned in-flight scopes. These are local aggregation
    // inputs, not public counters: clients see only `effectivePhase()`.
    active_preparations: u64 = 0,
    active_publications: u64 = 0,
    // A status received from another runtime is already an owner-derived
    // observation. Local owners leave this null and expose their exact scopes;
    // transport adapters set it so counters cannot reinterpret that phase.
    reported_phase: ?EmbeddingActivityPhase = null,
    chunks_created: u64 = 0,
    embedding_batches_completed: u64 = 0,
    embeddings_computed: u64 = 0,
    active_batch_size: u64 = 0,
    retrying: bool = false,
    last_progress_at_ms: u64 = 0,
    pub fn effectivePhase(self: @This()) EmbeddingActivityPhase {
        if (self.reported_phase) |phase| return phase;
        if (self.retrying) return .waiting_retry;
        if (self.active_batch_size != 0) return .embedding;
        if (self.active_publications != 0) return .publishing;
        if (self.active_preparations != 0) return .preparing;
        return .idle;
    }
};

pub const ReplayStageStats = struct {
    enabled: bool = false,
    target_sequence: u64 = 0,
    applied_sequence: u64 = 0,
    catch_up_required: bool = false,
    blocked: bool = false,
    blocked_reason: []const u8 = "",
    error_count: u64 = 0,
};

/// Selective replay proof; no unrelated index or maintenance health is read.
pub const ResolverReplayObservation = struct {
    backfill_pending: bool = false,
    empty: bool = false,
    resolution: ReplayStageStats = .{},
    promotion: ReplayStageStats = .{},
    pub fn applied(self: @This(), promote: bool) bool {
        const curation = @import("resolver_curation.zig");
        return !self.backfill_pending and curation.stageApplied(self.resolution, self.empty) and (!promote or curation.stageApplied(self.promotion, self.empty));
    }
    pub fn deinit(self: *@This(), a: std.mem.Allocator) void {
        a.free(self.resolution.blocked_reason);
        a.free(self.promotion.blocked_reason);
    }
};

pub const ResolverReplayDiagnostic = struct {
    candidate_key_prefix: []const u8 = "",
    name: []const u8 = "",
    config_generation: u64 = 0,
    effective_generation: u64 = 0,
    curation_revision: u64 = 0,
    namespace_curation_generation: u64 = 0,
    namespace_curation_table_id: u64 = 0,
    namespace_curation_missing: bool = false,
    table: []const u8 = "",
    source_artifact: []const u8 = "",
    resolution_artifact: []const u8 = "",

    // Diagnostics cross cache/snapshot ownership boundaries. Keep all textual
    // fields in one cloning contract so adding a fence cannot introduce a
    // borrowed pointer into an otherwise owned snapshot.
    pub fn clone(self: @This(), alloc: Allocator) !@This() {
        var owned = self;
        inline for (@typeInfo(@This()).@"struct".field_names, @typeInfo(@This()).@"struct".field_types) |name, T| {
            if (T == []const u8) @field(owned, name) = "";
        }
        errdefer owned.deinit(alloc);
        inline for (@typeInfo(@This()).@"struct".field_names, @typeInfo(@This()).@"struct".field_types) |name, T| {
            if (T == []const u8) @field(owned, name) = try alloc.dupe(u8, @field(self, name));
        }
        return owned;
    }
    pub fn deinit(self: @This(), alloc: Allocator) void {
        inline for (@typeInfo(@This()).@"struct".field_names, @typeInfo(@This()).@"struct".field_types) |name, T| {
            if (T == []const u8) alloc.free(@field(self, name));
        }
    }
};

pub const ResolverReplayDiagnostics = struct {
    reresolve_pending: bool = false,
    resolver_count: u64 = 0,
    resolution_runtime_present: bool = false,
    resolution_worker_started: bool = false,
    promotion_runtime_present: bool = false,
    promotion_worker_started: bool = false,
    resolvers: []const ResolverReplayDiagnostic = &.{},
};

pub const TransactionRecoveryStats = struct {
    enabled: bool = false,
    lease_owned: bool = false,
    has_lease: bool = false,
    acquisition_count: u64 = 0,
    lease_acquire_failures: u64 = 0,
    lost_leases: u64 = 0,
    last_acquired_ms: u64 = 0,
    runs: u64 = 0,
    scanned_records: u64 = 0,
    auto_aborted: u64 = 0,
    resolved_finalized: u64 = 0,
    cleaned_records: u64 = 0,
    kept_recent_pending: u64 = 0,
    deferred_unresolved: u64 = 0,
    notification_attempts: u64 = 0,
    notification_successes: u64 = 0,
    notification_failures: u64 = 0,
    last_run_ns: u64 = 0,
    error_count: u64 = 0,
};

// Error identifiers cross the storage ABI and survive allocation-free cache merges.
// Keep their bytes in the value, as for enrichment model/backend diagnostics.
// JSON decoding rejects identifiers exceeding the wire bound.
pub const RuntimeErrorName = InlineStatusText(256);

pub const TextMergeStats = struct {
    enabled: bool = false,
    active_indexes: u64 = 0,
    active_segments: u64 = 0,
    active_level0_segments: u64 = 0,
    max_active_segments_per_index: u64 = 0,
    pending_indexes: u64 = 0,
    pending_segments: u64 = 0,
    pending_bytes: u64 = 0,
    pending_heap_bytes: u64 = 0,
    pending_mmap_bytes: u64 = 0,
    in_flight_merges: u64 = 0,
    in_flight_segments: u64 = 0,
    completed_merges: u64 = 0,
    skipped_stale_merges: u64 = 0,
    failed_merges: u64 = 0,
    merge_input_segments_total: u64 = 0,
    merge_input_bytes_total: u64 = 0,
    merge_output_segments_total: u64 = 0,
    merge_output_bytes_total: u64 = 0,
    merge_elapsed_ns_total: u64 = 0,
    merge_peak_task_alloc_bytes: u64 = 0,
    last_merge_input_segments: u64 = 0,
    last_merge_input_bytes: u64 = 0,
    last_merge_output_segments: u64 = 0,
    last_merge_output_bytes: u64 = 0,
    last_merge_elapsed_ns: u64 = 0,
    last_merge_peak_task_alloc_bytes: u64 = 0,
    quarantined_merges: u64 = 0,
    quarantined_segments: u64 = 0,
    last_merge_error: RuntimeErrorName = .{},
    retry_after_ns: u64 = 0,
    deferred_for_pressure: u64 = 0,
    forced_drains: u64 = 0,
    backpressure_events: u64 = 0,
    backpressure_ns: u64 = 0,
    backpressure_timeouts: u64 = 0,
    backpressure_failures: u64 = 0,
    max_pending_segments: u64 = 0,
    max_pending_bytes: u64 = 0,
};

pub const GraphMetricRuntimeRole = enum {
    combined,
    coordinator,
    worker,
    worker_pool,
};

pub const GraphMetricRuntimeStats = struct {
    enabled: bool = false,
    role: ?GraphMetricRuntimeRole = null,
    runtime_id_hash: u64 = 0,
    owner_id_hash: u64 = 0,
    lease_key_hash: u64 = 0,
    worker_id_hash: u64 = 0,
    worker_count: u64 = 0,
    lease_owned: bool = false,
    has_lease: bool = false,
    acquisition_count: u64 = 0,
    takeover_count: u64 = 0,
    lease_acquire_failures: u64 = 0,
    lost_leases: u64 = 0,
    last_acquired_ms: u64 = 0,
    lease_expires_at_ms: u64 = 0,
    lease_renew_after_ms: u64 = 0,
    renewal_count: u64 = 0,
    started: bool = false,
    shutdown: bool = false,
    notified: bool = false,
    ticks_started: u64 = 0,
    ticks_completed: u64 = 0,
    durable_progress_ticks: u64 = 0,
    idle_ticks: u64 = 0,
    error_ticks: u64 = 0,
    last_error_name: ?RuntimeErrorName = null,
    total_metrics_scanned: u64 = 0,
    total_active_builds: u64 = 0,
    total_builds_started: u64 = 0,
    total_worker_steps: u64 = 0,
    total_coordinator_steps: u64 = 0,
    total_retired_input_records: u64 = 0,
    total_pages_claimed: u64 = 0,
    total_pages_completed: u64 = 0,
    total_phases_advanced: u64 = 0,
    total_published: u64 = 0,
    total_failed_builds: u64 = 0,
    last_metrics_scanned: u64 = 0,
    last_active_builds: u64 = 0,
    last_builds_started: u64 = 0,
    last_worker_steps: u64 = 0,
    last_coordinator_steps: u64 = 0,
    last_retired_input_records: u64 = 0,
    last_pages_claimed: u64 = 0,
    last_pages_completed: u64 = 0,
    last_phases_advanced: u64 = 0,
    last_published: u64 = 0,
    last_failed_builds: u64 = 0,
    last_budget_exhausted: bool = false,

    pub fn hasRuntimeFacts(self: @This()) bool {
        return self.enabled or
            self.role != null or
            self.runtime_id_hash != 0 or
            self.owner_id_hash != 0 or
            self.lease_key_hash != 0 or
            self.worker_id_hash != 0 or
            self.worker_count != 0 or
            self.lease_owned or
            self.has_lease or
            self.acquisition_count != 0 or
            self.takeover_count != 0 or
            self.lease_acquire_failures != 0 or
            self.lost_leases != 0 or
            self.last_acquired_ms != 0 or
            self.lease_expires_at_ms != 0 or
            self.lease_renew_after_ms != 0 or
            self.renewal_count != 0 or
            self.started or
            self.shutdown or
            self.notified or
            self.ticks_started != 0 or
            self.ticks_completed != 0 or
            self.durable_progress_ticks != 0 or
            self.idle_ticks != 0 or
            self.error_ticks != 0 or
            self.last_error_name != null or
            self.total_metrics_scanned != 0 or
            self.total_active_builds != 0 or
            self.total_builds_started != 0 or
            self.total_worker_steps != 0 or
            self.total_coordinator_steps != 0 or
            self.total_retired_input_records != 0 or
            self.total_pages_claimed != 0 or
            self.total_pages_completed != 0 or
            self.total_phases_advanced != 0 or
            self.total_published != 0 or
            self.total_failed_builds != 0 or
            self.last_metrics_scanned != 0 or
            self.last_active_builds != 0 or
            self.last_builds_started != 0 or
            self.last_worker_steps != 0 or
            self.last_coordinator_steps != 0 or
            self.last_retired_input_records != 0 or
            self.last_pages_claimed != 0 or
            self.last_pages_completed != 0 or
            self.last_phases_advanced != 0 or
            self.last_published != 0 or
            self.last_failed_builds != 0 or
            self.last_budget_exhausted;
    }
};

pub fn accumulateTextMergeStats(dst: *TextMergeStats, src: TextMergeStats) void {
    dst.enabled = dst.enabled or src.enabled;
    dst.active_indexes +|= src.active_indexes;
    dst.active_segments +|= src.active_segments;
    dst.active_level0_segments +|= src.active_level0_segments;
    dst.max_active_segments_per_index = @max(dst.max_active_segments_per_index, src.max_active_segments_per_index);
    dst.pending_indexes +|= src.pending_indexes;
    dst.pending_segments +|= src.pending_segments;
    dst.pending_bytes +|= src.pending_bytes;
    dst.pending_heap_bytes +|= src.pending_heap_bytes;
    dst.pending_mmap_bytes +|= src.pending_mmap_bytes;
    dst.in_flight_merges +|= src.in_flight_merges;
    dst.in_flight_segments +|= src.in_flight_segments;
    dst.completed_merges +|= src.completed_merges;
    dst.skipped_stale_merges +|= src.skipped_stale_merges;
    dst.failed_merges +|= src.failed_merges;
    dst.merge_input_segments_total +|= src.merge_input_segments_total;
    dst.merge_input_bytes_total +|= src.merge_input_bytes_total;
    dst.merge_output_segments_total +|= src.merge_output_segments_total;
    dst.merge_output_bytes_total +|= src.merge_output_bytes_total;
    dst.merge_elapsed_ns_total +|= src.merge_elapsed_ns_total;
    dst.merge_peak_task_alloc_bytes = @max(dst.merge_peak_task_alloc_bytes, src.merge_peak_task_alloc_bytes);
    dst.last_merge_input_segments = @max(dst.last_merge_input_segments, src.last_merge_input_segments);
    dst.last_merge_input_bytes = @max(dst.last_merge_input_bytes, src.last_merge_input_bytes);
    dst.last_merge_output_segments = @max(dst.last_merge_output_segments, src.last_merge_output_segments);
    dst.last_merge_output_bytes = @max(dst.last_merge_output_bytes, src.last_merge_output_bytes);
    dst.last_merge_elapsed_ns = @max(dst.last_merge_elapsed_ns, src.last_merge_elapsed_ns);
    dst.last_merge_peak_task_alloc_bytes = @max(dst.last_merge_peak_task_alloc_bytes, src.last_merge_peak_task_alloc_bytes);
    dst.quarantined_merges +|= src.quarantined_merges;
    dst.quarantined_segments +|= src.quarantined_segments;
    if (src.last_merge_error.len != 0) dst.last_merge_error = src.last_merge_error;
    dst.retry_after_ns = @max(dst.retry_after_ns, src.retry_after_ns);
    dst.deferred_for_pressure +|= src.deferred_for_pressure;
    dst.forced_drains +|= src.forced_drains;
    dst.backpressure_events +|= src.backpressure_events;
    dst.backpressure_ns +|= src.backpressure_ns;
    dst.backpressure_timeouts +|= src.backpressure_timeouts;
    dst.backpressure_failures +|= src.backpressure_failures;
    dst.max_pending_segments = @max(dst.max_pending_segments, src.max_pending_segments);
    dst.max_pending_bytes = @max(dst.max_pending_bytes, src.max_pending_bytes);
}

pub const DocIdentityStats = struct {
    namespace_table_id: u64 = 0,
    namespace_shard_id: u64 = 0,
    namespace_range_id: u64 = 0,
    next_ordinal: u32 = 1,
    allocated_ordinals: u64 = 0,
    ordinal_capacity_remaining: u64 = 0,
    ordinal_capacity_exhausted: bool = false,
    rebuild_required: bool = false,
    state_rows: u64 = 0,
    live_ordinals: u64 = 0,
    tombstone_ordinals: u64 = 0,
    visibility_chunk_size: u32 = 0,
    visibility_chunks: u64 = 0,
    visibility_deleted_ordinals: u64 = 0,
    visibility_mask_bytes: u64 = 0,
    visibility_repair_count: u64 = 0,
    min_created_generation: u64 = 0,
    max_created_generation: u64 = 0,
    min_deleted_generation: u64 = 0,
    max_deleted_generation: u64 = 0,
    scanned_primary_docs: u64 = 0,
    primary_docs_missing_ordinals: u64 = 0,
    primary_docs_missing_identity_state: u64 = 0,
    primary_docs_with_tombstone_ordinals: u64 = 0,
    complete: bool = false,
};

pub const DocSetPlanningStats = struct {
    resolved_set_count: u64 = 0,
    all_set_count: u64 = 0,
    none_set_count: u64 = 0,
    doc_key_list_count: u64 = 0,
    ordinal_list_count: u64 = 0,
    ordinal_bitmap_count: u64 = 0,
    doc_key_list_docs: u64 = 0,
    ordinal_list_docs: u64 = 0,
    ordinal_bitmap_docs: u64 = 0,
    missing_ordinal_coverage_count: u64 = 0,
    bitmap_promotion_count: u64 = 0,
    unsupported_filter_shape_count: u64 = 0,
    stale_identity_generation_rejection_count: u64 = 0,
};

pub const VisibilityStats = struct {
    cache_entries: u64 = 0,
    cache_hits_total: u64 = 0,
    cache_misses_total: u64 = 0,
    mask_build_ns_total: u64 = 0,
    mask_builds_total: u64 = 0,
    full_scan_fallbacks_total: u64 = 0,
    overflow_total: u64 = 0,
};

pub const ColumnarMaintenanceStats = struct {
    /// Typed source rows reused by clean coverage coalescing (no AROW reads).
    covered_rows_read: u64 = 0,
    cell_slots_examined: u64 = 0,
    payloads_reused: u64 = 0,
    payload_bytes_written: u64 = 0,
    payload_encoding_bytes: u64 = 0,
    payload_slices_repacked: u64 = 0,
    /// Authoritative rows decoded during bootstrap/dirty range preparation.
    primary_rows_read: u64 = 0,
    admission_root_reads: u64 = 0,
    admission_dirty_probes: u64 = 0,
    owners_examined: u64 = 0,
    scheduler_candidates: u64 = 0,
    scheduler_commits: u64 = 0,
    waiting_until_ns: u64 = 0,
    ranges_deferred: u64 = 0,
    bootstrap_quanta: u64 = 0,
    bytes_written: u64 = 0,
    pending: bool = false,
    backing_off: bool = false,
    /// Age since this process observed pending work, not the row's write time.
    pending_age_ns: u64 = 0,
    passes: u64 = 0,
    ranges_compacted: u64 = 0,
    blocks_written: u64 = 0,
    rows_written: u64 = 0,
    ranges_merged: u64 = 0,
    dirty_markers_cleared: u64 = 0,
    gc_records_deleted: u64 = 0,
    failures: u64 = 0,
    last_pass_ns: u64 = 0,
};

pub const DBStats = struct {
    /// Required owner facts for evaluating an alias milestone. Missing fields
    /// must not acquire the idle/empty defaults of a diagnostic DBStats.
    pub const AliasObservation = struct {
        indexes: []DBIndexStats,
        source_doc_count: u64,
        async_indexing: AsyncIndexingStats,
        enrichment: EnrichmentStats,
        graph_metric_runtime: GraphMetricRuntimeStats,
        resolution: ReplayStageStats,
        promotion: ReplayStageStats,
        resolver_replay: ResolverReplayDiagnostics,

        pub fn fromStats(stats: *const DBStats) AliasObservation {
            var observation: AliasObservation = undefined;
            inline for (@typeInfo(AliasObservation).@"struct".field_names) |name|
                @field(observation, name) = @field(stats.*, name);
            return observation;
        }

        pub fn asStats(self: *const AliasObservation) DBStats {
            var stats: DBStats = .{};
            inline for (@typeInfo(AliasObservation).@"struct".field_names) |name|
                @field(stats, name) = @field(self.*, name);
            return stats;
        }
    };

    columnar_maintenance: ColumnarMaintenanceStats = .{},
    /// Process-local identity of the resident DB owner that sampled this
    /// status. Cache merge logic uses it only with an exact table root and
    /// index incarnation; it is not part of the public status contract.
    runtime_owner_id: u64 = 0,
    /// Process-local fingerprint of physical LSM/WAL publications. Runtime
    /// status uses it only to invalidate cached directory-byte observations.
    storage_change_token: u64 = 0,
    /// Canonical live primary-document cardinality from durable identity metadata.
    /// Unlike doc_count, this is independent of derived index fan-out.
    source_doc_count: u64 = 0,
    /// Active immutable schema epoch and durable table-catalog state.
    schema_epoch: u32 = 0,
    row_format_version: u32 = 0,
    table_catalog_generation: u64 = 0,
    schema_index_state: []const u8 = "none",
    doc_count: u64 = 0,
    index_count: u32 = 0,
    /// False when operational stats skipped index inventory under apply-lock contention.
    indexes_available: bool = true,
    indexes: []DBIndexStats = &.{},
    repair_degraded: bool = false,
    repair_issue_count: u64 = 0,
    repair_summary_ready: bool = true,
    repair_issue_count_estimated: bool = false,
    doc_identity: DocIdentityStats = .{},
    doc_set_planning: DocSetPlanningStats = .{},
    visibility: VisibilityStats = .{},
    enrichment: EnrichmentStats = .{},
    resolution: ReplayStageStats = .{},
    promotion: ReplayStageStats = .{},
    resolver_replay: ResolverReplayDiagnostics = .{},
    ttl_cleanup: TTLCleanupStats = .{},
    transaction_recovery: TransactionRecoveryStats = .{},
    text_merge: TextMergeStats = .{},
    graph_metric_runtime: GraphMetricRuntimeStats = .{},
    term_doc_freq_cache_hits: u64 = 0,
    term_doc_freq_cache_misses: u64 = 0,
    async_indexing: AsyncIndexingStats = .{},
};

pub const ArtifactRepairKind = enum {
    embedding,
    asset,
    chunk,
    graph,
    full_text,
    algebraic,
};

pub const RepairTarget = enum {
    artifact,
    index,
};

pub const IndexRepairControl = enum {
    pause_automatic,
    resume_automatic,
    cancel_current_attempt,
};

pub const ArtifactRepairReason = enum {
    missing_artifact,
    corrupt_artifact,
    unreadable_artifact,
    enrichment_failed,
    resource_limit_exceeded,
};

/// Policy-independent coverage health shared by status and repair reporting.
/// A source is settled once it has any terminal outcome; settled failures are
/// degraded, never pending and never healthy completion.
pub const DerivedCoverageHealth = struct {
    settled: u64,
    pending: ?u64,
    counters_valid: bool,
    all_sources_terminal: bool,
    degraded: bool,
};

pub const DerivedCoveragePolicy = enum {
    strict,
    partial,
    best_effort,
};

/// One authoritative interpretation of durable derived-coverage counters.
/// Status endpoints and repair completion must use the same policy semantics:
/// a settled source that the policy does not cover is degraded debt, not a
/// healthy repair merely because the worker has no pending input.
pub const DerivedCoverageAssessment = struct {
    covered: u64,
    health: DerivedCoverageHealth,
    complete: bool,
    healthy: bool,
    degraded: bool,
};

pub fn evaluateDerivedCoverageHealth(
    source_total: u64,
    produced: u64,
    skipped: u64,
    terminal_failed: u64,
    observation_complete: bool,
    replay_current: bool,
) DerivedCoverageHealth {
    const produced_and_skipped = std.math.add(u64, produced, skipped) catch return .{
        .settled = 0,
        .pending = null,
        .counters_valid = false,
        .all_sources_terminal = false,
        .degraded = false,
    };
    const settled = std.math.add(u64, produced_and_skipped, terminal_failed) catch return .{
        .settled = 0,
        .pending = null,
        .counters_valid = false,
        .all_sources_terminal = false,
        .degraded = false,
    };
    const counters_valid = settled <= source_total;
    const all_sources_terminal = counters_valid and settled == source_total;
    return .{
        .settled = settled,
        .pending = if (observation_complete and counters_valid) source_total - settled else null,
        .counters_valid = counters_valid,
        .all_sources_terminal = all_sources_terminal,
        .degraded = observation_complete and replay_current and all_sources_terminal and terminal_failed > 0,
    };
}

pub fn evaluateDerivedCoverageAssessment(
    policy: DerivedCoveragePolicy,
    source_total: u64,
    produced: u64,
    skipped: u64,
    terminal_failed: u64,
    observation_complete: bool,
    replay_current: bool,
) DerivedCoverageAssessment {
    const covered = switch (policy) {
        .strict => produced,
        .partial => std.math.add(u64, produced, skipped) catch std.math.maxInt(u64),
        .best_effort => blk: {
            const produced_and_skipped = std.math.add(u64, produced, skipped) catch break :blk std.math.maxInt(u64);
            break :blk std.math.add(u64, produced_and_skipped, terminal_failed) catch std.math.maxInt(u64);
        },
    };
    const health = evaluateDerivedCoverageHealth(
        source_total,
        produced,
        skipped,
        terminal_failed,
        observation_complete,
        replay_current,
    );
    const complete = observation_complete and replay_current and health.counters_valid and
        health.all_sources_terminal and covered == source_total;
    return .{
        .covered = covered,
        .health = health,
        .complete = complete,
        .healthy = complete and terminal_failed == 0,
        .degraded = observation_complete and replay_current and health.all_sources_terminal and
            (terminal_failed > 0 or covered != source_total),
    };
}

test "derived coverage assessment honors completion policy" {
    const strict = evaluateDerivedCoverageAssessment(.strict, 2, 1, 1, 0, true, true);
    try std.testing.expect(!strict.complete);
    try std.testing.expect(strict.degraded);

    const partial = evaluateDerivedCoverageAssessment(.partial, 2, 1, 1, 0, true, true);
    try std.testing.expect(partial.complete);
    try std.testing.expect(partial.healthy);
    try std.testing.expect(!partial.degraded);

    const best_effort = evaluateDerivedCoverageAssessment(.best_effort, 2, 1, 0, 1, true, true);
    try std.testing.expect(best_effort.complete);
    try std.testing.expect(!best_effort.healthy);
    try std.testing.expect(best_effort.degraded);
}

pub const ArtifactRepairIssue = struct {
    artifact_kind: ArtifactRepairKind = .embedding,
    index_name: []const u8 = "",
    doc_key: []const u8 = "",
    parent_doc_key: []const u8 = "",
    unit_id: []const u8 = "",
    /// Canonical artifact stream configured on the affected index. This is
    /// deliberately distinct from `source_artifact_name` (the producer input)
    /// and `artifact_name` (the unreadable derived value).
    index_source_artifact_name: []const u8 = "",
    source_artifact_name: []const u8 = "",
    artifact_name: []const u8 = "",
    artifact_key: []const u8 = "",
    chunk_id: ?u32 = null,
    repairable: bool = true,
    unsupported_reason: []const u8 = "",
    sequence: u64 = 0,
    reason: ArtifactRepairReason = .missing_artifact,
    /// Number of source-generation attempts made before the request was
    /// parked. Kept separate from repair attempts for operational clarity.
    generation_attempts: u64 = 0,
    generation_error: []const u8 = "",
    attempts: u64 = 0,
    first_seen_ns: u64 = 0,
    last_seen_ns: u64 = 0,
    last_error: []const u8 = "",

    pub fn deinit(self: *ArtifactRepairIssue, alloc: Allocator) void {
        if (self.index_name.len > 0) alloc.free(@constCast(self.index_name));
        if (self.doc_key.len > 0) alloc.free(@constCast(self.doc_key));
        if (self.parent_doc_key.len > 0) alloc.free(@constCast(self.parent_doc_key));
        if (self.unit_id.len > 0) alloc.free(@constCast(self.unit_id));
        if (self.index_source_artifact_name.len > 0) alloc.free(@constCast(self.index_source_artifact_name));
        if (self.source_artifact_name.len > 0) alloc.free(@constCast(self.source_artifact_name));
        if (self.artifact_name.len > 0) alloc.free(@constCast(self.artifact_name));
        if (self.artifact_key.len > 0) alloc.free(@constCast(self.artifact_key));
        if (self.unsupported_reason.len > 0) alloc.free(@constCast(self.unsupported_reason));
        if (self.generation_error.len > 0) alloc.free(@constCast(self.generation_error));
        if (self.last_error.len > 0) alloc.free(@constCast(self.last_error));
        self.* = undefined;
    }
};

pub fn freeArtifactRepairIssues(alloc: Allocator, issues: []ArtifactRepairIssue) void {
    for (issues) |*issue| issue.deinit(alloc);
    if (issues.len > 0) alloc.free(issues);
}

pub const ArtifactRepairListRequest = struct {
    target: RepairTarget = .artifact,
    artifact_kind: ?ArtifactRepairKind = null,
    index_name: ?[]const u8 = null,
    limit: u32 = 50,
    cursor: ?[]const u8 = null,
};

pub const ArtifactRepairListResult = struct {
    issues: []ArtifactRepairIssue = &.{},
    limit: u32 = 0,
    scanned: u64 = 0,
    groups_scanned: u64 = 0,
    next_cursor: ?[]u8 = null,
    has_more: bool = false,

    pub fn deinit(self: *ArtifactRepairListResult, alloc: Allocator) void {
        freeArtifactRepairIssues(alloc, self.issues);
        if (self.next_cursor) |value| alloc.free(value);
        self.* = undefined;
    }
};

pub const ArtifactRepairRunRequest = struct {
    /// Catalog identity captured when the coordinator created this job.
    /// Forward it even when a remote shard has no cancellation callback.
    owner_table_id: ?u64 = null,
    target: RepairTarget = .artifact,
    artifact_kind: ?ArtifactRepairKind = null,
    index_name: ?[]const u8 = null,
    limit: u32 = 100,
    cursor: ?[]const u8 = null,
    force: bool = false,
    control: ?IndexRepairControl = null,
    /// Optional compare-and-set fence for operator controls. When supplied,
    /// the control applies only to the currently durable repair generation.
    repair_id: ?u128 = null,
    repair_job_id: ?u64 = null,
    repair_attempt_id: ?u64 = null,
    repair_job_created_at_ms: ?u64 = null,
    repair_cancel_base_uri: ?[]const u8 = null,
    /// Set only by operator repair entry points (the run endpoint and repair
    /// jobs). Operator repair retries the selected index's permanently failed
    /// enrichment documents and backs off transient provider errors within
    /// the pass. Automatic and structural repair never set it, so they make
    /// no model calls.
    operator_initiated: bool = false,
    observe_index_repair: bool = false,
    resume_document_repair: bool = false,
};

pub const RepairCancelCheck = struct {
    ptr: *anyopaque,
    is_requested: *const fn (ptr: *anyopaque) bool,

    pub fn requested(self: RepairCancelCheck) bool {
        return self.is_requested(self.ptr);
    }
};

/// Stable adapter from restore/request cancellation to the repair subsystem's
/// cooperative callback. The adapter must remain alive while the returned
/// check is borrowed by a repair quantum.
pub const RepairCancellation = struct {
    token: CancellationToken,

    fn requested(ptr: *anyopaque) bool {
        const self: *@This() = @ptrCast(@alignCast(ptr));
        return self.token.isCancelled();
    }

    pub fn check(self: *@This()) RepairCancelCheck {
        return .{ .ptr = self, .is_requested = requested };
    }
};

/// Cooperative scheduler preemption checked only at durable reconstruction
/// boundaries. Unlike cancellation, yielding is a successful partial pass: the
/// candidate remains reopenable and its scan cursor is persisted before the
/// BackendRuntime owner releases the node repair slot.
pub const RepairYieldCheck = struct {
    ptr: *anyopaque,
    is_requested: *const fn (ptr: *anyopaque) bool,

    pub fn requested(self: @This()) bool {
        return self.is_requested(self.ptr);
    }
};

pub const RepairActivationCheck = struct {
    const NativeCallbacks = struct { is_current_owner: @FieldType(RepairActivationCheck, "is_current_owner") };
    const NativeBoundary = @import("../named_callback.zig").Boundary(NativeCallbacks);
    callback_dispatch: @import("../named_callback.zig").Dispatch = NativeBoundary.local_dispatch,

    ptr: *anyopaque,
    is_current_owner: *const fn (ptr: *anyopaque) anyerror!bool,

    pub fn current(self: RepairActivationCheck) !bool {
        return try NativeBoundary.call("is_current_owner", self.callback_dispatch, self.is_current_owner, .{self.ptr});
    }
};

pub const RepairCapacityObservation = resource_manager_mod.CapacityObservation;

/// Storage-owned capacity probe. Implementations identify the actual
/// volume/quota domain and synchronously refresh its capacity observation.
/// The callback must be cheap enough to run at repair window boundaries.
pub const RepairCapacitySource = resource_manager_mod.CapacitySource;

pub const RepairCapacityCheck = struct {
    const NativeCallbacks = struct { reconcile: @FieldType(RepairCapacityCheck, "reconcile"), revalidate: @FieldType(RepairCapacityCheck, "revalidate"), bind_candidate_root: @FieldType(RepairCapacityCheck, "bind_candidate_root") };
    const NativeBoundary = @import("../named_callback.zig").Boundary(NativeCallbacks);
    callback_dispatch: @import("../named_callback.zig").Dispatch = NativeBoundary.local_dispatch,

    ptr: *anyopaque,
    reconcile: *const fn (ptr: *anyopaque, candidate_bytes: u64) anyerror!void,
    revalidate: *const fn (ptr: *anyopaque) anyerror!void,
    bind_candidate_root: ?*const fn (ptr: *anyopaque, candidate_root: []const u8) anyerror!void = null,

    pub fn current(self: @This(), candidate_bytes: u64) !void {
        return try NativeBoundary.call("reconcile", self.callback_dispatch, self.reconcile, .{ self.ptr, candidate_bytes });
    }

    /// Re-check the live capacity domain before another bounded build batch.
    /// Implementations keep the successful path O(1), but may reconcile exact
    /// candidate usage before returning an otherwise-conservative denial.
    pub fn boundary(self: @This()) !void {
        return try NativeBoundary.call("revalidate", self.callback_dispatch, self.revalidate, .{self.ptr});
    }

    /// Binds the exact shadow-generation root whose materialized bytes consume
    /// this reservation. The path is borrowed for the synchronous repair run.
    pub fn bindCandidateRoot(self: @This(), candidate_root: []const u8) !void {
        if (self.bind_candidate_root) |bind| try NativeBoundary.call("bind_candidate_root", self.callback_dispatch, bind, .{ self.ptr, candidate_root });
    }
};

pub const ArtifactRepairRunOptions = struct {
    /// Local control-plane fence. Providers supporting staged startup must
    /// enter it before opening or mutating an owner. Never sent over the wire.
    startup_publication: ?struct {
        ptr: *anyopaque,
        try_begin: *const fn (*anyopaque) bool,
        /// A proven unchanged owner can share admission with document batches.
        /// It must still fence restore and structural transitions through status publication.
        try_inspect: ?*const fn (*anyopaque) bool = null,
        /// Release any acquired publication admission before retiring an unpublished owner.
        abandon: ?*const fn (*anyopaque) void = null,
        cold_open: ?struct {
            try_begin: *const fn (*anyopaque) bool,
            end: *const fn (*anyopaque) void,
        } = null,
    } = null,
    /// Coordinator-only filter for already-dispatched index repair work.
    observe_index_groups: ?[]const u64 = null,
    expected_repair_groups: ?u64 = null,
    /// Continue exactly one shard from its parked document-ledger cursor.
    resume_document_page: bool = false,
    /// Lite's live coordinator may enqueue a bounded source page or retire a
    /// proven canonical initial build. It must never construct/activate a
    /// shadow while holding the short connection publication fence.
    source_replay_only: bool = false,
    /// A mounted replica may maintain projections of its own committed rows.
    /// Provider-backed work requires separate, replicated publisher authority.
    replica_local_only: bool = false,
    /// Absolute local catalog-admission deadline in the source routing clock.
    /// Background admission must not consume the quantum waiting for metadata.
    admission_deadline_ns: ?u64 = null,
    /// Called synchronously after descriptor lookup, before acquiring the
    /// writer. The scheduler can start its build slice on its own clock.
    descriptor_admitted: ?struct {
        ptr: *anyopaque,
        begin: *const fn (*anyopaque) void,
    } = null,
    /// Restrict a local schema-migration quantum to its exact index. Unrelated
    /// durable repairs retain their existing scheduler and ownership policy.
    target_index_name: ?[]const u8 = null,
    cancel_check: ?RepairCancelCheck = null,
    /// Internal BackendRuntime scheduling policy. This is deliberately not an
    /// API/index setting and is observed only after a bounded candidate batch
    /// can be made durable and restart-reopenable.
    yield_check: ?RepairYieldCheck = null,
    /// Revalidated immediately before a replacement pointer is activated.
    /// Long-running reconstruction may outlive leadership or placement.
    activation_check: ?RepairActivationCheck = null,
    /// Durable ownership claim captured by the node scheduler. Zero means the
    /// caller has no stronger epoch than the DB's replica/root identity (the
    /// standalone and operator-driven case). Managed repair passes the current
    /// Raft term, or the visible root generation when no term source exists.
    owner_epoch: u64 = 0,
    /// Internal bounded-activation policy. These are node scheduling values,
    /// not index configuration or public API controls.
    max_activation_gap_sequences: u64 = 200,
    max_convergence_rounds: u32 = 32,
    max_activation_pause_ms: u64 = 250,
    /// Internal node scheduler estimate persisted into the durable repair
    /// intent before candidate construction. These fields are not API data.
    estimated_candidate_bytes: u64 = 0,
    planned_disk_bytes: u64 = 0,
    /// ResourceManager capacity domain and observation source. These are
    /// backend/runtime integration data, never public index configuration.
    /// The direct observation is a fallback for callers without a live probe.
    capacity_domain_id: u128 = 0,
    capacity_observation: RepairCapacityObservation = .{},
    capacity_source: ?RepairCapacitySource = null,
    /// Installed by the durable owner after admission. Shadow construction
    /// invokes it only at bounded publication/window boundaries.
    capacity_check: ?RepairCapacityCheck = null,
    /// Managed operator requests persist/enqueue generation and enrichment
    /// work without running providers under the group-operation guard. Polls
    /// observe the durable replay outcome. Standalone callers leave this false
    /// and execute their repair pass synchronously.
    defer_durable_index_repair_execution: bool = false,

    /// Split parents can retain physical vectors outside their new range.
    /// Both the assigned worker and a follower with a local activation
    /// fence must discover that debt before a durable intent exists.
    /// Actual ownership is rechecked before publishing or retiring it.
    pub fn tracksGeneratedRangeSurplus(self: ArtifactRepairRunOptions, pending: bool) bool {
        return pending and !self.source_replay_only and self.activation_check != null;
    }

    pub fn cancelled(self: ArtifactRepairRunOptions) bool {
        if (self.cancel_check) |check| return check.requested();
        return false;
    }
};

/// Authoritative owner wake decision. A tagged state prevents `0` from
/// ambiguously meaning both "run now" and "nothing runnable" at scheduler
/// boundaries while remaining available to the control-only compiler unit.
pub const IndexRepairWake = union(enum) {
    immediate,
    at_realtime_ms: u64,
    parked,
    empty,

    pub fn retryAtMs(self: @This()) u64 {
        return switch (self) {
            .at_realtime_ms => |deadline| deadline,
            .immediate, .parked, .empty => 0,
        };
    }
};

/// Exact ordered mutation receipt persisted atomically with primary effects.
/// One borrowed, synchronous native resolution authority. Ordered replay
/// supplies its own receipt; public commit bodies cannot construct this value.
pub const CompletionRelease = struct {
    decision_owner: @import("../transactions.zig").ExternalDecisionOwner,
    certificate_digest: @import("../transaction_completion.zig").Digest,

    pub fn validate(self: @This(), owner: @import("../transaction_completion.zig").RoutedOwner) !void {
        try self.decision_owner.validate();
        try owner.validate();
        if (!std.mem.eql(u8, &self.decision_owner.metadata_incarnation, &owner.metadata_incarnation) or
            std.mem.allEqual(u8, &self.certificate_digest, 0)) return error.InvalidHistoryAdmission;
    }
};

pub const CompletionCollectionAuthority = union(enum) {
    external: CompletionRelease,
    ordinary: @import("../transaction_completion.zig").OrdinaryRelease,

    pub fn validate(self: @This(), owner: @import("../transaction_completion.zig").RoutedOwner) !void {
        switch (self) {
            inline else => |binding| try binding.validate(owner),
        }
    }
};

pub const ExternalTransactionBegin = struct {
    statement_lineage: ?[16]u8 = null,
    completion_admission: ?[]const u8 = null,
    completion_owner: ?@import("../transaction_completion.zig").RoutedOwner = null,
    document_revision_scope: ?@import("../document_revision_reservation.zig").Scope = null,
    sql_locks: ?@import("../pessimistic_lock/transaction.zig").Ref = null,
    txn_id: TxnId,
    owner: @import("../transactions.zig").ExternalDecisionOwner,
    begin_timestamp: u64,
    created_at_ns: u64,
    participants: []const []const u8,
    coordinator: bool,
    restore_staging_scope: ?[32]u8 = null,
    ordered_receipt: ?OrderedApplyReceipt = null,
    admission_timestamp_ns: u64 = 0,
};

pub const DagSourceAcceptance = @import("dag_graph_effects.zig").PreparedSource.Acceptance;

pub const ExternalTransactionResolution = struct {
    statement_decision: ?@import("../transactions.zig").TimelineDecision = null,
    dag_source_acceptances: []const DagSourceAcceptance = &.{},
    dag_authority_terminal_journal: bool = false,
    dag_abort_upload: ?@import("artifact_publication_transport.zig").DagCustody = null,
    dag_publication_cycle: bool = false,
    completion_owner: ?@import("../transaction_completion.zig").RoutedOwner = null,
    replication_source_permit: ?@import("../../api/replication_source_apply.zig").Permit = null,
    txn_id: TxnId,
    owner: @import("../transactions.zig").ExternalDecisionOwner,
    status: TxnStatus,
    commit_version: u64,
    sync_level: SyncLevel = .write,
    visibility_cancellation: CancellationToken = .none,
    ordered_receipt: ?OrderedApplyReceipt = null,
    resolved_participant: ?[]const u8 = null,
};

pub fn appliesArtifactPublication(req: BatchRequest) bool {
    return req.artifact_publication != null or
        (req.artifact_publication_transport != null and req.artifact_publication_transport.?.action == .finalize);
}

/// A committed command can require a serving plan newer than the
/// historical apply handle. Only these commands can turn an explicit
/// admission-pending result into catalog work. A chunk needs no plan.
pub fn needsApplyCatalogRefresh(req: BatchRequest) bool {
    return req.group_source != null or appliesArtifactPublication(req);
}

pub fn canBindContextArtifactOutput(req: BatchRequest) bool {
    if (req.artifact_publication) |publication| {
        return publication.mode == .publish and publication.producer_kind == .enrichment and publication.execution_identity != null;
    }
    return if (req.artifact_publication_transport) |transport| transport.action == .finalize else false;
}

pub fn validateContextArtifactOutputBinding(req: BatchRequest) !void {
    if (req.record_context_artifact_audience and !req.bind_context_artifact_output) return error.InvalidBatchRequest;
    if (req.bind_context_artifact_output and !canBindContextArtifactOutput(req)) return error.InvalidBatchRequest;
}

pub const OrderedApplyReceipt = struct {
    term: u64,
    index: u64,
};

pub const ArtifactRepairResult = struct {
    scanned: u64 = 0,
    groups_scanned: u64 = 0,
    reprocessed: u64 = 0,
    repaired: u64 = 0,
    missing_source_docs: u64 = 0,
    failed: u64 = 0,
    unsupported: u64 = 0,
    unresolved: u64 = 0,
    in_progress: u64 = 0,
    indexes_rebuilt: u64 = 0,
    /// Selected indexes that were degraded when this repair pass began.
    indexes_degraded_before: u64 = 0,
    /// Selected indexes that remain degraded when this repair pass returns.
    indexes_degraded_after: u64 = 0,
    controls_applied: u64 = 0,
    limit: u32 = 0,
    next_cursor: ?[]u8 = null,
    has_more: bool = false,
    debt_remaining: bool = false,

    /// The document-replay subset of in_progress. Document replay stays on
    /// its ledger cursor while generation work can be observed by shard.
    document_replay_in_progress: u64 = 0,
    /// Coordinator-owned group IDs that still need index repair observation.
    pending_index_groups: ?[]u64 = null,
    pending_document_pages: ?[][]u8 = null,
    terminal_error: ?[]u8 = null,
    observed_only: bool = false,
    observation_changed: bool = false,
    repair_groups: ?u64 = null,

    pub fn deinit(self: *ArtifactRepairResult, alloc: Allocator) void {
        if (self.pending_index_groups) |groups| alloc.free(groups);
        if (self.pending_document_pages) |pages| {
            for (pages) |page| alloc.free(page);
            alloc.free(pages);
        }
        if (self.terminal_error) |message| alloc.free(message);
        if (self.next_cursor) |value| alloc.free(value);
        self.* = undefined;
    }
};

pub const EmbeddingArtifactRepairReason = enum {
    missing_embedding_artifact,
    corrupt_embedding_artifact,
};

pub const EmbeddingArtifactRepairIssue = struct {
    artifact_kind: ArtifactRepairKind = .embedding,
    index_name: []const u8 = "",
    doc_key: []const u8 = "",
    parent_doc_key: []const u8 = "",
    unit_id: []const u8 = "",
    source_artifact_name: []const u8 = "",
    artifact_name: []const u8 = "",
    artifact_key: []const u8 = "",
    chunk_id: ?u32 = null,
    repairable: bool = true,
    unsupported_reason: []const u8 = "",
    sequence: u64 = 0,
    reason: EmbeddingArtifactRepairReason = .missing_embedding_artifact,
    generation_attempts: u64 = 0,
    generation_error: []const u8 = "",
    attempts: u64 = 0,
    first_seen_ns: u64 = 0,
    last_seen_ns: u64 = 0,
    last_error: []const u8 = "",

    pub fn deinit(self: *EmbeddingArtifactRepairIssue, alloc: Allocator) void {
        if (self.index_name.len > 0) alloc.free(@constCast(self.index_name));
        if (self.doc_key.len > 0) alloc.free(@constCast(self.doc_key));
        if (self.parent_doc_key.len > 0) alloc.free(@constCast(self.parent_doc_key));
        if (self.unit_id.len > 0) alloc.free(@constCast(self.unit_id));
        if (self.source_artifact_name.len > 0) alloc.free(@constCast(self.source_artifact_name));
        if (self.artifact_name.len > 0) alloc.free(@constCast(self.artifact_name));
        if (self.artifact_key.len > 0) alloc.free(@constCast(self.artifact_key));
        if (self.unsupported_reason.len > 0) alloc.free(@constCast(self.unsupported_reason));
        if (self.generation_error.len > 0) alloc.free(@constCast(self.generation_error));
        if (self.last_error.len > 0) alloc.free(@constCast(self.last_error));
        self.* = undefined;
    }
};
pub const EmbeddingArtifactRepairResult = ArtifactRepairResult;

pub fn embeddingArtifactRepairReasonFromArtifact(reason: ArtifactRepairReason) EmbeddingArtifactRepairReason {
    return switch (reason) {
        .missing_artifact => .missing_embedding_artifact,
        .corrupt_artifact, .unreadable_artifact, .enrichment_failed, .resource_limit_exceeded => .corrupt_embedding_artifact,
    };
}

pub fn embeddingArtifactRepairIssueFromArtifactAlloc(alloc: Allocator, issue: ArtifactRepairIssue) !EmbeddingArtifactRepairIssue {
    var out = EmbeddingArtifactRepairIssue{
        .artifact_kind = issue.artifact_kind,
        .chunk_id = issue.chunk_id,
        .repairable = issue.repairable,
        .sequence = issue.sequence,
        .reason = embeddingArtifactRepairReasonFromArtifact(issue.reason),
        .generation_attempts = issue.generation_attempts,
        .attempts = issue.attempts,
        .first_seen_ns = issue.first_seen_ns,
        .last_seen_ns = issue.last_seen_ns,
    };
    errdefer out.deinit(alloc);
    out.index_name = try alloc.dupe(u8, issue.index_name);
    out.doc_key = try alloc.dupe(u8, issue.doc_key);
    out.parent_doc_key = try alloc.dupe(u8, issue.parent_doc_key);
    out.unit_id = try alloc.dupe(u8, issue.unit_id);
    out.source_artifact_name = try alloc.dupe(u8, issue.source_artifact_name);
    out.artifact_name = try alloc.dupe(u8, issue.artifact_name);
    out.artifact_key = try alloc.dupe(u8, issue.artifact_key);
    out.unsupported_reason = try alloc.dupe(u8, issue.unsupported_reason);
    out.generation_error = try alloc.dupe(u8, issue.generation_error);
    out.last_error = try alloc.dupe(u8, issue.last_error);
    return out;
}

pub fn freeEmbeddingArtifactRepairIssues(alloc: Allocator, issues: []EmbeddingArtifactRepairIssue) void {
    for (issues) |*issue| issue.deinit(alloc);
    if (issues.len > 0) alloc.free(issues);
}

pub const AlgebraicCandidateStatus = struct {
    recommendation: []const u8,
    materialization_id: []const u8,
    lifecycle: []const u8,
    decision: []const u8,
    observation_count: u64 = 0,
    estimated_scan_rows_saved: u64 = 0,
    estimated_write_cost: u64 = 0,
    estimated_tensor_rows: u64 = 0,
    estimated_storage_bytes: u64 = 0,
    estimated_write_amplification: u64 = 0,
    score: i128 = 0,
    idle_miss_count: u64 = 0,
    generation: u64 = 0,
};

pub const AlgebraicCandidateDecisionStatus = struct {
    recommendation: []const u8,
    materialization_id: []const u8,
    lifecycle: []const u8,
    previous_decision: []const u8,
    decision: []const u8,
    observation_count: u64 = 0,
    estimated_scan_rows_saved: u64 = 0,
    estimated_write_cost: u64 = 0,
    score: i128 = 0,
    score_delta: i128 = 0,
    idle_miss_count: u64 = 0,
    generation: u64 = 0,
};

pub const AlgebraicProgressStatus = struct {
    recommendation: []const u8,
    materialization_id: []const u8,
    lifecycle: []const u8,
    target_sequence: u64 = 0,
    applied_sequence: u64 = 0,
    rows_processed: u64 = 0,
    target_rows: u64 = 0,
};

/// Source-specific replay watermarks for an artifact-backed index. The
/// published watermark is the index's durable applied cursor: it proves that
/// every configured source has been processed through that revision. The
/// target is maintained transactionally per artifact stream by the writer.
pub const IndexSourceReplayStatus = struct {
    artifact_name: []const u8,
    published_sequence: u64 = 0,
    target_sequence: u64 = 0,
    /// A terminal request failure isolated to this configured artifact stream.
    /// Global worker/index failures remain index-level readiness facts.
    failed: bool = false,
    /// Durable repair debt scoped to this source. Runtime failure maps may add
    /// diagnostics, but never replace this authoritative count.
    repair_issue_count: u64 = 0,
    /// False while the bounded repair-ledger summary is rebuilding. Readiness
    /// must remain pending until absence of source-local debt is proven.
    repair_summary_ready: bool = true,
    /// Verified producer dependency closure, independent of replay progress.
    producer_complete: bool = true,
    // Internal distributed-status proof; not part of the public contract.
    observation_count: u64 = 1,
};

/// Internal durable lifecycle class. This is carried with shard observations
/// so API projection can distinguish ordinary materialization from recovery
/// without interpreting repair trigger strings.
pub const IndexLifecycleWorkClass = enum {
    none,
    initial_build,
    repair,
};

pub const GraphRelationDrops = index_repair_status.GraphRelationDrops;

pub const DBIndexStats = struct {
    name: []const u8,
    kind: IndexKind,
    // Status-plane overlay used to fence one catalog target while retaining
    // authoritative observations for unaffected sibling indexes. This is an
    // internal observation fact and is not serialized in the public API.
    runtime_observation_stale: bool = false,
    // A cache merge may retain serviceability for one exact derived-index
    // incarnation while its already-open runtime publishes catch-up status.
    // This proof never originates in persisted DB stats and is cleared by a
    // fresh observation, a root change, or an incarnation change.
    runtime_observation_serviceable: bool = false,
    // The status cache proved that this index is an untouched sibling of one
    // exact in-place catalog target. Unlike generic derived-incarnation
    // continuity, this proof can retain authority across table-level opening
    // metadata and applies to every index kind. It is never persisted.
    runtime_observation_targeted_sibling: bool = false,
    // Cache-local convergence authority for this exact index incarnation.
    // Ordinary target advances clear only the affected identities; an
    // unknown-scope advance is represented by the enclosing table metadata.
    // This is deliberately independent of serving authority and is never
    // persisted or exposed as a separate public field.
    runtime_target_observation_complete: bool = true,
    // Replay witnesses belonging to retained serving/coverage payloads, not a
    // newer progress overlay. Live owners issue these with publication stamps;
    // incomplete/status-only observations may leave them unknown. Neither
    // metadata relabeling nor cloning may manufacture a witness.
    runtime_serving_applied_sequence: ?u64 = null,
    runtime_coverage_applied_sequence: ?u64 = null,
    // Durable source frontier sampled with these coverage counters under the
    // owner's apply lock. Artifact replay can lag while a provider is working;
    // observing pending source work must not require producing that artifact.
    // This witness follows the coverage payload, never a progress overlay.
    runtime_coverage_source_sequence: ?u64 = null,
    // Owner-issued local payload authority. Null means unknown, not revision
    // zero. These are never synthesized by metadata overlays or serialized.
    serving_publication: ?@import("publication.zig").Stamp = null,
    coverage_publication: ?@import("publication.zig").Stamp = null,
    // Error name recorded when the index's persisted artifacts failed to
    // load (e.g. "UnsupportedVersion"); null for healthy indexes.
    load_error: ?[]const u8 = null,
    doc_count: u64 = 0,
    term_count: u64 = 0,
    edge_count: u64 = 0,
    node_count: u64 = 0,
    graph_counts_pending: bool = false,
    graph_relation_drops: GraphRelationDrops = .{},
    root_node: u64 = 0,
    // Exact physical artifact cardinality owned by this index incarnation.
    // Unlike source coverage, this remains correct for chunked projections
    // where one source document can publish multiple searchable vectors.
    publication_target_count: u64 = 0,
    publication_target_ready: bool = false,
    // Authoritative O(1) projection of the resident search-admission gate for
    // this exact dense incarnation. Zero members is still a valid snapshot.
    serving_snapshot_ready: bool = false,
    // Dense storage's process-local immutable serving revision. Zero is
    // unavailable, not a comparable revision for another index kind. Generic
    // owner-observation ordering uses serving_publication instead.
    serving_snapshot_revision: u64 = 0,
    // Process-local owner of the immutable serving snapshot above. This is
    // index-scoped because targeted structural observations can retain a
    // sibling's serving payload while the enclosing DBStats comes from a
    // different temporary DB owner.
    serving_snapshot_owner_id: u64 = 0,
    coverage_produced_count: u64 = 0,
    coverage_skipped_count: u64 = 0,
    coverage_terminal_failed_count: u64 = 0,
    // True when this pass directly observed the owner or retains its last
    // unexpired exact-incarnation sample. False is unavailable, not idle.
    // This controls local projection only.
    embedding_activity_observed: bool = false,
    // True only for a direct owner sample accepted during this status pass.
    // Wire adapters use this bit so locally retained activity cannot refresh
    // the next hop's TTL indefinitely. This is not part of the public API.
    embedding_activity_sample_fresh: bool = false,
    embedding_activity: EmbeddingActivityStats = .{},
    // Stable across shard-local marker generations for the same stored config.
    coverage_config_hash: u64 = 0,
    coverage_summary_ready: bool = true,
    // Internal identity used while collecting stats. These fields are not part
    // of the public status contract.
    coverage_generation: u64 = 0,
    coverage_identity_ready: bool = false,
    backfill_active: bool = false,
    backfill_progress: f64 = 0.0,
    /// The HBC/posting generation is visible, but its native exact-vector
    /// projection has not reached the same source sequence. This is separate
    /// from generic backfill because public coverage normalization may clear
    /// stale replay activity once external artifacts are complete.
    dense_vector_projection_pending: bool = false,
    /// Owner status JSON omits null fields. An absent watermark means
    /// unknown, distinct from a proven sequence of zero.
    dense_posting_frontier: ?struct {
        durable: u64,
        applied: u64,
        searchable: ?u64 = null,
        consolidated: ?u64 = null,
        // Checkpoint coverage alone does not establish physical compaction.
        // These gauges belong to the same pinned generation as applied.
        layout: ?struct {
            segments: u64,
            overlay_depth: u64,
            debt_leaves: u64,
            debt_chunks: u64,
            debt_runs: u64,
            // Optional for older owners. A false scan proof means unverified,
            // including a generation that maintenance has not visited yet.
            checkpoint_generation: ?u64 = null,
            scan_verified: ?bool = null,
        } = null,
    } = null,
    /// Durable native-storage rollout state. Authority is published only after
    /// both the HBC generation and its shared exact-vector projection validate
    /// at one source boundary; mixed-shard aggregation reports the least
    /// advanced observed phase.
    dense_native_storage_phase: DenseNativeStoragePhase = .legacy,
    enrichment_failed: bool = false,
    repair_degraded: bool = false,
    repair_issue_count: u64 = 0,
    repair_summary_ready: bool = true,
    repair_issue_count_estimated: bool = false,
    repair_scan_issue_count: u64 = 0,
    index_repair_id: ?u128 = null,
    index_lifecycle_work_class: IndexLifecycleWorkClass = .none,
    index_repair_trigger: []const u8 = "none",
    index_repair_phase: []const u8 = "none",
    index_repair_automation: []const u8 = "none",
    index_repair_attempts: u32 = 0,
    index_repair_started_at_ms: u64 = 0,
    index_repair_updated_at_ms: u64 = 0,
    index_repair_build_floor_sequence: u64 = 0,
    index_repair_applied_sequence: u64 = 0,
    index_repair_target_sequence: u64 = 0,
    index_repair_next_retry_at_ms: u64 = 0,
    index_repair_last_error: ?[]const u8 = null,
    index_repair_wait_reason: []const u8 = "none",
    // Compact lifecycle used when DBIndexStats crosses process boundaries.
    // The full local durable diagnostics remain authoritative when present.
    index_repair_status: ?IndexRepairStatus = null,
    // Separate from lifecycle because a terminal scheduler checkpoint can be
    // retryable while paused/irrecoverable states require operator action.
    index_repair_action_required: bool = false,
    // Internal proof that the active managed-admission generation is safe to
    // query. Under progressive publication it may still have incomplete source
    // coverage; repair intent remains authoritative until full convergence.
    index_repair_active_generation_serviceable: bool = false,
    projection_checkpoint_status: []const u8 = "clean",
    projection_checkpoint_applied_sequence: u64 = 0,
    projection_checkpoint_generation: u64 = 0,
    projection_checkpoint_config_hash: u64 = 0,
    // Internal physical publication certificate. A reopened index must not
    // report a serving snapshot when its loaded cardinality differs.
    projection_checkpoint_published_count: ?u64 = null,
    replay_applied_sequence: u64 = 0,
    replay_target_sequence: u64 = 0,
    source_replay: []IndexSourceReplayStatus = &.{},
    checkpoint_replay_tail_sequence_count: u64 = 0,
    capacity_blocked: bool = false,
    floor_shortfall_bytes: ?u64 = null,
    replay_catch_up_required: bool = false,
    catch_up_active: bool = false,
    catch_up_phase: DenseCatchUpStats.Phase = .idle,
    catch_up_applied_sequence: u64 = 0,
    catch_up_target_sequence: u64 = 0,
    text_merge: TextMergeStats = .{},
    hbc_cache: HbcCacheStats = .{},
    hbc_posting: HbcPostingStats = .{},
    algebraic_parse_error_count: u64 = 0,
    algebraic_last_error_doc_key: ?[]const u8 = null,
    algebraic_last_error_reason: ?[]const u8 = null,
    algebraic_schema_version: u32 = 0,
    algebraic_capability_fingerprint: ?[]const u8 = null,
    algebraic_capability_lifecycle_status: ?[]const u8 = null,
    algebraic_capability_change_added_fields: u32 = 0,
    algebraic_capability_change_removed_fields: u32 = 0,
    algebraic_capability_change_changed_type_fields: u32 = 0,
    algebraic_skipped_dynamic_fields: u32 = 0,
    algebraic_skipped_complex_fields: u32 = 0,
    algebraic_skipped_unbounded_fields: u32 = 0,
    algebraic_minmax_cache_hits: u64 = 0,
    algebraic_minmax_cache_misses: u64 = 0,
    algebraic_minmax_support_scans: u64 = 0,
    algebraic_planner_selected: u64 = 0,
    algebraic_planner_fallback_count: u64 = 0,
    algebraic_planner_last_decision: ?[]const u8 = null,
    algebraic_planner_last_fallback_reason: ?[]const u8 = null,
    algebraic_planner_last_estimated_scan_rows: ?u64 = null,
    algebraic_planner_last_estimated_result_buckets: ?u64 = null,
    algebraic_planner_lifecycle_ready: bool = true,
    algebraic_planner_lifecycle_blocking_reason: ?[]const u8 = null,
    algebraic_dictionary_registry_claimed_count: u64 = 0,
    algebraic_dictionary_registry_already_owned_count: u64 = 0,
    algebraic_dictionary_registry_owned_by_other_count: u64 = 0,
    algebraic_dictionary_registry_ready_hit_count: u64 = 0,
    algebraic_dictionary_registry_ready_miss_count: u64 = 0,
    algebraic_distributed_partial_validation_proven_count: u64 = 0,
    algebraic_distributed_partial_validation_rejected_count: u64 = 0,
    algebraic_distributed_partial_rows_exported_count: u64 = 0,
    algebraic_vector_filter_attempt_count: u64 = 0,
    algebraic_vector_filter_resolved_count: u64 = 0,
    algebraic_vector_filter_unsupported_count: u64 = 0,
    algebraic_vector_filter_fail_closed_count: u64 = 0,
    algebraic_vector_filter_include_doc_id_count: u64 = 0,
    algebraic_vector_filter_exclude_doc_id_count: u64 = 0,
    algebraic_graph_traversal_attempt_count: u64 = 0,
    algebraic_graph_traversal_proven_count: u64 = 0,
    algebraic_graph_traversal_rejected_count: u64 = 0,
    algebraic_graph_traversal_fallback_count: u64 = 0,
    algebraic_graph_traversal_result_node_count: u64 = 0,
    graph_metric_status: []GraphMetricStatus = &.{},
    algebraic_observed_query_shape_count: u64 = 0,
    algebraic_recommendation_count: u64 = 0,
    algebraic_adaptive_candidate_count: u64 = 0,
    algebraic_adaptive_progress_count: u64 = 0,
    algebraic_adaptive_backfilling_count: u64 = 0,
    algebraic_adaptive_ready_count: u64 = 0,
    algebraic_adaptive_stale_count: u64 = 0,
    algebraic_adaptive_dematerialize_recommended_count: u64 = 0,
    algebraic_adaptive_decision_history_count: u64 = 0,
    algebraic_adaptive_policy_drift_count: u64 = 0,
    algebraic_last_observed_query_shape: ?[]const u8 = null,
    algebraic_last_recommended_materialization: ?[]const u8 = null,
    algebraic_top_candidate: ?AlgebraicCandidateStatus = null,
    algebraic_active_progress: ?AlgebraicProgressStatus = null,
    algebraic_candidates: []const AlgebraicCandidateStatus = &.{},
    algebraic_candidate_decision_history: []const AlgebraicCandidateDecisionStatus = &.{},
    algebraic_progress: []const AlgebraicProgressStatus = &.{},
};

/// Read-only physical layout of a full-text index snapshot. This is an
/// internal diagnostics/benchmark surface: callers must not use segment IDs or
/// positions as durable document identity.
pub const TextSegmentLayoutStats = struct {
    segment_id: u64,
    doc_count: u32,
    live_doc_count: u32,
    deleted_count: u32,
    bytes: u64,
    file_backed: bool,
};

pub const TextMergePolicyStats = struct {
    max_segments_per_tier: u32,
    max_merge_at_once: u32,
    max_segment_size: u64,
    floor_segment_size: u64,
    skew_weight: f64,
    size_weight: f64,
    delete_reclaim_weight: f64,
};

pub const TextIndexLayoutStats = struct {
    global_doc_count: u32,
    total_bytes: u64,
    segments: []TextSegmentLayoutStats,
    merge_policy: TextMergePolicyStats,
    merge_stats: TextMergeStats,

    pub fn deinit(self: *TextIndexLayoutStats, alloc: Allocator) void {
        if (self.segments.len > 0) alloc.free(self.segments);
        self.* = undefined;
    }
};

pub const TextKernelHit = struct {
    /// Stable, one-based native document ordinal. Benchmark adapters may
    /// normalize this to their declared external ordinal base.
    doc_ordinal: u32,
    score: f32,
};

pub const TextBM25Config = struct {
    k1: f32 = 1.2,
    b: f32 = 0.75,
};

pub const TextKernelSearchOptions = struct {
    limit: u32 = 10,
    bm25: TextBM25Config = .{},
    collect_diagnostics: bool = false,
};

pub const TextKernelDiagnostics = struct {
    segments_considered: u64 = 0,
    segments_searched: u64 = 0,
    segments_pruned: u64 = 0,
    postings_iterators_opened: u64 = 0,
    wand_next_in_score: u64 = 0,
    wand_next_in_advance: u64 = 0,
    wand_pivots_scored: u64 = 0,
    wand_pivots_advanced: u64 = 0,
    wand_chunks_skipped: u64 = 0,
    boolean_candidates_scored: u64 = 0,
    boolean_chunks_skipped: u64 = 0,
    phrase_candidates_verified: u64 = 0,
    phrase_position_records_decoded: u64 = 0,
    phrase_matches_scored: u64 = 0,
};

pub const TextKernelResult = struct {
    hits: []TextKernelHit,
    total_hits: u32,
    total_hits_relation: TotalHitsRelation,
    diagnostics: TextKernelDiagnostics = .{},

    pub fn deinit(self: *TextKernelResult, alloc: Allocator) void {
        if (self.hits.len > 0) alloc.free(self.hits);
        self.* = undefined;
    }
};

pub const AlgebraicMaterializationState = struct {
    index_name: []u8,
    recommendation: []u8,
    lifecycle: []u8,
    observation_count: u64 = 0,

    pub fn deinit(self: *AlgebraicMaterializationState, alloc: Allocator) void {
        alloc.free(self.index_name);
        alloc.free(self.recommendation);
        alloc.free(self.lifecycle);
        self.* = undefined;
    }
};

pub fn freeAlgebraicMaterializationStates(alloc: Allocator, states: []AlgebraicMaterializationState) void {
    for (states) |*state| state.deinit(alloc);
    if (states.len > 0) alloc.free(states);
}

pub const AlgebraicQueryObservation = struct {
    index_name: []u8,
    shape: []u8,
    count: u64 = 0,
    reason: []u8,
    recommendation: ?[]u8 = null,
    lifecycle: []u8,

    pub fn deinit(self: *AlgebraicQueryObservation, alloc: Allocator) void {
        alloc.free(self.index_name);
        alloc.free(self.shape);
        alloc.free(self.reason);
        if (self.recommendation) |value| alloc.free(value);
        alloc.free(self.lifecycle);
        self.* = undefined;
    }
};

pub fn freeAlgebraicQueryObservations(alloc: Allocator, observations: []AlgebraicQueryObservation) void {
    for (observations) |*observation| observation.deinit(alloc);
    if (observations.len > 0) alloc.free(observations);
}

pub const AlgebraicAdaptiveCandidate = struct {
    index_name: []u8,
    recommendation: []u8,
    materialization_id: []u8,
    lifecycle: []u8,
    observation_count: u64 = 0,
    estimated_scan_rows_saved: u64 = 0,
    estimated_write_cost: u64 = 0,
    estimated_doc_rows: u64 = 0,
    estimated_bucket_cardinality: u64 = 0,
    estimated_tensor_rows: u64 = 0,
    estimated_storage_bytes: u64 = 0,
    estimated_write_amplification: u64 = 0,
    score: i128 = 0,
    decision: []u8,
    idle_miss_count: u64 = 0,
    generation: u64 = 0,

    pub fn deinit(self: *AlgebraicAdaptiveCandidate, alloc: Allocator) void {
        alloc.free(self.index_name);
        alloc.free(self.recommendation);
        alloc.free(self.materialization_id);
        alloc.free(self.lifecycle);
        alloc.free(self.decision);
        self.* = undefined;
    }
};

pub fn freeAlgebraicAdaptiveCandidates(alloc: Allocator, candidates: []AlgebraicAdaptiveCandidate) void {
    for (candidates) |*candidate| candidate.deinit(alloc);
    if (candidates.len > 0) alloc.free(candidates);
}

pub const AlgebraicAdaptiveProgress = struct {
    index_name: []u8,
    recommendation: []u8,
    materialization_id: []u8,
    lifecycle: []u8,
    target_sequence: u64 = 0,
    applied_sequence: u64 = 0,
    rows_processed: u64 = 0,
    target_rows: u64 = 0,

    pub fn deinit(self: *AlgebraicAdaptiveProgress, alloc: Allocator) void {
        alloc.free(self.index_name);
        alloc.free(self.recommendation);
        alloc.free(self.materialization_id);
        alloc.free(self.lifecycle);
        self.* = undefined;
    }
};

pub fn freeAlgebraicAdaptiveProgress(alloc: Allocator, progress: []AlgebraicAdaptiveProgress) void {
    for (progress) |*item| item.deinit(alloc);
    if (progress.len > 0) alloc.free(progress);
}

pub const HbcPostingStats = struct {
    /// False only after a clean bounded sweep at the current mutation epoch.
    /// Defaults conservatively when a runtime observation is unavailable.
    refresh_pending: bool = true,
    scanned_nodes: u64 = 0,
    scanned_postings: u64 = 0,
    dirty_postings: u64 = 0,
    centroid_dirty_postings: u64 = 0,
    payload_dirty_postings: u64 = 0,
    max_centroid_version_lag: u64 = 0,
    max_payload_version_lag: u64 = 0,
    max_mutation_version: u64 = 0,
    skipped_missing: u64 = 0,
    maintenance_scanned_nodes: u64 = 0,
    maintenance_scanned_postings: u64 = 0,
    maintenance_dirty_postings: u64 = 0,
    maintenance_repaired_postings: u64 = 0,
    maintenance_centroid_refreshed: u64 = 0,
    maintenance_payload_refreshed: u64 = 0,
    maintenance_ancestor_refresh_roots: u64 = 0,
    maintenance_split_postings: u64 = 0,
    maintenance_merged_postings: u64 = 0,
    maintenance_boundary_reassigned_vectors: u64 = 0,
    lazy_centroid_deferrals: u64 = 0,
    lazy_payload_deferrals: u64 = 0,
    lazy_ancestor_deferrals: u64 = 0,
};

pub const HbcCacheKindStats = struct {
    used_bytes: u64 = 0,
    peak_bytes: u64 = 0,
    hits: u64 = 0,
    misses: u64 = 0,
    insertions: u64 = 0,
    replacements: u64 = 0,
    sampled_admissions: u64 = 0,
    admission_skips: u64 = 0,
    evictions: u64 = 0,
};

pub const HbcCacheStats = struct {
    total_bytes: u64 = 0,
    accounted_bytes: u64 = 0,
    pinned_bytes: u64 = 0,
    node: HbcCacheKindStats = .{},
    quantized: HbcCacheKindStats = .{},
    vector: HbcCacheKindStats = .{},
    metadata: HbcCacheKindStats = .{},
};

pub const DBMutexStats = struct {
    lock_calls: u64 = 0,
    contended_calls: u64 = 0,
    max_waiters: u64 = 0,
    spin_loops: u64 = 0,
    yield_loops: u64 = 0,
    sleep_loops: u64 = 0,
    wait_ns: u64 = 0,
    max_wait_ns: u64 = 0,
    hold_ns: u64 = 0,
    max_hold_ns: u64 = 0,
};

pub const AppliedSequenceStats = struct {
    note_calls: u64 = 0,
    forced_flush_calls: u64 = 0,
    skipped_flush_calls: u64 = 0,
    flush_calls: u64 = 0,
    flushed_indexes: u64 = 0,
    sync_ns: u64 = 0,
    posting_publish_ns: u64 = 0,
    projection_metadata_ns: u64 = 0,
    checkpoint_file_ns: u64 = 0,
    status_snapshot_ns: u64 = 0,
    save_ns: u64 = 0,
    flush_ns: u64 = 0,
    max_flush_ns: u64 = 0,
};

pub const DenseCatchUpStats = struct {
    pub const Phase = enum(u8) {
        idle = 0,
        replay = 1,
        bulk_finish = 2,
        bulk_split = 3,
        bulk_publish = 4,
        applied_sequence_flush = 5,
    };

    begin_calls: u64 = 0,
    finish_calls: u64 = 0,
    abort_calls: u64 = 0,
    active: bool = false,
    phase: Phase = .idle,
    current_sequence: u64 = 0,
    current_target_sequence: u64 = 0,
    current_scanned_entries: u64 = 0,
    current_applied_entries: u64 = 0,
    replay_scan_batches: u64 = 0,
    replay_hint_filter_skips: u64 = 0,
    progress_updates: u64 = 0,
    bulk_finish_windows: u64 = 0,
    bulk_finish_split_steps: u64 = 0,
    bulk_finish_deferred_leaf_splits: u64 = 0,
    bulk_finish_current_window: u64 = 0,
    bulk_finish_current_window_split_steps: u64 = 0,
    bulk_finish_current_window_ns: u64 = 0,
    bulk_finish_max_window_ns: u64 = 0,
    finish_ns: u64 = 0,
    max_finish_ns: u64 = 0,
    finalize_ns: u64 = 0,
    max_finalize_ns: u64 = 0,
    maintenance_calls: u64 = 0,
    maintenance_steps: u64 = 0,
    maintenance_ns: u64 = 0,
    max_maintenance_ns: u64 = 0,
    manifest_writes: u64 = 0,
    manifest_ns: u64 = 0,
    write_pressure_compactions: u64 = 0,
    write_pressure_ns: u64 = 0,
};

pub const StartupCatchUpPhase = enum(u8) {
    idle = 0,
    opening_db = 1,
    artifact_rebuild = 2,
    startup_catch_up = 3,
};

pub const StartupCatchUpStats = struct {
    active: bool = false,
    phase: StartupCatchUpPhase = .idle,
    wal_retention_known: bool = false,
    wal_retained_segments: u64 = 0,
    wal_retained_bytes: u64 = 0,
    wal_checkpoint_oldest_retained_segment: u64 = 0,
    wal_checkpoint_covered_through_segment: u64 = 0,
    wal_checkpoint_current_segment: u64 = 0,
    wal_checkpoint_lag_segments: u64 = 0,
    wal_replay_retained_segments: u64 = 0,
    wal_replay_retained_bytes: u64 = 0,
    wal_replay_current_segment: u64 = 0,
    configured_indexes: u32 = 0,
    configured_dense_indexes: u32 = 0,
    configured_sparse_indexes: u32 = 0,
    configured_full_text_indexes: u32 = 0,
    configured_graph_indexes: u32 = 0,
    opened_indexes: u32 = 0,
    db_open_ns: u64 = 0,
    load_indexes_ns: u64 = 0,
    lsm_open_stores: u64 = 0,
    lsm_open_completed: u64 = 0,
    lsm_open_failed: u64 = 0,
    lsm_open_total_ns: u64 = 0,
    lsm_open_initializing_storage_ns: u64 = 0,
    lsm_open_recovered_temp_cleanup_ns: u64 = 0,
    lsm_open_manifest_ns: u64 = 0,
    lsm_open_ensuring_dirs_ns: u64 = 0,
    lsm_open_wal_replay_ns: u64 = 0,
    lsm_open_mounting_runs_ns: u64 = 0,
    lsm_open_loaded_runs: u64 = 0,
    lsm_open_obsolete_paths: u64 = 0,
    lsm_open_mutable_entries_after_replay: u64 = 0,
    lsm_open_immutable_memtables_after_replay: u64 = 0,
    lsm_open_recovered_temp_files_deleted: u64 = 0,
    lsm_open_recovered_temp_bytes_deleted: u64 = 0,
    wal_replay_records: u64 = 0,
    wal_replay_entries: u64 = 0,
    wal_replay_bytes: u64 = 0,
    wal_replay_ns: u64 = 0,
    wal_replay_truncated_tail_bytes: u64 = 0,
};

pub const AsyncIndexingStats = struct {
    apply_mutex: DBMutexStats = .{},
    applied_sequence_mutex: DBMutexStats = .{},
    dense_finish_mutex: DBMutexStats = .{},
    applied_sequence: AppliedSequenceStats = .{},
    startup: StartupCatchUpStats = .{},
    dense_catch_up: DenseCatchUpStats = .{},
    dense_projection_finalizing: bool = false,
    bulk_coalescing: BulkCoalescingStats = .{},
    derived_workers: DerivedWorkerStats = .{},
};

pub const DerivedWorkerStats = struct {
    workers: u64 = 0,
    failed_workers: u64 = 0,
    workers_with_replay_debt: u64 = 0,
    workers_waiting_for_replay_input: u64 = 0,
    max_replay_lag_sequences: u64 = 0,
    recoverable_retries: u64 = 0,
    writer_locked_retries: u64 = 0,
    resource_budget_retries: u64 = 0,
    replay_document_not_visible_retries: u64 = 0,
    artifact_repair_required_retries: u64 = 0,
    not_found_retries: u64 = 0,
    /// Documents given up on by bounded replay-document-not-visible
    /// escalation, summed across every index (see
    /// ResourceManager.replayDocumentNotVisibleSkippedTotalAll).
    replay_document_not_visible_skipped_total: u64 = 0,
};

pub const BulkCoalescingStats = struct {
    active_session: bool = false,
    staged_keys: u64 = 0,
    stage_batches: u64 = 0,
    stage_writes: u64 = 0,
    stage_deletes: u64 = 0,
    stage_transforms: u64 = 0,
    flush_calls: u64 = 0,
    flushed_keys: u64 = 0,
};

pub fn accumulateDbMutexStats(dst: *DBMutexStats, src: DBMutexStats) void {
    dst.lock_calls += src.lock_calls;
    dst.contended_calls += src.contended_calls;
    dst.max_waiters = @max(dst.max_waiters, src.max_waiters);
    dst.spin_loops += src.spin_loops;
    dst.yield_loops += src.yield_loops;
    dst.sleep_loops += src.sleep_loops;
    dst.wait_ns += src.wait_ns;
    dst.max_wait_ns = @max(dst.max_wait_ns, src.max_wait_ns);
    dst.hold_ns += src.hold_ns;
    dst.max_hold_ns = @max(dst.max_hold_ns, src.max_hold_ns);
}

pub fn accumulateAppliedSequenceStats(dst: *AppliedSequenceStats, src: AppliedSequenceStats) void {
    dst.note_calls += src.note_calls;
    dst.forced_flush_calls += src.forced_flush_calls;
    dst.skipped_flush_calls += src.skipped_flush_calls;
    dst.flush_calls += src.flush_calls;
    dst.flushed_indexes += src.flushed_indexes;
    dst.sync_ns += src.sync_ns;
    dst.posting_publish_ns += src.posting_publish_ns;
    dst.projection_metadata_ns += src.projection_metadata_ns;
    dst.checkpoint_file_ns += src.checkpoint_file_ns;
    dst.status_snapshot_ns += src.status_snapshot_ns;
    dst.save_ns += src.save_ns;
    dst.flush_ns += src.flush_ns;
    dst.max_flush_ns = @max(dst.max_flush_ns, src.max_flush_ns);
}

pub fn accumulateDenseCatchUpStats(dst: *DenseCatchUpStats, src: DenseCatchUpStats) void {
    dst.begin_calls += src.begin_calls;
    dst.finish_calls += src.finish_calls;
    dst.abort_calls += src.abort_calls;
    dst.active = dst.active or src.active;
    if (@backingInt(src.phase) > @backingInt(dst.phase)) dst.phase = src.phase;
    dst.current_sequence = @max(dst.current_sequence, src.current_sequence);
    dst.current_target_sequence = @max(dst.current_target_sequence, src.current_target_sequence);
    dst.current_scanned_entries += src.current_scanned_entries;
    dst.current_applied_entries += src.current_applied_entries;
    dst.replay_scan_batches += src.replay_scan_batches;
    dst.replay_hint_filter_skips += src.replay_hint_filter_skips;
    dst.progress_updates += src.progress_updates;
    dst.bulk_finish_windows += src.bulk_finish_windows;
    dst.bulk_finish_split_steps += src.bulk_finish_split_steps;
    dst.bulk_finish_deferred_leaf_splits = @max(dst.bulk_finish_deferred_leaf_splits, src.bulk_finish_deferred_leaf_splits);
    dst.bulk_finish_current_window = @max(dst.bulk_finish_current_window, src.bulk_finish_current_window);
    dst.bulk_finish_current_window_split_steps = @max(dst.bulk_finish_current_window_split_steps, src.bulk_finish_current_window_split_steps);
    dst.bulk_finish_current_window_ns = @max(dst.bulk_finish_current_window_ns, src.bulk_finish_current_window_ns);
    dst.bulk_finish_max_window_ns = @max(dst.bulk_finish_max_window_ns, src.bulk_finish_max_window_ns);
    dst.finish_ns += src.finish_ns;
    dst.max_finish_ns = @max(dst.max_finish_ns, src.max_finish_ns);
    dst.finalize_ns += src.finalize_ns;
    dst.max_finalize_ns = @max(dst.max_finalize_ns, src.max_finalize_ns);
    dst.maintenance_calls += src.maintenance_calls;
    dst.maintenance_steps += src.maintenance_steps;
    dst.maintenance_ns += src.maintenance_ns;
    dst.max_maintenance_ns = @max(dst.max_maintenance_ns, src.max_maintenance_ns);
    dst.manifest_writes += src.manifest_writes;
    dst.manifest_ns += src.manifest_ns;
    dst.write_pressure_compactions += src.write_pressure_compactions;
    dst.write_pressure_ns += src.write_pressure_ns;
}

pub fn accumulateStartupCatchUpStats(dst: *StartupCatchUpStats, src: StartupCatchUpStats) void {
    dst.active = dst.active or src.active;
    if (@backingInt(src.phase) > @backingInt(dst.phase)) dst.phase = src.phase;
    dst.wal_retention_known = dst.wal_retention_known or src.wal_retention_known;
    dst.wal_retained_segments += src.wal_retained_segments;
    dst.wal_retained_bytes += src.wal_retained_bytes;
    dst.wal_checkpoint_oldest_retained_segment = minNonZeroU64(dst.wal_checkpoint_oldest_retained_segment, src.wal_checkpoint_oldest_retained_segment);
    dst.wal_checkpoint_covered_through_segment = @max(dst.wal_checkpoint_covered_through_segment, src.wal_checkpoint_covered_through_segment);
    dst.wal_checkpoint_current_segment = @max(dst.wal_checkpoint_current_segment, src.wal_checkpoint_current_segment);
    dst.wal_checkpoint_lag_segments += src.wal_checkpoint_lag_segments;
    dst.wal_replay_retained_segments += src.wal_replay_retained_segments;
    dst.wal_replay_retained_bytes += src.wal_replay_retained_bytes;
    dst.wal_replay_current_segment = @max(dst.wal_replay_current_segment, src.wal_replay_current_segment);
    dst.configured_indexes = @max(dst.configured_indexes, src.configured_indexes);
    dst.configured_dense_indexes = @max(dst.configured_dense_indexes, src.configured_dense_indexes);
    dst.configured_sparse_indexes = @max(dst.configured_sparse_indexes, src.configured_sparse_indexes);
    dst.configured_full_text_indexes = @max(dst.configured_full_text_indexes, src.configured_full_text_indexes);
    dst.configured_graph_indexes = @max(dst.configured_graph_indexes, src.configured_graph_indexes);
    dst.opened_indexes = @max(dst.opened_indexes, src.opened_indexes);
    dst.db_open_ns = @max(dst.db_open_ns, src.db_open_ns);
    dst.load_indexes_ns = @max(dst.load_indexes_ns, src.load_indexes_ns);
    dst.lsm_open_stores += src.lsm_open_stores;
    dst.lsm_open_completed += src.lsm_open_completed;
    dst.lsm_open_failed += src.lsm_open_failed;
    dst.lsm_open_total_ns += src.lsm_open_total_ns;
    dst.lsm_open_initializing_storage_ns += src.lsm_open_initializing_storage_ns;
    dst.lsm_open_recovered_temp_cleanup_ns += src.lsm_open_recovered_temp_cleanup_ns;
    dst.lsm_open_manifest_ns += src.lsm_open_manifest_ns;
    dst.lsm_open_ensuring_dirs_ns += src.lsm_open_ensuring_dirs_ns;
    dst.lsm_open_wal_replay_ns += src.lsm_open_wal_replay_ns;
    dst.lsm_open_mounting_runs_ns += src.lsm_open_mounting_runs_ns;
    dst.lsm_open_loaded_runs += src.lsm_open_loaded_runs;
    dst.lsm_open_obsolete_paths += src.lsm_open_obsolete_paths;
    dst.lsm_open_mutable_entries_after_replay += src.lsm_open_mutable_entries_after_replay;
    dst.lsm_open_immutable_memtables_after_replay += src.lsm_open_immutable_memtables_after_replay;
    dst.lsm_open_recovered_temp_files_deleted += src.lsm_open_recovered_temp_files_deleted;
    dst.lsm_open_recovered_temp_bytes_deleted += src.lsm_open_recovered_temp_bytes_deleted;
    dst.wal_replay_records += src.wal_replay_records;
    dst.wal_replay_entries += src.wal_replay_entries;
    dst.wal_replay_bytes += src.wal_replay_bytes;
    dst.wal_replay_ns += src.wal_replay_ns;
    dst.wal_replay_truncated_tail_bytes += src.wal_replay_truncated_tail_bytes;
}

fn minNonZeroU64(lhs: u64, rhs: u64) u64 {
    if (lhs == 0) return rhs;
    if (rhs == 0) return lhs;
    return @min(lhs, rhs);
}

pub fn accumulateAsyncIndexingStats(dst: *AsyncIndexingStats, src: AsyncIndexingStats) void {
    accumulateDbMutexStats(&dst.apply_mutex, src.apply_mutex);
    accumulateDbMutexStats(&dst.applied_sequence_mutex, src.applied_sequence_mutex);
    accumulateDbMutexStats(&dst.dense_finish_mutex, src.dense_finish_mutex);
    accumulateAppliedSequenceStats(&dst.applied_sequence, src.applied_sequence);
    accumulateStartupCatchUpStats(&dst.startup, src.startup);
    accumulateDenseCatchUpStats(&dst.dense_catch_up, src.dense_catch_up);
    dst.dense_projection_finalizing = dst.dense_projection_finalizing or src.dense_projection_finalizing;
    dst.bulk_coalescing.active_session = dst.bulk_coalescing.active_session or src.bulk_coalescing.active_session;
    dst.bulk_coalescing.staged_keys = @max(dst.bulk_coalescing.staged_keys, src.bulk_coalescing.staged_keys);
    dst.bulk_coalescing.stage_batches += src.bulk_coalescing.stage_batches;
    dst.bulk_coalescing.stage_writes += src.bulk_coalescing.stage_writes;
    dst.bulk_coalescing.stage_deletes += src.bulk_coalescing.stage_deletes;
    dst.bulk_coalescing.stage_transforms += src.bulk_coalescing.stage_transforms;
    dst.bulk_coalescing.flush_calls += src.bulk_coalescing.flush_calls;
    dst.bulk_coalescing.flushed_keys += src.bulk_coalescing.flushed_keys;
    dst.derived_workers.workers += src.derived_workers.workers;
    dst.derived_workers.workers_with_replay_debt += src.derived_workers.workers_with_replay_debt;
    dst.derived_workers.max_replay_lag_sequences = @max(dst.derived_workers.max_replay_lag_sequences, src.derived_workers.max_replay_lag_sequences);
    dst.derived_workers.failed_workers += src.derived_workers.failed_workers;
    dst.derived_workers.workers_waiting_for_replay_input += src.derived_workers.workers_waiting_for_replay_input;
    dst.derived_workers.recoverable_retries += src.derived_workers.recoverable_retries;
    dst.derived_workers.writer_locked_retries += src.derived_workers.writer_locked_retries;
    dst.derived_workers.resource_budget_retries += src.derived_workers.resource_budget_retries;
    dst.derived_workers.replay_document_not_visible_retries += src.derived_workers.replay_document_not_visible_retries;
    dst.derived_workers.artifact_repair_required_retries += src.derived_workers.artifact_repair_required_retries;
    dst.derived_workers.not_found_retries += src.derived_workers.not_found_retries;
    dst.derived_workers.replay_document_not_visible_skipped_total += src.derived_workers.replay_document_not_visible_skipped_total;
}

pub fn freeResolverReplayDiagnostics(alloc: Allocator, stats: ResolverReplayDiagnostics) void {
    for (stats.resolvers) |resolver| resolver.deinit(alloc);
    if (stats.resolvers.len > 0) alloc.free(stats.resolvers);
}

pub fn freeDBIndexStatsItem(alloc: Allocator, item: DBIndexStats) void {
    freeGraphMetricStatuses(alloc, item.graph_metric_status);
    alloc.free(item.name);
    for (item.source_replay) |source| alloc.free(source.artifact_name);
    if (item.source_replay.len > 0) alloc.free(item.source_replay);
    if (item.load_error) |value| alloc.free(value);
    if (item.index_repair_last_error) |value| alloc.free(value);
    if (item.algebraic_last_error_doc_key) |value| alloc.free(value);
    if (item.algebraic_last_error_reason) |value| alloc.free(value);
    if (item.algebraic_capability_fingerprint) |value| alloc.free(value);
    if (item.algebraic_capability_lifecycle_status) |value| alloc.free(value);
    if (item.algebraic_planner_last_decision) |value| alloc.free(value);
    if (item.algebraic_planner_last_fallback_reason) |value| alloc.free(value);
    if (item.algebraic_planner_lifecycle_blocking_reason) |value| alloc.free(value);
    if (item.algebraic_last_observed_query_shape) |value| alloc.free(value);
    if (item.algebraic_last_recommended_materialization) |value| alloc.free(value);
    if (item.algebraic_top_candidate) |candidate| {
        alloc.free(candidate.recommendation);
        alloc.free(candidate.materialization_id);
        alloc.free(candidate.lifecycle);
        alloc.free(candidate.decision);
    }
    if (item.algebraic_active_progress) |progress| {
        alloc.free(progress.recommendation);
        alloc.free(progress.materialization_id);
        alloc.free(progress.lifecycle);
    }
    for (item.algebraic_candidates) |candidate| {
        alloc.free(candidate.recommendation);
        alloc.free(candidate.materialization_id);
        alloc.free(candidate.lifecycle);
        alloc.free(candidate.decision);
    }
    if (item.algebraic_candidates.len > 0) alloc.free(item.algebraic_candidates);
    for (item.algebraic_candidate_decision_history) |entry| {
        alloc.free(entry.recommendation);
        alloc.free(entry.materialization_id);
        alloc.free(entry.lifecycle);
        alloc.free(entry.previous_decision);
        alloc.free(entry.decision);
    }
    if (item.algebraic_candidate_decision_history.len > 0) alloc.free(item.algebraic_candidate_decision_history);
    for (item.algebraic_progress) |progress| {
        alloc.free(progress.recommendation);
        alloc.free(progress.materialization_id);
        alloc.free(progress.lifecycle);
    }
    if (item.algebraic_progress.len > 0) alloc.free(item.algebraic_progress);
}

pub fn freeDBStats(alloc: Allocator, stats: DBStats) void {
    freeResolverReplayDiagnostics(alloc, stats.resolver_replay);
    for (stats.indexes) |item| freeDBIndexStatsItem(alloc, item);
    if (stats.indexes.len > 0) alloc.free(stats.indexes);
}

pub const NativePublicationResult = struct {
    published: usize = 0,
    /// No attempt was made because another owner holds an admission lane.
    /// This is neither completed work nor evidence of zero progress.
    busy: bool = false,
    deferred: bool = false,
};
test "graph metric index stats cleanup owns nested status payloads" {
    const alloc = std.testing.allocator;
    var item: DBIndexStats = .{ .name = try alloc.dupe(u8, "graph_idx"), .kind = .graph };
    defer freeDBIndexStatsItem(alloc, item);
    const statuses = blk: {
        const owned = try alloc.alloc(GraphMetricStatus, 1);
        errdefer alloc.free(owned);
        owned[0] = .{ .name = try alloc.dupe(u8, "pagerank") };
        break :blk owned;
    };
    item.graph_metric_status = statuses;
    statuses[0].build_worker_id = try alloc.dupe(u8, "worker");
    statuses[0].build_cursor = try alloc.dupe(u8, "cursor");
    statuses[0].last_error = try alloc.dupe(u8, "diagnostic");
    statuses[0].build_pages = try alloc.alloc(GraphMetricBuildPageStatus, 1);
    statuses[0].build_pages[0] = .{};
    statuses[0].build_pages[0].cursor = try alloc.dupe(u8, "page-cursor");
}

/// Exact durable identity affected by a source-target advance. Names are
/// borrowed for the synchronous callback. An empty slice with
/// `target_scope_known = false` means the producer could not prove scope and
/// consumers must conservatively fence the whole group.
pub const IndexTargetVisibility = struct {
    pub const ServingSetEffect = enum {
        /// This commit may add or replace members, but cannot remove a
        /// previously searchable member from this exact incarnation.
        additive_only,
        /// This commit contains a delete, overwrite, or another mutation
        /// whose authoritative projection may have lower cardinality.
        may_reduce,
    };

    index_name: []const u8,
    kind: IndexKind,
    incarnation: u64,
    config_hash: u64,
    serving_set_effect: ServingSetEffect = .may_reduce,
};

/// Revision-bound scalar replacement changes the effect language even
/// though it uses the existing batch envelope. A catalog with the new floor
/// must pass the same all-member barrier before any opaque upload can use it.
pub fn requiresScalarWindowRetirementProtocol(req: BatchRequest) bool {
    if (req.artifact_publication) |publication| if (publication.execution_identity != null and publication.mutations.len > 1) return true;
    return requiresCatalogEffectProtocol(req, @import("artifact_inventory.zig").scalar_window_retirement_protocol);
}

/// Transferred audience keys retain their original semantics, including
/// publications staged before the receiver installed its current catalog.
pub fn carriesStatementAudiencePage(req: BatchRequest) bool {
    if (req.merge_page) |page| {
        for (page.context_audience_keys) |key| if (statementAudienceKey(key) catch true) return true;
    }
    if (req.restore_staging) |command| switch (command) {
        .import_page, .rewrite_page => |page| {
            for (page.artifacts) |record| {
                if (statementAudienceKey(record.key) catch true) return true;
                // A separate, later lineage page may carry the only copy
                // of a downstream artifact's inherited selector in this batch.
                if (page.artifact_lineage_page and (statementLineageReader(record.value) catch true)) return true;
            }
        },
        else => {},
    };
    return false;
}

pub const statementAudienceKey = @import("enrichment/context_dependency_store.zig").statementAudienceKey;
const statementAudienceIdentity = @import("enrichment/context_dependency_store.zig").statementAudienceIdentity;

/// Inspect only the inherited identities. Scanning avoids copying an entire
/// archived manifest into the protocol probe, and a document key or a recipe
/// containing "statement:" does not change the reader floor. The encoder
/// emits unescaped field names and IDs. Ambiguous input requires the newer
/// reader, which still has to validate the full manifest before apply.
fn statementLineageReader(value: []const u8) !bool {
    var scratch: [512]u8 = undefined;
    var fixed = std.heap.FixedBufferAllocator.init(&scratch);
    var scanner = std.json.Scanner.initCompleteInput(fixed.allocator(), value);
    defer scanner.deinit();
    if (try scanner.next() != .object_begin) return true;
    var seen = false;
    while (true) {
        const field = try scanner.next();
        if (field == .object_end) return try scanner.next() != .end_of_document;
        if (field != .string) return true;
        if (!std.mem.eql(u8, field.string, "inherited_source_table_ids")) {
            try scanner.skipValue();
            continue;
        }
        if (seen or try scanner.next() != .array_begin) return true;
        seen = true;
        while (true) {
            const id = try scanner.next();
            if (id == .array_end) break;
            if (id != .string or statementAudienceIdentity(id.string)) return true;
        }
    }
}

pub fn requiresOrderedRepairReader(req: BatchRequest) bool {
    if (req.artifact_publication) |command| if (command.requiresRepairReader()) return true;
    if (req.artifact_publication_transport) |upload| if (upload.repair_reader) return true;
    return requiresCatalogEffectProtocol(req, @import("artifact_inventory.zig").ordered_repair_protocol);
}

pub fn requiresModelRotationReader(req: BatchRequest) bool {
    if (req.artifact_publication) |command| if (command.requiresModelReader()) return true;
    if (req.artifact_publication_transport) |upload| if (upload.model_reader) return true;
    return requiresCatalogEffectProtocol(req, @import("artifact_inventory.zig").model_rotation_protocol);
}

pub fn requiresCatalogEffectProtocol(req: BatchRequest, floor: u16) bool {
    if (req.merge_page) |page| if (page.source.artifact_catalog) |catalog| if (catalog.effect_protocol >= floor) return true;
    return installsCatalogEffectProtocol(req, floor);
}

/// Probe every applying peer when installing the catalog, including
/// receiver accept and begin-copy. A merge page can only use the exact
/// source already committed in its checkpoint. Keep its decoder floor
/// for journal consumers without repeating network probes per page.
pub fn installsCatalogEffectProtocol(req: BatchRequest, floor: u16) bool {
    if (req.artifact_catalog) |catalog| if (catalog.binding.effect_protocol >= floor) return true;
    if (req.online_source) |source| if (source == .admit) {
        if (source.admit.artifact_catalog) |catalog| if (catalog.effect_protocol >= floor) return true;
    };
    if (req.merge_checkpoint) |checkpoint| if (checkpoint.page_source) |source| if (source.artifact_catalog) |catalog| if (catalog.effect_protocol >= floor) return true;
    return false;
}

/// New dense envelopes use formerly reserved bits. Gate the complete transport
/// before proposal, including fragmented uploads whose header is not visible.
/// Legacy commands retain their original minimum and remain replayable.
pub fn requiresDenseArtifactFlagsProtocol(req: BatchRequest) bool {
    const floor = @import("artifact_inventory.zig").dense_artifact_flags_protocol;
    if (req.artifact_catalog) |catalog| if (catalog.binding.effect_protocol >= floor) return true;
    if (req.group_source) |group| if (group.action == .activate_catalog) return true;
    if (req.online_source) |source| if (source == .admit) {
        if (source.admit.artifact_catalog) |catalog| if (catalog.effect_protocol >= floor) return true;
    };
    if (req.merge_checkpoint) |checkpoint| if (checkpoint.page_source) |source| if (source.artifact_catalog) |catalog| if (catalog.effect_protocol >= floor) return true;
    if (req.leann_record != null) return true; // apply may emit an int8 stub
    if (req.artifact_publication_transport) |transport| switch (transport.action) {
        .begin, .chunk, .finalize => return true,
        .prune, .abandon, .discard => {},
    };
    for (req.writes) |write| if (hasDenseArtifactFlags(write.value)) return true;
    for (req.merge_artifacts) |write| if (hasDenseArtifactFlags(write.value)) return true;
    if (req.artifact_publication) |command| for (command.mutations) |mutation| {
        if (mutation.value) |value| if (hasDenseArtifactFlags(value)) return true;
    };
    if (req.merge_page) |page| {
        if (page.source.artifact_catalog) |catalog| if (catalog.effect_protocol >= floor) return true;
        for (page.artifact_effects) |effect| if (effect.value) |value| if (hasDenseArtifactFlags(value)) return true;
        if (page.chunk) |chunk| if (chunk.payload == .artifact and @import("../internal_keys.zig").isEmbeddingArtifactKey(chunk.row_key)) return true;
    }
    return false;
}

fn hasDenseArtifactFlags(value: []const u8) bool {
    const codec = @import("enrichment/artifact_codec.zig");
    const header = codec.decodeHeaderPrefix(value) catch return false;
    return header.kind == .dense_embedding and (header.flags.text_input or header.flags.int8_payload);
}

test "leann dense artifact flags require a distinct all-replica protocol floor" {
    const a = std.testing.allocator;
    const codec = @import("enrichment/artifact_codec.zig");
    const old = try codec.encodeDenseEmbeddingAlloc(a, 7, &.{ 1, 2 });
    defer a.free(old);
    const text = try codec.encodeProducedDenseEmbeddingAlloc(a, 7, true, &.{ 1, 2 });
    defer a.free(text);
    const media = try codec.encodeInt8ElidedDenseEmbeddingAlloc(a, try codec.decodeHeader(old), &.{ 1, 2 }, 9);
    defer a.free(media);
    try std.testing.expect(!requiresDenseArtifactFlagsProtocol(.{ .writes = &.{.{ .key = "vector", .value = old }} }));
    for ([_][]const u8{ text, media }) |value| try std.testing.expect(requiresDenseArtifactFlagsProtocol(.{ .writes = &.{.{ .key = "vector", .value = value }} }));
    // Partial/base64 upload bytes cannot be reliably identified as an envelope.
    try std.testing.expect(requiresDenseArtifactFlagsProtocol(.{ .artifact_publication_transport = .{ .action = .chunk } }));
    try std.testing.expect(requiresDenseArtifactFlagsProtocol(.{ .leann_record = .{ .index_name = "idx", .record = "r" } }));
    // Model a legacy validator: new bits were all reserved on old replicas.
    try std.testing.expect((text[11] & 0xe0) != 0);
    try std.testing.expect((old[11] & 0xe0) == 0);
}

/// New relationship keys and durable endpoint retirements require peers that
/// understand their complete identities before any primary rows are applied.
pub fn requiresGraphRelationshipProtocol(req: BatchRequest) bool {
    const keys = @import("../internal_keys.zig");
    // Document writes can embed relationship IDs or derive graph effects from
    // the local catalog. Gate their complete apply contract before extraction.
    // Deletes generate exact retirements during apply even when the input
    // contains only legacy tuples or document keys. Classify those effects
    // before proposal; inspecting only already-materialized rows is too late.
    if (req.writes.len != 0 or req.graph_endpoint_cleanup or req.deletes.len != 0 or req.graph_deletes.len != 0 or req.transforms.len != 0 or req.merge_page != null) return true;
    if (req.transaction) |control| {
        if (control == .resolve and control.resolve.status == .committed) return true;
        // Field-derived inline edges depend on the local graph catalog, so
        // even ordinary document values can acquire durable endpoint guards.
        if (control == .prepare and req.writes.len != 0) return true;
    }
    for (req.graph_writes) |write| if (write.edge_id.len != 0 or write.owner_document.len != 0) return true;
    for (req.graph_deletes) |delete| if (delete.edge_id.len != 0 or delete.owner_document.len != 0) return true;
    for (req.merge_artifacts) |row| if (keys.isGraphRetirementKey(row.key) or keys.graphArtifactHasRelationshipId(row.key)) return true;
    for (req.writes) |row| if (keys.isGraphRetirementKey(row.key) or keys.graphArtifactHasRelationshipId(row.key)) return true;
    return false;
}

/// Shared binary-safe planner response and ordered maintenance request.
/// Missing afterimages decode as an empty page for historical planners.
pub const GraphEndpointCleanupStatus = struct {
    dag_activation_pending: bool = false,
    pending: bool = false,
    guards: []const @import("../graph_cleanup_contract.zig").Guard = &.{},
    graph_deletes: []const GraphEdgeDelete = &.{},
    deletes: []const []const u8 = &.{},
    merge_artifacts: []const BatchWrite = &.{},

    pub fn request(self: @This()) BatchRequest {
        return .{
            .graph_endpoint_cleanup = true,
            .graph_endpoint_cleanup_planned = true,
            .graph_endpoint_cleanup_guards = self.guards,
            .graph_deletes = self.graph_deletes,
            .deletes = self.deletes,
            .merge_artifacts = self.merge_artifacts,
            .sync_level = .write,
        };
    }
};

pub const LeannRecordCommand = struct {
    index_name: []const u8,
    record: []const u8,
};

/// Leader's planned LEANN records, returned by the `leann_plan` topology
/// lookup. The caller proposes each proposal's records in order as
/// `leann_record` commands.
pub const LeannPlanStatus = struct {
    proposals: []const Proposal = &.{},

    pub const Proposal = struct {
        index_name: []const u8,
        records_base64: []const []const u8,
    };
};

/// Upper bound for one record: writes plus an inline generation.
pub const leann_record_max_bytes: usize = 8 << 20;

pub fn validateRowPolicyPublicationRequest(req: BatchRequest) !void {
    const publication = req.row_policy_publication orelse {
        if (req.row_policy_install_bundle.len != 0) return error.InvalidBatchRequest;
        return;
    };
    if (publication.table_id == 0 or publication.expected_generation == 0 or
        publication.expected_catalog_epoch == 0 or publication.owner_group_id == 0 or
        req.row_policy_install_bundle.len == 0 or
        req.row_policy_install_bundle.len > @import("../../system_catalog/policies.zig").max_install_snapshot_bytes)
        return error.InvalidBatchRequest;
    // Isolated control commands must round-trip before entering Raft. Compare
    // every other field with its semantic default, including future fields;
    // accepting an encoder-only field could otherwise poison committed apply.
    const defaults: BatchRequest = .{};
    inline for (comptime std.meta.fieldNames(BatchRequest)) |name| {
        if (comptime std.mem.eql(u8, name, "row_policy_publication") or std.mem.eql(u8, name, "row_policy_install_bundle")) continue;
        const value = @field(req, name);
        const info = @typeInfo(@TypeOf(value));
        if (comptime info == .pointer and info.pointer.size == .slice) {
            if (comptime @field(defaults, name).len != 0) @compileError("review nonempty row-policy control default: " ++ name);
            if (value.len != 0) return error.InvalidBatchRequest;
        } else if (!@import("../control_field_defaults.zig").isolatedFieldMatchesDefault(name, value, @field(defaults, name))) return error.InvalidBatchRequest;
    }
}

/// A context-dependency command is standalone, like a LEANN record.
pub fn validateContextDependencyCommand(req: BatchRequest) !void {
    const command = req.context_dependency orelse return;
    command.validate() catch return error.InvalidBatchRequest;
    const defaults = BatchRequest{};
    inline for (@typeInfo(BatchRequest).@"struct".field_names, @typeInfo(BatchRequest).@"struct".field_types) |field_name, field_type| {
        if (comptime std.mem.eql(u8, field_name, "document_version_scheme")) continue;
        if (comptime !std.mem.eql(u8, field_name, "context_dependency") and !std.mem.eql(u8, field_name, "timestamp_ns") and !std.mem.eql(u8, field_name, "sync_level")) {
            const value = @field(req, field_name);
            if (comptime @typeInfo(field_type) == .pointer and @typeInfo(field_type).pointer.size == .slice) {
                if (value.len != 0) return error.InvalidBatchRequest;
            } else if (!std.meta.eql(value, @field(defaults, field_name))) return error.InvalidBatchRequest;
        }
    }
}

pub const validateResolverReviewCommand = @import("resolver_review.zig").validateRequest;

/// A LEANN record is a standalone private command: it carries no other
/// effect, so replicas never apply part of a batch.
pub fn validateLeannRecordCommand(req: BatchRequest) !void {
    const command = req.leann_record orelse return;
    if (command.index_name.len == 0 or command.index_name.len > 1024) return error.InvalidBatchRequest;
    if (command.record.len == 0 or command.record.len > leann_record_max_bytes) return error.InvalidBatchRequest;
    const defaults = BatchRequest{};
    inline for (@typeInfo(BatchRequest).@"struct".field_names, @typeInfo(BatchRequest).@"struct".field_types) |field_name, field_type| {
        if (comptime std.mem.eql(u8, field_name, "document_version_scheme")) continue;
        if (comptime !std.mem.eql(u8, field_name, "leann_record") and !std.mem.eql(u8, field_name, "timestamp_ns") and !std.mem.eql(u8, field_name, "sync_level")) {
            const value = @field(req, field_name);
            if (comptime @typeInfo(field_type) == .pointer and @typeInfo(field_type).pointer.size == .slice) {
                if (value.len != 0) return error.InvalidBatchRequest;
            } else if (!@import("../control_field_defaults.zig").isolatedFieldMatchesDefault(field_name, value, @field(defaults, field_name))) return error.InvalidBatchRequest;
        }
    }
}

test "leann record command must stand alone" {
    try validateLeannRecordCommand(.{ .leann_record = .{ .index_name = "idx", .record = "r" }, .sync_level = .write });
    try validateLeannRecordCommand(.{ .leann_record = .{ .index_name = "idx", .record = "r" }, .document_version_scheme = .legacy });
    // Version tags have no document effect on this standalone control.
    try validateLeannRecordCommand(.{ .leann_record = .{ .index_name = "idx", .record = "r" }, .document_version_scheme = .revision_v1 });
    try std.testing.expectError(error.InvalidBatchRequest, validateLeannRecordCommand(.{ .leann_record = .{ .index_name = "", .record = "r" } }));
    try std.testing.expectError(error.InvalidBatchRequest, validateLeannRecordCommand(.{ .leann_record = .{ .index_name = "idx", .record = "" } }));
    try std.testing.expectError(error.InvalidBatchRequest, validateLeannRecordCommand(.{ .leann_record = .{ .index_name = "idx", .record = "r" }, .deletes = &.{"doc"} }));
    try std.testing.expectError(error.InvalidBatchRequest, validateLeannRecordCommand(.{ .leann_record = .{ .index_name = "idx", .record = "r" }, .activate_range_tracking = true }));
}

/// Cleanup is a private, effect-bearing command, never a flag that can be
/// attached to a public mutation or a lifecycle control.
pub fn validateGraphEndpointCleanupCommand(req: BatchRequest) !void {
    for (req.graph_writes) |write| try @import("../../graph/mutation_identity.zig").validate(write.edge_id, write.owner_document, write.owner);
    for (req.graph_deletes) |delete| try @import("../../graph/mutation_identity.zig").validate(delete.edge_id, delete.owner_document, delete.owner);
    if (!req.graph_endpoint_cleanup) {
        if (req.graph_endpoint_cleanup_planned or req.graph_endpoint_cleanup_guards.len != 0) return error.InvalidBatchRequest;
        return;
    }
    if (req.graph_endpoint_cleanup_planned) try validatePlannedGraphEndpointCleanup(req);
    const defaults = BatchRequest{};
    inline for (@typeInfo(BatchRequest).@"struct".field_names, @typeInfo(BatchRequest).@"struct".field_types) |field_name, field_type| {
        if (comptime std.mem.eql(u8, field_name, "document_version_scheme")) continue;
        if (comptime !std.mem.eql(u8, field_name, "graph_endpoint_cleanup") and !std.mem.eql(u8, field_name, "graph_endpoint_cleanup_planned") and !std.mem.eql(u8, field_name, "timestamp_ns") and !std.mem.eql(u8, field_name, "sync_level")) {
            if (comptime std.mem.eql(u8, field_name, "deletes") or std.mem.eql(u8, field_name, "graph_deletes") or std.mem.eql(u8, field_name, "graph_endpoint_cleanup_guards") or std.mem.eql(u8, field_name, "merge_artifacts")) {
                if (!req.graph_endpoint_cleanup_planned and @field(req, field_name).len != 0) return error.InvalidBatchRequest;
            } else {
                const value = @field(req, field_name);
                if (comptime @typeInfo(field_type) == .pointer and @typeInfo(field_type).pointer.size == .slice) {
                    if (value.len != 0) return error.InvalidBatchRequest;
                } else if (!@import("../control_field_defaults.zig").isolatedFieldMatchesDefault(field_name, value, @field(defaults, field_name))) return error.InvalidBatchRequest;
            }
        }
    }
}

/// Planned pages can only remove inline edges and this maintenance queue.
/// In particular, the constraint exemption never admits a document deletion.
fn validatePlannedGraphEndpointCleanup(req: BatchRequest) !void {
    const keys = @import("../internal_keys.zig");
    const contract = @import("../graph_cleanup_contract.zig");
    if (req.graph_deletes.len + req.deletes.len + req.merge_artifacts.len > 256 or req.graph_endpoint_cleanup_guards.len > 256) return error.InvalidBatchRequest;
    var arena = std.heap.ArenaAllocator.init(std.heap.page_allocator);
    defer arena.deinit();
    const alloc = arena.allocator();
    for (req.graph_endpoint_cleanup_guards, 0..) |guard, i| {
        if (guard.kind == .owner_replay and guard.generation == 0) return error.InvalidBatchRequest;
        for (req.graph_endpoint_cleanup_guards[0..i]) |prior| if (guard.kind == prior.kind and std.mem.eql(u8, guard.endpoint, prior.endpoint)) return error.InvalidBatchRequest;
    }
    for (req.deletes) |key| {
        var covered = false;
        for (req.graph_endpoint_cleanup_guards) |guard| {
            covered = if (guard.kind == .endpoint) contract.matchesKey(key, guard.endpoint) else contract.matchesOwnerJobKey(key, guard.endpoint) or (keys.isGraphRetirementKey(key) and try contract.ownedBy(alloc, key, guard.endpoint));
            if (covered) break;
        }
        if (!covered) return error.InvalidBatchRequest;
    }
    for (req.graph_deletes) |edge| {
        if (edge.owner_document.len != 0 or edge.index_name.len == 0 or edge.source.len == 0 or edge.target.len == 0) return error.InvalidBatchRequest;
        var covered = false;
        for (req.graph_endpoint_cleanup_guards) |guard| if (guard.kind == .endpoint and std.mem.eql(u8, guard.endpoint, edge.target)) {
            covered = true;
            break;
        };
        if (!covered) return error.InvalidBatchRequest;
    }
    for (req.merge_artifacts) |row| {
        if (row.json_null_fields.len != 0) return error.InvalidBatchRequest;
        var covered = false;
        for (req.graph_endpoint_cleanup_guards) |guard| {
            if (guard.kind != .owner_replay) continue;
            if (contract.matchesOwnerJobKey(row.key, guard.endpoint)) {
                const next = try contract.decodeOwnerJob(row.key, row.value);
                if (next.generation != guard.generation) return error.InvalidBatchRequest;
                covered = true;
            } else covered = contract.isReplayInput(row.key) and try contract.ownedBy(alloc, row.key, guard.endpoint);
            if (covered) break;
        }
        if (!covered) return error.InvalidBatchRequest;
    }
}

test "graph relationship protocol gates document effects before extraction" {
    for ([_][]const u8{
        "{\"_edges\":{\"g\":{\"R\":[{\"target\":\"b\",\"edge_id\":\"one\"},{\"target\":\"b\",\"edge_id\":\"two\"}]}}}",
        "{\"links\":[\"b\"]}",
        "{}",
    }) |document| try std.testing.expect(requiresGraphRelationshipProtocol(.{ .writes = &.{.{ .key = "a", .value = document }} }));
    try std.testing.expect(!requiresGraphRelationshipProtocol(.{}));
}

test "batch request decoding preserves duplicate and unknown field policies" {
    const alloc = std.testing.allocator;
    const duplicates = "{\"timestamp_ns\":1,\"timestamp_ns\":2}";
    try std.testing.expectError(error.DuplicateField, std.json.parseFromSlice(BatchRequest, alloc, duplicates, .{}));
    var first = try std.json.parseFromSlice(BatchRequest, alloc, duplicates, .{ .duplicate_field_behavior = .use_first });
    defer first.deinit();
    try std.testing.expectEqual(@as(u64, 1), first.value.timestamp_ns);
    var last = try std.json.parseFromSlice(BatchRequest, alloc, duplicates, .{ .duplicate_field_behavior = .use_last });
    defer last.deinit();
    try std.testing.expectEqual(@as(u64, 2), last.value.timestamp_ns);
    try std.testing.expectError(error.UnexpectedToken, std.json.parseFromSlice(BatchRequest, alloc, "{\"timestamp_ns\":1,\"timestamp_ns\":[]}", .{ .duplicate_field_behavior = .use_first }));
    const unknown = "{\"future_control\":[{\"x\":1}],\"timestamp_ns\":3}";
    try std.testing.expectError(error.UnknownField, std.json.parseFromSlice(BatchRequest, alloc, unknown, .{}));
    var compatible = try std.json.parseFromSlice(BatchRequest, alloc, unknown, .{ .ignore_unknown_fields = true });
    defer compatible.deinit();
    try std.testing.expectEqual(@as(u64, 3), compatible.value.timestamp_ns);
    try std.testing.expectEqual(SyncLevel.write, compatible.value.sync_level);
}

test "time series intent document scheme survives canonical prepare and atomic conversions" {
    for ([_]DocumentVersionScheme{ .admit_current, .legacy, .revision_v1 }) |scheme| {
        const request: TransactionIntentRequest = .{ .document_version_scheme = scheme };
        const batch = request.asBatch(@splat(7), 11);
        try std.testing.expectEqual(scheme, batch.document_version_scheme);
        try std.testing.expectEqual(scheme, (try TransactionIntentRequest.fromBatch(batch)).document_version_scheme);
        const atomic = try request.asAtomicBatch();
        try std.testing.expectEqual(scheme, atomic.document_version_scheme);
        try std.testing.expectEqual(scheme, (try TransactionIntentRequest.fromAtomicBatch(atomic)).document_version_scheme);
    }
}

test "document revision admission preserves explicit schemes and excludes isolated controls" {
    for ([_]bool{ false, true }) |supported| {
        const control: BatchRequest = .{ .activate_range_tracking = true };
        try std.testing.expectEqual(DocumentVersionScheme.legacy, control.admittedDocumentVersionScheme(supported));
        const cleanup: BatchRequest = .{ .graph_endpoint_cleanup = true, .graph_endpoint_cleanup_planned = true, .deletes = &.{"doc"} };
        try std.testing.expectEqual(DocumentVersionScheme.legacy, cleanup.admittedDocumentVersionScheme(supported));
        // The classification hint cannot make an unguarded document deletion
        // a valid cleanup command.
        try std.testing.expectError(error.InvalidBatchRequest, validateGraphEndpointCleanupCommand(cleanup));
        const write: BatchRequest = .{ .writes = &.{.{ .key = "a", .value = "{}" }} };
        try std.testing.expectEqual(if (supported) DocumentVersionScheme.revision_v1 else .legacy, write.admittedDocumentVersionScheme(supported));
        var frozen = write;
        frozen.document_version_scheme = .legacy;
        try std.testing.expectEqual(DocumentVersionScheme.legacy, frozen.admittedDocumentVersionScheme(supported));
        frozen.document_version_scheme = .revision_v1;
        try std.testing.expectEqual(DocumentVersionScheme.revision_v1, frozen.admittedDocumentVersionScheme(supported));
    }
}

fn testResolverDiagnosticOwnership(a: Allocator) !void {
    const original = ResolverReplayDiagnostic{ .name = "facts", .table = "entities", .source_artifact = "input", .resolution_artifact = "output", .candidate_key_prefix = "source/ours/", .config_generation = 42 };
    const copy = try original.clone(a);
    defer copy.deinit(a);
    try std.testing.expectEqualStrings(original.candidate_key_prefix, copy.candidate_key_prefix);
    try std.testing.expect(copy.candidate_key_prefix.ptr != original.candidate_key_prefix.ptr);
    try std.testing.expectEqual(original.config_generation, copy.config_generation);
}

test "resolver diagnostics cloning owns every textual fence under allocation failures" {
    try std.testing.checkAllAllocationFailures(std.testing.allocator, testResolverDiagnosticOwnership, .{});
}

/// Fixed administrator inspection limits, shared by storage and HTTP errors.
pub const dense_index_inspection_limits = .{
    .producers = 16,
    .vectors = 128,
    .float_values = 65536,
    .source_bytes = 1048576,
    .identity_bytes = 4096,
    .producer_config_bytes = 1048576,
    .scan_visits = 512,
    .scan_bytes = 2097152,
};

test "rerank orders parse, list present stages and place the graph metric blend" {
    const order = RerankOrder.parse("evaluate,graph_metric").?;
    try std.testing.expectEqual(RerankStage.evaluate, order.stages[0]);
    try std.testing.expectEqual(RerankStage.graph_metric, order.stages[1]);
    try std.testing.expectEqual(RerankStage.model, order.stages[2]);
    try std.testing.expect(RerankOrder.parse("model,model") == null);
    try std.testing.expect(RerankOrder.parse("cosine") == null);
    try std.testing.expect((RerankOrder.parse("graph_metric,model,evaluate").?).isDefault());

    const both: SearchRequest = .{ .graph_metric_rerank = .{ .index_name = "g", .metric_name = "pagerank" }, .evaluation_limit = 5, .rerank_order = order };
    var buf: [3]RerankStage = undefined;
    const present = order.present(both, &buf);
    try std.testing.expectEqual(@as(usize, 2), present.len);
    try std.testing.expect(!order.graphMetricInRetrieval(both));
    // Alone, or first, the blend stays in retrieval.
    var alone = both;
    alone.evaluation_limit = 0;
    try std.testing.expect(order.graphMetricInRetrieval(alone));
    try std.testing.expect((RerankOrder{}).graphMetricInRetrieval(both));
    // After global fusion the coordinator runs a leading blend itself.
    const deferred: RerankOrder = .{ .graph_metric_at_coordinator = true };
    try std.testing.expect(deferred.isDefault());
    try std.testing.expect(!deferred.graphMetricInRetrieval(alone));
    const text = try order.writeAlloc(std.testing.allocator);
    defer std.testing.allocator.free(text);
    try std.testing.expect(std.meta.eql(RerankOrder.parse(text).?, order));
}

test "posting frontier survives owner JSON omission of unknown watermarks" {
    const alloc = std.testing.allocator;
    const Frontier = @typeInfo(@FieldType(DBIndexStats, "dense_posting_frontier")).optional.child;
    for ([_]?u64{ null, 0, 7 }) |searchable| {
        for ([_]?u64{ null, 0, 4 }) |consolidated| {
            const observation: Frontier = .{
                .durable = 9,
                .applied = 7,
                .searchable = searchable,
                .consolidated = consolidated,
            };
            const wire = try std.json.Stringify.valueAlloc(alloc, observation, .{ .emit_null_optional_fields = false });
            defer alloc.free(wire);
            var decoded = try std.json.parseFromSlice(Frontier, alloc, wire, .{});
            defer decoded.deinit();
            try std.testing.expectEqualDeep(observation, decoded.value);
        }
    }
    try std.testing.expectError(error.MissingField, std.json.parseFromSlice(Frontier, alloc, "{\"applied\":7}", .{}));
    try std.testing.expectError(error.MissingField, std.json.parseFromSlice(Frontier, alloc, "{\"durable\":9}", .{}));
}
