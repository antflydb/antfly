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

//! Server transaction command validation, participant selection and acknowledgement policy.
const std = @import("std");
const db_mod = @import("antfly_local_sources").storage_db_mod;
const transactions_mod = @import("antfly_local_sources").storage_transactions;
const local_transaction_contract = @import("antfly_local_sources").api_local_transaction_contract;
const local_write = @import("antfly_local_sources").storage_local_write;
const validateTableBatchAgainstLocalSchema = local_write.validateTableBatchAgainstLocalSchema;
const runTestBeforeBatchExecutionHook = @import("antfly_local_sources").api_local_write_test_hooks.runTestBeforeBatchExecutionHook;

pub fn applyStorageKernelReplicatedBatch(
    alloc: std.mem.Allocator,
    db: *db_mod.DB,
    table_name: []const u8,
    group_id: u64,
    req: db_mod.types.BatchRequest,
) !void {
    try validateTableBatchAgainstLocalSchema(alloc, db, req.writes, req.deletes, req.transforms);
    runTestBeforeBatchExecutionHook();
    if (req.transaction != null)
        try applyReplicatedTransactionMutation(alloc, db, table_name, group_id, req)
    else
        try db.batchReplicatedApply(req);
}

pub fn applyReplicatedTransactionMutation(
    alloc: std.mem.Allocator,
    db: *db_mod.DB,
    table_name: []const u8,
    group_id: u64,
    req: db_mod.types.BatchRequest,
) !void {
    try applyReplicatedTransactionMutationInternal(alloc, db, table_name, group_id, req, .none, null);
}

pub fn applyReplicatedTransactionMutationAtRaftEntry(
    alloc: std.mem.Allocator,
    db: *db_mod.DB,
    table_name: []const u8,
    group_id: u64,
    req: db_mod.types.BatchRequest,
    raft_entry: db_mod.OrderedApplyReceipt,
) !void {
    const adapter = @import("server_db_adapter.zig");
    if (req.transaction == null) return error.InvalidBatchRequest;
    // The Raft entry is immutable. The native watermark can outlive the
    // transaction record, participant ACKs, and completion certificate after
    // history collection. Skip replay before dispatch consults any of them.
    if (db.orderedMutationAlreadyApplied(raft_entry) catch |err| return adapter.normalizeOrderedApplyError(err)) return;
    applyReplicatedTransactionMutationInternal(alloc, db, table_name, group_id, req, .none, raft_entry) catch |err|
        return adapter.normalizeOrderedApplyError(err);
}

const RegistryApply = @import("antfly_local_sources").storage_db_apply_receipts.visibility.RegistryApply;

pub fn applyRegistryTransaction(alloc: std.mem.Allocator, db: *db_mod.DB, table_name: []const u8, group_id: u64, req: db_mod.types.BatchRequest, entry: db_mod.OrderedApplyReceipt, stamp: RegistryApply) !void {
    const mutation = req.transaction orelse return error.InvalidBatchRequest;
    if ((mutation.externalOwner() == null and mutation.retainedOwner() == null) or stamp.entry.term != entry.term or stamp.entry.index != entry.index or
        !std.meta.eql(stamp.entry.owner.incarnation, db.statementBinding().domain() orelse return error.InvalidTimelineOwner))
        return error.InvalidTimelineOwner;
    // Timeline rejections have already been replayed by the caller. An
    // applied success may outlive its transaction sidecars after retirement.
    if (mutation.retainedOwner() != null and try db.orderedMutationAlreadyApplied(entry)) return;
    try applyTransaction(alloc, db, table_name, group_id, req, .none, entry, stamp);
}

pub fn applyReplicatedTransactionMutationInternal(
    alloc: std.mem.Allocator,
    db: *db_mod.DB,
    table_name: []const u8,
    group_id: u64,
    req: db_mod.types.BatchRequest,
    visibility_cancellation: db_mod.types.CancellationToken,
    raft_entry: ?db_mod.OrderedApplyReceipt,
) !void {
    return applyTransaction(alloc, db, table_name, group_id, req, visibility_cancellation, raft_entry, null);
}

fn applyTransaction(
    alloc: std.mem.Allocator,
    db: *db_mod.DB,
    table_name: []const u8,
    group_id: u64,
    req: db_mod.types.BatchRequest,
    visibility_cancellation: db_mod.types.CancellationToken,
    raft_entry: ?db_mod.OrderedApplyReceipt,
    registry: ?RegistryApply,
) !void {
    try @import("antfly_local_sources").sql_catalog.trigger_native_admission.requireOwnerGroup(req, group_id);
    const mutation = req.transaction orelse return error.InvalidBatchRequest;
    // These new private controls belong to native-local owners. Never drop
    // a real Raft receipt by routing them through a replica-local helper.
    if (raft_entry != null and registry == null) switch (mutation) {
        .acknowledge => |ack| if (ack.external_decision_owner != null) return error.InvalidBatchRequest,
        .acknowledge_many => |ack| if (ack.external_decision_owner != null and ack.replication_source_ack == null) return error.InvalidBatchRequest,
        else => {},
    };
    try @import("antfly_local_sources").storage_range_protection.validateRequest(req);
    if (req.relational_index_maintenance) |command| if (command.owner_group_id != group_id) return error.PreparedGenerationChanged;
    switch (mutation) {
        .begin => |begin| {
            const local_participant = try local_transaction_contract.participantIdForGroupScoped(alloc, table_name, group_id, req.restore_staging_scope, req.restore_staging_plan_id);
            defer alloc.free(local_participant);
            if (begin.participants.len == 0) return error.InvalidBatchRequest;
            var seen = std.StringHashMapUnmanaged(void).empty;
            defer seen.deinit(alloc);
            var local_present = false;
            for (begin.participants) |participant| {
                if (local_transaction_contract.parseParticipantRef(participant) == null) return error.InvalidBatchRequest;
                const entry = try seen.getOrPut(alloc, participant);
                if (entry.found_existing) return error.InvalidBatchRequest;
                if (std.mem.eql(u8, participant, local_participant)) local_present = true;
            }
            if (!local_present) return error.InvalidBatchRequest;
            if (begin.completion_admission) |raw| {
                try @import("antfly_local_sources").api_internal_batch.validateCompletionControlRequest(req);
                const entry = raft_entry orelse return error.ChangefeedCapabilityUnsupported;
                const binding = begin.completion_owner orelse return error.InvalidHistoryAdmission;
                if (binding.group_id != group_id) return error.TopologyChanged;
                try @import("antfly_local_sources").api_internal_batch.validateCompletionBegin(alloc, raw, begin.txn_id, begin.participants, binding, begin.topology_epoch);
                const completion = @import("antfly_local_sources").api_local_table_writes.table_write_source.history_resolution_wire.completion;
                var plan = try completion.parseAdmission(alloc, raw);
                defer plan.deinit();
                const member = try plan.value.admission.memberForOwner(binding);
                if (!std.mem.eql(u8, member.locator, local_participant)) return error.InvalidParticipant;
                if (begin.external_decision_owner) |owner| {
                    if (!begin.retain_terminal or begin.source_purpose != null or begin.ordinary_producer or begin.legacy_producer) return error.InvalidBatchRequest;
                    _ = try db.beginExternalTransaction(.{
                        .completion_admission = raw,
                        .completion_owner = binding,
                        .txn_id = begin.txn_id,
                        .owner = owner,
                        .sql_locks = begin.sql_locks,
                        .document_revision_scope = begin.document_revision_scope,
                        .begin_timestamp = begin.begin_timestamp,
                        .created_at_ns = begin.created_at_ns,
                        .participants = begin.participants,
                        .coordinator = plan.value.admission.isCoordinator(member),
                        .ordered_receipt = entry,
                        .admission_timestamp_ns = req.timestamp_ns,
                        .statement_lineage = if (registry) |trusted| trusted.entry.owner.lineage else null,
                    });
                    return;
                }
                if (registry) |trusted| return db.beginRetainedStatement(begin, entry, trusted.entry.owner.lineage);
                if (begin.source_purpose) |purpose| {
                    if (!begin.retain_terminal) return error.InvalidBatchRequest;
                    if (begin.source_scope) |scope|
                        _ = try db.beginReplicatedScopedSourceCompletionTransaction(raw, binding, begin.begin_timestamp, begin.created_at_ns, entry, purpose, scope)
                    else
                        _ = try db.beginReplicatedSourceCompletionTransaction(raw, binding, begin.begin_timestamp, begin.created_at_ns, entry, purpose);
                } else if (begin.legacy_producer)
                    _ = try db.beginReplicatedLegacyCompletionTransaction(raw, binding, begin.begin_timestamp, begin.created_at_ns, begin.retain_terminal, entry)
                else if (begin.ordinary_producer)
                    _ = try db.beginReplicatedOrdinaryCompletionTransaction(raw, binding, begin.begin_timestamp, begin.created_at_ns, begin.retain_terminal, entry)
                else
                    _ = try db.beginReplicatedCompletionTransaction(raw, binding, begin.begin_timestamp, begin.created_at_ns, begin.retain_terminal, entry);
                return;
            }
            const coordinator = std.mem.eql(u8, begin.participants[0], local_participant);
            const local_only = [_][]const u8{local_participant};
            // Only the coordinator owns the full participant fan-out. A
            // follower tracks itself, making successful cleanup O(N) rather
            // than every participant retrying every other participant.
            const durable_participants: []const []const u8 = if (coordinator) begin.participants else &local_only;
            if (begin.ordinary_producer or begin.legacy_producer) {
                try @import("antfly_local_sources").api_internal_batch.validateProducerBeginControlRequest(req);
                if (begin.external_decision_owner != null or (begin.ordinary_producer and begin.legacy_producer)) return error.InvalidBatchRequest;
                const producer: @import("antfly_local_sources").storage_source_producer_policy.Producer = if (begin.ordinary_producer) .ordinary else .legacy_cdc;
                if (raft_entry) |entry|
                    _ = try db.beginReplicatedProducerTransactionScoped(begin.txn_id, begin.begin_timestamp, begin.created_at_ns, durable_participants, coordinator, begin.retain_terminal, entry, req.restore_staging_scope, producer)
                else
                    _ = try db.beginProducerTransactionScoped(begin.txn_id, begin.begin_timestamp, begin.created_at_ns, durable_participants, coordinator, begin.retain_terminal, req.restore_staging_scope, producer);
                return;
            }
            if (begin.external_decision_owner) |owner| {
                if (!begin.retain_terminal) return error.InvalidBatchRequest;
                _ = try db.beginExternalTransaction(.{
                    .txn_id = begin.txn_id,
                    .owner = owner,
                    .sql_locks = begin.sql_locks,
                    .document_revision_scope = begin.document_revision_scope,
                    .begin_timestamp = begin.begin_timestamp,
                    .created_at_ns = begin.created_at_ns,
                    .participants = durable_participants,
                    .coordinator = coordinator,
                    .restore_staging_scope = req.restore_staging_scope,
                    .ordered_receipt = raft_entry,
                    .statement_lineage = if (registry) |trusted| trusted.entry.owner.lineage else null,
                    .admission_timestamp_ns = req.timestamp_ns,
                });
            } else if (raft_entry) |entry|
                _ = try db.beginReplicatedTransactionScoped(
                    begin.txn_id,
                    begin.begin_timestamp,
                    begin.created_at_ns,
                    durable_participants,
                    coordinator,
                    begin.retain_terminal,
                    entry,
                    req.restore_staging_scope,
                )
            else
                _ = try db.beginTransactionScoped(
                    begin.txn_id,
                    begin.begin_timestamp,
                    begin.created_at_ns,
                    durable_participants,
                    coordinator,
                    begin.retain_terminal,
                    req.restore_staging_scope,
                );
        },
        .prepare => |prepare| {
            if (prepare.dag_source_seal_version) |version| {
                const entry = raft_entry orelse return error.OrderedApplyRequired;
                const owner = prepare.external_decision_owner orelse return error.ExternalTransactionDecisionRequired;
                if (prepare.external_activation or prepare.completion_owner != null or prepare.replication_source_permit != null or
                    prepare.publication_capture != null or prepare.document_revision_handoff != null or prepare.dag_domains.len != 0 or
                    req.writes.len != 0 or req.deletes.len != 0 or req.transforms.len != 0 or req.graph_writes.len != 0 or req.graph_deletes.len != 0 or
                    req.range_guards.len != 0 or req.prepared_enrichments_json != null or req.restore_staging_scope != null)
                    return error.InvalidBatchRequest;
                if (registry) |trusted|
                    return db.sealRegistryDagSource(prepare.txn_id, owner, version, entry, prepare.dag_publication_upload, trusted.entry.owner.lineage);
                if (prepare.dag_publication_upload) |upload|
                    return db.sealReplicatedDagPublicationSource(prepare.txn_id, owner, version, entry, upload);
                return db.sealReplicatedDagSource(prepare.txn_id, owner, version, entry);
            }
            if (prepare.replication_source_permit != null and raft_entry == null) return error.UnsupportedReplicationParticipant;
            var intents = try db_mod.types.TransactionIntentRequest.fromBatch(req);
            if (prepare.completion_owner != null) {
                if (prepare.replication_source_permit != null) return error.InvalidBatchRequest;
                const wire = @import("antfly_local_sources").api_internal_batch;
                const completion = @import("antfly_local_sources").api_local_table_writes.table_write_source.history_resolution_wire.completion;
                const encoded = try wire.completionPrepareInput(alloc, req);
                defer alloc.free(encoded);
                const namespace = @import("antfly_local_sources").storage_db_online_source_contract.namespaceBytes(db.core.identity_namespace);
                intents.completion_input_digest = completion.preparedInputDigest(namespace, encoded);
                if (prepare.external_decision_owner != null) intents.completion_ordinary_producer = true;
            }
            if (registry) |trusted|
                return db.writeRegistryTransaction(prepare.txn_id, intents, trusted);
            if (raft_entry) |entry|
                try db.writeReplicatedTransactionAtOrderedReceipt(prepare.txn_id, intents, entry)
            else
                try db.writeTransaction(prepare.txn_id, intents);
        },
        .resolve => |resolve| {
            if (resolve.statement_time != null and registry == null) return error.InvalidTimelineDecision;
            if (registry) |trusted| {
                if (mutation.retainedOwner()) |owner| {
                    if (owner.group_id != group_id) return error.TopologyChanged;
                    try @import("antfly_local_sources").api_internal_batch.validateCompletionControlRequest(req);
                    const locator = try local_transaction_contract.participantIdForGroup(alloc, table_name, group_id);
                    defer alloc.free(locator);
                    const defer_ack = try db.transactionRetainsCoordinatorAcknowledgement(resolve.txn_id);
                    return db.resolveRetainedStatement(resolve, if (defer_ack) null else locator, trusted);
                }
            }
            const decision: ?transactions_mod.TimelineDecision = if (registry) |trusted| .{
                .external_binding = db.statementBinding(),
                .external_owner = resolve.external_decision_owner orelse return error.InvalidTimelineOwner,
                .independent_worker = trusted.independent_worker,
                .entry = trusted.entry,
                .commit = if (resolve.statement_time) |instant| @fromBackingInt(std.mem.readInt(u128, &instant, .big)) else null,
            } else null;
            if (resolve.dag_publication_cycle and (raft_entry == null or resolve.external_decision_owner == null or
                resolve.status != .aborted or resolve.completion_owner != null or resolve.replication_source_permit != null or req.restore_staging_scope != null))
                return error.InvalidBatchRequest;
            if (resolve.dag_authority_terminal_journal and (raft_entry == null or resolve.external_decision_owner == null or
                resolve.status == .pending or resolve.dag_abort_upload != null or resolve.dag_publication_cycle or
                resolve.dag_source_acceptances.len != 0 or resolve.completion_owner != null or resolve.replication_source_permit != null))
                return error.InvalidBatchRequest;
            if (resolve.dag_abort_upload != null and
                (raft_entry == null or resolve.external_decision_owner == null or resolve.status != .aborted or
                    resolve.dag_publication_cycle or resolve.completion_owner != null or resolve.replication_source_permit != null or
                    req.restore_staging_scope != null))
                return error.InvalidBatchRequest;
            if (resolve.dag_source_acceptances.len != 0 and (raft_entry == null or
                resolve.external_decision_owner == null or resolve.status != .committed or
                resolve.replication_source_permit != null or req.restore_staging_scope != null))
                return error.InvalidBatchRequest;
            const local_participant = try local_transaction_contract.participantIdForGroupScoped(alloc, table_name, group_id, req.restore_staging_scope, req.restore_staging_plan_id);
            defer alloc.free(local_participant);
            if (raft_entry) |entry| {
                // Retained coordinators keep their own acknowledgement pending
                // until the API session registry durably records the response.
                // Everyone else records resolution, acknowledgement, and the
                // Raft receipt in one backend batch.
                const defer_coordinator_ack = db.transactionRetainsCoordinatorAcknowledgement(resolve.txn_id) catch |err| switch (err) {
                    transactions_mod.TxnError.TxnNotFound => if (resolve.status == .aborted) false else return err,
                    else => return err,
                };
                if (resolve.completion_owner) |binding| {
                    try @import("antfly_local_sources").api_internal_batch.validateCompletionControlRequest(req);
                    if (req.restore_staging_scope != null or binding.group_id != group_id) return error.TopologyChanged;
                    if (resolve.external_decision_owner) |owner| {
                        if (resolve.source_purpose != null or resolve.source_scope != null) return error.InvalidBatchRequest;
                        return db.resolveExternalTransaction(.{
                            .statement_decision = decision,
                            .completion_owner = binding,
                            .dag_source_acceptances = resolve.dag_source_acceptances,
                            .txn_id = resolve.txn_id,
                            .owner = owner,
                            .status = resolve.status,
                            .commit_version = resolve.commit_version,
                            .sync_level = req.sync_level,
                            .visibility_cancellation = visibility_cancellation,
                            .ordered_receipt = entry,
                            .resolved_participant = if (defer_coordinator_ack) null else local_participant,
                        });
                    }
                    if (resolve.source_purpose) |purpose| {
                        if (resolve.source_scope) |scope|
                            try db.resolveReplicatedScopedSourceCompletionTransactionAtOrderedReceipt(resolve.txn_id, resolve.status, resolve.commit_version, entry, if (defer_coordinator_ack) null else local_participant, binding, purpose, scope)
                        else
                            try db.resolveReplicatedSourceCompletionTransactionAtOrderedReceipt(resolve.txn_id, resolve.status, resolve.commit_version, entry, if (defer_coordinator_ack) null else local_participant, binding, purpose);
                    } else try db.resolveReplicatedCompletionTransactionAtOrderedReceipt(resolve.txn_id, resolve.status, resolve.commit_version, entry, if (defer_coordinator_ack) null else local_participant, binding);
                    return;
                }
                if (resolve.external_decision_owner) |owner| {
                    try db.resolveExternalTransaction(.{ .statement_decision = decision, .dag_publication_cycle = resolve.dag_publication_cycle, .dag_abort_upload = resolve.dag_abort_upload, .dag_authority_terminal_journal = resolve.dag_authority_terminal_journal, .dag_source_acceptances = resolve.dag_source_acceptances, .replication_source_permit = resolve.replication_source_permit, .txn_id = resolve.txn_id, .owner = owner, .status = resolve.status, .commit_version = resolve.commit_version, .sync_level = req.sync_level, .visibility_cancellation = visibility_cancellation, .ordered_receipt = entry, .resolved_participant = if (defer_coordinator_ack) null else local_participant });
                } else try db.resolveReplicatedTransactionAtOrderedReceipt(
                    resolve.txn_id,
                    resolve.status,
                    resolve.commit_version,
                    // Ordered apply must never wait for output that is itself
                    // published through this Raft progress driver. The proposer
                    // enforces the requested visibility after apply confirmation.
                    .write,
                    .none,
                    entry,
                    if (defer_coordinator_ack) null else local_participant,
                );
            } else {
                if (resolve.completion_owner != null) return error.ChangefeedCapabilityUnsupported;
                if (resolve.external_decision_owner) |owner| {
                    // Publish the native participant ACK with its decision.
                    // An abort before BEGIN has no roster yet: the existing
                    // abort-fence writer creates its exact local membership.
                    const defer_coordinator_ack = resolve.status == .committed and
                        try db.transactionRetainsCoordinatorAcknowledgement(resolve.txn_id);
                    try db.resolveExternalTransaction(.{ .replication_source_permit = resolve.replication_source_permit, .txn_id = resolve.txn_id, .owner = owner, .status = resolve.status, .commit_version = resolve.commit_version, .sync_level = req.sync_level, .visibility_cancellation = visibility_cancellation, .resolved_participant = if (defer_coordinator_ack) null else local_participant });
                    return;
                }
                try db.resolveTransactionIntentsWithSyncLevelAndCancellation(
                    resolve.txn_id,
                    resolve.status,
                    resolve.commit_version,
                    req.sync_level,
                    visibility_cancellation,
                );
                const defer_coordinator_ack = db.transactionDefersCoordinatorAcknowledgement(resolve.txn_id) catch |err| switch (err) {
                    transactions_mod.TxnError.TxnNotFound => if (resolve.status == .aborted) false else return err,
                    else => return err,
                };
                if (!defer_coordinator_ack) {
                    db.markTransactionParticipantResolved(resolve.txn_id, local_participant) catch |err| switch (err) {
                        transactions_mod.TxnError.TxnNotFound => if (resolve.status != .aborted) return err,
                        else => return err,
                    };
                }
            }
        },
        .publish_completion => |publication| {
            try @import("antfly_local_sources").api_internal_batch.validateCompletionControlRequest(req);
            const entry = raft_entry orelse return error.ChangefeedCapabilityUnsupported;
            if (publication.completion_owner.group_id != group_id) return error.TopologyChanged;
            if (registry) |trusted| {
                const lineage = trusted.entry.owner.lineage;
                if (publication.ordinary_release) |release| {
                    if (publication.certificate.len != 0 or publication.release != null) return error.InvalidBatchRequest;
                    return db.releaseOrderedCompletionCertificate(publication.txn_id, publication.completion_owner, .{ .ordinary = release }, entry, lineage);
                }
                if (publication.release) |release| {
                    if (publication.certificate.len != 0) return error.InvalidBatchRequest;
                    return db.releaseOrderedCompletionCertificate(publication.txn_id, publication.completion_owner, .{ .external = release }, entry, lineage);
                }
                _ = try db.publishOrderedCompletionCertificate(publication.certificate, publication.completion_owner, entry, lineage);
                return;
            }
            if (publication.ordinary_release) |release| {
                if (publication.certificate.len != 0 or publication.release != null) return error.InvalidBatchRequest;
                try db.releaseReplicatedCompletionCertificate(publication.txn_id, publication.completion_owner, .{ .ordinary = release }, entry);
            } else if (publication.release) |release| {
                if (publication.certificate.len != 0) return error.InvalidBatchRequest;
                try db.releaseReplicatedCompletionCertificate(publication.txn_id, publication.completion_owner, .{ .external = release }, entry);
            } else {
                _ = try db.publishReplicatedCompletionCertificate(publication.certificate, publication.completion_owner, entry);
            }
        },
        .acknowledge => |ack| (if (registry) |trusted|
            db.acknowledgeRegistryTransaction(ack.txn_id, &.{ack.participant}, ack.external_decision_owner.?, trusted)
        else if (ack.external_decision_owner) |owner|
            db.markExternalTransactionParticipantsResolved(ack.txn_id, &.{ack.participant}, owner)
        else if (raft_entry) |entry|
            db.markReplicatedTransactionParticipantResolvedAtOrderedReceipt(ack.txn_id, ack.participant, entry)
        else
            db.markTransactionParticipantResolved(ack.txn_id, ack.participant)) catch |err| switch (err) {
            // Cleanup and acknowledgements are independently retryable Raft
            // commands. Once cleanup wins, a late acknowledgement is a safe
            // no-op and must not recreate coordinator sidecar metadata.
            transactions_mod.TxnError.TxnNotFound => if (ack.external_decision_owner != null) return error.CommitDecisionUnknown,
            else => return err,
        },
        .acknowledge_many => |ack| (if (ack.dag_receipt_release) |release| dag: {
            const entry = raft_entry orelse return error.OrderedApplyRequired;
            const owner = ack.external_decision_owner orelse return error.InvalidBatchRequest;
            if (ack.replication_source_ack != null) return error.InvalidBatchRequest;
            try release.validate(ack.txn_id);
            if (registry) |trusted|
                break :dag db.releaseRegistryDagReceipts(ack.txn_id, owner, release.commit_version, release.upload, ack.participants, entry, trusted.entry.owner.lineage);
            break :dag db.releaseReplicatedDagReceipts(ack.txn_id, owner, release.commit_version, release.upload, ack.participants, entry);
        } else if (ack.replication_source_ack) |completion| source: {
            const entry = raft_entry orelse return error.OrderedApplyRequired;
            const owner = ack.external_decision_owner orelse return error.InvalidBatchRequest;
            if (!owner.eql(completion.permit.decision_owner) or group_id != completion.permit.owner_group_id)
                return error.ReplicationCutoverAuthorityLost;
            break :source db.markReplicatedTransactionParticipantsResolvedAtOrderedReceipt(ack.txn_id, ack.participants, entry, completion);
        } else if (ack.completion_owner) |owner| retained: {
            const trusted = registry orelse return error.MissingTimelineStamp;
            if (owner.group_id != group_id or ack.external_decision_owner != null) return error.InvalidHistoryAdmission;
            break :retained db.acknowledgeRetainedStatement(ack.txn_id, ack.participants, owner, trusted);
        } else if (registry) |trusted|
            db.acknowledgeRegistryTransaction(ack.txn_id, ack.participants, ack.external_decision_owner.?, trusted)
        else if (ack.external_decision_owner) |owner|
            db.markExternalTransactionParticipantsResolved(ack.txn_id, ack.participants, owner)
        else if (raft_entry) |entry|
            db.markReplicatedTransactionParticipantsResolvedAtOrderedReceipt(ack.txn_id, ack.participants, entry, null)
        else
            db.markTransactionParticipantsResolved(ack.txn_id, ack.participants)) catch |err| switch (err) {
            transactions_mod.TxnError.TxnNotFound => if (ack.external_decision_owner != null or ack.completion_owner != null) return error.CommitDecisionUnknown,
            else => return err,
        },
        .cleanup => |cleanup| {
            if (raft_entry) |entry|
                _ = try db.cleanupReplicatedTransactionAtOrderedReceipt(
                    cleanup.txn_id,
                    cleanup.cutoff_timestamp,
                    cleanup.retained_cutoff_timestamp,
                    entry,
                )
            else
                _ = try db.cleanupTransactionMetadataIfEligible(
                    cleanup.txn_id,
                    cleanup.cutoff_timestamp,
                    cleanup.retained_cutoff_timestamp,
                );
        },
    }
}
