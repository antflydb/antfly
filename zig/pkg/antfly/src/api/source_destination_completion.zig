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

//! Completion recovery from the exact metadata acceptance receipt. A complete
//! result confirms participant resolution/publication, not source ACK or private
//! transaction/registry retirement. Those release obligations remain separate.
const std = @import("std");
const source = @import("../metadata/source_control.zig");
const receipts = @import("source_destination_receipt.zig");
const recovery = @import("completion_recovery.zig");
const metadata = @import("../metadata/api.zig");
const Context = @import("antfly_local_sources").api_operation.RequestContext;
pub const Outcome = enum { unproven, incomplete, complete, reclaimed };
pub const Completion = struct {
    recovery: recovery.Recovery,
    pub fn run(self: Completion, a: std.mem.Allocator, state: source.State, receipt: []const u8, fence: metadata.CatalogRouteFence, original: Context) !Outcome {
        var scope = try @import("history_publication_operations.zig").Scope.init(fence, original);
        const context = scope.context();
        try context.ensureActive();
        var bound = try receipts.decode(a, state, receipt);
        defer bound.deinit();
        if (bound == .reclaimed) return .reclaimed;
        if (state.pending != null) return error.SourcePendingWork;
        const manifest = bound.retained.manifest.value;
        var routed = manifest.owner;
        routed.topology_epoch = fence.topology_epoch;
        try @import("source_owner_scope.zig").requireFence(routed, fence);
        const result = try self.recovery.runSource(a, manifest.owner, fence, manifest.checkpoint_authority.table_name, manifest.transaction_id, .{ .admission_digest = manifest.admission_digest, .scope = manifest.source_scope, .purpose = manifest.checkpoint.purpose, .begin_timestamp = manifest.begin_timestamp, .commit_version = manifest.commit_version }, context);
        try context.ensureActive();
        return switch (result) {
            .unproven => .unproven,
            .incomplete => .incomplete,
            .complete => .complete,
            .pending => error.SourceOutcomeUnresolved,
            .aborted => error.DecisionConflict,
        };
    }
};

/// Advance at most one durable recovery phase before returning to the CDC
/// scheduler. This pass only uses a manifest reserved by the source actor.
pub fn recoverPayloadPrewrite(svc: anytype, store: ?@import("source_payload_retention.zig").Store, a: std.mem.Allocator, current: source.State, catalog_digest: source.Digest, context: Context) !void {
    const prewrite = current.payload_prewrite orelse return;
    const binding = current.scope orelse return error.SourceBindingConflict;
    if (!prewrite.discarding) {
        // Win the actor CAS against reservation before fencing the spool.
        return mutate(svc, a, binding, catalog_digest, current, .{ .discard_payload_prewrite = prewrite.manifest.digest }, context);
    }
    var parsed = try @import("source_destination_plan.zig").parse(a, prewrite.manifest.bytes, prewrite.manifest.digest);
    defer parsed.deinit();
    const reference = parsed.value.retained_payload orelse return error.InvalidSourceControl;
    var retained = store orelse return error.SourcePayloadStorageUnavailable;
    const cancellation: @import("source_payload_retention.zig").Cancellation = .{ .context = context };
    const sweep = try reference.sweepPrewrite(&retained, prewrite.cleanup_cursor orelse "", cancellation.token());
    if (!sweep.done) return mutate(svc, a, binding, catalog_digest, current, .{ .checkpoint_payload_prewrite = .{
        .manifest_digest = prewrite.manifest.digest,
        .cursor = sweep.cursor[0..sweep.cursor_len],
    } }, context);
    return mutate(svc, a, binding, catalog_digest, current, .{ .clear_payload_prewrite = prewrite.manifest.digest }, context);
}

pub fn recover(
    svc: anytype,
    admission: @import("source_destination_admission.zig").Admission,
    a: std.mem.Allocator,
    current: source.State,
    catalog_digest: source.Digest,
    context: Context,
) !void {
    const binding = current.scope orelse return error.SourceBindingConflict;
    if (!current.scope_fencing or !current.manifest_retention or current.retired)
        return error.SourceBindingConflict;
    if (current.superseded_payload) |payload| {
        var parsed = try @import("source_destination_plan.zig").parse(a, payload.bytes, payload.digest);
        defer parsed.deinit();
        const reference = parsed.value.retained_payload orelse return error.InvalidSourceControl;
        var store = admission.retained_payload_store orelse return error.SourcePayloadStorageUnavailable;
        const cancellation: @import("source_payload_retention.zig").Cancellation = .{ .context = context };
        const sweep = try reference.sweep(&store, current.payload_cleanup_cursor orelse "", cancellation.token());
        if (!sweep.done) return mutate(svc, a, binding, catalog_digest, current, .{ .checkpoint_payload_cleanup = .{
            .manifest_digest = payload.digest,
            .cursor = sweep.cursor[0..sweep.cursor_len],
        } }, context);
        return mutate(svc, a, binding, catalog_digest, current, .{ .reclaim_superseded_payload = payload.digest }, context);
    }
    const record = current.artifact_control.?.current orelse {
        if (!current.closing or current.pending_no_admission_receipt == null) return;
        const pending = current.pending orelse return error.SourcePendingWork;
        var parsed = try @import("source_destination_plan.zig").parse(a, pending.delivery_manifest, pending.plan_digest);
        defer parsed.deinit();
        if (parsed.value.retained_payload) |reference| {
            var store = admission.retained_payload_store orelse return error.SourcePayloadStorageUnavailable;
            const cancellation: @import("source_payload_retention.zig").Cancellation = .{ .context = context };
            const sweep = try reference.sweep(&store, current.payload_cleanup_cursor orelse "", cancellation.token());
            if (!sweep.done) return mutate(svc, a, binding, catalog_digest, current, .{ .checkpoint_payload_cleanup = .{
                .manifest_digest = pending.plan_digest,
                .cursor = sweep.cursor[0..sweep.cursor_len],
            } }, context);
        }
        return mutate(svc, a, binding, catalog_digest, current, .{ .discard_fenced_pending = pending.identity(binding) }, context);
    };

    if (current.pending) |pending| {
        if (record.phase == .garbage) {
            const retained = record.recovery orelse return error.SourceOutcomeUnresolved;
            if (!std.meta.eql(record.reservation, pending.identity(binding)) or
                !std.meta.eql(retained.digest, pending.plan_digest) or !std.mem.eql(u8, retained.bytes, pending.delivery_manifest))
                return error.SourceTransactionIdentityConflict;
            var parsed = try @import("source_destination_plan.zig").parse(a, retained.bytes, retained.digest);
            defer parsed.deinit();
            const fence = try retainedRouteMode(admission.coordinator.recovery, a, parsed.value, context, true);
            return reclaim(svc, a, current, catalog_digest, try parsed.value.cleanupTransfer(fence, admission.artifacts), context);
        }
        var grant = try @import("source_destination_admission.zig").Grant.init(a, binding, pending, record);
        defer grant.deinit();
        const manifest = grant.manifest.value;
        if (current.checkpoint_transfer_target != null) {
            if (!pending.retain_payload) return error.SourcePendingWork;
            return settleOriginalAttempt(svc, admission, a, current, catalog_digest, manifest, context);
        }
        const fence = retainedRoute(admission.coordinator.recovery, a, manifest, context) catch |err| switch (err) {
            error.TopologyChanged => return settleOriginalAttempt(svc, admission, a, current, catalog_digest, manifest, context),
            else => return err,
        };
        if (record.phase == .reserved) {
            if (current.closing) {
                if (!pending.retain_payload) return;
                return mutate(svc, a, binding, catalog_digest, current, .{ .fence_unsealed_delivery_attempt = record.reservation }, context);
            }
            const transfer = try manifest.transfer(fence, admission.artifacts);
            const stamp = (try transfer.recoverSeal(a, record, context)) orelse stamp: {
                const reference = manifest.retained_payload orelse return;
                var store = admission.retained_payload_store orelse return error.SourcePayloadStorageUnavailable;
                const cancellation: @import("source_payload_retention.zig").Cancellation = .{ .context = context };
                const bytes = try reference.load(&store, a, cancellation.token());
                defer a.free(bytes);
                break :stamp try transfer.seal(a, record, bytes, context);
            };
            return mutate(svc, a, binding, catalog_digest, current, .{ .seal_artifact = .{ .reservation_digest = record.reservation, .stamp = stamp } }, context);
        }
        const acceptance = if (current.closing)
            (try admission.resolveDelivery(a, current, fence, context)) orelse return
        else
            admission.admitDelivery(a, current, fence, context) catch |err| switch (err) {
                // A participant can move while the checkpoint owner's
                // routing epoch stays unchanged. Settle on the coordinator.
                error.TopologyChanged, error.DecisionConflict => return settleOriginalAttempt(svc, admission, a, current, catalog_digest, manifest, context),
                else => return err,
            };
        defer a.free(acceptance.receipt);
        return mutate(svc, a, binding, catalog_digest, current, .{ .accept = .{
            .reservation_digest = acceptance.reservation_digest,
            .receipt = acceptance.receipt,
        } }, context);
    }

    var receipt = try receipts.decode(a, current, current.accepted.reference);
    defer receipt.deinit();
    if (receipt == .reclaimed) return;
    const manifest = receipt.retained.manifest.value;
    if (current.committed.sequence != current.accepted.sequence) {
        const fence = try retainedRouteMode(admission.coordinator.recovery, a, manifest, context, true);
        const worker: Completion = .{ .recovery = admission.coordinator.recovery };
        if (try worker.run(a, current, current.accepted.reference, fence, context) != .complete) {
            if (current.closing) return;
            const now = @max(1, @import("antfly_platform").time.realtimeNs() / std.time.ns_per_ms);
            if (current.completion_wait_since_ms) |since| {
                if (now -| since < source.completion_wait_timeout_ms) return;
                if (current.completion_stalled_at_ms != null) return;
            }
            mutate(svc, a, binding, catalog_digest, current, .{ .observe_qualified_completion_stall = now }, context) catch |err| switch (err) {
                error.TableTopologyProtocolUpgradeRequired => {},
                else => return err,
            };
            return;
        }
        const reference = try std.fmt.allocPrint(a, "{x}:{d}", .{ &manifest.admission_digest, manifest.commit_version });
        defer a.free(reference);
        return mutate(svc, a, binding, catalog_digest, current, .{ .commit = .{
            .sequence = current.accepted.sequence,
            .receipt_digest = current.accepted.receipt_digest,
            .reference = reference,
            .applied_at_ms = if (source.lastChange(current.outstanding) != null)
                @max(1, @import("antfly_platform").time.realtimeNs() / std.time.ns_per_ms)
            else
                null,
        } }, context);
    }
    if (record.phase == .accepted) {
        return mutate(svc, a, binding, catalog_digest, current, .{ .retire_artifact = .{
            .reservation_digest = record.reservation,
            .proof = source.digest(current.committed.reference),
            .reason = .committed,
        } }, context);
    }
    if (record.phase == .garbage) {
        const worker = admission.coordinator.recovery;
        const fence = try retainedRouteMode(worker, a, manifest, context, true);
        try worker.releaseSource(a, manifest.owner, fence, manifest.checkpoint_authority.table_name, manifest.transaction_id, .{
            .admission_digest = manifest.admission_digest,
            .scope = manifest.source_scope,
            .purpose = manifest.checkpoint.purpose,
            .begin_timestamp = manifest.begin_timestamp,
            .commit_version = manifest.commit_version,
        }, context);
        const transfer = try manifest.cleanupTransfer(fence, admission.artifacts);
        const proof = (try transfer.reclaim(a, record, context)) orelse return;
        if (manifest.retained_payload) |reference| {
            var store = admission.retained_payload_store orelse return error.SourcePayloadStorageUnavailable;
            const cancellation: @import("source_payload_retention.zig").Cancellation = .{ .context = context };
            const sweep = try reference.sweep(&store, current.payload_cleanup_cursor orelse "", cancellation.token());
            if (!sweep.done) return mutate(svc, a, binding, catalog_digest, current, .{ .checkpoint_payload_cleanup = .{
                .manifest_digest = record.recovery.?.digest,
                .cursor = sweep.cursor[0..sweep.cursor_len],
            } }, context);
        }
        try mutate(svc, a, binding, catalog_digest, current, .{ .reclaim_artifact = .{
            .reservation_digest = record.reservation,
            .proof = proof,
        } }, context);
    }
}

fn settleOriginalAttempt(
    svc: anytype,
    admission: @import("source_destination_admission.zig").Admission,
    a: std.mem.Allocator,
    state: source.State,
    catalog_digest: source.Digest,
    manifest: @import("source_destination_plan.zig").Manifest,
    context: Context,
) !void {
    const binding = state.scope.?;
    const pending = state.pending.?;
    const record = state.artifact_control.?.current.?;
    if (record.phase == .reserved and pending.retain_payload)
        return mutate(svc, a, binding, catalog_digest, state, .{ .fence_unsealed_delivery_attempt = record.reservation }, context);
    if (record.phase != .sealed) return error.TopologyChanged;
    const fence = try retainedRouteMode(admission.coordinator.recovery, a, manifest, context, true);
    if (try admission.resolveDelivery(a, state, fence, context)) |accepted| {
        defer a.free(accepted.receipt);
        return mutate(svc, a, binding, catalog_digest, state, .{ .accept = .{
            .reservation_digest = accepted.reservation_digest,
            .receipt = accepted.receipt,
        } }, context);
    }
    if (!pending.retain_payload) return error.SourceOutcomeUnresolved;
    const proof = admission.fenceUnadmittedAttempt(a, state, manifest, fence, context) catch |err| switch (err) {
        error.SourcePendingWork, error.SourceOutcomeUnresolved => recovered: {
            var next_member = state.epoch_retirement_next_member orelse 0;
            if (try admission.retireDisplacedDelivery(svc, a, manifest, fence, &next_member, context))
                break :recovered try admission.fenceUnadmittedAttempt(a, state, manifest, fence, context);
            if (next_member != (state.epoch_retirement_next_member orelse 0))
                return mutate(svc, a, binding, catalog_digest, state, .{ .checkpoint_epoch_retirement = .{
                    .reservation_digest = record.reservation,
                    .next_member = next_member,
                } }, context);
            if (state.checkpoint_transfer_target == null) return err;
            // The original leases are still published. Finish the enlisted
            // attempt under its immutable plan before the planned cutover.
            const accepted = try admission.resumeEnlistedDelivery(a, state, fence, context);
            defer a.free(accepted.receipt);
            return mutate(svc, a, binding, catalog_digest, state, .{ .accept = .{
                .reservation_digest = accepted.reservation_digest,
                .receipt = accepted.receipt,
            } }, context);
        },
        else => return err,
    };
    defer a.free(proof);
    return mutate(svc, a, binding, catalog_digest, state, .{ .fence_delivery_attempt = .{
        .reservation_digest = record.reservation,
        .no_admission_receipt = proof,
    } }, context);
}

fn reclaim(svc: anytype, a: std.mem.Allocator, state: source.State, catalog_digest: source.Digest, transfer: @import("source_plan_delivery.zig").Transfer, context: Context) !void {
    const record = state.artifact_control.?.current.?;
    const proof = (try transfer.reclaim(a, record, context)) orelse return;
    try mutate(svc, a, state.scope.?, catalog_digest, state, .{ .reclaim_artifact = .{ .reservation_digest = record.reservation, .proof = proof } }, context);
}

fn retainedRoute(recovery_worker: recovery.Recovery, a: std.mem.Allocator, manifest: @import("source_destination_plan.zig").Manifest, context: Context) !metadata.CatalogRouteFence {
    return retainedRouteMode(recovery_worker, a, manifest, context, false);
}

fn retainedRouteMode(recovery_worker: recovery.Recovery, a: std.mem.Allocator, manifest: @import("source_destination_plan.zig").Manifest, context: Context, cleanup: bool) !metadata.CatalogRouteFence {
    const catalog = @import("table_catalog.zig");
    var budget = recovery_worker.catalog.budget(null);
    budget.deadline_ns = budget.deadlineFrom(.{ .deadline_ns = context.deadline_ns, .io = context.deadline_io });
    budget.cancellation = context.cancellation;
    var session = try catalog.RoutingSession.initWithBudget(a, recovery_worker.catalog, budget);
    defer session.deinit();
    const locator = try @import("antfly_local_sources").api_local_transaction_contract.participantIdForGroup(a, manifest.checkpoint_authority.table_name, manifest.owner.group_id);
    defer a.free(locator);
    return if (cleanup) recovery.routeRetainedOwnerForCleanup(&session, manifest.owner, locator, budget, context) else recovery.routeRetainedOwner(&session, manifest.owner, locator, budget, context);
}

fn mutate(svc: anytype, a: std.mem.Allocator, scope: source.Scope, catalog_digest: source.Digest, state: source.State, mutation: source.Mutation, context: Context) !void {
    try source.mutateOnService(svc, a, .{
        .table_id = scope.table_id,
        .source_id = scope.source_id,
        .expected_revision = state.revision,
        .expected_binding = scope.identity(),
        .expected_catalog_digest = catalog_digest,
        .mutation = mutation,
    }, context);
}

fn mutateConfirmed(svc: anytype, a: std.mem.Allocator, scope: source.Scope, catalog_digest: source.Digest, state: source.State, mutation: source.Mutation, context: Context) !std.json.Parsed(source.State) {
    return (try source.mutateOnServiceConfirmed(svc, a, .{
        .table_id = scope.table_id,
        .source_id = scope.source_id,
        .expected_revision = state.revision,
        .expected_binding = scope.identity(),
        .expected_catalog_digest = catalog_digest,
        .mutation = mutation,
    }, context, true)).?;
}

/// Persist an exact native plan before uploading its bytes. A replay of the
/// provider batch can finish an interrupted upload with the original identity.
/// Rebuild physical routing from the authenticated effects of an attempt
/// whose admission is fenced and whose native upload has been reclaimed.
pub fn replanRetained(
    svc: anytype,
    admission: @import("source_destination_admission.zig").Admission,
    a: std.mem.Allocator,
    state: source.State,
    catalog_digest: source.Digest,
    snapshot: ?@import("../metadata/source_scope_capture.zig").Snapshot,
    context: Context,
) !void {
    const pending = state.pending orelse return error.SourcePendingWork;
    if (state.pending_no_admission_receipt == null or state.artifact_control.?.current != null or state.closing)
        return error.SourcePendingWork;
    const binding = state.scope orelse return error.SourceBindingConflict;
    const destination = @import("source_destination_plan.zig");
    var manifest = try destination.parse(a, pending.delivery_manifest, pending.plan_digest);
    defer manifest.deinit();
    const reference = manifest.value.retained_payload orelse return error.SourcePayloadStorageUnavailable;
    var store = admission.retained_payload_store orelse return error.SourcePayloadStorageUnavailable;
    const cancellation: destination.payload_retention.Cancellation = .{ .context = context };
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const owned = arena.allocator();
    const bytes = try reference.load(&store, owned, cancellation.token());
    var plan = try manifest.value.restore(owned, bytes);
    defer plan.deinit();
    const txn = @import("distributed_txn.zig");
    const requests = try owned.alloc(txn.TableCommitRequest, plan.participants.len);
    const inputs = try owned.alloc(@import("antfly_local_sources").api_internal_batch.OwnedBatchRequest, plan.participants.len);
    var initialized: usize = 0;
    defer for (inputs[0..initialized]) |*input| input.deinit(owned);
    var table_bindings: std.StringHashMapUnmanaged(source.Digest) = .empty;
    var count: usize = 0;
    for (plan.participants, inputs, 0..) |participant, *input, index| {
        try context.ensureActive();
        input.* = try plan.prepare(owned, index);
        initialized += 1;
        const req = input.req;
        if (req.graph_writes.len != 0 or req.graph_deletes.len != 0 or req.integrity.len != 0 or
            req.integrity_commands.len != 0 or req.predicates.len != 0 or req.range_guards.len != 0 or
            req.relational_activation != null or req.relational_retirement != null or
            req.relational_index_maintenance != null or req.graph_preparation != null or req.trigger_receipts.len != 0)
            return error.UnsupportedReplicationRoute;
        if (req.writes.len == 0 and req.deletes.len == 0 and req.transforms.len == 0) continue;
        const locator = @import("antfly_local_sources").api_local_transaction_contract.parseParticipantRef(participant.locator) orelse
            return error.SourceTransactionIdentityConflict;
        if (locator.restore_staging_scope != null or locator.restore_staging_plan_id != null)
            return error.UnsupportedReplicationRoute;
        const entry = try table_bindings.getOrPut(owned, locator.table_name);
        if (entry.found_existing and !std.meta.eql(entry.value_ptr.*, participant.owner.table_binding))
            return error.SourceTransactionIdentityConflict;
        entry.value_ptr.* = participant.owner.table_binding;
        requests[count] = .{ .table_name = locator.table_name, .writes = req.writes, .deletes = req.deletes, .transforms = req.transforms };
        count += 1;
    }
    try stageBound(svc, admission, a, binding, catalog_digest, .{
        .batch_id = pending.batch_id,
        .checkpoint = pending.checkpoint,
        .expected_checkpoint = pending.expected_checkpoint,
        .payload_digest = pending.payload_digest,
        .source_commit_at_ms = pending.source_commit_at_ms,
        .accepted_at_ns = pending.accepted_at_ns,
    }, requests[0..count], snapshot, table_bindings, context);
}

pub fn stage(
    svc: anytype,
    admission: @import("source_destination_admission.zig").Admission,
    a: std.mem.Allocator,
    binding: source.Scope,
    catalog_digest: source.Digest,
    input: @import("../metadata/source_delivery.zig").Input,
    tables: []const @import("distributed_txn.zig").TableCommitRequest,
    snapshot: ?@import("../metadata/source_scope_capture.zig").Snapshot,
    context: Context,
) !void {
    stageBound(svc, admission, a, binding, catalog_digest, input, tables, snapshot, null, context) catch |err| switch (err) {
        error.SourceRetainedPlanRequired => {
            const raw = try source.readOnService(svc, a, binding.table_id, binding.source_id, context);
            defer a.free(raw);
            var state = try source.parse(a, raw);
            defer state.deinit();
            if (!std.meta.eql(state.value.scope, @as(?source.Scope, binding))) return error.SourceBindingConflict;
            const pending = state.value.pending orelse return error.SourcePendingWork;
            const logical: source.LogicalInput = .{
                .source_sequence = pending.sequence,
                .batch_id = input.batch_id,
                .checkpoint = input.checkpoint,
                .expected_checkpoint = input.expected_checkpoint,
                .payload_digest = input.payload_digest,
                .accepted_at_ns = pending.accepted_at_ns,
            };
            if (!std.meta.eql(try pending.inputFingerprint(binding), try source.inputFingerprint(binding, logical)))
                return error.SourcePayloadConflict;
            return replanRetained(svc, admission, a, state.value, catalog_digest, snapshot, context);
        },
        else => return err,
    };
}

fn stageBound(
    svc: anytype,
    admission: @import("source_destination_admission.zig").Admission,
    a: std.mem.Allocator,
    binding: source.Scope,
    catalog_digest: source.Digest,
    input: @import("../metadata/source_delivery.zig").Input,
    tables: []const @import("distributed_txn.zig").TableCommitRequest,
    snapshot: ?@import("../metadata/source_scope_capture.zig").Snapshot,
    retained_bindings: ?std.StringHashMapUnmanaged(source.Digest),
    context: Context,
) !void {
    const raw = try source.readOnService(svc, a, binding.table_id, binding.source_id, context);
    defer a.free(raw);
    var state = try source.parse(a, raw);
    defer state.deinit();
    const current = state.value;
    if (!current.scope_fencing or current.closing or current.retired or
        !std.meta.eql(current.scope, @as(?source.Scope, binding))) return error.SourceBindingConflict;
    if (current.checkpoint_transfer_target != null or current.payload_prewrite != null) return error.SourcePendingWork;
    const authority = current.checkpoint_authority orelse return error.SourceBindingConflict;
    const ledger = current.artifact_control orelse return error.SourceBindingConflict;
    const previous: ?[]const u8 = if (current.accepted.sequence == 0) null else current.accepted.checkpoint;
    if ((previous == null) != (input.expected_checkpoint == null)) return error.SourceCheckpointConflict;
    if (previous) |checkpoint| if (!std.mem.eql(u8, checkpoint, input.expected_checkpoint.?)) return error.SourceCheckpointConflict;

    const sequence = std.math.add(u64, current.accepted.sequence, 1) catch return error.SourceReceiptExpired;
    const accepted_at = if (current.pending) |pending| pending.accepted_at_ns else input.accepted_at_ns;
    const logical: source.LogicalInput = .{
        .source_sequence = sequence,
        .batch_id = input.batch_id,
        .checkpoint = input.checkpoint,
        .expected_checkpoint = previous,
        .payload_digest = input.payload_digest,
        .accepted_at_ns = accepted_at,
    };
    const purpose = try source.inputFingerprint(binding, logical);
    const replan_receipt = current.pending_no_admission_receipt;
    const replanning = replan_receipt != null and ledger.current == null;
    const token = if (current.pending != null and !replanning)
        (current.pending.?.artifact orelse return error.UnsupportedOperation).token()
    else
        std.math.add(u64, ledger.next_token, 1) catch return error.SourceReceiptExpired;
    const scoped = (try @import("../metadata/source_scope_binding.zig").reference(current, sequence, token)) orelse return error.SourceBindingConflict;
    const original_id = if (current.pending) |pending| pending.identity(binding) else null;
    var txn_id = if (replanning)
        source.replacementTransactionId(purpose, original_id.?, token)
    else if (current.pending) |pending|
        pending.transaction_id
    else
        purpose[0..16].*;
    if (std.mem.allEqual(u8, &txn_id, 0)) txn_id[15] = 1;
    if (current.pending) |pending| {
        if (!std.meta.eql(try pending.inputFingerprint(binding), purpose)) return error.SourcePayloadConflict;
        if (replanning and retained_bindings == null) return error.SourceRetainedPlanRequired;
        if (!replanning) {
            const record = ledger.current orelse return error.SourcePendingWork;
            switch (record.phase) {
                .reserved => if (pending.retain_payload) return recover(svc, admission, a, current, catalog_digest, context),
                .sealed => return,
                else => return error.SourcePendingWork,
            }
        }
    } else if (ledger.current != null or current.outstanding.len != 0) return error.SourcePendingWork;

    const checkpoint: @import("antfly_local_sources").storage_source_checkpoint.Command = .{
        .binding = binding.identity(),
        .purpose = purpose,
        .sequence = sequence,
        .checkpoint = input.checkpoint,
        .expected_checkpoint = previous,
        .accepted_at_ns = accepted_at,
        .receipt_window = 1,
    };
    var prepared = try @import("distributed_txn.zig").prepareSourceCommit(a, admission.coordinator, txn_id, accepted_at, tables, .{
        .authority = authority,
        .reference = scoped,
        .checkpoint = checkpoint,
    }, context);
    defer prepared.deinit();
    if (retained_bindings) |bindings| for (prepared.routes) |participant| {
        if (bindings.get(participant.table_name)) |expected| {
            if (!std.meta.eql(expected, participant.owner.table_binding)) return error.SourceBindingConflict;
        } else if (participant.owner.group_id != authority.owner.group_id or
            !std.mem.eql(u8, participant.table_name, authority.table_name)) return error.SourceBindingConflict;
    };
    if (current.native_bootstrap_checkpoint != null) {
        const lifecycle = snapshot orelse return error.SourceBindingConflict;
        try lifecycle.requireBind();
        if (!lifecycle.native_bootstrap_certified or
            !std.meta.eql(lifecycle.spec, (try @import("../metadata/source_scope_binding.zig").spec(current)).?))
            return error.SourceBindingConflict;
        const Service = @typeInfo(@TypeOf(svc)).pointer.child;
        if (comptime !@hasDecl(Service, "sealNativeRootProducerCohort")) return error.ChangefeedCapabilityUnsupported;
        for (prepared.routes) |participant| {
            try svc.sealNativeRootProducerCohort(participant.table_name, participant.owner, context);
        }
        for (prepared.routes) |participant| {
            try admission.requireScope(a, participant.fence, participant.table_name, .{
                .version = 1,
                .owner = participant.owner,
                .spec = lifecycle.spec,
                .minimum_metadata_index = lifecycle.cut.index,
                .action = .bind,
            }, context);
        }
    }
    const route = prepared.routes[prepared.coordinator_index];
    if (current.pending != null and !replanning) {
        const pending = current.pending.?;
        const record = ledger.current.?;
        var original = try @import("source_destination_admission.zig").Grant.init(a, binding, pending, record);
        defer original.deinit();
        const bytes = try prepared.plan.encodeFrozen(a);
        defer a.free(bytes);
        const transfer = try original.manifest.value.transfer(route.fence, admission.artifacts);
        const stamp = try transfer.seal(a, record, bytes, context);
        return mutate(svc, a, binding, catalog_digest, current, .{ .seal_artifact = .{ .reservation_digest = record.reservation, .stamp = stamp } }, context);
    }

    const quota = try admission.artifacts.observations.read(a, route.fence, authority.table_name, .{
        .version = 1,
        .source_owner = route.owner,
        .query = .{ .root = try @import("../data/source_plan_entry.zig").rootFor(route.owner), .minimum_applied_index = 1 },
    }, context);
    const commit_version = std.math.add(u64, accepted_at, 1) catch return error.InvalidTxnRecord;
    var frozen = try @import("source_destination_plan.zig").Frozen.init(a, &prepared.plan, authority, quota, commit_version);
    defer frozen.deinit();
    // Existing scoped sources can keep using their original delivery
    // contract until their deployment has a shared spool. Replans always
    // retain the replacement payload.
    var retained = admission.retained_payload_store;
    if (replanning and retained == null) return error.SourcePayloadStorageUnavailable;
    var pinned: ?std.json.Parsed(source.State) = null;
    defer if (pinned) |*pin| pin.deinit();
    var selected_plan: ?@import("../metadata/source_delivery.zig").Plan = null;
    if (retained) |*store| {
        const legacy_manifest = frozen.manifest;
        const legacy_encoded = frozen.encoded_manifest;
        const spool_token = std.math.add(u64, current.revision, 1) catch return error.SourceReceiptExpired;
        try frozen.bindRetention(store, spool_token);
        const retained_plan = try frozen.manifest.deliveryPlan(a, frozen.encoded_manifest);
        pinned = mutateConfirmed(svc, a, binding, catalog_digest, current, .{
            .pin_payload_prewrite = .{ .digest = retained_plan.digest, .bytes = retained_plan.manifest },
        }, context) catch |err| switch (err) {
            error.TableTopologyProtocolUpgradeRequired => if (replanning) return err else null,
            else => return err,
        };
        if (pinned != null) {
            const cancellation: @import("source_payload_retention.zig").Cancellation = .{ .context = context };
            try frozen.manifest.retained_payload.?.put(store, frozen.bytes, cancellation.token());
            selected_plan = retained_plan;
        } else {
            frozen.manifest = legacy_manifest;
            frozen.encoded_manifest = legacy_encoded;
        }
    }
    const plan = selected_plan orelse try frozen.manifest.deliveryPlan(a, frozen.encoded_manifest);
    const mutation: source.Mutation = if (replanning) .{ .replan = .{
        .reservation_digest = original_id.?,
        .plan_digest = plan.digest,
        .transaction_id = txn_id,
        .delivery_manifest = plan.manifest,
        .not_admitted_receipt = replan_receipt.?,
        .artifact = plan.artifact,
        .retain_manifest = true,
        .retain_payload = pinned != null,
    } } else .{ .reserve = .{
        .sequence = sequence,
        .batch_id = input.batch_id,
        .checkpoint = input.checkpoint,
        .source_commit_at_ms = input.source_commit_at_ms,
        .expected_checkpoint = previous,
        .accepted_at_ns = accepted_at,
        .payload_digest = input.payload_digest,
        .plan_digest = plan.digest,
        .transaction_id = txn_id,
        .destination = .native,
        .delivery_manifest = plan.manifest,
        .artifact = plan.artifact,
        .retain_manifest = true,
        .retain_payload = pinned != null,
    } };
    var reserved = try mutateConfirmed(svc, a, binding, catalog_digest, if (pinned) |pin| pin.value else current, mutation, context);
    defer reserved.deinit();
    if (reserved.value.closing or reserved.value.retired or
        !std.meta.eql(reserved.value.scope, @as(?source.Scope, binding))) return error.SourceBindingConflict;
    if (reserved.value.checkpoint_transfer_target != null) return error.SourcePendingWork;
    const pending = reserved.value.pending orelse return error.SourceOutcomeUnresolved;
    const record = reserved.value.artifact_control.?.current orelse return error.SourceOutcomeUnresolved;
    if (!std.meta.eql(pending.plan_digest, plan.digest) or !std.meta.eql(record.reservation, pending.identity(binding)))
        return error.SourceTransactionIdentityConflict;
    const transfer = try frozen.manifest.transfer(route.fence, admission.artifacts);
    const stamp = try transfer.seal(a, record, frozen.bytes, context);
    try mutate(svc, a, binding, catalog_digest, reserved.value, .{ .seal_artifact = .{ .reservation_digest = record.reservation, .stamp = stamp } }, context);
}
