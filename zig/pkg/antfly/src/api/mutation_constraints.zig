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

//! Constraint decisions for stateless mutations. This layer owns
//! reservations, duplicate arbitration, and typed rejection receipts.
//! Replication adapters and the prepared transaction executor never
//! translate a failed proposal into an attempt at a different mutation.

const std = @import("std");
const local = @import("antfly_local_sources");
const registry = @import("../system_catalog/prepared_transactions.zig");
const distributed = @import("distributed_txn.zig");
const http = @import("antfly_source_root").antfly_sources.http_server;
const coordinator = @import("sql/session/prepared_coordinator.zig");
const Registry = coordinator.Registry;
const ParticipantTransport = coordinator.ParticipantTransport;
const A = std.mem.Allocator;

fn identifiedGraphOutcome(decision: registry.Decision, participant_count: usize) !distributed.CommitOutcome {
    if (decision.status == .committed) return .{ .committed = .{ .participant_count = participant_count } };
    if (decision.graph_cycle) return error.GraphCycle;
    return error.TransactionPrepareAbortedUnavailable;
}

fn graphReceiptOutcome(source: *const Registry, request: registry.GraphRequest, receipt: registry.GraphReceipt, expected: ?registry.Owner) !distributed.CommitOutcome {
    // An initial retry can discover a winning admission. Once recovery has
    // selected a pending job, only its own terminal receipt can finish it.
    if (expected) |owner| if (!receipt.owner.eql(owner)) return error.CommitDecisionUnknown;
    receipt.requireRequest(request, source.actor.principal(), source.database_id) catch |err| return switch (err) {
        error.ExternalTransactionDecisionChanged => error.RequestConflict,
        else => err,
    };
    if (receipt.participant_count == 0) return error.IdentifiedGraphIndexRemoved;
    return identifiedGraphOutcome(receipt.decision, receipt.participant_count);
}

fn resumeIdentifiedGraph(source: *Registry, a: A, request: registry.GraphRequest, cut: registry.Snapshot) !?distributed.CommitOutcome {
    if (cut.graph_receipt) |receipt| return try graphReceiptOutcome(source, request, receipt, null);
    if (cut.records.len == 0) return null;
    if (cut.records.len != 1) return error.InvalidSqlBackendResponse;
    const pending = cut.records[0];
    if (!pending.identity.principal.eql(source.actor.principal()) or pending.identity.database_id != source.database_id) return error.Forbidden;
    if (!std.meta.eql(pending.identity.graph_request orelse return error.InvalidSqlBackendResponse, request)) return error.RequestConflict;
    const owner = try pending.identity.owner(a);
    var transport: ParticipantTransport = undefined;
    const deadline = try source.context.platformDeadline();
    try transport.init(source.server, deadline.deadline_ns);
    const recovered = distributed.recoverExternalTransaction(a, transport.worker(), source.authority(), owner, @import("antfly_platform").time.realtimeNs(), .{
        .fanout_io = source.server.sharedApiIo(),
        .external_deadline_ns = deadline.deadline_ns,
    }) catch {
        const refreshed = source.snapshot(a, .{ .graph_request = owner.operation_id }) catch return error.CommitDecisionUnknown;
        if (refreshed.graph_receipt) |receipt| return try graphReceiptOutcome(source, request, receipt, owner);
        return error.CommitDecisionUnknown;
    };
    if (recovered.phase != .retired or recovered.decision == null) return error.CommitDecisionUnknown;
    return try identifiedGraphOutcome(recovered.decision.?, recovered.participants.len);
}

fn closeReservation(source: *Registry, a: A, request: registry.GraphRequest, table: u64, cut: registry.Snapshot, nonce: [16]u8) !?distributed.CommitOutcome {
    if (source.submit(a, .{
        .admission = .{ .nonce = nonce, .head = cut.head },
        .incarnation = cut.incarnation,
        .actor = source.actor,
        .database_id = source.database_id,
        .operation = .{ .reject_unadmitted_graph = .{
            .graph_request = request,
            .table_id = table,
            .decision_version = try distributed.commitVersion(@import("antfly_platform").time.realtimeNs()),
        } },
    })) |result| {
        if (!result.no_op) return error.IdentifiedGraphIndexRemoved;
    } else |err| switch (err) {
        error.ExternalTransactionDecisionChanged, error.CatalogGenerationChanged, error.MetadataMutationOutcomeUnknown => {},
        else => return err,
    }
    // A no-op means another caller already published a matching decision.
    // It may be a commit or cycle rejection. The receipt alone tells us.
    const winner = source.snapshot(a, .{ .graph_request = request.operationId() }) catch return error.CommitDecisionUnknown;
    if (!std.meta.eql(winner.incarnation, cut.incarnation)) return error.CommitDecisionUnknown;
    return try resumeIdentifiedGraph(source, a, request, winner) orelse error.CommitDecisionUnknown;
}

const ParticipantPlan = local.api_local_table_writes.ParticipantPlan;

pub fn planMutation(
    server: *http.ApiHttpServer,
    a: A,
    context: local.api_operation.RequestContext,
    tables: []const distributed.TableCommitRequest,
) !ParticipantPlan {
    if (server.cfg.dag_preparation == null) return .{};
    const catalog = server.catalogSource();
    return catalog.planParticipants(a, tables, catalog.requestBudget(context)) catch |err| return distributed.preDispatchRoutingError(err, .{});
}

/// A historical receipt takes precedence over today's participant plan.
/// An applied reservation binds both the original table and source group.
/// The original authority resolves it even after a constraint drop.
pub fn commitPlannedMutation(
    server: *http.ApiHttpServer,
    writer: local.api_local_table_writes.TableWriteSource,
    a: A,
    user: ?http.AuthenticatedIdentity,
    context: local.api_operation.RequestContext,
    tables: []const distributed.TableCommitRequest,
    sync: local.storage_db_types.SyncLevel,
    plan: *ParticipantPlan,
) !?distributed.CommitOutcome {
    const external = plan.needsAuthority();
    const registry_available = server.cfg.dag_preparation != null and (external or server.cfg.deployment_mode != .standalone);
    if (!external and context.batch_identity == null) return error.InvalidTxnRequest;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const scratch = arena.allocator();
    // A plain identified document write may be authorized by a trusted
    // principal with no SQL user incarnation. Its receipt still has to be
    // checked against earlier graph reservations, including removed indexes.
    // Only bind a registry actor when the request actually has graph work.
    const recovery = @import("sql/recovery/authorization_recovery.zig");
    var authority: ?Registry = if (registry_available and external) .{
        .server = server,
        .context = context,
        .database_id = 1,
        .actor = try recovery.actor(server, user),
    } else null;
    const reservation: ?Reservation = if (context.batch_identity) |key| ordered: {
        var probe: Registry = .{ .server = server, .context = context, .database_id = 1 };
        const observed: ?struct { request: registry.GraphRequest, incarnation: [16]u8 } = if (registry_available) lookup: {
            const source = if (authority) |*active| active else &probe;
            const doc = try local.api_local_table_writes.identifyDocument(scratch, tables, sync, key);
            const identity: registry.GraphRequest = .{ .shard_group = key.group, .request_id = key.id, .fingerprint = doc.receipt.digest };
            const cut = source.snapshot(scratch, .{ .graph_request = identity.operationId() }) catch |err| return if (external) err else error.CommitDecisionUnknown;
            if (cut.graph_receipt != null or cut.records.len != 0) {
                if (!external) source.actor = try recovery.actor(server, user);
                return try resumeIdentifiedGraph(source, scratch, identity, cut) orelse error.CommitDecisionUnknown;
            }
            break :lookup .{ .request = identity, .incarnation = cut.incarnation };
        } else null;
        const result = writer.orderIdentified(scratch, tables, context, plan.intent()) catch |err| {
            if (external and err == error.RaftBatchWriteOutcomeUnknown) return error.CommitDecisionUnknown;
            return err;
        };
        switch (result) {
            .complete => |outcome| return outcome,
            .reserved => |table_id| {
                const prior = observed orelse return error.CommitDecisionUnknown;
                if (!external) {
                    probe.actor = try recovery.actor(server, user);
                    authority = probe;
                }
                break :ordered .{ .request = prior.request, .incarnation = prior.incarnation, .table_id = table_id, .name = tables[0].table_name };
            },
        }
    } else null;
    const source = if (authority) |*value| value else return error.GraphConstraintNotReady;
    if (!external) {
        const held = reservation orelse return error.InvalidTxnRequest;
        return try held.rejectIfRemoved(source, scratch) orelse error.CommitDecisionUnknown;
    }
    var id: [16]u8 = undefined;
    if (reservation) |held| {
        id = held.request.operationId();
    } else try server.embedding_provider_runtime.io.randomSecure(&id);

    const operation: Plan = .{ .dag = .{ .participants = plan, .reservation = reservation } };
    var cohort = prepareParticipants(server, scratch, tables, id, &context) catch |err| {
        const held = reservation orelse return distributed.preDispatchRoutingError(err, .{});
        return try held.rejectIfRemoved(source, scratch) orelse err;
    };
    defer cohort.deinit(scratch);
    return coordinator.commitStateless(source, scratch, tables, sync, id, &cohort, operation);
}

pub fn isMixedStatement(manifest: []const registry.Participant) !bool {
    var marked: usize = 0;
    for (manifest) |part| {
        if (part.route.statement_timeline != null) {
            marked += 1;
        } else if (part.route.requires_statement_timeline) return error.IncompatibleTimeline;
    }
    return marked != 0 and marked != manifest.len;
}

/// Return null only before admission, when the ordinary coordinator owns
/// the entire roster. A mixed roster needs the prepared registry to order
/// all mutations while collecting time votes only from timeline ranges.
pub fn commitMixedIfNeeded(
    server: *http.ApiHttpServer,
    a: A,
    context: local.api_operation.RequestContext,
    actor: registry.Actor,
    tables: []const distributed.TableCommitRequest,
) !?distributed.CommitOutcome {
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const scratch = arena.allocator();
    var id: [16]u8 = undefined;
    try server.embedding_provider_runtime.io.randomSecure(&id);
    var cohort = prepareParticipants(server, scratch, tables, id, &context) catch |err|
        return distributed.preDispatchRoutingError(err, .{});
    defer cohort.deinit(scratch);
    if (!try isMixedStatement(cohort.manifest)) return null;
    try context.ensureActive();
    var source: Registry = .{ .server = server, .context = context, .database_id = 1, .actor = actor };
    return try coordinator.commitStateless(&source, scratch, tables, .write, id, &cohort, .mixed_statement) orelse
        error.CommitDecisionUnknown;
}

pub fn prepareParticipants(server: *http.ApiHttpServer, a: A, tables: []const distributed.TableCommitRequest, id: [16]u8, context: *const local.api_operation.RequestContext) !distributed.ExternalPreparation {
    return distributed.ExternalPreparation.initWithDagDiscovery(a, server.catalogSource(), tables, .{
        .port = if (server.cfg.dag_preparation) |preparation| preparation.discover else null,
        .transaction = id,
        .context = context,
    });
}

/// Only the physical table that durably reserved this identity can reject
/// it. A newer routing snapshot by itself is never a terminal outcome.
const Reservation = struct {
    request: registry.GraphRequest,
    incarnation: [16]u8,
    table_id: u64,
    name: []const u8,

    // A new catalog can independently reuse both the table and request
    // IDs. Check the original realm before acting on even a valid winner.
    fn requireCatalog(self: Reservation, cut: registry.Snapshot) !void {
        if (!std.meta.eql(self.incarnation, cut.incarnation)) return error.CommitDecisionUnknown;
    }

    /// The catalog compares the exact shard and table under its writer and
    /// arbitrates the rejection against any concurrently admitted coordinator.
    fn rejectIfRemoved(self: Reservation, source: *Registry, a: A) !?distributed.CommitOutcome {
        const catalog = source.server.catalogSource();
        const deadline = catalog.deadlineFrom(.{ .deadline_ns = source.context.deadline_ns, .io = source.context.deadline_io });
        var routing = (try @import("table_catalog.zig").authoritativeTableRoutingSnapshot(a, catalog, self.name, deadline)) orelse return null;
        defer routing.deinit(a);
        if (!std.meta.eql(routing.snapshot.value.metadata_incarnation, @as(?[32]u8, std.fmt.bytesToHex(self.incarnation, .lower)))) return error.CommitDecisionUnknown;
        if (routing.table_id != self.table_id or routing.has_dag) return null;
        for (routing.ranges) |range| {
            if (range.group_id == self.request.shard_group) break;
        } else return error.TopologyChanged;
        const cut = try source.snapshot(a, .{ .graph_request = self.request.operationId() });
        try self.requireCatalog(cut);
        if (try resumeIdentifiedGraph(source, a, self.request, cut)) |winner| return winner;
        var nonce: [16]u8 = undefined;
        try source.server.embedding_provider_runtime.io.randomSecure(&nonce);
        return closeReservation(source, a, self.request, self.table_id, cut, nonce);
    }
};

/// One stateless decision protocol. Each constraint supplies the key,
/// admission evidence, and terminal interpretation. Participant execution,
/// durability and recovery are common to every plan.
pub const Plan = union(enum) {
    activation,
    mixed_statement,
    dag: struct { participants: *ParticipantPlan, reservation: ?Reservation },

    fn claim(self: Plan) ?Reservation {
        return switch (self) {
            .activation, .mixed_statement => null,
            .dag => |graph| graph.reservation,
        };
    }

    pub fn lookup(self: Plan, id: [16]u8) registry.Read {
        if (self.claim()) |held| return .{ .graph_request = held.request.operationId() };
        return .{ .operation = id };
    }

    pub fn bind(self: Plan, base: registry.Identity) registry.Identity {
        var identity = base;
        switch (self) {
            .activation => identity.kind = .relational_activation,
            .mixed_statement => identity.kind = .mixed_statement,
            .dag => |graph| {
                identity.kind = .graph_commit;
                if (graph.reservation) |held| identity.graph_request = held.request;
            },
        }
        return identity;
    }

    pub fn retainsOutcome(self: Plan) bool {
        return self.claim() != null;
    }

    /// Recheck the registry after reservation. A concurrent caller can
    /// finish the request between the first lookup and participant discovery.
    pub fn admit(self: Plan, source: *Registry, a: A, cut: registry.Snapshot, manifest: []const registry.Participant) !?distributed.CommitOutcome {
        if (self.claim()) |held| {
            try held.requireCatalog(cut);
            if (try resumeIdentifiedGraph(source, a, held.request, cut)) |outcome| return outcome;
        }
        if (cut.records.len != 0 or cut.receipts.len != 0) return error.PreDispatchDecisionAdmissionUnavailable;
        switch (self) {
            .activation, .mixed_statement => {},
            .dag => |graph| {
                const owner: ?ParticipantPlan.Claim = if (graph.reservation) |held| .{ .table = held.table_id, .group = held.request.shard_group } else null;
                graph.participants.validate(manifest, owner) catch |err| {
                    if (graph.reservation) |held| if (try held.rejectIfRemoved(source, a)) |outcome| return outcome;
                    return err;
                };
            },
        }
        return null;
    }

    pub fn bindsHistory(self: Plan) bool {
        return switch (self) {
            .activation => false,
            .dag, .mixed_statement => true,
        };
    }

    /// On reply loss first try the terminal receipt, then resolve a competing
    /// owner. Only the coordinator may abort its own undecided preparation.
    pub fn reconcile(self: Plan, source: *Registry, a: A, observed: registry.Snapshot, owner: registry.Owner, preparation_error: ?anyerror) !?distributed.CommitOutcome {
        const held = self.claim() orelse return null;
        try held.requireCatalog(observed);
        if (observed.graph_receipt) |receipt| {
            // A competing admission may have won before we prepared. After
            // successful PREPARE, delivery can only finish our sealed job.
            return try graphReceiptOutcome(source, held.request, receipt, if (preparation_error == null) owner else null);
        }
        const err = preparation_error orelse return null;
        if (observed.records.len == 0) {
            if (try held.rejectIfRemoved(source, a)) |outcome| return outcome;
            if (err == error.MetadataMutationOutcomeUnknown) return error.CommitDecisionUnknown;
            return err;
        }
        return resumeIdentifiedGraph(source, a, held.request, observed);
    }

    pub fn abortAction(self: Plan, cause: anyerror, version: u64) registry.Action {
        if (self.retainsOutcome() and (cause == error.GraphCycle or cause == error.TransactionPrepareAbortedGraphCycle))
            return .{ .reject_graph_cycle = version };
        return .{ .abort = version };
    }

    pub fn afterAbort(self: Plan, decision: registry.Decision, participant_count: usize, cause: anyerror) !distributed.CommitOutcome {
        if (self.retainsOutcome()) return identifiedGraphOutcome(decision, participant_count);
        return switch (cause) {
            error.IntentConflict => if (self == .dag) error.GraphConstraintBusy else cause,
            // The participant may have prepared, but the authoritative
            // catalog abort makes it impossible for it to commit.
            error.RaftBatchWriteOutcomeUnknown, error.RaftBatchWriteTransportOutcomeUnknown => error.TransactionPrepareAbortedUnavailable,
            else => distributed.prepareFailureAfterAbort(cause),
        };
    }
};

/// These stateless formats have no publication-capture participant.
pub fn validatePublication(manifest: []const registry.Participant) !void {
    for (manifest) |part| if (part.publication_capture != null) return error.GraphConstraintNotReady;
}

/// Stable identities must always reconcile a competing reservation.
pub fn mayReuseAdmission(identity: registry.Identity) bool {
    return identity.kind == .graph_commit and identity.graph_request == null;
}

/// Only the scheduled source can wake delivery for an externally
/// constrained write. The registry still fences every durable step.
pub const Delivery = struct {
    general: bool,
    resolver: ?distributed.DagSourceResolver,

    pub fn init(server: *http.ApiHttpServer, general: bool) ?Delivery {
        const resolver = if (server.mutationBackgroundExecutionPermitted()) server.cfg.dag_source_resolver else null;
        if (!general and resolver == null) return null;
        return .{ .general = general, .resolver = resolver };
    }

    pub fn select(self: Delivery, record: registry.Record, context: *local.api_operation.RequestContext) !bool {
        if (record.identity.kind != .graph_commit) return self.general;
        const resolver = self.resolver orelse return false;
        const source = for (record.participants) |member| {
            if (member.dag) |dag| if (dag.capturesSource()) break member;
        } else return error.InvalidCatalogRecord;
        if (!try resolver.maySchedule(source.route.route.group_id)) return false;
        context.deadline_ns = @import("antfly_platform").time.monotonicNs() +| 5 * std.time.ns_per_s;
        return true;
    }
};

test "mutation constraint plan replays the sealed receipt before admission and after a lost decision" {
    const a = std.testing.allocator;
    const server = try a.create(http.ApiHttpServer);
    defer a.destroy(server);
    var source: Registry = .{ .server = server, .context = .{}, .database_id = 1 };
    var participants: ParticipantPlan = .{};
    defer participants.deinit(a);
    const request: registry.GraphRequest = .{ .shard_group = 9, .request_id = 45, .fingerprint = @splat(7) };
    const realm: [16]u8 = @splat(4);
    const plan: Plan = .{ .dag = .{ .participants = &participants, .reservation = .{ .request = request, .incarnation = realm, .name = "docs", .table_id = 3 } } };
    const id = request.operationId();
    const hex = std.fmt.bytesToHex(realm, .lower);
    const identity = plan.bind(.{
        .gid = "",
        .database_id = 1,
        .principal = .bootstrap,
        .txn_id = id,
        .operation_id = id,
        .metadata_incarnation = hex,
        .begin_timestamp = 10,
        .expires_at_unix_ns = 100,
        .plan_digest = @splat(5),
        .manifest_digest = @splat(6),
    });
    try std.testing.expect(identity.kind == .graph_commit);
    try std.testing.expectEqualDeep(request, identity.graph_request.?);
    try std.testing.expect(!mayReuseAdmission(identity));
    var cut: registry.Snapshot = .{
        .incarnation = realm,
        .head = 2,
        .active = 0,
        .records = &.{},
        .graph_receipt = .{
            .owner = .{ .metadata_incarnation = hex, .operation_id = id, .admission_digest = @splat(3), .expires_at_unix_ns = 100 },
            .principal = .bootstrap,
            .database_id = 1,
            .request = request,
            .participant_count = 3,
            .decision = .{ .status = .committed, .version = 11 },
        },
    };
    try cut.validateRequestLookup(plan.lookup(id));
    try std.testing.expectError(error.InvalidSqlBackendResponse, cut.validateRequestLookup(.{ .operation = id }));
    // The source no longer has an authority in the current plan. Nothing
    // should consult it or execute another mutation once the receipt wins.
    const prior = (try plan.admit(&source, a, cut, &.{})).?;
    try std.testing.expectEqual(3, prior.committed.participant_count);
    var new_catalog = cut;
    new_catalog.incarnation[0] ^= 1;
    new_catalog.graph_receipt.?.owner.metadata_incarnation = std.fmt.bytesToHex(new_catalog.incarnation, .lower);
    try new_catalog.validateRequestLookup(plan.lookup(id));
    try std.testing.expectError(error.CommitDecisionUnknown, plan.admit(&source, a, new_catalog, &.{}));
    try std.testing.expectError(error.CommitDecisionUnknown, plan.reconcile(&source, a, new_catalog, cut.graph_receipt.?.owner, error.MetadataMutationOutcomeUnknown));
    new_catalog.graph_receipt = null;
    try std.testing.expectError(error.CommitDecisionUnknown, plan.admit(&source, a, new_catalog, &.{}));
    const owner = cut.graph_receipt.?.owner;
    try std.testing.expectEqualDeep(prior, try graphReceiptOutcome(&source, request, cut.graph_receipt.?, owner));
    var replaced = owner;
    replaced.admission_digest[0] ^= 1;
    try std.testing.expectError(error.CommitDecisionUnknown, graphReceiptOutcome(&source, request, cut.graph_receipt.?, replaced));
    try std.testing.expectEqualDeep(prior, (try plan.reconcile(&source, a, cut, owner, null)).?);
    try std.testing.expectError(error.CommitDecisionUnknown, plan.reconcile(&source, a, cut, replaced, null));
    try std.testing.expectEqualDeep(prior, (try plan.reconcile(&source, a, cut, replaced, error.MetadataMutationOutcomeUnknown)).?);
    source.database_id = 2;
    try std.testing.expectError(error.Forbidden, plan.admit(&source, a, cut, &.{}));
    source.database_id = 1;
    cut.graph_receipt.?.request.fingerprint = @splat(8);
    try std.testing.expectError(error.RequestConflict, plan.reconcile(&source, a, cut, owner, null));
    cut.graph_receipt.?.request = request;
    cut.graph_receipt.?.decision = .{ .status = .aborted, .version = 11, .graph_cycle = true };
    try std.testing.expectError(error.GraphCycle, plan.admit(&source, a, cut, &.{}));
    try std.testing.expectError(error.CommitDecisionUnknown, graphReceiptOutcome(&source, request, cut.graph_receipt.?, replaced));
    cut.graph_receipt.?.decision.graph_cycle = false;
    cut.graph_receipt.?.participant_count = 0;
    try std.testing.expectError(error.IdentifiedGraphIndexRemoved, plan.admit(&source, a, cut, &.{}));
}

test "mutation constraint plan only journals cycle rejection for a reserved identity" {
    var participants: ParticipantPlan = .{};
    defer participants.deinit(std.testing.allocator);
    const pending: Plan = .{ .dag = .{ .participants = &participants, .reservation = null } };
    const claim: Reservation = .{ .incarnation = @splat(4), .table_id = 2, .name = "docs", .request = .{ .shard_group = 9, .request_id = 45, .fingerprint = @splat(7) } };
    const keyed: Plan = .{ .dag = .{ .participants = &participants, .reservation = claim } };
    const activation: Plan = .activation;
    const aborted: registry.Decision = .{ .status = .aborted, .version = 10 };
    for ([_]anyerror{ error.GraphCycle, error.TransactionPrepareAbortedGraphCycle }) |err| {
        try std.testing.expectEqual(10, keyed.abortAction(err, 10).reject_graph_cycle);
        try std.testing.expectEqual(10, pending.abortAction(err, 10).abort);
        try std.testing.expectEqual(10, activation.abortAction(err, 10).abort);
    }
    try std.testing.expectEqual(10, keyed.abortAction(error.IntentConflict, 10).abort);
    try std.testing.expectError(error.TransactionPrepareAbortedUnavailable, pending.afterAbort(aborted, 2, error.HttpConnectionClosing));
    try std.testing.expectError(error.TransactionPrepareAbortedUnavailable, pending.afterAbort(aborted, 2, error.PreDecisionNotProposed));
    try std.testing.expectError(error.GraphCycle, pending.afterAbort(aborted, 2, error.GraphCycle));
    try std.testing.expectError(error.GraphConstraintBusy, pending.afterAbort(aborted, 1, error.IntentConflict));
    try std.testing.expectError(error.IntentConflict, activation.afterAbort(aborted, 1, error.IntentConflict));
    try std.testing.expectError(error.TransactionPrepareAbortedUnavailable, keyed.afterAbort(aborted, 1, error.GraphCycle));
    try std.testing.expectError(error.TransactionPrepareAbortedUnavailable, activation.afterAbort(aborted, 1, error.RaftBatchWriteOutcomeUnknown));
}

test "mutation constraint plan honors a receipt published while removing a reservation" {
    const Probe = struct {
        const request: registry.GraphRequest = .{ .shard_group = 7, .request_id = 42, .fingerprint = @splat(3) };
        const realm: [16]u8 = @splat(4);
        const absent: registry.Snapshot = .{ .incarnation = realm, .head = 5, .active = 0, .records = &.{} };
        result: enum { removed, prior_removal, committed, cycle, lost_reply, competing, replaced, empty, unknown },
        journal_reads: usize = 0,
        submissions: usize = 0,
        reads: usize = 0,

        fn status(_: *anyopaque) !@import("../metadata/api.zig").MetadataStatus {
            return error.TestUnexpectedResult;
        }

        fn catalog(raw: *anyopaque, alloc: A, _: local.api_operation.RequestContext, call: @import("../system_catalog/server_call.zig").Call) ![]u8 {
            const self: *@This() = @ptrCast(@alignCast(raw));
            switch (call) {
                .sql_prepared_mutate => |op| {
                    self.submissions += 1;
                    try std.testing.expectEqualDeep(request, op.operation.reject_unadmitted_graph.graph_request);
                    try std.testing.expectEqual(5, op.admission.head);
                    try std.testing.expectEqual(3, op.operation.reject_unadmitted_graph.table_id);
                    if (self.result == .lost_reply) return error.MetadataMutationOutcomeUnknown;
                    if (self.result == .competing) return error.ExternalTransactionDecisionChanged;
                    if (self.result == .replaced) return error.CatalogGenerationChanged;
                    const reply: registry.outcomes.Outcome = .{ .success = .{
                        .revision = 7,
                        .identity = null,
                        .removed = 0,
                        .no_op = self.result != .removed,
                    } };
                    return std.json.Stringify.valueAlloc(alloc, reply, .{});
                },
                .sql_prepared_outcome => |op| {
                    self.journal_reads += 1;
                    try std.testing.expectEqualDeep(request, op.operation.reject_unadmitted_graph.graph_request);
                    return alloc.dupe(u8, "null");
                },
                .sql_prepared_read => |lookup| {
                    self.reads += 1;
                    try std.testing.expectEqualDeep(request.operationId(), lookup.graph_request);
                    if (self.result == .unknown) return error.ReadUnavailable;
                    if (self.result == .empty) return std.json.Stringify.valueAlloc(alloc, absent, .{});
                    var winner = absent;
                    // A replacement catalog can issue a valid receipt for
                    // this key. It cannot settle the previous catalog's race.
                    if (self.result == .replaced) winner.incarnation[0] ^= 1;
                    winner.graph_receipt = .{
                        .owner = .{
                            .metadata_incarnation = std.fmt.bytesToHex(winner.incarnation, .lower),
                            .operation_id = request.operationId(),
                            .admission_digest = @splat(9),
                            .expires_at_unix_ns = 100,
                        },
                        .principal = .bootstrap,
                        .database_id = 1,
                        .request = request,
                        .participant_count = if (self.result == .prior_removal) 0 else 2,
                        .decision = .{
                            .status = if (self.result == .cycle or self.result == .prior_removal) .aborted else .committed,
                            .version = 8,
                            .graph_cycle = self.result == .cycle,
                        },
                    };
                    return std.json.Stringify.valueAlloc(alloc, winner, .{});
                },
                else => return error.TestUnexpectedResult,
            }
        }
    };

    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const server = try a.create(http.ApiHttpServer);
    for (std.enums.values(@FieldType(Probe, "result"))) |result| {
        var probe: Probe = .{ .result = result };
        server.source = .{ .ptr = &probe, .vtable = &.{ .status = Probe.status, .system_catalog = Probe.catalog } };
        var source: Registry = .{ .server = server, .context = .{}, .database_id = 1 };
        const outcome = closeReservation(&source, a, Probe.request, 3, Probe.absent, @splat(2));
        switch (result) {
            .removed, .prior_removal => try std.testing.expectError(error.IdentifiedGraphIndexRemoved, outcome),
            .committed, .lost_reply, .competing => try std.testing.expectEqual(2, (try outcome).?.committed.participant_count),
            .cycle => try std.testing.expectError(error.GraphCycle, outcome),
            .empty, .unknown, .replaced => try std.testing.expectError(error.CommitDecisionUnknown, outcome),
        }
        try std.testing.expectEqual(@as(usize, @intFromBool(result == .lost_reply)), probe.journal_reads);
        try std.testing.expectEqual(1, probe.submissions);
        try std.testing.expectEqual(@as(usize, @intFromBool(result != .removed)), probe.reads);
    }
}
