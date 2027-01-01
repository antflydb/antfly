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

//! Native data-lock transport. Only private owner ingress can construct these
//! controls. Each accepting leader replaces caller-supplied metadata cuts with
//! a fresh linearizable observation before it appends an ordinary owner entry.
const std = @import("std");
const record_reader = @import("antfly-json").records;
const local = @import("antfly_local_sources");
const native = local.storage_pessimistic_lock_control;
const authority = @import("../../../system_catalog/lock_authority.zig");
const Server = @import("antfly_source_root").antfly_sources.http_server.ApiHttpServer;
const operation = local.api_operation;
const A = std.mem.Allocator;

pub const FailedRootProof = @import("command_producer.zig").FailedRootProof;
pub const failed_root_path = @import("../../../internal/routes.zig").base ++ "/sql/failed-root-proof";
pub const failed_root_max_bytes = 4096;
pub const failed_root_timeout_ms = 3_000;

pub fn proveLocalFailedRoot(server: *Server, a: A, context: operation.RequestContext, proof: FailedRootProof) !bool {
    try proof.validate();
    if (proof.registration.lease.node != server.localSessionNodeId()) return false;
    const store = server.txn_sessions.durable orelse return error.SqlConnectionUnavailable;
    return proof.read(store, a, context);
}

fn proveFailedRoot(server: *Server, a: A, context: operation.RequestContext, proof: FailedRootProof) !bool {
    const origin = proof.registration.lease.node;
    if (origin == server.localSessionNodeId()) return proveLocalFailedRoot(server, a, context, proof);
    // The active SQL shell and its control intent may belong to the ingress
    // node's persistent session store. A receiving data leader has a fresh
    // catalog cut, but has to ask that exact issuer for the local half.
    const routes = @import("../../table_router.zig");
    var fallback = routes.CatalogBackedGroupRouter.init(server.catalogSource(), server.localSessionNodeId());
    const router = server.cfg.session_router orelse fallback.router();
    const uri = (try router.nodeBaseUri(a, origin)) orelse return error.GroupLeaderUnavailable;
    defer a.free(uri);
    var client = @import("../../http_client.zig").ApiHttpClient.init(a, server.cfg.session_executor orelse return error.Unavailable);
    _ = client.withInternalServiceAuth(server.cfg.internal_service_secret, server.cfg.internal_service_issuer);
    var cancellation = local.common_http_http_common.RequestCancellation.fromToken(context.cancellation);
    const timeout = @min((try context.remainingTimeoutMs()) orelse failed_root_timeout_ms, failed_root_timeout_ms);
    return client.fetchInternalControlReceipt(bool, uri, failed_root_path, failed_root_max_bytes, proof, timeout, &cancellation) catch |err| switch (err) {
        error.Canceled, error.Cancelled, error.DeadlineExceeded, error.OutOfMemory, error.Forbidden => return err,
        else => return error.GroupLeaderUnavailable,
    };
}

/// The API kernel owns both metadata authorization and failed-command/session
/// custody. Data runtimes borrow this operation through the opaque API boundary.
pub const AuthorizationInput = struct {
    alloc: A,
    context: operation.RequestContext,
    group: u64,
    table: []const u8,
    command: native.Command,
};

fn checkParticipant(cut: *const authority.Snapshot, group: u64, table: []const u8, admission: @FieldType(native.Command, "admission")) !native.Checked {
    const source = admission.source;
    if (cut.group != source.group or cut.standalone != source.standalone or !std.mem.eql(u8, &cut.incarnation, &source.lease.backend.incarnation)) return error.LockOwnerChanged;
    const enrolled = cut.participant orelse return error.LockOwnerChanged;
    if (group == 0 or group != admission.binding.namespace.group or !std.mem.eql(u8, enrolled.spec.table_name, table) or enrolled.spec.route.route.group_id != group) return error.IdentityNamespaceMismatch;
    const checked: native.Checked = .{ .source = cut.scope orelse return error.LockOwnerChanged, .participant = enrolled, .admitted_at_ms = @intCast(@max(1, @divFloor(@import("antfly_platform").time.realtimeNs(), std.time.ns_per_ms))) };
    try checked.validate(admission);
    return checked;
}

pub fn authorize(server: *Server, a: A, context: operation.RequestContext, group: u64, table: []const u8, input: native.Command) !native.Command {
    try input.validate();
    if (group == 0 or input.admission.binding.namespace.group != group) return error.IdentityNamespaceMismatch;
    var result = input;
    if (input.retirement_control != null) {
        if (input.operation != .close) return error.InvalidLockScope;
        const work = try abandonedWork(server, a, context, input.admission, .{ .child = .{ .group = input.admission.source.group, .table = input.admission.binding.identity.table_id, .id = input.retirement_control.?.scope_id }, .generation = input.admission.generation });
        const canonical = work orelse return error.LockOwnerChanged;
        if (!std.mem.eql(u8, canonical.control.participant.spec.table_name, table) or canonical.control.route.route.group_id != group) return error.IdentityNamespaceMismatch;
        var supplied = input.admission;
        supplied.source.lease.expires_at_ms = canonical.control.participant.admission.source.lease.expires_at_ms;
        if (!std.meta.eql(supplied, canonical.control.participant.admission)) return error.LockOwnerChanged;
        return .{ .admission = canonical.control.participant.admission, .retirement_control = canonical.control, .operation = .close };
    }
    // Prepared commands are authorized by the receiving native frozen 2PC
    // reference. They cannot depend on a surviving connection or metadata IO.
    if (input.operation == .prepare or input.operation == .resolve) {
        // Already sealed controls are handled directly by the native owner.
        // Only a canonical ABORT may bootstrap a missing lock reference.
        if (input.native_control != null and input.operation == .resolve)
            try requireAbortedReference(server, a, context, table, input);
        result.checked = null;
        return result;
    }
    const control_context = controlContext(context);
    try control_context.ensureActive();
    const source = input.admission.source;
    const cut = try readLockSnapshot(server, a, control_context, .{
        .incarnation = source.lease.backend.incarnation,
        .standalone = source.standalone,
        .actor = .{ .session_user = .bootstrap, .credential = "" },
        .database = source.lease.database,
        .backend = source.lease.backend,
        .participant = .{ .generation = input.admission.generation },
        .failed_root = if (input.operation == .bound_control and input.operation.bound_control.failed_root) .{
            .transaction = input.admission.transaction,
            .command = input.admission.parent_command,
            .nonce = input.operation.bound_control.nonce,
        } else null,
    }, 32768);
    result.checked = try checkParticipant(&cut, group, table, input.admission);
    if (input.operation != .close) try result.checked.?.requireExecuting(input.admission);
    if (input.operation == .bound_control and input.operation.bound_control.failed_root) {
        if (cut.failed_root_verified != true and !try proveFailedRoot(server, a, control_context, .{
            .registration = result.checked.?.source.registration,
            .transaction = input.admission.transaction,
            .command = input.admission.parent_command,
            .nonce = input.operation.bound_control.nonce,
        })) return error.InvalidLockScope;
        try control_context.ensureActive();
        // Sample after the owner read so the command cannot borrow an expired
        // source lease from the earlier catalog cut.
        result.checked.?.admitted_at_ms = @intCast(@max(1, @divFloor(@import("antfly_platform").time.realtimeNs(), std.time.ns_per_ms)));
        try result.checked.?.requireExecuting(input.admission);
        result.checked.?.failed_transaction = true;
    }
    return result;
}

pub fn submit(server: *Server, a: A, context: operation.RequestContext, table: []const u8, input: native.Command) !void {
    var attempt: u4 = 0;
    while (true) {
        try context.ensureActive();
        return submitOnce(server, a, context, table, input) catch |err| {
            if (!retryOwnerAdmission(err)) {
                // BEGIN is bound to one registration, transaction and serial.
                // A lost reply can leave that command open. Read its owner
                // before redelivery and never reissue a row or lock effect.
                if (input.operation != .begin or context.deadline_ns == null or
                    (!transientLockRead(context, err) and err != error.RaftBatchWriteOutcomeUnknown)) return err;
                try context.ensureActive();
                const snapshot = observe(server, a, context, table, .{ .admission = input.admission }) catch return err;
                if (try observedBegin(input.admission, snapshot.scope)) return;
            }
            if (attempt == 8) return err;
            try pauseAdmission(server, context, attempt);
            attempt += 1;
            continue;
        };
    }
}

fn observedBegin(admission: @FieldType(native.Command, "admission"), scope: ?authority.scopes.Record) !bool {
    const current = scope orelse return false;
    try admission.requireRegistration(current.registration);
    const expected = try admission.command();
    if (current.state != .active or current.releasing or current.next_command != expected.sequence) return error.LockOwnerChanged;
    const active = current.command orelse return false;
    if (!std.meta.eql(active, expected)) return error.LockEffectChanged;
    return true;
}

fn transientLockRead(context: operation.RequestContext, err: anyerror) bool {
    if (err == error.Timeout) return context.deadline_ns != null;
    return err == error.Unavailable or err == error.MetadataSnapshotUnavailable or err == error.CatalogRoutingSnapshotTimeout or
        @import("../../read_operational_errors.zig").normalizeDistributedQueryOperationalError(err) == error.DistributedQueryUnavailable;
}

fn retryOwnerAdmission(err: anyerror) bool {
    return err == error.StorageBusy or err == error.StorageReadTemporarilyUnavailable;
}
fn pauseAdmission(server: *Server, context: operation.RequestContext, attempt: u4) !void {
    try context.ensureActive();
    try server.embedding_provider_runtime.io.sleep(.fromMilliseconds(@as(i64, 1) << @min(attempt, 4)), .awake);
    try context.ensureActive();
}

// Delivery follows the admitted participant, never a fresh SQL name or a
// nonexistent DataRaft leader for a native-local relation.
fn requireAbortedReference(server: *Server, a: A, context: operation.RequestContext, table: []const u8, input: native.Command) !void {
    const registry = @import("../../../system_catalog/prepared_transactions.zig");
    const control = input.native_control orelse return error.ExternalTransactionDecisionChanged;
    var private = controlContext(context);
    private.setting_admin = true;
    try private.ensureActive();
    const bytes = try server.source.systemCatalog(a, private, .{ .sql_prepared_read = .{ .operation = control.owner.operation_id } });
    defer a.free(bytes);
    if (bytes.len > registry.max_bytes + 4096) return error.InvalidSqlBackendResponse;
    var parsed = try record_reader.parseFromSlice(registry.Snapshot, a, bytes, .{ .allocate = .alloc_always });
    defer parsed.deinit();
    if (parsed.value.records.len != 1 or !std.mem.eql(u8, &std.fmt.bytesToHex(parsed.value.incarnation, .lower), &control.owner.metadata_incarnation)) return error.ExternalTransactionDecisionChanged;
    const record = parsed.value.records[0];
    try record.validate(a);
    if (record.identity.session) |session| try session.requireRealm(parsed.value.standalone);
    const decision = record.decision orelse return error.CommitDecisionUnknown;
    if (decision.status != .aborted or !(try record.identity.owner(a)).eql(control.owner) or
        !std.mem.eql(u8, &record.identity.txn_id, &input.admission.transaction)) return error.ExternalTransactionDecisionChanged;
    for (record.participants) |part| {
        if (!std.mem.eql(u8, part.table_name, table)) continue;
        const ref = (try part.lockReference(record.identity, a)) orelse continue;
        if (!std.meta.eql(ref.admission, input.admission) or !std.meta.eql(ref.decision, control.decision)) continue;
        try @import("../../native_sql_lock_read.zig").requireSameRoute(part.route, control.route);
        return;
    }
    return error.ExternalTransactionDecisionChanged;
}

fn nativeRoute(server: *Server, a: A, context: operation.RequestContext, route: local.metadata_catalog_route_contract.CatalogRouteFence) !?@import("../../table_router.zig").GroupRoute {
    if (route.route.execution != .native_local) return null;
    const descriptor = route.route.execution.native_local;
    const host = descriptor.owner_node_id;
    const routes = @import("../../table_router.zig");
    var fallback = routes.CatalogBackedGroupRouter.init(server.catalogSource(), server.localSessionNodeId());
    const router = server.cfg.session_router orelse fallback.router();
    if (host == router.localNodeId()) return .local;
    return .{ .remote = .{ .node_id = host, .base_uri = (try server.source.nativeOwnerDataUri(a, host, descriptor.owner_store_id, context)) orelse return error.GroupLeaderUnavailable } };
}
fn controlFence(checked_input: ?native.Checked, captured: ?native.NativeControl, retirement: ?native.RetirementControl) ?local.metadata_catalog_route_contract.CatalogRouteFence {
    if (retirement) |control| return control.route;
    if (captured) |control| return control.route;
    const checked = checked_input orelse return null;
    return checked.participant.spec.route;
}
fn controlRoute(server: *Server, a: A, context: operation.RequestContext, group: u64, checked: ?native.Checked, captured: ?native.NativeControl, retirement: ?native.RetirementControl) !@import("../../table_router.zig").GroupRoute {
    if (controlFence(checked, captured, retirement)) |fence| {
        if (fence.route.group_id != group) return error.IdentityNamespaceMismatch;
        if (try nativeRoute(server, a, context, fence)) |route| return route;
    }
    const routes = @import("../../table_router.zig");
    const catalog = server.catalogSource();
    var fallback = routes.CatalogBackedGroupRouter.init(catalog, server.localSessionNodeId());
    const router = (server.cfg.session_router orelse fallback.router()).withBudget(.{
        .clock = .{ .deadline_ns = context.deadline_ns, .io = context.deadline_io },
        .cancellation = context.cancellation,
    });
    return (try routes.resolveGroupRoute(a, catalog, router, group, .prefer_leader)) orelse error.GroupLeaderUnavailable;
}

fn capturedReadSource(reads: local.api_table_read_source.TableReadSource, fence: ?local.metadata_catalog_route_contract.CatalogRouteFence, group: u64) !local.api_table_read_source.TableReadSource {
    var result = reads;
    if (fence) |value| if (value.route.execution == .native_local) {
        if (value.route.group_id != group) return error.IdentityNamespaceMismatch;
        result.route_fence = value;
    };
    return result;
}

fn submitOnce(server: *Server, a: A, context: operation.RequestContext, table: []const u8, input: native.Command) !void {
    const group = input.admission.binding.namespace.group;
    const checked = if (input.native_control != null) delivery: {
        // A serialized frozen control selects the receiving owner's private
        // probe, not an API-side ABORT adoption. Source checks the real current
        // image and stored Owner/Pin/Ref first; only a failed probe may invoke
        // authorize's canonical ABORT fallback. Ordinary sealed COMMIT must
        // reach that probe without being mistaken for missing-Ref adoption.
        try input.validate();
        break :delivery input;
    } else try authorize(server, a, context, group, table, input);
    const request: local.storage_db_types.BatchRequest = .{ .sql_lock = checked, .sync_level = .write };

    if (server.cfg.deployment_mode != .standalone) {
        // A data gateway can own a replicated batch writer without owning
        // this native table. Resolve the captured owner just as observe does.
        // Never submit locally after an uncertain remote delivery.
        const fence = controlFence(checked.checked, checked.native_control, checked.retirement_control);
        if (server.cfg.routed_raft_batch_writer == null or (fence != null and fence.?.route.execution == .native_local)) {
            var route = try controlRoute(server, a, context, group, checked.checked, checked.native_control, checked.retirement_control);
            defer route.deinit(a);
            if (route == .remote) return sendRemoteControl(server, a, context, route.remote.base_uri, group, table, request);
            if (server.cfg.routed_raft_batch_writer == null) return error.GroupLeaderUnavailable;
        }
    }

    if (server.cfg.routed_raft_batch_writer) |writer| {
        const forwarding = @import("../../internal_batch_forwarding.zig");
        // The data leader independently authorizes this strict private shape.
        // Phase-two delivery cannot depend on a mutable catalog revision.
        _ = (try writer.write(a, .transaction, group, table, request, .{
            .remaining_ms = @min((try context.remainingTimeoutMs()) orelse forwarding.max_remaining_ms, forwarding.max_remaining_ms),
            .forwards_remaining = forwarding.max_forwards,
            .campaign_allowed = false,
            .locally_originated = true,
        }, context)) orelse return error.GroupLeaderUnavailable;
    } else {
        const writes = server.table_writes orelse return error.UnsupportedOperation;
        _ = (try writes.batchGroupLocal(a, group, table, request)) orelse return error.GroupLeaderUnavailable;
    }
}

fn sendRemoteControl(server: *Server, a: A, context: operation.RequestContext, base_uri: []const u8, group: u64, table: []const u8, request: local.storage_db_types.BatchRequest) !void {
    const encoded = try local.api_internal_batch.encodeBatchRequest(a, request);
    defer a.free(encoded);
    var client = @import("../../http_client.zig").ApiHttpClient.init(a, server.cfg.session_executor orelse return error.UnsupportedOperation);
    _ = client.withInternalServiceAuth(server.cfg.internal_service_secret, server.cfg.internal_service_issuer);
    var cancellation = @import("../../../raft/transport/http_common.zig").RequestCancellation.fromToken(context.cancellation);
    const forwarding = @import("../../internal_batch_forwarding.zig");
    const remaining = @min((try context.remainingTimeoutMs()) orelse forwarding.max_remaining_ms, forwarding.max_remaining_ms);
    var response = client.fetchGroupBatchWithForwarding(base_uri, group, table, encoded, remaining, .{ .remaining_ms = remaining, .forwards_remaining = forwarding.max_forwards, .campaign_allowed = false }, &cancellation, null) catch |err| switch (err) {
        // Match the routed writer. Only BEGIN may reconcile this against
        // its exact registration before trying the same control again.
        error.RaftBatchWriteTransportOutcomeUnknown => return error.RaftBatchWriteOutcomeUnknown,
        else => return err,
    };
    defer response.deinit(a);
}

pub fn observe(server: *Server, a: A, context: operation.RequestContext, table: []const u8, query: native.Query) !native.Snapshot {
    return observeParticipant(server, a, context, table, query, null);
}

fn observeParticipant(server: *Server, a: A, context: operation.RequestContext, table: []const u8, query: native.Query, selected: ?*const authority.Snapshot) !native.Snapshot {
    var attempt: u4 = 0;
    while (true) {
        try context.ensureActive();
        return observeOnce(server, a, context, table, query, if (attempt == 0) selected else null) catch |err| {
            // Resume only the immutable native query, not SQL evaluation or
            // effect allocation. Owner publication can briefly fence a read
            // immediately after the preceding lock effect was committed.
            if ((!retryOwnerAdmission(err) and !transientLockRead(context, err)) or attempt == 8) return err;
            try pauseAdmission(server, context, attempt);
            attempt += 1;
            continue;
        };
    }
}

fn observeOnce(server: *Server, a: A, context: operation.RequestContext, table: []const u8, query: native.Query, selected: ?*const authority.Snapshot) !native.Snapshot {
    try context.ensureActive();
    // Readback has no lock effect; the closed-scope observation uses the same
    // metadata-authorized participant directory as cleanup, without requiring
    // an executing user statement or borrowing its connection owner.
    const admitted: ?native.Command = if (query.admission.purpose == .execution) blk: {
        const group = query.admission.binding.namespace.group;
        var input: native.Command = .{ .admission = query.admission, .retirement_control = query.retirement_control, .operation = .close };
        if (selected) |cut| {
            // Savepoint selection just read this exact participant. This
            // proof is valid only for the initial read. Every retry, write,
            // and post-delivery receipt lookup obtains its own authority.
            if (!query.command_control or query.retirement_control != null or query.native_control != null) return error.InvalidLockScope;
            try input.validate();
            input.checked = try checkParticipant(cut, group, table, input.admission);
            break :blk input;
        }
        break :blk try authorize(server, a, context, group, table, input);
    } else null;
    var canonical_query = query;
    if (admitted) |value| if (query.retirement_control != null) {
        canonical_query.admission = value.admission;
        canonical_query.retirement_control = value.retirement_control;
    };
    const raw = try std.json.Stringify.valueAlloc(a, canonical_query, .{});
    defer a.free(raw);
    const group = query.admission.binding.namespace.group;
    var fence = controlFence(if (admitted) |value| value.checked else null, canonical_query.native_control, canonical_query.retirement_control);
    // Fresh owning commands may carry their existing trusted process-local
    // signer. Recovery controls without a live user keep their independent
    // canonical body authority; never reconstruct an Owner from that body.
    const minter = if (context.sql_relation_owner != null and fence != null and fence.?.route.execution == .native_local)
        try @import("../catalog/relation_lifetimes.zig").ownerMinterForRelation(server, context, fence.?.route.execution.native_local)
    else
        null;
    if (minter) |signer| {
        fence.?.admission_sql_relation_owner = signer.owner;
        fence.?.admission_relation_minter = signer;
    }
    // Reuse the authenticated participant's exact Boot/Pin route. A native
    // owner has no DataRaft read-index; routed admission validates its actual
    // initialized image before the ordinary serialized primary read.
    const reads = try capturedReadSource(server.table_reads orelse return error.UnsupportedOperation, fence, group);
    if (server.cfg.deployment_mode != .standalone) {
        var route = try controlRoute(server, a, context, group, if (admitted) |value| value.checked else null, query.native_control, query.retirement_control);
        defer route.deinit(a);
        if (route == .remote) {
            var client = @import("../../http_client.zig").ApiHttpClient.init(a, server.cfg.session_executor orelse return error.UnsupportedOperation);
            _ = client.withInternalServiceAuth(server.cfg.internal_service_secret, server.cfg.internal_service_issuer);
            if (minter != null) client.relation_owner_route = fence;
            var cancellation = @import("../../../raft/transport/http_common.zig").RequestCancellation.fromToken(context.cancellation);
            var response = try client.fetchGroupLookupWithOptions(route.remote.base_uri, group, table, "", null, "read_index", try context.remainingTimeoutMs(), &cancellation, .{ .sql_lock_query_json = raw, .catalog_route_fence = if (fence) |value| if (value.route.execution == .native_local) value else null else null });
            defer response.deinit(a);
            if (response.body.len > 65536) return error.InvalidSqlBackendResponse;
            return record_reader.parseFromSliceLeaky(native.Snapshot, a, response.body, .{ .allocate = .alloc_always });
        }
    }
    var response = (try reads.lookupGroupLocal(a, group, table, "", .{ .relation_owner_minter = minter, .sql_lock_query_json = raw, .execution_deadline_ns = (try context.platformDeadline()).deadline_ns, .cancellation = context.cancellation }, .read_index)) orelse return error.GroupLeaderUnavailable;
    defer response.deinit(a);
    if (response.json.len > 65536) return error.InvalidSqlBackendResponse;
    return record_reader.parseFromSliceLeaky(native.Snapshot, a, response.json, .{ .allocate = .alloc_always });
}

/// At most one native mutation per pass. A terminal control can be
/// acknowledged immediately after proving the last receipt. This is also
/// called by the existing source supervisor after a lost client; no SQL body,
/// selected row image, or in-memory participant cache is needed for recovery.
pub fn beforeMetadataMutation(server: *Server, backing: A, context: operation.RequestContext, request: authority.Request) !bool {
    return beforeMetadataMutationAt(server, backing, context, request, null);
}

/// The coordinator has just validated this scope against the transaction
/// decision. Use its directory for this quantum only. Participant reads and
/// the conditional metadata mutation still check their own durable fences.
pub fn beforeScopeRelease(server: *Server, backing: A, context: operation.RequestContext, request: authority.Request, observed: *const authority.Snapshot) !bool {
    if (request.operation != .release and request.operation != .release_unadmitted) return error.InvalidSqlBackendResponse;
    const scope = observed.scope orelse return error.InvalidSqlBackendResponse;
    if (observed.head != request.admission.head or observed.standalone != request.standalone or
        !std.mem.eql(u8, &observed.incarnation, &request.incarnation) or
        scope.registration.lease.database != request.database or !scope.registration.lease.backend.eql(request.backend))
        return error.CatalogGenerationChanged;
    return beforeMetadataMutationAt(server, backing, context, request, observed);
}

fn beforeMetadataMutationAt(server: *Server, backing: A, context: operation.RequestContext, request: authority.Request, observed: ?*const authority.Snapshot) !bool {
    var region = std.heap.ArenaAllocator.init(backing);
    defer region.deinit();
    const a = region.allocator();
    const finishing = request.operation == .finish;
    const retiring = request.operation == .release or request.operation == .release_unadmitted or request.operation == .close_step;
    const control_effect: ?authority.scopes.ledger.Effect = switch (request.operation) {
        .effect, .step => |value| if (value.effect.action == .control and (value.effect.action.control == .rollback or value.effect.action.control == .release_savepoint)) value.effect else null,
        else => null,
    };
    if (!finishing and !retiring and control_effect == null) return true;
    const private = controlContext(context);
    const query: authority.Query = .{ .incarnation = request.incarnation, .standalone = request.standalone, .actor = .{ .session_user = .bootstrap, .credential = "" }, .database = request.database, .backend = request.backend };
    const root = if (observed) |cut| cut.* else try metadataSnapshot(server, a, private, query);
    const scope = root.scope orelse return true;
    const directory = scope.data orelse return true;
    if (control_effect) |effect| return savepointQuantum(server, a, context, request, query, directory, effect);
    if (directory.count() == 0 or (finishing and directory.open == 0)) return true;
    // Resolution first records its independently checked terminal intent in
    // metadata. Only a subsequent pass may release native transaction grants.
    if (retiring and scope.state == .active and !scope.releasing) return true;
    for (directory.slots) |generation| {
        if (generation == 0) continue;
        var selection = query;
        selection.participant = .{ .generation = generation };
        const selected = try metadataSnapshot(server, a, private, selection);
        const part = selected.participant orelse return error.InvalidSqlBackendResponse;
        if (finishing and !part.command_open) continue;
        if (finishing and !std.meta.eql(part.admission.parent_command, request.operation.finish)) return error.LockEffectChanged;
        if (retiring and part.spec.route.route.execution == .native_local) {
            if (try @import("../recovery/native_recovery.zig").retiredGeneration(a, server.catalogSource(), part.spec.route, private)) |_| {
                const decision = if (scope.transaction) |transaction| transaction.decision else if (scope.released_transaction) |transaction| transaction.decision else null;
                try submitLostDirectory(server, a, private, query, selected, part.spec.route, generation, decision, false);
                return false;
            }
        }
        const state = observe(server, a, private, part.spec.table_name, .{ .admission = part.admission }) catch |err| {
            if (err == error.LockOwnerChanged and try rejoinRetiredEnrollment(server, a, private, selection, scope, part)) return false;
            return err;
        };
        if (finishing) {
            if (state.scope == null) {
                try submit(server, a, private, part.spec.table_name, .{ .admission = part.admission, .operation = .begin });
                return false;
            }
            if (state.owner) |owner| if (owner.waiting) |effect| {
                try submit(server, a, private, part.spec.table_name, .{ .admission = part.admission, .operation = .{ .cancel_wait = effect } });
                return false;
            };
            if (!std.meta.eql(state.scope.?.completed, @as(?authority.scopes.Command, try part.admission.command()))) {
                try submit(server, a, private, part.spec.table_name, .{ .admission = part.admission, .operation = .finish });
                return false;
            }
        } else if (state.scope == null or state.scope.?.state != .retired) {
            submit(server, a, private, part.spec.table_name, .{ .admission = part.admission, .operation = .close }) catch |err| {
                if (err == error.LockOwnerChanged and try rejoinRetiredEnrollment(server, a, private, selection, scope, part)) return false;
                return err;
            };
            return false;
        }
        var nonce: [16]u8 = undefined;
        try server.embedding_provider_runtime.io.randomSecure(&nonce);
        var ack = request;
        ack.admission = .{ .head = selected.head, .nonce = nonce };
        ack.actor = query.actor;
        ack.operation = if (finishing)
            .{ .data_ack = .{ .generation = generation, .command = part.admission.parent_command, .native = state } }
        else
            .{ .data_retire = .{ .generation = generation, .native = state } };
        const acknowledged = try server.source.systemCatalog(a, private, .{ .sql_lock_mutate = ack });
        defer a.free(acknowledged);
        const outcome = try record_reader.parseFromSliceLeaky(?authority.outcomes.Outcome, a, acknowledged, .{});
        _ = try (outcome orelse return error.MetadataMutationOutcomeUnknown).result();
        return false;
    }
    return true;
}

/// Foreground cleanup may race the same supervisor's completed retirement.
/// The retained enrollment body plus the monotone directory prove exactly
/// which generation left; absence alone never authorizes an ACK or a replay.
fn confirmsRetiredEnrollment(a: A, cut: authority.Snapshot, previous: authority.scopes.Record, part: authority.scopes.Data.Participant) !bool {
    const admission = part.admission;
    const source = admission.source;
    if (cut.group != source.group or cut.standalone != source.standalone or
        !std.mem.eql(u8, &cut.incarnation, &source.lease.backend.incarnation)) return false;
    const current = cut.scope orelse return false;
    const ns: authority.scopes.ledger.Namespace = .{ .home = .metadata, .group = source.group, .incarnation = cut.incarnation };
    current.validate(ns) catch return false;
    previous.validate(ns) catch return false;
    const retained = cut.participant orelse return false;
    retained.validate(ns, source.lease.backend) catch return false;
    var original = source;
    original.lease.expires_at_ms = previous.registration.lease.expires_at_ms;
    if (!std.meta.eql(original, previous.registration)) return false;
    original.lease.expires_at_ms = current.registration.lease.expires_at_ms;
    if (!std.meta.eql(original, current.registration) or
        current.registration.lease.expires_at_ms < previous.registration.lease.expires_at_ms) return false;
    var expected = admission;
    expected.source.lease.expires_at_ms = retained.admission.source.lease.expires_at_ms;
    if (!std.meta.eql(expected, retained.admission)) return false;
    // Enrollment permits an unrelated catalog revision to advance while its
    // schema, namespace, physical route and native Pin remain unchanged.
    var previous_spec = part.spec;
    previous_spec.route.catalog_revision = retained.spec.route.catalog_revision;
    const previous_bytes = try std.json.Stringify.valueAlloc(a, previous_spec, .{});
    defer a.free(previous_bytes);
    const current_bytes = try std.json.Stringify.valueAlloc(a, retained.spec, .{});
    defer a.free(current_bytes);
    if (!std.mem.eql(u8, previous_bytes, current_bytes)) return false;

    const before = previous.data orelse return false;
    const after = current.data orelse return false;
    if (std.mem.indexOfScalar(u64, &before.slots, admission.generation) == null or
        after.next_generation < before.next_generation or
        std.mem.indexOfScalar(u64, &after.slots, admission.generation) != null) return false;
    const same_command = current.next_command == previous.next_command and std.meta.eql(current.command, previous.command);
    const next_sequence: ?u64 = std.math.add(u64, previous.next_command, 1) catch null;
    const completed_command = if (next_sequence) |next|
        previous.command != null and current.command == null and current.next_command == next and std.meta.eql(current.completed, previous.command)
    else
        false;
    if (!same_command and !completed_command) return false;
    const transaction = previous.transaction orelse return false;
    if (!std.mem.eql(u8, &transaction.id, &admission.transaction)) return false;
    return std.meta.eql(current.transaction, previous.transaction) or
        (current.transaction == null and std.meta.eql(current.released_transaction, previous.transaction));
}

fn rejoinRetiredEnrollment(server: *Server, a: A, context: operation.RequestContext, query: authority.Query, previous: authority.scopes.Record, part: authority.scopes.Data.Participant) !bool {
    const current = try metadataSnapshot(server, a, context, query);
    // Pending causes the existing caller to reobserve its whole scope before
    // completing it. This does not invent a native retirement acknowledgement.
    return confirmsRetiredEnrollment(a, current, previous, part);
}

fn controlContext(context: operation.RequestContext) operation.RequestContext {
    var result = context;
    result.setting_admin = true;
    result.sql_command_fence = null;
    result.sql_completion = null;
    result.sql_completion_submission = null;
    return result;
}
fn metadataSnapshot(server: *Server, a: A, context: operation.RequestContext, query: authority.Query) !authority.Snapshot {
    var private = controlContext(context);
    if (query.abandoned_private != null) private.schema_validation_authority = true;
    return readLockSnapshot(server, a, private, query, null);
}

fn readLockSnapshot(server: *Server, a: A, private: operation.RequestContext, query: authority.Query, max_bytes: ?usize) !authority.Snapshot {
    var attempt: u4 = 0;
    const bytes = while (true) {
        try private.ensureActive();
        break server.source.systemCatalog(a, private, .{ .sql_lock_read = query }) catch |err| {
            if (!transientLockRead(private, err) or attempt == 8) return err;
            try pauseAdmission(server, private, attempt);
            attempt += 1;
            continue;
        };
    };
    defer a.free(bytes);
    if (max_bytes) |limit| if (bytes.len > limit) return error.InvalidSqlBackendResponse;
    return record_reader.parseFromSliceLeaky(authority.Snapshot, a, bytes, .{ .allocate = .alloc_always });
}

/// Freeze every native lock participant into the same manifest as row intents,
/// including tables that this SQL transaction only locked. Directory state is
/// authoritative; request-local caches cannot define a recoverable cohort.
pub fn attachPreparation(server: *Server, a: A, context: operation.RequestContext, id: [16]u8, preparation: *@import("../../distributed_txn.zig").ExternalPreparation) !void {
    const frame = context.sql_command_fence orelse return;
    const query: authority.Query = .{ .incarnation = frame.backend.incarnation, .standalone = frame.standalone, .actor = .{ .session_user = .bootstrap, .credential = "" }, .database = frame.database, .backend = frame.backend };
    var cut = try metadataSnapshot(server, a, context, query);
    if (cut.scope) |scope| if (scope.data) |directory| if (directory.open != 0) {
        // Autocommit LockRows reaches COMMIT inside its executing command.
        // Close only the native data commands after evaluation; the metadata
        // SQL command stays active through decision admission and completion.
        var nonce: [16]u8 = undefined;
        try server.embedding_provider_runtime.io.randomSecure(&nonce);
        const finish: authority.Request = .{ .admission = .{ .head = cut.head, .nonce = nonce }, .incarnation = frame.backend.incarnation, .standalone = frame.standalone, .actor = query.actor, .database = frame.database, .backend = frame.backend, .operation = .{ .finish = frame.command } };
        var quanta: u8 = 0;
        while (!try beforeMetadataMutation(server, a, context, finish)) {
            try context.ensureActive();
            quanta += 1;
            if (quanta == 8) {
                try server.embedding_provider_runtime.io.sleep(.fromMilliseconds(1), .awake);
                quanta = 0;
            }
        }
        cut = try metadataSnapshot(server, a, context, query);
    };
    const source = cut.scope orelse return error.LockOwnerChanged;
    const directory = source.data orelse return;
    if (!std.meta.eql(source.command, @as(?authority.scopes.Command, frame.command)) or source.releasing) return error.LockOwnerChanged;
    for (directory.slots) |generation| {
        if (generation == 0) continue;
        var selection = query;
        selection.participant = .{ .generation = generation };
        const part = (try metadataSnapshot(server, a, context, selection)).participant orelse return error.InvalidSqlBackendResponse;
        if (!std.mem.eql(u8, &part.admission.transaction, &id)) continue;
        if (part.command_open) return error.LockOwnerBusy;
        const catalog_source = server.catalogSource();
        const deadline = catalog_source.deadlineFrom(.{ .deadline_ns = context.deadline_ns, .io = context.deadline_io });
        var routing = (try @import("../../table_catalog.zig").authoritativeTableRoutingSnapshot(a, catalog_source, part.spec.table_name, deadline)) orelse return error.TableNotFound;
        defer routing.deinit(a);
        if (routing.table_id != part.spec.route.table_id or routing.topology_epoch != part.spec.route.topology_epoch) return error.CatalogGenerationChanged;
        var found = false;
        for (routing.ranges) |range| {
            if (range.group_id != part.spec.route.route.group_id) continue;
            const route = routing.resolveRouteForKey(range.start_key) orelse return error.TopologyChanged;
            if (!std.meta.eql(route, part.spec.route.route)) return error.CatalogGenerationChanged;
            var spec = part.spec;
            spec.route = routing.fenceForRoute(route);
            if (route.execution == .native_local) {
                spec.route.native_participant = part.spec.route.native_participant orelse return error.SqlRelationRecoveryIncomplete;
                const catalog = server.catalogSource();
                try catalog.pinNativeParticipant(a, &spec.route, catalog.deadlineFrom(.{ .deadline_ns = context.deadline_ns, .io = context.deadline_io }));
                spec.route.admission_relation_minter = try @import("../catalog/relation_lifetimes.zig").ownerMinterForRelation(server, context, route.execution.native_local);
                spec.route.admission_sql_relation_owner = context.sql_relation_owner;
            }
            var admission = part.admission;
            admission.purpose = .resolution;
            admission.serial = try std.math.add(u64, admission.serial, 1);
            admission.parent_command = frame.command;
            admission.source = source.registration;
            try preparation.attachLocks(a, spec, admission);
            found = true;
            break;
        }
        if (!found) return error.TopologyChanged;
    }
}

fn diagnoseFrozenReferenceMismatch() void {
    if (comptime @import("builtin").mode == .debug) {
        const Trace = struct {
            var reported: std.atomic.Value(bool) = .init(false);
        };
        if (!Trace.reported.swap(true, .monotonic))
            std.debug.print("SQL lock recovery rejected reason=frozen_ref_mismatch\n", .{});
    }
}

/// A pass performs at most one native WAL mutation or metadata directory
/// handoff. The immutable registry and native BEGIN retain the complete proof
/// across deadlines, source expiry, lost responses and cold recovery.
pub fn transactionQuantum(server: *Server, backing: A, context: operation.RequestContext, record: @import("../../../system_catalog/prepared_transactions.zig").Record, resolving: ?u64) !bool {
    var region = std.heap.ArenaAllocator.init(backing);
    defer region.deinit();
    const a = region.allocator();
    const private = controlContext(context);
    try private.ensureActive();
    var phase: enum { proof, lookup, release, metadata_read, metadata_retire } = .proof;
    errdefer if (comptime @import("builtin").mode == .debug) {
        const Diagnostics = struct {
            var reported: std.atomic.Value(u8) = .init(0);
        };
        const bit = @as(u8, 1) << @as(u3, @intCast(@backingInt(phase)));
        if (Diagnostics.reported.fetchOr(bit, .monotonic) & bit == 0)
            std.debug.print("SQL native lock recovery failed phase={s} resolving={}\n", .{ @tagName(phase), resolving != null });
    };
    const owner = try record.identity.owner(a);
    for (record.participants, 0..) |part, index| {
        if (resolving) |members| if (members & (@as(u64, 1) << @intCast(index)) == 0) continue;
        const ref = (try part.lockReference(record.identity, a)) orelse continue;
        const native_control: ?native.NativeControl = if (part.route.route.execution == .native_local) .{ .route = part.route, .owner = owner, .decision = ref.decision } else null;
        if (part.route.route.execution == .native_local) {
            if (try @import("../recovery/native_recovery.zig").retiredGeneration(a, server.catalogSource(), part.route, private)) |_| {
                if (resolving != null) {
                    const actual = try @import("../recovery/native_recovery.zig").terminalDecision(a, server.source, private, part.table_name, part.route, record.identity.txn_id, owner);
                    if (!std.meta.eql(actual, record.decision orelse return error.ExternalTransactionDecisionChanged)) return error.ExternalTransactionDecisionChanged;
                }
                const query: authority.Query = .{ .incarnation = ref.admission.source.lease.backend.incarnation, .standalone = ref.admission.source.standalone, .actor = .{ .session_user = .bootstrap, .credential = "" }, .database = ref.admission.source.lease.database, .backend = ref.admission.source.lease.backend };
                const metadata = try metadataSnapshot(server, a, private, query);
                if (metadata.scope) |source| if (source.data) |directory| if (std.mem.indexOfScalar(u64, &directory.slots, ref.admission.generation) != null) {
                    try submitLostDirectory(server, a, private, query, metadata, part.route, ref.admission.generation, ref.decision, resolving == null);
                    return false;
                };
                // An absent slot is an already-completed directory handoff;
                // canonical loss, not a fabricated native Snapshot, proves no
                // physical grant from this exact generation can remain.
                continue;
            }
        }
        phase = .lookup;
        const cut = observe(server, a, private, part.table_name, .{ .admission = ref.admission, .native_control = native_control }) catch |err| {
            if (err != error.ExternalTransactionDecisionChanged or native_control == null or resolving == null or record.decision == null or record.decision.?.status != .aborted) return err;
            // The receiving source rejoins this canonical ABORT before the
            // existing same-writer adoption. This is progress, not success:
            // the next quantum must observe the real sealed terminal fact.
            phase = .release;
            try submit(server, a, private, part.table_name, .{ .admission = ref.admission, .native_control = native_control, .operation = .{ .resolve = ref.decision } });
            return false;
        };
        if (resolving != null) {
            // Absence before BEGIN is handled by the source's checked abort
            // retirement after this native transaction has durably aborted.
            if (cut.frozen) |frozen| {
                if (!std.meta.eql(frozen.ref, ref)) {
                    diagnoseFrozenReferenceMismatch();
                    return error.ExternalTransactionDecisionChanged;
                }
                if (frozen.retired) {
                    // The native Ref is terminal before this metadata slot
                    // can disappear. Detach its exact retained generation
                    // before publishing native_locks_released or handoff;
                    // later source completion must not need to reopen it.
                    const query: authority.Query = .{ .incarnation = ref.admission.source.lease.backend.incarnation, .standalone = ref.admission.source.standalone, .actor = .{ .session_user = .bootstrap, .credential = "" }, .database = ref.admission.source.lease.database, .backend = ref.admission.source.lease.backend };
                    phase = .metadata_read;
                    const metadata = try metadataSnapshot(server, a, private, query);
                    const source = metadata.scope orelse return error.LockOwnerChanged;
                    if (source.data) |directory| if (std.mem.indexOfScalar(u64, &directory.slots, ref.admission.generation) != null) {
                        var nonce: [16]u8 = undefined;
                        try server.embedding_provider_runtime.io.randomSecure(&nonce);
                        const request: authority.Request = .{ .admission = .{ .head = metadata.head, .nonce = nonce }, .incarnation = query.incarnation, .standalone = query.standalone, .actor = query.actor, .database = query.database, .backend = query.backend.?, .operation = .{ .data_retire = .{ .generation = ref.admission.generation, .native = cut } } };
                        phase = .metadata_retire;
                        const raw = try server.source.systemCatalog(a, private, .{ .sql_lock_mutate = request });
                        const result = (try record_reader.parseFromSliceLeaky(?authority.outcomes.Outcome, a, raw, .{})) orelse return error.MetadataMutationOutcomeUnknown;
                        _ = try result.result();
                        return false;
                    };
                    continue;
                }
            } else if (cut.scope) |scope| {
                if (scope.state == .retired and cut.owner != null and cut.owner.?.state == .retired and cut.owner.?.resources == 0) {
                    const released = scope.released_transaction orelse return error.InvalidLockRecord;
                    if (record.decision.?.status != .aborted or !std.mem.eql(u8, &released.id, &ref.admission.transaction) or
                        (released.decision != null and !std.meta.eql(released.decision.?, ref.decision))) return error.InvalidLockRecord;
                    continue;
                }
            } else {
                // An absent native source admitted no grant. The native ABORT
                // owner still fences any delayed BEGIN through the usual 2PC
                // expiry/terminal retention rules.
                if (record.decision.?.status != .aborted) return error.InvalidLockRecord;
                continue;
            }
            phase = .release;
            try submit(server, a, private, part.table_name, .{ .admission = ref.admission, .native_control = native_control, .operation = .{ .resolve = ref.decision } });
            return false;
        }
        const frozen = cut.frozen orelse return error.ExternalTransactionDecisionChanged;
        if (!std.meta.eql(frozen.ref, ref)) {
            diagnoseFrozenReferenceMismatch();
            return error.ExternalTransactionDecisionChanged;
        }
        if (cut.prepared_owner == null or cut.prepared_owner.?.state != .prepared or cut.scope == null or cut.scope.?.transaction != null) {
            try submit(server, a, private, part.table_name, .{ .admission = ref.admission, .native_control = native_control, .operation = .{ .prepare = ref.decision } });
            return false;
        }
        // Native custody precedes directory detachment. The accepting metadata
        // writer independently joins this proof to its admitted manifest.
        const query: authority.Query = .{ .incarnation = ref.admission.source.lease.backend.incarnation, .standalone = ref.admission.source.standalone, .actor = .{ .session_user = .bootstrap, .credential = "" }, .database = ref.admission.source.lease.database, .backend = ref.admission.source.lease.backend };
        const metadata = try metadataSnapshot(server, a, private, query);
        const root = metadata.scope orelse return error.InvalidSqlBackendResponse;
        if (root.data) |directory| if (std.mem.indexOfScalar(u64, &directory.slots, ref.admission.generation) != null) {
            var nonce: [16]u8 = undefined;
            try server.embedding_provider_runtime.io.randomSecure(&nonce);
            const request: authority.Request = .{ .admission = .{ .head = metadata.head, .nonce = nonce }, .incarnation = query.incarnation, .standalone = query.standalone, .actor = query.actor, .database = query.database, .backend = query.backend.?, .operation = .{ .data_handoff = .{ .generation = ref.admission.generation, .native = cut } } };
            const bytes = try server.source.systemCatalog(a, private, .{ .sql_lock_mutate = request });
            const outcome = (try record_reader.parseFromSliceLeaky(?authority.outcomes.Outcome, a, bytes, .{})) orelse return error.MetadataMutationOutcomeUnknown;
            _ = try outcome.result();
            return false;
        };
    }
    return true;
}

fn submitLostDirectory(server: *Server, a: A, context: operation.RequestContext, query: authority.Query, observed: authority.Snapshot, route: local.metadata_catalog_route_contract.CatalogRouteFence, generation: u64, decision: ?authority.scopes.DecisionRef, handoff: bool) !void {
    const pin = route.native_participant orelse return error.InvalidLockScope;
    var nonce: [16]u8 = undefined;
    try server.embedding_provider_runtime.io.randomSecure(&nonce);
    const request: authority.Request = .{ .admission = .{ .head = observed.head, .nonce = nonce }, .incarnation = query.incarnation, .standalone = query.standalone, .actor = query.actor, .database = query.database, .backend = query.backend.?, .operation = .{ .native_retire = .{ .generation = generation, .source_group_id = route.route.group_id, .query = .{ .table_id = route.table_id, .physical_pin = pin }, .decision = decision, .handoff = handoff } } };
    const raw = try server.source.systemCatalog(a, context, .{ .sql_lock_mutate = request });
    const outcome = (try record_reader.parseFromSliceLeaky(?authority.outcomes.Outcome, a, raw, .{})) orelse return error.MetadataMutationOutcomeUnknown;
    _ = try outcome.result();
}

const SavepointDeliveryPhase = enum { metadata, routing, pin, enroll, observe, begin, cancel_wait, receipt, control };

const ControlLedger = authority.scopes.ledger;

fn controlComplete(
    namespace: ControlLedger.Namespace,
    participant: authority.locks.Backend,
    requested: ControlLedger.Effect,
    assigned: ControlLedger.Effect,
    proof: ControlLedger.Receipt,
) !bool {
    // The data participant assigns its own sequence. The metadata nonce,
    // exact rollback boundary and participant generation must all agree.
    if (!std.meta.eql(assigned.backend, participant) or !std.mem.eql(u8, &assigned.nonce, &requested.nonce) or
        requested.action != .control or assigned.action != .control or !std.meta.eql(assigned.action.control, requested.action.control))
        return error.LockEffectChanged;
    try proof.requireFor(namespace, assigned);
    return switch (proof.outcome) {
        .completed => true,
        .pending => false,
        else => error.InvalidSqlBackendResponse,
    };
}

test "SQL command producer native failure cleanup requires the exact participant control receipt" {
    const ns: ControlLedger.Namespace = .{ .group = 41, .incarnation = @splat(7) };
    const command: ControlLedger.Effect = .{
        .backend = .{ .incarnation = ns.incarnation, .id = @splat(1), .fence = 4 },
        .nonce = @splat(5),
        .sequence = 6,
        .action = .{ .control = .{ .rollback = .{ .transaction = @splat(8), .first_aborted = 0 } } },
    };
    var assigned = command;
    assigned.backend.id = @splat(2);
    assigned.sequence = 3;
    var proof: ControlLedger.Receipt = .{
        .sequence = assigned.sequence,
        .nonce = assigned.nonce,
        .digest = try assigned.digest(ns),
        .outcome = .pending,
    };
    try std.testing.expect(!try controlComplete(ns, assigned.backend, command, assigned, proof));
    proof.outcome = .completed;
    try std.testing.expect(try controlComplete(ns, assigned.backend, command, assigned, proof));
    var replaced = assigned.backend;
    replaced.fence += 1;
    try std.testing.expectError(error.LockEffectChanged, controlComplete(ns, replaced, command, assigned, proof));
    var other = command;
    other.action.control.rollback.first_aborted = 1;
    try std.testing.expectError(error.LockEffectChanged, controlComplete(ns, assigned.backend, other, assigned, proof));
    other = command;
    other.nonce[0] ^= 1;
    try std.testing.expectError(error.LockEffectChanged, controlComplete(ns, assigned.backend, other, assigned, proof));
    proof.digest[0] ^= 1;
    try std.testing.expectError(error.LockEffectChanged, controlComplete(ns, assigned.backend, command, assigned, proof));
}

fn savepointQuantum(server: *Server, a: A, context: operation.RequestContext, parent: authority.Request, query: authority.Query, directory: authority.scopes.Data.Header, effect: authority.scopes.ledger.Effect) !bool {
    var phase: SavepointDeliveryPhase = .metadata;
    return savepointQuantumChecked(server, a, context, parent, query, directory, effect, &phase) catch |err| {
        if (comptime @import("builtin").mode == .debug) {
            const Once = struct {
                var reported: std.atomic.Value(bool) = .init(false);
            };
            if (!Once.reported.swap(true, .monotonic))
                std.debug.print("native savepoint delivery phase={s} owner={} err={s}\n", .{ @tagName(phase), context.sql_relation_owner != null, @errorName(err) });
        }
        return err;
    };
}

fn savepointQuantumChecked(server: *Server, a: A, context: operation.RequestContext, parent: authority.Request, query: authority.Query, directory: authority.scopes.Data.Header, effect: authority.scopes.ledger.Effect, phase: *SavepointDeliveryPhase) !bool {
    const private = controlContext(context);
    const command = switch (parent.operation) {
        .effect, .step => |value| value.command,
        else => return error.InvalidLockEffect,
    };
    var remaining = directory.count();
    for (directory.slots) |generation| {
        if (generation == 0) continue;
        remaining -= 1;
        var selection = query;
        selection.participant = .{ .generation = generation };
        phase.* = .metadata;
        const metadata = try metadataSnapshot(server, a, private, selection);
        const part = metadata.participant orelse return error.InvalidSqlBackendResponse;
        if (!std.meta.eql(part.admission.parent_command, command)) {
            phase.* = .routing;
            const catalog_source = server.catalogSource();
            const deadline = catalog_source.deadlineFrom(.{ .deadline_ns = context.deadline_ns, .io = context.deadline_io });
            var routing = (try @import("../../table_catalog.zig").authoritativeTableRoutingSnapshot(a, catalog_source, part.spec.table_name, deadline)) orelse return error.TableNotFound;
            defer routing.deinit(a);
            if (routing.table_id != part.spec.route.table_id or routing.topology_epoch != part.spec.route.topology_epoch) return error.CatalogGenerationChanged;
            var spec = part.spec;
            var found = false;
            for (routing.ranges) |range| {
                if (range.group_id != part.spec.route.route.group_id) continue;
                const route = routing.resolveRouteForKey(range.start_key) orelse return error.TopologyChanged;
                if (!std.meta.eql(route, part.spec.route.route)) return error.CatalogGenerationChanged;
                spec.route = routing.fenceForRoute(route);
                if (route.execution == .native_local) {
                    spec.route.native_participant = part.spec.route.native_participant orelse return error.SqlRelationRecoveryIncomplete;
                    const catalog = server.catalogSource();
                    phase.* = .pin;
                    try catalog.pinNativeParticipant(a, &spec.route, catalog.deadlineFrom(.{ .deadline_ns = context.deadline_ns, .io = context.deadline_io }));
                }
                found = true;
                break;
            }
            if (!found) return error.TopologyChanged;
            var request = parent;
            var nonce: [16]u8 = undefined;
            try server.embedding_provider_runtime.io.randomSecure(&nonce);
            request.admission = .{ .head = metadata.head, .nonce = nonce };
            request.operation = .{ .data_enroll = .{ .command = command, .transaction = part.admission.transaction, .spec = spec } };
            phase.* = .enroll;
            const bytes = try server.source.systemCatalog(a, private, .{ .sql_lock_mutate = request });
            const outcome = (try record_reader.parseFromSliceLeaky(?authority.outcomes.Outcome, a, bytes, .{})) orelse return error.MetadataMutationOutcomeUnknown;
            _ = try outcome.result();
            return false;
        }
        phase.* = .observe;
        const cut = try observeParticipant(server, a, private, part.spec.table_name, .{ .admission = part.admission, .command_control = true }, &metadata);
        if (cut.scope == null or !std.meta.eql(cut.scope.?.command, @as(?authority.scopes.Command, try part.admission.command()))) {
            phase.* = .begin;
            try submit(server, a, private, part.spec.table_name, .{ .admission = part.admission, .operation = .begin });
            return false;
        }
        if (cut.owner) |owner| if (owner.waiting) |waiting| {
            phase.* = .cancel_wait;
            try submit(server, a, private, part.spec.table_name, .{ .admission = part.admission, .operation = .{ .cancel_wait = waiting } });
            return false;
        };
        const participant = (try part.admission.registration()).lease.backend;
        if (cut.bound_control) |known| {
            phase.* = .receipt;
            // Older participants report only the assignment. Fall back to
            // their exact-effect lookup without issuing another mutation.
            const receipt = cut.receipt orelse (try observe(server, a, private, part.spec.table_name, .{ .admission = part.admission, .effect = known })).receipt orelse return error.InvalidSqlBackendResponse;
            if (try controlComplete(part.admission.binding.namespace, participant, effect, known, receipt)) continue;
        }
        phase.* = .control;
        submit(server, a, private, part.spec.table_name, .{ .admission = part.admission, .operation = .{ .bound_control = .{ .nonce = effect.nonce, .control = effect.action.control, .failed_root = effect.action.control == .rollback and effect.action.control.rollback.first_aborted == 0 } } }) catch |err| switch (err) {
            // A lost data reply leaves the original control in the durable
            // outbox. Only its receipt can authorize the metadata step.
            error.RaftBatchWriteOutcomeUnknown, error.RaftBatchWriteTransportOutcomeUnknown => {},
            else => return err,
        };
        if (remaining != 0) return false;
        // Avoid reloading the session, metadata scope, outcome and every
        // participant just to confirm the last one. A missing proof returns
        // to the normal recovery loop with the same ticket and nonce.
        phase.* = .receipt;
        const after = try observe(server, a, private, part.spec.table_name, .{ .admission = part.admission, .command_control = true });
        const scope = after.scope orelse return false;
        if (!std.meta.eql(scope.command, @as(?authority.scopes.Command, try part.admission.command()))) return false;
        const assigned = after.bound_control orelse return false;
        const receipt = after.receipt orelse return false;
        return controlComplete(part.admission.binding.namespace, participant, effect, assigned, receipt);
    }
    return true;
}

fn abandonedWork(server: *Server, a: A, context: operation.RequestContext, admission: @FieldType(native.Command, "admission"), selection: @import("../../../metadata/abandoned_temporary_retirement.zig").Selection) !?@import("../../../metadata/abandoned_temporary_retirement.zig").Work {
    const query: authority.Query = .{ .incarnation = admission.source.lease.backend.incarnation, .standalone = admission.source.standalone, .actor = .{ .session_user = .bootstrap, .credential = "" }, .database = admission.source.lease.database, .abandoned_private = selection };
    const snapshot = try metadataSnapshot(server, a, context, query);
    return snapshot.abandoned_private;
}

/// Bound to one archived old directory participant and one actual child source
/// fence. One native mutation or scoped metadata completion per call.
pub fn abandonedPrivateQuantum(server: *Server, a: A, context: operation.RequestContext, child: @import("../../../metadata/retirement/table/ledger.zig").Head) !bool {
    if (child.scope.parent == null) return true;
    var incarnation: [16]u8 = undefined;
    _ = try std.fmt.hexToBytes(&incarnation, &child.incarnation);
    const first_query: authority.Query = .{ .incarnation = incarnation, .standalone = server.cfg.deployment_mode == .standalone, .actor = .{ .session_user = .bootstrap, .credential = "" }, .database = child.scope.database, .abandoned_private = .{ .child = child.lookup } };
    const cut = try metadataSnapshot(server, a, context, first_query);
    const work = cut.abandoned_private orelse return true;
    const part = work.control.participant;
    var selected = first_query.abandoned_private.?;
    selected.generation = part.admission.generation;
    const observed = try observe(server, a, context, part.spec.table_name, .{ .admission = part.admission, .retirement_control = work.control });
    if (observed.scope == null or observed.scope.?.state != .retired or observed.owner == null or observed.owner.?.state != .retired) {
        if (observed.frozen) |frozen| {
            selected.decision = frozen.ref.decision;
            const canonical = (try abandonedWork(server, a, context, part.admission, selected)) orelse return error.LockOwnerChanged;
            const captured = canonical.prepared_control orelse return error.CatalogPublicationProofPending;
            try submit(server, a, context, part.spec.table_name, .{ .admission = canonical.prepared_admission orelse return error.InvalidLockScope, .native_control = captured, .operation = .{ .resolve = captured.decision } });
        } else {
            try submit(server, a, context, part.spec.table_name, .{ .admission = part.admission, .retirement_control = work.control, .operation = .close });
        }
        return false;
    }
    var nonce: [16]u8 = undefined;
    try server.embedding_provider_runtime.io.randomSecure(&nonce);
    const request: authority.Request = .{ .abandoned_private = selected, .admission = .{ .head = cut.head, .nonce = nonce }, .incarnation = first_query.incarnation, .standalone = first_query.standalone, .database = first_query.database, .actor = first_query.actor, .backend = part.admission.source.lease.backend, .operation = .{ .data_retire = .{ .generation = part.admission.generation, .native = observed } } };
    const raw = try server.source.systemCatalog(a, controlContext(context), .{ .sql_lock_mutate = request });
    const outcome = try record_reader.parseFromSliceLeaky(?authority.outcomes.Outcome, a, raw, .{});
    _ = try (outcome orelse return error.MetadataMutationOutcomeUnknown).result();
    return false;
}

test "SQL native lock observation retains captured group independently of shard without Raft fallback" {
    const reads = local.api_table_read_source;
    const Probe = struct {
        calls: usize = 0,
        fn plain(_: *anyopaque, _: A, _: u64, _: []const u8, _: []const u8, _: local.storage_db_types.LookupOptions, _: local.storage_read_consistency.ReadConsistency) !?reads.LookupResponse {
            return error.UnknownGroup;
        }
        fn routed(raw: *anyopaque, _: A, fence: local.metadata_catalog_route_contract.CatalogRouteFence, group: u64, _: []const u8, _: []const u8, options: local.storage_db_types.LookupOptions, consistency: local.storage_read_consistency.ReadConsistency) !?reads.LookupResponse {
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.calls += 1;
            try std.testing.expectEqual(@as(u64, 72), group);
            try std.testing.expectEqual(@as(u64, 172), fence.route.identity_namespace.shard_id);
            try std.testing.expect(fence.route.execution == .native_local);
            try std.testing.expectEqualStrings("lock-control", options.sql_lock_query_json);
            try std.testing.expectEqual(.read_index, consistency);
            return error.TestCapturedNativeRouteReached;
        }
    };
    var probe: Probe = .{};
    const source: reads.TableReadSource = .{ .ptr = &probe, .vtable = &.{ .lookup = undefined, .scan = undefined, .query = undefined, .lookup_group_local = Probe.plain, .lookup_group_local_routed = Probe.routed } };
    const fence: local.metadata_catalog_route_contract.CatalogRouteFence = .{ .metadata_group_id = 1, .catalog_revision = 2, .table_id = 3, .topology_epoch = 4, .route = .{ .group_id = 72, .range_id = 272, .identity_namespace = .{ .table_id = 3, .shard_id = 172, .range_id = 272 }, .execution = .{ .native_local = .{ .kind = .unlogged, .owner_node_id = 7, .owner_store_id = 9, .generation_instance = @splat(3), .data_generation = 4 } } } };
    const routed = try capturedReadSource(source, fence, 72);
    try std.testing.expectError(error.TestCapturedNativeRouteReached, routed.lookupGroupLocal(std.testing.allocator, 72, "docs", "", .{ .sql_lock_query_json = "lock-control" }, .read_index));
    try std.testing.expectEqual(@as(usize, 1), probe.calls);
    try std.testing.expectError(error.IdentityNamespaceMismatch, capturedReadSource(source, fence, 172));
    const ordinary = try capturedReadSource(source, null, 72);
    try std.testing.expectError(error.UnknownGroup, ordinary.lookupGroupLocal(std.testing.allocator, 72, "docs", "", .{}, .read_index));
    try std.testing.expectEqual(@as(usize, 1), probe.calls);
}

test "SQL relation lifetime native frozen lock delivery reaches the receiving owner before ABORT fallback" {
    const P = local.common_topology_records.RelationPersistence;
    const Probe = struct {
        deliveries: usize = 0,
        remote_deliveries: usize = 0,
        metadata_reads: usize = 0,
        expected: native.Command,
        const http = local.common_http_http_common;
        fn ownerUri(_: *anyopaque, a: A, node: u64, store: u64, _: operation.RequestContext) !?[]u8 {
            try std.testing.expectEqual(@as(u64, 9), node);
            try std.testing.expectEqual(@as(u64, 11), store);
            return try a.dupe(u8, "http://native-owner");
        }
        fn routed(_: *anyopaque, _: A, _: @import("../../internal_group_operations.zig").RoutedBatchAuthority, _: u64, _: []const u8, _: local.storage_db_types.BatchRequest, _: @import("../../internal_batch_forwarding.zig").Context, _: operation.RequestContext) !?void {
            return error.TestUnexpectedGenericWrite;
        }
        fn execute(raw: *anyopaque, a: A, request: http.HttpRequest) !http.HttpResponse {
            const self: *@This() = @ptrCast(@alignCast(raw));
            try std.testing.expect(std.mem.startsWith(u8, request.uri, "http://native-owner/"));
            try std.testing.expect(std.mem.indexOf(u8, request.uri, "/72/") != null);
            const encoded = try local.api_internal_batch.encodeBatchRequest(a, .{ .sql_lock = self.expected, .sync_level = .write });
            defer a.free(encoded);
            try std.testing.expectEqualSlices(u8, encoded, request.body);
            self.remote_deliveries += 1;
            request.delivery_tracker.?.markMayHaveBeenSent();
            return error.ConnectionResetByPeer;
        }
        fn batch(_: *anyopaque, _: A, _: []const u8, _: local.storage_db_types.BatchRequest) !?void {
            return error.TestUnexpectedGenericWrite;
        }
        fn status(_: *anyopaque) !@import("../../../metadata/api.zig").MetadataStatus {
            return error.TestUnexpectedMetadataAuthorization;
        }
        fn catalog(raw: *anyopaque, _: A, _: operation.RequestContext, _: @import("../../../system_catalog/server_call.zig").Call) ![]u8 {
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.metadata_reads += 1;
            return error.TestUnexpectedMetadataAuthorization;
        }
        fn write(raw: *anyopaque, _: A, group: u64, table: []const u8, request: local.storage_db_types.BatchRequest) !?void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            try std.testing.expectEqual(@as(u64, 72), group);
            try std.testing.expectEqualStrings("rows", table);
            const command = request.sql_lock orelse return error.TestUnexpectedResult;
            if (command.native_control == null) return error.ExternalTransactionDecisionChanged;
            try std.testing.expect(std.meta.eql(self.expected, command));
            self.deliveries += 1;
            return {};
        }
    };
    const realm: [16]u8 = @splat(0xaa);
    const descriptor: P.Descriptor = .{ .kind = .unlogged, .owner_node_id = 9, .owner_store_id = 11, .generation_instance = @splat(3), .data_generation = 1 };
    const owner: local.storage_transactions.ExternalDecisionOwner = .{ .metadata_incarnation = std.fmt.bytesToHex(realm, .lower), .operation_id = @splat(14), .admission_digest = @splat(15), .expires_at_unix_ns = 1_000_000_000 };
    const admission: @FieldType(native.Command, "admission") = .{
        .purpose = .resolution,
        .binding = .{ .namespace = .{ .home = .data, .group = 72, .incarnation = realm }, .identity = .{ .table_id = 7, .shard_id = 172, .range_id = 272 } },
        .source = .{ .group = 1, .lease = .{ .backend = .{ .incarnation = realm, .id = @splat(2), .fence = 1 }, .database = 4, .node = 9, .principal = @splat(6), .expires_at_ms = 60_000 }, .connection = @splat('a'), .nonce = @splat(8), .standalone = false },
        .transaction = @splat(9),
        .generation = 1,
        .parent_command = .{ .sequence = 1, .nonce = @splat(10), .executor = @splat(11) },
        .serial = 1,
    };
    const control: native.NativeControl = .{
        .route = .{ .metadata_group_id = 1, .metadata_incarnation = owner.metadata_incarnation, .catalog_revision = 2, .table_id = 7, .topology_epoch = 7, .route = .{ .group_id = 72, .range_id = 272, .identity_namespace = .{ .table_id = 7, .shard_id = 172, .range_id = 272 }, .execution = .{ .native_local = descriptor } }, .native_participant = .{ .physical_root_incarnation = 123, .table_id = 7, .shard_id = 172, .range_id = 272, .data_generation = 1 } },
        .owner = owner,
        .decision = .{ .operation = owner.operation_id, .admission = owner.admission_digest },
    };
    var probe: Probe = .{ .expected = .{ .admission = admission, .native_control = control, .operation = .{ .resolve = control.decision } } };
    var server: Server = undefined;
    server.cfg = .{ .deployment_mode = .standalone };
    server.source = .{ .ptr = &probe, .vtable = &.{ .status = Probe.status, .system_catalog = Probe.catalog } };
    server.table_writes = .{ .ptr = &probe, .vtable = &.{ .batch = Probe.batch, .batch_group_local = Probe.write } };
    // Real submission must defer to the receiving native boundary, which has
    // the actual sealed state; the API has no authority to guess its absence.
    try submitOnce(&server, std.testing.allocator, .{}, "rows", probe.expected);
    probe.expected.operation = .{ .prepare = control.decision };
    try submitOnce(&server, std.testing.allocator, .{}, "rows", probe.expected);
    try std.testing.expectEqual(@as(usize, 2), probe.deliveries);
    try std.testing.expectEqual(@as(usize, 0), probe.metadata_reads);
    var invalid = probe.expected;
    invalid.operation = .begin;
    try std.testing.expectError(error.InvalidLockScope, submitOnce(&server, std.testing.allocator, .{}, "rows", invalid));
    invalid = probe.expected;
    invalid.native_control.?.owner.metadata_incarnation[0] = 'b';
    try std.testing.expectError(error.ExternalTransactionDecisionChanged, submitOnce(&server, std.testing.allocator, .{}, "rows", invalid));
    // The distinct receiver fallback remains ABORT-only and still performs
    // canonical metadata authorization. It is not replaced by delivery shape.
    probe.expected.operation = .{ .resolve = control.decision };
    try std.testing.expectError(error.TestUnexpectedMetadataAuthorization, authorize(&server, std.testing.allocator, .{}, 72, "rows", probe.expected));
    try std.testing.expectEqual(@as(usize, 1), probe.metadata_reads);
    try std.testing.expectEqual(@as(usize, 2), probe.deliveries);

    // A gateway that also serves replicated data must forward this exact
    // command to the frozen native owner. A lost reply cannot fall through
    // to either local writer or trigger a second phase-two delivery.
    server.cfg = .{
        .deployment_mode = .distributed,
        .routed_raft_batch_writer = .{ .ptr = &probe, .write_fn = Probe.routed },
        .session_executor = .{ .ptr = &probe, .vtable = &.{ .execute = Probe.execute } },
        .internal_service_secret = "test-internal-service",
    };
    server.source = .{ .ptr = &probe, .vtable = &.{ .status = Probe.status, .system_catalog = Probe.catalog, .native_owner_data_uri = Probe.ownerUri } };
    try std.testing.expectError(error.RaftBatchWriteOutcomeUnknown, submit(&server, std.testing.allocator, .{}, "rows", probe.expected));
    try std.testing.expectEqual(@as(usize, 1), probe.remote_deliveries);
    try std.testing.expectEqual(@as(usize, 1), probe.metadata_reads);
    try std.testing.expectEqual(@as(usize, 2), probe.deliveries);
}

fn testLockAdmission() @FieldType(native.Command, "admission") {
    const realm: [16]u8 = @splat(0xaa);
    const registration: authority.scopes.Registration = .{ .group = 1, .lease = .{ .backend = .{ .incarnation = realm, .id = @splat(2), .fence = 1 }, .database = 4, .node = 9, .principal = @splat(6), .expires_at_ms = 60_000 }, .connection = @splat('a'), .nonce = @splat(8), .standalone = false };
    return .{
        .purpose = .execution,
        .binding = .{ .namespace = .{ .home = .data, .group = 72, .incarnation = realm }, .identity = .{ .table_id = 7, .shard_id = 172, .range_id = 272 } },
        .source = registration,
        .transaction = @splat(9),
        .generation = 1,
        .parent_command = .{ .sequence = 1, .nonce = @splat(10), .executor = @splat(11) },
        .serial = 1,
    };
}

test "SQL native lock enrollment rejoins a lost BEGIN only on its exact live registration" {
    const admission = testLockAdmission();
    var scope: authority.scopes.Record = .{ .registration = try admission.registration() };
    try std.testing.expect(!try observedBegin(admission, null));
    try std.testing.expect(!try observedBegin(admission, scope));
    scope.command = try admission.command();
    try std.testing.expect(try observedBegin(admission, scope));
    var changed = scope;
    changed.command.?.executor[0] ^= 1;
    try std.testing.expectError(error.LockEffectChanged, observedBegin(admission, changed));
    changed = scope;
    changed.registration.lease.backend.fence += 1;
    try std.testing.expectError(error.LockOwnerChanged, observedBegin(admission, changed));
    changed = scope;
    changed.completed = changed.command;
    changed.command = null;
    changed.next_command += 1;
    try std.testing.expectError(error.LockOwnerChanged, observedBegin(admission, changed));
    scope.releasing = true;
    try std.testing.expectError(error.LockOwnerChanged, observedBegin(admission, scope));
    const bounded: operation.RequestContext = .{ .deadline_ns = 1 };
    try std.testing.expect(transientLockRead(bounded, error.Unavailable));
    try std.testing.expect(transientLockRead(bounded, error.Timeout));
    try std.testing.expect(!transientLockRead(.{}, error.Timeout));
    try std.testing.expect(!transientLockRead(bounded, error.LockOwnerChanged));
    try std.testing.expect(!transientLockRead(bounded, error.LockEffectChanged));
}

test "SQL native lock cleanup rejoins only the exact canonically retired enrollment" {
    const admission = testLockAdmission();
    const registration = admission.source;
    const realm = registration.lease.backend.incarnation;
    const part: authority.scopes.Data.Participant = .{ .spec = .{ .table_name = "rows", .route = .{ .metadata_group_id = 1, .metadata_incarnation = std.fmt.bytesToHex(realm, .lower), .catalog_revision = 2, .table_id = 7, .topology_epoch = 3, .route = .{ .group_id = 72, .range_id = 272, .identity_namespace = .{ .table_id = 7, .shard_id = 172, .range_id = 272 } } } }, .admission = admission, .command_open = false };
    var before: authority.scopes.Record = .{ .registration = registration, .data = .{ .next_generation = 2 }, .command = admission.parent_command, .transaction = .{ .id = admission.transaction }, .releasing = true };
    before.data.?.slots[0] = 1;
    var after = before;
    after.data.?.slots[0] = 0;
    after.transaction = null;
    after.released_transaction = before.transaction;
    after.releasing = false;
    const completed: authority.Snapshot = .{ .group = 1, .incarnation = realm, .standalone = false, .head = 4, .scope = after, .owner = null, .next_work = null, .participant = part };
    try std.testing.expect(try confirmsRetiredEnrollment(std.testing.allocator, completed, before, part));
    var changed = completed;
    changed.scope.?.data.?.slots[0] = 1;
    try std.testing.expect(!try confirmsRetiredEnrollment(std.testing.allocator, changed, before, part));
    changed = completed;
    changed.participant = null;
    try std.testing.expect(!try confirmsRetiredEnrollment(std.testing.allocator, changed, before, part));
    changed = completed;
    changed.participant.?.spec.schema_version = 99;
    try std.testing.expect(!try confirmsRetiredEnrollment(std.testing.allocator, changed, before, part));
    changed = completed;
    changed.participant.?.spec.route.catalog_revision += 1;
    try std.testing.expect(try confirmsRetiredEnrollment(std.testing.allocator, changed, before, part));
    changed = completed;
    changed.scope.?.registration.nonce[0] ^= 1;
    try std.testing.expect(!try confirmsRetiredEnrollment(std.testing.allocator, changed, before, part));
    changed = completed;
    changed.scope.?.released_transaction.?.id[0] ^= 1;
    try std.testing.expect(!try confirmsRetiredEnrollment(std.testing.allocator, changed, before, part));
    changed = completed;
    changed.scope.?.data.?.next_generation = 1;
    try std.testing.expect(!try confirmsRetiredEnrollment(std.testing.allocator, changed, before, part));
    changed = completed;
    changed.incarnation[0] ^= 1;
    try std.testing.expect(!try confirmsRetiredEnrollment(std.testing.allocator, changed, before, part));
    changed = completed;
    changed.scope.?.command = null;
    changed.scope.?.completed = before.command;
    changed.scope.?.next_command = 2;
    try std.testing.expect(try confirmsRetiredEnrollment(std.testing.allocator, changed, before, part));
    changed.scope.?.command = .{ .sequence = 2, .nonce = @splat(21), .executor = @splat(22) };
    try std.testing.expect(!try confirmsRetiredEnrollment(std.testing.allocator, changed, before, part));

    // The scheduler moves between directory selection and authorization.
    // No native Data success or retirement ACK is fabricated: every attempted
    // metadata mutation is rejected, and the function must return pending.
    const Probe = struct {
        before: authority.Snapshot,
        after: authority.Snapshot,
        reads: usize = 0,
        fn status(_: *anyopaque) !@import("../../../metadata/api.zig").MetadataStatus {
            return error.TestUnexpectedStatus;
        }
        fn catalog(raw: *anyopaque, a: A, _: operation.RequestContext, input: @import("../../../system_catalog/server_call.zig").Call) ![]u8 {
            const self: *@This() = @ptrCast(@alignCast(raw));
            if (input != .sql_lock_read) return error.TestUnexpectedMutation;
            self.reads += 1;
            var snapshot = if (self.reads <= 2) self.before else self.after;
            if (input.sql_lock_read.participant == null) snapshot.participant = null;
            return std.json.Stringify.valueAlloc(a, snapshot, .{});
        }
    };
    var probe: Probe = .{ .before = .{ .group = 1, .incarnation = realm, .standalone = false, .head = 3, .scope = before, .owner = null, .next_work = null, .participant = part }, .after = completed };
    var server: Server = undefined;
    server.cfg = .{ .deployment_mode = .standalone };
    server.source = .{ .ptr = &probe, .vtable = &.{ .status = Probe.status, .system_catalog = Probe.catalog } };
    server.table_reads = null;
    server.table_writes = null;
    // Selection already made a linearizable participant read. Reach the
    // absent data transport without another catalog request. A wrong route,
    // retired slot, or new metadata incarnation cannot reach that transport.
    const query: native.Query = .{ .admission = admission, .command_control = true };
    const a = std.testing.allocator;
    try std.testing.expectError(error.UnsupportedOperation, observeParticipant(&server, a, .{}, "rows", query, &probe.before));
    try std.testing.expectError(error.IdentityNamespaceMismatch, observeParticipant(&server, a, .{}, "other", query, &probe.before));
    try std.testing.expectError(error.LockOwnerChanged, observeParticipant(&server, a, .{}, "rows", query, &completed));
    var wrong_realm = probe.before;
    wrong_realm.incarnation[0] ^= 1;
    try std.testing.expectError(error.LockOwnerChanged, observeParticipant(&server, a, .{}, "rows", query, &wrong_realm));
    try std.testing.expectEqual(@as(usize, 0), probe.reads);
    const request: authority.Request = .{ .admission = .{ .nonce = @splat(1), .head = 3 }, .incarnation = realm, .standalone = false, .database = 4, .actor = .{ .session_user = .bootstrap, .credential = "" }, .backend = registration.lease.backend, .operation = .close_step };
    try std.testing.expect(!try beforeMetadataMutation(&server, std.testing.allocator, .{}, request));
    try std.testing.expectEqual(@as(usize, 4), probe.reads);
}
