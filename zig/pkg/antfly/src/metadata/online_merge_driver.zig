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

//! Executable authenticated adapter for the existing durable merge scheduler.
//! Every effect is a normal replicated owner command or one bounded immutable
//! page preparation. Metadata publication is exclusively the lease-fenced CAS.
const std = @import("std");
const record_reader = @import("antfly-json").records;
const online = @import("online_merge.zig");
const table = @import("table_manager.zig");
const state_mod = @import("transition_state.zig");
const io_contract = @import("antfly_local_sources").storage_db_online_merge_io_contract;
const types = @import("antfly_local_sources").storage_db_types;
const page = @import("antfly_local_sources").storage_db_merge_page_contract;
const api = @import("../api/http_client.zig");
const http = @import("antfly_local_sources").common_http_http_common;
const operation = @import("antfly_local_sources").api_operation;
const Allocator = std.mem.Allocator;
const merge_write = @import("../replication/online_merge_write.zig");
const DagHandoff = @import("antfly_local_sources").storage_db_dag_activation_contract.authority.AuthorityHandoff;
const Assignment = @import("../replication/shard_work_routing.zig").Assignment;

fn artifactCatalogsCompatible(donor: ?@import("antfly_local_sources").storage_db_artifact_inventory.Binding, receiver: ?@import("antfly_local_sources").storage_db_artifact_inventory.Binding) bool {
    const source_binding = donor orelse return false;
    const target_binding = receiver orelse return false;
    return source_binding.compatible(target_binding);
}

test "metadata ordered artifact inventory admission requires matching catalogs on both owners" {
    const binding: @import("antfly_local_sources").storage_db_artifact_inventory.Binding = .{ .epoch = 1, .digest = @splat(1), .semantic_digest = @splat(3) };
    try std.testing.expect(!artifactCatalogsCompatible(null, binding));
    try std.testing.expect(!artifactCatalogsCompatible(binding, null));
    try std.testing.expect(!artifactCatalogsCompatible(binding, .{ .epoch = 2, .digest = @splat(2), .semantic_digest = @splat(4) }));
    try std.testing.expect(artifactCatalogsCompatible(binding, .{ .epoch = 2, .digest = @splat(2), .semantic_digest = binding.semantic_digest }));
}

const StatusResponses = struct {
    donor: api.QueryResponse,
    receiver: api.QueryResponse,
    fn deinit(self: *StatusResponses, alloc: Allocator) void {
        self.donor.deinit(alloc);
        self.receiver.deinit(alloc);
    }
};

/// Both independent read-index probes share one turn budget. Serial probes
/// can starve the copy forever when each fits the budget but their sum does
/// not. Responses own separate buffers; parsing into the turn arena remains
/// single-threaded. Every error joins the read before releasing its inputs.
fn concurrentStatuses(io: std.Io, alloc: Allocator, worker: anytype) !StatusResponses {
    const Worker = switch (@typeInfo(@TypeOf(worker))) {
        .pointer => |pointer| pointer.child,
        else => @TypeOf(worker),
    };
    var donor = io.concurrent(Worker.run, .{ worker, io_contract.Side.donor }) catch {
        // Inline runtimes and a saturated general lane retain the previous
        // bounded serial path; lack of a spare task is not new merge debt.
        var source_response = try worker.run(.donor);
        errdefer source_response.deinit(alloc);
        return .{ .donor = source_response, .receiver = try worker.run(.receiver) };
    };
    var receiver = worker.run(.receiver) catch |err| {
        if (donor.cancel(io)) |response| {
            var discarded = response;
            discarded.deinit(alloc);
        } else |_| {}
        return err;
    };
    errdefer receiver.deinit(alloc);
    return .{ .donor = try donor.await(io), .receiver = receiver };
}

test "online merge status probes overlap and join both error paths" {
    const Worker = struct {
        io: std.Io,
        entered: std.atomic.Value(u32) = .init(0),
        both_entered: std.Io.Event = .unset,
        fail: ?io_contract.Side,
        fn run(self: *@This(), side: io_contract.Side) !api.QueryResponse {
            if (self.entered.fetchAdd(1, .acq_rel) == 1) self.both_entered.set(self.io);
            // This rendezvous fails if either status is awaited before the
            // other starts; it does not rely on an elapsed-time assertion.
            try self.both_entered.waitTimeout(self.io, .{
                .duration = .{ .raw = .fromSeconds(2), .clock = .awake },
            });
            if (self.fail == side) return error.Timeout;
            return .{ .body = try std.testing.allocator.dupe(u8, @tagName(side)) };
        }
    };
    for ([_]?io_contract.Side{ null, .donor, .receiver }) |fail| {
        var worker: Worker = .{ .io = std.testing.io, .fail = fail };
        if (fail != null) {
            try std.testing.expectError(error.Timeout, concurrentStatuses(std.testing.io, std.testing.allocator, &worker));
        } else {
            var responses = try concurrentStatuses(std.testing.io, std.testing.allocator, &worker);
            defer responses.deinit(std.testing.allocator);
            try std.testing.expectEqualStrings("donor", responses.donor.body);
            try std.testing.expectEqualStrings("receiver", responses.receiver.body);
        }
        try std.testing.expectEqual(@as(u32, 2), worker.entered.load(.acquire));
    }
}

test "online merge status probes preserve inline progress when concurrency is unavailable" {
    var unavailable = std.Io.Threaded.init(std.testing.allocator, .{ .concurrent_limit = .nothing });
    defer unavailable.deinit();
    const Worker = struct {
        calls: u32 = 0,
        fail: ?io_contract.Side,
        fn run(self: *@This(), side: io_contract.Side) !api.QueryResponse {
            try std.testing.expectEqual(if (self.calls == 0) io_contract.Side.donor else .receiver, side);
            self.calls += 1;
            if (self.fail == side) return error.Timeout;
            return .{ .body = try std.testing.allocator.dupe(u8, @tagName(side)) };
        }
    };
    for ([_]?io_contract.Side{ null, .donor, .receiver }) |fail| {
        var worker: Worker = .{ .fail = fail };
        if (fail != null) {
            try std.testing.expectError(error.Timeout, concurrentStatuses(unavailable.io(), std.testing.allocator, &worker));
        } else {
            var responses = try concurrentStatuses(unavailable.io(), std.testing.allocator, &worker);
            defer responses.deinit(std.testing.allocator);
            try std.testing.expectEqualStrings("donor", responses.donor.body);
            try std.testing.expectEqualStrings("receiver", responses.receiver.body);
        }
        try std.testing.expectEqual(@as(u32, if (fail == .donor) 1 else 2), worker.calls);
    }
}

pub const Context = struct {
    record: state_mod.MergeTransitionRecord,
    donor: ?table.RangeRecord,
    receiver: table.RangeRecord,
    authority: union(enum) {
        raft: @import("reconcile_lease.zig").ReconcileLeaseRecord,
        quepaxa: @import("quepaxa_catalog.zig").ReadCut,
    },
};
pub fn validateContext(context: Context, expected: online.State) !void {
    const current = context.record.online orelse return error.OnlineMergeRevisionChanged;
    try current.validateRecord(context.record);
    if (!current.eql(expected)) return error.OnlineMergeRevisionChanged;
    const receiver = context.receiver;
    if (receiver.table_id != expected.scope.receiver_namespace.table_id or
        table.rangeDocIdentityShardId(receiver) != expected.scope.receiver_namespace.shard_id or
        table.rangeDocIdentityRangeId(receiver) != expected.scope.receiver_namespace.range_id) return error.OnlineMergeReceiptMismatch;
    if (context.donor) |donor| {
        if (donor.table_id != expected.scope.fence.namespace.table_id or
            table.rangeDocIdentityShardId(donor) != expected.scope.fence.namespace.shard_id or
            table.rangeDocIdentityRangeId(donor) != expected.scope.fence.namespace.range_id) return error.OnlineMergeReceiptMismatch;
    } else if (expected.phase != .release and expected.phase != .complete) return error.OnlineMergeReceiptMismatch;
}

pub const Routes = struct {
    donor_uri: []const u8,
    receiver_uri: []const u8,
    donor_replica_uris: []const []const u8,
    donor_work: ?Assignment = null,
    receiver_work: ?Assignment = null,

    pub fn deinit(self: @This(), alloc: Allocator) void {
        alloc.free(self.donor_uri);
        alloc.free(self.receiver_uri);
        for (self.donor_replica_uris) |uri| alloc.free(uri);
        alloc.free(self.donor_replica_uris);
    }
};

pub const Catalog = struct {
    ptr: *anyopaque,
    routing: @import("../api/table_catalog.zig").CatalogSource,
    vtable: *const VTable,
    internal_service_secret: ?[]const u8,
    internal_service_issuer: ?[]const u8,
    require_receiver_cutover_receipt: bool = false,
    /// Borrowed from a scheduler that creates a new driver on each turn.
    artifact_peers: ?*ArtifactPeers = null,

    pub const HistoryDrain = enum { no_history, unsealed, draining, ready };

    pub const VTable = struct {
        current: *const fn (*anyopaque, online.State) anyerror!online.Driver.Current,
        context: *const fn (*anyopaque, Allocator, online.State, operation.RequestContext) anyerror!Context,
        admission: *const fn (*anyopaque, Allocator, state_mod.MergeTransitionRecord, operation.RequestContext) anyerror!Context,
        routes: *const fn (*anyopaque, Allocator, u64, u64, ?u64, operation.RequestContext) anyerror!Routes,
        dag_producers: ?*const fn (*anyopaque, Allocator, online.State, operation.RequestContext) anyerror![]online.DagProducer = null,
        admit: *const fn (*anyopaque, Context, online.State, operation.RequestContext) anyerror!void,
        compare_and_set: *const fn (*anyopaque, online.State, online.State, bool, ?@import("storage/apply_store.zig").OnlineMergeCutoverBounds) anyerror!bool,
        io: *const fn (*anyopaque) anyerror!std.Io,
    };
};

pub const Runtime = struct {
    driver: online.Driver,
    destroy: *const fn (*anyopaque) void,
    pub fn deinit(self: *Runtime) void {
        self.destroy(self.driver.ptr);
        self.* = undefined;
    }
};

pub fn create(alloc: Allocator, catalog: Catalog, executor: http.RequestExecutor, capabilities: online.Capabilities) !Runtime {
    try capabilities.require();
    const T = Adapter;
    const value = try alloc.create(T);
    value.* = .{ .catalog = catalog, .executor = executor, .alloc = alloc };
    return .{ .driver = .{ .ptr = value, .capabilities = capabilities, .observe = T.observe, .execute = T.execute, .compare_and_set = T.cas, .release_observation = T.releaseObservation, .current_state = T.current, .admit = T.admit }, .destroy = T.destroy };
}

fn validatePreparedFields(request: types.BatchRequest, comptime allowed: []const []const u8) !void {
    merge_write.validateFields(request, allowed) catch return error.OnlineMergeReceiptMismatch;
}

fn readyForProofAdoption(state: online.State, receipt: page.Progress) bool {
    return state.phase == .final_tail and receipt.phase == .tail and receipt.provenance_pending and
        receipt.tail_sequence == state.final_sequence and receipt.tail_offset == 0 and receipt.assembly == null;
}

fn validatePrepared(state: online.State, operation_kind: @FieldType(io_contract.Request, "operation"), result: io_contract.Prepared) !void {
    if (!std.meta.eql(result.scope, state.scope)) return error.OnlineMergeReceiptMismatch;
    if (operation_kind == .proof_adoption) {
        const receipt = operation_kind.proof_adoption.receipt;
        if (!readyForProofAdoption(state, receipt) or !receipt.source.eql(try state.sourceIdentity()))
            return error.OnlineMergeReceiptMismatch;
        const request = result.request orelse return error.OnlineMergeProvenanceAdoptionRequired;
        if (request.merge_proof_adoption != null)
            return merge_write.validateProofAdoption(request, state) catch error.OnlineMergeReceiptMismatch;
        merge_write.validate(request, state, state.scope.fence.peer_group_id) catch return error.OnlineMergeReceiptMismatch;
        const command = request.merge_page orelse return error.OnlineMergeReceiptMismatch;
        if (command.tail == null or command.tail.? != .finish or command.tail.?.finish.adoption_end == null)
            return error.OnlineMergeReceiptMismatch;
    }
    const request = result.request orelse return;
    // Reject unrelated controls, including future fields by default.
    if (request.merge_checkpoint != null) {
        try validatePreparedFields(request, &.{ "merge_checkpoint", "merge_replication" });
    } else try validatePreparedFields(request, &.{ "merge_replication", "merge_page", "writes", "deletes" });
    const context = request.merge_replication orelse return error.OnlineMergeReceiptMismatch;
    if (context.transition_id != state.scope.fence.transition_id or context.donor_group_id != state.scope.fence.owner_group_id or context.receiver_group_id != state.scope.fence.peer_group_id or
        !context.identity_namespace.eql(state.scope.receiver_namespace)) return error.OnlineMergeReceiptMismatch;
    if (request.merge_checkpoint) |actual| {
        if (operation_kind != .checkpoint) return error.OnlineMergeReceiptMismatch;
        var expected = operation_kind.checkpoint;
        if (!std.meta.eql(context.copy_attempt, actual.copy_attempt)) return error.OnlineMergeReceiptMismatch;
        // Native accept reserves the tuple before a copy attempt is bound;
        // rollback may likewise close that exact initial zero-attempt tuple.
        if (actual.kind == .accept and !std.meta.eql(actual.copy_attempt, types.MergeCopyAttempt{})) return error.OnlineMergeReceiptMismatch;
        if ((actual.kind == .accept or actual.kind == .rollback) and std.meta.eql(actual.copy_attempt, types.MergeCopyAttempt{})) expected.copy_attempt = .{};
        if (!std.meta.eql(actual.copy_attempt, types.MergeCopyAttempt{}) and !std.meta.eql(actual.copy_attempt, state.scope.copy_attempt)) return error.OnlineMergeReceiptMismatch;
        inline for (@typeInfo(types.MergeReplicationCheckpoint).@"struct".field_names, @typeInfo(types.MergeReplicationCheckpoint).@"struct".field_types) |reflected_name, field_type| {
            if (comptime std.mem.eql(u8, reflected_name, "page_source_catalogs")) {
                if ((actual.page_source_catalogs == null) != (expected.page_source_catalogs == null)) return error.OnlineMergeReceiptMismatch;
                if (actual.page_source_catalogs) |left| {
                    const right = expected.page_source_catalogs.?;
                    if (!std.mem.eql(u8, left.indexes, right.indexes) or !std.mem.eql(u8, left.enrichments, right.enrichments) or
                        !std.mem.eql(u8, left.resolvers, right.resolvers)) return error.OnlineMergeReceiptMismatch;
                }
            } else if (comptime field_type == []const u8) {
                if (!std.mem.eql(u8, @field(actual, reflected_name), @field(expected, reflected_name))) return error.OnlineMergeReceiptMismatch;
            } else if (!std.meta.eql(@field(actual, reflected_name), @field(expected, reflected_name))) return error.OnlineMergeReceiptMismatch;
        }
        return;
    }
    if (!std.meta.eql(context.copy_attempt, state.scope.copy_attempt)) return error.OnlineMergeReceiptMismatch;
    const receipt = switch (operation_kind) {
        .cleanup, .tail => |value| value,
        .snapshot, .integrity => |value| value.receipt,
        .proof_adoption => |value| value.receipt,
        else => return error.OnlineMergeReceiptMismatch,
    };
    const command = request.merge_page orelse return error.OnlineMergeReceiptMismatch;
    const next_sequence = std.math.add(u64, receipt.sequence, 1) catch return error.OnlineMergeReceiptMismatch;
    if (!command.source.eql(try state.sourceIdentity()) or command.phase != receipt.phase or command.sequence != next_sequence or
        !std.mem.eql(u8, command.after, receipt.cursor)) return error.OnlineMergeReceiptMismatch;
    page.validateRequest(request) catch return error.OnlineMergeReceiptMismatch;
    if (command.tail) |tail| if (tail == .finish) {
        if (tail.finish.adoption_end != null and operation_kind != .proof_adoption)
            return error.OnlineMergeReceiptMismatch;
        // An unqualified donor finish cannot advance a receiver still
        // adopting its imported proofs.
        _ = page.plan(receipt, request) catch |err| switch (err) {
            error.OnlineMergeProvenanceAdoptionRequired => return err,
            else => return error.OnlineMergeReceiptMismatch,
        };
    };
}

fn validateRevocation(state: online.State, result: io_contract.Prepared) !types.BatchRequest {
    if (!std.meta.eql(result.scope, state.scope)) return error.OnlineMergeReceiptMismatch;
    const batch = result.request orelse return error.OnlineMergeReceiptMismatch;
    if (batch.merge_source_transition) |command| {
        if (command.kind != .rollback or command.transition_id != state.scope.fence.transition_id or command.receiver_group_id != state.scope.fence.peer_group_id) return error.OnlineMergeReceiptMismatch;
        try validatePreparedFields(batch, &.{"merge_source_transition"});
    } else if (batch.relational_topology) |command| {
        if (command.action != .abort_transition or !command.fence.eql(state.scope.fence) or command.transfer != null) return error.OnlineMergeReceiptMismatch;
        try validatePreparedFields(batch, &.{"relational_topology"});
    } else return error.OnlineMergeReceiptMismatch;
    return batch;
}

/// Keep only a peer choice for each snapshot being recovered. Transfer
/// offsets and verification progress remain in the receiving replica's ledger.
pub const ArtifactPeers = struct {
    const Choice = struct { index: usize = 0, seen: bool = false };
    choices: std.AutoArrayHashMapUnmanaged(u64, Choice) = .empty,

    pub fn deinit(self: *ArtifactPeers, alloc: Allocator) void {
        self.choices.deinit(alloc);
    }

    pub fn retainSnapshots(self: *ArtifactPeers, records: []const state_mod.MergeTransitionRecord) void {
        if (self.choices.count() == 0) return;
        for (records) |record| {
            const state = record.online orelse continue;
            if (state.phase != .snapshot) continue;
            if (self.choices.getPtr(record.transition_id)) |choice| choice.seen = true;
        }
        var i = self.choices.count();
        while (i > 0) {
            i -= 1;
            const choice = &self.choices.values()[i];
            if (choice.seen) choice.seen = false else self.choices.swapRemoveAt(i);
        }
    }

    fn cursor(self: *ArtifactPeers, alloc: Allocator, transition: u64) !*usize {
        const entry = try self.choices.getOrPut(alloc, transition);
        if (!entry.found_existing) entry.value_ptr.* = .{};
        return &entry.value_ptr.index;
    }
};

fn artifactSlice(cursor: *usize, replicas: []const []const u8, target: []const u8, worker: anytype) !void {
    // Skip self without spending a scheduler tick. A successful bounded slice
    // keeps its peer; errors advance discovery so one absent pin cannot starve
    // a healthy replica. At most one remote candidate is contacted per call.
    for (0..replicas.len) |_| {
        const peer = replicas[cursor.* % replicas.len];
        if (std.mem.eql(u8, peer, target)) {
            cursor.* +%= 1;
            continue;
        }
        worker.run(peer) catch |err| {
            cursor.* +%= 1;
            return err;
        };
        return;
    }
    return error.OnlineSourcePinMissing;
}

const Adapter = struct {
    catalog: Catalog,
    executor: http.RequestExecutor,
    alloc: Allocator,
    artifact_peer_cursor: usize = 0,
    const Self = @This();
    const Owned = struct {
        arena: *std.heap.ArenaAllocator,
        context: Context,
        request: operation.RequestContext,
        donor_uri: []const u8,
        receiver_uri: []const u8,
        donor_replica_uris: []const []const u8,
        donor_work: ?Assignment,
        receiver_work: ?Assignment,
        receiver_status: ?io_contract.ReceiverStatus = null,
        producer_route: ?struct { group: u64, uri: []const u8, assignment: Assignment } = null,
        fn work(self: Owned, group: u64) ?Assignment {
            if (self.producer_route) |route| if (route.group == group) return route.assignment;
            return if (group == self.context.record.donor_group_id) self.donor_work else self.receiver_work;
        }

        fn uri(self: Owned, group: u64) ![]const u8 {
            if (self.producer_route) |route| if (route.group == group) return route.uri;
            if (group == self.context.record.donor_group_id) return self.donor_uri;
            if (group == self.context.record.receiver_group_id) return self.receiver_uri;
            return error.OnlineSourceScopeChanged;
        }
    };
    fn destroy(ptr: *anyopaque) void {
        const self: *Self = @ptrCast(@alignCast(ptr));
        self.alloc.destroy(self);
    }
    fn current(ptr: *anyopaque, expected: online.State) !online.Driver.Current {
        const self: *Self = @ptrCast(@alignCast(ptr));
        return self.catalog.vtable.current(self.catalog.ptr, expected);
    }
    fn admit(ptr: *anyopaque, queued: state_mod.MergeTransitionRecord) !?online.State {
        const self: *Self = @ptrCast(@alignCast(ptr));
        const arena = try self.alloc.create(std.heap.ArenaAllocator);
        arena.* = std.heap.ArenaAllocator.init(self.alloc);
        defer {
            arena.deinit();
            self.alloc.destroy(arena);
        }
        const alloc = arena.allocator();
        const request: operation.RequestContext = .{ .deadline_ns = @import("antfly_platform").time.monotonicNs() + 2 * std.time.ns_per_s };
        const context = try self.catalog.vtable.admission(self.catalog.ptr, alloc, queued, request);
        if (context.record.online) |existing| {
            try existing.validateRecord(context.record);
            return existing;
        }
        if (context.record.phase != .prepare or context.record.rollback_reason != null) return null;
        // Coordinated tables additionally require the exact immutable
        // catalog/activation proof on BOTH owners below. REF3 retains
        // integrity changes in the same committed frames as primary rows.
        try context.record.table_contract.validateForMerge(context.record.allow_doc_identity_reassignment);
        const source_identity = context.record.table_contract.source_identity;
        const target_identity = context.record.table_contract.target_identity;
        // Current source admission is same-table/no identity reassignment.
        if (source_identity.shard_id != context.record.donor_group_id or target_identity.shard_id != context.record.receiver_group_id) return null;
        var initial: online.State = .{ .scope = .{
            .fence = .{ .transition_id = context.record.transition_id, .owner_group_id = context.record.donor_group_id, .peer_group_id = context.record.receiver_group_id, .namespace = .{ .table_id = context.record.table_contract.table_id, .shard_id = source_identity.shard_id, .range_id = source_identity.range_id }, .role = .merge_source, .attempt = 0, .admission_epoch = 0, .catalog_digest = @splat(0) },
            .receiver_namespace = .{ .table_id = context.record.table_contract.table_id, .shard_id = target_identity.shard_id, .range_id = target_identity.range_id },
            .consumer_epoch = 0,
            .copy_attempt = .{ .donor_term = 0, .sequence = 0 },
        } };
        const resolved = try self.catalog.vtable.routes(self.catalog.ptr, alloc, context.record.table_contract.table_id, context.record.donor_group_id, context.record.receiver_group_id, request);
        const owned: Owned = .{ .arena = arena, .context = context, .request = request, .donor_uri = resolved.donor_uri, .receiver_uri = resolved.receiver_uri, .donor_replica_uris = resolved.donor_replica_uris, .donor_work = resolved.donor_work, .receiver_work = resolved.receiver_work };
        const donor = try self.fetch(io_contract.AdmissionFacts, owned, initial, .{ .admission = .donor });
        const receiver = try self.fetch(io_contract.AdmissionFacts, owned, initial, .{ .admission = .receiver });
        if (!donor.namespace.eql(initial.scope.fence.namespace) or !receiver.namespace.eql(initial.scope.receiver_namespace)) return error.OnlineMergeReceiptMismatch;
        if (donor.dag_enrollment != null or receiver.dag_enrollment != null) {
            const donor_enrollment = donor.dag_enrollment orelse return null;
            if (!donor_enrollment.matchesMerge(initial.scope.fence.namespace, initial.scope.receiver_namespace) or
                !std.meta.eql(donor.dag_enrollment, receiver.dag_enrollment)) return null;
            initial.dag_enrollment = donor_enrollment;
            if (initial.movesDagAuthority() and context.authority != .quepaxa) return null;
        }
        if (donor.guarded_vectors or receiver.guarded_vectors) {
            // Only QuePaxa has checked the explicit all-member capability.
            // Raft retains its existing ordinary guarded driver.
            if (context.authority != .quepaxa or !donor.guarded_vectors or !receiver.guarded_vectors) return null;
            if (donor.eligible or receiver.eligible) return null;
            initial.version = 2;
        } else if (!donor.eligible or !receiver.eligible) return null;
        // Older owners can report row-derived eligibility but cannot
        // manufacture the ordered inventory proof added by protocol 13.
        if (!artifactCatalogsCompatible(donor.artifact_catalog, receiver.artifact_catalog)) return null;
        initial.artifact_catalog = donor.artifact_catalog;
        initial.receiver_artifact_catalog = receiver.artifact_catalog;
        const coordinated = context.record.table_contract.integrity_protocol != .none;
        if (coordinated != (donor.integrity != null) or coordinated != (receiver.integrity != null)) return null;
        if (coordinated) {
            if (!std.meta.eql(donor.integrity, receiver.integrity) or
                !std.mem.eql(u8, &donor.integrity.?.catalog_digest, &donor.catalog_digest) or
                !std.mem.eql(u8, &receiver.integrity.?.catalog_digest, &receiver.catalog_digest)) return error.OnlineMergeReceiptMismatch;
        }
        if (donor.next_topology_epoch == 0 or donor.next_consumer_epoch == 0 or donor.donor_term == 0 or donor.next_copy_sequence == 0) return error.OnlineMergeReceiptMismatch;
        initial.scope.fence.catalog_digest = donor.catalog_digest;
        initial.scope.fence.admission_epoch = donor.next_topology_epoch;
        initial.scope.fence.attempt = donor.next_consumer_epoch;
        initial.scope.consumer_epoch = donor.next_consumer_epoch;
        initial.scope.copy_attempt = .{ .donor_term = donor.donor_term, .sequence = donor.next_copy_sequence };
        try initial.validateRecord(context.record);
        // Exact immutable record + lease CAS prevents conversion after a
        // competing ordinary step/cancellation/schema or placement change.
        try self.catalog.vtable.admit(self.catalog.ptr, context, initial, request);
        return initial;
    }
    fn timeout(request: operation.RequestContext) !u32 {
        try request.ensureActive();
        const remaining = (request.deadline_ns orelse return error.DeadlineExceeded) -| @import("antfly_platform").time.monotonicNs();
        if (remaining < std.time.ns_per_ms) return error.DeadlineExceeded;
        return @intCast(@min(2000, remaining / std.time.ns_per_ms));
    }
    fn releaseObservation(_: *anyopaque, observation: *online.Observation) void {
        if (observation.owned_arena) |arena| {
            const alloc = arena.child_allocator;
            arena.deinit();
            alloc.destroy(arena);
        }
        observation.owned_arena = null;
        observation.execution_context = null;
    }
    fn begin(self: *Self, state: online.State, completing_release: bool) !Owned {
        const arena = try self.alloc.create(std.heap.ArenaAllocator);
        arena.* = std.heap.ArenaAllocator.init(self.alloc);
        errdefer {
            arena.deinit();
            self.alloc.destroy(arena);
        }
        const request: operation.RequestContext = .{ .deadline_ns = @import("antfly_platform").time.monotonicNs() + 2 * std.time.ns_per_s };
        const context = try self.catalog.vtable.context(self.catalog.ptr, arena.allocator(), state, request);
        // Raft probes both decoder capabilities before admitting context
        // audiences, even when observation reads only the donor.
        const needs_receiver_route = state.needsReceiver() or completing_release or (state.phase == .admit and context.authority == .raft);
        const resolved = try self.catalog.vtable.routes(self.catalog.ptr, arena.allocator(), state.scope.fence.namespace.table_id, state.scope.fence.owner_group_id, if (needs_receiver_route) state.scope.fence.peer_group_id else null, request);
        return .{ .arena = arena, .context = context, .request = request, .donor_uri = resolved.donor_uri, .receiver_uri = resolved.receiver_uri, .donor_replica_uris = resolved.donor_replica_uris, .donor_work = resolved.donor_work, .receiver_work = resolved.receiver_work };
    }
    // Every donor must expose a sealed cut and drain its changefeeds before
    // publishing the merged range. Only a typed, unsupported history source
    // can omit a cut. Timeouts and missing routes keep the donor in place.
    fn historyDrain(self: *Self, owned: Owned, state: online.State) !Catalog.HistoryDrain {
        const alloc = owned.arena.allocator();
        const name = owned.context.record.table_contract.table_name;
        const uri = owned.donor_uri;
        const request = owned.request;
        const table_catalog = @import("../api/table_catalog.zig");
        const source = self.catalog.routing;
        const budget = source.requestBudget(request);
        var routing = (try table_catalog.captureTableRouting(alloc, source, name, budget, true)) orelse return error.OnlineMergeRevisionChanged;
        defer routing.deinit(alloc);
        const scope = state.scope;
        const group = scope.fence.owner_group_id;
        const route = for (routing.ranges) |range| {
            if (range.group_id == group) break routing.routeForRange(range);
        } else return error.OnlineMergeRevisionChanged;
        if (route.identity_namespace.table_id != scope.fence.namespace.table_id or
            route.identity_namespace.shard_id != scope.fence.namespace.shard_id or
            route.identity_namespace.range_id != scope.fence.namespace.range_id)
            return error.OnlineMergeRevisionChanged;
        const live_table = for (routing.snapshot.value.tables) |candidate| {
            if (candidate.table_id == routing.table_id) break candidate;
        } else return error.OnlineMergeRevisionChanged;
        const fence = routing.fenceForRoute(route);
        var transport = self.client(alloc);
        const expected = @import("changefeed_control.zig").tableBinding(live_table);
        const qualified = transport.fetchGroupHistoryOwner(uri, group, name, .{ .version = 1, .expected_table_binding = expected }, fence, request) catch |err| switch (err) {
            error.ChangefeedCapabilityUnsupported => return .no_history,
            else => return err,
        };
        const cut = (try transport.fetchGroupMergeHistoryCut(uri, group, name, .{
            .namespace = qualified.owner.namespace,
            .transition = scope.fence.transition_id,
            .receiver_group = scope.fence.peer_group_id,
            .root_generation = qualified.owner.root_generation,
            .require_completion_drain = true,
        }, fence, request)) orelse return .unsealed;
        return if (cut.retirementReady()) .ready else .draining;
    }

    fn client(self: *Self, alloc: Allocator) api.ApiHttpClient {
        var result = api.ApiHttpClient.init(alloc, self.executor);
        _ = result.withInternalServiceAuth(self.catalog.internal_service_secret, self.catalog.internal_service_issuer);
        return result;
    }
    fn fetch(self: *Self, comptime T: type, owned: Owned, state: online.State, op: @FieldType(io_contract.Request, "operation")) !T {
        const alloc = owned.arena.allocator();
        const request: io_contract.Request = .{ .scope = state.scope, .operation = op };
        var transport = self.client(alloc);
        var cancellation: http.RequestCancellation = .{ .borrowed_context = owned.request.cancellation.ptr, .borrowed_is_cancelled = owned.request.cancellation.is_cancelled_fn };
        var response = transport.fetchGroupOnlineMergeIoWithWork(try owned.uri(request.ownerGroup()), request.ownerGroup(), owned.context.record.table_contract.table_name, request, try timeout(owned.request), &cancellation, owned.work(request.ownerGroup())) catch |err| {
            // Both page kinds read the same pinned source.afb2 file.
            if (err == error.OnlineSourcePinMissing and (op == .snapshot or op == .integrity)) {
                // Publication is replicated; its export receipt is local.
                // Prefer the new leader's own verified immutable seal.
                // Its supervised exporter survives these short RPC polls.
                // Only a genuinely absent seal needs replica transfer.
                const certificate = self.fetch(?@import("antfly_local_sources").storage_source_snapshot.Certificate, owned, state, .publication) catch |recovery_error| {
                    if (recovery_error != error.OnlineSourcePinMissing) return recovery_error;
                    try self.rehydrate(owned, state);
                    return error.OnlineMergeArtifactPending;
                };
                if (certificate) |value| {
                    if (state.certificate == null or !value.eql(state.certificate.?)) return error.OnlineMergeReceiptMismatch;
                }
                return error.OnlineMergeArtifactPending;
            }
            return err;
        };
        defer response.deinit(alloc);
        return record_reader.parseFromSliceLeaky(T, alloc, response.body, .{ .allocate = .alloc_always });
    }
    const ReplicaTransport = struct {
        self: *Self,
        uri: []const u8,
        scope: @import("antfly_local_sources").storage_db_online_source_contract.Scope,
        pub fn onlineSourceArtifact(replica: *@This(), alloc: Allocator, group: u64, table_name: []const u8, request: @import("antfly_local_sources").storage_db_source_artifact_transfer.Request, context: operation.RequestContext) ![]u8 {
            if (group != replica.scope.fence.owner_group_id or !std.meta.eql(request.scope(), replica.scope)) return error.OnlineSourceScopeChanged;
            var transport = replica.self.client(alloc);
            var cancel: http.RequestCancellation = .{ .borrowed_context = context.cancellation.ptr, .borrowed_is_cancelled = context.cancellation.is_cancelled_fn };
            var result = try transport.fetchGroupOnlineMergeIo(replica.uri, group, table_name, .{ .scope = replica.scope, .operation = .{ .artifact = request } }, try timeout(context), &cancel);
            defer result.deinit(alloc);
            return alloc.dupe(u8, result.body);
        }
    };
    fn artifactCursor(self: *Self, transition: u64) !*usize {
        if (self.catalog.artifact_peers) |peers| return peers.cursor(self.alloc, transition);
        return &self.artifact_peer_cursor;
    }
    fn rehydrate(self: *Self, owned: Owned, state: online.State) !void {
        const Worker = struct {
            adapter: *Self,
            owned: Owned,
            state: online.State,
            fn run(worker: @This(), donor_uri: []const u8) !void {
                var donor: ReplicaTransport = .{ .self = worker.adapter, .uri = donor_uri, .scope = worker.state.scope };
                var target: ReplicaTransport = .{ .self = worker.adapter, .uri = worker.owned.donor_uri, .scope = worker.state.scope };
                _ = try @import("online_merge_artifact.zig").step(worker.owned.arena.allocator(), .from(&donor), .from(&target), worker.owned.context.record.table_contract.table_name, worker.state, worker.owned.request);
            }
        };
        const cursor = try self.artifactCursor(state.scope.fence.transition_id);
        try artifactSlice(cursor, owned.donor_replica_uris, owned.donor_uri, Worker{ .adapter = self, .owned = owned, .state = state });
    }
    fn submit(self: *Self, owned: Owned, state: online.State, group: u64, batch: types.BatchRequest) !void {
        try owned.request.ensureActive();
        // Recheck lease/state immediately before each externally durable
        // effect; a stale scheduler never invents a new copy attempt.
        const current_context = try self.catalog.vtable.context(self.catalog.ptr, owned.arena.allocator(), state, owned.request);
        const alloc = owned.arena.allocator();
        var proposed = batch;
        if (proposed.merge_checkpoint) |*checkpoint_value| if (checkpoint_value.page_source) |source_identity| if (source_identity.artifact_catalog) |binding| {
            if (binding.effect_protocol >= 15 and checkpoint_value.page_source_catalogs == null) {
                const catalogs = try self.fetch(@import("antfly_local_sources").storage_db_artifact_inventory.Catalogs, owned, state, .source_catalog);
                if (!std.mem.eql(u8, &catalogs.digest(), &binding.digest)) return error.OnlineMergeArtifactCatalogChanged;
                checkpoint_value.page_source_catalogs = catalogs;
            }
        };
        const install_side: ?io_contract.Side = if (batch.online_source) |command| (if (command == .admit and state.artifact_catalog != null) .donor else null) else if (batch.merge_checkpoint) |control| (if (control.kind == .accept and state.receiver_artifact_catalog != null) .receiver else null) else null;
        if (install_side) |side| {
            var unbound = state;
            unbound.scope.consumer_epoch = 0;
            unbound.scope.copy_attempt = .{};
            unbound.scope.fence.attempt = 0;
            unbound.scope.fence.admission_epoch = 0;
            unbound.scope.fence.catalog_digest = @splat(0);
            const catalog = try self.fetch(@import("antfly_local_sources").storage_db_artifact_inventory.Command, owned, unbound, .{ .artifact_catalog = side });
            const expected = if (side == .donor) state.artifact_catalog else state.receiver_artifact_catalog;
            if (!std.meta.eql(@as(?@import("antfly_local_sources").storage_db_artifact_inventory.Binding, catalog.binding), expected)) return error.OnlineMergeArtifactCatalogChanged;
            proposed.artifact_catalog = catalog;
        }
        const body = try @import("antfly_local_sources").api_internal_batch.encodeBatchRequest(alloc, proposed);
        var transport = self.client(alloc);
        if (current_context.authority == .quepaxa) {
            const assignment = owned.work(group) orelse return error.GroupLeaderUnavailable;
            return transport.submitOnlineMergeWrite(try owned.uri(group), group, current_context.record.table_contract.table_name, .{
                .owner = assignment,
                .expected = state,
                .cancel = current_context.record.rollback_reason != null,
                .batch_json = body,
            }, owned.request);
        }
        var cancellation: http.RequestCancellation = .{ .borrowed_context = owned.request.cancellation.ptr, .borrowed_is_cancelled = owned.request.cancellation.is_cancelled_fn };
        if (proposed.online_source) |command| if (command.capturesContextAudiences()) {
            const minimum = @import("../common/data_raft_protocol.zig").batch_merge_context_audience_tail_protocol_version;
            for ([_][]const u8{ owned.donor_uri, owned.receiver_uri }) |uri| {
                if (try transport.fetchDataRaftBatchProtocolVersion(uri, try timeout(owned.request), &cancellation) < minimum)
                    return error.OnlineMergeUnavailable;
            }
        };
        const timeout_ms = try timeout(owned.request);
        var response = try transport.fetchGroupBatchWithForwarding(try owned.uri(group), group, owned.context.record.table_contract.table_name, body, timeout_ms, .{ .remaining_ms = timeout_ms, .forwards_remaining = 2, .campaign_allowed = true }, &cancellation, null);
        defer response.deinit(alloc);
    }
    fn observe(ptr: *anyopaque, state: online.State) !online.Observation {
        const self: *Self = @ptrCast(@alignCast(ptr));
        var owned = try self.begin(state, false);
        errdefer {
            owned.arena.deinit();
            self.alloc.destroy(owned.arena);
        }
        const alloc = owned.arena.allocator();
        const donor = if (state.needsReceiver()) blk: {
            const StatusWorker = struct {
                adapter: *Self,
                owned: Owned,
                state: online.State,
                fn run(worker: @This(), side: io_contract.Side) !api.QueryResponse {
                    // The shared turn arena is not thread-safe. Each
                    // transport uses the service's concurrent allocator.
                    var transport = worker.adapter.client(worker.adapter.alloc);
                    var cancellation: http.RequestCancellation = .{ .borrowed_context = worker.owned.request.cancellation.ptr, .borrowed_is_cancelled = worker.owned.request.cancellation.is_cancelled_fn };
                    const request: io_contract.Request = .{ .scope = worker.state.scope, .operation = .{ .status = side } };
                    return transport.fetchGroupOnlineMergeIoWithWork(try worker.owned.uri(request.ownerGroup()), request.ownerGroup(), worker.owned.context.record.table_contract.table_name, request, try timeout(worker.owned.request), &cancellation, worker.owned.work(request.ownerGroup()));
                }
            };
            const io = try self.catalog.vtable.io(self.catalog.ptr);
            var responses = try concurrentStatuses(io, self.alloc, StatusWorker{ .adapter = self, .owned = owned, .state = state });
            defer responses.deinit(self.alloc);
            const receiver = try record_reader.parseFromSliceLeaky(io_contract.ReceiverStatus, alloc, responses.receiver.body, .{ .allocate = .alloc_always });
            if (!std.meta.eql(receiver.scope, state.scope)) return error.OnlineMergeReceiptMismatch;
            owned.receiver_status = receiver;
            break :blk try record_reader.parseFromSliceLeaky(io_contract.SourceStatus, alloc, responses.donor.body, .{ .allocate = .alloc_always });
        } else try self.fetch(io_contract.SourceStatus, owned, state, .{ .status = .donor });
        if (state.phase == .admit and donor.ordinary_conflict) {
            if (!std.meta.eql(donor.scope, state.scope)) return error.OnlineMergeReceiptMismatch;
            return .{ .owned_arena = owned.arena, .scope = state.scope, .source_progress = donor.progress, .ordinary_conflict = true };
        }
        if (!std.meta.eql(donor.scope, state.scope)) return error.OnlineMergeReceiptMismatch;
        // Status can authorize DAG export only after the donor has recorded
        // the proof. The admission command itself rechecks it under apply.
        const awaiting_dag_admission = state.phase == .admit and state.dag_enrollment != null and donor.progress == null;
        if (!donor.row_derived_indexes and !awaiting_dag_admission and owned.context.record.rollback_reason == null and
            state.phase != .cancel_receiver and state.phase != .cancel_release and state.phase != .release and !state.terminal())
            return error.OnlineMergeArtifactTailsUnsupported;
        const receiver_state = if (owned.receiver_status) |receiver| receiver.state else null;
        const finalized = if (receiver_state) |value| value.phase == .finalized and value.bootstrap_complete and value.bootstrap_applied_index == state.final_applied_index else false;
        const retained = try owned.arena.allocator().create(Owned);
        retained.* = owned;
        return .{
            .owned_arena = owned.arena,
            .execution_context = retained,
            .scope = state.scope,
            .source_progress = donor.progress,
            .certificate = donor.certificate,
            .receiver = if (owned.receiver_status) |receiver| receiver.progress else null,
            .retained_head = donor.retained_head,
            .retained_reclaimed = donor.retained_reclaimed,
            .retained_reclaimable = donor.retained_reclaimable,
            .source_fence = if (donor.fence != null and donor.fence.?.eql(state.scope.fence)) (if (donor.drained) .drained else .draining) else .absent,
            .cutover_prepared = state.phase == .cutover and finalized,
            .receiver_cancelled = if (receiver_state) |value| value.phase == .rolled_back else false,
            .source_admission_closed = donor.next_epoch > state.scope.fence.admission_epoch and donor.fence == null and !donor.ordinary_scope_conflict,
        };
    }
    fn checkpoint(state: online.State, context: Context, kind: types.MergeReplicationCheckpoint.Kind) !types.MergeReplicationCheckpoint {
        const receiver = context.receiver;
        const donor = context.donor orelse return error.OnlineMergeReceiptMismatch;
        const donor_first = std.mem.order(u8, donor.start_key, receiver.start_key) == .lt;
        const donor_end = donor.end_key orelse "";
        const receiver_end = receiver.end_key orelse "";
        if (!(if (donor_first) std.mem.eql(u8, donor_end, receiver.start_key) else std.mem.eql(u8, receiver_end, donor.start_key))) return error.OnlineMergeReceiptMismatch;
        // Metadata authorizes logical reconstruction into the receiver's
        // identity. No native raw-identity reassignment is requested: the
        // row-derived-only page applier assigns target-local identities.
        const source_identity = if (state.certificate != null) try state.sourceIdentity() else null;
        const bind_source = kind == .begin_copy or (kind == .accept and source_identity != null and (source_identity.?.integrity != null or source_identity.?.artifact_catalog != null));
        if (bind_source and source_identity == null) return error.OnlineMergeReceiptMismatch;
        return .{ .kind = kind, .transition_id = state.scope.fence.transition_id, .donor_group_id = state.scope.fence.owner_group_id, .receiver_group_id = state.scope.fence.peer_group_id, .receiver_base_start = receiver.start_key, .receiver_base_end = receiver_end, .merged_start = if (donor_first) donor.start_key else receiver.start_key, .merged_end = if (donor_first) receiver_end else donor_end, .bootstrap_applied_index = if (kind == .bootstrap_complete or kind == .finalize) state.final_applied_index else 0, .copy_attempt = state.scope.copy_attempt, .page_source = if (bind_source) source_identity else null, .page_receiver_namespace = if (bind_source) state.scope.receiver_namespace else null };
    }
    fn prepared(self: *Self, owned: Owned, state: online.State, operation_kind: @FieldType(io_contract.Request, "operation")) !void {
        var prepared_operation = operation_kind;
        if (prepared_operation == .checkpoint) if (prepared_operation.checkpoint.page_source) |source_identity| if (source_identity.artifact_catalog) |binding| {
            if (binding.effect_protocol >= 15) {
                const catalogs = try self.fetch(@import("antfly_local_sources").storage_db_artifact_inventory.Catalogs, owned, state, .source_catalog);
                if (!std.mem.eql(u8, &catalogs.digest(), &binding.digest)) return error.OnlineMergeArtifactCatalogChanged;
                prepared_operation.checkpoint.page_source_catalogs = catalogs;
            }
        };
        const result = try self.fetch(io_contract.Prepared, owned, state, prepared_operation);
        try validatePrepared(state, prepared_operation, result);
        if (result.request) |request| {
            try self.submit(owned, state, state.scope.fence.peer_group_id, request);
        }
    }
    /// Advance one durable handoff operation after the native range copy
    /// has finalized. Every turn starts from the donor's committed scan
    /// receipts and the catalog's bound publication fence.
    fn prepareDagHandoff(self: *Self, owned: Owned, state: online.State) !void {
        const cut = switch (owned.context.authority) {
            .quepaxa => |cut| cut,
            .raft => return error.InvalidOnlineMergeCommand,
        };
        const source = @import("antfly_local_sources").storage_db_online_source;
        const plan = try self.fetch(source.DagHandoffPlan, owned, state, .{ .dag_handoff_plan = .{
            .catalog_incarnation = cut.incarnation,
            .final_cut_digest = state.final_cut_digest,
        } });
        const catalog = state.artifact_catalog orelse return error.OnlineMergeReceiptMismatch;
        if (!std.meta.eql(plan.seal.scope, state.scope) or !std.meta.eql(plan.seal.final_cut_digest, state.final_cut_digest) or
            !std.meta.eql(plan.catalog_semantics, catalog.semantic_digest) or
            plan.seal.cuts.len != state.dag_enrollment.?.domain_count or plan.domains.len != plan.seal.cuts.len)
            return error.OnlineMergeReceiptMismatch;
        const receipt = try plan.seal.receipt();
        if (!std.meta.eql(plan.seal.cuts[0].catalog_incarnation, cut.incarnation)) return error.OnlineMergeReceiptMismatch;
        const donor = state.scope.fence.owner_group_id;
        if (!plan.sealed) {
            if (state.dag_publication != null) return error.OnlineMergeReceiptMismatch;
            return self.submit(owned, state, donor, .{ .online_source = .{ .seal_dag_handoff = plan.seal } });
        }
        var manifests: [64]DagHandoff.Manifest = undefined;
        for (plan.domains, plan.seal.cuts, 0..) |domain, domain_cut, index| {
            if (domain.manifest) |manifest| {
                if (!std.meta.eql(domain_cut, manifest.cut)) return error.OnlineMergeReceiptMismatch;
                manifests[index] = manifest;
                continue;
            }
            if (state.dag_publication != null) return error.OnlineMergeReceiptMismatch;
            const scan = try self.fetch(@import("antfly_local_sources").storage_db_online_source_contract.DagHandoffManifestScan, owned, state, .{
                .dag_handoff_scan = .{ .seal = plan.seal, .domain_index = @intCast(index) },
            });
            if (!std.meta.eql(scan.scope, state.scope) or !std.meta.eql(scan.seal_receipt, receipt) or
                scan.domain_index != index or !std.meta.eql(scan.cut, domain_cut) or scan.progress.step != domain.step +| 1)
                return error.OnlineMergeReceiptMismatch;
            return self.submit(owned, state, donor, .{ .online_source = .{ .scan_dag_handoff_manifest = scan } });
        }
        const publication: DagHandoff.Publication = .{ .catalog_semantics = plan.catalog_semantics, .manifests = manifests[0..plan.domains.len] };
        const fence = try publication.fence();
        if (state.dag_publication) |bound| {
            if (!std.meta.eql(bound, fence)) return error.OnlineMergeReceiptMismatch;
        } else {
            var next = state;
            next.revision = try std.math.add(u64, state.revision, 1);
            next.dag_publication = fence;
            if (!online.updateAllowed(state, next) or !try self.catalog.vtable.compare_and_set(self.catalog.ptr, state, next, false, null))
                return error.OnlineMergeRevisionChanged;
            return;
        }

        const statuses = try self.fetch([]const ?DagHandoff.Receiver.Status, owned, state, .{
            .dag_handoff_import_status = .{ .publication = publication, .final_cut_digest = state.final_cut_digest },
        });
        if (statuses.len != publication.manifests.len) return error.OnlineMergeReceiptMismatch;
        const receiver = state.scope.fence.peer_group_id;
        const namespace = plan.seal.cuts[0].receiver;
        var import: DagHandoff.Import = .{ .publication = publication, .final_cut_digest = state.final_cut_digest, .step = .begin };
        const commit: types.BatchRequest = .{ .dag_source_fence = .{ .namespace = namespace, .fence = fence, .action = .handoff_import, .handoff_import = import } };
        for (statuses) |status| if (status == null) return self.submit(owned, state, receiver, commit);
        for (statuses, publication.manifests, 0..) |optional, manifest, index| {
            const status = optional.?;
            if (std.meta.eql(status.progress, manifest.final)) continue;
            const ordinal: u8 = @intCast(index);
            const query: io_contract.DagHandoffExport = .{
                .seal = plan.seal,
                .domain_index = ordinal,
                .offset = .{ .page = status.next_export },
            };
            const page_reply = try self.fetch(io_contract.DagHandoffExport.Page, owned, state, .{ .dag_handoff_export = query });
            if (!std.meta.eql(page_reply.activation_certificate, manifest.activation_certificate)) return error.OnlineMergeReceiptMismatch;
            if (page_reply.oversized) |row| {
                const offset = if (status.partial) |partial| partial.received else 0;
                if (row.value_bytes > std.math.maxInt(u32) or offset >= row.value_bytes) return error.OnlineMergeReceiptMismatch;
                var read = query;
                read.offset = .{ .row = .{ .cursor = row.cursor, .offset = offset } };
                const bytes = try self.fetch([]const u8, owned, state, .{ .dag_handoff_export = read });
                import.step = .{ .fragment = .{ .domain_index = ordinal, .expected = status.progress, .chunk = .{
                    .key = row.cursor.after,
                    .total = @intCast(row.value_bytes),
                    .offset = offset,
                    .bytes = bytes,
                } } };
            } else if (page_reply.rows.len != 0) {
                import.step = .{ .page = .{ .domain_index = ordinal, .expected = status.progress, .rows = page_reply.rows } };
            } else if (page_reply.next) |cursor| {
                import.step = .{ .skip = .{ .domain_index = ordinal, .expected = status.progress, .cursor = cursor } };
            } else return error.OnlineMergeReceiptMismatch;
            var command = commit;
            command.dag_source_fence.?.handoff_import = import;
            return self.submit(owned, state, receiver, command);
        }
        for (statuses) |status| if (!status.?.activated) return self.submit(owned, state, receiver, .{ .dag_source_fence = .{
            .namespace = namespace,
            .fence = fence,
            .action = .release,
            .authority_handoff = publication,
        } });
        return self.publishDagProducers(owned, state, publication);
    }

    fn recordDagProducerProgress(self: *Self, state: online.State, progress: ?online.DagProducerProgress) !void {
        var next = state;
        next.revision = try std.math.add(u64, state.revision, 1);
        next.dag_producers = progress;
        if (!online.updateAllowed(state, next) or !try self.catalog.vtable.compare_and_set(self.catalog.ptr, state, next, false, null))
            return error.OnlineMergeRevisionChanged;
    }

    fn publishDagProducers(self: *Self, owned: Owned, state: online.State, publication: DagHandoff.Publication) !void {
        const load_roster = self.catalog.vtable.dag_producers orelse return error.OnlineMergeUnavailable;
        const alloc = owned.arena.allocator();
        const roster = try load_roster(self.catalog.ptr, alloc, state, owned.request);
        const fence = state.dag_publication orelse return error.OnlineMergeReceiptMismatch;
        const saved = state.dag_producers orelse online.DagProducerProgress{};
        const prefix_len = @min(saved.count, roster.len);
        var prefix: online.DagProducerProgress = .{};
        for (roster[0..prefix_len]) |producer| {
            prefix = try prefix.append(producer.group_id, dagNamespace(producer), fence);
        }
        if (!std.meta.eql(prefix, saved)) return self.recordDagProducerProgress(state, null);

        if (prefix_len == roster.len) {
            const receipts = try alloc.alloc(online.DagCutoverProof.Producer, roster.len);
            for (receipts, roster) |*result, producer| {
                result.* = .{ .group_id = producer.group_id, .receipt = .{ .namespace = dagNamespace(producer), .fence = fence } };
            }
            const proof: online.DagCutoverProof = .{ .publication = publication, .producers = receipts };
            try proof.validate(state);
            var next = state;
            next.revision = try std.math.add(u64, state.revision, 1);
            next.phase = .release;
            if (!online.updateAllowed(state, next) or !try cas(self, state, next, false, proof))
                return error.OnlineMergeRevisionChanged;
            return;
        }

        const producer = roster[prefix_len];
        const receiver = state.scope.fence.peer_group_id;
        const group = producer.group_id;
        var routed = owned;
        if (group != receiver) {
            const route = try self.catalog.vtable.routes(self.catalog.ptr, alloc, producer.namespace.table_id, group, null, owned.request);
            routed.producer_route = .{ .group = group, .uri = route.donor_uri, .assignment = route.donor_work orelse return error.GroupLeaderUnavailable };
        }
        const status = try self.fetch(DagHandoff.ProducerStatus, routed, state, .{ .dag_handoff_publication_status = .{
            .group_id = group,
            .namespace = producer.namespace,
            .publication = publication,
            .final_cut_digest = state.final_cut_digest,
        } });
        const namespace = dagNamespace(producer);
        switch (status) {
            .published => |receipt| {
                if (!std.meta.eql(receipt.namespace, namespace) or !std.meta.eql(receipt.fence, fence))
                    return error.OnlineMergeReceiptMismatch;
                return self.recordDagProducerProgress(state, try saved.append(group, namespace, fence));
            },
            .fenced, .unbound => {
                if (group == receiver) return error.OnlineMergeReceiptMismatch;
                return self.submit(routed, state, group, .{ .dag_source_fence = .{
                    .namespace = namespace,
                    .fence = fence,
                    .action = if (status == .unbound) .acquire else .release,
                    .authority_handoff = publication,
                } });
            },
        }
    }

    fn dagNamespace(producer: online.DagProducer) [24]u8 {
        return @import("antfly_local_sources").storage_db_online_source_contract.namespaceBytes(producer.namespace);
    }

    fn execute(ptr: *anyopaque, state: online.State, action: online.Action, observation: *const online.Observation) !void {
        const self: *Self = @ptrCast(@alignCast(ptr));
        const retained: *const Owned = @ptrCast(@alignCast(observation.execution_context orelse return error.OnlineMergeReceiptMismatch));
        var owned = retained.*;
        // Reuse this step's authenticated receipt and routing snapshot.
        // Preparation and apply compare the exact receipt; submit still
        // revalidates metadata authority immediately before every write.
        // Preserve the existing separate bounded execution deadline.
        owned.request.deadline_ns = @import("antfly_platform").time.monotonicNs() + 2 * std.time.ns_per_s;
        switch (action) {
            .source_command => |command| try self.submit(owned, state, state.scope.fence.owner_group_id, .{ .online_source = command }),
            .prepare_certificate => {
                // Publication has a DB-owned lifetime: HTTP polls never
                // restart a large immutable export at their deadline.
                if (try self.fetch(?@import("antfly_local_sources").storage_source_snapshot.Certificate, owned, state, .publication) == null)
                    return error.OnlineMergePublicationPending;
            },
            .freeze_and_drain => try self.submit(owned, state, state.scope.fence.owner_group_id, .{ .relational_topology = .{ .fence = state.scope.fence, .action = .begin } }),
            .cancel_source_admission => {
                const prepared_revoke = try self.fetch(io_contract.Prepared, owned, state, .revoke);
                const batch = try validateRevocation(state, prepared_revoke);
                try self.submit(owned, state, state.scope.fence.owner_group_id, batch);
            },
            .snapshot_page, .tail_page, .cutover, .cancel_receiver => {
                const receiver = owned.receiver_status orelse return error.OnlineMergeReceiptMismatch;
                if (!std.meta.eql(receiver.scope, state.scope)) return error.OnlineMergeReceiptMismatch;
                if (receiver.state == null) return self.prepared(owned, state, .{ .checkpoint = try checkpoint(state, owned.context, .accept) });
                // Even cancellation before initialization needs a durable
                // exact-transition receipt. Accept first, then roll back
                // on the next bounded step; absence is not cleanup proof.
                if (action == .cancel_receiver) return self.prepared(owned, state, .{ .checkpoint = try checkpoint(state, owned.context, .rollback) });
                if (receiver.progress == null) return self.prepared(owned, state, .{ .checkpoint = try checkpoint(state, owned.context, .begin_copy) });
                const receipt = receiver.progress.?;
                if (!receipt.source.eql(try state.sourceIdentity())) return error.OnlineMergeReceiptMismatch;
                if (action == .cutover) {
                    if (receipt.phase != .complete or receipt.final_applied_index != state.final_applied_index or !std.mem.eql(u8, &receipt.final_cut_digest, &state.final_cut_digest)) return error.OnlineMergeReceiptMismatch;
                    if (state.movesDagAuthority() and receiver.state.?.phase == .finalized)
                        return self.prepareDagHandoff(owned, state);
                    return self.prepared(owned, state, .{ .checkpoint = try checkpoint(state, owned.context, if (receiver.state.?.bootstrap_complete) .finalize else .bootstrap_complete) });
                }
                switch (receipt.phase) {
                    .cleanup, .cleanup_integrity => try self.prepared(owned, state, .{ .cleanup = receipt }),
                    .rows => try self.prepared(owned, state, .{ .snapshot = .{ .receipt = receipt, .certificate = state.certificate.? } }),
                    .artifacts => if (receipt.source.integrity != null)
                        try self.prepared(owned, state, .{ .integrity = .{ .receipt = receipt, .certificate = state.certificate.? } })
                    else
                        try self.prepared(owned, state, .{ .snapshot = .{ .receipt = receipt, .certificate = state.certificate.? } }),
                    .tail => if (readyForProofAdoption(state, receipt))
                        try self.prepared(owned, state, .{ .proof_adoption = .{
                            .receipt = receipt,
                            .finish = .{
                                .through_sequence = state.final_sequence,
                                .applied_index = state.final_applied_index,
                                .cut_digest = state.final_cut_digest,
                            },
                        } })
                    else
                        try self.prepared(owned, state, .{ .tail = receipt }),
                    .complete => {},
                }
            },
        }
    }
    fn cas(ptr: *anyopaque, previous: online.State, next: online.State, cancel: bool, proof: ?online.DagCutoverProof) !bool {
        const self: *Self = @ptrCast(@alignCast(ptr));
        if (previous.phase == .cutover and next.phase == .release) {
            const owned = try self.begin(previous, false);
            defer {
                owned.arena.deinit();
                self.alloc.destroy(owned.arena);
            }
            const receiver = try self.fetch(io_contract.ReceiverStatus, owned, previous, .{ .status = .receiver });
            const finished = receiver.state orelse return error.OnlineMergeReceiptMismatch;
            const receipt = receiver.progress orelse return error.OnlineMergeReceiptMismatch;
            if (!std.meta.eql(receiver.scope, previous.scope) or finished.phase != .finalized or !finished.bootstrap_complete or
                finished.bootstrap_applied_index != previous.final_applied_index or receipt.phase != .complete or receipt.final_applied_index != previous.final_applied_index or
                !receipt.source.eql(try previous.sourceIdentity()) or !std.mem.eql(u8, &receipt.final_cut_digest, &previous.final_cut_digest)) return error.OnlineMergeReceiptMismatch;
            var bounds = @import("storage/apply_store.zig").OnlineMergeCutoverBounds.fromRanges(finished.receiver_base_range, finished.merged_range orelse return error.OnlineMergeReceiptMismatch);
            if (previous.movesDagAuthority()) {
                const publication = proof orelse return error.OnlineMergeReceiptMismatch;
                try publication.validate(previous);
                bounds.dag_proof = publication;
            }
            switch (try self.historyDrain(owned, previous)) {
                .ready => {},
                .draining => return false,
                .unsealed, .no_history => {
                    try self.submit(owned, previous, previous.scope.fence.owner_group_id, .{ .online_source = .{ .seal_merge_history = .{
                        .scope = previous.scope,
                        .final_cut_digest = previous.final_cut_digest,
                    } } });
                    switch (try self.historyDrain(owned, previous)) {
                        .no_history, .ready => {},
                        .unsealed, .draining => return false,
                    }
                },
            }
            return self.catalog.vtable.compare_and_set(self.catalog.ptr, previous, next, cancel, bounds);
        }
        if (self.catalog.require_receiver_cutover_receipt and previous.phase == .release and next.phase == .complete) {
            const owned = try self.begin(previous, true);
            defer {
                owned.arena.deinit();
                self.alloc.destroy(owned.arena);
            }
            const receiver = try self.fetch(io_contract.ReceiverStatus, owned, previous, .{ .status = .receiver });
            const finished = receiver.state orelse return error.OnlineMergeReceiptMismatch;
            const merged = finished.merged_range orelse return error.OnlineMergeReceiptMismatch;
            if (finished.phase != .finalized or !finished.bootstrap_complete or finished.bootstrap_applied_index != previous.final_applied_index or
                finished.transition_id != previous.scope.fence.transition_id or finished.donor_group_id != previous.scope.fence.owner_group_id or
                finished.receiver_group_id != previous.scope.fence.peer_group_id or !std.meta.eql(receiver.scope, previous.scope) or
                !std.meta.eql(finished.copy_attempt, previous.scope.copy_attempt)) return error.OnlineMergeReceiptMismatch;
            if (!finished.cutover_qualified) {
                // Pin publication on the receiver, while the catalog still
                // authenticates the exact transition and its work assignment.
                try self.prepared(owned, previous, .{ .checkpoint = .{
                    .kind = .qualify_cutover,
                    .transition_id = finished.transition_id,
                    .donor_group_id = finished.donor_group_id,
                    .receiver_group_id = finished.receiver_group_id,
                    .receiver_base_start = finished.receiver_base_range.start,
                    .receiver_base_end = finished.receiver_base_range.end,
                    .merged_start = merged.start,
                    .merged_end = merged.end,
                    .copy_attempt = finished.copy_attempt,
                } });
                // The next turn observes the durable receiver receipt.
                return error.OnlineMergePublicationPending;
            }
        }
        return self.catalog.vtable.compare_and_set(self.catalog.ptr, previous, next, cancel, null);
    }
};

test "metadata transition driver online artifact progress retains healthy peer and advances failed candidates" {
    const Worker = struct {
        calls: usize = 0,
        transferred: usize = 0,
        healthy_available: bool = true,
        fn run(self: *@This(), peer: []const u8) !void {
            self.calls += 1;
            if (std.mem.eql(u8, peer, "missing")) return error.OnlineSourcePinMissing;
            if (std.mem.eql(u8, peer, "healthy") and !self.healthy_available) return error.GroupLeaderUnavailable;
            try std.testing.expect(std.mem.eql(u8, peer, "healthy") or std.mem.eql(u8, peer, "replacement"));
            self.transferred += 1024 * 1024;
        }
    };
    const replicas: []const []const u8 = &.{ "self", "missing", "healthy", "replacement" };
    var cursor: usize = 0;
    var worker: Worker = .{};
    try std.testing.expectError(error.OnlineSourcePinMissing, artifactSlice(&cursor, replicas, "self", &worker));
    try std.testing.expectEqual(@as(usize, 1), worker.calls);
    for (0..3) |index| {
        try artifactSlice(&cursor, replicas, "self", &worker);
        try std.testing.expectEqual(@as(usize, 2), cursor);
        try std.testing.expectEqual((index + 1) * 1024 * 1024, worker.transferred);
        try std.testing.expectEqual(index + 2, worker.calls);
    }
    worker.healthy_available = false;
    try std.testing.expectError(error.GroupLeaderUnavailable, artifactSlice(&cursor, replicas, "self", &worker));
    try std.testing.expectEqual(@as(usize, 3), cursor);
    try artifactSlice(&cursor, replicas, "self", &worker);
    try std.testing.expectEqual(@as(usize, 4 * 1024 * 1024), worker.transferred);
    const calls = worker.calls;
    try std.testing.expectError(error.OnlineSourcePinMissing, artifactSlice(&cursor, &.{"self"}, "self", &worker));
    try std.testing.expectError(error.OnlineSourcePinMissing, artifactSlice(&cursor, &.{}, "self", &worker));
    try std.testing.expectEqual(calls, worker.calls);
}

test "metadata transition driver online snapshot recovery retains donor choices across QuePaxa turns" {
    const transfer = @import("antfly_local_sources").storage_db_source_artifact_transfer;
    const Probe = struct {
        descriptor: transfer.Descriptor,
        calls: usize = 0,

        fn execute(ptr: *anyopaque, alloc: Allocator, req: http.HttpRequest) !http.HttpResponse {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.calls += 1;
            const work_header = @import("../api/online_merge_io.zig").work_header;
            try std.testing.expectEqual(self.calls <= 2, req.header(work_header) != null);
            // Local page and publication both lack the pinned snapshot.
            if (self.calls <= 2) {
                try std.testing.expect(std.mem.startsWith(u8, req.uri, "http://owner/"));
            } else if (self.calls == 3) {
                if (std.mem.startsWith(u8, req.uri, "http://healthy/"))
                    return .{ .status = 200, .body = try std.json.Stringify.valueAlloc(alloc, self.descriptor, .{}) };
                try std.testing.expect(std.mem.startsWith(u8, req.uri, "http://missing/"));
            } else {
                try std.testing.expectEqual(@as(usize, 4), self.calls);
                try std.testing.expect(std.mem.startsWith(u8, req.uri, "http://owner/"));
                const status: transfer.Status = .{ .next_offset = self.descriptor.total_bytes, .complete = true };
                return .{ .status = 200, .body = try std.json.Stringify.valueAlloc(alloc, status, .{}) };
            }
            return .{ .status = 409, .body = try alloc.dupe(u8, "online merge source pin missing") };
        }
    };

    const a = std.testing.allocator;
    var peers: ArtifactPeers = .{};
    defer peers.deinit(a);
    var records: [2]state_mod.MergeTransitionRecord = undefined;
    for (&records, 9..) |*record, id| {
        var state: online.State = .{ .phase = .snapshot, .acknowledged = 11, .scope = .{
            .fence = .{ .transition_id = id, .attempt = 1, .peer_group_id = 3, .owner_group_id = 2, .role = .merge_source, .namespace = .{ .table_id = 1, .shard_id = 2, .range_id = 4 }, .catalog_digest = @splat(7) },
            .receiver_namespace = .{ .table_id = 1, .shard_id = 3, .range_id = 5 },
            .consumer_epoch = 6,
            .copy_attempt = .{ .donor_term = 8, .sequence = 1 },
        } };
        state.certificate = .{ .cut = .{ .namespace = state.scope.fence.namespace, .applied_index = 19, .retained_start = 11 }, .objects = 1, .content_bytes = 100, .schema_manifest_digest = @splat(2), .ordered_content_digest = @splat(3) };
        if (id == 10) state.certificate.?.integrity = .{ .catalog_digest = state.scope.fence.catalog_digest, .generation_set = @splat(8) };
        record.* = .{ .transition_id = id, .donor_group_id = 2, .receiver_group_id = 3, .table_contract = .{ .table_name = "rows" }, .online = state };
    }
    for (0..3) |round| {
        for (records) |record| {
            // Each turn gets a fresh work assignment and driver.
            peers.retainSnapshots(&records);
            const state = record.online.?;
            var arena = std.heap.ArenaAllocator.init(a);
            defer arena.deinit();
            var probe: Probe = .{ .descriptor = .{ .scope = state.scope, .certificate = state.certificate.?, .total_bytes = 100 } };
            var adapter: Adapter = .{
                .alloc = a,
                .executor = .{ .ptr = &probe, .vtable = &.{ .execute = Probe.execute } },
                .catalog = .{
                    .ptr = &probe,
                    .routing = @import("../api/table_catalog.zig").emptyCatalogSource(),
                    .vtable = undefined,
                    .internal_service_secret = null,
                    .internal_service_issuer = null,
                    .artifact_peers = &peers,
                },
            };
            const owned: Adapter.Owned = .{
                .arena = &arena,
                .context = .{
                    .record = record,
                    .donor = .{ .group_id = 2, .table_id = 1, .start_key = "", .end_key = "m" },
                    .receiver = .{ .group_id = 3, .table_id = 1, .start_key = "m", .end_key = null },
                    .authority = .{ .quepaxa = .{ .group = 1, .incarnation = @splat(3), .index = 17, .prefix = @splat(4) } },
                },
                .request = .{ .deadline_ns = @import("antfly_platform").time.monotonicNs() + 2 * std.time.ns_per_s },
                .donor_uri = "http://owner",
                .receiver_uri = "http://receiver",
                .donor_replica_uris = &.{ "http://owner", "http://missing", "http://healthy" },
                .donor_work = .{
                    .placement = .{ .metadata_group = 1, .metadata_incarnation = @splat(3), .table_id = 1, .node = 4, .placement_version = 1 },
                    .token = @splat(@intCast(round + 1)),
                },
                .receiver_work = null,
            };
            const integrity = state.certificate.?.integrity != null;
            const query: io_contract.SnapshotRequest = .{ .certificate = state.certificate.?, .receipt = .{
                .version = 4,
                .transition_id = record.transition_id,
                .donor_group_id = 2,
                .receiver_group_id = 3,
                .receiver_namespace = state.scope.receiver_namespace,
                .attempt = state.scope.copy_attempt,
                .source = try state.sourceIdentity(),
                .tail_sequence = state.acknowledged,
                .phase = if (integrity) .artifacts else .rows,
            } };
            const op: @FieldType(io_contract.Request, "operation") = if (integrity) .{ .integrity = query } else .{ .snapshot = query };
            const expected = if (round == 0) error.OnlineSourcePinMissing else error.OnlineMergeArtifactPending;
            try std.testing.expectError(expected, adapter.fetch(io_contract.Prepared, owned, state, op));
            try std.testing.expectEqual(@as(usize, if (round == 0) 3 else 4), probe.calls);
        }
    }
    records[0].online.?.phase = .tail;
    peers.retainSnapshots(&records);
    try std.testing.expectEqual(@as(usize, 1), peers.choices.count());
    try std.testing.expectEqual(@as(usize, 2), peers.choices.get(10).?.index);
    peers.retainSnapshots(&.{});
    try std.testing.expectEqual(@as(usize, 0), peers.choices.count());
}

fn checkpointTestState() online.State {
    var state: online.State = .{ .scope = .{
        .fence = .{ .transition_id = 9, .attempt = 1, .peer_group_id = 3, .owner_group_id = 2, .role = .merge_source, .namespace = .{ .table_id = 1, .shard_id = 2, .range_id = 4 }, .catalog_digest = @splat(7) },
        .receiver_namespace = .{ .table_id = 1, .shard_id = 3, .range_id = 5 },
        .consumer_epoch = 6,
        .copy_attempt = .{ .donor_term = 8, .sequence = 1 },
    } };
    state.certificate = .{ .cut = .{ .namespace = state.scope.fence.namespace, .applied_index = 19, .retained_start = 11 }, .objects = 1, .content_bytes = 100, .schema_manifest_digest = @splat(2), .ordered_content_digest = @splat(3) };
    state.acknowledged = 11;
    state.final_applied_index = 25;
    return state;
}

test "online merge history seal requires the exact donor and irrevocable catalog cut" {
    const testing = std.testing;
    var state = checkpointTestState();
    state.phase = .cutover;
    state.final_sequence = state.acknowledged;
    state.final_cut_digest = @splat(9);
    var transitions = [_]state_mod.MergeTransitionRecord{.{
        .transition_id = 9,
        .donor_group_id = 2,
        .receiver_group_id = 3,
        .table_contract = .{
            .table_name = "events",
            .table_id = 1,
            .source_identity = .{ .shard_id = 2, .range_id = 4 },
            .target_identity = .{ .shard_id = 3, .range_id = 5 },
        },
        .online = state,
    }};
    var snapshot: @import("api.zig").AdminSnapshot = .{
        .status = .{ .metadata_group_id = 1, .metadata_incarnation = @splat(3), .metrics = .{} },
        .tables = &.{},
        .ranges = &.{},
        .stores = &.{},
        .placement_intents = &.{},
        .split_transitions = &.{},
        .merge_transitions = &transitions,
    };
    const batch: types.BatchRequest = .{ .online_source = .{ .seal_merge_history = .{ .scope = state.scope, .final_cut_digest = state.final_cut_digest } } };
    try merge_write.validateHistorySeal(&snapshot, "events", 2, batch);
    try testing.expectError(error.OnlineMergeRevisionChanged, merge_write.validateHistorySeal(&snapshot, "renamed", 2, batch));
    try testing.expectError(error.OnlineMergeRevisionChanged, merge_write.validateHistorySeal(&snapshot, "events", 3, batch));
    var stale = batch;
    stale.online_source.?.seal_merge_history.scope.fence.transition_id += 1;
    try testing.expectError(error.OnlineMergeRevisionChanged, merge_write.validateHistorySeal(&snapshot, "events", 2, stale));
    stale = batch;
    stale.online_source.?.seal_merge_history.scope.copy_attempt.sequence += 1;
    try testing.expectError(error.InvalidOnlineMergeCommand, merge_write.validateHistorySeal(&snapshot, "events", 2, stale));
    stale = batch;
    stale.online_source.?.seal_merge_history.final_cut_digest[0] ^= 1;
    try testing.expectError(error.InvalidOnlineMergeCommand, merge_write.validateHistorySeal(&snapshot, "events", 2, stale));
    snapshot.planning_view = true;
    try testing.expectError(error.TopologyChanged, merge_write.validateHistorySeal(&snapshot, "events", 2, batch));
    snapshot.planning_view = false;
    transitions[0].online.?.phase = .final_tail;
    try testing.expectError(error.InvalidOnlineMergeCommand, merge_write.validateHistorySeal(&snapshot, "events", 2, batch));
}

test "metadata transition driver online constructs every native checkpoint without reassignment" {
    const batch_wire = @import("antfly_local_sources").api_internal_batch;
    const alloc = std.testing.allocator;
    var state = checkpointTestState();
    const context: Context = .{
        .record = .{ .transition_id = 9, .donor_group_id = 2, .receiver_group_id = 3 },
        .donor = .{ .group_id = 2, .table_id = 1, .start_key = "", .end_key = "m" },
        .receiver = .{ .group_id = 3, .table_id = 1, .start_key = "m", .end_key = null },
        .authority = .{ .raft = .{ .owner_node_id = 1, .expires_at_ms = 100 } },
    };
    inline for (.{ .accept, .begin_copy, .bootstrap_complete, .finalize, .rollback, .qualify_cutover }) |kind| {
        const command = try Adapter.checkpoint(state, context, kind);
        try (io_contract.Request{ .scope = state.scope, .operation = .{ .checkpoint = command } }).validate();
        try std.testing.expect(command.receiver_identity_reassignment_namespace == null);
        try std.testing.expect(!command.allow_doc_identity_reassignment);
        try std.testing.expectEqualStrings("", command.merged_start);
        try std.testing.expectEqualStrings("", command.merged_end);
        try std.testing.expectEqual(kind == .begin_copy, command.page_source != null);
        try std.testing.expectEqual(kind == .begin_copy, command.page_receiver_namespace != null);
        var response: io_contract.Prepared = .{ .scope = state.scope, .request = .{ .merge_checkpoint = command, .merge_replication = .{ .transition_id = state.scope.fence.transition_id, .donor_group_id = state.scope.fence.owner_group_id, .receiver_group_id = state.scope.fence.peer_group_id, .identity_namespace = state.scope.receiver_namespace, .copy_attempt = state.scope.copy_attempt } } };
        if (kind == .accept) {
            response.request.?.merge_checkpoint.?.copy_attempt = .{};
            response.request.?.merge_replication.?.copy_attempt = .{};
        }
        const operation_kind: @FieldType(io_contract.Request, "operation") = .{ .checkpoint = command };
        try validatePrepared(state, operation_kind, response);
        const encoded = try batch_wire.encodeBatchRequest(alloc, response.request.?);
        defer alloc.free(encoded);
        var parsed = try batch_wire.parseInternalBatchRequest(alloc, encoded);
        defer parsed.deinit(alloc);
        try validatePrepared(state, operation_kind, .{ .scope = state.scope, .request = parsed.req });
        var wrong = response;
        wrong.request.?.document_version_scheme = .revision_v1;
        try std.testing.expectError(error.OnlineMergeReceiptMismatch, validatePrepared(state, operation_kind, wrong));
        wrong = response;
        wrong.request.?.merge_checkpoint.?.transition_id += 1;
        try std.testing.expectError(error.OnlineMergeReceiptMismatch, validatePrepared(state, operation_kind, wrong));
        wrong = response;
        wrong.request.?.merge_checkpoint.?.merged_end = "widened";
        try std.testing.expectError(error.OnlineMergeReceiptMismatch, validatePrepared(state, operation_kind, wrong));
        wrong = response;
        wrong.request.?.merge_checkpoint.?.kind = if (kind == .finalize) .rollback else .finalize;
        try std.testing.expectError(error.OnlineMergeReceiptMismatch, validatePrepared(state, operation_kind, wrong));
        wrong = response;
        wrong.request.?.writes = &.{.{ .key = "unexpected", .value = "{}" }};
        try std.testing.expectError(error.OnlineMergeReceiptMismatch, validatePrepared(state, operation_kind, wrong));
        wrong = response;
        wrong.request.?.online_source = .{ .release = state.scope };
        try std.testing.expectError(error.OnlineMergeReceiptMismatch, validatePrepared(state, operation_kind, wrong));
        wrong = response;
        wrong.request.?.merge_replication = null;
        try std.testing.expectError(error.OnlineMergeReceiptMismatch, validatePrepared(state, operation_kind, wrong));
        wrong = response;
        wrong.request.?.merge_replication.?.copy_attempt.sequence += 1;
        try std.testing.expectError(error.OnlineMergeReceiptMismatch, validatePrepared(state, operation_kind, wrong));
        if (kind == .rollback) {
            response.request.?.merge_checkpoint.?.copy_attempt = .{};
            response.request.?.merge_replication.?.copy_attempt = .{};
            try validatePrepared(state, operation_kind, response);
            const initial_encoded = try batch_wire.encodeBatchRequest(alloc, response.request.?);
            defer alloc.free(initial_encoded);
            var initial_parsed = try batch_wire.parseInternalBatchRequest(alloc, initial_encoded);
            defer initial_parsed.deinit(alloc);
            try validatePrepared(state, operation_kind, .{ .scope = state.scope, .request = initial_parsed.req });
        } else if (kind != .accept) {
            wrong = response;
            wrong.request.?.merge_checkpoint.?.copy_attempt = .{};
            wrong.request.?.merge_replication.?.copy_attempt = .{};
            try std.testing.expectError(error.OnlineMergeReceiptMismatch, validatePrepared(state, operation_kind, wrong));
        }
    }
    // The same constructor handles a receiver to the left and open-ended
    // donor range, without manufacturing null-as-a-key or widening a gap.
    var reversed = context;
    // Coordinated accept binds the authenticated source before any cleanup,
    // unlike ordinary row-only accept. Both Raft/private HTTP and standby
    // payloads must refuse a downgrade that could discard that authority.
    var coordinated = state;
    coordinated.certificate.?.integrity = .{ .catalog_digest = state.scope.fence.catalog_digest, .generation_set = @splat(8) };
    inline for (.{ .accept, .begin_copy }) |kind| {
        var checkpoint_request = try Adapter.checkpoint(coordinated, context, kind);
        try std.testing.expect(checkpoint_request.page_source.?.integrity != null);
        try (io_contract.Request{ .scope = coordinated.scope, .operation = .{ .checkpoint = checkpoint_request } }).validate();
        if (kind == .accept) checkpoint_request.copy_attempt = .{};
        const command: types.BatchRequest = .{ .merge_checkpoint = checkpoint_request };
        const encoded = try batch_wire.encodeBatchRequest(alloc, command);
        defer alloc.free(encoded);
        try std.testing.expect(std.mem.indexOf(u8, encoded, "page_v4_") != null);
        var decoded = try batch_wire.parseInternalBatchRequest(alloc, encoded);
        defer decoded.deinit(alloc);
        try std.testing.expectEqualDeep(command.merge_checkpoint, decoded.req.merge_checkpoint);
        const effects = @import("../storage/hot_standby/effects.zig");
        const payload = try effects.encodeBatchMutationRequestAlloc(alloc, command);
        defer alloc.free(payload);
        var standby = try std.json.parseFromSlice(effects.BatchMutationPayload, alloc, payload, .{});
        defer standby.deinit();
        try std.testing.expectEqual(@as(u32, 7), standby.value.schema_version);
    }
    reversed.donor.?.start_key = "m";
    reversed.donor.?.end_key = null;
    reversed.receiver.start_key = "";
    reversed.receiver.end_key = "m";
    try (io_contract.Request{ .scope = state.scope, .operation = .{ .checkpoint = try Adapter.checkpoint(state, reversed, .accept) } }).validate();
    reversed.receiver.end_key = "l";
    try std.testing.expectError(error.OnlineMergeReceiptMismatch, Adapter.checkpoint(state, reversed, .accept));
    var reassignment = context;
    reassignment.record.allow_doc_identity_reassignment = true;
    const reconstructed = try Adapter.checkpoint(state, reassignment, .accept);
    try (io_contract.Request{ .scope = state.scope, .operation = .{ .checkpoint = reconstructed } }).validate();
    try std.testing.expect(!reconstructed.allow_doc_identity_reassignment);
    try std.testing.expect(reconstructed.receiver_identity_reassignment_namespace == null);
    const receiver_context: types.MergeReplicationContext = .{ .transition_id = state.scope.fence.transition_id, .donor_group_id = state.scope.fence.owner_group_id, .receiver_group_id = state.scope.fence.peer_group_id, .identity_namespace = state.scope.receiver_namespace, .copy_attempt = state.scope.copy_attempt };
    const receipt: page.Progress = .{ .version = 4, .transition_id = receiver_context.transition_id, .donor_group_id = receiver_context.donor_group_id, .receiver_group_id = receiver_context.receiver_group_id, .receiver_namespace = receiver_context.identity_namespace, .attempt = receiver_context.copy_attempt, .source = try state.sourceIdentity(), .tail_sequence = state.certificate.?.cut.retained_start };
    var batch: types.BatchRequest = .{ .merge_replication = receiver_context, .merge_page = .{ .source = receipt.source, .sequence = 1, .phase = .cleanup, .exhausted = true, .digest = @splat(0) } };
    batch.merge_page.?.digest = page.commandDigest(batch);
    const prepared_page: io_contract.Prepared = .{ .scope = state.scope, .request = batch };
    try validatePrepared(state, .{ .cleanup = receipt }, prepared_page);
    var stale_page = prepared_page;
    stale_page.request.?.relational_schema_version = 1;
    try std.testing.expectError(error.OnlineMergeReceiptMismatch, validatePrepared(state, .{ .cleanup = receipt }, stale_page));
    stale_page = prepared_page;
    stale_page.request.?.merge_page.?.sequence = 2;
    stale_page.request.?.merge_page.?.digest = page.commandDigest(stale_page.request.?);
    try std.testing.expectError(error.OnlineMergeReceiptMismatch, validatePrepared(state, .{ .cleanup = receipt }, stale_page));
    stale_page = prepared_page;
    stale_page.request.?.merge_page = null;
    try std.testing.expectError(error.OnlineMergeReceiptMismatch, validatePrepared(state, .{ .cleanup = receipt }, stale_page));
    var tail_receipt = receipt;
    tail_receipt.phase = .tail;
    var finish: types.BatchRequest = .{ .merge_replication = receiver_context, .merge_page = .{
        .source = tail_receipt.source,
        .sequence = 1,
        .phase = .tail,
        .exhausted = true,
        .digest = @splat(0),
        .tail = .{ .finish = .{
            .through_sequence = tail_receipt.tail_sequence,
            .applied_index = tail_receipt.source.applied_index,
            .cut_digest = @splat(7),
        } },
    } };
    finish.merge_page.?.digest = page.commandDigest(finish);
    try validatePrepared(state, .{ .tail = tail_receipt }, .{ .scope = state.scope, .request = finish });

    var needs_adoption = state;
    needs_adoption.certificate.?.provenance_required = true;
    tail_receipt.source = try needs_adoption.sourceIdentity();
    tail_receipt.provenance_pending = true;
    finish.merge_page.?.source = tail_receipt.source;
    finish.merge_page.?.digest = page.commandDigest(finish);
    try std.testing.expectError(
        error.OnlineMergeProvenanceAdoptionRequired,
        validatePrepared(needs_adoption, .{ .tail = tail_receipt }, .{ .scope = needs_adoption.scope, .request = finish }),
    );
    needs_adoption.phase = .final_tail;
    needs_adoption.final_sequence = tail_receipt.tail_sequence;
    needs_adoption.final_applied_index = finish.merge_page.?.tail.?.finish.applied_index;
    needs_adoption.final_cut_digest = @import("antfly_local_sources").storage_db_online_source_contract.finalCutDigest(
        needs_adoption.scope,
        needs_adoption.final_sequence,
        needs_adoption.final_applied_index,
    );
    finish.merge_page.?.tail.?.finish.cut_digest = needs_adoption.final_cut_digest;
    const adopt_request: io_contract.Request = .{
        .scope = needs_adoption.scope,
        .operation = .{ .proof_adoption = .{ .receipt = tail_receipt, .finish = finish.merge_page.?.tail.?.finish } },
    };
    var certified = finish;
    certified.merge_page.?.tail.?.finish.adoption_end = @splat(14);
    certified.merge_page.?.digest = page.commandDigest(certified);
    try validatePrepared(needs_adoption, adopt_request.operation, .{ .scope = needs_adoption.scope, .request = certified });
    try std.testing.expectError(error.OnlineMergeReceiptMismatch, validatePrepared(needs_adoption, .{ .tail = tail_receipt }, .{ .scope = needs_adoption.scope, .request = certified }));
    try adopt_request.validate();
    try std.testing.expectEqual(needs_adoption.scope.fence.peer_group_id, adopt_request.ownerGroup());
    const adoption: io_contract.Prepared = .{
        .scope = adopt_request.scope,
        .request = .{ .merge_proof_adoption = .{
            .transition_id = adopt_request.scope.fence.transition_id,
            .attempt = adopt_request.scope.copy_attempt,
            .source_pin = tail_receipt.source.pin_digest,
            .proof_digest = @splat(11),
            .record_digest = @splat(12),
        } },
    };
    try validatePrepared(needs_adoption, adopt_request.operation, adoption);
    try merge_write.validate(adoption.request.?, needs_adoption, adopt_request.ownerGroup());
    try std.testing.expectError(error.InvalidOnlineMergeCommand, merge_write.validate(adoption.request.?, needs_adoption, needs_adoption.scope.fence.owner_group_id));
    try std.testing.expectError(error.OnlineMergeProvenanceAdoptionRequired, validatePrepared(needs_adoption, adopt_request.operation, .{ .scope = needs_adoption.scope }));
    var stale_adoption = adoption;
    stale_adoption.request.?.merge_proof_adoption.?.source_pin = @splat(13);
    try std.testing.expectError(error.OnlineMergeReceiptMismatch, validatePrepared(needs_adoption, adopt_request.operation, stale_adoption));
    stale_adoption = adoption;
    stale_adoption.request.?.deletes = &.{"unexpected"};
    try std.testing.expectError(error.OnlineMergeReceiptMismatch, validatePrepared(needs_adoption, adopt_request.operation, stale_adoption));
    needs_adoption.final_sequence += 1;
    try std.testing.expectError(error.OnlineMergeReceiptMismatch, validatePrepared(needs_adoption, adopt_request.operation, adoption));
    for ([_]types.BatchRequest{
        .{ .merge_source_transition = .{ .kind = .rollback, .transition_id = state.scope.fence.transition_id, .receiver_group_id = state.scope.fence.peer_group_id } },
        .{ .relational_topology = .{ .fence = state.scope.fence, .action = .abort_transition } },
    }) |revoke_batch| {
        const reply: io_contract.Prepared = .{ .scope = state.scope, .request = revoke_batch };
        _ = try validateRevocation(state, reply);
        var wrong = reply;
        wrong.scope.consumer_epoch += 1;
        try std.testing.expectError(error.OnlineMergeReceiptMismatch, validateRevocation(state, wrong));
        wrong = reply;
        wrong.request.?.writes = &.{.{ .key = "unexpected", .value = "{}" }};
        try std.testing.expectError(error.OnlineMergeReceiptMismatch, validateRevocation(state, wrong));
        wrong = reply;
        wrong.request.?.online_source = .{ .release = state.scope };
        try std.testing.expectError(error.OnlineMergeReceiptMismatch, validateRevocation(state, wrong));
        wrong = reply;
        if (wrong.request.?.merge_source_transition) |*control| control.receiver_group_id += 1 else wrong.request.?.relational_topology.?.fence.attempt += 1;
        try std.testing.expectError(error.OnlineMergeReceiptMismatch, validateRevocation(state, wrong));
    }
}
