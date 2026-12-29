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

//! Catalog transactions for the shared online merge driver.
const std = @import("std");
const driver = @import("online_merge_driver.zig");
const online = @import("online_merge.zig");
const transitions = @import("transition_state.zig");
const metadata = @import("table_manager.zig");
const command = @import("storage/apply_store.zig");
const catalog = @import("quepaxa_catalog.zig");
const catalog_http = @import("quepaxa_catalog_http.zig");
const operation = @import("antfly_local_sources").api_operation;
const Allocator = std.mem.Allocator;
const ApiHttpClient = @import("../api/http_client.zig").ApiHttpClient;
const http = @import("antfly_local_sources").common_http_http_common;
const api = @import("api.zig");
const data_protocol = @import("../common/data_raft_protocol.zig");

pub const Routes = driver.Routes;
const shard_work = @import("quepaxa_shard_work.zig");
const work_routing = @import("../replication/shard_work_routing.zig");
pub const WorkToken = work_routing.Token;

pub const Routing = union(enum) {
    http: http.RequestExecutor,
    custom: struct {
        ptr: *anyopaque,
        resolve: @FieldType(driver.Catalog.VTable, "routes"),
    },
};

pub fn Adapter(comptime Group: type) type {
    return struct {
        group: *Group,
        work: operation.GroupWorkToken,
        routing: Routing,
        internal_service_secret: ?[]const u8 = null,
        internal_service_issuer: ?[]const u8 = null,

        const Self = @This();
        const Capture = struct {
            adapter: *Self,
            alloc: Allocator,
            transition: u64,
            record: transitions.MergeTransitionRecord = undefined,
            donor: ?metadata.RangeRecord = null,
            receiver: ?metadata.RangeRecord = null,
            includes_ranges: bool,

            pub fn open(self: *@This(), _: u64) !void {
                const group = self.adapter.group;
                const id = group.peer.log.config.group;
                self.record = (try group.store.getMergeTransition(self.alloc, id, self.transition)) orelse return error.OnlineMergeRevisionChanged;
                if (self.includes_ranges) {
                    self.donor = try group.store.getRange(self.alloc, id, self.record.donor_group_id);
                    self.receiver = (try group.store.getRange(self.alloc, id, self.record.receiver_group_id)) orelse return error.OnlineMergeReceiptMismatch;
                }
            }
        };

        pub fn port(self: *Self) driver.Catalog {
            return .{
                .ptr = self,
                .routing = catalog_http.catalogSource(self.group),
                .vtable = &.{
                    .current = current,
                    .context = context,
                    .admission = admission,
                    .routes = routes,
                    .dag_producers = dagProducers,
                    .admit = admit,
                    .compare_and_set = compareAndSet,
                    .io = io,
                },
                .internal_service_secret = self.internal_service_secret,
                .internal_service_issuer = self.internal_service_issuer,
                .require_receiver_cutover_receipt = true,
            };
        }

        fn owner(ptr: *anyopaque) *Self {
            return @ptrCast(@alignCast(ptr));
        }

        fn capture(self: *Self, value: *Capture) !catalog.ReadCut {
            const cut = try self.group.captureReadCut(value);
            const owned = try self.group.readWorkCut(self.work);
            if (owned.index != cut.index) return error.PrefixChanged;
            return owned;
        }

        fn readCurrent(self: *Self, expected: online.State) !online.Driver.Current {
            var arena = std.heap.ArenaAllocator.init(self.group.peer.alloc);
            defer arena.deinit();
            var found: Capture = .{ .adapter = self, .alloc = arena.allocator(), .transition = expected.scope.fence.transition_id, .includes_ranges = false };
            _ = try self.capture(&found);
            const state = found.record.online orelse return error.OnlineMergeRevisionChanged;
            if (!std.meta.eql(state.scope, expected.scope)) return error.OnlineMergeRevisionChanged;
            try state.validateRecord(found.record);
            return .{ .state = state, .cancel = found.record.rollback_reason != null };
        }

        fn current(ptr: *anyopaque, expected: online.State) !online.Driver.Current {
            const self = owner(ptr);
            return catalog_http.runCatalogRequest(online.Driver.Current, self.group, turnDeadline(), readCurrent, .{ self, expected });
        }

        fn projectedContext(self: *Self, alloc: Allocator, transition: u64) !driver.Context {
            var found: Capture = .{ .adapter = self, .alloc = alloc, .transition = transition, .includes_ranges = true };
            const cut = try self.capture(&found);
            return .{ .record = found.record, .donor = found.donor, .receiver = found.receiver.?, .authority = .{ .quepaxa = cut } };
        }

        fn context(ptr: *anyopaque, alloc: Allocator, expected: online.State, request: operation.RequestContext) !driver.Context {
            const self = owner(ptr);
            const found = try catalog_http.runCatalogRequest(driver.Context, self.group, request, projectedContext, .{ self, alloc, expected.scope.fence.transition_id });
            try driver.validateContext(found, expected);
            return found;
        }

        fn admission(ptr: *anyopaque, alloc: Allocator, expected: transitions.MergeTransitionRecord, request: operation.RequestContext) !driver.Context {
            const self = owner(ptr);
            const found = try catalog_http.runCatalogRequest(driver.Context, self.group, request, projectedContext, .{ self, alloc, expected.transition_id });
            if (found.record.online == null and !std.mem.eql(u8, &try command.onlineMergeAdmissionDigest(alloc, found.record), &try command.onlineMergeAdmissionDigest(alloc, expected)))
                return error.OnlineMergeRevisionChanged;
            return found;
        }

        fn routes(ptr: *anyopaque, alloc: Allocator, table_id: u64, donor: u64, receiver: ?u64, request: operation.RequestContext) !driver.Routes {
            const self = owner(ptr);
            switch (self.routing) {
                .custom => |resolver| return resolver.resolve(resolver.ptr, alloc, table_id, donor, receiver, request),
                .http => |executor| {
                    var cut: ?catalog.ReadCut = null;
                    const source = catalog_http.catalogSource(self.group);
                    var snapshot = try catalog_http.captureAdminSnapshot(self.group, request, &cut);
                    defer source.freeAdminSnapshot(&snapshot);
                    const owned = try catalog_http.runCatalogRequest(catalog.ReadCut, self.group, request, Group.readWorkCut, .{ self.group, self.work });
                    if (cut == null or !std.meta.eql(cut.?, owned)) return error.PrefixChanged;
                    var client = ApiHttpClient.init(alloc, executor);
                    _ = client.withInternalServiceAuth(self.internal_service_secret, self.internal_service_issuer);
                    return resolveRoutes(alloc, &snapshot, table_id, donor, receiver, &client, request);
                },
            }
        }

        fn dagProducers(ptr: *anyopaque, alloc: Allocator, state: online.State, request: operation.RequestContext) ![]online.DagProducer {
            const self = owner(ptr);
            var cut: ?catalog.ReadCut = null;
            const source = catalog_http.catalogSource(self.group);
            var snapshot = try catalog_http.captureAdminSnapshot(self.group, request, &cut);
            defer source.freeAdminSnapshot(&snapshot);
            const owned = try catalog_http.runCatalogRequest(catalog.ReadCut, self.group, request, Group.readWorkCut, .{ self.group, self.work });
            if (cut == null or !std.meta.eql(cut.?, owned)) return error.PrefixChanged;
            return dagProducerRoster(alloc, &snapshot, state);
        }

        fn publishAdmission(self: *Self, observed: driver.Context, next: online.State, request: operation.RequestContext) !void {
            const cut = switch (observed.authority) {
                .raft => return error.NotLeader,
                .quepaxa => |value| value,
            };
            var arena = std.heap.ArenaAllocator.init(self.group.peer.alloc);
            defer arena.deinit();
            // The receiver may have an empty history root. Qualify its
            // policy while ordinary ordered control writes can still apply.
            if (!try catalog_http.prepareNativeSourceCheckpointTransfer(self.group, self.work, arena.allocator(), observed.record, self.internal_service_secret, self.internal_service_issuer, .provision_receiver, request))
                return error.OnlineMergeRevisionChanged;
            // Initial policy provisioning cannot advance the catalog cut.
            // Keep the caller's exact merge record and work-token checks.
            const digest = try command.onlineMergeAdmissionDigest(arena.allocator(), observed.record);
            try self.publish(cut, .{ .admit_online_merge = .{ .expected_record_digest = digest, .next = next, .work = self.work } });
            const actual = try self.readCurrent(next);
            if (!actual.state.eql(next) or actual.cancel) return error.OnlineMergeRevisionChanged;
        }

        fn admit(ptr: *anyopaque, observed: driver.Context, next: online.State, request: operation.RequestContext) !void {
            const self = owner(ptr);
            try catalog_http.runCatalogRequest(void, self.group, request, publishAdmission, .{ self, observed, next, request });
        }

        fn commitUpdate(self: *Self, previous: online.State, next: online.State, cancel: bool, bounds: ?command.OnlineMergeCutoverBounds, request: operation.RequestContext) !bool {
            if (!online.updateAllowed(previous, next)) return error.InvalidOnlineMergeState;
            var arena = std.heap.ArenaAllocator.init(self.group.peer.alloc);
            defer arena.deinit();
            const found = try self.projectedContext(arena.allocator(), previous.scope.fence.transition_id);
            const current_state = found.record.online orelse return error.OnlineMergeRevisionChanged;
            if (current_state.eql(next)) return true;
            if (!current_state.eql(previous) or (found.record.rollback_reason != null) != cancel) return false;
            try driver.validateContext(found, previous);
            if (previous.phase == .tail and next.phase == .freeze) {
                const prepared = catalog_http.prepareNativeSourceCheckpointTransfer(self.group, self.work, arena.allocator(), found.record, self.internal_service_secret, self.internal_service_issuer, .transfer, request) catch |err| {
                    std.log.debug("QuePaxa merge checkpoint preparation deferred donor={d} err={s}", .{ found.record.donor_group_id, @errorName(err) });
                    return err;
                };
                if (!prepared) return false;
            }
            try self.publish(found.authority.quepaxa, .{ .compare_and_set_online_merge = .{
                .expected = previous,
                .next = next,
                .expected_cancel = cancel,
                .work = self.work,
                .publish_cutover = previous.phase == .cutover and next.phase == .release,
                .cutover_bounds = bounds,
            } });
            return (try self.readCurrent(previous)).state.eql(next);
        }

        fn compareAndSet(ptr: *anyopaque, previous: online.State, next: online.State, cancel: bool, bounds: ?command.OnlineMergeCutoverBounds) !bool {
            const self = owner(ptr);
            const request = turnDeadline();
            return catalog_http.runCatalogRequest(bool, self.group, request, commitUpdate, .{ self, previous, next, cancel, bounds, request });
        }

        fn publish(self: *Self, cut: catalog.ReadCut, mutation: command.TransitionCommand) !void {
            try self.group.applyObservedWork(self.work, cut, mutation);
        }

        fn io(ptr: *anyopaque) !std.Io {
            return owner(ptr).group.peer.io;
        }

        fn turnDeadline() operation.RequestContext {
            return .{ .deadline_ns = @import("antfly_platform").time.monotonicNs() + 2 * std.time.ns_per_s };
        }
    };
}

const Merge = transitions.MergeTransitionRecord;
const Action = enum { remove, rollback, admit, recover };

fn mergeAction(a: Allocator, store: anytype, group: u64, record: Merge, allow_admission: bool) !?Action {
    if (record.phase == .finalized and record.online == null) {
        // The statement owner publishes the new bounds and retires the
        // donor atomically. Never reclaim a pair whose donor still exists.
        if (try store.getRange(a, group, record.donor_group_id)) |donor| {
            metadata.freeRange(a, donor);
            return null;
        }
    }
    if (record.phase == .finalized or record.phase == .rolled_back) return .remove;
    if (record.online == null and record.phase != .prepare) return null;
    if (!try @import("reconciler.zig").allowOrdinaryMerge(a, store, group, record)) return null;
    if (record.online != null) return .recover;
    // A restart can disable admission between durable nomination and the
    // online CAS. Only the untouched nomination can release its fence here.
    if (!allow_admission or record.rollback_reason != null) return .rollback;
    return .admit;
}

fn rollbackNomination(record: Merge) !Merge {
    if (record.online != null or record.phase != .prepare) return error.OnlineMergeRevisionChanged;
    var result = record;
    result.phase = .rolled_back;
    if (result.rollback_reason == null) result.rollback_reason = "Online merge is unavailable for these shards";
    return result;
}

/// Walk durable merge records fairly across turns. The cursor is advisory.
pub const Reconciler = struct {
    previous: u64 = 0,
    artifact_peers: driver.ArtifactPeers = .{},

    pub fn deinit(self: *Reconciler, alloc: Allocator) void {
        self.artifact_peers.deinit(alloc);
    }

    pub fn step(self: *Reconciler, group: anytype, work: operation.GroupWorkToken, service: @import("../api/internal_service_auth.zig").Config, allow_admission: bool) !bool {
        const Group = @TypeOf(group.*);
        const a = group.peer.alloc;
        const request: operation.RequestContext = .{ .deadline_ns = @import("antfly_platform").time.monotonicNs() + 2 * std.time.ns_per_s };
        const cut = try catalog_http.runCatalogRequest(catalog.ReadCut, group, request, Group.readWorkCut, .{ group, work });
        const records = try group.store.listMergeTransitions(a, cut.group);
        defer group.store.freeMergeTransitions(a, records);
        self.artifact_peers.retainSnapshots(records);
        const Candidate = struct { record: Merge, action: Action };
        var next: ?Candidate = null;
        var first: ?Candidate = null;
        for (records) |record| {
            const action = try mergeAction(a, group.store, cut.group, record, allow_admission) orelse continue;
            const candidate = Candidate{ .record = record, .action = action };
            if (first == null or record.transition_id < first.?.record.transition_id) first = candidate;
            if (record.transition_id > self.previous and (next == null or record.transition_id < next.?.record.transition_id)) next = candidate;
        }
        const selected = next orelse first orelse return false;
        const record = selected.record;
        self.previous = record.transition_id;
        var adapter: Adapter(Group) = .{
            .group = group,
            .work = work,
            .routing = .{ .http = group.peer.transport },
            .internal_service_secret = service.secret,
            .internal_service_issuer = service.issuer,
        };
        switch (selected.action) {
            .remove => {
                try adapter.publish(cut, .{ .remove_merge_transition = .{ .transition_id = record.transition_id } });
                return true;
            },
            .rollback => {
                // Bind the no-effect rollback to the observed work cut. A
                // racing admission changes that cut and must be recovered.
                try adapter.publish(cut, .{ .upsert_merge_transition = try rollbackNomination(record) });
                return true;
            },
            .admit => try catalog_http.runCatalogRequest(void, group, request, Group.ensureOnlineMergeReady, .{group}),
            .recover => {},
        }

        // The authenticated adapter and work token are turn-local. Keep
        // candidate selection across retries, including an ambiguous RPC.
        var port = adapter.port();
        port.artifact_peers = &self.artifact_peers;
        var runtime = try driver.create(a, port, group.peer.transport, .{
            .replicated_source_pins = true,
            .native_retained_snapshots = true,
            .transferable_artifacts = true,
            .receiver_receipts = true,
            .transactional_headroom = true,
        });
        defer runtime.deinit();
        if (record.online) |state| {
            _ = try runtime.driver.step(state, record.rollback_reason != null);
        } else {
            if (try runtime.driver.admit.?(runtime.driver.ptr, record) != null) return true;
            // Probing eligibility may have advanced the catalog. Recheck
            // the exact nomination before rolling it back at a fresh cut.
            var arena = std.heap.ArenaAllocator.init(a);
            defer arena.deinit();
            const observed = try Adapter(Group).admission(&adapter, arena.allocator(), record, request);
            try adapter.publish(observed.authority.quepaxa, .{ .upsert_merge_transition = try rollbackNomination(observed.record) });
        }
        return true;
    }
};

test "QuePaxa merge recovery releases only an unadmitted nomination when admission is disabled" {
    const Store = struct {
        table: metadata.TableRecord = .{ .table_id = 1, .name = "rows", .schema_json = "{\"storage_mode\":\"relational\"}" },
        donor: bool = true,

        pub fn getTable(self: *@This(), a: Allocator, _: u64, _: u64) !?metadata.TableRecord {
            return try metadata.cloneTable(a, self.table);
        }

        pub fn getRange(self: *@This(), a: Allocator, _: u64, id: u64) !?metadata.RangeRecord {
            if (!self.donor) return null;
            return try metadata.cloneRange(a, .{ .table_id = 1, .group_id = id, .start_key = "", .end_key = "m" });
        }
    };
    const a = std.testing.allocator;
    var store: Store = .{};
    const queued: Merge = .{
        .transition_id = 9,
        .donor_group_id = 2,
        .receiver_group_id = 3,
        .allow_doc_identity_reassignment = true,
        .table_contract = .{
            .table_id = 1,
            .table_name = "rows",
            .schema_json = store.table.schema_json,
            .indexes_json = "{}",
            .source_identity = .{ .shard_id = 2, .range_id = 4 },
            .target_identity = .{ .shard_id = 3, .range_id = 5 },
        },
    };
    try std.testing.expectEqual(Action.admit, (try mergeAction(a, &store, 21, queued, true)).?);
    try std.testing.expectEqual(Action.rollback, (try mergeAction(a, &store, 21, queued, false)).?);
    const terminal = try rollbackNomination(queued);
    try std.testing.expect(terminal.phase == .rolled_back and terminal.rollback_reason != null);
    try std.testing.expectEqual(Action.remove, (try mergeAction(a, &store, 21, terminal, false)).?);

    var canceled = queued;
    canceled.rollback_reason = "canceled";
    try std.testing.expectEqual(Action.rollback, (try mergeAction(a, &store, 21, canceled, true)).?);
    try std.testing.expectEqualStrings("canceled", (try rollbackNomination(canceled)).rollback_reason.?);

    var admitted = queued;
    admitted.online = .{ .scope = .{
        .fence = .{ .transition_id = 9, .attempt = 1, .peer_group_id = 3, .owner_group_id = 2, .role = .merge_source, .namespace = .{ .table_id = 1, .shard_id = 2, .range_id = 4 }, .catalog_digest = @splat(7) },
        .receiver_namespace = .{ .table_id = 1, .shard_id = 3, .range_id = 5 },
        .consumer_epoch = 6,
        .copy_attempt = .{ .donor_term = 8, .sequence = 1 },
    } };
    try std.testing.expectEqual(Action.recover, (try mergeAction(a, &store, 21, admitted, false)).?);
    admitted.rollback_reason = "cancel after admission";
    try std.testing.expectEqual(Action.recover, (try mergeAction(a, &store, 21, admitted, false)).?);
    try std.testing.expectError(error.OnlineMergeRevisionChanged, rollbackNomination(admitted));
    var copying = queued;
    copying.phase = .bootstrap_peer;
    try std.testing.expect(try mergeAction(a, &store, 21, copying, false) == null);
    try std.testing.expectError(error.OnlineMergeRevisionChanged, rollbackNomination(copying));

    store.table.schema_json = "{}";
    store.table.requires_statement_timeline = true;
    try std.testing.expect(try mergeAction(a, &store, 21, queued, false) == null);
    store.table.statement_timeline = .{ .activation_epoch = 1, .lineage = @splat(1) };
    try std.testing.expect(try mergeAction(a, &store, 21, queued, false) == null);
    try std.testing.expect(try mergeAction(a, &store, 21, queued, true) == null);
    try std.testing.expectEqual(Action.remove, (try mergeAction(a, &store, 21, terminal, false)).?);
    var published = queued;
    published.phase = .finalized;
    try std.testing.expect(try mergeAction(a, &store, 21, published, false) == null);
    store.donor = false;
    try std.testing.expectEqual(Action.remove, (try mergeAction(a, &store, 21, published, false)).?);
}

fn dagProducerRoster(alloc: Allocator, snapshot: *const api.AdminSnapshot, expected: online.State) ![]online.DagProducer {
    if (snapshot.peer_view or snapshot.planning_view) return error.MetadataSnapshotUnavailable;
    const transition = expected.scope.fence;
    const table_id = transition.namespace.table_id;
    const record = for (snapshot.merge_transitions) |record| {
        if (record.transition_id == transition.transition_id and record.table_contract.table_id == table_id)
            break record;
    } else return error.OnlineMergeRevisionChanged;
    if (record.rollback_reason != null or record.online == null or !record.online.?.eql(expected)) return error.OnlineMergeRevisionChanged;

    var producers: std.ArrayList(online.DagProducer) = .empty;
    defer producers.deinit(alloc);
    var found_donor = false;
    var found_receiver = false;
    for (snapshot.ranges) |range| {
        if (range.table_id != table_id) continue;
        const namespace: @FieldType(online.DagProducer, "namespace") = .{
            .table_id = table_id,
            .shard_id = metadata.rangeDocIdentityShardId(range),
            .range_id = metadata.rangeDocIdentityRangeId(range),
        };
        if (range.group_id == transition.owner_group_id) {
            if (found_donor or !namespace.eql(transition.namespace)) return error.OnlineMergeReceiptMismatch;
            found_donor = true;
            continue;
        }
        if (range.group_id == transition.peer_group_id) {
            if (found_receiver or !namespace.eql(expected.scope.receiver_namespace)) return error.OnlineMergeReceiptMismatch;
            found_receiver = true;
        }
        if (producers.items.len == online.DagProducerProgress.limit) return error.OnlineMergeUnavailable;
        try producers.append(alloc, .{ .group_id = range.group_id, .namespace = namespace });
    }
    if (!found_donor or !found_receiver) return error.OnlineMergeReceiptMismatch;
    std.mem.sortUnstable(online.DagProducer, producers.items, {}, struct {
        fn less(_: void, a: online.DagProducer, b: online.DagProducer) bool {
            return a.group_id < b.group_id;
        }
    }.less);
    return producers.toOwnedSlice(alloc);
}

pub fn resolveRoutes(alloc: Allocator, snapshot: *const api.AdminSnapshot, table_id: u64, donor: u64, receiver: ?u64, client: anytype, context: operation.RequestContext) !Routes {
    if (snapshot.peer_view or snapshot.planning_view) return error.MetadataSnapshotUnavailable;
    const retained_merge = for (snapshot.merge_transitions) |record| {
        if (record.donor_group_id == donor and record.table_contract.table_id == table_id and online.retainedDonor(snapshot, record))
            break record.transition_id;
    } else null;
    const donor_candidates = try shard_work.candidates(alloc, snapshot, donor);
    defer alloc.free(donor_candidates);
    const donor_owner = try shard_work.findOwner(snapshot, table_id, donor, retained_merge, data_protocol.quepaxa_five_voter_merge_decoder_version, donor_candidates, client, context);
    const donor_uri = try alloc.dupe(u8, donor_owner.uri);
    errdefer alloc.free(donor_uri);
    const receiver_owner = if (receiver) |group| receiver_owner: {
        const receiver_candidates = try shard_work.candidates(alloc, snapshot, group);
        defer alloc.free(receiver_candidates);
        break :receiver_owner try shard_work.findOwner(snapshot, table_id, group, null, data_protocol.quepaxa_five_voter_merge_decoder_version, receiver_candidates, client, context);
    } else null;
    const receiver_uri = try alloc.dupe(u8, if (receiver_owner) |found| found.uri else "");
    errdefer alloc.free(receiver_uri);

    const donors = try alloc.alloc([]const u8, donor_candidates.len);
    errdefer alloc.free(donors);
    var copied: usize = 0;
    errdefer for (donors[0..copied]) |uri| alloc.free(uri);
    for (donor_candidates, donors) |peer, *uri| {
        uri.* = try alloc.dupe(u8, peer.endpoint);
        copied += 1;
    }
    return .{ .donor_uri = donor_uri, .receiver_uri = receiver_uri, .donor_replica_uris = donors, .donor_work = donor_owner.work, .receiver_work = if (receiver_owner) |found| found.work else null };
}
