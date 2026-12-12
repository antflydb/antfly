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
const command = @import("storage/raft_apply_store.zig");
const catalog = @import("quepaxa_catalog.zig");
const catalog_http = @import("quepaxa_catalog_http.zig");
const operation = @import("antfly_local_sources").api_operation;
const Allocator = std.mem.Allocator;
const ApiHttpClient = @import("../api/http_client.zig").ApiHttpClient;
const http = @import("antfly_local_sources").common_http_http_common;
const api = @import("api.zig");
const data_protocol = @import("../common/data_raft_protocol.zig");

pub const Routes = driver.Routes;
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
                .vtable = &.{
                    .current = current,
                    .context = context,
                    .admission = admission,
                    .routes = routes,
                    .admit = admit,
                    .compare_and_set = compareAndSet,
                    .io = io,
                },
                .internal_service_secret = self.internal_service_secret,
                .internal_service_issuer = self.internal_service_issuer,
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

        fn publishAdmission(self: *Self, observed: driver.Context, next: online.State) !void {
            const cut = switch (observed.authority) {
                .raft => return error.NotLeader,
                .quepaxa => |value| value,
            };
            const digest = try command.onlineMergeAdmissionDigest(self.group.peer.alloc, observed.record);
            try self.publish(cut, .{ .admit_online_merge = .{ .expected_record_digest = digest, .next = next, .work = self.work } });
            const actual = try self.readCurrent(next);
            if (!actual.state.eql(next) or actual.cancel) return error.OnlineMergeRevisionChanged;
        }

        fn admit(ptr: *anyopaque, observed: driver.Context, next: online.State, request: operation.RequestContext) !void {
            const self = owner(ptr);
            try catalog_http.runCatalogRequest(void, self.group, request, publishAdmission, .{ self, observed, next });
        }

        fn commitUpdate(self: *Self, previous: online.State, next: online.State, cancel: bool, bounds: ?command.OnlineMergeCutoverBounds) !bool {
            if (!online.updateAllowed(previous, next)) return error.InvalidOnlineMergeState;
            var arena = std.heap.ArenaAllocator.init(self.group.peer.alloc);
            defer arena.deinit();
            const found = try self.projectedContext(arena.allocator(), previous.scope.fence.transition_id);
            const current_state = found.record.online orelse return error.OnlineMergeRevisionChanged;
            if (current_state.eql(next)) return true;
            if (!current_state.eql(previous) or (found.record.rollback_reason != null) != cancel) return false;
            try driver.validateContext(found, previous);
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
            return catalog_http.runCatalogRequest(bool, self.group, turnDeadline(), commitUpdate, .{ self, previous, next, cancel, bounds });
        }

        fn publish(self: *Self, cut: catalog.ReadCut, mutation: command.TransitionCommand) !void {
            const entropy: std.Random.IoSource = .{ .io = self.group.peer.io };
            const receipt = try self.group.publishWorkAfter(self.work, cut, entropy.interface().int(u128) | 1, mutation);
            _ = try self.group.waitForApplied(receipt);
        }

        fn io(ptr: *anyopaque) !std.Io {
            return owner(ptr).group.peer.io;
        }

        fn turnDeadline() operation.RequestContext {
            return .{ .deadline_ns = @import("antfly_platform").time.monotonicNs() + 2 * std.time.ns_per_s };
        }
    };
}

/// Walk durable merge records fairly across turns. The cursor is advisory.
pub const Reconciler = struct {
    previous: u64 = 0,

    pub fn step(self: *Reconciler, group: anytype, work: operation.GroupWorkToken, service: @import("../api/internal_service_auth.zig").Config, allow_admission: bool) !bool {
        const Group = @TypeOf(group.*);
        const a = group.peer.alloc;
        const request: operation.RequestContext = .{ .deadline_ns = @import("antfly_platform").time.monotonicNs() + 2 * std.time.ns_per_s };
        const cut = try catalog_http.runCatalogRequest(catalog.ReadCut, group, request, Group.readWorkCut, .{ group, work });
        const records = try group.store.listMergeTransitions(a, cut.group);
        defer group.store.freeMergeTransitions(a, records);
        var next: ?transitions.MergeTransitionRecord = null;
        var first: ?transitions.MergeTransitionRecord = null;
        for (records) |record| {
            if (record.online == null and record.phase != .rolled_back and
                (!allow_admission or record.phase != .prepare)) continue;
            if (first == null or record.transition_id < first.?.transition_id) first = record;
            if (record.transition_id > self.previous and (next == null or record.transition_id < next.?.transition_id)) next = record;
        }
        const record = next orelse first orelse return false;
        self.previous = record.transition_id;
        var adapter: Adapter(Group) = .{
            .group = group,
            .work = work,
            .routing = .{ .http = group.peer.transport },
            .internal_service_secret = service.secret,
            .internal_service_issuer = service.issuer,
        };
        if (record.phase == .finalized or record.phase == .rolled_back) {
            try adapter.publish(cut, .{ .remove_merge_transition = .{ .transition_id = record.transition_id } });
            return true;
        }
        if (record.online == null and record.rollback_reason == null)
            try catalog_http.runCatalogRequest(void, group, request, Group.ensureOnlineMergeReady, .{group});

        var runtime = try driver.create(a, adapter.port(), group.peer.transport, .{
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
            // The legacy driver has not admitted any source effect in this
            // backend. An explicitly ineligible or canceled request can
            // release its catalog transition fence without touching data.
            if (record.rollback_reason == null and try runtime.driver.admit.?(runtime.driver.ptr, record) != null) return true;
            var arena = std.heap.ArenaAllocator.init(a);
            defer arena.deinit();
            const observed = try catalog_http.runCatalogRequest(driver.Context, group, request, Adapter(Group).projectedContext, .{ &adapter, arena.allocator(), record.transition_id });
            var rolled_back = observed.record;
            if (rolled_back.online != null or rolled_back.phase != .prepare) return error.OnlineMergeRevisionChanged;
            rolled_back.phase = .rolled_back;
            if (rolled_back.rollback_reason == null) rolled_back.rollback_reason = "Online merge is unavailable for these shards";
            try adapter.publish(observed.authority.quepaxa, .{ .upsert_merge_transition = rolled_back });
        }
        return true;
    }
};

const Candidate = struct {
    placement: @import("../raft/reconciler.zig").PlacementIntent,
    endpoint: []const u8,
};

fn candidates(alloc: Allocator, snapshot: *const api.AdminSnapshot, group: u64) ![]Candidate {
    var result: std.ArrayList(Candidate) = .empty;
    defer result.deinit(alloc);
    for (snapshot.placement_intents) |intent| {
        if (intent.record.group_id != group or intent.record.bootstrap_mode != .quepaxa_genesis or
            intent.serving_state != .serving or intent.record.metadata_version == 0 or intent.store_id == 0)
            continue;
        for (snapshot.stores) |store| {
            if (store.store_id != intent.store_id) continue;
            if (store.node_id == intent.record.local_node_id and store.live and store.api_url.len != 0)
                try result.append(alloc, .{ .placement = intent, .endpoint = store.api_url });
            break;
        }
    }
    return result.toOwnedSlice(alloc);
}

fn findOwner(snapshot: *const api.AdminSnapshot, table_id: u64, group: u64, retained_merge: ?u64, peers: []const Candidate, client: anytype, context: operation.RequestContext) !struct { uri: []const u8, work: work_routing.Assignment } {
    const incarnation = snapshot.status.metadata_incarnation orelse return error.MetadataSnapshotUnavailable;
    for (peers) |peer| {
        try context.ensureActive();
        var placement: work_routing.Request = .{
            .metadata_group = snapshot.status.metadata_group_id,
            .metadata_incarnation = incarnation,
            .table_id = table_id,
            .node = peer.placement.record.local_node_id,
            .placement_version = peer.placement.record.metadata_version,
            .retained_merge = retained_merge,
            .minimum_decoder_version = if (peer.placement.peer_node_ids.len == 5) data_protocol.quepaxa_five_voter_merge_decoder_version else null,
        };
        const token = client.fetchShardWorkOwner(peer.endpoint, group, placement, context) catch |err| switch (@as(anyerror, err)) {
            error.Canceled, error.Cancelled, error.OutOfMemory, error.Forbidden, error.OnlineSourceScopeChanged => return err,
            else => continue,
        };
        if (token.node != peer.placement.record.local_node_id or token.group != group) return error.OnlineSourceScopeChanged;
        // The capability constrains discovery. Fenced operations use the
        // returned placement and token without extending their wire format.
        placement.minimum_decoder_version = null;
        return .{ .uri = peer.endpoint, .work = .{ .placement = placement, .token = token.encode() } };
    }
    return error.GroupLeaderUnavailable;
}

pub fn resolveRoutes(alloc: Allocator, snapshot: *const api.AdminSnapshot, table_id: u64, donor: u64, receiver: ?u64, client: anytype, context: operation.RequestContext) !Routes {
    if (snapshot.peer_view or snapshot.planning_view) return error.MetadataSnapshotUnavailable;
    const retained_merge = for (snapshot.merge_transitions) |record| {
        if (record.donor_group_id == donor and record.table_contract.table_id == table_id and online.retainedDonor(snapshot, record))
            break record.transition_id;
    } else null;
    const donor_candidates = try candidates(alloc, snapshot, donor);
    defer alloc.free(donor_candidates);
    const donor_owner = try findOwner(snapshot, table_id, donor, retained_merge, donor_candidates, client, context);
    const donor_uri = try alloc.dupe(u8, donor_owner.uri);
    errdefer alloc.free(donor_uri);
    const receiver_owner = if (receiver) |group| receiver_owner: {
        const receiver_candidates = try candidates(alloc, snapshot, group);
        defer alloc.free(receiver_candidates);
        break :receiver_owner try findOwner(snapshot, table_id, group, null, receiver_candidates, client, context);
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
