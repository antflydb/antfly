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

//! Catalog mutation delivery from a gateway. Discovery and delivery share
//! an absolute deadline. Discovery never consumes a forwarding hop. A lost
//! acknowledgement invalidates the cached view and cannot authorize replay.
const std = @import("std");
const antfly = @import("runtime_root.zig");

pub const Options = struct {
    routing: enum { forwardable, direct, assigned_worker } = .forwardable,
    invalidation: enum { on_unknown, caller_managed } = .on_unknown,
    retry: @import("../system_catalog/operation_policy.zig").Retry = .never,

    /// A proof of non-application concerns one command. Only an operation
    /// carrying its precondition across endpoints can reconstruct that command.
    pub fn canTryNext(self: Options, err: anyerror) bool {
        return switch (err) {
            error.NotLeader, error.RaftMutationRequestNotSent => true,
            error.MetadataMutationNotApplied => self.retry.permitsConditionalReplay(),
            else => false,
        };
    }
};

/// Probe another voter before a slow first contact consumes the read
/// budget. Mutation dispatch uses its own delivery evidence.
pub const initial_read_probe_ms: u32 = 500;

pub fn attemptDeadline(now_ns: u64, deadline_ns: u64, attempts_remaining: usize) u64 {
    if (now_ns >= deadline_ns) return deadline_ns;
    const divisor: u64 = @intCast(@max(attempts_remaining, 1));
    return now_ns +| @max(@as(u64, 1), (deadline_ns - now_ns) / divisor);
}

pub fn execute(
    self: anytype,
    comptime T: type,
    comptime callFn: anytype,
    ctx: anytype,
    request: ?antfly.public_api.operation.RequestContext,
    delivery: Options,
) !T {
    const max_ns = @as(u64, antfly.public_api.raft_mutation_forwarding.max_remaining_ms) * std.time.ns_per_ms;
    const now = self.awakeNs();
    const deadline_ns = if (request) |control| try @TypeOf(self.*).requestDeadlineOnClock(control, now, max_ns) else now +| max_ns;
    var signal = if (request) |control| antfly.raft.transport.http_common.RequestCancellation.fromToken(control.cancellation) else antfly.raft.transport.http_common.RequestCancellation{};
    var mutation_driver = antfly.public_api.raft_mutation_forwarding.AbsoluteDriver.init(deadline_ns);
    var replay_proof_error: anyerror = error.NotLeader;
    var last_pre_admission_err: anyerror = error.MissingMetadataApi;
    const fallback_indices = try std.heap.page_allocator.alloc(usize, self.base_uris.len);
    defer std.heap.page_allocator.free(fallback_indices);
    var endpoint_discovery: EndpointDiscovery = undefined;
    // Snapshot the starting preference once. Other metadata requests can
    // update affinity while this discovery is in flight. Keep each pass
    // from skipping an endpoint or probing the same endpoint twice.
    const endpoints = self.metadataAuthorityOrder();
    // A cold voter can serve discovery before an authority is selected.
    // Direct RPCs can also encounter the new authority before it can
    // admit work. Reserve the final quarter for the last delivery.
    const wait_until_ns = deadline_ns -| (deadline_ns -| now) / 4;
    var backoff_ns: u64 = 25 * std.time.ns_per_ms;
    var probe_deadline_ns = deadline_ns;
    while (true) {
        endpoint_discovery = EndpointDiscovery.init(fallback_indices);
        endpoint_discovery.needs_worker = delivery.routing == .assigned_worker;
        var all_unreachable = self.base_uris.len != 0;
        for (0..self.base_uris.len) |attempt| {
            if (request) |control| try control.ensureActive();
            const now_ns = self.awakeNs();
            if (now_ns >= deadline_ns)
                return replay_proof_error;
            const index = endpoints.index(attempt);
            // A slow or unavailable topology endpoint cannot consume the whole
            // mutation budget. Give every remaining endpoint a turn and
            // reserve one share for delivery to the discovered authority.
            const discovery_budget = antfly.metadata_http_client.RequestBudget{
                .deadline_ns = attemptDeadline(now_ns, probe_deadline_ns, self.base_uris.len - attempt + 1),
                .io = self.io,
                .cancellation = if (request != null) &signal else null,
            };
            var arena = std.heap.ArenaAllocator.init(std.heap.page_allocator);
            defer arena.deinit();
            const scratch = arena.allocator();
            var metadata_client = self.metadataClient(scratch);
            const status = metadata_client.fetchMutationTopologyWithBudget(self.base_uris[index], discovery_budget) catch |err| {
                if (self.awakeNs() >= deadline_ns)
                    return replay_proof_error;
                if (err == error.Canceled) return err;
                if (err == error.Timeout or err == error.NotLeader or @TypeOf(self.*).retryRoutingRead(err)) {
                    // A restarting majority may briefly lose every listener.
                    // Only the topology GET is known to be safe to repeat.
                    if (all_unreachable) last_pre_admission_err = error.NotLeader;
                } else {
                    all_unreachable = false;
                    last_pre_admission_err = err;
                }
                continue;
            };
            all_unreachable = false;
            self.acceptMetadataIdentity(status.metadata_group_id, status.metadata_incarnation) catch |err| {
                last_pre_admission_err = err;
                continue;
            };
            // A command coordinator can handle the first ordinary mutation.
            // Worker operations keep probing until they find the assigned node.
            // Older peers still prefer the elected leader before any follower.
            const preferred_index = endpoint_discovery.observe(index, status) orelse {
                last_pre_admission_err = error.NotLeader;
                continue;
            };
            const result = deliver(
                self,
                T,
                callFn,
                &metadata_client,
                preferred_index,
                &mutation_driver,
                delivery,
                ctx,
            ) catch |err| {
                if (!delivery.canTryNext(err)) return err;
                if (err == error.MetadataMutationNotApplied) replay_proof_error = err;
                last_pre_admission_err = if (err == error.RaftMutationRequestNotSent)
                    error.NotLeader
                else
                    err;
                continue;
            };
            self.noteMetadataAuthoritySuccess(preferred_index);
            return result;
        }
        // Every delivery that gets here was either unsent or explicitly
        // rejected before admission. A superseded conditional operation
        // keeps its existing one-pass retry policy. Never renew a hop.
        if (delivery.routing == .forwardable or replay_proof_error == error.MetadataMutationNotApplied) break;
        if (!all_unreachable and !endpoint_discovery.routing_advertised) break;
        if (request) |control| try control.ensureActive();
        if (self.awakeNs() +| backoff_ns >= wait_until_ns) break;
        probe_deadline_ns = wait_until_ns;
        try self.io.sleep(.fromNanoseconds(backoff_ns), .awake);
        backoff_ns = @min(250 * std.time.ns_per_ms, 2 * backoff_ns);
    }
    for (endpoint_discovery.fallbacks()) |index| {
        if (request) |control| try control.ensureActive();
        if (self.awakeNs() >= deadline_ns)
            return replay_proof_error;
        var arena = std.heap.ArenaAllocator.init(std.heap.page_allocator);
        defer arena.deinit();
        const scratch = arena.allocator();
        var metadata_client = self.metadataClient(scratch);
        const result = deliver(
            self,
            T,
            callFn,
            &metadata_client,
            index,
            &mutation_driver,
            delivery,
            ctx,
        ) catch |err| {
            if (!delivery.canTryNext(err)) return err;
            if (err == error.MetadataMutationNotApplied) replay_proof_error = err;
            last_pre_admission_err = if (err == error.RaftMutationRequestNotSent)
                error.NotLeader
            else
                err;
            continue;
        };
        self.noteMetadataAuthoritySuccess(index);
        return result;
    }
    return if (replay_proof_error == error.MetadataMutationNotApplied) replay_proof_error else last_pre_admission_err;
}

const EndpointDiscovery = struct {
    fallback_indices: []usize,
    fallback_count: usize = 0,
    needs_worker: bool = false,
    routing_advertised: bool = false,

    fn init(fallback_storage: []usize) EndpointDiscovery {
        return .{ .fallback_indices = fallback_storage };
    }

    /// Keep reachable peers as fallbacks if no preferred endpoint can
    /// deliver the operation. A discovery hint can be stale at any time.
    fn observe(
        self: *EndpointDiscovery,
        index: usize,
        status: antfly.metadata_api.MetadataRuntimeTopology,
    ) ?usize {
        // A follower may already know the winner even though the winner
        // was still a candidate when probed earlier in this pass. Peers
        // omitting routing information retain their immediate fallback.
        if (status.catalog_endpoint != null or status.metadata_raft_local_node_id != 0)
            self.routing_advertised = true;
        if (status.preferred(self.needs_worker)) return index;
        std.debug.assert(self.fallback_count < self.fallback_indices.len);
        self.fallback_indices[self.fallback_count] = index;
        self.fallback_count += 1;
        return null;
    }

    fn fallbacks(self: *const EndpointDiscovery) []const usize {
        return self.fallback_indices[0..self.fallback_count];
    }
};

pub fn deliver(
    self: anytype,
    comptime T: type,
    comptime callFn: anytype,
    metadata_client: *antfly.metadata_http_client.MetadataHttpClient,
    index: usize,
    mutation_driver: *antfly.public_api.raft_mutation_forwarding.AbsoluteDriver,
    delivery: Options,
    ctx: anytype,
) !T {
    if (mutation_driver.forwards_remaining == 0)
        return error.NotLeader;
    var forwarding = mutation_driver.nextContext(
        self.awakeNs(),
        50 * std.time.ns_per_ms,
    ) orelse return error.NotLeader;
    if (delivery.routing != .forwardable) {
        // Direct RPCs use the same absolute deadline, but a peer
        // may not forward them. An explicit rejection can try the next
        // configured endpoint without consuming a forwarding hop.
        forwarding.forwards_remaining = 0;
        forwarding.campaign_allowed = false;
    }
    const result = callFn(
        self,
        metadata_client,
        self.base_uris[index],
        forwarding,
        ctx,
    ) catch |err| {
        // A lost response can follow a committed write. Fence both
        // cached snapshots and refreshes begun before this observation.
        if (delivery.invalidation == .on_unknown and @as(anyerror, err) == error.MetadataMutationOutcomeUnknown) self.invalidateCache();
        // The executor proved that no peer observed the child context, so
        // preserve its hop and the single campaign privilege for the next
        // configured endpoint. Every other result crossed the process
        // boundary and consumes the delivery.
        if (delivery.routing == .forwardable and err != error.RaftMutationRequestNotSent)
            mutation_driver.recordDelivered(forwarding);
        return err;
    };
    if (delivery.routing == .forwardable) mutation_driver.recordDelivered(forwarding);
    return result;
}

// Gateway delivery uses only the catalog contract. The linked storage
// implementation imports this module too, but owns no delivery tests.
const consumer_tests = if (@hasDecl(@import("antfly_source_root"), "implementation_tests_only") and
    @import("antfly_source_root").implementation_tests_only) struct {} else struct {
    test "remote metadata mutation failover preserves ambiguous and deterministic outcomes" {
        for ([_]Options{ .{}, .{ .retry = .conditional }, .{ .retry = .contended }, .{ .retry = .coordinator } }) |options| {
            try std.testing.expect(options.canTryNext(error.NotLeader));
            try std.testing.expect(options.canTryNext(error.RaftMutationRequestNotSent));
            try std.testing.expectEqual(options.retry == .conditional or options.retry == .contended, options.canTryNext(error.MetadataMutationNotApplied));
            for ([_]anyerror{ error.MetadataMutationOutcomeUnknown, error.TableNotFound, error.TableAlreadyExists, error.OutOfMemory, error.Timeout, error.DeadlineExceeded }) |err|
                try std.testing.expect(!options.canTryNext(err));
        }
    }

    test "remote metadata mutation discovery preserves forwarding budget for the configured leader" {
        const follower_one = antfly.metadata_api.MetadataRuntimeTopology{
            .metadata_group_id = 9,
            .metadata_raft_local_node_id = 1,
            .metadata_raft_role = "follower",
            .metadata_raft_leader_id = 3,
        };
        const follower_two = antfly.metadata_api.MetadataRuntimeTopology{
            .metadata_group_id = 9,
            .metadata_raft_local_node_id = 2,
            .metadata_raft_role = "follower",
            .metadata_raft_leader_id = 3,
        };
        const leader = antfly.metadata_api.MetadataRuntimeTopology{
            .metadata_group_id = 9,
            .metadata_raft_local_node_id = 3,
            .metadata_raft_role = "leader",
            .metadata_raft_leader_id = 3,
        };
        const leaderless = antfly.metadata_api.MetadataRuntimeTopology{
            .metadata_group_id = 9,
            .metadata_raft_local_node_id = 1,
            .metadata_raft_role = "candidate",
            .metadata_raft_leader_id = null,
        };

        var fallback_storage: [3]usize = undefined;
        var discovery = EndpointDiscovery.init(&fallback_storage);
        var delivery_order: [3]usize = undefined;
        var delivery_count: usize = 0;
        for ([_]antfly.metadata_api.MetadataRuntimeTopology{ follower_one, follower_two, leader }, 0..) |status, index| {
            if (discovery.observe(index, status)) |preferred_index| {
                delivery_order[delivery_count] = preferred_index;
                delivery_count += 1;
            }
        }
        for (discovery.fallbacks()) |fallback_index| {
            delivery_order[delivery_count] = fallback_index;
            delivery_count += 1;
        }
        try std.testing.expectEqualSlices(usize, &[_]usize{ 2, 0, 1 }, delivery_order[0..delivery_count]);

        var driver = antfly.public_api.raft_mutation_forwarding.AbsoluteDriver.init(2_000 * std.time.ns_per_ms);
        const forwarding = driver.nextContext(1_000 * std.time.ns_per_ms, 50 * std.time.ns_per_ms).?;
        driver.recordDelivered(forwarding);
        try std.testing.expectEqual(@as(u8, 1), driver.forwards_remaining);

        var follower_only_storage: [2]usize = undefined;
        var follower_only = EndpointDiscovery.init(&follower_only_storage);
        try std.testing.expect(follower_only.observe(7, follower_one) == null);
        try std.testing.expect(follower_only.observe(8, follower_two) == null);
        try std.testing.expectEqualSlices(usize, &[_]usize{ 7, 8 }, follower_only.fallbacks());

        var leaderless_storage: [1]usize = undefined;
        var leaderless_discovery = EndpointDiscovery.init(&leaderless_storage);
        try std.testing.expect(leaderless_discovery.observe(9, leaderless) == null);
        try std.testing.expectEqualSlices(usize, &[_]usize{9}, leaderless_discovery.fallbacks());
    }
};

comptime {
    if (@import("builtin").is_test) _ = consumer_tests;
}
